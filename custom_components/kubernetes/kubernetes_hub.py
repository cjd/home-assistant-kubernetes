from __future__ import annotations

import logging
import asyncio
import ssl
from datetime import datetime

import aiohttp
from homeassistant.core import HomeAssistant
from homeassistant.config_entries import ConfigEntry
from homeassistant.helpers.entity_registry import (
    async_get,
    async_entries_for_config_entry,
)

from kubernetes_asyncio import client, config, watch
from kubernetes_asyncio.client import rest

from .const import (
    CONF_FILE,
    SERVICE_SET_IMAGE_DEPLOYMENT,
    KUBERNETES_KIND_DEPLOYMENT,
    KUBERNETES_KIND_DAEMONSET,
)
from .kubernetes_entity import KubernetesEntity

_LOGGER = logging.getLogger(__name__)


class _AsyncRESTClientObject(rest.RESTClientObject):
    """RESTClientObject that uses a pre-built SSLContext created off the event loop."""

    def __init__(self, configuration, ssl_context: ssl.SSLContext, maxsize=None):
        if maxsize is None:
            maxsize = configuration.connection_pool_maxsize

        connector = aiohttp.TCPConnector(limit=maxsize, ssl=ssl_context)
        self.proxy = configuration.proxy
        self.proxy_headers = configuration.proxy_headers
        self.pool_manager = aiohttp.ClientSession(
            connector=connector,
            trust_env=True,
            read_bufsize=2**21,
        )


class _PrebuiltApiClient(client.ApiClient):
    """ApiClient that builds its RESTClientObject using a pre-built SSLContext."""

    def __init__(
        self, configuration: client.Configuration, ssl_context: ssl.SSLContext
    ):
        self.configuration = configuration
        self.pool_threads = 1
        self.rest_client = _AsyncRESTClientObject(configuration, ssl_context)
        self.default_headers = {}
        self.cookie = None
        self.user_agent = "OpenAPI-Generator/23.6.0/python"
        self.client_side_validation = configuration.client_side_validation


class _HubWatch(watch.Watch):
    """Watch that reuses the hub's pre-built ApiClient for deserialization."""

    def __init__(self, api_client: client.ApiClient, return_type=None):
        self._raw_return_type = return_type
        self._stop = False
        self._api_client = api_client
        self.resource_version = None
        self.resp = None

    async def close(self):
        if self.resp is not None:
            self.resp.release()
            self.resp = None


def _load_config_and_ssl(
    config_file: str,
) -> tuple[client.Configuration, ssl.SSLContext]:
    """Load kubeconfig and construct SSLContext in an executor thread."""
    configuration = client.Configuration()
    asyncio.run(
        config.load_kube_config(
            config_file=config_file,
            client_configuration=configuration,
        )
    )
    ssl_context = ssl.create_default_context(cafile=configuration.ssl_ca_cert)
    if configuration.cert_file:
        ssl_context.load_cert_chain(
            configuration.cert_file, keyfile=configuration.key_file
        )
    if not configuration.verify_ssl:
        ssl_context.check_hostname = False
        ssl_context.verify_mode = ssl.CERT_NONE
    return configuration, ssl_context


class KubernetesHub:
    def __init__(self, hass: HomeAssistant, entry: ConfigEntry = None) -> None:
        self.hass = hass
        self.entry = entry
        self.api_client: client.ApiClient | None = None

    async def async_start(self):
        configuration, ssl_context = await self.hass.async_add_executor_job(
            _load_config_and_ssl, self.hass.config.path(CONF_FILE)
        )
        self.api_client = _PrebuiltApiClient(configuration, ssl_context)
        self.core_v1 = client.CoreV1Api(self.api_client)
        self.apps_v1 = client.AppsV1Api(self.api_client)

    async def async_close(self):
        if self.api_client is not None:
            await self.api_client.close()
            self.api_client = None

    async def async_start_listener(self, async_add_entities, list_func, listener_class):
        asyncio.create_task(
            self.subscribe_events(async_add_entities, list_func, listener_class)
        )

    async def setup_entities(
        self, async_add_entities, list_func, entity_class, entities
    ):
        registry = async_get(self.hass)
        response = await list_func()
        existing_entities = async_entries_for_config_entry(
            registry, self.entry.entry_id
        )

        for entity in existing_entities:
            if entity.device_class == entity_class.kind():
                for resource in response.items:
                    if entity.unique_id == resource.metadata.uid:
                        break
                else:
                    _LOGGER.warning(f"removing dead entity {entity.entity_id}")
                    registry.async_remove(entity.entity_id)

        for resource in response.items:
            if resource.kind is None:
                resource.kind = entity_class.kind()

            if resource.metadata.uid in entities:
                entities[resource.metadata.uid].setData(resource)
            else:
                sensor = entity_class(self, resource)
                entities[resource.metadata.uid] = sensor
                async_add_entities([sensor])

        return response.metadata.resource_version

    async def subscribe_events(self, async_add_entities, list_func, entity_class):
        entities = {}
        registry = async_get(self.hass)

        w = _HubWatch(self.api_client)
        while True:
            resource_version = await self.setup_entities(
                async_add_entities, list_func, entity_class, entities
            )

            try:
                async for event in w.stream(
                    list_func, resource_version=resource_version
                ):
                    resource = event["object"]
                    eventType = event["type"]

                    if eventType == "ADDED" and resource.metadata.uid not in entities:
                        sensor = entity_class(self, resource)
                        entities[resource.metadata.uid] = sensor
                        async_add_entities([sensor])
                    else:
                        if resource.metadata.uid not in entities:
                            _LOGGER.warning(
                                f"received {eventType} event for non existing entity {resource.metadata.name}"
                            )
                            continue

                        if (
                            eventType == "MODIFIED"
                            and resource.metadata.uid in entities
                        ):
                            entities[resource.metadata.uid].setData(resource)
                        elif (
                            eventType == "DELETED" and resource.metadata.uid in entities
                        ):
                            registry.async_remove(
                                entities[resource.metadata.uid].entity_id
                            )
                            entities.pop(resource.metadata.uid)

            except client.exceptions.ApiException as err:
                _LOGGER.error(f"api exception for {entity_class.kind()} watcher: {err}")

    def list_nodes_func(self):
        return self.core_v1.list_node

    def list_deployments_func(self):
        return self.apps_v1.list_deployment_for_all_namespaces

    def list_daemon_sets_func(self):
        return self.apps_v1.list_daemon_set_for_all_namespaces

    def list_pods_func(self):
        return self.core_v1.list_pod_for_all_namespaces

    def list_namespaces_func(self):
        return self.core_v1.list_namespace

    async def set_unschedulable(self, node: str, unschedulable: bool):
        body = {"spec": {"unschedulable": unschedulable}}

        await self.core_v1.patch_node(node, body)

    async def set_image(self, entity: KubernetesEntity, container: str, image: str):
        for existingContainer in entity.getData().spec.template.spec.containers:
            if existingContainer.name == container and existingContainer.image == image:
                return

        body = {
            "metadata": {
                "annotations": {
                    "kubernetes.io/change-cause": f"home-assistant {SERVICE_SET_IMAGE_DEPLOYMENT} {image}"
                }
            },
            "spec": {
                "template": {
                    "metadata": {
                        "annotations": {
                            "home-assistant/restartAt": str(
                                datetime.utcnow().isoformat("T") + "Z"
                            )
                        }
                    },
                    "spec": {"containers": [{"name": container, "image": image}]},
                }
            },
        }

        if entity.getData().kind == KUBERNETES_KIND_DEPLOYMENT:
            await self.apps_v1.patch_namespaced_deployment(
                entity.getData().metadata.name,
                entity.getData().metadata.namespace,
                body,
            )
        elif entity.getData().kind == KUBERNETES_KIND_DAEMONSET:
            await self.apps_v1.patch_namespaced_daemon_set(
                entity.getData().metadata.name,
                entity.getData().metadata.namespace,
                body,
            )
