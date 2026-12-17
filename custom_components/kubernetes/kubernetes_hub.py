from __future__ import annotations

import asyncio
import json
import logging
import ssl
from datetime import datetime, timedelta, timezone

import aiohttp
from homeassistant.core import HomeAssistant
from homeassistant.config_entries import ConfigEntry
from homeassistant.helpers.entity_registry import (
    async_get,
    async_entries_for_config_entry,
)
from homeassistant.helpers.update_coordinator import DataUpdateCoordinator, UpdateFailed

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
    configuration.client_side_validation = False
    return configuration, ssl_context



_CPU_SUFFIXES = {
    "n": 1e-9,
    "u": 1e-6,
    "m": 1e-3,
    "k": 1e3,
    "M": 1e6,
    "G": 1e9,
    "T": 1e12,
}

_MEM_SUFFIXES = {
    "Ki": 1024,
    "Mi": 1024**2,
    "Gi": 1024**3,
    "Ti": 1024**4,
    "Pi": 1024**5,
    "K": 1000,
    "M": 1000**2,
    "G": 1000**3,
    "T": 1000**4,
    "P": 1000**5,
}


def parse_cpu_cores(value: str | None) -> float:
    """Parse a Kubernetes CPU quantity string into cores."""
    if not value:
        return 0.0
    s = str(value).strip()
    for suffix, mult in _CPU_SUFFIXES.items():
        if s.endswith(suffix):
            return float(s[: -len(suffix)]) * mult
    return float(s)


def parse_memory_bytes(value: str | None) -> float:
    """Parse a Kubernetes memory quantity string into bytes."""
    if not value:
        return 0.0
    s = str(value).strip()
    for suffix, mult in _MEM_SUFFIXES.items():
        if s.endswith(suffix):
            return float(s[: -len(suffix)]) * mult
    return float(s)


class KubernetesHub:
    def __init__(self, hass: HomeAssistant, entry: ConfigEntry = None) -> None:
        self.hass = hass
        self.entry = entry
        self.api_client: client.ApiClient | None = None
        self.custom_objects: client.CustomObjectsApi | None = None
        self.metrics_coordinator: DataUpdateCoordinator | None = None
        self._tasks: list[asyncio.Task] = []
        self._watches: list[_HubWatch] = []

    async def async_start(self):
        configuration, ssl_context = await self.hass.async_add_executor_job(
            _load_config_and_ssl, self.hass.config.path(CONF_FILE)
        )
        self.api_client = _PrebuiltApiClient(configuration, ssl_context)
        self.core_v1 = client.CoreV1Api(self.api_client)
        self.apps_v1 = client.AppsV1Api(self.api_client)
        self.custom_objects = client.CustomObjectsApi(self.api_client)

        self.metrics_coordinator = DataUpdateCoordinator(
            self.hass,
            _LOGGER,
            name="kubernetes_metrics",
            update_method=self._async_fetch_cluster_metrics,
            update_interval=timedelta(seconds=30),
        )
        try:
            await self.metrics_coordinator.async_config_entry_first_refresh()
        except Exception:
            await self.async_close()
            raise

    async def _fetch_json(self, coro) -> dict:
        """Execute a Kubernetes API call with _preload_content=False and decode JSON off the event loop."""
        resp = await coro
        try:
            raw = await resp.read()
            if not 200 <= resp.status <= 299:
                body = raw.decode("utf-8", errors="replace")[:200]
                raise client.exceptions.ApiException(
                    status=resp.status,
                    reason=f"{resp.reason}: {body}",
                )
        finally:
            resp.release()
        return await self.hass.async_add_executor_job(json.loads, raw)

    async def _async_fetch_cluster_metrics(self) -> dict:
        """Fetch node metrics, pod/deployment summaries, and Longhorn health."""
        if self.api_client is None:
            raise UpdateFailed("Kubernetes API client not initialized")

        results = await asyncio.gather(
            self._fetch_json(
                self.core_v1.list_node(_preload_content=False, _request_timeout=10)
            ),
            self._fetch_json(
                self.custom_objects.list_cluster_custom_object(
                    "metrics.k8s.io",
                    "v1beta1",
                    "nodes",
                    _preload_content=False,
                    _request_timeout=10,
                )
            ),
            self._fetch_json(
                self.core_v1.list_pod_for_all_namespaces(
                    _preload_content=False, _request_timeout=10
                )
            ),
            self._fetch_json(
                self.apps_v1.list_deployment_for_all_namespaces(
                    _preload_content=False, _request_timeout=10
                )
            ),
            self._fetch_json(
                self.custom_objects.list_namespaced_custom_object(
                    "longhorn.io",
                    "v1beta2",
                    "longhorn-system",
                    "volumes",
                    _preload_content=False,
                    _request_timeout=10,
                )
            ),
            self._fetch_json(
                self.custom_objects.list_namespaced_custom_object(
                    "longhorn.io",
                    "v1beta2",
                    "longhorn-system",
                    "nodes",
                    _preload_content=False,
                    _request_timeout=10,
                )
            ),
            self._fetch_json(
                self.apps_v1.read_namespaced_stateful_set(
                    "mqtt", "default", _preload_content=False, _request_timeout=10
                )
            ),
            return_exceptions=True,
        )

        nodes_resp, metrics_resp, pods_resp, deps_resp, lh_vols_resp, lh_nodes_resp, mqtt_sts_resp = results

        if isinstance(nodes_resp, Exception):
            raise UpdateFailed(f"Failed to list Kubernetes nodes: {nodes_resp}")

        # Pods & restarts
        pods_by_node: dict[str, int] = {}
        pods_summary = {
            "total": 0,
            "running": 0,
            "pending": 0,
            "failed": 0,
            "succeeded": 0,
            "restarts": 0,
        }
        if isinstance(pods_resp, Exception):
            _LOGGER.warning("Failed to list pods: %s", pods_resp)
        else:
            for pod in pods_resp.get("items", []):
                pods_summary["total"] += 1
                status = pod.get("status") or {}
                spec = pod.get("spec") or {}
                phase = (status.get("phase") or "").lower()
                if phase in pods_summary:
                    pods_summary[phase] += 1
                node_name = spec.get("nodeName")
                if node_name:
                    pods_by_node[node_name] = pods_by_node.get(node_name, 0) + 1
                for cs in (status.get("containerStatuses") or []) + (
                    status.get("initContainerStatuses") or []
                ):
                    pods_summary["restarts"] += cs.get("restartCount") or 0

        # Deployments & key service health
        deps_summary = {"total": 0, "ready": 0}
        services_health = {
            "argocd": "Unavailable",
            "traefik": "Unavailable",
            "mqtt": "Unavailable",
        }
        if isinstance(deps_resp, Exception):
            _LOGGER.warning("Failed to list deployments: %s", deps_resp)
        else:
            for dep in deps_resp.get("items", []):
                deps_summary["total"] += 1
                meta = dep.get("metadata") or {}
                spec = dep.get("spec") or {}
                status = dep.get("status") or {}
                desired = spec.get("replicas") if spec.get("replicas") is not None else 0
                ready = status.get("readyReplicas") if status.get("readyReplicas") is not None else 0
                if ready >= desired:
                    deps_summary["ready"] += 1
                ns = meta.get("namespace")
                dname = meta.get("name")
                if (ns, dname) == ("argocd", "argocd-server"):
                    services_health["argocd"] = "Healthy" if ready >= desired > 0 else ("Degraded" if ready > 0 else "Down")
                elif (ns, dname) == ("default", "traefik"):
                    services_health["traefik"] = "Healthy" if ready >= desired > 0 else ("Degraded" if ready > 0 else "Down")

        if isinstance(mqtt_sts_resp, Exception):
            _LOGGER.warning("Failed to read default/mqtt statefulset: %s", mqtt_sts_resp)
        else:
            spec = mqtt_sts_resp.get("spec") or {}
            status = mqtt_sts_resp.get("status") or {}
            desired = spec.get("replicas") if spec.get("replicas") is not None else 0
            ready = status.get("readyReplicas") if status.get("readyReplicas") is not None else 0
            services_health["mqtt"] = "Healthy" if ready >= desired > 0 else ("Degraded" if ready > 0 else "Down")

        # Node metrics
        usage_by_node: dict[str, dict] = {}
        if isinstance(metrics_resp, Exception):
            _LOGGER.warning("Failed to fetch metrics.k8s.io node metrics: %s", metrics_resp)
        else:
            for item in metrics_resp.get("items", []):
                name = item.get("metadata", {}).get("name")
                if name:
                    usage_by_node[name] = item.get("usage", {})

        nodes_data: dict[str, dict] = {}
        for node in nodes_resp.get("items", []):
            meta = node.get("metadata") or {}
            name = meta.get("name")
            if not name:
                continue
            spec = node.get("spec") or {}
            status = node.get("status") or {}
            alloc = status.get("allocatable") or {}
            cpu_alloc = parse_cpu_cores(alloc.get("cpu"))
            mem_alloc = parse_memory_bytes(alloc.get("memory"))

            usage = usage_by_node.get(name, {})
            cpu_used = parse_cpu_cores(usage.get("cpu"))
            mem_used = parse_memory_bytes(usage.get("memory"))

            cpu_pct = round((cpu_used / cpu_alloc) * 100, 1) if cpu_alloc > 0 and "cpu" in usage else None
            mem_pct = round((mem_used / mem_alloc) * 100, 1) if mem_alloc > 0 and "memory" in usage else None

            ready_reason = next(
                (
                    c.get("reason")
                    for c in (status.get("conditions") or [])
                    if c.get("type") == "Ready"
                ),
                None,
            )

            nodes_data[name] = {
                "uid": meta.get("uid"),
                "unschedulable": bool(spec.get("unschedulable", False)),
                "ready_reason": ready_reason,
                "cpu_percent": cpu_pct,
                "memory_percent": mem_pct,
                "cpu_cores_used": round(cpu_used, 3) if "cpu" in usage else None,
                "cpu_cores_allocatable": round(cpu_alloc, 2),
                "memory_gib_used": round(mem_used / (1024**3), 2) if "memory" in usage else None,
                "memory_gib_allocatable": round(mem_alloc / (1024**3), 2),
                "pods": pods_by_node.get(name, 0),
            }

        # Longhorn health
        longhorn_data = {
            "health": "Unavailable",
            "total_volumes": 0,
            "healthy_volumes": 0,
            "degraded_volumes": 0,
            "faulted_volumes": 0,
            "nodes_schedulable": 0,
            "nodes_total": 0,
        }
        if isinstance(lh_vols_resp, Exception):
            _LOGGER.debug("Longhorn volumes unavailable: %s", lh_vols_resp)
        else:
            vols = lh_vols_resp.get("items", [])
            longhorn_data["total_volumes"] = len(vols)
            for vol in vols:
                robustness = (vol.get("status", {}).get("robustness") or "").lower()
                if robustness == "healthy":
                    longhorn_data["healthy_volumes"] += 1
                elif robustness == "degraded":
                    longhorn_data["degraded_volumes"] += 1
                elif robustness == "faulted":
                    longhorn_data["faulted_volumes"] += 1

            if longhorn_data["faulted_volumes"] > 0:
                longhorn_data["health"] = "Faulted"
            elif longhorn_data["degraded_volumes"] > 0:
                longhorn_data["health"] = "Degraded"
            else:
                longhorn_data["health"] = "Healthy"

        if not isinstance(lh_nodes_resp, Exception):
            lh_nodes = lh_nodes_resp.get("items", [])
            longhorn_data["nodes_total"] = len(lh_nodes)
            for lh_node in lh_nodes:
                if lh_node.get("spec", {}).get("allowScheduling", False):
                    conditions = lh_node.get("status", {}).get("conditions", [])
                    ready = any(
                        c.get("type") == "Ready" and c.get("status") == "True"
                        for c in conditions
                    )
                    if ready:
                        longhorn_data["nodes_schedulable"] += 1

        return {
            "nodes": nodes_data,
            "pods": pods_summary,
            "deployments": deps_summary,
            "longhorn": longhorn_data,
            "services": services_health,
        }

    async def async_close(self):
        for w in list(self._watches):
            w.stop()
            await w.close()
        self._watches.clear()

        if self._tasks:
            tasks = list(self._tasks)
            self._tasks.clear()
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)

        if self.api_client is not None:
            await self.api_client.close()
            self.api_client = None

    async def async_start_listener(self, async_add_entities, list_func, listener_class):
        coro = self.subscribe_events(async_add_entities, list_func, listener_class)
        if self.entry is not None:
            task = self.entry.async_create_background_task(
                self.hass, coro, name=f"kubernetes_watch_{listener_class.kind()}"
            )
        else:
            task = asyncio.create_task(coro)
        self._tasks.append(task)
        task.add_done_callback(
            lambda t: self._tasks.remove(t) if t in self._tasks else None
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
        backoff = 5

        w = _HubWatch(self.api_client)
        self._watches.append(w)
        try:
            while True:
                try:
                    resource_version = await self.setup_entities(
                        async_add_entities, list_func, entity_class, entities
                    )

                    async for event in w.stream(
                        list_func,
                        resource_version=resource_version,
                        timeout_seconds=300,
                    ):
                        backoff = 5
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

                except asyncio.CancelledError:
                    raise
                except (
                    client.exceptions.ApiException,
                    aiohttp.ClientError,
                    asyncio.TimeoutError,
                ) as err:
                    _LOGGER.error(
                        "error in %s watcher (retrying in %ss): %s",
                        entity_class.kind(),
                        backoff,
                        err,
                    )
                    await asyncio.sleep(backoff)
                    backoff = min(backoff * 2, 60)
        finally:
            w.stop()
            await w.close()
            if w in self._watches:
                self._watches.remove(w)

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

        await self._fetch_json(
            self.core_v1.patch_node(
                node, body, _preload_content=False, _request_timeout=10
            )
        )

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
                                datetime.now(timezone.utc)
                                .isoformat()
                                .replace("+00:00", "Z")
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
