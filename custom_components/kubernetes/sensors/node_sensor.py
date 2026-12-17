"""Platform for node sensor integration."""
from __future__ import annotations

import logging
import voluptuous as vol

from homeassistant.components.sensor import ENTITY_ID_FORMAT, SensorEntity
from homeassistant.config_entries import ConfigEntry
from homeassistant.core import HomeAssistant, callback
from homeassistant.helpers import config_validation as cv, entity_platform
from homeassistant.helpers.entity import generate_entity_id
from homeassistant.helpers.entity_platform import AddEntitiesCallback
from homeassistant.helpers.entity_registry import (
    async_entries_for_config_entry,
    async_get,
)
from homeassistant.helpers.update_coordinator import CoordinatorEntity

from ..const import (
    DOMAIN,
    SERVICE_SET_UNSCHEDULABLE,
    PARAM_UNSCHEDULABLE,
    STATE_UNSCHEDULABLE,
    KUBERNETES_KIND_NODE,
)

_LOGGER = logging.getLogger(__name__)


async def async_setup_entry(
    hass: HomeAssistant,
    entry: ConfigEntry,
    async_add_entities: AddEntitiesCallback,
) -> None:
    """Set up Kubernetes node sensors backed by the shared metrics coordinator."""
    platform = entity_platform.async_get_current_platform()
    hub = hass.data[DOMAIN][entry.entry_id]
    coordinator = hub.metrics_coordinator
    if coordinator is None:
        return

    platform.async_register_entity_service(
        SERVICE_SET_UNSCHEDULABLE,
        {
            vol.Required(PARAM_UNSCHEDULABLE): cv.boolean,
        },
        "set_unschedulable",
    )

    registry = async_get(hass)
    nodes = (coordinator.data or {}).get("nodes", {})
    active_uids = {d["uid"] for d in nodes.values() if d.get("uid")}
    if active_uids:
        for entity in async_entries_for_config_entry(registry, entry.entry_id):
            if (
                KUBERNETES_KIND_NODE
                in (entity.device_class, entity.original_device_class)
                and entity.unique_id not in active_uids
            ):
                _LOGGER.warning("removing dead entity %s", entity.entity_id)
                registry.async_remove(entity.entity_id)

    known_uids: dict[str, str] = {}
    entities: list[NodeSensor] = []
    for node_name, node_data in nodes.items():
        uid = node_data.get("uid")
        if uid:
            known_uids[uid] = node_name
            entities.append(NodeSensor(hub, coordinator, node_name, uid))

    async_add_entities(entities)

    @callback
    def _handle_nodes_update() -> None:
        current_nodes = (coordinator.data or {}).get("nodes", {})
        current_uids: set[str] = set()
        new_entities: list[NodeSensor] = []

        for node_name, node_data in current_nodes.items():
            uid = node_data.get("uid")
            if not uid:
                continue
            current_uids.add(uid)
            if uid not in known_uids:
                known_uids[uid] = node_name
                new_entities.append(NodeSensor(hub, coordinator, node_name, uid))

        if new_entities:
            async_add_entities(new_entities)

        if coordinator.last_update_success and current_nodes:
            for uid in list(known_uids):
                if uid not in current_uids:
                    entity_id = registry.async_get_entity_id("sensor", DOMAIN, uid)
                    if entity_id:
                        _LOGGER.warning("removing dead entity %s", entity_id)
                        registry.async_remove(entity_id)
                    known_uids.pop(uid, None)

    entry.async_on_unload(coordinator.async_add_listener(_handle_nodes_update))


class NodeSensor(CoordinatorEntity, SensorEntity):
    """Representation of a Kubernetes cluster node."""

    def __init__(self, hub, coordinator, node_name: str, uid: str) -> None:
        """Initialize the node sensor while preserving its existing entity ID."""
        super().__init__(coordinator)
        self.hub = hub
        self._node_name = node_name
        self._attr_unique_id = uid
        self._attr_name = node_name
        self._attr_device_class = KUBERNETES_KIND_NODE
        registry = async_get(hub.hass)
        self.entity_id = registry.async_get_entity_id(
            "sensor", DOMAIN, uid
        ) or generate_entity_id(
            ENTITY_ID_FORMAT, f"{KUBERNETES_KIND_NODE}_{node_name}", hass=hub.hass
        )

    @property
    def available(self) -> bool:
        """Return True when coordinator data is valid and includes this node."""
        return super().available and self._node_name in (
            (self.coordinator.data or {}).get("nodes", {})
        )

    @property
    def extra_state_attributes(self) -> dict:
        """Return empty attributes to avoid storing large payloads."""
        return {}

    @property
    def native_value(self) -> str | None:
        """Return Unschedulable or the Ready condition reason for the node."""
        node = (self.coordinator.data or {}).get("nodes", {}).get(self._node_name)
        if not node:
            return None
        if node.get("unschedulable"):
            return STATE_UNSCHEDULABLE
        return node.get("ready_reason")

    @staticmethod
    def kind() -> str:
        """Return the Kubernetes resource kind handled by this sensor."""
        return KUBERNETES_KIND_NODE

    async def set_unschedulable(self, unschedulable: bool) -> None:
        """Toggle the node's unschedulable flag and refresh coordinator state."""
        await self.hub.set_unschedulable(self._node_name, unschedulable)
        await self.coordinator.async_request_refresh()
