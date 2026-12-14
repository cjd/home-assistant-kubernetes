"""Platform for cluster metrics, node usage, and Longhorn health sensors."""
from __future__ import annotations

import logging

from homeassistant.components.sensor import (
    SensorEntity,
    SensorStateClass,
)
from homeassistant.config_entries import ConfigEntry
from homeassistant.const import PERCENTAGE
from homeassistant.core import HomeAssistant, callback
from homeassistant.helpers.entity_platform import AddEntitiesCallback
from homeassistant.helpers.update_coordinator import CoordinatorEntity

from ..const import DOMAIN

_LOGGER = logging.getLogger(__name__)


async def async_setup_entry(
    hass: HomeAssistant,
    entry: ConfigEntry,
    async_add_entities: AddEntitiesCallback,
) -> None:
    """Set up cluster metrics and Longhorn health sensors."""
    hub = hass.data[DOMAIN][entry.entry_id]
    coordinator = hub.metrics_coordinator
    if coordinator is None:
        return

    entities: list[SensorEntity] = [
        ClusterPodsSensor(coordinator),
        ClusterRestartsSensor(coordinator),
        ClusterDeploymentsSensor(coordinator),
        LonghornHealthSensor(coordinator),
        ServiceHealthSensor(coordinator, "argocd", "Kubernetes ArgoCD Health", "mdi:sync"),
        ServiceHealthSensor(coordinator, "traefik", "Kubernetes Traefik Health", "mdi:web"),
        ServiceHealthSensor(coordinator, "mqtt", "Kubernetes MQTT Health", "mdi:lan-connect"),
    ]

    known_nodes: set[str] = set()
    for node_name in (coordinator.data or {}).get("nodes", {}):
        known_nodes.add(node_name)
        entities.extend(_create_node_sensors(coordinator, node_name))

    async_add_entities(entities)

    @callback
    def _handle_new_nodes() -> None:
        new_entities: list[SensorEntity] = []
        for node_name in (coordinator.data or {}).get("nodes", {}):
            if node_name not in known_nodes:
                known_nodes.add(node_name)
                new_entities.extend(_create_node_sensors(coordinator, node_name))
        if new_entities:
            async_add_entities(new_entities)

    entry.async_on_unload(coordinator.async_add_listener(_handle_new_nodes))


def _create_node_sensors(coordinator, node_name: str) -> list[SensorEntity]:
    return [
        NodeCpuSensor(coordinator, node_name),
        NodeMemorySensor(coordinator, node_name),
        NodePodsSensor(coordinator, node_name),
    ]


class NodeCpuSensor(CoordinatorEntity, SensorEntity):
    """Per-node CPU usage percentage."""

    _attr_native_unit_of_measurement = PERCENTAGE
    _attr_state_class = SensorStateClass.MEASUREMENT
    _attr_icon = "mdi:cpu-64-bit"

    def __init__(self, coordinator, node_name: str) -> None:
        super().__init__(coordinator)
        self._node_name = node_name
        self._attr_unique_id = f"k8s_node_{node_name}_cpu"
        self._attr_name = f"Node {node_name} CPU Usage"

    @property
    def native_value(self):
        return (
            (self.coordinator.data or {})
            .get("nodes", {})
            .get(self._node_name, {})
            .get("cpu_percent")
        )

    @property
    def extra_state_attributes(self) -> dict:
        node = (self.coordinator.data or {}).get("nodes", {}).get(self._node_name, {})
        return {
            "cpu_cores_used": node.get("cpu_cores_used"),
            "cpu_cores_allocatable": node.get("cpu_cores_allocatable"),
            "pods": node.get("pods"),
        }


class NodeMemorySensor(CoordinatorEntity, SensorEntity):
    """Per-node memory usage percentage."""

    _attr_native_unit_of_measurement = PERCENTAGE
    _attr_state_class = SensorStateClass.MEASUREMENT
    _attr_icon = "mdi:memory"

    def __init__(self, coordinator, node_name: str) -> None:
        super().__init__(coordinator)
        self._node_name = node_name
        self._attr_unique_id = f"k8s_node_{node_name}_memory"
        self._attr_name = f"Node {node_name} Memory Usage"

    @property
    def native_value(self):
        return (
            (self.coordinator.data or {})
            .get("nodes", {})
            .get(self._node_name, {})
            .get("memory_percent")
        )

    @property
    def extra_state_attributes(self) -> dict:
        node = (self.coordinator.data or {}).get("nodes", {}).get(self._node_name, {})
        return {
            "memory_gib_used": node.get("memory_gib_used"),
            "memory_gib_allocatable": node.get("memory_gib_allocatable"),
        }


class NodePodsSensor(CoordinatorEntity, SensorEntity):
    """Per-node pod count."""

    _attr_state_class = SensorStateClass.MEASUREMENT
    _attr_icon = "mdi:cube-outline"

    def __init__(self, coordinator, node_name: str) -> None:
        super().__init__(coordinator)
        self._node_name = node_name
        self._attr_unique_id = f"k8s_node_{node_name}_pods"
        self._attr_name = f"Node {node_name} Pods"

    @property
    def native_value(self):
        return (
            (self.coordinator.data or {})
            .get("nodes", {})
            .get(self._node_name, {})
            .get("pods")
        )


class ClusterPodsSensor(CoordinatorEntity, SensorEntity):
    """Total cluster pod count."""

    _attr_state_class = SensorStateClass.MEASUREMENT
    _attr_icon = "mdi:cube-outline"
    _attr_unique_id = "k8s_cluster_pods_total"
    _attr_name = "Kubernetes Pods"

    @property
    def native_value(self):
        return (self.coordinator.data or {}).get("pods", {}).get("total")

    @property
    def extra_state_attributes(self) -> dict:
        pods = (self.coordinator.data or {}).get("pods", {})
        return {
            "running": pods.get("running", 0),
            "pending": pods.get("pending", 0),
            "failed": pods.get("failed", 0),
            "succeeded": pods.get("succeeded", 0),
        }


class ClusterRestartsSensor(CoordinatorEntity, SensorEntity):
    """Total container restarts across all pods."""

    _attr_state_class = SensorStateClass.TOTAL_INCREASING
    _attr_icon = "mdi:restart"
    _attr_unique_id = "k8s_cluster_pod_restarts"
    _attr_name = "Kubernetes Pod Restarts"

    @property
    def native_value(self):
        return (self.coordinator.data or {}).get("pods", {}).get("restarts")


class ClusterDeploymentsSensor(CoordinatorEntity, SensorEntity):
    """Total cluster deployments (with ready/unready attributes)."""

    _attr_state_class = SensorStateClass.MEASUREMENT
    _attr_icon = "mdi:layers-triple"
    _attr_unique_id = "k8s_cluster_deployments_total"
    _attr_name = "Kubernetes Deployments"

    @property
    def native_value(self):
        return (self.coordinator.data or {}).get("deployments", {}).get("total")

    @property
    def extra_state_attributes(self) -> dict:
        deps = (self.coordinator.data or {}).get("deployments", {})
        total = deps.get("total", 0)
        ready = deps.get("ready", 0)
        return {
            "ready": ready,
            "total": total,
            "unready": max(0, total - ready),
        }


class LonghornHealthSensor(CoordinatorEntity, SensorEntity):
    """Longhorn storage cluster health summary."""

    _attr_icon = "mdi:harddisk"
    _attr_unique_id = "k8s_longhorn_health"
    _attr_name = "Longhorn Health"

    @property
    def native_value(self):
        return (self.coordinator.data or {}).get("longhorn", {}).get("health")

    @property
    def extra_state_attributes(self) -> dict:
        lh = (self.coordinator.data or {}).get("longhorn", {})
        return {
            "total_volumes": lh.get("total_volumes", 0),
            "healthy_volumes": lh.get("healthy_volumes", 0),
            "degraded_volumes": lh.get("degraded_volumes", 0),
            "faulted_volumes": lh.get("faulted_volumes", 0),
            "nodes_schedulable": lh.get("nodes_schedulable", 0),
            "nodes_total": lh.get("nodes_total", 0),
        }


class ServiceHealthSensor(CoordinatorEntity, SensorEntity):
    """Health status for a core cluster service (ArgoCD, Traefik, MQTT)."""

    def __init__(self, coordinator, key: str, name: str, icon: str) -> None:
        super().__init__(coordinator)
        self._key = key
        self._attr_unique_id = f"k8s_service_{key}_health"
        self._attr_name = name
        self._attr_icon = icon

    @property
    def native_value(self):
        return (self.coordinator.data or {}).get("services", {}).get(self._key)
