from __future__ import annotations

from collections.abc import Callable
from typing import TYPE_CHECKING

from homeassistant.config_entries import ConfigEntry
from homeassistant.exceptions import HomeAssistantError
from homeassistant.helpers.entity_platform import AddEntitiesCallback

from .coordinator import Air352Coordinator
from .h300 import check_settings_write

if TYPE_CHECKING:
    from homeassistant.helpers.entity import Entity


def binary_state(value: object) -> bool | None:
    """Decode the same binary reports for switches and legacy fans."""
    if isinstance(value, str):
        value = value.strip()
    if value in (0, "0"):
        return False
    if value in (1, "1"):
        return True
    return None


def async_watch_missing_properties(
    coordinator: Air352Coordinator,
    entry: ConfigEntry,
    async_add_entities: AddEntitiesCallback,
    pending: dict[tuple[str, str], Callable[[], Entity]],
) -> None:
    """Register eligible entities once, when the device first reports their key."""
    if not pending:
        return

    def discover() -> None:
        data = coordinator.data or {}
        ready = [
            (device_id, key)
            for device_id, key in pending
            if key in data.get(device_id, {})
        ]
        if ready:
            entities = [pending[pair]() for pair in ready]
            async_add_entities(entities)
            for pair in ready:
                del pending[pair]

    entry.async_on_unload(coordinator.async_add_listener(discover))


async def async_set_device_properties(
    coordinator: Air352Coordinator,
    iot_id: str,
    values: dict[str, int],
    *,
    optimistic_values: dict[str, int] | None = None,
) -> None:
    """Set cloud properties and surface command failures as HA errors."""
    try:
        coordinator_setter = getattr(
            coordinator,
            "async_set_device_properties",
            None,
        )
        if coordinator_setter is not None:
            await coordinator_setter(
                iot_id,
                values,
                optimistic_values=optimistic_values,
            )
            return

        check_settings_write(coordinator, iot_id, values, optimistic_values)
        await coordinator.api.set_device_properties(iot_id, values)
    except HomeAssistantError:
        raise
    except Exception as err:
        raise HomeAssistantError("Failed to update 352 device") from err

    optimistic = optimistic_values or values
    properties = coordinator.data.setdefault(iot_id, {})
    for key, value in optimistic.items():
        prop = properties.get(key)
        if isinstance(prop, dict):
            prop["value"] = value
        else:
            properties[key] = {"value": value}
    coordinator.async_set_updated_data(coordinator.data)
