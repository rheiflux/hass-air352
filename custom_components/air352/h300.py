"""Keep the unverified H300 settings readable without sending a command."""

from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING

from homeassistant.exceptions import HomeAssistantError

from . import const

if TYPE_CHECKING:
    from .coordinator import Air352Coordinator

READ_ONLY_SETTINGS = frozenset({"SmartModeSwitch", "StandbySensorSwitch", "AirDryingSwitch"})


def product_keys(
    coordinator: Air352Coordinator, iot_id: str, cached: str | None = None
) -> set[str]:
    """Keep disagreeing sources separate, including an already discovered H300."""
    details = getattr(coordinator, "device_infos", {}).get(iot_id, {})
    sources = [cached, details.get("productKey")]
    sources.extend(
        dev.get("productKey") for dev in coordinator.devices if dev["iotId"] == iot_id
    )
    if iot_id in getattr(coordinator, "_h300_timing", {}):
        sources.append(const.H300_PRODUCT_KEY)
    return {key.strip() for key in sources if isinstance(key, str) and key.strip()}


def is_z120(coordinator: Air352Coordinator, iot_id: str) -> bool:
    """Never select the active report protocol from conflicting evidence."""
    return product_keys(coordinator, iot_id) == {const.Z120_PRODUCT_KEY}


def model_error() -> HomeAssistantError:
    return HomeAssistantError(
        translation_domain=const.DOMAIN, translation_key="air352_model_uncertain"
    )


def check_settings_write(
    coordinator: Air352Coordinator,
    iot_id: str,
    values: Mapping,
    optimistic_values: Mapping | None = None,
    *,
    product_key: str | None = None,
) -> None:
    """Reject the entire operation before querying, publishing or writing."""
    fields = set(values).union(optimistic_values or ())
    models = product_keys(coordinator, iot_id, product_key)
    if models != {const.Z120_PRODUCT_KEY} and fields.intersection(
        {const.Z120_REFRESH_PROPERTY, const.Z120_SETTINGS_REFRESH_PROPERTY}
    ):
        raise model_error()
    if not READ_ONLY_SETTINGS.isdisjoint(fields):
        if const.H300_PRODUCT_KEY in models:
            raise HomeAssistantError(
                translation_domain=const.DOMAIN, translation_key="h300_settings_read_only"
            )
        if not models:
            categories = {
                const.normalize_device_category(dev.get("categoryKey"))
                for dev in coordinator.devices if dev["iotId"] == iot_id
            }
            # Keep the generic air purifier contract. Unknown humidifiers and
            # orphan requests cannot establish that the target is not an H300.
            if categories != {const.DEVICE_TYPE_AIR}:
                raise model_error()
    if len(models) > 1:
        # A Z120 composite switch can query before constructing its final payload.
        model_fields = READ_ONLY_SETTINGS.union(
            const.Z120_COMPOSITE_SETTING_SWITCHES,
            const.Z120_COMPOSITE_SETTING_THRESHOLDS,
            {"WorkMode", "WindSpeed", "windspeed", "targetHumidity"},
        )
        if const.H300_PRODUCT_KEY in models:
            # These switches are exposed only by the H300 humidifier profile.
            model_fields = model_fields.union(
                {"illumination", "NegativegroupSwitch", "HumidificationFunction"}
            )
        if not fields.isdisjoint(model_fields):
            raise model_error()
