"""Offline recovery regressions against installed Home Assistant Core."""

import asyncio
import gzip
import inspect
import sys
from pathlib import Path
from types import MappingProxyType, SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

import aiohttp
import pytest
import pytest_asyncio
from homeassistant.config_entries import (
    ConfigEntries,
    ConfigEntry,
    ConfigEntryState,
    current_entry,
)
from homeassistant.core import HomeAssistant
from homeassistant.exceptions import (
    ConfigEntryAuthFailed,
    ConfigEntryNotReady,
    HomeAssistantError,
)
from homeassistant.helpers import frame
from homeassistant.helpers.update_coordinator import UpdateFailed

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from custom_components.air352 import async_setup_entry
from custom_components.air352 import fan, number, select, sensor, switch
from custom_components.air352.const import DOMAIN, H300_PRODUCT_KEY, Z120_PRODUCT_KEY
from custom_components.air352.api import (
    Air352ApiClient,
    Air352ApiError,
    Air352AuthError,
    Air352ConnectionError,
)
from custom_components.air352.coordinator import Air352Coordinator
from custom_components.air352.mobile_channel import Air352MobileChannel


@pytest_asyncio.fixture
async def runtime(tmp_path):
    hass = HomeAssistant(str(tmp_path))
    if hasattr(frame, "async_setup"):
        frame.async_setup(hass)
    hass.config_entries = ConfigEntries(hass, {})
    values = {
        "domain": "air352",
        "title": "Synthetic 352",
        "version": 1,
        "minor_version": 1,
        "data": {"username": "synthetic-account", "password": "synthetic-password"},
        "options": {},
        "source": "user",
        "unique_id": "synthetic-account",
        "discovery_keys": MappingProxyType({}),
        "subentries_data": [],
    }
    parameters = inspect.signature(ConfigEntry).parameters
    entry = ConfigEntry(
        **{key: value for key, value in values.items() if key in parameters}
    )
    object.__setattr__(entry, "state", ConfigEntryState.SETUP_IN_PROGRESS)
    api = SimpleNamespace(
        authenticate=AsyncMock(),
        get_device_list=AsyncMock(return_value=[{"iotId": "synthetic-device"}]),
        get_device_info=AsyncMock(return_value={}),
        get_device_properties=AsyncMock(return_value={"PM25": {"value": 12}}),
    )
    entry_context = current_entry.set(entry)
    try:
        coordinator = Air352Coordinator(hass, api, "synthetic-account")
    finally:
        current_entry.reset(entry_context)
    yield hass, entry, api, coordinator
    await coordinator.async_shutdown()
    await hass.async_stop()


async def start_coordinator(coordinator):
    await coordinator.async_config_entry_first_refresh()


async def setup_h300(runtime, properties):
    """Load the platforms against the actual coordinator, with a fake cloud."""
    hass, entry, api, coordinator = runtime
    api.get_device_list.return_value = [
        {"iotId": "unit", "categoryKey": "humidifier", "productKey": H300_PRODUCT_KEY}
    ]
    api.get_device_properties.return_value = properties
    api.set_device_properties = AsyncMock()
    await start_coordinator(coordinator)
    hass.data[DOMAIN] = {entry.entry_id: coordinator}
    sensors, switches = [], []
    await sensor.async_setup_entry(hass, entry, sensors.extend)
    await switch.async_setup_entry(hass, entry, switches.extend)
    return sensors, switches


@pytest.mark.asyncio
async def test_h300_diagnostics_preserve_source_timing_without_values(runtime):
    from custom_components.air352.diagnostics import async_get_config_entry_diagnostics

    hass, entry, api, coordinator = runtime
    assert await async_get_config_entry_diagnostics(hass, entry) == {"h300": []}
    now = 1_800_000_000
    props = {
        "PM25": {"time": str((now - 3600) * 1000), "value": "synthetic-value"},
        "AirDryingSwitch": {"time": now - 7200, "value": 0},
        "unknown": {"time": now, "value": "not for display"},
        "SetResearchAll": {"value": "not for display"},
    }
    with patch("custom_components.air352.report_timing.time") as clock:
        clock.time.return_value = now
        clock.monotonic.return_value = 20
        await setup_h300(runtime, props)
        clock.monotonic.return_value = 30
        clock.time.return_value = now + 10
        await coordinator.async_refresh()
        clock.monotonic.return_value = 34
        clock.time.return_value = now + 14
        await coordinator._async_handle_mobile_message(
            "thing/properties",
            {"params": {"iotId": "unit", "items": {
                "PM25": {"time": (now + 14) * 1000, "value": 3},
                "RelativeHumidity": 40,
            }}},
        )
        clock.monotonic.return_value = 35
        clock.time.return_value = now + 15
        report = await async_get_config_entry_diagnostics(hass, entry)
        assert report == {"h300": [{
            "channel_bound": False,
            "rest": {
                "reports": 2, "last_received_seconds_ago": 5,
                "last_report_fields": {
                    "pm25": "unchanged", "drying": "unchanged",
                    "settings_query": "missing_time",
                },
                "last_seen_field_age_seconds": {
                    "pm25": 3615, "drying": 7215, "settings_query": None,
                },
            },
            "push": {
                "reports": 1, "last_received_seconds_ago": 1,
                "last_report_fields": {"pm25": "first", "humidity": "missing_time"},
                "last_seen_field_age_seconds": {"pm25": 1, "humidity": None},
            },
        }]}
        assert api.get_device_properties.await_count == 2
        api.set_device_properties.assert_not_awaited()
        await coordinator.async_refresh()
        assert coordinator.data["unit"]["PM25"]["value"] == 3
        assert coordinator.h300_report_health()[0]["rest"]["reports"] == 3
        api.get_device_properties.side_effect = Air352ConnectionError("offline")
        await coordinator.async_refresh()
        assert coordinator.h300_report_health()[0]["rest"]["reports"] == 3


@pytest.mark.asyncio
async def test_h300_diagnostics_exclude_other_models_and_separate_devices(runtime):
    _, _, api, coordinator = runtime
    api.get_device_list.return_value = [
        {"iotId": "first", "productKey": H300_PRODUCT_KEY},
        {"iotId": "second"},
        {"iotId": "third", "productKey": "other"},
    ]
    api.get_device_info.side_effect = [{}, {"productKey": H300_PRODUCT_KEY}, {}]
    await start_coordinator(coordinator)
    with patch.object(coordinator, "_mobile_channel", SimpleNamespace(connected=True)):
        for name in ("second", "third", "absent"):
            await coordinator._async_handle_mobile_message(
                "thing/properties",
                {"params": {"iotId": name, "items": {"WindValue": 40}}},
            )
        records = coordinator.h300_report_health()
        assert len(records) == 2
        assert all(row["channel_bound"] for row in records)
        assert [row["push"]["reports"] for row in records] == [0, 1]
        assert records[0]["push"]["last_received_seconds_ago"] is None
        assert records[1]["push"]["last_seen_field_age_seconds"] == {"airflow": None}


@pytest.mark.parametrize("invalid", [
    None, False, "x", "9" * 5000, -1, float("inf"), float("nan"), [], {}, 100,
])
def test_h300_missing_time_does_not_invent_freshness(invalid):
    from custom_components.air352.report_timing import ReportTiming

    timing = ReportTiming()
    timing.observe({"SmartModeSwitch": {"time": 1_800_000_000}})
    timing.observe({"SmartModeSwitch": {"time": invalid}})
    assert timing.summary()["last_seen_field_age_seconds"] == {"smart": None}


H300_SETTINGS = ("SmartModeSwitch", "StandbySensorSwitch", "AirDryingSwitch")


@pytest.mark.asyncio
@pytest.mark.parametrize("source", ["rest", "push"])
@pytest.mark.parametrize("key", H300_SETTINGS)
async def test_h300_partial_and_paired_reports(runtime, source, key):
    """Partial echoes leave siblings intact. Newer paired updates still win."""
    _, _, api, coordinator = runtime
    initial = {k: {"value": int(k != key), "time": 1_800_000_000_000 + 90_000} for k in H300_SETTINGS}
    _, switches = await setup_h300(runtime, initial)
    settings = {s.entity_description.key: s for s in switches}
    others = [k for k in H300_SETTINGS if k != key]

    async def report(items):
        if source == "rest":
            api.get_device_properties.return_value = items
            await coordinator.async_refresh()
        else:
            await coordinator._async_handle_mobile_message(
                "thing/properties", {"params": {"iotId": "unit", "items": items}}
            )

    await report({key: {"value": 1, "time": 1_800_000_000_000 + 101_000}})
    assert all(settings[k].is_on is True for k in H300_SETTINGS)
    await report({k: {"value": 0, "time": 1_800_000_000_000 + 89_000} for k in others})
    assert all(settings[k].is_on is True for k in H300_SETTINGS)
    await report({k: {"value": 0, "time": 1_800_000_000_000 + 103_000} for k in others})
    assert all(settings[k].is_on is False for k in others)
    assert settings[key].is_on is True
    api.set_device_properties.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("mask", range(8))
@pytest.mark.parametrize("key", H300_SETTINGS)
@pytest.mark.parametrize("target", [0, 1])
async def test_h300_settings_read_only_even_for_noop(runtime, mask, key, target):
    """Every starting combination, including stale snapshots and unchanged targets."""
    _, _, api, coordinator = runtime
    before = {
        k: {"value": (mask >> i) & 1, "time": 1_700_000_000}
        for i, k in enumerate(H300_SETTINGS)
    }
    _, switches = await setup_h300(runtime, before)
    settings = {s.entity_description.key: s for s in switches}
    api.get_device_properties.reset_mock()
    action = settings[key].async_turn_on if target else settings[key].async_turn_off
    with pytest.raises(HomeAssistantError) as error:
        await action()
    assert error.value.translation_key == "h300_settings_read_only"
    assert error.value.translation_domain == DOMAIN
    assert all(settings[k].is_on is bool(before[k]["value"]) for k in before)
    assert not coordinator._property_state._pending
    api.get_device_properties.assert_not_awaited()
    api.set_device_properties.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("key", H300_SETTINGS)
@pytest.mark.parametrize("origin", ["list", "detail", "conflict", "known"])
@pytest.mark.parametrize("shape", ["single", "group", "mixed", "optimistic"])
async def test_h300_coordinator_rejects_whole_operation(runtime, key, origin, shape):
    _, _, api, coordinator = runtime
    await setup_h300(runtime, {"PowerSwitch": 0, key: 0})
    if origin != "known":
        coordinator._h300_timing.clear()
    coordinator.devices[0]["productKey"] = {
        "list": H300_PRODUCT_KEY, "conflict": Z120_PRODUCT_KEY,
    }.get(origin)
    coordinator.device_infos["unit"] = (
        {"productKey": H300_PRODUCT_KEY} if origin in ("detail", "conflict") else {}
    )
    values = {
        "single": {key: 1},
        "group": dict.fromkeys(H300_SETTINGS, 1),
        "mixed": {"PowerSwitch": 1, key: 1},
        "optimistic": {"PowerSwitch": 1},
    }[shape]
    api.get_device_properties.reset_mock()
    with patch.object(coordinator, "async_set_updated_data") as publish:
        with pytest.raises(HomeAssistantError) as error:
            await coordinator.async_set_device_properties(
                "unit", values, optimistic_values={key: 1} if shape == "optimistic" else None
            )
        publish.assert_not_called()
    assert error.value.translation_key == "h300_settings_read_only"
    assert not coordinator._property_state._pending
    api.get_device_properties.assert_not_awaited()
    api.set_device_properties.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("key", H300_SETTINGS)
async def test_h300_guard_covers_legacy_helper_and_cached_model(runtime, key):
    from custom_components.air352.entity import async_set_device_properties

    _, _, api, coordinator = runtime
    _, switches = await setup_h300(runtime, {key: 0})
    with patch.object(coordinator, "async_set_device_properties", None):
        with pytest.raises(HomeAssistantError) as error:
            await async_set_device_properties(coordinator, "unit", {key: 1})
        assert error.value.translation_key == "h300_settings_read_only"
    coordinator.devices.clear()
    coordinator.device_infos.clear()
    coordinator._h300_timing.clear()
    with pytest.raises(HomeAssistantError):
        await switches[0].async_turn_on()
    api.set_device_properties.assert_not_awaited()


@pytest.mark.asyncio
async def test_h300_guard_is_device_specific(runtime):
    _, _, api, coordinator = runtime
    await setup_h300(runtime, {"SmartModeSwitch": 0})
    coordinator.devices.append({"iotId": "peer", "productKey": "legacy"})
    await coordinator.async_set_device_properties("peer", {"SmartModeSwitch": 1})
    api.set_device_properties.assert_awaited_once_with("peer", {"SmartModeSwitch": 1})


@pytest.mark.asyncio
@pytest.mark.parametrize("stamp", [None, 1_800_000_000, 1_800_000_001])
async def test_h300_concurrent_reports_and_calls_never_write(runtime, stamp):
    _, _, api, coordinator = runtime
    initial = {key: {"value": 0, "time": 1_800_000_000} for key in H300_SETTINGS}
    _, switches = await setup_h300(runtime, initial)
    field = {"value": 1}
    if stamp is not None:
        field["time"] = stamp
    results = await asyncio.gather(
        *(item.async_turn_on() for item in switches),
        coordinator._async_handle_mobile_message("thing/properties", {"params": {
            "iotId": "unit", "items": {"AirDryingSwitch": field},
        }}),
        return_exceptions=True,
    )
    assert len(results) == 4 and results[-1] is None
    for result in results[:-1]:
        assert isinstance(result, HomeAssistantError)
        assert result.translation_key == "h300_settings_read_only"
    assert coordinator.data["unit"]["AirDryingSwitch"] == field
    assert not coordinator._property_state._pending
    api.set_device_properties.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("push_first", [False, True])
@pytest.mark.parametrize("ms_first", [False, True])
async def test_h300_mixed_epoch_units_preserve_order_and_raw_time(runtime, push_first, ms_first):
    _, _, api, coordinator = runtime
    _, switches = await setup_h300(runtime, {"AirDryingSwitch": 0})
    epoch = 1_800_000_000

    async def report(push, value, stamp):
        fields = {"AirDryingSwitch": {"value": value, "time": str(stamp)}}
        if push:
            await coordinator._async_handle_mobile_message(
                "thing/properties", {"params": {"iotId": "unit", "items": fields}}
            )
        else:
            api.get_device_properties.return_value = fields
            await coordinator.async_refresh()

    first = epoch * 1000 + 999 if ms_first else epoch
    second = epoch + 1 if ms_first else epoch * 1000 + 1
    await report(push_first, 0, first)
    await report(not push_first, 1, second)
    await report(push_first, 0, first)
    assert switches[0].is_on is True
    assert coordinator.data["unit"]["AirDryingSwitch"]["time"] == str(second)
    api.set_device_properties.assert_not_awaited()


def test_timing_separates_presence_from_age_and_compares_milliseconds():
    from custom_components.air352.report_timing import ReportTiming

    timing = ReportTiming()
    key = "AirDryingSwitch"
    assert timing.summary()["last_report_fields"] == {}
    for prop, expected in (
        ({"time": 1_800_000_000}, "first"),
        (None, "absent"),
        ({"time": "1800000000000"}, "unchanged"),
        ({"time": 1_800_000_000_001}, "advanced"),
        ({"time": 1_800_000_000}, "regressed"),
        ({"value": 1}, "missing_time"),
        ({"time": "invalid"}, "invalid_time"),
    ):
        timing.observe({} if prop is None else {key: prop})
        summary = timing.summary()
        assert summary["last_report_fields"] == {"drying": expected}
        assert (summary["last_seen_field_age_seconds"]["drying"] is None) == (
            expected in ("missing_time", "invalid_time")
        )


@pytest.mark.asyncio
async def test_h300_overview_and_late_read_only_switches_in_registry(runtime):
    """Register actual HA platforms and check the seven overview states offline."""
    import logging
    from datetime import timedelta

    from homeassistant import loader
    from homeassistant.helpers import (
        area_registry, device_registry, entity, entity_platform,
        entity_registry, restore_state, translation,
    )

    hass, entry, api, coordinator = runtime
    loader.async_setup(hass)
    for module in (entity, translation, device_registry):
        if hasattr(module, "async_setup"):
            module.async_setup(hass)
    await hass.config_entries.async_initialize()
    for module in (area_registry, device_registry, entity_registry, restore_state):
        if hasattr(module, "async_load"):
            await module.async_load(hass)
    hass.config_entries._entries[entry.entry_id] = entry
    api.get_device_list.return_value = [
        {"iotId": "unit", "categoryKey": "humidifier", "productName": "Synthetic"}
    ]
    api.get_device_info.return_value = {"productKey": H300_PRODUCT_KEY}
    api.get_device_properties.return_value = {}
    api.set_device_properties = AsyncMock()
    await start_coordinator(coordinator)
    hass.data[DOMAIN] = {entry.entry_id: coordinator}
    # The existing overview opted into WorkMode. Keep new-install defaults intact.
    registry = entity_registry.async_get(hass)
    registry.async_get_or_create("select", DOMAIN, "unit_WorkMode", config_entry=entry)
    platforms = {}
    for domain, module in (("sensor", sensor), ("switch", switch), ("select", select)):
        options = dict(
            hass=hass, logger=logging.getLogger(__name__), domain=domain,
            platform_name=DOMAIN, platform=module, scan_interval=timedelta(seconds=60),
            entity_namespace=None,
        )
        params = inspect.signature(entity_platform.EntityPlatform).parameters
        platform = entity_platform.EntityPlatform(**{k: v for k, v in options.items() if k in params})
        platform.config_entry = entry
        platforms[domain] = platform
        add = getattr(platform, "_async_schedule_add_entities_for_entry",
                      platform._async_schedule_add_entities)
        await module.async_setup_entry(hass, entry, add)
    object.__setattr__(entry, "state", ConfigEntryState.LOADED)
    await hass.async_block_till_done()

    def lookup(domain, prop):
        return registry.async_get_entity_id(domain, DOMAIN, "unit_" + prop)

    api.get_device_properties.return_value = {
        "PowerSwitch": 1, "HumidificationFunction": 1, "WorkMode": 1,
        "CurrentTemperature": 23, "RelativeHumidity": 50, "surplusWater": 65,
        "PM25": 8, **dict.fromkeys(H300_SETTINGS, 0),
    }
    await coordinator.async_refresh()
    await hass.async_block_till_done()
    api.get_device_properties.reset_mock()
    for key in H300_SETTINGS:
        item = platforms["switch"].entities[lookup("switch", key)]
        with pytest.raises(HomeAssistantError) as failure:
            await item.async_toggle()
        assert failure.value.translation_key == "h300_settings_read_only"
        assert hass.states.get(item.entity_id).state == "off"
    await coordinator._async_handle_mobile_message("thing/properties", {"params": {
        "iotId": "unit", "items": dict.fromkeys(H300_SETTINGS, 1),
    }})
    await hass.async_block_till_done()
    for key in H300_SETTINGS:
        assert hass.states.get(lookup("switch", key)).state == "on"
    for domain, prop, expected in (
        ("switch", "PowerSwitch", "on"), ("switch", "HumidificationFunction", "on"),
        ("select", "WorkMode", "auto"), ("sensor", "CurrentTemperature", "23"),
        ("sensor", "RelativeHumidity", "50"), ("sensor", "surplusWater", "65"),
        ("sensor", "PM25", "8"),
    ):
        state = hass.states.get(lookup(domain, prop))
        assert state is not None, prop
        assert state.state == expected, prop
    api.get_device_properties.assert_not_awaited()
    api.set_device_properties.assert_not_awaited()
    for platform in platforms.values():
        await platform.async_reset()
    await entry._async_process_on_unload(hass)
    assert not coordinator._listeners


@pytest.mark.asyncio
@pytest.mark.parametrize("listed,detail", [
    (None, None), (" ", None), (None, TimeoutError()), (Z120_PRODUCT_KEY, H300_PRODUCT_KEY),
    (H300_PRODUCT_KEY, Z120_PRODUCT_KEY),
])
async def test_uncertain_model_blocks_queries_at_startup_and_before_control(runtime, listed, detail):
    hass, entry, api, coordinator = runtime
    api.get_device_list.return_value = [
        {"iotId": "unit", "categoryKey": "humidifier", "productKey": listed}
    ]
    if isinstance(detail, Exception):
        api.get_device_info.side_effect = detail
    else:
        api.get_device_info.return_value = {"productKey": detail}
    api.get_device_properties.return_value = dict.fromkeys(H300_SETTINGS, 0)
    api.request_z120_property_report = AsyncMock()
    api.request_z120_settings_report = AsyncMock()
    api.set_device_properties = AsyncMock()
    await start_coordinator(coordinator)
    hass.data[DOMAIN] = {entry.entry_id: coordinator}
    switches = []
    await switch.async_setup_entry(hass, entry, switches.extend)
    smart = next(item for item in switches if item.entity_description.key == "SmartModeSwitch")
    with pytest.raises(HomeAssistantError):
        await smart.async_toggle()
    with pytest.raises(HomeAssistantError):
        await coordinator.async_query_z120_settings("unit")
    for key in (*H300_SETTINGS, "ResearchAllProperty", "SetResearchAll"):
        with pytest.raises(HomeAssistantError):
            await coordinator.async_set_device_properties("unit", {key: 1})
    api.request_z120_property_report.assert_not_awaited()
    api.request_z120_settings_report.assert_not_awaited()
    api.set_device_properties.assert_not_awaited()
    assert not coordinator._property_state._pending
    assert bool(coordinator.h300_report_health()) == (H300_PRODUCT_KEY in (listed, detail))


@pytest.mark.asyncio
@pytest.mark.parametrize("key", ["illumination", "NegativegroupSwitch", "HumidificationFunction"])
@pytest.mark.parametrize("initial", [0, 1])
async def test_conflict_blocks_h300_profile_switches_before_any_side_effect(runtime, key, initial):
    _, _, api, coordinator = runtime
    api.get_device_info.return_value = {"productKey": Z120_PRODUCT_KEY}
    api.request_z120_property_report = AsyncMock()
    api.request_z120_settings_report = AsyncMock()
    _, entities = await setup_h300(runtime, {key: initial})
    entity = next(item for item in entities if item.entity_description.key == key)
    api.get_device_properties.assert_awaited_once()
    with patch.object(coordinator, "async_set_updated_data") as publish:
        for action in (entity.async_turn_on, entity.async_turn_off, entity.async_toggle):
            with pytest.raises(HomeAssistantError) as error:
                await action()
            assert error.value.translation_key == "air352_model_uncertain"
            assert entity.is_on is bool(initial)
        with pytest.raises(HomeAssistantError):
            await coordinator.async_set_device_properties(
                "unit", {key: 1 - initial, "PowerSwitch": 1}
            )
        publish.assert_not_called()
    api.get_device_properties.assert_awaited_once()
    api.request_z120_settings_report.assert_not_awaited()
    api.request_z120_property_report.assert_not_awaited()
    api.set_device_properties.assert_not_awaited()
    assert not coordinator._property_state._pending


@pytest.mark.asyncio
async def test_z120_delayed_query_rechecks_model(runtime):
    _, _, api, coordinator = runtime
    coordinator.devices = [{"iotId": "unit", "productKey": Z120_PRODUCT_KEY}]
    api.request_z120_settings_report = AsyncMock()

    async def change_detail(delay):
        coordinator.device_infos["unit"] = {"productKey": H300_PRODUCT_KEY}

    with patch("custom_components.air352.coordinator.asyncio.sleep", change_detail):
        await coordinator._async_request_z120_settings_report("unit")
    assert coordinator.device_infos
    api.request_z120_settings_report.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("field", [
    "WorkMode", "WindSpeed", "windspeed", "targetHumidity",
    "MicrowaveSensor", "PM25ThresholdOn",
    "illumination", "NegativegroupSwitch", "HumidificationFunction",
])
async def test_model_specific_controls_blocked_on_conflict(runtime, field):
    _, _, api, coordinator = runtime
    await setup_h300(runtime, {field: 0})
    coordinator.device_infos["unit"] = {"productKey": Z120_PRODUCT_KEY}
    with pytest.raises(HomeAssistantError) as error:
        await coordinator.async_set_device_properties("unit", {field: 1, "PowerSwitch": 1})
    assert error.value.translation_key == "air352_model_uncertain"
    api.set_device_properties.assert_not_awaited()
    assert not coordinator._property_state._pending


@pytest.mark.asyncio
@pytest.mark.parametrize("source", ["rest", "push"])
@pytest.mark.parametrize("stamp", [
    None, "bad", " 1799999999000 ", 0, 90_000, 1_800_000_000, False, float("nan"),
])
async def test_invalid_or_repeated_time_does_not_confirm_power(runtime, source, stamp):
    _, _, api, coordinator = runtime
    _, switches = await setup_h300(runtime, {"PowerSwitch": {"value": 0, "time": 1_800_000_000}})
    with patch("custom_components.air352.state.time") as clock:
        clock.monotonic.return_value = 10
        clock.time.return_value = 1_800_000_001
        await switches[0].async_turn_on()
        echo = {"PowerSwitch": {"value": 1, "time": stamp}}
        if source == "rest":
            api.get_device_properties.return_value = echo
            await coordinator.async_refresh()
        else:
            await coordinator._async_handle_mobile_message(
                "thing/properties", {"params": {"iotId": "unit", "items": echo}}
            )
        assert coordinator._property_state._pending
        clock.monotonic.return_value = 26
        api.get_device_properties.return_value = {"PM25": 10}
        await coordinator.async_refresh()
        assert switches[0].is_on is False


@pytest.mark.asyncio
async def test_untimed_frame_preserves_last_ordering_evidence(runtime):
    _, _, api, coordinator = runtime
    _, switches = await setup_h300(runtime, {"PowerSwitch": {"value": 0, "time": 1_800_000_000}})
    api.get_device_properties.return_value = {"PowerSwitch": 0}
    await coordinator.async_refresh()
    api.get_device_properties.return_value = {"PowerSwitch": {"value": 1, "time": 1_799_999_999}}
    await coordinator.async_refresh()
    assert switches[0].is_on is False
    with patch("custom_components.air352.state.time") as clock:
        clock.monotonic.return_value = 10
        clock.time.return_value = 1_800_000_001
        await switches[0].async_turn_on()
        api.get_device_properties.return_value = {"PowerSwitch": 1}
        await coordinator.async_refresh()
        assert coordinator._property_state._pending
        api.get_device_properties.return_value = {
            "PowerSwitch": {"value": 1, "time": " 1800000001001 "}
        }
        await coordinator.async_refresh()
        assert not coordinator._property_state._pending
        assert switches[0].is_on is True


@pytest.mark.asyncio
async def test_rest_receipt_precedes_slower_device(runtime):
    _, _, api, coordinator = runtime
    api.get_device_list.return_value = [
        {"iotId": name, "productKey": H300_PRODUCT_KEY} for name in ("fast", "slow")
    ]
    ready = asyncio.Event()
    with patch("custom_components.air352.report_timing.time") as clock:
        clock.monotonic.return_value = 10
        clock.time.return_value = 1_800_000_000

        async def respond(name):
            if name == "fast":
                ready.set()
            else:
                await ready.wait()
                await asyncio.sleep(0)
                clock.monotonic.return_value = 20
            return {"PM25": 10}

        api.get_device_properties.side_effect = respond
        await start_coordinator(coordinator)
        rows = coordinator.h300_report_health()
        assert [row["rest"]["last_received_seconds_ago"] for row in rows] == [10, 0]


@pytest.mark.asyncio
async def test_h300_only_unconfirmed_switch_reverts_after_timeout(runtime):
    """A late refresh may undo a pending write without changing a confirmed one."""
    _, _, api, coordinator = runtime
    _, switches = await setup_h300(
        runtime, {"ChildLockSwitch": 0, "HumidificationFunction": 0, "SmartModeSwitch": 0}
    )
    settings = {s.entity_description.key: s for s in switches}
    lock = settings["ChildLockSwitch"]
    humidification = settings["HumidificationFunction"]
    with patch("custom_components.air352.state.time") as clock:
        clock.monotonic.return_value = 10
        clock.time.return_value = 100
        await lock.async_turn_on()
        clock.monotonic.return_value = 11
        clock.time.return_value = 101
        await humidification.async_turn_on()
        api.get_device_properties.return_value = {"HumidificationFunction": 1}
        await coordinator.async_refresh()
        api.get_device_properties.return_value = {"PM25": 8}
        clock.monotonic.return_value = 24
        await coordinator.async_refresh()
        assert lock.is_on is humidification.is_on is True
        clock.monotonic.return_value = 32
        await coordinator.async_refresh()
        assert lock.is_on is False
        assert humidification.is_on is True
        assert settings["SmartModeSwitch"].is_on is False
    assert api.set_device_properties.await_count == 2


@pytest.mark.asyncio
async def test_sensor_goes_unavailable_on_failed_poll_and_recovers(runtime):
    _, _, api, coordinator = runtime
    sensors, _ = await setup_h300(runtime, {"PM25": {"value": 12}})
    assert sensors[0].available
    api.get_device_properties.side_effect = Air352ConnectionError("offline")
    await coordinator.async_refresh()
    assert not sensors[0].available
    api.get_device_properties.side_effect = None
    api.get_device_properties.return_value = {"PM25": {"value": 7}}
    await coordinator.async_refresh()
    assert sensors[0].available and sensors[0].native_value == 7


@pytest.mark.asyncio
async def test_binary_switch_state_is_not_python_truthiness(runtime):
    _, _, api, coordinator = runtime
    _, switches = await setup_h300(runtime, {"PowerSwitch": {"value": "0"}})
    for raw, expected in (
        ("0", False), (" 1 ", True), (0, False), (1, True), (True, True),
        (False, False), (None, None), ("bad", None), (2, None), ({}, None),
    ):
        api.get_device_properties.return_value = {"PowerSwitch": {"value": raw}}
        await coordinator.async_refresh()
        assert switches[0].is_on is expected, raw
    api.set_device_properties.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("initial, report", [(0, "1"), (1, " 0 ")])
async def test_string_switch_report_survives_later_partial_refresh(runtime, initial, report):
    _, _, api, coordinator = runtime
    _, switches = await setup_h300(runtime, {"PowerSwitch": initial})
    power = switches[0]
    with patch("custom_components.air352.state.time") as clock:
        clock.monotonic.return_value = 10
        clock.time.return_value = 100
        if initial:
            await power.async_turn_off()
        else:
            await power.async_turn_on()
        clock.monotonic.return_value = 11
        await coordinator._async_handle_mobile_message(
            "thing/properties",
            {"params": {"iotId": "unit", "items": {"PowerSwitch": report}}},
        )
        clock.monotonic.return_value = 26
        api.get_device_properties.return_value = {"PM25": 10}
        await coordinator.async_refresh()
    expected = not initial
    assert power.is_on is expected
    api.set_device_properties.assert_awaited_once_with("unit", {"PowerSwitch": 1 - initial})


@pytest.mark.asyncio
@pytest.mark.parametrize("speed_key", ["WindSpeed", "windspeed"])
async def test_z120_fan_agrees_with_controls_on_string_reports(runtime, speed_key):
    hass, entry, api, coordinator = runtime
    api.get_device_list.return_value = [
        {"iotId": "unit", "categoryKey": "AirPurifier", "productKey": Z120_PRODUCT_KEY}
    ]
    api.get_device_properties.return_value = {"PowerSwitch": 1, speed_key: 1, "WorkMode": 4}
    api.set_device_properties = AsyncMock()
    with patch.object(coordinator, "_async_request_active_reports", AsyncMock()):
        await start_coordinator(coordinator)
    hass.data[DOMAIN] = {entry.entry_id: coordinator}
    fans, switches = [], []
    await fan.async_setup_entry(hass, entry, fans.extend)
    await switch.async_setup_entry(hass, entry, switches.extend)
    await fans[0].async_set_preset_mode("gear_3")
    await switches[0].async_turn_off()
    await coordinator._async_handle_mobile_message(
        "thing/properties",
        {"params": {"iotId": "unit", "items": {
            "PowerSwitch": "0", speed_key: "3", "WorkMode": "4",
        }}},
    )
    assert switches[0].is_on is fans[0].is_on is False
    assert fans[0].preset_mode == "gear_3"
    assert fans[0].percentage == 50
    assert not coordinator._property_state._pending


@pytest.mark.asyncio
@pytest.mark.parametrize("report", ["55", "55.0", 55, "55.5", "bad"])
async def test_h300_humidity_confirmation_survives_partial_update(runtime, report):
    hass, entry, api, coordinator = runtime
    await setup_h300(runtime, {"targetHumidity": 50.0})
    numbers = []
    await number.async_setup_entry(hass, entry, numbers.extend)
    with patch("custom_components.air352.state.time") as clock:
        clock.monotonic.return_value = 10
        clock.time.return_value = 100
        await numbers[0].async_set_native_value(55)
        clock.monotonic.return_value = 11
        await coordinator._async_handle_mobile_message(
            "thing/properties",
            {"params": {"iotId": "unit", "items": {"targetHumidity": report}}},
        )
        clock.monotonic.return_value = 26
        api.get_device_properties.return_value = {"PM25": 10}
        await coordinator.async_refresh()
    assert numbers[0].native_value == (50 if report in ("55.5", "bad") else 55)
    api.set_device_properties.assert_awaited_once_with("unit", {"targetHumidity": 55.0})


@pytest.mark.asyncio
async def test_h300_gear_does_not_imply_power_on_with_real_coordinator(runtime):
    hass, entry, api, coordinator = runtime
    _, switches = await setup_h300(
        runtime, {"PowerSwitch": 0, "WorkMode": 1, "WindSpeed": 1}
    )
    selects = []
    await select.async_setup_entry(hass, entry, selects.extend)
    gear = next(e for e in selects if e.translation_key == "manual_gear")
    await gear.async_select_option("gear_3")
    api.set_device_properties.assert_awaited_once_with(
        "unit", {"WindSpeed": 3, "WorkMode": 4}
    )
    assert switches[0].is_on is False
    assert ("unit", "PowerSwitch") not in coordinator._property_state._pending


@pytest.mark.asyncio
async def test_h300_partial_gear_confirmation_expires_only_missing_speed(runtime):
    hass, entry, api, coordinator = runtime
    _, switches = await setup_h300(
        runtime, {"PowerSwitch": 0, "WorkMode": 1, "WindSpeed": 1}
    )
    selects = []
    await select.async_setup_entry(hass, entry, selects.extend)
    gear = next(e for e in selects if e.translation_key == "manual_gear")
    with patch("custom_components.air352.state.time") as clock:
        clock.monotonic.return_value = 10
        clock.time.return_value = 100
        await gear.async_select_option("gear_3")
        clock.monotonic.return_value = 11
        await coordinator._async_handle_mobile_message(
            "thing/properties",
            {"params": {"iotId": "unit", "items": {"WorkMode": 4}}},
        )
        api.get_device_properties.return_value = {"PM25": 10}
        clock.monotonic.return_value = 24
        await coordinator.async_refresh()
        assert gear.current_option == "gear_3"
        clock.monotonic.return_value = 25
        await coordinator.async_refresh()
        assert gear.current_option == "gear_1"
        assert switches[0].is_on is False
        assert not coordinator._property_state._pending
        api.get_device_properties.return_value = {"WindSpeed": 3}
        await coordinator.async_refresh()
        assert gear.current_option == "gear_3"
    api.set_device_properties.assert_awaited_once_with(
        "unit", {"WindSpeed": 3, "WorkMode": 4}
    )


@pytest.mark.asyncio
async def test_cancelled_command_restores_previous_state(runtime):
    _, _, api, coordinator = runtime
    _, switches = await setup_h300(runtime, {"PowerSwitch": 0})
    api.set_device_properties.side_effect = asyncio.CancelledError
    with pytest.raises(asyncio.CancelledError):
        await switches[0].async_turn_on()
    assert switches[0].is_on is False
    assert not coordinator._property_state._pending


@pytest.mark.asyncio
@pytest.mark.parametrize("initial", [{}, {"PM25": 12}])
async def test_h300_discovers_late_properties_once_after_rest_and_push(runtime, initial):
    _, _, api, coordinator = runtime
    sensors, switches = await setup_h300(runtime, initial)
    assert len(sensors) == len(initial)
    assert not switches
    api.get_device_properties.return_value = {
        "PM25": 10, "PowerSwitch": 0, "unrelated": 0
    }
    await coordinator.async_refresh()
    await coordinator.async_refresh()
    assert [e.entity_description.key for e in sensors] == ["PM25"]
    assert [e.entity_description.key for e in switches] == ["PowerSwitch"]
    for value in (1, 0):
        await coordinator._async_handle_mobile_message(
            "thing/properties",
            {"params": {"iotId": "unit", "items": {
                "surplusWater": 50, "illumination": value, "unknown": 1,
            }}},
        )
    assert [e.entity_description.key for e in sensors] == ["PM25", "surplusWater"]
    assert [e.entity_description.key for e in switches] == ["PowerSwitch", "illumination"]
    assert not switches[-1].entity_registry_enabled_default
    assert switches[-1].is_on is False
    api.set_device_properties.assert_not_awaited()


@pytest.mark.asyncio
async def test_h300_late_properties_respect_product_and_unload(runtime):
    hass, entry, api, coordinator = runtime
    api.get_device_list.return_value = [
        {"iotId": "one", "categoryKey": "humidifier"},
        {"iotId": "two", "categoryKey": "humidifier", "productKey": "other"},
    ]
    api.get_device_info.return_value = {"productKey": H300_PRODUCT_KEY}
    api.get_device_properties.return_value = {}
    await start_coordinator(coordinator)
    hass.data[DOMAIN] = {entry.entry_id: coordinator}
    switches, unload = [], []
    with patch.object(entry, "async_on_unload", side_effect=unload.append):
        await switch.async_setup_entry(hass, entry, switches.extend)
    api.get_device_properties.return_value = {"AirDryingSwitch": 1}
    await coordinator.async_refresh()
    assert [s.unique_id for s in switches] == ["one_AirDryingSwitch"]
    assert len(unload) == 1
    unload[0]()
    api.get_device_properties.return_value = {"NegativegroupSwitch": 1}
    await coordinator.async_refresh()
    assert len(switches) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "failure",
    [
        Air352ApiError(500, "gateway timeout"),
        Air352ConnectionError("offline"),
        TimeoutError(),
        aiohttp.ClientConnectionError(),
    ],
)
async def test_bootstrap_outage_becomes_native_ha_retry(runtime, failure):
    _, _, api, coordinator = runtime
    api.authenticate.side_effect = failure
    with pytest.raises(ConfigEntryNotReady):
        await start_coordinator(coordinator)
    api.authenticate.side_effect = None
    await start_coordinator(coordinator)
    assert coordinator.last_update_success
    assert coordinator.data["synthetic-device"]["PM25"]["value"] == 12


@pytest.mark.asyncio
async def test_bad_credentials_start_reauth_instead_of_retry(runtime):
    _, _, api, coordinator = runtime
    api.authenticate.side_effect = Air352AuthError("invalid credentials")
    with pytest.raises(ConfigEntryAuthFailed):
        await start_coordinator(coordinator)


@pytest.mark.asyncio
async def test_complete_read_failure_is_not_reported_as_healthy(runtime):
    _, _, api, coordinator = runtime
    await start_coordinator(coordinator)
    api.get_device_properties.side_effect = Air352ConnectionError("offline")
    await coordinator.async_refresh()
    assert not coordinator.last_update_success
    assert isinstance(coordinator.last_exception, UpdateFailed)
    assert coordinator.data["synthetic-device"]["PM25"]["value"] == 12
    api.get_device_properties.side_effect = None
    api.get_device_properties.return_value = {"PM25": {"value": 13}}
    await coordinator.async_refresh()
    assert coordinator.last_update_success
    assert coordinator.data["synthetic-device"]["PM25"]["value"] == 13


@pytest.mark.asyncio
async def test_first_read_failure_retries_instead_of_creating_empty_entities(runtime):
    _, _, api, coordinator = runtime
    api.get_device_properties.side_effect = Air352ConnectionError("offline")
    with pytest.raises(ConfigEntryNotReady):
        await start_coordinator(coordinator)


@pytest.mark.asyncio
async def test_gather_does_not_swallow_authentication_failure(runtime):
    _, _, api, coordinator = runtime
    api.get_device_properties.side_effect = Air352AuthError("rejected session")
    with pytest.raises(ConfigEntryAuthFailed):
        await start_coordinator(coordinator)


@pytest.mark.asyncio
async def test_one_unavailable_device_does_not_disable_healthy_devices(runtime):
    _, _, api, coordinator = runtime
    coordinator.devices = [{"iotId": "good"}, {"iotId": "offline"}]
    api.get_device_properties.side_effect = [
        {"PM25": {"value": 14}},
        Air352ConnectionError("offline"),
    ]
    data = await coordinator._async_update_data()
    assert data["good"]["PM25"]["value"] == 14


@pytest.mark.asyncio
async def test_partial_outage_hides_only_failed_device_until_report(runtime):
    hass, entry, api, coordinator = runtime
    api.get_device_list.return_value = [
        {"iotId": name, "categoryKey": "humidifier", "productKey": H300_PRODUCT_KEY}
        for name in ("first", "second")
    ]
    api.get_device_properties.return_value = {"PM25": 12, "PowerSwitch": 0}
    await start_coordinator(coordinator)
    hass.data[DOMAIN] = {entry.entry_id: coordinator}
    sensors, switches = [], []
    await sensor.async_setup_entry(hass, entry, sensors.extend)
    await switch.async_setup_entry(hass, entry, switches.extend)
    api.get_device_properties.side_effect = [
        {"PM25": 7}, Air352ConnectionError("offline")
    ]
    await coordinator.async_refresh()
    assert coordinator.last_update_success
    assert sensors[0].available and sensors[0].native_value == 7
    assert switches[0].available
    assert not sensors[1].available
    assert not switches[1].available
    for name in ("first", "second"):
        await coordinator._async_handle_mobile_message(
            "thing/properties",
            {"params": {"iotId": name, "items": {"PM25": 12}}},
        )
        assert sensors[1].available is (name == "second")
    assert switches[1].available
    assert sensors[1].native_value == 12


@pytest.mark.asyncio
async def test_cancelled_device_poll_propagates(runtime):
    _, _, api, coordinator = runtime
    await start_coordinator(coordinator)
    api.get_device_properties.side_effect = asyncio.CancelledError
    with pytest.raises(asyncio.CancelledError):
        await coordinator._async_update_data()


@pytest.mark.asyncio
@pytest.mark.parametrize("value", [12, 15])
@pytest.mark.parametrize("all_fail", [True, False])
async def test_push_while_poll_pending_wins_over_failed_poll(runtime, value, all_fail):
    _, _, api, coordinator = runtime
    api.get_device_list.return_value = [{"iotId": "first"}, {"iotId": "second"}]
    await start_coordinator(coordinator)
    failed = asyncio.Event()
    release = asyncio.Event()

    async def poll(device):
        if device == "first":
            failed.set()
            raise Air352ConnectionError("offline")
        await release.wait()
        if all_fail:
            raise Air352ConnectionError("offline")
        return {"PM25": 10}

    api.get_device_properties.side_effect = poll
    task = asyncio.create_task(coordinator.async_refresh())
    try:
        await asyncio.wait_for(failed.wait(), 2)
        await coordinator._async_handle_mobile_message(
            "thing/properties",
            {"params": {"iotId": "first", "items": {"PM25": value}}},
        )
    finally:
        release.set()
        await task
    assert coordinator.last_update_success
    assert coordinator.data["first"]["PM25"]["value"] == value
    assert ("second" in coordinator.data) is not all_fail


@pytest.mark.asyncio
async def test_late_z120_reports_add_entities_once_without_duplicate_power(runtime):
    hass, entry, api, coordinator = runtime
    api.get_device_list.return_value = [
        {"iotId": "one", "categoryKey": "AirPurifier", "productKey": Z120_PRODUCT_KEY},
        {"iotId": "two", "categoryKey": "AirPurifier", "productKey": "other"},
    ]
    api.get_device_properties.side_effect = [Air352ConnectionError("offline"), {}]
    with patch.object(coordinator, "_async_request_active_reports", AsyncMock()):
        await start_coordinator(coordinator)
    hass.data[DOMAIN] = {entry.entry_id: coordinator}
    sensors, switches = [], []
    await sensor.async_setup_entry(hass, entry, sensors.extend)
    await switch.async_setup_entry(hass, entry, switches.extend)
    assert not sensors
    assert [s.unique_id for s in switches] == ["one_PowerSwitch"]
    for device in ("two", "one", "one"):
        await coordinator._async_handle_mobile_message(
            "thing/properties",
            {"params": {"iotId": device, "items": {
                "PowerSwitch": 0, "PM25": 7, "MicrowaveSensor": 1,
            }}},
        )
    assert [s.unique_id for s in sensors] == ["one_PM25"]
    assert [s.unique_id for s in switches] == ["one_PowerSwitch", "one_MicrowaveSensor"]


@pytest.mark.asyncio
async def test_shutdown_cancels_native_coordinator_and_push(runtime):
    _, _, _, coordinator = runtime
    channel = SimpleNamespace(async_stop=AsyncMock())
    coordinator._mobile_channel = channel
    await coordinator.async_shutdown()
    assert coordinator._shutdown_requested
    assert coordinator._mobile_channel is None
    channel.async_stop.assert_awaited_once()


@pytest.mark.asyncio
async def test_rejected_push_binding_forces_only_one_new_login(runtime):
    hass, _, api, _ = runtime
    channel = Air352MobileChannel(
        hass, api, "synthetic-account", AsyncMock(), AsyncMock()
    )
    channel._async_publish_account_bind = AsyncMock()
    await channel._async_reauthenticate_and_bind()
    await channel._async_reauthenticate_and_bind()
    api.authenticate.assert_awaited_once_with(force=True)
    channel._async_publish_account_bind.assert_awaited_once()


@pytest.mark.asyncio
async def test_failed_setup_releases_background_resources(runtime):
    hass, entry, _, _ = runtime
    failed = SimpleNamespace(
        async_setup=AsyncMock(),
        async_config_entry_first_refresh=AsyncMock(),
        async_start_push=AsyncMock(),
        async_shutdown=AsyncMock(),
    )
    with (
        patch("custom_components.air352.Air352Coordinator", return_value=failed),
        patch("custom_components.air352.Air352ApiClient"),
        patch("custom_components.air352.async_get_clientsession"),
        patch.object(
            hass.config_entries,
            "async_forward_entry_setups",
            side_effect=RuntimeError("platform failed"),
        ),
        pytest.raises(RuntimeError),
    ):
        await async_setup_entry(hass, entry)
    failed.async_shutdown.assert_awaited_once()
    assert entry.entry_id not in hass.data["air352"]


def client():
    return Air352ApiClient(Mock(), "synthetic-account", "synthetic-password")


@pytest.mark.asyncio
async def test_concurrent_expired_requests_share_one_authentication():
    api = client()

    async def authenticate():
        await asyncio.sleep(0)
        api._iot_token = "synthetic-new-token"
        api._iot_token_ts = __import__("time").time()
        api._iot_token_expire = 72000

    api._authenticate = AsyncMock(side_effect=authenticate)
    await asyncio.gather(*(api.ensure_authenticated() for _ in range(8)))
    api._authenticate.assert_awaited_once()


@pytest.mark.asyncio
async def test_force_authentication_refreshes_a_locally_valid_session():
    api = client()
    api._iot_token = "synthetic-rejected-token"
    api._iot_token_ts = __import__("time").time()
    api._iot_token_expire = 72000
    api._authenticate = AsyncMock()
    await api.ensure_authenticated()
    api._authenticate.assert_not_awaited()
    await api.authenticate(force=True)
    api._authenticate.assert_awaited_once()


@pytest.mark.asyncio
async def test_concurrent_failed_authentication_is_rate_limited_then_recovers():
    api = client()
    api._authenticate = AsyncMock(side_effect=Air352ConnectionError("offline"))
    results = await asyncio.gather(
        *(api.ensure_authenticated() for _ in range(8)), return_exceptions=True
    )
    assert all(isinstance(r, Air352ConnectionError) for r in results)
    api._authenticate.assert_awaited_once()
    api._auth_retry_after = 0
    api._authenticate.side_effect = None
    await api.authenticate()
    assert api._authenticate.await_count == 2
    assert api._auth_failure is None


@pytest.mark.asyncio
async def test_bootstrap_auth_error_cannot_recursively_login():
    api = client()
    api._request_json = AsyncMock(
        return_value={"code": 401, "message": "invalid token"}
    )
    api.authenticate = AsyncMock()
    with pytest.raises(Air352AuthError):
        await api._ali_gw_request("/account/createSessionByAuthCode", {})
    api.authenticate.assert_not_awaited()


@pytest.mark.asyncio
async def test_session_service_timeout_does_not_invalidate_credentials():
    api = client()
    api._iot_token = "synthetic-current-token"
    api._request_json = AsyncMock(
        return_value={"code": 500, "message": "session service timeout"}
    )
    api.authenticate = AsyncMock()
    with pytest.raises(Air352ApiError):
        await api._ali_gw_request("/thing/properties/get", {}, iot_token=api._iot_token)
    api.authenticate.assert_not_awaited()
    assert api._iot_token == "synthetic-current-token"


@pytest.mark.asyncio
async def test_late_old_token_failure_does_not_overwrite_new_session():
    api = client()
    api._iot_token = "synthetic-new-token"
    api._iot_token_ts = __import__("time").time()
    api._iot_token_expire = 72000
    api._request_json = AsyncMock(
        side_effect=[
            {"code": 401, "message": "invalid token"},
            {"code": 200, "data": {}},
        ]
    )
    api._authenticate = AsyncMock()
    await api._ali_gw_request(
        "/thing/properties/get", {}, iot_token="synthetic-old-token"
    )
    api._authenticate.assert_not_awaited()
    assert api._iot_token == "synthetic-new-token"


@pytest.mark.asyncio
@pytest.mark.parametrize("stage", ["login", "oauth"])
async def test_server_errors_are_not_bad_credentials(stage):
    api = client()
    api._request_json = AsyncMock(
        return_value={"code": 500, "message": "gateway timeout"}
    )
    with pytest.raises(Air352ApiError):
        if stage == "login":
            await api.authenticate()
        else:
            await api._ali_oa_login("synthetic-access-token")


@pytest.mark.asyncio
@pytest.mark.parametrize("content", [b"<html>service unavailable</html>", b"[]"])
async def test_non_json_or_invalid_payload_becomes_connection_error(content):
    response = Mock()
    response.read = AsyncMock(return_value=content)
    cm = AsyncMock()
    cm.__aenter__.return_value = response
    api = client()
    api._session.request.return_value = cm
    with pytest.raises(Air352ConnectionError):
        await api._request_json("POST", "https://synthetic.invalid/api")


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", [TimeoutError(), aiohttp.ClientConnectionError()])
async def test_transport_failure_becomes_connection_error(failure):
    cm = AsyncMock()
    cm.__aenter__.side_effect = failure
    api = client()
    api._session.request.return_value = cm
    with pytest.raises(Air352ConnectionError):
        await api._request_json("POST", "https://synthetic.invalid/api")


@pytest.mark.asyncio
async def test_compressed_gateway_response_is_supported():
    response = Mock()
    response.read = AsyncMock(return_value=gzip.compress(b'{"code":200}'))
    cm = AsyncMock()
    cm.__aenter__.return_value = response
    api = client()
    api._session.request.return_value = cm
    assert await api._request_json("POST", "https://synthetic.invalid/api") == {
        "code": 200
    }
