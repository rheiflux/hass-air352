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
                "last_seen_field_age_seconds": {
                    "pm25": 3615, "drying": 7215, "settings_query": None,
                },
            },
            "push": {
                "reports": 1, "last_received_seconds_ago": 1,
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
    initial = {k: {"value": int(k != key), "time": 90_000} for k in H300_SETTINGS}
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

    await report({key: {"value": 1, "time": 101_000}})
    assert all(settings[k].is_on is True for k in H300_SETTINGS)
    await report({k: {"value": 0, "time": 89_000} for k in others})
    assert all(settings[k].is_on is True for k in H300_SETTINGS)
    await report({k: {"value": 0, "time": 103_000} for k in others})
    assert all(settings[k].is_on is False for k in others)
    assert settings[key].is_on is True
    api.set_device_properties.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("key", H300_SETTINGS)
@pytest.mark.parametrize("target", [0, 1])
async def test_h300_setting_waits_for_confirmation(runtime, key, target):
    _, _, api, coordinator = runtime
    before = {**dict.fromkeys(H300_SETTINGS, 0), key: 1 - target}
    _, switches = await setup_h300(runtime, before)
    setting = next(s for s in switches if s.entity_description.key == key)
    after = {**before, key: {"value": f" {target} "}}
    api.get_device_properties.side_effect = [before, before, after]
    checks = []

    async def check_pending(delay):
        checks.append(delay)
        assert setting.is_on is bool(1 - target)
        assert not coordinator._property_state._pending

    with patch("custom_components.air352.coordinator.asyncio.sleep", check_pending):
        if target:
            await setting.async_turn_on()
        else:
            await setting.async_turn_off()
    assert len(checks) == 2
    assert setting.is_on is bool(target)
    api.set_device_properties.assert_awaited_once_with("unit", {**before, key: target})


@pytest.mark.asyncio
@pytest.mark.parametrize("missing", [None, "unknown", 2, {}])
async def test_h300_incomplete_read_cannot_use_cached_settings(runtime, missing):
    _, _, api, _ = runtime
    before = dict.fromkeys(H300_SETTINGS, 0)
    _, switches = await setup_h300(runtime, before)
    reading = before.copy()
    if missing is None:
        del reading["AirDryingSwitch"]
    else:
        reading["AirDryingSwitch"] = missing
    api.get_device_properties.return_value = reading
    with pytest.raises(HomeAssistantError) as failure:
        await switches[0].async_turn_on()
    assert failure.value.translation_key == "h300_settings_incomplete"
    api.set_device_properties.assert_not_awaited()


@pytest.mark.asyncio
async def test_h300_unchanged_setting_does_not_rewrite(runtime):
    _, _, api, _ = runtime
    _, switches = await setup_h300(runtime, dict.fromkeys(H300_SETTINGS, 1))
    await switches[0].async_turn_on()
    api.set_device_properties.assert_not_awaited()


@pytest.mark.asyncio
async def test_h300_interleaved_setting_rejected_and_cancel_releases_guard(runtime):
    _, _, api, coordinator = runtime
    before = dict.fromkeys(H300_SETTINGS, 0)
    _, switches = await setup_h300(runtime, before)
    started = asyncio.Event()

    async def wait_for_device(*args):
        started.set()
        await asyncio.Event().wait()

    api.set_device_properties.side_effect = wait_for_device
    task = asyncio.create_task(switches[0].async_turn_on())
    await asyncio.wait_for(started.wait(), timeout=2)
    with pytest.raises(HomeAssistantError) as failure:
        await switches[1].async_turn_on()
    assert failure.value.translation_key == "h300_settings_busy"
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert not coordinator._h300_settings_busy
    assert all(s.is_on is False for s in switches)
    api.set_device_properties.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("conflict", [True, False])
async def test_h300_conflict_or_late_confirmation_does_not_retry(runtime, conflict):
    _, _, api, coordinator = runtime
    before = dict.fromkeys(H300_SETTINGS, 0)
    _, switches = await setup_h300(runtime, before)
    settings = {s.entity_description.key: s for s in switches}
    after = before.copy()
    if conflict:
        after.update(AirDryingSwitch=1, StandbySensorSwitch=1)
    api.get_device_properties.side_effect = [before, after, after]
    with patch("custom_components.air352.coordinator.asyncio.sleep", AsyncMock()):
        with pytest.raises(HomeAssistantError) as failure:
            await settings["AirDryingSwitch"].async_turn_on()
    reason = "conflict" if conflict else "unconfirmed"
    assert failure.value.translation_key == f"h300_settings_{reason}"
    assert not coordinator._h300_settings_busy
    assert settings["StandbySensorSwitch"].is_on is conflict
    assert settings["AirDryingSwitch"].is_on is conflict
    await coordinator._async_handle_mobile_message(
        "thing/properties", {"params": {"iotId": "unit", "items": {"AirDryingSwitch": 1}}}
    )
    assert settings["AirDryingSwitch"].is_on is True
    api.set_device_properties.assert_awaited_once_with("unit", {**before, "AirDryingSwitch": 1})


@pytest.mark.asyncio
async def test_h300_settings_preflight_rejects_older_read_than_push(runtime):
    _, _, api, coordinator = runtime
    before = dict.fromkeys(H300_SETTINGS, 0)
    before["AirDryingSwitch"] = {"time": 900, "value": 0}
    _, switches = await setup_h300(runtime, before)
    settings = {s.entity_description.key: s for s in switches}
    await coordinator._async_handle_mobile_message(
        "thing/properties",
        {"params": {"iotId": "unit", "items": {
            "AirDryingSwitch": {"time": 1000, "value": 1}
        }}},
    )
    with pytest.raises(HomeAssistantError) as failure:
        await settings["StandbySensorSwitch"].async_turn_on()
    assert failure.value.translation_key == "h300_settings_incomplete"
    assert settings["AirDryingSwitch"].is_on is True
    api.set_device_properties.assert_not_awaited()


@pytest.mark.asyncio
async def test_h300_settings_guard_is_scoped_to_device(runtime):
    _, _, api, coordinator = runtime
    before = dict.fromkeys(H300_SETTINGS, 0)
    _, switches = await setup_h300(runtime, before)
    coordinator._h300_settings_busy.add("other")
    coordinator.devices[0].pop("productKey")
    coordinator.device_infos["unit"] = {"productKey": H300_PRODUCT_KEY}
    after = {**before, switches[0].entity_description.key: 1}
    api.get_device_properties.side_effect = [before, after, after]
    with patch("custom_components.air352.coordinator.asyncio.sleep", AsyncMock()):
        await switches[0].async_turn_on()
    assert coordinator._h300_settings_busy == {"other"}
    assert api.get_device_properties.await_count == 4
    assert switches[0].is_on is True


@pytest.mark.asyncio
@pytest.mark.parametrize("phase", ["read", "write", "check"])
async def test_h300_settings_cloud_error_does_not_leave_pending(runtime, phase):
    _, _, api, coordinator = runtime
    before = dict.fromkeys(H300_SETTINGS, 0)
    _, switches = await setup_h300(runtime, before)
    error = Air352ConnectionError("offline")
    if phase == "read":
        api.get_device_properties.side_effect = error
    elif phase == "write":
        api.set_device_properties.side_effect = error
    else:
        api.get_device_properties.side_effect = [before, error]
    with patch("custom_components.air352.coordinator.asyncio.sleep", AsyncMock()):
        with pytest.raises(HomeAssistantError):
            await switches[0].async_turn_on()
    assert api.set_device_properties.await_count == int(phase != "read")
    assert switches[0].is_on is False
    assert not coordinator._h300_settings_busy
    assert not coordinator._property_state._pending


@pytest.mark.asyncio
@pytest.mark.parametrize("late_change", ["sibling", "target"])
async def test_h300_first_echo_does_not_hide_late_change(runtime, late_change):
    _, _, api, _ = runtime
    before = dict.fromkeys(H300_SETTINGS, 0)
    _, switches = await setup_h300(runtime, before)
    settings = {s.entity_description.key: s for s in switches}
    first = {**before, "AirDryingSwitch": 1}
    final = before if late_change == "target" else {**first, "StandbySensorSwitch": 1}
    api.get_device_properties.side_effect = [before, first, final]
    with patch("custom_components.air352.coordinator.asyncio.sleep", AsyncMock()) as wait:
        with pytest.raises(HomeAssistantError) as failure:
            await settings["AirDryingSwitch"].async_turn_on()
    assert sum(args.args[0] for args in wait.await_args_list) > 20
    reason = "unconfirmed" if late_change == "target" else "conflict"
    assert failure.value.translation_key == f"h300_settings_{reason}"
    assert settings["AirDryingSwitch"].is_on is bool(final["AirDryingSwitch"])
    assert settings["StandbySensorSwitch"].is_on is bool(final["StandbySensorSwitch"])
    api.set_device_properties.assert_awaited_once_with("unit", {**before, "AirDryingSwitch": 1})


@pytest.mark.asyncio
@pytest.mark.parametrize("mask", range(8))
@pytest.mark.parametrize("key", H300_SETTINGS)
async def test_h300_preserves_other_settings_if_omitted_fields_reset(runtime, key, mask):
    """Synthetic device hypothesis: an absent bit in a group is cleared."""
    _, _, api, _ = runtime
    device = {k: (mask >> i) & 1 for i, k in enumerate(H300_SETTINGS)}
    expected = {**device, key: 1 - device[key]}
    _, switches = await setup_h300(runtime, {**device, "HumidityThresholdOn": 42})
    settings = {s.entity_description.key: s for s in switches}

    async def apply_group(_, values):
        device.update({k: values.get(k, 0) for k in H300_SETTINGS})

    async def read_group(_):
        return {**device, "HumidityThresholdOn": 42}

    api.set_device_properties.side_effect = apply_group
    api.get_device_properties.side_effect = read_group
    with patch("custom_components.air352.coordinator.asyncio.sleep", AsyncMock()):
        if expected[key]:
            await settings[key].async_turn_on()
        else:
            await settings[key].async_turn_off()
    api.set_device_properties.assert_awaited_once_with("unit", expected)
    assert device == expected
    assert all(settings[k].is_on is bool(v) for k, v in expected.items())


@pytest.mark.asyncio
async def test_h300_changed_preflight_requires_a_new_decision(runtime):
    _, _, api, _ = runtime
    before = dict.fromkeys(H300_SETTINGS, 0)
    _, switches = await setup_h300(runtime, before)
    settings = {s.entity_description.key: s for s in switches}
    api.get_device_properties.return_value = {**before, "AirDryingSwitch": 1}
    with pytest.raises(HomeAssistantError) as failure:
        await settings["StandbySensorSwitch"].async_turn_on()
    assert failure.value.translation_key == "h300_settings_conflict"
    assert settings["AirDryingSwitch"].is_on is True
    api.set_device_properties.assert_not_awaited()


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
