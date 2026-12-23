import asyncio
import logging
import time
from datetime import timedelta

from homeassistant.core import HomeAssistant
from homeassistant.helpers.update_coordinator import DataUpdateCoordinator, UpdateFailed
from homeassistant.exceptions import ConfigEntryAuthFailed, HomeAssistantError

from .api import Air352ApiClient, Air352AuthError, Air352ConnectionError, Air352ApiError
from .const import (
    ACTIVE_PROPERTY_REFRESH_INTERVAL,
    ACTIVE_PROPERTY_REFRESH_SETTLE_SECONDS,
    DEFAULT_SCAN_INTERVAL,
    DOMAIN,
    H300_PRODUCT_KEY,
    Z120_COMPOSITE_SETTING_THRESHOLDS,
    Z120_PRODUCT_KEY,
)
from .mobile_channel import Air352MobileChannel
from .report_timing import ReportTiming
from .state import COMMAND_CONFIRM_TIMEOUT, PropertyState

_LOGGER = logging.getLogger(__name__)

H300_SETTINGS = frozenset({"SmartModeSwitch", "StandbySensorSwitch", "AirDryingSwitch"})


def _settings_error(reason: str) -> HomeAssistantError:
    return HomeAssistantError(
        translation_domain=DOMAIN, translation_key=f"h300_settings_{reason}"
    )


class Air352Coordinator(DataUpdateCoordinator):

    def __init__(
        self,
        hass: HomeAssistant,
        api: Air352ApiClient,
        username: str,
    ) -> None:
        super().__init__(
            hass, _LOGGER,
            name=DOMAIN,
            update_interval=timedelta(seconds=DEFAULT_SCAN_INTERVAL),
        )
        self.api = api
        self._username = username
        self.devices: list[dict] = []
        self.device_infos: dict[str, dict] = {}
        self._property_state = PropertyState()
        self._mobile_channel: Air352MobileChannel | None = None
        self._last_active_refresh: dict[str, float] = {}
        self._monotonic = time.monotonic
        self._h300_settings_busy: set[str] = set()
        self._h300_timing: dict[str, dict[str, ReportTiming]] = {}

    async def _async_setup(self) -> None:
        """Let HA's first-refresh wrapper handle retries and authentication."""
        try:
            await self.api.authenticate()
            self.devices = await self.api.get_device_list()
            tasks = [self.api.get_device_info(d["iotId"]) for d in self.devices]
            infos = await asyncio.gather(*tasks, return_exceptions=True)
            for dev, info in zip(self.devices, infos):
                if isinstance(info, dict):
                    self.device_infos[dev["iotId"]] = info
                iot_id = dev["iotId"]
                details = self.device_infos.get(iot_id, {})
                if (dev.get("productKey") or details.get("productKey")) == H300_PRODUCT_KEY:
                    self._h300_timing[iot_id] = {
                        "rest": ReportTiming(), "push": ReportTiming()
                    }
        except Air352AuthError as e:
            raise ConfigEntryAuthFailed(str(e)) from e
        except (Air352ConnectionError, Air352ApiError) as e:
            raise UpdateFailed(str(e)) from e

    def h300_report_health(self) -> list[dict]:
        """Report only source timing and channel readiness, one record per H300."""
        return [
            {
                "channel_bound": bool(self._mobile_channel and self._mobile_channel.connected),
                "rest": timing["rest"].summary(),
                "push": timing["push"].summary(),
            }
            for timing in self._h300_timing.values()
        ]

    async def async_start_push(self) -> None:
        """Start the same account-bound push channel used by the official App."""
        channel = Air352MobileChannel(
            self.hass,
            self.api,
            self._username,
            self._async_handle_mobile_message,
            self._async_handle_mobile_state,
        )
        self._mobile_channel = channel
        try:
            await channel.async_start()
        except Exception:
            _LOGGER.exception(
                "Failed to start 352 official-app push channel; "
                "REST polling remains active"
            )

    async def async_shutdown(self) -> None:
        """Stop background network resources."""
        await super().async_shutdown()
        if self._mobile_channel is not None:
            await self._mobile_channel.async_stop()
            self._mobile_channel = None

    async def async_set_device_properties(
        self,
        iot_id: str,
        values: dict[str, int],
        *,
        optimistic_values: dict[str, int] | None = None,
    ) -> None:
        """Check H300 settings separately from ordinary optimistic commands."""
        if len(values) == 1 and H300_SETTINGS.intersection(values):
            device = next((d for d in self.devices if d["iotId"] == iot_id), {})
            info = self.device_infos.get(iot_id, {})
            if (device.get("productKey") or info.get("productKey")) == H300_PRODUCT_KEY:
                key, target = next(iter(values.items()))
                await self._async_set_h300_setting(iot_id, key, target)
                return

        optimistic = optimistic_values or values
        token = self._property_state.begin_command(iot_id, optimistic)
        self.async_set_updated_data(self._property_state.snapshot())
        try:
            await self.api.set_device_properties(iot_id, values)
        except (Exception, asyncio.CancelledError):
            self._property_state.rollback_command(token)
            self.async_set_updated_data(self._property_state.snapshot())
            raise

        # Only Z120 composite frames carry thresholds and request a settings report.
        if any(key in Z120_COMPOSITE_SETTING_THRESHOLDS for key in values):
            await self._async_request_z120_settings_report(iot_id)

    async def _async_read_h300_settings(self, iot_id: str) -> dict[str, int] | None:
        """Require all three values in this read, not cached or optimistic fields."""
        raw = await self.api.get_device_properties(iot_id)
        if not isinstance(raw, dict):
            return None
        if iot_id in self._h300_timing:
            self._h300_timing[iot_id]["rest"].observe(raw)
        if self._property_state.merge_device(iot_id, raw, source="rest"):
            self.async_set_updated_data(self._property_state.snapshot())
        merged = self._property_state.data.get(iot_id, {})
        result = {}
        for key in H300_SETTINGS:
            field = raw.get(key)
            prop = field if isinstance(field, dict) else {"value": field}
            # An older REST response might have lost to a newer push.
            if prop != merged.get(key):
                return None
            value = prop.get("value")
            if isinstance(value, str):
                value = value.strip()
            if value not in (0, 1, "0", "1"):
                return None
            result[key] = int(value)
        return result

    async def _async_set_h300_setting(self, iot_id: str, key: str, target: int) -> None:
        """Trial: preserve the other two switches from a checked device read."""
        if iot_id in self._h300_settings_busy:
            raise _settings_error("busy")
        self._h300_settings_busy.add(iot_id)
        try:
            previous = self._property_state.data.get(iot_id, {})
            baseline = {k: previous.get(k, {}).get("value") for k in H300_SETTINGS}
            before = await self._async_read_h300_settings(iot_id)
            if before is None:
                raise _settings_error("incomplete")
            if before[key] == target:
                return
            others = H300_SETTINGS - {key}
            for other in others:
                value = baseline[other]
                if isinstance(value, str):
                    value = value.strip()
                if value not in (before[other], str(before[other])):
                    raise _settings_error("conflict")
            # Only these three switches. Never write thresholds or a Z120 query.
            await self.api.set_device_properties(iot_id, {**before, key: target})
            # A target can appear before siblings change. Keep the guard
            # through a second check, beyond the ordinary optimistic timeout.
            checks = ((False, DEFAULT_SCAN_INTERVAL), (True, COMMAND_CONFIRM_TIMEOUT))
            for final, delay in checks:
                await asyncio.sleep(delay)
                after = await self._async_read_h300_settings(iot_id)
                if after is None:
                    continue
                if any(after[k] != before[k] for k in others):
                    raise _settings_error("conflict")
                if final and after[key] == target:
                    return
            raise _settings_error("unconfirmed")
        finally:
            self._h300_settings_busy.discard(iot_id)

    async def _async_request_z120_settings_report(self, iot_id: str) -> None:
        """Request a Z120 settings report after updating composite settings."""
        requester = getattr(self.api, "request_z120_settings_report", None)
        if requester is None:
            return
        await asyncio.sleep(0.5)
        try:
            await requester(iot_id)
        except Exception as err:
            _LOGGER.debug(
                "Failed to request Z120 settings report for %s: %s",
                iot_id,
                err,
            )

    async def async_query_z120_settings(self, iot_id: str) -> dict:
        """Ask a Z120 to report its settings and return the properties it read."""
        await self.api.request_z120_settings_report(iot_id)
        await asyncio.sleep(ACTIVE_PROPERTY_REFRESH_SETTLE_SECONDS)
        properties = await self.api.get_device_properties(iot_id)
        if self._property_state.merge_device(iot_id, properties, source="rest"):
            self.async_set_updated_data(self._property_state.snapshot())
        # Omitted keys must not be filled from older reads. Returned keys use the
        # merged value so newer pushes and still-pending commands are preserved.
        merged = self._property_state.data.get(iot_id, {})
        return {key: merged[key] for key in properties if key in merged}

    async def _async_update_data(self) -> dict[str, dict]:
        try:
            await self._async_request_active_reports()
            before = {
                d["iotId"]: self._property_state.report_number(d["iotId"])
                for d in self.devices
            }
            tasks = [self.api.get_device_properties(d["iotId"]) for d in self.devices]
            results = await asyncio.gather(*tasks, return_exceptions=True)
        except Air352AuthError as e:
            raise ConfigEntryAuthFailed(str(e)) from e
        except (Air352ConnectionError, Air352ApiError) as e:
            raise UpdateFailed(str(e)) from e

        failures = 0
        for dev, result in zip(self.devices, results):
            iot_id = dev["iotId"]
            if isinstance(result, asyncio.CancelledError):
                raise result
            if isinstance(result, Air352AuthError):
                raise ConfigEntryAuthFailed(str(result)) from result
            if isinstance(result, Exception):
                _LOGGER.debug("Failed to get properties for %s: %s", iot_id, result)
                # A push can arrive while gather waits for a slower device.
                if self._property_state.report_number(iot_id) == before[iot_id]:
                    self._property_state.mark_unavailable(iot_id)
                    failures += 1
            else:
                if iot_id in self._h300_timing:
                    self._h300_timing[iot_id]["rest"].observe(result)
                self._property_state.merge_device(
                    iot_id,
                    result,
                    source="rest",
                )
        if results and failures == len(results):
            raise UpdateFailed("Unable to refresh any 352 device") from results[0]
        return self._property_state.snapshot()

    async def _async_request_active_reports(self) -> None:
        """Periodically trigger the Z120 full report used by the official App."""
        now = self._monotonic()
        due_devices = []
        for device in self.devices:
            if device.get("productKey") != Z120_PRODUCT_KEY:
                continue
            iot_id = device["iotId"]
            last_refresh = self._last_active_refresh.get(iot_id)
            if (
                last_refresh is not None
                and now - last_refresh < ACTIVE_PROPERTY_REFRESH_INTERVAL
            ):
                continue
            # Record the attempt before sending so a failing cloud command does
            # not turn the normal 10-second reconciliation into a retry storm.
            self._last_active_refresh[iot_id] = now
            due_devices.append(iot_id)

        if not due_devices:
            return

        results = await asyncio.gather(
            *(
                self.api.request_z120_property_report(iot_id)
                for iot_id in due_devices
            ),
            return_exceptions=True,
        )
        report_requested = False
        for iot_id, result in zip(due_devices, results):
            if isinstance(result, Exception):
                _LOGGER.warning(
                    "Failed to request active Z120 property report for %s: %s; "
                    "using the latest cloud snapshot",
                    iot_id,
                    result,
                )
            else:
                report_requested = True

        settings_requester = getattr(self.api, "request_z120_settings_report", None)
        if settings_requester is not None:
            settings_results = await asyncio.gather(
                *(settings_requester(iot_id) for iot_id in due_devices),
                return_exceptions=True,
            )
            for iot_id, result in zip(due_devices, settings_results):
                if isinstance(result, Exception):
                    _LOGGER.debug(
                        "Failed to request active Z120 settings report for %s: %s",
                        iot_id,
                        result,
                    )
                else:
                    report_requested = True
        if report_requested:
            await asyncio.sleep(ACTIVE_PROPERTY_REFRESH_SETTLE_SECONDS)

    async def _async_handle_mobile_message(
        self,
        path: str,
        payload: dict,
    ) -> None:
        """Apply an official mobile-channel downstream message."""
        if path == "thing/properties":
            params = payload.get("params", {})
            iot_id = params.get("iotId")
            items = params.get("items")
            if (
                isinstance(iot_id, str)
                and isinstance(items, dict)
                and any(device.get("iotId") == iot_id for device in self.devices)
            ):
                if iot_id in self._h300_timing:
                    self._h300_timing[iot_id]["push"].observe(items)
                if self._property_state.merge_device(
                    iot_id,
                    items,
                    source="push",
                ):
                    self.async_set_updated_data(
                        self._property_state.snapshot()
                    )
            return

        if path in {"thing/status", "thing/events"}:
            await self.async_request_refresh()

    async def _async_handle_mobile_state(self, connected: bool) -> None:
        """Reconcile missed changes whenever the push connection changes."""
        if connected:
            _LOGGER.debug("352 push channel bound; reconciling full state")
        else:
            _LOGGER.warning(
                "352 push channel unavailable; using REST polling"
            )
        await self.async_request_refresh()
