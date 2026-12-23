"""Timestamp-aware property reconciliation for 352 cloud state."""

from __future__ import annotations

from collections.abc import Callable
from copy import deepcopy
from dataclasses import dataclass
import time
from typing import Any
import uuid


COMMAND_CONFIRM_TIMEOUT = 15.0
CONFIRM_CLOCK_SKEW_MS = 3_000
_MISSING = object()


@dataclass
class PendingProperty:
    """One optimistic property waiting for device confirmation."""

    token: str
    target: Any
    issued_at_ms: int
    expires_at: float
    previous: Any
    optimistic: dict[str, Any]
    predecessor: PendingProperty | None = None


class PropertyState:
    """Merge REST snapshots, mobile pushes, and optimistic commands safely."""

    def __init__(self) -> None:
        self.data: dict[str, dict[str, Any]] = {}
        self._pending: dict[tuple[str, str], PendingProperty] = {}
        self._unavailable: set[str] = set()
        self._report_numbers: dict[str, int] = {}
        self._last_timed: dict[tuple[str, str], int] = {}

    def report_number(self, iot_id: str) -> int:
        """Count accepted device reports, including unchanged values."""
        return self._report_numbers.get(iot_id, 0)

    def mark_unavailable(self, iot_id: str) -> None:
        """Hide cached readings after a failed poll without losing timestamps."""
        self._unavailable.add(iot_id)

    def begin_command(
        self,
        iot_id: str,
        values: dict[str, Any],
        *,
        now_ms: int | None = None,
        monotonic_now: float | None = None,
    ) -> str:
        """Apply optimistic values and return a rollback token."""
        issued_at_ms = now_ms or int(time.time() * 1000)
        now = monotonic_now if monotonic_now is not None else time.monotonic()
        expires_at = now + COMMAND_CONFIRM_TIMEOUT
        token = uuid.uuid4().hex
        properties = self.data.setdefault(iot_id, {})

        for key, target in values.items():
            pending_key = (iot_id, key)
            existing = self._pending.get(pending_key)
            if existing is not None:
                previous = existing.previous
                predecessor = existing if now < existing.expires_at else None
            else:
                current_value = properties.get(key, _MISSING)
                previous = (
                    _MISSING
                    if current_value is _MISSING
                    else deepcopy(current_value)
                )
                predecessor = None

            current = properties.get(key)
            if isinstance(current, dict):
                optimistic = dict(current)
                optimistic["value"] = target
                optimistic["time"] = issued_at_ms
            else:
                optimistic = {"value": target, "time": issued_at_ms}

            self._pending[pending_key] = PendingProperty(
                token=token,
                target=target,
                issued_at_ms=issued_at_ms,
                expires_at=expires_at,
                previous=previous,
                optimistic=deepcopy(optimistic),
                predecessor=predecessor,
            )
            properties[key] = optimistic

        return token

    def rollback_command(
        self,
        token: str,
        *,
        monotonic_now: float | None = None,
    ) -> None:
        """Rollback still-pending properties from a failed cloud command."""
        now = monotonic_now if monotonic_now is not None else time.monotonic()
        for pending_key, pending in list(self._pending.items()):
            if pending.token != token:
                cursor = pending
                while cursor.predecessor is not None:
                    if cursor.predecessor.token == token:
                        cursor.predecessor = cursor.predecessor.predecessor
                        break
                    cursor = cursor.predecessor
                continue

            iot_id, property_key = pending_key
            properties = self.data.setdefault(iot_id, {})
            restored = pending.predecessor
            while restored is not None and now >= restored.expires_at:
                restored = restored.predecessor

            if restored is not None:
                self._pending[pending_key] = restored
                properties[property_key] = deepcopy(restored.optimistic)
            else:
                self._pending.pop(pending_key, None)
                if pending.previous is _MISSING:
                    properties.pop(property_key, None)
                else:
                    properties[property_key] = deepcopy(pending.previous)

    def merge_device(
        self,
        iot_id: str,
        incoming: dict[str, Any],
        *,
        source: str,
        time_reader: Callable[[Any], int | None] | None = None,
        monotonic_now: float | None = None,
    ) -> bool:
        """Merge one REST or push property set, returning whether state changed."""
        now = monotonic_now if monotonic_now is not None else time.monotonic()
        read_time = time_reader or _property_time
        properties = self.data.setdefault(iot_id, {})
        changed = False
        accepted = False

        # A partial update can omit a command field indefinitely. Expire each
        # pending field separately before comparing incoming device timestamps.
        for (device, key), command in list(self._pending.items()):
            if device != iot_id or now < command.expires_at:
                continue
            del self._pending[device, key]
            if command.previous is _MISSING:
                properties.pop(key, None)
            else:
                properties[key] = deepcopy(command.previous)
            changed = True

        for key, raw_property in incoming.items():
            incoming_property = (
                dict(raw_property)
                if isinstance(raw_property, dict)
                else {"value": raw_property}
            )
            incoming_value = incoming_property.get("value")
            incoming_time = read_time(incoming_property)
            if time_reader is not None and "time" in incoming_property and incoming_time is None:
                # An explicit invalid time must not behave like an untimed echo.
                continue
            pending_key = (iot_id, key)
            pending = self._pending.get(pending_key)
            current = properties.get(key)
            # Compare with the last reported value. The optimistic timestamp
            # comes from the host clock and may be ahead of the device clock.
            current_time = read_time(pending.previous if pending else current)
            if time_reader is not None and current_time is None:
                # A later untimed field must not erase the last ordering evidence.
                current_time = self._last_timed.get(pending_key)
            if (
                incoming_time is not None
                and current_time is not None
                and incoming_time < current_time
            ):
                continue
            if pending is not None:
                if time_reader is not None:
                    if incoming_time is None and current_time is not None:
                        continue
                    if incoming_time is not None and (
                        incoming_time < 1_000_000_000_000 or incoming_time == current_time
                    ):
                        # Relative stamps and repeats cannot prove command execution.
                        continue
                # A repeated pre-command snapshot cannot confirm a reversal.
                if pending.predecessor is not None:
                    if incoming_time is not None and incoming_time == current_time:
                        continue
                    if (
                        incoming_time is None
                        and isinstance(pending.previous, dict)
                        and _matches_target(pending.previous.get("value"), pending.target)
                    ):
                        continue
                match = pending
                while match is not None and not _matches_target(incoming_value, match.target):
                    match = match.predecessor
                if match is None or (
                    incoming_time is not None
                    and incoming_time < match.issued_at_ms - CONFIRM_CLOCK_SKEW_MS
                ):
                    continue
                if match is not pending:
                    # Preserve newer optimistic commands but roll them back
                    # to this confirmed report, never to the old baseline.
                    if incoming_time is None:
                        continue
                    cursor = pending
                    while cursor is not match:
                        cursor.previous = incoming_property
                        if cursor.predecessor is match:
                            cursor.predecessor = None
                            break
                        cursor = cursor.predecessor
                    if time_reader is not None:
                        self._last_timed[pending_key] = incoming_time
                    accepted = True
                    continue
                del self._pending[pending_key]

            if time_reader is not None and incoming_time is not None:
                self._last_timed[pending_key] = incoming_time
            accepted = True
            if current != incoming_property:
                properties[key] = incoming_property
                changed = True

        if accepted:
            self._report_numbers[iot_id] = self.report_number(iot_id) + 1
            if iot_id in self._unavailable:
                self._unavailable.remove(iot_id)
                changed = True
        return changed

    def snapshot(self) -> dict[str, dict[str, Any]]:
        """Return a shallow top-level snapshot suitable for a coordinator."""
        return {key: props for key, props in self.data.items() if key not in self._unavailable}


def _matches_target(value: Any, target: Any) -> bool:
    """Compare numeric echoes without changing the raw report or its timestamp."""
    if not isinstance(value, str):
        return value == target
    if type(target) is int:
        return value.strip() == str(target)
    if isinstance(target, float):
        # The humidity number writes a float but may read "55" or "55.0".
        try:
            return float(value) == target
        except ValueError:
            return False
    return value == target


def _property_time(value: Any) -> int | None:
    if not isinstance(value, dict):
        return None
    timestamp = value.get("time")
    if isinstance(timestamp, bool):
        return None
    if isinstance(timestamp, (int, float)):
        return int(timestamp)
    if isinstance(timestamp, str):
        try:
            return int(timestamp)
        except ValueError:
            return None
    return None
