"""Passive H300 report timing. Never retain attribute values or identifiers."""

from __future__ import annotations

from dataclasses import dataclass, field
import time
from typing import Any

FIELDS = {
    "RelativeHumidity": "humidity",
    "CurrentTemperature": "temperature",
    "PM25": "pm25",
    "WindValue": "airflow",
    "surplusWater": "water",
    "AirDryingSwitch": "drying",
    "StandbySensorSwitch": "standby_sensor",
    "SmartModeSwitch": "smart",
    "targetHumidity": "target_humidity",
    # Presence alone is not proof that a query is supported. Never send one.
    "ResearchAllProperty": "property_query",
    "SetResearchAll": "settings_query",
}


def _numeric_time(prop: Any) -> int | float | None:
    """Accept finite positive timestamps and bounded decimal strings."""
    stamp = prop.get("time") if isinstance(prop, dict) else None
    if isinstance(stamp, str):
        stamp = stamp.strip()
        if not (0 < len(stamp) <= 13 and stamp.isascii() and stamp.isdigit()):
            return None
        stamp = int(stamp)
    if not isinstance(stamp, (int, float)) or isinstance(stamp, bool):
        return None
    return stamp if 0 < stamp < 10_000_000_000_000 else None


def epoch_milliseconds(prop: Any) -> int | None:
    """Convert only actual epoch formats for diagnostics and age calculation."""
    stamp = _numeric_time(prop)
    if stamp is None:
        return None
    if stamp >= 1_000_000_000_000:
        return int(stamp)
    if 1_000_000_000 <= stamp < 10_000_000_000:
        return int(stamp * 1000)
    return None


def report_order_time(prop: Any) -> int | None:
    """Preserve short integer ordering without treating it as an epoch age."""
    stamp = _numeric_time(prop)
    if stamp is not None and stamp < 1_000_000_000 and int(stamp) == stamp:
        return int(stamp)
    return epoch_milliseconds(prop)


@dataclass
class ReportTiming:
    """Separate local receipt from upstream attribute time before state merging."""

    count: int = 0
    received: float | None = None
    stamps: dict[str, int | None] = field(default_factory=dict)
    field_status: dict[str, str] = field(default_factory=dict)

    def observe(self, properties: dict[str, Any]) -> None:
        self.count += 1
        self.received = time.monotonic()
        self.field_status = dict.fromkeys(self.stamps, "absent")
        for key, label in FIELDS.items():
            if key not in properties:
                continue
            prop = properties[key]
            stamp = epoch_milliseconds(prop)
            previous = self.stamps.get(label)
            if not isinstance(prop, dict) or "time" not in prop:
                status = "missing_time"
            elif stamp is None:
                status = "invalid_time"
            elif previous is None:
                status = "first"
            elif stamp == previous:
                status = "unchanged"
            elif stamp > previous:
                status = "advanced"
            else:
                status = "regressed"
            self.field_status[label] = status
            self.stamps[label] = stamp

    def summary(self) -> dict[str, Any]:
        now = int(time.time())
        return {
            "reports": self.count,
            "last_report_fields": self.field_status.copy(),
            "last_received_seconds_ago": (
                int(time.monotonic() - self.received) if self.received is not None else None
            ),
            "last_seen_field_age_seconds": {
                key: now - ts // 1000 if ts is not None else None
                for key, ts in self.stamps.items()
            },
        }
