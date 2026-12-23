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


def _seconds(prop: Any) -> int | None:
    """Accept epoch seconds and milliseconds only. No arbitrary payload data."""
    stamp = prop.get("time") if isinstance(prop, dict) else None
    if isinstance(stamp, str) and stamp.isascii() and stamp.isdigit() and len(stamp) <= 13:
        stamp = int(stamp)
    if not isinstance(stamp, (int, float)) or isinstance(stamp, bool):
        return None
    if 1_000_000_000_000 <= stamp < 10_000_000_000_000:
        return int(stamp / 1000)
    if 1_000_000_000 <= stamp < 10_000_000_000:
        return int(stamp)
    return None


@dataclass
class ReportTiming:
    """Separate local receipt from upstream attribute time before state merging."""

    count: int = 0
    received: float | None = None
    stamps: dict[str, int | None] = field(default_factory=dict)

    def observe(self, properties: dict[str, Any]) -> None:
        self.count += 1
        self.received = time.monotonic()
        for key, label in FIELDS.items():
            if key in properties:
                self.stamps[label] = _seconds(properties[key])

    def summary(self) -> dict[str, Any]:
        now = int(time.time())
        return {
            "reports": self.count,
            "last_received_seconds_ago": (
                int(time.monotonic() - self.received) if self.received is not None else None
            ),
            "last_seen_field_age_seconds": {
                key: now - ts if ts is not None else None for key, ts in self.stamps.items()
            },
        }
