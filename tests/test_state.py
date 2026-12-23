from __future__ import annotations

from pathlib import Path
import sys
import unittest

sys.path.insert(
    0,
    str(Path(__file__).resolve().parents[1] / "custom_components" / "air352"),
)

from state import PropertyState  # noqa: E402


class PropertyStateTests(unittest.TestCase):
    def setUp(self) -> None:
        self.state = PropertyState()
        self.state.data = {
            "iot-1": {
                "PowerSwitch": {"value": 1, "time": 1_000},
                "PM25": {"value": 12, "time": 1_000},
            }
        }

    def test_string_confirmation_still_checks_target_and_timestamp(self):
        self.state.begin_command(
            "iot-1", {"PowerSwitch": 0}, now_ms=5_000, monotonic_now=10
        )
        for raw, timestamp in (("1", 5_100), ("0", 900), ("off", 5_100), ("0.0", 5_100)):
            self.assertFalse(self.state.merge_device(
                "iot-1", {"PowerSwitch": {"value": raw, "time": timestamp}},
                source="push", monotonic_now=11,
            ))
            self.assertIn(("iot-1", "PowerSwitch"), self.state._pending)
        self.assertTrue(self.state.merge_device(
            "iot-1", {"PowerSwitch": {"value": "0", "time": 5_200}},
            source="rest", monotonic_now=12,
        ))
        self.assertFalse(self.state._pending)

    def test_failed_device_needs_a_non_stale_report_to_recover(self) -> None:
        self.state.mark_unavailable("iot-1")
        self.assertNotIn("iot-1", self.state.snapshot())
        self.assertFalse(self.state.merge_device("iot-1", {}, source="rest"))
        self.assertFalse(self.state.merge_device(
            "iot-1", {"PM25": {"value": 7, "time": 999}}, source="push"
        ))
        self.assertNotIn("iot-1", self.state.snapshot())
        self.assertTrue(self.state.merge_device(
            "iot-1", {"PM25": {"value": 12, "time": 1_000}}, source="rest"
        ))
        self.assertEqual(self.state.snapshot()["iot-1"]["PM25"]["value"], 12)

    def test_missing_fields_expire_on_the_next_update_of_the_same_device(self):
        self.state.begin_command(
            "iot-1", {"PowerSwitch": 0, "WindSpeed": 4}, now_ms=5_000, monotonic_now=10
        )
        self.state.merge_device("iot-1", {}, source="rest", monotonic_now=24)
        self.state.merge_device("iot-2", {}, source="rest", monotonic_now=26)
        self.assertEqual(self.state.data["iot-1"]["PowerSwitch"]["value"], 0)
        self.assertTrue(
            self.state.merge_device("iot-1", {}, source="rest", monotonic_now=26)
        )
        self.assertEqual(
            self.state.data["iot-1"]["PowerSwitch"], {"value": 1, "time": 1_000}
        )
        self.assertNotIn("WindSpeed", self.state.data["iot-1"])
        self.assertFalse(self.state._pending)

    def test_expiry_preserves_confirmed_half_of_gear_command(self):
        self.state.data["iot-1"].update(WorkMode={"value": 1}, WindSpeed={"value": 1})
        self.state.begin_command(
            "iot-1", {"WorkMode": 4, "WindSpeed": 3}, now_ms=5_000, monotonic_now=10
        )
        self.state.merge_device(
            "iot-1", {"WorkMode": {"value": 4, "time": 5_100}},
            source="push", monotonic_now=11,
        )
        self.state.merge_device("iot-1", {"PM25": 15}, source="push", monotonic_now=26)
        self.assertEqual(self.state.data["iot-1"]["WorkMode"]["value"], 4)
        self.assertEqual(self.state.data["iot-1"]["WindSpeed"]["value"], 1)

    def test_expired_command_cannot_accept_older_than_confirmed_baseline(self):
        self.state.begin_command(
            "iot-1", {"PowerSwitch": 0}, now_ms=5_000, monotonic_now=10
        )
        self.state.merge_device(
            "iot-1", {"PowerSwitch": {"value": 0, "time": 900}},
            source="rest", monotonic_now=26,
        )
        self.assertEqual(
            self.state.data["iot-1"]["PowerSwitch"], {"value": 1, "time": 1_000}
        )

    def test_matching_report_with_clock_skew_recovers_device(self):
        self.state.begin_command(
            "iot-1", {"PowerSwitch": 0}, now_ms=5_000, monotonic_now=10
        )
        self.state.mark_unavailable("iot-1")
        self.assertTrue(self.state.merge_device(
            "iot-1", {"PowerSwitch": {"value": 0, "time": 4_900}},
            source="push", monotonic_now=11,
        ))
        self.assertEqual(self.state.snapshot()["iot-1"]["PowerSwitch"]["time"], 4_900)
        self.assertFalse(self.state._pending)

    def test_humidity_confirmation_accepts_numeric_text_and_keeps_report(self) -> None:
        key = "targetHumidity"
        for source, raw in (("push", "80"), ("rest", "80.0")):
            with self.subTest(source=source):
                state = PropertyState()
                state.begin_command(
                    "iot-1", {key: 80.0}, now_ms=5_000, monotonic_now=10
                )
                for value, timestamp in (("80", 900), ("bad", 5100), ("79.5", 5100)):
                    state.merge_device(
                        "iot-1", {key: {"value": value, "time": timestamp}},
                        source=source, monotonic_now=11,
                    )
                    self.assertIn(("iot-1", key), state._pending)

                report = {"value": raw, "time": 5_200}
                state.merge_device(
                    "iot-1", {key: report}, source=source, monotonic_now=12
                )
                self.assertNotIn(("iot-1", key), state._pending)
                self.assertEqual(state.snapshot()["iot-1"][key], report)

    def test_stale_poll_cannot_undo_optimistic_command(self) -> None:
        self.state.begin_command(
            "iot-1",
            {"PowerSwitch": 0},
            now_ms=2_000,
            monotonic_now=10,
        )

        changed = self.state.merge_device(
            "iot-1",
            {"PowerSwitch": {"value": 1, "time": 1_000}},
            source="rest",
            monotonic_now=11,
        )

        self.assertFalse(changed)
        self.assertEqual(
            self.state.data["iot-1"]["PowerSwitch"],
            {"value": 0, "time": 2_000},
        )

    def test_matching_push_confirms_command_and_blocks_older_state(self) -> None:
        self.state.begin_command(
            "iot-1",
            {"PowerSwitch": 0},
            now_ms=2_000,
            monotonic_now=10,
        )

        self.assertTrue(
            self.state.merge_device(
                "iot-1",
                {"PowerSwitch": {"value": 0, "time": 2_500}},
                source="push",
                monotonic_now=11,
            )
        )
        self.assertFalse(
            self.state.merge_device(
                "iot-1",
                {"PowerSwitch": {"value": 1, "time": 1_500}},
                source="rest",
                monotonic_now=12,
            )
        )
        self.assertEqual(
            self.state.data["iot-1"]["PowerSwitch"]["value"],
            0,
        )

    def test_expired_command_accepts_actual_device_state(self) -> None:
        self.state.begin_command(
            "iot-1",
            {"PowerSwitch": 0},
            now_ms=2_000,
            monotonic_now=10,
        )

        self.assertTrue(
            self.state.merge_device(
                "iot-1",
                {"PowerSwitch": {"value": 1, "time": 1_000}},
                source="rest",
                monotonic_now=26,
            )
        )
        self.assertEqual(
            self.state.data["iot-1"]["PowerSwitch"]["value"],
            1,
        )

    def test_failed_command_rolls_back_only_its_pending_values(self) -> None:
        token = self.state.begin_command(
            "iot-1",
            {"PowerSwitch": 0, "NewProperty": 1},
            now_ms=2_000,
            monotonic_now=10,
        )

        self.state.rollback_command(token)

        self.assertEqual(
            self.state.data["iot-1"]["PowerSwitch"],
            {"value": 1, "time": 1_000},
        )
        self.assertNotIn("NewProperty", self.state.data["iot-1"])

    def test_push_merges_all_sensor_values_by_timestamp(self) -> None:
        changed = self.state.merge_device(
            "iot-1",
            {
                "PM25": {"value": 9, "time": 2_000},
                "TVOC": {"value": 220, "time": 2_000},
            },
            source="push",
            monotonic_now=10,
        )

        self.assertTrue(changed)
        self.assertEqual(self.state.data["iot-1"]["PM25"]["value"], 9)
        self.assertEqual(self.state.data["iot-1"]["TVOC"]["value"], 220)

    def test_old_snapshot_does_not_confirm_replacement_command(self):
        self._check_repeated_snapshot({"time": 1_000})

    def test_untimed_snapshot_does_not_confirm_replacement_command(self):
        self._check_repeated_snapshot({})

    def _check_repeated_snapshot(self, metadata):
        for value in (1, "1"):
            with self.subTest(value=value):
                self.setUp()
                first = self.state.begin_command(
                    "iot-1", {"PowerSwitch": 0}, now_ms=2_000, monotonic_now=2
                )
                second = self.state.begin_command(
                    "iot-1", {"PowerSwitch": 1}, now_ms=3_000, monotonic_now=3
                )
                self.state.merge_device(
                    "iot-1", {"PowerSwitch": {"value": value, **metadata}},
                    source="rest", monotonic_now=4,
                )
                self.state.rollback_command(second, monotonic_now=5)
                self.assertEqual(self.state.data["iot-1"]["PowerSwitch"]["value"], 0)
                self.assertEqual(self.state._pending["iot-1", "PowerSwitch"].token, first)

    def test_confirmation_of_predecessor_becomes_rollback_baseline(self):
        for outcome in ("failure", "timeout"):
            with self.subTest(outcome=outcome):
                self.setUp()
                first = self.state.begin_command(
                    "iot-1", {"PowerSwitch": 0}, now_ms=2_000, monotonic_now=2
                )
                second = self.state.begin_command(
                    "iot-1", {"PowerSwitch": 1}, now_ms=3_000, monotonic_now=3
                )
                self.state.merge_device(
                    "iot-1", {"PowerSwitch": {"value": "0", "time": 2_500}},
                    source="push", monotonic_now=4,
                )
                self.assertEqual(self.state.data["iot-1"]["PowerSwitch"]["value"], 1)
                if outcome == "failure":
                    self.state.rollback_command(second, monotonic_now=5)
                self.state.merge_device("iot-1", {"PM25": 8}, source="rest", monotonic_now=19)
                self.state.rollback_command(first, monotonic_now=20)
                self.assertFalse(self.state._pending)
                self.assertEqual(
                    self.state.data["iot-1"]["PowerSwitch"], {"value": "0", "time": 2_500}
                )

    def test_three_commands_keep_the_last_confirmed_baseline(self):
        self.state.begin_command("iot-1", {"WindSpeed": 2}, now_ms=2_000, monotonic_now=2)
        b = self.state.begin_command("iot-1", {"WindSpeed": 3}, now_ms=3_000, monotonic_now=3)
        c = self.state.begin_command("iot-1", {"WindSpeed": 4}, now_ms=4_000, monotonic_now=4)
        self.state.merge_device(
            "iot-1", {"WindSpeed": {"value": 2, "time": 2_400}},
            source="push", monotonic_now=5,
        )
        self.state.rollback_command(c, monotonic_now=6)
        self.assertEqual(self.state.data["iot-1"]["WindSpeed"]["value"], 3)
        self.state.rollback_command(b, monotonic_now=7)
        self.assertEqual(self.state.data["iot-1"]["WindSpeed"]["value"], 2)
        self.assertFalse(self.state._pending)

    def test_newer_confirmation_of_replacement_survives_rollback(self):
        self.state.begin_command(
            "iot-1", {"PowerSwitch": 0}, now_ms=2_000, monotonic_now=2
        )
        second = self.state.begin_command(
            "iot-1", {"PowerSwitch": 1}, now_ms=3_000, monotonic_now=3
        )
        self.state.merge_device(
            "iot-1", {"PowerSwitch": {"value": "1", "time": 3_100}},
            source="push", monotonic_now=4,
        )
        self.state.rollback_command(second, monotonic_now=5)
        self.assertEqual(self.state.data["iot-1"]["PowerSwitch"]["time"], 3_100)
        self.assertFalse(self.state._pending)

    def test_failed_replacement_command_preserves_predecessor_deadline(self) -> None:
        self.state.begin_command(
            "iot-1",
            {"PowerSwitch": 0},
            now_ms=2_000,
            monotonic_now=10,
        )
        replacement_token = self.state.begin_command(
            "iot-1",
            {"PowerSwitch": 1},
            now_ms=3_000,
            monotonic_now=12,
        )

        self.state.rollback_command(replacement_token, monotonic_now=13)

        self.assertEqual(
            self.state.data["iot-1"]["PowerSwitch"],
            {"value": 0, "time": 2_000},
        )
        self.assertFalse(
            self.state.merge_device(
                "iot-1",
                {"PowerSwitch": {"value": 1, "time": 1_000}},
                source="rest",
                monotonic_now=20,
            )
        )
        self.assertTrue(
            self.state.merge_device(
                "iot-1",
                {"PowerSwitch": {"value": 1, "time": 1_000}},
                source="rest",
                monotonic_now=26,
            )
        )
        self.assertEqual(
            self.state.data["iot-1"]["PowerSwitch"],
            {"value": 1, "time": 1_000},
        )

    def test_overlapping_failed_commands_restore_confirmed_baseline(self) -> None:
        for first_to_fail in ("first", "second"):
            with self.subTest(first_to_fail=first_to_fail):
                self.setUp()
                first_token = self.state.begin_command(
                    "iot-1",
                    {"PowerSwitch": 0},
                    now_ms=2_000,
                    monotonic_now=10,
                )
                second_token = self.state.begin_command(
                    "iot-1",
                    {"PowerSwitch": 0},
                    now_ms=3_000,
                    monotonic_now=12,
                )
                ordered = (
                    (first_token, second_token)
                    if first_to_fail == "first"
                    else (second_token, first_token)
                )
                for token in ordered:
                    self.state.rollback_command(token, monotonic_now=13)

                self.assertEqual(
                    self.state.data["iot-1"]["PowerSwitch"],
                    {"value": 1, "time": 1_000},
                )
                self.assertEqual(self.state._pending, {})


if __name__ == "__main__":
    unittest.main()
