import json
import tempfile
import unittest
from datetime import datetime
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

from starlette.testclient import TestClient
from tp_mcp.tools.strength import tp_get_completed_strength_workout_ids

from activity_polling import (
    PLAN_POLL_DELAY,
    PLAN_RETRY_INTERVAL,
    PLAN_RETRY_LIMIT,
    ActivityStore,
    completed_activities,
    planned_reminders,
    planned_workout_schedule,
    poll_once,
    refresh_planned_schedule,
)
import server


class ActivityTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.store = ActivityStore(Path(self.tmp.name))

    def tearDown(self):
        self.tmp.cleanup()

    def test_change_callback_runs_after_durable_event_changes(self):
        snapshots = []
        store = ActivityStore(Path(self.tmp.name), lambda: snapshots.append(store.pending()))
        store.observe(42, [])
        store.observe(42, [{"kind": "workout", "workout_id": "1"}])
        self.assertEqual(len(snapshots), 1)
        event_id = snapshots[0][0]["id"]
        store.observe(42, [{"kind": "workout", "workout_id": "1"}])
        self.assertEqual(len(snapshots), 1)
        store.acknowledge(event_id)
        store.acknowledge(event_id)
        self.assertEqual(snapshots[-1], [])
        self.assertEqual(len(snapshots), 2)

    def test_baseline_restart_transitions_and_ack(self):
        old = {"kind": "workout", "workout_id": "1"}
        new = {"kind": "workout", "workout_id": "2"}
        strength = {"kind": "strength", "workout_id": "2"}
        self.store.observe(42, [old])
        self.assertEqual(self.store.pending(), [])
        self.store.observe(42, [old, new, strength])
        store = ActivityStore(Path(self.tmp.name))
        self.assertEqual(len(store.pending()), 2)
        store.observe(42, [old, new, strength])
        events = store.pending()
        self.assertEqual(len(events), 2)
        store.acknowledge(events[0]["id"])
        store.acknowledge(events[0]["id"])
        store.observe(42, [new, strength])
        store.observe(42, [old, new, strength])
        self.assertEqual(len(store.pending()), 1)
        with self.assertRaisesRegex(ValueError, "athlete changed"):
            store.observe(43, [])

    def test_invalid_snapshot_and_corrupt_state_do_not_become_baselines(self):
        with self.assertRaises(ValueError):
            completed_activities({"isError": True}, {"workouts": [], "count": 0})
        with self.assertRaises(ValueError):
            completed_activities({"workouts": [{"id": "oops"}], "count": 1},
                                 {"workouts": [], "count": 0})
        self.store.path.write_text("{}")
        with self.assertRaises(ValueError):
            self.store.observe(42, [])

    def test_planned_workout_becoming_completed_and_empty_baseline(self):
        snapshot = {"workouts": [{"id": "1", "type": "planned"}], "count": 1}
        empty = {"workouts": [], "count": 0}
        self.store.observe(42, completed_activities(snapshot, empty))
        snapshot["workouts"][0]["type"] = "completed"
        self.store.observe(42, completed_activities(snapshot, empty))
        self.assertEqual(self.store.pending()[0]["workout_id"], "1")

    def test_planned_schedule_uses_local_time_and_skips_unusable_times(self):
        now = datetime.fromisoformat("2026-07-01T10:00:00+02:00").timestamp()
        response = {
            "workouts": [
                {
                    "id": "1",
                    "start_time_planned": "2026-07-01T12:00:00",
                    "duration_planned": 1.5,
                },
                {"id": "2", "start_time_planned": None, "duration_planned": 1.0},
            ],
            "count": 2,
        }
        schedule = planned_workout_schedule(response, now)
        expected_end = datetime.fromisoformat("2026-07-01T13:30:00+02:00").timestamp()
        self.assertEqual(schedule, [{"id": "1", "planned_end": expected_end}])

    def test_scheduled_retries_survive_restart_and_stop_after_limit(self):
        now = datetime.fromisoformat("2026-07-01T10:00:00+02:00").timestamp()
        planned_end = now + 60
        self.store.observe(42, [])
        self.store.sync_schedule([{"id": "1", "planned_end": planned_end}], now)
        first_poll = planned_end + PLAN_POLL_DELAY
        self.assertEqual(self.store.next_scheduled_poll(), first_poll)

        for attempt in range(1, PLAN_RETRY_LIMIT + 1):
            restarted = ActivityStore(Path(self.tmp.name))
            restarted.record_scheduled_poll(first_poll + (attempt - 1) * PLAN_RETRY_INTERVAL)
            expected = (
                first_poll + attempt * PLAN_RETRY_INTERVAL
                if attempt < PLAN_RETRY_LIMIT else None
            )
            self.assertEqual(restarted.next_scheduled_poll(), expected)
        restarted.sync_schedule([{"id": "1", "planned_end": planned_end}], now + 3600)
        self.assertIsNone(restarted.next_scheduled_poll())
        restarted.sync_schedule([{"id": "1", "planned_end": planned_end + 300}], now + 3600)
        self.assertEqual(restarted.next_scheduled_poll(), now + 3600)

    def test_schedule_refresh_preserves_retries_only_for_unchanged_plans(self):
        now = datetime.fromisoformat("2026-07-01T10:00:00+02:00").timestamp()
        planned_end = now + 60
        self.store.observe(42, [])
        self.store.sync_schedule([{"id": "1", "planned_end": planned_end}], now)
        self.store.record_scheduled_poll(planned_end + PLAN_POLL_DELAY)
        retry_at = self.store.next_scheduled_poll()

        self.store.sync_schedule([{"id": "1", "planned_end": planned_end}], now + 1)
        self.assertEqual(self.store.next_scheduled_poll(), retry_at)
        self.store.sync_schedule([{"id": "1", "planned_end": planned_end + 300}], now + 2)
        self.assertEqual(self.store.next_scheduled_poll(), planned_end + 300 + PLAN_POLL_DELAY)

    def test_nearby_planned_finishes_are_coalesced_into_one_scan(self):
        now = datetime.fromisoformat("2026-07-01T10:00:00+02:00").timestamp()
        self.store.observe(42, [])
        self.store.sync_schedule([
            {"id": "1", "planned_end": now},
            {"id": "2", "planned_end": now + 180},
        ], now)

        self.store.record_scheduled_poll(now + PLAN_POLL_DELAY)
        self.assertEqual(
            self.store.next_scheduled_poll(),
            now + PLAN_POLL_DELAY + PLAN_RETRY_INTERVAL,
        )

    def test_reminders_skip_rest_missing_and_ambiguous_starts(self):
        response = {"workouts": [
            {"id": "1", "start_time_planned": "2026-07-01T12:00:00", "duration_planned": None},
            {"id": "2", "start_time_planned": None},
            {"id": "3", "start_time_planned": "2026-07-01T12:00:00", "sport": "DayOff"},
            {"id": "4", "start_time_planned": "2026-10-25T02:30:00"},
            {"id": "5", "start_time_planned": "2026-03-29T02:30:00"},
            {"id": "6", "start_time_planned": "2026-10-25T02:30:00+01:00"},
            {"id": "7", "start_time_planned": "2026-07-01"},
            {"id": "8", "start_time_planned": "2026-07-01T10:00:00Z"},
        ], "count": 8}
        self.assertEqual(planned_reminders(response), [
            {"id": "1", "planned_start": datetime.fromisoformat("2026-07-01T12:00:00+02:00").timestamp()},
            {"id": "6", "planned_start": datetime.fromisoformat("2026-10-25T02:30:00+01:00").timestamp()},
            {"id": "8", "planned_start": datetime.fromisoformat("2026-07-01T10:00:00+00:00").timestamp()},
        ])

    def test_reminder_dedup_reschedule_cancellation_and_restart(self):
        self.store.observe(42, [])
        start = 2_000_000_000.0
        self.store.sync_reminders(42, [{"id": "1", "planned_start": start}], start - 3600)
        self.assertEqual(self.store.next_reminder(), start - 1800)
        self.store.sync_reminders(42, [], start - 1900)
        self.assertIsNone(self.store.next_reminder())
        self.store.sync_reminders(42, [{"id": "1", "planned_start": start}], start - 1800)
        event = self.store.pending()[0]
        self.assertEqual(event["event_type"], "reminder")
        self.assertEqual(event["planned_start"], start)
        self.store.acknowledge(event["id"])
        restarted = ActivityStore(Path(self.tmp.name))
        restarted.sync_reminders(42, [{"id": "1", "planned_start": start}], start - 900)
        self.assertEqual(restarted.pending(), [])
        restarted.sync_reminders(42, [{"id": "1", "planned_start": start + 300}], start - 900)
        self.assertEqual(len(restarted.pending()), 1)
        self.assertNotEqual(restarted.pending()[0]["id"], event["id"])
        restarted.sync_reminders(42, [{"id": "2", "planned_start": start}], start)
        self.assertEqual(len(restarted.pending()), 1)
        with self.assertRaises(ValueError):
            restarted.sync_reminders(43, [], start)

    async def test_reminder_refresh_rechecks_current_plan_and_fails_closed(self):
        start = datetime.fromisoformat("2026-07-01T12:00:00+02:00").timestamp()
        self.store.observe(42, [])
        self.store.sync_reminders(42, [{"id": "1", "planned_start": start}], start - 3600)
        client = AsyncMock()
        client.__aenter__.return_value = client
        client.ensure_athlete_id.return_value = 42
        workouts = AsyncMock(side_effect=[
            {"isError": True},
            {"workouts": [], "count": 0},
        ])
        with (
            patch("tp_mcp.client.TPClient", return_value=client),
            patch("activity_polling.tp_get_workouts", workouts),
            patch("activity_polling.time.time", return_value=start - 1800),
        ):
            with self.assertRaises(ValueError):
                await refresh_planned_schedule(self.store, start - 1800)
            self.assertEqual(self.store.pending(), [])
            await refresh_planned_schedule(self.store, start - 1800)
        self.assertIsNone(self.store.next_reminder())
        self.assertEqual(self.store.pending(), [])

    async def test_source_failure_never_advances_checkpoint(self):
        self.store.observe(42, [])
        before = self.store.path.read_bytes()
        client = AsyncMock()
        client.ensure_athlete_id.return_value = 42
        client.__aenter__.return_value = client
        with (
            patch("tp_mcp.client.TPClient", return_value=client),
            patch("activity_polling.tp_get_workouts", AsyncMock(
                return_value={"workouts": [{"id": "1", "type": "completed"}], "count": 1})),
            patch("activity_polling.tp_get_completed_strength_workout_ids",
                  AsyncMock(return_value={"isError": True})),
        ):
            with self.assertRaises(ValueError):
                await poll_once(self.store)
        self.assertEqual(before, self.store.path.read_bytes())

    async def test_strength_device_manual_and_partial_completion(self):
        responses = [
            {"id": "1", "executedDurationInSeconds": 120, "snapshot": {"totalSets": 0}},
            {"id": "2", "snapshot": {"totalSets": 4, "completedSets": 4}},
            {"id": "3", "snapshot": {"totalSets": 4, "completedSets": 1}},
            {"id": "4", "completedDateTime": "2026-12-07T08:00:00"},
        ]
        http = AsyncMock()
        http.__aenter__.return_value = http
        http.get.side_effect = [
            MagicMock(status_code=200, json=lambda data=data: {"data": data})
            for data in responses
        ]
        client = AsyncMock()
        client.__aenter__.return_value = client
        with (
            patch("tp_mcp.tools.strength.tp_get_strength_workouts", AsyncMock(return_value={
                "workouts": [{"workout_id": str(i)} for i in range(1, 5)]})),
            patch("tp_mcp.tools.strength.TPClient", return_value=client),
            patch("tp_mcp.tools.strength._access", AsyncMock(return_value=(42, "synthetic", None))),
            patch("tp_mcp.tools.strength.httpx.AsyncClient", return_value=http),
        ):
            result = await tp_get_completed_strength_workout_ids("2026-12-01", "2026-12-07")
        self.assertEqual([w["workout_id"] for w in result["workouts"]], ["1", "2", "4"])

    def test_http_queue_and_polling_offline_gate(self):
        with patch.dict("os.environ", {"TP_LIVE_ENABLED": "false", "TP_ACTIVITY_POLL_ENABLED": "true"}):
            with self.assertRaises(ValueError), TestClient(server.app):
                pass
        with (
            patch.dict("os.environ", {"TP_LIVE_ENABLED": "false", "TP_ACTIVITY_POLL_ENABLED": "false"}),
            patch.object(server.manager, "run", return_value=AsyncMock()),
        ):
            with TestClient(server.app) as client:
                self.assertEqual(client.get("/activity-events").status_code, 503)
                self.store.observe(42, [])
                self.store.sync_reminders(42, [], self.store.status()["lastSuccess"])
                self.store.observe(42, [{"kind": "workout", "workout_id": "1"}])
                with patch.object(server, "activity_store", self.store):
                    events = client.get("/activity-events").json()["events"]
                    self.assertEqual(len(events), 1)
                    self.assertEqual(client.post("/activity-events/bad/ack").status_code, 400)
                    url = "/activity-events/" + events[0]["id"] + "/ack"
                    self.assertEqual(client.post(url).json()["acknowledged"], events[0]["id"])
                    self.assertEqual(client.post(url).status_code, 200)
                    self.assertEqual(client.get("/activity-events").json()["events"], [])
                    last_success = self.store.status()["lastSuccess"]
                    with patch("server.time.time", return_value=last_success + 3601):
                        self.assertEqual(client.get("/healthz").status_code, 200)
                        self.store.observe(42, [])
                    with patch("server.time.time", return_value=last_success + 5401):
                        self.assertEqual(client.get("/healthz").status_code, 503)
                    self.assertEqual(client.get("/healthz").status_code, 200)
                    with patch("server.time.time", return_value=10**12):
                        self.assertEqual(client.get("/healthz").status_code, 503)


class RelayTests(unittest.TestCase):
    def test_lost_ack_replays_with_the_same_idempotency_key(self):
        import importlib.util
        import sys
        import types

        modules = {
            "nanobot": types.ModuleType("nanobot"),
            "nanobot.triggers": types.ModuleType("nanobot.triggers"),
            "nanobot.triggers.local_store": types.ModuleType("nanobot.triggers.local_store"),
        }
        modules["nanobot.triggers.local_store"].LocalTriggerStore = MagicMock()
        with patch.dict(sys.modules, modules):
            spec = importlib.util.spec_from_file_location("relay_test", Path(__file__).with_name("coach_activity_relay.py"))
            relay = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(relay)
        store = MagicMock()
        store.get.return_value = MagicMock(
            enabled=True, channel="websocket", chat_id="nestor-coach",
            session_key="websocket:nestor-coach",
        )
        event = {"id": "a" * 64, "kind": "workout", "workout_id": "1"}

        def response(payload):
            import io
            return io.BytesIO(json.dumps(payload).encode())

        with patch.object(relay.urllib.request, "urlopen", side_effect=[
            response({"events": [event]}), OSError("synthetic lost ack"),
            response({"events": [event]}), response({"acknowledged": event["id"]}),
        ]):
            with self.assertRaises(OSError):
                relay.relay_once(store, "trigger", "http://trainingpeaks:3000")
            relay.relay_once(store, "trigger", "http://trainingpeaks:3000")
        self.assertEqual(store.enqueue.call_args_list[0], store.enqueue.call_args_list[1])
        store.enqueue.assert_called_with(
            "trigger", unittest.mock.ANY, idempotency_key="tp-activity:" + event["id"],
        )

    def test_reminder_validation_expiry_and_stable_delivery(self):
        import importlib.util
        import io
        import sys
        import types

        modules = {
            "nanobot": types.ModuleType("nanobot"),
            "nanobot.triggers": types.ModuleType("nanobot.triggers"),
            "nanobot.triggers.local_store": types.ModuleType("nanobot.triggers.local_store"),
        }
        modules["nanobot.triggers.local_store"].LocalTriggerStore = MagicMock()
        with patch.dict(sys.modules, modules):
            spec = importlib.util.spec_from_file_location("relay_reminder_test", Path(__file__).with_name("coach_activity_relay.py"))
            relay = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(relay)
        store = MagicMock()
        store.get.return_value = MagicMock(
            enabled=True, channel="websocket", chat_id="nestor-coach",
            session_key="websocket:nestor-coach",
        )
        event = {"id": "b" * 64, "kind": "workout", "workout_id": "1",
                 "event_type": "reminder", "planned_start": 2000.0}

        def responses():
            return [io.BytesIO(json.dumps({"events": [event]}).encode()),
                    io.BytesIO(json.dumps({"acknowledged": event["id"]}).encode())]

        with patch.object(relay.time, "time", return_value=1900), patch.object(
            relay.urllib.request, "urlopen", side_effect=responses()
        ):
            relay.relay_once(store, "trigger", "http://trainingpeaks:3000")
        self.assertIn("vérifie", store.enqueue.call_args.args[1])
        self.assertEqual(store.enqueue.call_args.kwargs["idempotency_key"], "tp-activity:" + event["id"])
        store.reset_mock()
        with patch.object(relay.time, "time", return_value=2000), patch.object(
            relay.urllib.request, "urlopen", side_effect=responses()
        ):
            relay.relay_once(store, "trigger", "http://trainingpeaks:3000")
        store.enqueue.assert_not_called()


if __name__ == "__main__":
    unittest.main()
