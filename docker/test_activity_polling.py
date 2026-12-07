import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

from starlette.testclient import TestClient
from tp_mcp.tools.strength import tp_get_completed_strength_workout_ids

from activity_polling import ActivityStore, completed_activities, poll_once
import server


class ActivityTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.store = ActivityStore(Path(self.tmp.name))

    def tearDown(self):
        self.tmp.cleanup()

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
                self.store.observe(42, [{"kind": "workout", "workout_id": "1"}])
                with patch.object(server, "activity_store", self.store):
                    events = client.get("/activity-events").json()["events"]
                    self.assertEqual(len(events), 1)
                    self.assertEqual(client.post("/activity-events/bad/ack").status_code, 400)
                    url = "/activity-events/" + events[0]["id"] + "/ack"
                    self.assertEqual(client.post(url).json()["acknowledged"], events[0]["id"])
                    self.assertEqual(client.post(url).status_code, 200)
                    self.assertEqual(client.get("/activity-events").json()["events"], [])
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


if __name__ == "__main__":
    unittest.main()
