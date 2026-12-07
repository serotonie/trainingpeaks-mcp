"""Deterministic, persistent discovery of completed TrainingPeaks workouts."""

import asyncio
import fcntl
import hashlib
import json
import logging
import os
import secrets
import time
from contextlib import contextmanager
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

from tp_mcp.tools.strength import tp_get_completed_strength_workout_ids
from tp_mcp.tools.workouts import tp_get_workouts

LOG = logging.getLogger("trainingpeaks-polling")


class ActivityStore:
    def __init__(self, directory: Path):
        if not directory.is_dir():
            raise ValueError("TP_ACTIVITY_POLL_DIR must be an existing private directory")
        self.directory = directory
        self.path = directory / "activities.json"

    @contextmanager
    def locked(self):
        fd = os.open(self.directory / ".activities.lock", os.O_CREAT | os.O_RDWR, 0o600)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX)
            yield
        finally:
            os.close(fd)

    def read(self):
        try:
            data = json.loads(self.path.read_text())
        except FileNotFoundError:
            return None
        if (not isinstance(data, dict) or data.get("version") != 1
                or not isinstance(data.get("seen"), list)
                or any(not isinstance(key, str) for key in data["seen"])
                or not isinstance(data.get("pending"), dict)
                or not isinstance(data.get("athlete_id"), int)):
            raise ValueError("Invalid activity polling state; restore it before continuing")
        return data

    def write(self, data):
        temporary = self.directory / f".{secrets.token_hex(16)}.tmp"
        fd = os.open(temporary, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        try:
            with os.fdopen(fd, "w") as file:
                json.dump(data, file, allow_nan=False)
                file.flush()
                os.fsync(file.fileno())
            os.replace(temporary, self.path)
            fd = os.open(self.directory, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
        finally:
            temporary.unlink(missing_ok=True)

    def observe(self, athlete_id: int, activities: list[dict]):
        with self.locked():
            data = self.read()
            first = data is None
            if first:
                data = {"version": 1, "athlete_id": athlete_id, "seen": [], "pending": {}}
            if data["athlete_id"] != athlete_id:
                raise ValueError("Polling athlete changed; explicit reinitialization is required")
            seen = set(data["seen"])
            for activity in activities:
                key = f'{activity["kind"]}:{activity["workout_id"]}'
                if key in seen:
                    continue
                seen.add(key)
                if not first:
                    event_id = hashlib.sha256(f"{athlete_id}:{key}".encode()).hexdigest()
                    data["pending"][event_id] = {
                        "id": event_id, "athlete_id": athlete_id, **activity,
                    }
            data["seen"] = sorted(seen)
            data["last_success"] = time.time()
            self.write(data)

    def pending(self):
        with self.locked():
            data = self.read()
            return list(data["pending"].values()) if data else []

    def acknowledge(self, event_id: str):
        with self.locked():
            data = self.read()
            if data is None:
                raise ValueError("Polling has not initialized")
            if event_id not in data["pending"]:
                return False
            del data["pending"][event_id]
            self.write(data)
            return True

    def status(self):
        with self.locked():
            data = self.read()
            return {
                "initialized": data is not None,
                "lastSuccess": data.get("last_success") if data else None,
                "pending": len(data["pending"]) if data else 0,
            }


def completed_activities(standard: dict, strength: dict) -> list[dict]:
    activities = []
    for kind, response in (("workout", standard), ("strength", strength)):
        if (not isinstance(response, dict) or response.get("isError")
                or not isinstance(response.get("workouts"), list)
                or response.get("count") != len(response["workouts"])):
            raise ValueError(f"Invalid or failed {kind} poll; state was not advanced")
        for workout in response["workouts"]:
            if not isinstance(workout, dict):
                raise ValueError("Invalid workout in polling response")
            wid = workout.get("id" if kind == "workout" else "workout_id")
            if not isinstance(wid, str) or not wid.isdigit() or int(wid) <= 0:
                raise ValueError("Invalid polling workout ID")
            complete = workout.get("type") == "completed" if kind == "workout" else workout.get("completed")
            if not complete:
                continue
            activities.append({"kind": kind, "workout_id": wid})
    return activities


async def poll_once(store: ActivityStore):
    from tp_mcp.client import TPClient

    today = datetime.now(ZoneInfo("Europe/Zurich")).date()
    start = (today - timedelta(days=30)).isoformat()
    end = today.isoformat()
    async with TPClient() as client:
        athlete_id = await client.ensure_athlete_id()
    if not isinstance(athlete_id, int) or isinstance(athlete_id, bool) or athlete_id <= 0:
        raise ValueError("Unable to identify the polling athlete")
    standard = await tp_get_workouts(start, end, "completed")
    strength = await tp_get_completed_strength_workout_ids(start, end)
    activities = completed_activities(standard, strength)
    await asyncio.to_thread(store.observe, athlete_id, activities)


async def run_polling(store: ActivityStore):
    while True:
        try:
            await poll_once(store)
        except Exception:
            LOG.exception("TrainingPeaks activity poll failed; state was not advanced")
        await asyncio.sleep(900)
