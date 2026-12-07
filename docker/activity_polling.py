"""Deterministic, persistent discovery of completed TrainingPeaks workouts."""

import asyncio
import fcntl
import hashlib
import json
import logging
import math
import os
import secrets
import time
from contextlib import contextmanager
from datetime import datetime, timedelta
from pathlib import Path
from typing import Callable
from zoneinfo import ZoneInfo

from tp_mcp.tools.strength import tp_get_completed_strength_workout_ids
from tp_mcp.tools.workouts import tp_get_workouts

LOG = logging.getLogger("trainingpeaks-polling")
LOCAL_ZONE = ZoneInfo("Europe/Zurich")
FALLBACK_INTERVAL = 3600
PLAN_REFRESH_INTERVAL = 3600
PLAN_POLL_DELAY = 600
PLAN_RETRY_INTERVAL = 900
PLAN_RETRY_LIMIT = 4
PLAN_COALESCE_WINDOW = 300
PLAN_LOOKAHEAD_DAYS = 7
HEALTH_MAX_STALE = 5400
REMINDER_LEAD = 1800


class ActivityStore:
    def __init__(self, directory: Path, on_events_changed: Callable[[], None] | None = None):
        if not directory.is_dir():
            raise ValueError("TP_ACTIVITY_POLL_DIR must be an existing private directory")
        self.directory = directory
        self.path = directory / "activities.json"
        self.on_events_changed = on_events_changed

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
        scheduled = data.get("scheduled", {})
        if not isinstance(scheduled, dict):
            raise ValueError("Invalid scheduled activity state; restore it before continuing")
        for key, entry in scheduled.items():
            if (not isinstance(key, str) or not isinstance(entry, dict)
                    or not isinstance(entry.get("planned_end"), (int, float))
                    or not math.isfinite(entry["planned_end"])
                    or (
                        entry.get("poll_at") is not None
                        and (
                            not isinstance(entry["poll_at"], (int, float))
                            or not math.isfinite(entry["poll_at"])
                        )
                    )
                    or not isinstance(entry.get("attempts"), int)
                    or not 0 <= entry["attempts"] <= PLAN_RETRY_LIMIT
                    or (entry["attempts"] < PLAN_RETRY_LIMIT and entry["poll_at"] is None)
                    or (entry["attempts"] == PLAN_RETRY_LIMIT and entry["poll_at"] is not None)):
                raise ValueError("Invalid scheduled activity state; restore it before continuing")
        for field in ("fallback_at",):
            value = data.get(field)
            if value is not None and (
                not isinstance(value, (int, float)) or not math.isfinite(value)
            ):
                raise ValueError("Invalid activity polling schedule; restore it before continuing")
        reminders = data.get("reminders", {})
        sent = data.get("reminders_sent", [])
        if (not isinstance(reminders, dict) or not isinstance(sent, list)
                or any(not isinstance(key, str) for key in sent)):
            raise ValueError("Invalid reminder state; restore it before continuing")
        for key, start in reminders.items():
            if (not isinstance(key, str) or not key.isdigit()
                    or not isinstance(start, (int, float)) or not math.isfinite(start)):
                raise ValueError("Invalid reminder state; restore it before continuing")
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
        changed = False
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
                    changed = True
                    event_id = hashlib.sha256(f"{athlete_id}:{key}".encode()).hexdigest()
                    data["pending"][event_id] = {
                        "id": event_id, "athlete_id": athlete_id, **activity,
                    }
            data["seen"] = sorted(seen)
            data["last_success"] = time.time()
            self.write(data)
        if changed and self.on_events_changed:
            self.on_events_changed()

    def sync_schedule(self, planned: list[dict], now: float):
        with self.locked():
            data = self.read()
            if data is None:
                return
            previous = data.get("scheduled", {})
            scheduled = {}
            for workout in planned:
                key = f'workout:{workout["id"]}'
                old = previous.get(key)
                if old and old["planned_end"] == workout["planned_end"]:
                    scheduled[key] = old
                else:
                    first_poll = workout["planned_end"] + PLAN_POLL_DELAY
                    scheduled[key] = {
                        "planned_end": workout["planned_end"],
                        "poll_at": max(first_poll, now),
                        "attempts": 0,
                    }
            data["scheduled"] = scheduled
            self.write(data)

    def sync_reminders(self, athlete_id: int, planned: list[dict], now: float):
        changed = False
        with self.locked():
            data = self.read()
            if data is None or data["athlete_id"] != athlete_id:
                raise ValueError("Polling athlete changed or polling has not initialized")
            sent = set(data.get("reminders_sent", []))
            upcoming = {}
            for workout in planned:
                start = workout["planned_start"]
                if start <= now:
                    continue
                workout_id = workout["id"]
                event_id = hashlib.sha256(
                    f"{athlete_id}:reminder:workout:{workout_id}:{start:.6f}".encode()
                ).hexdigest()
                if event_id in sent:
                    continue
                if now >= start - REMINDER_LEAD:
                    changed = True
                    data["pending"][event_id] = {
                        "id": event_id, "athlete_id": athlete_id,
                        "event_type": "reminder", "kind": "workout",
                        "workout_id": workout_id, "planned_start": start,
                    }
                    sent.add(event_id)
                else:
                    upcoming[workout_id] = start
            data["reminders"] = upcoming
            data["reminders_sent"] = sorted(sent)
            data["last_plan_refresh"] = now
            self.write(data)
        if changed and self.on_events_changed:
            self.on_events_changed()

    def next_reminder(self):
        with self.locked():
            data = self.read()
            if data is None:
                return None
            return min(
                (start - REMINDER_LEAD for start in data.get("reminders", {}).values()),
                default=None,
            )

    def finish_scheduled(self, completed: set[str]):
        with self.locked():
            data = self.read()
            if data is None:
                return
            scheduled = data.get("scheduled", {})
            remaining = {key: value for key, value in scheduled.items() if key not in completed}
            if remaining != scheduled:
                data["scheduled"] = remaining
                self.write(data)

    def record_scheduled_poll(self, now: float):
        with self.locked():
            data = self.read()
            if data is None:
                return
            scheduled = data.get("scheduled", {})
            for key, entry in list(scheduled.items()):
                if (entry["poll_at"] is None
                        or entry["poll_at"] > now + PLAN_COALESCE_WINDOW):
                    continue
                attempts = entry["attempts"] + 1
                if attempts >= PLAN_RETRY_LIMIT:
                    entry["attempts"] = PLAN_RETRY_LIMIT
                    entry["poll_at"] = None
                else:
                    entry["attempts"] = attempts
                    entry["poll_at"] = now + PLAN_RETRY_INTERVAL
            data["scheduled"] = scheduled
            self.write(data)

    def next_scheduled_poll(self):
        with self.locked():
            data = self.read()
            if data is None:
                return None
            scheduled = data.get("scheduled", {})
            return min(
                (entry["poll_at"] for entry in scheduled.values() if entry["poll_at"] is not None),
                default=None,
            )

    def set_fallback_at(self, timestamp: float):
        with self.locked():
            data = self.read()
            if data is None:
                return
            data["fallback_at"] = timestamp
            self.write(data)

    def fallback_at(self):
        with self.locked():
            data = self.read()
            return data.get("fallback_at") if data else None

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
        if self.on_events_changed:
            self.on_events_changed()
        return True

    def status(self):
        with self.locked():
            data = self.read()
            return {
                "initialized": data is not None,
                "lastSuccess": data.get("last_success") if data else None,
                "lastPlanRefresh": data.get("last_plan_refresh") if data else None,
                "pending": len(data["pending"]) if data else 0,
                "strategy": "planned_end_with_hourly_fallback",
                "scheduledWorkouts": (
                    sum(entry["poll_at"] is not None for entry in data.get("scheduled", {}).values())
                    if data else 0
                ),
                "nextPlannedPoll": (
                    min((
                        entry["poll_at"] for entry in data.get("scheduled", {}).values()
                        if entry["poll_at"] is not None
                    ), default=None)
                    if data else None
                ),
                "nextFallbackPoll": data.get("fallback_at") if data else None,
                "nextReminder": (
                    min((start - REMINDER_LEAD for start in data.get("reminders", {}).values()), default=None)
                    if data else None
                ),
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
    completed = {f'{activity["kind"]}:{activity["workout_id"]}' for activity in activities}
    await asyncio.to_thread(store.finish_scheduled, completed)
    return completed


def planned_workout_schedule(response: dict, now: float) -> list[dict]:
    if (not isinstance(response, dict) or response.get("isError")
            or not isinstance(response.get("workouts"), list)
            or response.get("count") != len(response["workouts"])):
        raise ValueError("Invalid or failed planned workout poll")

    scheduled = []
    seen = set()
    for workout in response["workouts"]:
        if not isinstance(workout, dict):
            raise ValueError("Invalid planned workout")
        workout_id = workout.get("id")
        if not isinstance(workout_id, str) or not workout_id.isdigit() or int(workout_id) <= 0:
            raise ValueError("Invalid planned workout ID")
        if workout_id in seen:
            raise ValueError("Duplicate planned workout ID")
        seen.add(workout_id)

        start_value = workout.get("start_time_planned")
        duration_hours = workout.get("duration_planned")
        if start_value is None or duration_hours is None:
            continue
        if (isinstance(duration_hours, bool) or not isinstance(duration_hours, (int, float))
                or not math.isfinite(duration_hours) or not 0 < duration_hours <= 24):
            continue
        try:
            start = datetime.fromisoformat(start_value)
        except (TypeError, ValueError):
            continue
        if start.tzinfo is None:
            start = start.replace(tzinfo=LOCAL_ZONE)
        else:
            start = start.astimezone(LOCAL_ZONE)
        planned_end = (start + timedelta(hours=duration_hours)).timestamp()
        if planned_end < now - 3 * 3600:
            continue
        scheduled.append({"id": workout_id, "planned_end": planned_end})
    return scheduled


def planned_reminders(response: dict) -> list[dict]:
    if (not isinstance(response, dict) or response.get("isError")
            or not isinstance(response.get("workouts"), list)
            or response.get("count") != len(response["workouts"])):
        raise ValueError("Invalid or failed planned workout poll")
    reminders = []
    seen = set()
    for workout in response["workouts"]:
        if not isinstance(workout, dict):
            raise ValueError("Invalid planned workout")
        workout_id = workout.get("id")
        if not isinstance(workout_id, str) or not workout_id.isdigit() or int(workout_id) <= 0:
            raise ValueError("Invalid planned workout ID")
        if workout_id in seen:
            raise ValueError("Duplicate planned workout ID")
        seen.add(workout_id)
        start_value = workout.get("start_time_planned")
        if workout.get("sport") == "DayOff" or not start_value:
            continue
        if not isinstance(start_value, str) or ("T" not in start_value and " " not in start_value):
            LOG.warning("Skipping workout %s: planned start has no time", workout_id)
            continue
        try:
            start = datetime.fromisoformat(start_value.removesuffix("Z") + "+00:00"
                                           if start_value.endswith("Z") else start_value)
        except (TypeError, ValueError):
            LOG.warning("Skipping workout %s: invalid planned start", workout_id)
            continue
        if start.tzinfo is None:
            first = start.replace(tzinfo=LOCAL_ZONE, fold=0)
            second = start.replace(tzinfo=LOCAL_ZONE, fold=1)
            if first.utcoffset() != second.utcoffset():
                LOG.warning("Skipping workout %s: ambiguous or nonexistent local start", workout_id)
                continue
            start = first
        reminders.append({"id": workout_id, "planned_start": start.timestamp()})
    return reminders


async def refresh_planned_schedule(store: ActivityStore, now: float):
    from tp_mcp.client import TPClient

    today = datetime.fromtimestamp(now, LOCAL_ZONE).date()
    end = today + timedelta(days=PLAN_LOOKAHEAD_DAYS)
    async with TPClient() as client:
        athlete_id = await client.ensure_athlete_id()
    if not isinstance(athlete_id, int) or isinstance(athlete_id, bool) or athlete_id <= 0:
        raise ValueError("Unable to identify the polling athlete")
    response = await tp_get_workouts(today.isoformat(), end.isoformat(), "planned")
    planned = planned_workout_schedule(response, now)
    reminders = planned_reminders(response)
    finished_at = time.time()
    await asyncio.to_thread(store.sync_reminders, athlete_id, reminders, finished_at)
    await asyncio.to_thread(store.sync_schedule, planned, finished_at)


async def run_polling(store: ActivityStore):
    now = time.time()
    try:
        await poll_once(store)
        await asyncio.to_thread(store.set_fallback_at, now + FALLBACK_INTERVAL)
    except Exception:
        LOG.exception("TrainingPeaks activity poll failed; state was not advanced")
        await asyncio.to_thread(store.set_fallback_at, now + 300)

    refresh_at = now
    reminder_retry_at = now
    while True:
        now = time.time()
        reminder_at = await asyncio.to_thread(store.next_reminder)
        if now >= refresh_at or (
            reminder_at is not None and now >= max(reminder_at, reminder_retry_at)
        ):
            try:
                await refresh_planned_schedule(store, now)
                refresh_at = now + PLAN_REFRESH_INTERVAL
                reminder_retry_at = now
            except Exception:
                LOG.exception("TrainingPeaks planned workout refresh failed")
                refresh_at = now + 300
                reminder_retry_at = now + 60

        scheduled_at = await asyncio.to_thread(store.next_scheduled_poll)
        reminder_at = await asyncio.to_thread(store.next_reminder)
        fallback_at = await asyncio.to_thread(store.fallback_at)
        if fallback_at is None:
            fallback_at = now
        scheduled_due = scheduled_at is not None and scheduled_at <= now
        fallback_due = fallback_at <= now
        if scheduled_due or fallback_due:
            try:
                await poll_once(store)
                if scheduled_due:
                    await asyncio.to_thread(store.record_scheduled_poll, now)
                if fallback_due:
                    await asyncio.to_thread(store.set_fallback_at, now + FALLBACK_INTERVAL)
            except Exception:
                LOG.exception("TrainingPeaks activity poll failed; state was not advanced")
                if fallback_due:
                    await asyncio.to_thread(store.set_fallback_at, now + 300)
                await asyncio.sleep(60)
            continue

        next_wake = min(
            refresh_at,
            fallback_at,
            scheduled_at if scheduled_at is not None else float("inf"),
            max(reminder_at, reminder_retry_at) if reminder_at is not None else float("inf"),
        )
        try:
            await asyncio.sleep(max(1, next_wake - now))
        except asyncio.CancelledError:
            raise
