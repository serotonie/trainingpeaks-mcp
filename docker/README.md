# Docker HTTP deployment

This fork adds native Streamable HTTP using the MCP SDK's ASGI transport.
No stdio subprocess or bridge is used. GitHub Actions builds and tests
`linux/amd64` and `linux/arm64` images, then publishes them to
`ghcr.io/serotonie/trainingpeaks-mcp:latest` and an immutable `sha-<commit>` tag.
No local image build is needed on the deployment infrastructure.

The image installs the fork's own source. Runtime dependencies are pinned with
hashes in `requirements.txt`; `requirements.in` declares direct dependencies.
Use Python 3.12 when regenerating that lock.

## Runtime

- Run as UID/GID `1000:1000`, drop all capabilities and use a read-only root.
- Mount a writable tmpfs at `/tmp` (128 MiB is sufficient for offline mode).
- Attach only to the internal Docker Swarm MCP overlay, with service name
  `trainingpeaks`. No host port is necessary.
- MCP endpoint: `http://trainingpeaks:3000/mcp`.
- Health endpoint: `http://trainingpeaks:3000/healthz`.
- `TP_LIVE_ENABLED=false` by default: tool discovery and UI resources work,
  but every tool call returns an explicit `LIVE_ACCESS_DISABLED` error without
  invoking upstream handlers. Startup never validates credentials remotely.
- `TP_READ_ONLY=true` by default: only upstream tools annotated read-only are
  advertised. Direct calls to write tools are rejected before dispatch, even
  when the caller ignores discovery. This does not make the cookie itself
  read-only: it remains a full-account credential.
- For approval-gated writes, set `TP_READ_ONLY=false` and
  `TP_APPROVAL_REQUIRED=true`. A write tool validates its arguments and returns
  `CONFIRMATION_REQUIRED` with an immutable proposal instead of calling
  TrainingPeaks. Proposals expire after 24 hours.
- In approval mode, direct reads must both have the upstream read-only annotation
  and appear in the reviewed `APPROVAL_READ_ONLY_TOOLS` allowlist. Newly added
  tools require approval until reviewed, even if their names or annotations say
  read-only. Review existing allowlisted handlers when upgrading upstream too;
  names and annotations cannot prove a handler has no side effects.
- Set `TP_APPROVAL_DIR` to a private, persistent, writable directory and
  `TP_APPROVAL_TOKEN_FILE` to a separate secret shared only with the trusted
  approver. With `Authorization: Bearer <token>`, the approver can inspect
  `GET /approvals/<id>` and, after presenting the exact action and arguments
  and receiving explicit approval, execute it with `POST /approvals/<id>`.
  The POST body is ignored. A proposal is claimed durably before dispatch and
  cannot be executed twice, including after a restart. A claim with unknown
  outcome must be checked in TrainingPeaks; it is never automatically retried.
  Errors returned by the upstream handler are also treated as unknown, since
  they do not prove that the remote action did not take place. Partial or empty
  results are also unknown rather than successful.
  During an approved action, the TrainingPeaks client does not retry POST,
  PUT, PATCH or DELETE requests after a 401 response.
  Approval binds the tool name and arguments, not a snapshot of remote data.
  At confirmation, proposals are checked again against the current write-tool
  list and schema; outdated proposals are blocked without a remote request.
  This does not detect a change in a tool's implementation when its schema is
  unchanged; review outstanding proposals when upgrading the server.
  Bulk tools can perform multiple writes and can continue after an individual
  failure; applying a plan also reads its current contents at execution time.
  Approval mode therefore blocks applying plans, reordering workouts, and
  group or library operations involving multiple athletes. These restrictions
  also apply to already-created proposals. Other clients, including calendar
  syncs, are not blocked by this approval mechanism.
  Keep the cookie and approval token out of the coach container. The approver
  is responsible for authenticating the person and obtaining their confirmation.
- Approval is opt-in to preserve existing deployments. With approval disabled,
  `TP_READ_ONLY=false` still permits unrestricted writes. The approval token
  and calls are not encrypted over HTTP; isolate the network or add TLS.
- For Docker secrets, set `TP_AUTH_COOKIE_FILE=/run/secrets/trainingpeaks_auth_cookie`.
  The cookie is read at startup without printing it or placing it in the service
  specification. An empty or unreadable file fails startup.
- Health reports `readOnly`, `tmpUsedBytes` and `tmpCapacityBytes` to measure
  temporary storage during read workloads. Downloads and analysis can write
  files; capacity measured for JSON reads does not size those workloads.
- MCP itself has no HTTP authentication; do not expose this service publicly.
- Live use is a separate operation: supply `TP_AUTH_COOKIE` through your
  orchestrator's secret mechanism and set `TP_LIVE_ENABLED=true`. Startup fails
  if live mode is enabled without a cookie. Never commit credentials.

Unit and HTTP protocol tests run in the image build without contacting
TrainingPeaks. The health endpoint reports the live-access flag so a healthy
service is not mistaken for an authenticated TrainingPeaks connection.

## Completed activity polling

Set `TP_ACTIVITY_POLL_ENABLED=true` and mount an existing private writable
directory at `TP_ACTIVITY_POLL_DIR`. Live access must also be enabled.
Without an LLM, the HTTP MCP process refreshes the next seven days of planned
workouts hourly and schedules checks 10 minutes after each usable planned
finish time. An incomplete workout is checked up to four times at 15-minute
intervals; a general hourly scan remains as a fallback for unscheduled,
manual, delayed or strength sessions. Planned workouts without a usable start
time or duration are covered by the fallback. Checks read the last 30 calendar
days in Europe/Zurich, including structured strength details (device uploads
can have zero completed sets). Only completed sessions are observed; a planned
session that later completes is a new event. Manual completions are included.
The first successful scan establishes a baseline without notifications,
including when it is empty. Both completion lists must succeed before
advancing state. Poll failures are logged and retried.

For standard workouts with a planned start, a durable reminder event is created
30 minutes before that start, after re-reading the current planned workouts.
The reminder is keyed by athlete, workout ID and start instant; a changed start
can produce a new reminder. Explicit UTC offsets are respected; naive times are
Europe/Zurich, and ambiguous or nonexistent local times are skipped. No reminder
is emitted at or after the start, even after an outage. A workout discovered
less than 30 minutes ahead can receive a late reminder, but hourly calendar
refreshes can miss workouts added shortly before they start. Day-off entries
are excluded; the coach must re-read and check the workout before relaying.
Entries without an explicit time, including structured strength workouts whose
list has no start time, cannot be reminded automatically. An active old cron
for the same start can duplicate a reminder: migrate it before enabling this.

Identities are athlete + workout kind + workout ID, not titles or timestamps.
The private atomic state retains observed identities across restarts and queues
only IDs, never activity text or metrics. It refuses a changed athlete or corrupt
state rather than silently resetting the baseline. Deleted/reappearing sessions
and metric updates do not produce new events. Pairing that changes a workout ID
can produce a new event. Imports dated more than 30 days ago are not detected;
an outage longer than this window cannot be recovered exhaustively. The identity
ledger is retained indefinitely: monitor storage and do not delete it casually.

`GET /activity-events` returns `{"events": [...]}` (up to 100 pending events).
`POST /activity-events/<id>/ack` removes an event after durable acceptance
by the consumer. Retrying an acknowledgement is safe. These are legacy
application HTTP endpoints, not a webhook. Consumers need not use Nanobot:
completion events contain `id`, `athlete_id`, `kind` and
`workout_id`; reminders also contain `event_type: "reminder"` and the planned
start as a Unix timestamp in `planned_start`. A missing `event_type` means
completion. Use the event `id` for deduplication, revalidate a reminder before
delivery, and never deliver it after its planned start. Acknowledgement removes
the event globally: this queue is intended for one logical consumer, not
independent fan-out or per-subscriber offsets. Implement fan-out downstream.

For MCP subscriptions, opt in with `TP_MCP_EVENTS_ENABLED=true`. This switches
the MCP HTTP transport to stateful sessions for older clients and exposes the
resource `trainingpeaks://activity-events` with the same JSON queue. Its
`tp_ack_activity_event` tool accepts `{"event_id":"<id>"}` and returns
`{"acknowledged":"<id>"}`; it only changes the local queue, not TrainingPeaks,
and is idempotent. Legacy clients use `resources/subscribe`; modern clients use
`subscriptions/listen`. Sessions idle for 30 minutes are closed. Subscribe
before reading and reread after every connection or reconnection: notifications
are best-effort hints, not a durable event log. The HTTP and MCP interfaces
acknowledge the same global queue; never run independent consumers together.
Run a single MCP/polling process: notifications are local to that process.
The acknowledgement tool is advertised even in TrainingPeaks read-only mode.
It can discard events, so restrict which agents can call it.

These routes, like MCP, have **no HTTP authentication** and are exclusively for the private MCP network.
Anyone on that network can read or acknowledge events; never publish them.
Health includes `activityPolling` with `initialized`, `lastSuccess`,
`lastPlanRefresh`, `pending`, the polling `strategy`, and the next planned,
fallback and reminder timestamps.
Monitor a missing/stale successful scan (e.g. over 90 minutes) independently of
HTTP availability and watch persistent polling errors.
With polling enabled, health returns 503 before the first successful scan and
planned-workout refresh, or after 90 minutes without either; allow a startup
grace period for initial requests.

The optional `docker/coach_activity_relay.py` runs in a Nanobot image, **not**
the TrainingPeaks container. It uses the current Nanobot
`LocalTriggerStore.enqueue(..., idempotency_key=...)` interface and needs only:

- `COACH_TRIGGER_WORKSPACE`: a workspace-shaped directory containing the coach's
  mounted `triggers` directory, not its full workspace or OAuth storage;
- `COACH_ACTIVITY_TRIGGER_ID_FILE`: an existing enabled local trigger bound to
  `websocket:nestor-coach`;
- `COACH_ACTIVITY_HEALTH_FILE`: a writable health marker;
- `TP_ACTIVITY_URL`: the private MCP origin (default `http://trainingpeaks:3000`).

It forwards events every 15 seconds and acknowledges only after an idempotent,
durable local enqueue. Expired reminders are acknowledged without enqueueing.
A lost acknowledgement is retried with the same key. Deploy the updated relay
before enabling the new reminder-producing MCP; older relays misinterpret
reminder events as completed workouts.
Acceptance is not proof of coach completion or Signal delivery: monitor trigger
runs and Nestor's peer/channel outboxes. The trigger asks the coach to explicitly
enqueue useful results to Nestor with a stable peer message ID; local trigger
results are not automatically forwarded like cron results. An interrupted
agent turn may replay, so inspect uncertain writes rather than repeating them.
The relay is trusted and can enqueue coach turns; mount only the trigger
directory. It receives no TrainingPeaks cookie or approval token.
