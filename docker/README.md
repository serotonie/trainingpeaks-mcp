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
