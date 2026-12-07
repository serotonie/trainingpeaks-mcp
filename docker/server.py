import asyncio
import json
import hmac
import logging
import os
import time
from contextlib import asynccontextmanager
from pathlib import Path

import uvicorn
from jsonschema import ValidationError, validate
from mcp.server import Server, ServerRequestContext
from mcp.server.subscriptions import InMemorySubscriptionBus, ListenHandler, ResourceUpdated
from mcp.server.streamable_http_manager import (
    StreamableHTTPASGIApp,
    StreamableHTTPSessionManager,
)
from mcp.server.transport_security import TransportSecuritySettings
from mcp.types import (
    CallToolRequestParams, CallToolResult, EmptyResult, ListResourcesResult,
    ListToolsResult, ReadResourceResult, Resource, TextContent,
    TextResourceContents, Tool, ToolAnnotations,
)
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse
from starlette.routing import Route
from tp_mcp import server as upstream
from tp_mcp.client.http import no_write_retry
from approval import ApprovalError, ApprovalStore
from activity_polling import HEALTH_MAX_STALE, ActivityStore, run_polling

logger = logging.getLogger("trainingpeaks-http")
approval_store: ApprovalStore | None = None
approval_token: str | None = None
activity_store: ActivityStore | None = None
ACTIVITY_RESOURCE = "trainingpeaks://activity-events"
ACTIVITY_ACK_TOOL = "tp_ack_activity_event"
SESSION_IDLE_TIMEOUT = 1800
subscription_bus = InMemorySubscriptionBus()
listen_handler = ListenHandler(subscription_bus)
legacy_subscribers = {}
events_changed: asyncio.Event | None = None


def mcp_events_enabled() -> bool:
    value = os.environ.get("TP_MCP_EVENTS_ENABLED", "false")
    if value not in ("true", "false"):
        raise ValueError("TP_MCP_EVENTS_ENABLED must be true or false")
    return value == "true"


EVENT_ACK_DEFINITION = Tool(
    name=ACTIVITY_ACK_TOOL,
    description="Acknowledge one event after durable delivery to the single consumer.",
    input_schema={
        "type": "object",
        "properties": {"event_id": {"type": "string", "pattern": "^[0-9a-f]{64}$"}},
        "required": ["event_id"],
        "additionalProperties": False,
    },
    annotations=ToolAnnotations(read_only_hint=False, destructive_hint=True, idempotent_hint=True),
)

APPROVAL_READ_ONLY_TOOLS = frozenset({
    "tp_analyze_workout", "tp_auth_status", "tp_download_workout_file",
    "tp_get_athlete_settings", "tp_get_atp", "tp_get_availability", "tp_get_equipment",
    "tp_get_events", "tp_get_fitness", "tp_get_focus_event", "tp_get_libraries",
    "tp_get_library_item", "tp_get_library_items", "tp_get_metrics", "tp_get_next_event",
    "tp_get_note", "tp_get_note_comments", "tp_get_nutrition", "tp_get_peaks",
    "tp_get_pool_length_settings", "tp_get_profile", "tp_get_strength_summary",
    "tp_get_strength_workout", "tp_get_strength_workouts", "tp_get_training_plan",
    "tp_get_training_plan_workouts", "tp_get_weekly_summary", "tp_get_workout",
    "tp_get_workout_comments", "tp_get_workout_note", "tp_get_workout_prs",
    "tp_get_workout_types", "tp_get_workouts", "tp_get_zone_methods",
    "tp_list_athletes", "tp_list_athletes_in_group", "tp_list_groups",
    "tp_list_notes", "tp_list_training_plans", "tp_search_exercises", "tp_validate_structure",
})


def live_enabled() -> bool:
    value = os.environ.get("TP_LIVE_ENABLED", "false")
    if value not in ("true", "false"):
        raise ValueError("TP_LIVE_ENABLED must be true or false")
    return value == "true"


def read_only() -> bool:
    value = os.environ.get("TP_READ_ONLY", "true")
    if value not in ("true", "false"):
        raise ValueError("TP_READ_ONLY must be true or false")
    return value == "true"


def approval_required() -> bool:
    value = os.environ.get("TP_APPROVAL_REQUIRED", "false")
    if value not in ("true", "false"):
        raise ValueError("TP_APPROVAL_REQUIRED must be true or false")
    return value == "true"


def is_read_only_tool(tool) -> bool:
    annotated_read_only = tool.annotations is not None and tool.annotations.read_only_hint is True
    return annotated_read_only and (not approval_required() or tool.name in APPROVAL_READ_ONLY_TOOLS)


def allowed_tool(tool) -> bool:
    return not read_only() or is_read_only_tool(tool)


def unsafe_bulk_action(name: str, arguments: dict) -> bool:
    if name in {"tp_apply_training_plan", "tp_reorder_workouts"}:
        return True
    if name in {"tp_add_athletes_to_group", "tp_remove_athletes_from_group"}:
        athlete_ids = arguments.get("athlete_ids")
        return isinstance(athlete_ids, list) and len(athlete_ids) > 1
    if name == "tp_schedule_library_workout":
        athletes = arguments.get("athletes")
        return isinstance(athletes, list) and len(athletes) > 1
    return False


async def list_tools(ctx, params) -> ListToolsResult:
    tools = [tool for tool in await upstream.list_tools() if allowed_tool(tool)]
    if mcp_events_enabled():
        tools.append(EVENT_ACK_DEFINITION)
    return ListToolsResult(
        tools=tools
    )


def tool_error(code: str, message: str) -> CallToolResult:
    return CallToolResult(
        is_error=True,
        content=[
            TextContent(
                type="text",
                text=json.dumps({"isError": True, "error_code": code, "message": message}),
            )
        ],
    )


async def call_tool(
    ctx: ServerRequestContext, params: CallToolRequestParams
) -> CallToolResult:
    if params.name == ACTIVITY_ACK_TOOL and mcp_events_enabled():
        if activity_store is None:
            return tool_error("ACTIVITY_POLLING_DISABLED", "Activity polling is disabled.")
        arguments = params.arguments or {}
        try:
            validate(arguments, EVENT_ACK_DEFINITION.input_schema)
        except ValidationError as exc:
            return tool_error("INVALID_ARGUMENTS", f"Invalid tool arguments: {exc.message}")
        event_id = arguments["event_id"]
        await asyncio.to_thread(activity_store.acknowledge, event_id)
        return CallToolResult(content=[TextContent(
            type="text", text=json.dumps({"acknowledged": event_id}),
        )])
    if not live_enabled():
        logger.warning("Blocked tool %s: TrainingPeaks live access disabled", params.name)
        return tool_error(
            "LIVE_ACCESS_DISABLED",
            "TrainingPeaks live access is disabled. No request was sent.",
        )
    tool = next((tool for tool in upstream.TOOLS if tool.name == params.name), None)
    if tool is None:
        logger.warning("Blocked unknown tool %s", params.name)
        return tool_error("UNKNOWN_TOOL", "Unknown TrainingPeaks tool.")
    if not allowed_tool(tool):
        logger.warning("Blocked tool %s: read-only mode", params.name)
        return tool_error("READ_ONLY", "TrainingPeaks is in read-only mode. No request was sent.")
    if approval_required() and not is_read_only_tool(tool):
        if approval_store is None:
            return tool_error("APPROVAL_UNAVAILABLE", "Approval storage is unavailable. No request was sent.")
        arguments = params.arguments or {}
        try:
            validate(arguments, tool.input_schema)
        except ValidationError as exc:
            return tool_error("INVALID_ARGUMENTS", f"Invalid tool arguments: {exc.message}")
        if unsafe_bulk_action(params.name, arguments):
            return tool_error(
                "UNSAFE_BULK_ACTION",
                "This bulk action is unavailable with approval gating. No request was sent.",
            )
        proposal = approval_store.create(params.name, arguments)
        return CallToolResult(
            is_error=True,
            content=[TextContent(
                type="text",
                text=json.dumps({
                    "isError": True,
                    "error_code": "CONFIRMATION_REQUIRED",
                    "message": "No write was made. Ask Nestor to present and approve this exact proposal.",
                    "proposal": proposal,
                }, ensure_ascii=False),
            )],
        )
    contents = await upstream.call_tool(params.name, params.arguments)
    is_error = any(
        json.loads(content.text).get("isError", False) for content in contents
    )
    return CallToolResult(content=contents, is_error=is_error)


async def list_resources(ctx, params) -> ListResourcesResult:
    result = await upstream._on_list_resources(ctx, params)
    if mcp_events_enabled() and (params is None or params.cursor is None):
        result.resources.append(Resource(
            name="activity-events",
            uri=ACTIVITY_RESOURCE,
            mime_type="application/json",
            description="Pending events for one durable consumer; acknowledge only after delivery.",
        ))
    return result


async def read_resource(ctx, params) -> ReadResourceResult:
    if mcp_events_enabled() and str(params.uri) == ACTIVITY_RESOURCE:
        if activity_store is None:
            raise ValueError("Activity polling is disabled")
        events = (await asyncio.to_thread(activity_store.pending))[:100]
        return ReadResourceResult(contents=[TextResourceContents(
            uri=ACTIVITY_RESOURCE, mime_type="application/json", text=json.dumps({"events": events}),
        )])
    return await upstream._on_read_resource(ctx, params)


def session_id(ctx):
    if ctx.request is None:
        raise ValueError("An HTTP session is required for resource subscriptions")
    result = ctx.request.headers.get("mcp-session-id")
    if not result:
        raise ValueError("An HTTP session is required for resource subscriptions")
    return result


async def subscribe_resource(ctx, params):
    if str(params.uri) != ACTIVITY_RESOURCE:
        raise ValueError("Unknown subscribable resource")
    if activity_store is None:
        raise ValueError("Activity polling is disabled")
    sid = session_id(ctx)
    if sid not in legacy_subscribers and len(legacy_subscribers) >= 1024:
        raise ValueError("Too many resource subscribers")
    legacy_subscribers[sid] = (ctx.session, time.monotonic())
    return EmptyResult()


async def unsubscribe_resource(ctx, params):
    if str(params.uri) != ACTIVITY_RESOURCE:
        raise ValueError("Unknown subscribable resource")
    legacy_subscribers.pop(session_id(ctx), None)
    return EmptyResult()


class SubscriptionTransport:
    def __init__(self, transport):
        self.transport = transport

    async def __call__(self, scope, receive, send):
        headers = dict(scope.get("headers", []))
        sid = headers.get(b"mcp-session-id", b"").decode("ascii", errors="ignore")
        if sid in legacy_subscribers:
            session, _ = legacy_subscribers[sid]
            legacy_subscribers[sid] = (session, time.monotonic())
        try:
            await self.transport(scope, receive, send)
        finally:
            if scope.get("method") == "DELETE":
                legacy_subscribers.pop(sid, None)


async def publish_events():
    async def notify(sid, session):
        try:
            await asyncio.wait_for(session.send_resource_updated(ACTIVITY_RESOURCE), timeout=5)
        except Exception:
            logger.exception("Could not notify MCP subscriber")
            current = legacy_subscribers.get(sid)
            if current is not None and current[0] is session:
                legacy_subscribers.pop(sid, None)

    while True:
        try:
            await asyncio.wait_for(events_changed.wait(), timeout=60)
        except TimeoutError:
            pass
        changed = events_changed.is_set()
        events_changed.clear()
        now = time.monotonic()
        for sid, (_, last_request) in list(legacy_subscribers.items()):
            if now - last_request > SESSION_IDLE_TIMEOUT + 60:
                legacy_subscribers.pop(sid, None)
        if not changed:
            continue
        await subscription_bus.publish(ResourceUpdated(uri=ACTIVITY_RESOURCE))
        await asyncio.gather(*(
            notify(sid, session) for sid, (session, _) in list(legacy_subscribers.items())
        ))


server = Server(
    "trainingpeaks-mcp",
    version=upstream.__version__,
    on_list_tools=list_tools,
    on_call_tool=call_tool,
    on_list_resources=list_resources,
    on_read_resource=read_resource,
    on_subscribe_resource=subscribe_resource if mcp_events_enabled() else None,
    on_unsubscribe_resource=unsubscribe_resource if mcp_events_enabled() else None,
    on_subscriptions_listen=listen_handler if mcp_events_enabled() else None,
)
server.extensions.update(upstream.server.extensions)

manager = StreamableHTTPSessionManager(
    server,
    json_response=not mcp_events_enabled(),
    stateless=not mcp_events_enabled(),
    session_idle_timeout=SESSION_IDLE_TIMEOUT if mcp_events_enabled() else None,
    security_settings=TransportSecuritySettings(
        allowed_hosts=["trainingpeaks:3000", "localhost:3000", "127.0.0.1:3000"],
        allowed_origins=["http://trainingpeaks:3000", "http://localhost:3000"],
    ),
)


@asynccontextmanager
async def lifespan(app: Starlette):
    global approval_store, approval_token, activity_store, events_changed
    enabled = live_enabled()
    read_only()
    if approval_required():
        token_file = os.environ.get("TP_APPROVAL_TOKEN_FILE")
        directory = os.environ.get("TP_APPROVAL_DIR")
        if not token_file or not directory:
            raise RuntimeError("TP_APPROVAL_TOKEN_FILE and TP_APPROVAL_DIR are required")
        approval_token = Path(token_file).read_text(encoding="utf-8").strip()
        if len(approval_token) < 32 or not approval_token.isascii():
            raise RuntimeError("TP_APPROVAL_TOKEN_FILE must contain at least 32 ASCII characters")
        approval_store = ApprovalStore(Path(directory))
    cookie_file = os.environ.get("TP_AUTH_COOKIE_FILE")
    if enabled and cookie_file:
        cookie = Path(cookie_file).read_text().strip()
        if not cookie:
            raise RuntimeError("TP_AUTH_COOKIE_FILE is empty")
        os.environ["TP_AUTH_COOKIE"] = cookie
    if enabled and not os.environ.get("TP_AUTH_COOKIE"):
        raise RuntimeError("TP_AUTH_COOKIE is required when TP_LIVE_ENABLED=true")
    logger.info("Starting HTTP MCP; live access enabled: %s", enabled)
    polling = os.environ.get("TP_ACTIVITY_POLL_ENABLED", "false")
    if polling not in ("true", "false"):
        raise ValueError("TP_ACTIVITY_POLL_ENABLED must be true or false")
    if polling == "true" and not enabled:
        raise ValueError("Activity polling requires TP_LIVE_ENABLED=true")
    if mcp_events_enabled() and polling != "true":
        raise ValueError("MCP event subscriptions require activity polling")
    task = None
    notifications_task = None
    if polling == "true":
        if mcp_events_enabled():
            loop = asyncio.get_running_loop()
            event = events_changed = asyncio.Event()
            activity_store = ActivityStore(
                Path(os.environ["TP_ACTIVITY_POLL_DIR"]),
                on_events_changed=lambda: loop.call_soon_threadsafe(event.set),
            )
        else:
            activity_store = ActivityStore(Path(os.environ["TP_ACTIVITY_POLL_DIR"]))
        task = asyncio.create_task(run_polling(activity_store))
        if mcp_events_enabled():
            notifications_task = asyncio.create_task(publish_events())
    try:
        async with manager.run():
            yield
    finally:
        if task is not None:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        if notifications_task is not None:
            notifications_task.cancel()
            await asyncio.gather(notifications_task, return_exceptions=True)
        legacy_subscribers.clear()
        events_changed = None
        activity_store = None
        approval_store = None
        approval_token = None


async def approval(request: Request) -> JSONResponse:
    authorization = request.headers.get("authorization", "")
    expected = f"Bearer {approval_token}" if approval_token is not None else ""
    if not expected or not hmac.compare_digest(authorization, expected):
        return JSONResponse({"error": "Unauthorized"}, status_code=401)
    if not approval_required() or approval_store is None:
        return JSONResponse({"error": "Approval is unavailable"}, status_code=503)
    proposal_id = request.path_params["proposal_id"]
    try:
        if request.method == "GET":
            return JSONResponse(approval_store.get(proposal_id), headers={"Cache-Control": "no-store"})
        if not live_enabled() or read_only():
            return JSONResponse({"error": "Writes are disabled"}, status_code=403)
        proposal = approval_store.claim(proposal_id)
    except ApprovalError as exc:
        return JSONResponse({"error": str(exc)}, status_code=409)

    if unsafe_bulk_action(proposal["tool"], proposal["arguments"]):
        result = {**proposal, "status": "blocked", "error": "Bulk action is unavailable with approval gating."}
        approval_store.finish(proposal_id, result)
        return JSONResponse(result, status_code=403, headers={"Cache-Control": "no-store"})

    tool = next((tool for tool in upstream.TOOLS if tool.name == proposal["tool"]), None)
    if tool is None or is_read_only_tool(tool):
        result = {**proposal, "status": "blocked", "error": "The proposed write tool is no longer available."}
        approval_store.finish(proposal_id, result)
        return JSONResponse(result, status_code=403, headers={"Cache-Control": "no-store"})
    try:
        validate(proposal["arguments"], tool.input_schema)
    except ValidationError:
        result = {**proposal, "status": "blocked", "error": "The proposal no longer matches the tool schema."}
        approval_store.finish(proposal_id, result)
        return JSONResponse(result, status_code=403, headers={"Cache-Control": "no-store"})

    try:
        with no_write_retry():
            contents = await upstream.call_tool(proposal["tool"], proposal["arguments"])
        responses = [json.loads(content.text) for content in contents]
        is_error = not responses or any(
            not isinstance(response, dict)
            or not response
            or bool(response.get("isError"))
            or bool(response.get("error"))
            or bool(response.get("error_code"))
            or response.get("success") is False
            or bool(response.get("errors"))
            or bool(response.get("failed"))
            for response in responses
        )
        result = {
            **proposal,
            "status": "unknown" if is_error else "completed",
            "content": [content.model_dump(mode="json") for content in contents],
        }
        if is_error:
            result["error"] = "Remote state is unknown. Check TrainingPeaks before taking further action."
    except Exception:
        logger.exception("Approved TrainingPeaks action failed; remote state is unknown")
        result = {
            **proposal,
            "status": "unknown",
            "error": "Remote state is unknown. Check TrainingPeaks before taking further action.",
        }
    approval_store.finish(proposal_id, result)
    return JSONResponse(result, headers={"Cache-Control": "no-store"})


async def health(request: Request) -> JSONResponse:
    usage = os.statvfs("/tmp")
    polling = await asyncio.to_thread(activity_store.status) if activity_store else None
    healthy = polling is None or (
        polling["lastSuccess"] is not None
        and time.time() - polling["lastSuccess"] < HEALTH_MAX_STALE
        and polling["lastPlanRefresh"] is not None
        and time.time() - polling["lastPlanRefresh"] < HEALTH_MAX_STALE
    )
    return JSONResponse(
        {
            "status": "ok" if healthy else "polling_stale",
            "transport": "streamableHttp",
            "liveEnabled": live_enabled(),
            "readOnly": read_only(),
            "approvalRequired": approval_required(),
            "activityPolling": polling,
            "tmpUsedBytes": (usage.f_blocks - usage.f_bfree) * usage.f_frsize,
            "tmpCapacityBytes": usage.f_blocks * usage.f_frsize,
        },
        status_code=200 if healthy else 503,
    )


async def activity_events(request: Request) -> JSONResponse:
    if activity_store is None:
        return JSONResponse({"error": "Activity polling is disabled"}, status_code=503)
    if request.method == "GET":
        return JSONResponse(
            {"events": (await asyncio.to_thread(activity_store.pending))[:100]},
            headers={"Cache-Control": "no-store"},
        )
    event_id = request.path_params["event_id"]
    if len(event_id) != 64 or any(c not in "0123456789abcdef" for c in event_id):
        return JSONResponse({"error": "Invalid event ID"}, status_code=400)
    await asyncio.to_thread(activity_store.acknowledge, event_id)
    return JSONResponse({"acknowledged": event_id}, headers={"Cache-Control": "no-store"})


app = Starlette(
    lifespan=lifespan,
    routes=[
        Route("/healthz", health),
        Route("/activity-events", activity_events),
        Route("/activity-events/{event_id}/ack", activity_events, methods=["POST"]),
        Route("/approvals/{proposal_id}", approval, methods=["GET", "POST"]),
        Route("/mcp", SubscriptionTransport(StreamableHTTPASGIApp(manager)), methods=["GET", "POST", "DELETE"]),
    ],
)

if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=3000)
