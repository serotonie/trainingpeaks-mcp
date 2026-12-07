import asyncio
import json
import os
import socket
import threading
import unittest
import tempfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import AsyncMock, patch

import httpx
from mcp.types import (
    CallToolRequestParams, ReadResourceRequestParams, SubscribeRequestParams,
    TextContent, Tool, ToolAnnotations, UnsubscribeRequestParams,
)
from starlette.testclient import TestClient
from tp_mcp.client.http import APIResponse, TPClient, no_write_retry

from approval import ApprovalError, ApprovalStore
import server


class ServerTests(unittest.IsolatedAsyncioTestCase):
    async def test_real_mcp_subscription_transports(self):
        from contextlib import asynccontextmanager

        import uvicorn
        from mcp.client import Client
        from mcp.server import Server
        from mcp.server.streamable_http_manager import StreamableHTTPASGIApp, StreamableHTTPSessionManager
        from starlette.applications import Starlette
        from starlette.routing import Route
        from activity_polling import ActivityStore

        with tempfile.TemporaryDirectory() as directory:
            changed = asyncio.Event()
            store = ActivityStore(Path(directory), changed.set)
            store.observe(42, [])
            mcp_server = Server(
                "test",
                on_list_tools=server.list_tools,
                on_call_tool=server.call_tool,
                on_list_resources=server.list_resources,
                on_read_resource=server.read_resource,
                on_subscribe_resource=server.subscribe_resource,
                on_unsubscribe_resource=server.unsubscribe_resource,
                on_subscriptions_listen=server.listen_handler,
            )
            manager = StreamableHTTPSessionManager(mcp_server, session_idle_timeout=1800)

            @asynccontextmanager
            async def lifespan(app):
                async with manager.run():
                    yield

            app = Starlette(lifespan=lifespan, routes=[
                Route("/mcp", server.SubscriptionTransport(StreamableHTTPASGIApp(manager)),
                      methods=["GET", "POST", "DELETE"]),
            ])
            sock = socket.socket()
            sock.bind(("127.0.0.1", 0))
            sock.listen()
            port = sock.getsockname()[1]
            uvicorn_server = uvicorn.Server(uvicorn.Config(app, log_level="critical"))
            received = asyncio.Event()

            async def message_handler(message):
                if getattr(message, "method", None) == "notifications/resources/updated":
                    received.set()

            with (
                patch.dict(os.environ, {"TP_MCP_EVENTS_ENABLED": "true"}),
                patch.object(server, "activity_store", store),
                patch.object(server, "events_changed", changed),
            ):
                task = asyncio.create_task(uvicorn_server.serve(sockets=[sock]))
                publisher = asyncio.create_task(server.publish_events())
                try:
                    async with asyncio.timeout(10):
                        while not uvicorn_server.started:
                            await asyncio.sleep(0.01)
                        url = f"http://127.0.0.1:{port}/mcp"
                        async with (
                            Client(url, mode="legacy", message_handler=message_handler, cache=None) as legacy,
                            Client(url, mode="2026-07-28", cache=None) as modern,
                        ):
                            await legacy.subscribe_resource(server.ACTIVITY_RESOURCE)
                            async with modern.listen(resource_subscriptions=[server.ACTIVITY_RESOURCE]) as stream:
                                await asyncio.sleep(0.1)
                                store.observe(42, [{"kind": "workout", "workout_id": "2"}])
                                event = await anext(stream)
                                self.assertEqual(event.uri, server.ACTIVITY_RESOURCE)
                                await received.wait()
                                resource = await legacy.read_resource(server.ACTIVITY_RESOURCE)
                                self.assertEqual(len(json.loads(resource.contents[0].text)["events"]), 1)
                finally:
                    uvicorn_server.should_exit = True
                    publisher.cancel()
                    await asyncio.gather(publisher, return_exceptions=True)
                    await task
                    server.legacy_subscribers.clear()

    async def test_mcp_activity_resource_and_acknowledgement(self):
        from activity_polling import ActivityStore

        with tempfile.TemporaryDirectory() as directory:
            store = ActivityStore(Path(directory))
            store.observe(42, [])
            store.observe(42, [{"kind": "workout", "workout_id": "1"}])
            with (
                patch.dict(os.environ, {"TP_MCP_EVENTS_ENABLED": "true", "TP_LIVE_ENABLED": "false"}),
                patch.object(server, "activity_store", store),
            ):
                listed = await server.list_resources(None, None)
                self.assertIn(server.ACTIVITY_RESOURCE, [str(item.uri) for item in listed.resources])
                params = ReadResourceRequestParams(uri=server.ACTIVITY_RESOURCE)
                resource = await server.read_resource(None, params)
                event = json.loads(resource.contents[0].text)["events"][0]
                invalid = await server.call_tool(None, CallToolRequestParams(
                    name=server.ACTIVITY_ACK_TOOL, arguments={"event_id": "not-an-id"},
                ))
                self.assertTrue(invalid.is_error)
                self.assertEqual(len(store.pending()), 1)
                for _ in range(2):
                    result = await server.call_tool(None, CallToolRequestParams(
                        name=server.ACTIVITY_ACK_TOOL, arguments={"event_id": event["id"]},
                    ))
                    self.assertFalse(result.is_error)
                    self.assertEqual(json.loads(result.content[0].text)["acknowledged"], event["id"])
                self.assertEqual(store.pending(), [])

    async def test_legacy_subscriptions_are_bound_to_http_session(self):
        from types import SimpleNamespace

        request = SimpleNamespace(headers={"mcp-session-id": "test-session"})
        session = SimpleNamespace(send_resource_updated=AsyncMock())
        ctx = SimpleNamespace(request=request, session=session)
        params = SubscribeRequestParams(uri=server.ACTIVITY_RESOURCE)
        try:
            with patch.object(server, "activity_store", object()):
                await server.subscribe_resource(ctx, params)
                self.assertIn("test-session", server.legacy_subscribers)
                await server.unsubscribe_resource(
                    ctx, UnsubscribeRequestParams(uri=server.ACTIVITY_RESOURCE),
                )
                self.assertNotIn("test-session", server.legacy_subscribers)
                with self.assertRaisesRegex(ValueError, "Unknown"):
                    await server.subscribe_resource(ctx, SubscribeRequestParams(uri="other://resource"))
        finally:
            server.legacy_subscribers.clear()

    async def test_approved_writes_are_not_retried_on_401(self):
        requests = []

        def respond(request):
            requests.append(request.method)
            return httpx.Response(401 if len(requests) % 2 else 200, json={})

        client = TPClient()
        async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as http_client:
            client._client = http_client
            with (
                patch.object(client, "_ensure_access_token", new_callable=AsyncMock,
                             return_value=APIResponse(success=True)),
                patch.object(client, "_throttle", new_callable=AsyncMock),
            ):
                with no_write_retry():
                    result = await client._request("POST", "/test")
                self.assertFalse(result.success)
                self.assertEqual(requests, ["POST"])
                requests.clear()
                with no_write_retry():
                    result = await client._request("GET", "/test")
                self.assertTrue(result.success)
                self.assertEqual(requests, ["GET", "GET"])
                requests.clear()
                result = await client._request("POST", "/test")
                self.assertTrue(result.success)
                self.assertEqual(requests, ["POST", "POST"])

    async def test_offline_blocks_all_tool_calls_even_with_cookie(self):
        with (
            patch.dict(os.environ, {"TP_LIVE_ENABLED": "false", "TP_AUTH_COOKIE": "unused"}),
            patch.object(server.upstream, "call_tool", new_callable=AsyncMock) as call,
        ):
            for name in ("tp_auth_status", "tp_get_profile", "tp_create_workout"):
                result = await server.call_tool(None, CallToolRequestParams(name=name))
                self.assertTrue(result.is_error)
                self.assertEqual(
                    json.loads(result.content[0].text)["error_code"],
                    "LIVE_ACCESS_DISABLED",
                )
            call.assert_not_awaited()

    async def test_offline_still_lists_tools(self):
        tools = await server.upstream.list_tools()
        self.assertIn("tp_get_profile", [tool.name for tool in tools])
        self.assertGreater(len(tools), 0)

    async def test_live_preserves_upstream_error_flag(self):
        with (
            patch.dict(os.environ, {"TP_LIVE_ENABLED": "true"}),
            patch.object(
                server.upstream,
                "call_tool",
                new_callable=AsyncMock,
                return_value=[TextContent(type="text", text='{"isError": true}')],
            ),
        ):
            result = await server.call_tool(None, CallToolRequestParams(name="tp_get_profile"))
            self.assertTrue(result.is_error)

    async def test_live_readonly_blocks_mutations_even_when_called_directly(self):
        with (
            patch.dict(os.environ, {"TP_LIVE_ENABLED": "true", "TP_READ_ONLY": "true"}),
            patch.object(server.upstream, "call_tool", new_callable=AsyncMock) as call,
        ):
            for name in ("tp_create_workout", "tp_delete_workout", "tp_update_ftp"):
                result = await server.call_tool(None, CallToolRequestParams(name=name))
                self.assertTrue(result.is_error)
                self.assertEqual(json.loads(result.content[0].text)["error_code"], "READ_ONLY")
            call.assert_not_awaited()

    async def test_readonly_discovery_contains_only_read_tools(self):
        with patch.dict(os.environ, {"TP_READ_ONLY": "true"}):
            tools = (await server.list_tools(None, None)).tools
            self.assertTrue(all(tool.annotations.read_only_hint for tool in tools))
            self.assertNotIn("tp_create_workout", [tool.name for tool in tools])
            self.assertIn("tp_get_workouts", [tool.name for tool in tools])

    async def test_cookie_file_and_empty_cookie(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "cookie"
            with patch.dict(
                os.environ,
                {"TP_LIVE_ENABLED": "true", "TP_AUTH_COOKIE_FILE": str(path)},
            ):
                path.write_text("")
                with self.assertRaisesRegex(RuntimeError, "empty"):
                    async with server.lifespan(server.app):
                        pass
                path.write_text("test-only-cookie\n")
                with patch.object(server.manager, "run") as run:
                    from contextlib import asynccontextmanager

                    @asynccontextmanager
                    async def mock_run():
                        yield

                    run.return_value = mock_run()
                    async with server.lifespan(server.app):
                        self.assertEqual(os.environ["TP_AUTH_COOKIE"], "test-only-cookie")

    async def test_approval_mode_fails_closed_without_its_secret_and_store(self):
        with patch.dict(os.environ, {"TP_APPROVAL_REQUIRED": "true"}, clear=True):
            with self.assertRaisesRegex(RuntimeError, "TP_APPROVAL_TOKEN_FILE"):
                async with server.lifespan(server.app):
                    self.fail("Server must not start")
            with patch.object(server.upstream, "call_tool", new_callable=AsyncMock) as call:
                with patch.dict(os.environ, {"TP_LIVE_ENABLED": "true", "TP_READ_ONLY": "false"}):
                    result = await server.call_tool(None, CallToolRequestParams(
                        name="tp_delete_workout", arguments={"workout_id": "1"},
                    ))
                self.assertEqual(json.loads(result.content[0].text)["error_code"], "APPROVAL_UNAVAILABLE")
                call.assert_not_awaited()

    def test_invalid_mode_is_rejected(self):
        with patch.dict(os.environ, {"TP_LIVE_ENABLED": "yes"}):
            with self.assertRaises(ValueError):
                server.live_enabled()
        with patch.dict(os.environ, {"TP_READ_ONLY": "yes"}):
            with self.assertRaises(ValueError):
                server.read_only()
        with patch.dict(os.environ, {"TP_APPROVAL_REQUIRED": "yes"}):
            with self.assertRaises(ValueError):
                server.approval_required()


class ApprovalStoreTests(unittest.TestCase):
    def test_expiry_during_claim_fails_closed(self):
        with tempfile.TemporaryDirectory() as directory:
            store = ApprovalStore(Path(directory))
            with patch("approval.time.time", return_value=100):
                proposal = store.create("tp_delete_workout", {"workout_id": "1"})
            expiry = proposal["expires_at"]
            with patch("approval.time.time", side_effect=[expiry - 1, expiry]):
                with self.assertRaisesRegex(ApprovalError, "expired before dispatch"):
                    store.claim(proposal["id"])
            self.assertEqual(store.get(proposal["id"])["status"], "expired")
            with self.assertRaises(ApprovalError):
                store.claim(proposal["id"])

    def test_simultaneous_claims_allow_only_one_winner(self):
        with tempfile.TemporaryDirectory() as directory:
            store = ApprovalStore(Path(directory))
            proposal = store.create("tp_delete_workout", {"workout_id": "1"})
            barrier = threading.Barrier(12)

            def claim():
                barrier.wait(timeout=10)
                try:
                    return store.claim(proposal["id"])["id"]
                except ApprovalError:
                    return None

            with ThreadPoolExecutor(max_workers=12) as executor:
                results = list(executor.map(lambda _: claim(), range(12)))
            self.assertEqual(results.count(proposal["id"]), 1)
            self.assertEqual(store.get(proposal["id"])["status"], "in_progress_or_unknown")

    def test_expired_and_claimed_proposals_cannot_execute(self):
        with tempfile.TemporaryDirectory() as directory:
            store = ApprovalStore(Path(directory))
            with patch("approval.time.time", return_value=100):
                expired = store.create("tp_delete_workout", {"workout_id": "1"})
            with patch("approval.time.time", return_value=100 + 24 * 60 * 60):
                self.assertEqual(store.get(expired["id"])["status"], "expired")
                with self.assertRaises(ApprovalError):
                    store.claim(expired["id"])
            pending = store.create("tp_delete_workout", {"workout_id": "2"})
            self.assertEqual(store.claim(pending["id"])["arguments"], {"workout_id": "2"})
            self.assertEqual(store.get(pending["id"])["status"], "in_progress_or_unknown")
            self.assertEqual(store.get(pending["id"])["arguments"], {"workout_id": "2"})
            with self.assertRaises(ApprovalError):
                ApprovalStore(Path(directory)).claim(pending["id"])

    def test_invalid_ids_cannot_escape_storage_directory(self):
        with tempfile.TemporaryDirectory() as directory:
            with self.assertRaises(ApprovalError):
                ApprovalStore(Path(directory)).get("../secret")


class HTTPTests(unittest.TestCase):
    def test_approval_is_private_bound_to_exact_action_and_single_use(self):
        with tempfile.TemporaryDirectory() as directory:
            env = {
                "TP_LIVE_ENABLED": "true",
                "TP_READ_ONLY": "false",
                "TP_APPROVAL_REQUIRED": "true",
            }
            with (
                patch.dict(os.environ, env),
                patch.object(server, "approval_store", ApprovalStore(Path(directory))),
                patch.object(server, "approval_token", "test-only-token"),
                patch.object(
                    server.upstream,
                    "call_tool",
                    new_callable=AsyncMock,
                    return_value=[TextContent(type="text", text='{"success": true}')],
                ) as call,
            ):
                client = TestClient(server.app, base_url="http://trainingpeaks:3000")
                body = asyncio.run(server.call_tool(None, CallToolRequestParams(
                    name="tp_delete_workout", arguments={"workout_id": "123"},
                )))
                self.assertTrue(body.is_error)
                proposal = json.loads(body.content[0].text)["proposal"]
                call.assert_not_awaited()
                path = f"/approvals/{proposal['id']}"
                self.assertEqual(client.get(path).status_code, 401)
                self.assertEqual(client.post(path).status_code, 401)
                headers = {"Authorization": "Bearer test-only-token"}
                self.assertEqual(client.get(path, headers=headers).json()["arguments"], {"workout_id": "123"})
                result = client.post(path, headers=headers, json={"workout_id": "different"})
                self.assertEqual(result.status_code, 200)
                self.assertEqual(result.json()["status"], "completed")
                call.assert_awaited_once_with("tp_delete_workout", {"workout_id": "123"})
                self.assertEqual(client.post(path, headers=headers).status_code, 409)
                self.assertEqual(client.get(path, headers=headers).json()["status"], "completed")
                self.assertEqual(client.get(path, headers=headers).json()["arguments"], {"workout_id": "123"})
                call.assert_awaited_once()

    def test_invalid_action_is_not_proposed(self):
        with tempfile.TemporaryDirectory() as directory:
            with (
                patch.dict(os.environ, {
                    "TP_LIVE_ENABLED": "true",
                    "TP_READ_ONLY": "false",
                    "TP_APPROVAL_REQUIRED": "true",
                }),
                patch.object(server, "approval_store", ApprovalStore(Path(directory))),
                patch.object(server.upstream, "call_tool", new_callable=AsyncMock) as call,
            ):
                result = asyncio.run(server.call_tool(None, CallToolRequestParams(
                    name="tp_delete_workout", arguments={},
                )))
                self.assertTrue(result.is_error)
                self.assertEqual(json.loads(result.content[0].text)["error_code"], "INVALID_ARGUMENTS")
                call.assert_not_awaited()

    def test_new_read_only_annotated_tool_requires_approval_until_reviewed(self):
        tool = Tool(
            name="tp_get_future_tool", input_schema={"type": "object"},
            annotations=ToolAnnotations(read_only_hint=True),
        )
        with tempfile.TemporaryDirectory() as directory:
            with (
                patch.dict(os.environ, {
                    "TP_LIVE_ENABLED": "true", "TP_READ_ONLY": "false", "TP_APPROVAL_REQUIRED": "true",
                }),
                patch.object(server.upstream, "TOOLS", [tool]),
                patch.object(server, "approval_store", ApprovalStore(Path(directory))),
                patch.object(server.upstream, "call_tool", new_callable=AsyncMock) as call,
            ):
                result = asyncio.run(server.call_tool(None, CallToolRequestParams(name=tool.name, arguments={})))
                self.assertEqual(json.loads(result.content[0].text)["error_code"], "CONFIRMATION_REQUIRED")
                call.assert_not_awaited()

    def test_bulk_actions_cannot_be_proposed_or_confirmed(self):
        examples = (
            ("tp_apply_training_plan", {"plan_id": 1, "start_date": "2027-01-01"}),
            ("tp_reorder_workouts", {"workout_ids": [1, 2]}),
            ("tp_add_athletes_to_group", {"group_id": "1", "athlete_ids": [1, 2]}),
            ("tp_remove_athletes_from_group", {"group_id": "1", "athlete_ids": [1, 2]}),
            ("tp_schedule_library_workout", {
                "library_id": "1", "item_id": "2", "date": "2027-01-01", "athletes": ["1", "2"],
            }),
        )
        with tempfile.TemporaryDirectory() as directory:
            store = ApprovalStore(Path(directory))
            with (
                patch.dict(os.environ, {
                    "TP_LIVE_ENABLED": "true", "TP_READ_ONLY": "false", "TP_APPROVAL_REQUIRED": "true",
                }),
                patch.object(server, "approval_store", store),
                patch.object(server, "approval_token", "test-only-token"),
                patch.object(server.upstream, "call_tool", new_callable=AsyncMock) as call,
            ):
                client = TestClient(server.app, base_url="http://trainingpeaks:3000")
                for name, arguments in examples:
                    with self.subTest(name=name):
                        result = asyncio.run(server.call_tool(None, CallToolRequestParams(
                            name=name, arguments=arguments,
                        )))
                        self.assertEqual(json.loads(result.content[0].text)["error_code"], "UNSAFE_BULK_ACTION")
                        old_proposal = store.create(name, arguments)
                        response = client.post(
                            f"/approvals/{old_proposal['id']}",
                            headers={"Authorization": "Bearer test-only-token"},
                        )
                        self.assertEqual(response.status_code, 403)
                        self.assertEqual(store.get(old_proposal["id"])["status"], "blocked")
                for name, arguments in (
                    ("tp_add_athletes_to_group", {"group_id": "1", "athlete_ids": [1]}),
                    ("tp_schedule_library_workout", {
                        "library_id": "1", "item_id": "2", "date": "2027-01-01", "athletes": ["1"],
                    }),
                ):
                    result = asyncio.run(server.call_tool(None, CallToolRequestParams(
                        name=name, arguments=arguments,
                    )))
                    self.assertEqual(json.loads(result.content[0].text)["error_code"], "CONFIRMATION_REQUIRED")
                call.assert_not_awaited()

    def test_outdated_proposals_cannot_execute(self):
        with tempfile.TemporaryDirectory() as directory:
            store = ApprovalStore(Path(directory))
            with (
                patch.dict(os.environ, {
                    "TP_LIVE_ENABLED": "true", "TP_READ_ONLY": "false", "TP_APPROVAL_REQUIRED": "true",
                }),
                patch.object(server, "approval_store", store),
                patch.object(server, "approval_token", "test-only-token"),
                patch.object(server.upstream, "call_tool", new_callable=AsyncMock) as call,
            ):
                client = TestClient(server.app, base_url="http://trainingpeaks:3000")
                for name, arguments in (
                    ("tp_delete_workout", {}),
                    ("tp_no_longer_exists", {}),
                    ("tp_get_profile", {}),
                ):
                    with self.subTest(name=name):
                        proposal = store.create(name, arguments)
                        path = f"/approvals/{proposal['id']}"
                        headers = {"Authorization": "Bearer test-only-token"}
                        self.assertEqual(client.post(path, headers=headers).status_code, 403)
                        self.assertEqual(store.get(proposal["id"])["status"], "blocked")
                        self.assertEqual(client.post(path, headers=headers).status_code, 409)
                call.assert_not_awaited()

    def test_failed_or_uncertain_action_cannot_be_retried(self):
        with tempfile.TemporaryDirectory() as directory:
            store = ApprovalStore(Path(directory))
            proposal = store.create("tp_delete_workout", {"workout_id": "123"})
            with (
                patch.dict(os.environ, {
                    "TP_LIVE_ENABLED": "true",
                    "TP_READ_ONLY": "false",
                    "TP_APPROVAL_REQUIRED": "true",
                }),
                patch.object(server, "approval_store", store),
                patch.object(server, "approval_token", "test-only-token"),
                patch.object(server.upstream, "call_tool", new_callable=AsyncMock, side_effect=TimeoutError),
            ):
                client = TestClient(server.app, base_url="http://trainingpeaks:3000")
                path = f"/approvals/{proposal['id']}"
                headers = {"Authorization": "Bearer test-only-token"}
                self.assertEqual(client.post(path, headers=headers).json()["status"], "unknown")
                self.assertEqual(client.get(path, headers=headers).json()["arguments"], {"workout_id": "123"})
                self.assertEqual(client.post(path, headers=headers).status_code, 409)

    def test_returned_error_is_uncertain_and_cannot_be_retried(self):
        with tempfile.TemporaryDirectory() as directory:
            store = ApprovalStore(Path(directory))
            proposal = store.create("tp_delete_workout", {"workout_id": "123"})
            with (
                patch.dict(os.environ, {
                    "TP_LIVE_ENABLED": "true",
                    "TP_READ_ONLY": "false",
                    "TP_APPROVAL_REQUIRED": "true",
                }),
                patch.object(server, "approval_store", store),
                patch.object(server, "approval_token", "test-only-token"),
                patch.object(server.upstream, "call_tool", new_callable=AsyncMock,
                             return_value=[TextContent(type="text", text='{"isError": true}')]) as call,
            ):
                client = TestClient(server.app, base_url="http://trainingpeaks:3000")
                path = f"/approvals/{proposal['id']}"
                headers = {"Authorization": "Bearer test-only-token"}
                self.assertEqual(client.post(path, headers=headers).json()["status"], "unknown")
                self.assertEqual(client.post(path, headers=headers).status_code, 409)
                call.assert_awaited_once()

    def test_approval_disables_http_write_retry_during_dispatch(self):
        requests = []

        def respond(request):
            requests.append(request.method)
            return httpx.Response(401, json={})

        async def upstream_call(name, arguments):
            client = TPClient()
            async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as http_client:
                client._client = http_client
                with (
                    patch.object(client, "_ensure_access_token", new_callable=AsyncMock,
                                 return_value=APIResponse(success=True)),
                    patch.object(client, "_throttle", new_callable=AsyncMock),
                ):
                    result = await client._request("DELETE", "/test")
            return [TextContent(type="text", text=json.dumps({"isError": not result.success}))]

        with tempfile.TemporaryDirectory() as directory:
            store = ApprovalStore(Path(directory))
            proposal = store.create("tp_delete_workout", {"workout_id": "123"})
            with (
                patch.dict(os.environ, {
                    "TP_LIVE_ENABLED": "true", "TP_READ_ONLY": "false", "TP_APPROVAL_REQUIRED": "true",
                }),
                patch.object(server, "approval_store", store),
                patch.object(server, "approval_token", "test-only-token"),
                patch.object(server.upstream, "call_tool", side_effect=upstream_call),
            ):
                client = TestClient(server.app, base_url="http://trainingpeaks:3000")
                response = client.post(f"/approvals/{proposal['id']}",
                                       headers={"Authorization": "Bearer test-only-token"})
                self.assertEqual(response.json()["status"], "unknown")
                self.assertEqual(requests, ["DELETE"])

    def test_partial_or_empty_result_is_not_reported_as_completed(self):
        for contents in (
            [TextContent(type="text", text='{"success": false, "created": 2, "failed": 1}')],
            [TextContent(type="text", text='{"added": [1], "errors": [{"message": "failed"}]}')],
            [TextContent(type="text", text='{}')],
            [TextContent(type="text", text='{"error": "failed"}')],
            [TextContent(type="text", text='{"error_code": "API_ERROR"}')],
            [],
        ):
            with self.subTest(contents=contents), tempfile.TemporaryDirectory() as directory:
                store = ApprovalStore(Path(directory))
                proposal = store.create("tp_delete_workout", {"workout_id": "123"})
                with (
                    patch.dict(os.environ, {
                        "TP_LIVE_ENABLED": "true", "TP_READ_ONLY": "false", "TP_APPROVAL_REQUIRED": "true",
                    }),
                    patch.object(server, "approval_store", store),
                    patch.object(server, "approval_token", "test-only-token"),
                    patch.object(server.upstream, "call_tool", new_callable=AsyncMock, return_value=contents),
                ):
                    client = TestClient(server.app, base_url="http://trainingpeaks:3000")
                    path = f"/approvals/{proposal['id']}"
                    headers = {"Authorization": "Bearer test-only-token"}
                    self.assertEqual(client.post(path, headers=headers).json()["status"], "unknown")
                    self.assertEqual(client.post(path, headers=headers).status_code, 409)

    def test_discovery_and_calls_over_http_without_live_access(self):
        headers = {
            "Accept": "application/json, text/event-stream",
            "Host": "trainingpeaks:3000",
        }
        with (
            patch.dict(os.environ, {"TP_LIVE_ENABLED": "false"}),
            patch.object(server.upstream, "call_tool", new_callable=AsyncMock) as call,
            patch.object(server.upstream, "validate_auth", new_callable=AsyncMock) as auth,
            TestClient(server.app, base_url="http://trainingpeaks:3000") as client,
        ):
            health = client.get("/healthz")
            self.assertEqual(health.status_code, 200)
            self.assertFalse(health.json()["liveEnabled"])

            def rpc(method, params, request_id):
                response = client.post(
                    "/mcp",
                    headers=headers,
                    json={"jsonrpc": "2.0", "id": request_id, "method": method, "params": params},
                )
                self.assertEqual(response.status_code, 200, response.text)
                return response.json()["result"]

            result = rpc(
                "initialize",
                {
                    "protocolVersion": "2025-03-26",
                    "capabilities": {},
                    "clientInfo": {"name": "offline-http-test", "version": "1"},
                },
                1,
            )
            self.assertEqual(result["serverInfo"]["name"], "trainingpeaks-mcp")
            tools = rpc("tools/list", {}, 2)["tools"]
            self.assertIn("tp_get_profile", [tool["name"] for tool in tools])
            blocked = rpc("tools/call", {"name": "tp_get_profile", "arguments": {}}, 3)
            self.assertTrue(blocked["isError"])
            self.assertEqual(
                json.loads(blocked["content"][0]["text"])["error_code"],
                "LIVE_ACCESS_DISABLED",
            )
            call.assert_not_awaited()
            auth.assert_not_awaited()


if __name__ == "__main__":
    unittest.main()
