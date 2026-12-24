"""Execute the GDE.WTF auth/API/command code without production bot/DB startup.

iris.py starts the Telegram bot and opens PostgreSQL at import time. Load only
its actual relevant definitions; all external calls use mocks or a local stub.
"""
import ast
import asyncio
import json
import logging
import os
from pathlib import Path
import re
import time
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock
import weakref
from html import escape

import aiohttp
from aiohttp import web


def load_integration():
    path = Path(__file__).resolve().parents[1] / "iris.py"
    tree = ast.parse(path.read_text(encoding="utf-8"))
    names = {
        "_TIMEOUT", "_API_SESSION", "_API_SESSION_LOCK",
        "_GDEWTF_API_CACHE", "_GDEWTF_API_CACHE_TTL", "_GDEWTF_API_CACHE_LOCK",
        "_GDEWTFAPICircuitBreaker", "_GDEWTF_API_CIRCUIT",
        "_GDEWTF_CITY_API_CIRCUIT", "_GDEWTF_PROFILE_API_CIRCUIT",
        "_GDEWTF_MODS_API_CIRCUIT", "_GDEWTF_WRITE_API_CIRCUIT",
        "_gdewtf_cache_key", "_gdewtf_invalidate_api_cache", "_gdewtf_stale_read",
        "_api_request", "_api", "_GDEWTF_API_INFLIGHT",
        "_GDEWTF_ACCESS_CACHE", "_GDEWTF_ACCESS_CACHE_TTL", "_GDEWTF_AUTH_LOCKS",
        "_GDEWTF_AUTH_FAILURE_CACHE", "_GDEWTF_AUTH_FAILURE_TTL",
        "_GDEWTF_CONTROLLER_CODES", "_GDEWTF_CONTROLLER_TELEGRAM_IDS",
        "_GDEWTF_READONLY_ACTIONS", "_GDEWTF_COMMAND_ACTIONS",
        "_GDEWTF_ACTION_PERMISSIONS", "_gdewtf_required_permission",
        "_gdewtf_action_from_message", "_gdewtf_perms", "_gdewtf_public_code",
        "_gdewtf_identity_normalize", "_gdewtf_profile_identity_values",
        "_gdewtf_extract_mods", "_gdewtf_profile_matches_telegram",
        "_gdewtf_is_designated_controller", "_gdewtf_is_owner_or_chief",
        "_gdewtf_authorize", "_gdewtf_authorize_locked", "_gdewtf_auth_unavailable",
        "_clean", "_error_text", "gdewtf_command",
    }
    selected = []
    for node in tree.body:
        if isinstance(node, ast.ImportFrom) and node.module == "__future__":
            selected.append(node)
        elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            if node.name in names:
                node.decorator_list = []
                selected.append(node)
                names.remove(node.name)
        elif isinstance(node, (ast.Assign, ast.AnnAssign)):
            targets = node.targets if isinstance(node, ast.Assign) else [node.target]
            if any(isinstance(t, ast.Name) and t.id in names for t in targets):
                selected.append(node)
                names.difference_update(t.id for t in targets if isinstance(t, ast.Name))
    if names:
        raise AssertionError(f"Missing integration definitions: {names}")
    ns = {
        "asyncio": asyncio, "aiohttp": aiohttp, "json": json, "re": re, "os": os,
        "time": time, "weakref": weakref, "escape": escape,
        "API_KEY": "test-key-not-real", "OWNER_ID": 9999,
        "log_gdewtf": logging.getLogger("test.gdewtf"),
        "ChatType": SimpleNamespace(GROUP="group", SUPERGROUP="supergroup"),
        "ChatMemberStatus": SimpleNamespace(LEFT="left", KICKED="kicked"),
        "ParseMode": SimpleNamespace(HTML="HTML"),
        "db": None, "_RECENT_CHAT_USERS": {},
        "_gdewtf_safe_answer": AsyncMock(),
        "bot": SimpleNamespace(
            get_chat_administrators=AsyncMock(return_value=[]),
            get_chat_member=AsyncMock(return_value=SimpleNamespace(status="member")),
            get_me=AsyncMock(return_value=SimpleNamespace(id=123)),
        ),
    }
    exec(compile(ast.Module(body=selected, type_ignores=[]), str(path), "exec"), ns)
    return ns


class AuthorizationRuntimeTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.ns = load_integration()

    async def test_configured_controllers_skip_profile_for_all_known_commands(self):
        api = self.ns["_api"] = AsyncMock(side_effect=AssertionError("Unexpected remote lookup"))
        for user_id in self.ns["_GDEWTF_CONTROLLER_TELEGRAM_IDS"]:
            for action in self.ns["_GDEWTF_COMMAND_ACTIONS"]:
                with self.subTest(user_id=user_id, action=action):
                    self.assertEqual(await self.ns["_gdewtf_authorize"](int(user_id), action), (True, ""))
        api.assert_not_awaited()

    async def test_unknown_user_fails_closed_and_outage_is_temporarily_cached(self):
        api = self.ns["_api"] = AsyncMock(return_value={
            "ok": False, "error": "api_unavailable", "detail": "timeout",
        })
        # A configurable bot owner (not explicitly designated) has no local bypass.
        user = self.ns["OWNER_ID"]
        first = await self.ns["_gdewtf_authorize"](user, "модеры", "controller")
        second = await self.ns["_gdewtf_authorize"](user, "сверка", "controller")
        self.assertFalse(first[0])
        self.assertIn("не ответил", first[1])
        self.assertEqual(first, second)
        self.assertEqual(api.await_count, 1)
        self.assertEqual(api.await_args.args, ("GET", "/mod"))
        self.assertEqual(api.await_args.kwargs["params"], {"q": str(user)})
        # Expired outages allow a fresh verification.
        self.ns["_GDEWTF_AUTH_FAILURE_CACHE"][user] = (time.monotonic() - 31, first[1])
        await self.ns["_gdewtf_authorize"](user, "модеры")
        self.assertEqual(api.await_count, 2)

    async def test_rate_limit_does_not_trigger_username_or_directory_fallback(self):
        api = self.ns["_api"] = AsyncMock(return_value={"ok": False, "error": "rate_limited"})
        allowed, _ = await self.ns["_gdewtf_authorize"](1234, "модеры", "test_user")
        self.assertFalse(allowed)
        self.assertEqual(api.await_count, 1)

    async def test_regular_moderator_still_requires_canonical_identity_and_permission(self):
        for perms, expected in (([], False), (["maint"], True)):
            self.ns["_GDEWTF_ACCESS_CACHE"].clear()
            profile = {"tg_id": 1234, "pub": "RND-TEST", "active": True, "perms": perms}
            api = self.ns["_api"] = AsyncMock(return_value={"ok": True, "mod": profile})
            result = await self.ns["_gdewtf_authorize"](1234, "модеры", "test_user")
            self.assertEqual(result[0], expected)
            self.assertEqual([c.kwargs["params"]["q"] for c in api.await_args_list], ["1234", "RND-TEST"])
            self.assertNotIn(1234, self.ns["_GDEWTF_AUTH_FAILURE_CACHE"])

    async def test_canonical_lookup_outage_is_also_cached(self):
        api = self.ns["_api"] = AsyncMock(side_effect=[
            {"ok": True, "mod": {"tg_id": 1234, "pub": "RND-TEST", "perms": ["maint"]}},
            {"ok": False, "error": "api_unavailable", "detail": "timeout"},
        ])
        first = await self.ns["_gdewtf_authorize"](1234, "модеры")
        self.assertFalse(first[0])
        self.assertEqual(first, await self.ns["_gdewtf_authorize"](1234, "модеры"))
        self.assertEqual(api.await_count, 2)

    def message(self, action):
        user = int(next(iter(self.ns["_GDEWTF_CONTROLLER_TELEGRAM_IDS"])))
        return SimpleNamespace(
            text="!" + action,
            from_user=SimpleNamespace(id=user, username="controller", full_name="Controller"),
            reply_to_message=None,
            chat=SimpleNamespace(type="supergroup", id=-1001),
        )

    async def test_uncertain_warn_does_not_read_or_retry(self):
        api = self.ns["_api"] = AsyncMock()
        write = self.ns["_gdewtf_write"] = AsyncMock(return_value={
            "ok": False, "error": "api_unavailable", "operation_uncertain": True,
        })
        cache = self.ns["_GDEWTF_API_CACHE"]
        cache[("/mod", "test")] = (0, {})
        await self.ns["gdewtf_command"](self.message("варн @testname причина"))
        write.assert_awaited_once()
        self.assertEqual(write.await_args.args[3], "/warn")
        self.assertEqual(write.await_args.kwargs["body"]["expires_in_days"], 14)
        api.assert_not_awaited()
        self.assertFalse(cache)
        self.assertIn("НЕ повторяй", self.ns["_gdewtf_safe_answer"].await_args.args[1])

    async def test_audit_uses_only_directory_and_never_uses_stale_fallback(self):
        for action in ("модеры", "сверка"):
            message = self.message(action)
            api = self.ns["_api"] = AsyncMock(return_value={
                "ok": True, "mods": [{"tg_id": message.from_user.id, "pub": "RND-TEST"}],
                "stale_cache": True,
            })
            await self.ns["gdewtf_command"](message)
            self.assertEqual(api.await_count, 1)
            self.assertEqual(api.await_args.args, ("GET", "/mods"))
            self.assertIn("Сверка не выполнена", self.ns["_gdewtf_safe_answer"].await_args.args[1])
            self.ns["bot"].get_chat_member.assert_not_awaited()

    async def test_audit_completes_for_controller_with_healthy_directory(self):
        message = self.message("модеры")
        self.ns["bot"].get_chat_administrators.return_value = [SimpleNamespace(user=message.from_user)]
        api = self.ns["_api"] = AsyncMock(return_value={
            "ok": True, "mods": [{"tg_id": message.from_user.id, "pub": "RND-TEST"}],
        })
        await self.ns["gdewtf_command"](message)
        self.assertEqual(api.await_count, 1)
        self.assertEqual(api.await_args.args, ("GET", "/mods"))
        self.ns["bot"].get_chat_member.assert_not_awaited()
        self.assertIn("Совпали в обеих системах: <b>1</b>", self.ns["_gdewtf_safe_answer"].await_args.args[1])

    async def test_profile_circuit_does_not_block_a_healthy_moderator_directory(self):
        calls = []
        async def handler(request):
            calls.append(request.path)
            if request.path.endswith("/mod"):
                await asyncio.sleep(0.1)
            return web.json_response({"ok": True, "mods": [{"pub": "RND-TEST"}]})
        app = web.Application()
        app.router.add_get("/api/ext/{endpoint}", handler)
        runner = web.AppRunner(app)
        await runner.setup()
        self.addAsyncCleanup(runner.cleanup)
        server = web.TCPSite(runner, "127.0.0.1", 0)
        await server.start()
        self.ns["API_BASE"] = f"http://127.0.0.1:{server._server.sockets[0].getsockname()[1]}/api/ext"
        async def close_session():
            if self.ns["_API_SESSION"] is not None:
                await self.ns["_API_SESSION"].close()
        self.addAsyncCleanup(close_session)
        for _ in range(3):
            result = await self.ns["_api"]("GET", "/mod", skip_cache=True,
                                           request_timeout=aiohttp.ClientTimeout(total=0.03))
            self.assertEqual(result["detail"], "timeout")
        blocked = await self.ns["_api"]("GET", "/mod", skip_cache=True)
        self.assertEqual(blocked["detail"], "circuit_open")
        directory = await self.ns["_api"]("GET", "/mods")
        self.assertTrue(directory["ok"])
        self.assertEqual(calls, ["/api/ext/mod"] * 3 + ["/api/ext/mods"])


    async def test_directory_circuit_does_not_block_mutating_endpoint(self):
        calls = []
        async def handler(request):
            calls.append((request.method, request.path))
            if request.path.endswith("/mods"):
                await asyncio.sleep(0.10)
            return web.json_response({"ok": True, "mods": []})

        app = web.Application()
        app.router.add_route("*", "/api/ext/{endpoint}", handler)
        runner = web.AppRunner(app)
        await runner.setup()
        self.addAsyncCleanup(runner.cleanup)
        server = web.TCPSite(runner, "127.0.0.1", 0)
        await server.start()
        self.ns["API_BASE"] = f"http://127.0.0.1:{server._server.sockets[0].getsockname()[1]}/api/ext"
        async def close_session():
            if self.ns["_API_SESSION"] is not None:
                await self.ns["_API_SESSION"].close()
        self.addAsyncCleanup(close_session)

        for _ in range(3):
            result = await self.ns["_api"]("GET", "/mods", skip_cache=True,
                                           request_timeout=aiohttp.ClientTimeout(total=0.03))
            self.assertEqual(result["detail"], "timeout")
        blocked = await self.ns["_api"]("GET", "/mods", skip_cache=True)
        self.assertEqual(blocked["detail"], "circuit_open")
        # Never retry a real mutation automatically; this is a local stub.
        write = await self.ns["_api"]("POST", "/ban", body={"q": "RND-TEST", "ban": False})
        self.assertTrue(write["ok"])
        self.assertEqual(calls, [("GET", "/api/ext/mods")] * 3 +
                         [("POST", "/api/ext/ban")])

    async def test_interactive_audit_has_configurable_bounded_deadline(self):
        message = self.message("модеры")
        api = self.ns["_api"] = AsyncMock(return_value={
            "ok": False, "error": "api_unavailable", "detail": "timeout",
        })
        await self.ns["gdewtf_command"](message)
        self.assertEqual(api.await_args.args, ("GET", "/mods"))
        self.assertEqual(api.await_args.kwargs["request_timeout"].total, 10.0)
        self.assertIn("Сверка не выполнена", self.ns["_gdewtf_safe_answer"].await_args.args[1])
        self.ns["bot"].get_chat_member.assert_not_awaited()
    async def test_ping_probes_telegram_and_gdewtf_independently(self):
        message = self.message("ping")
        self.ns["_api"] = AsyncMock(return_value={
            "ok": False, "error": "api_unavailable", "detail": "timeout",
        })
        await self.ns["gdewtf_command"](message)
        self.ns["bot"].get_me.assert_awaited_once()
        self.assertEqual(self.ns["_api"].await_args.args, ("GET", "/ping"))
        self.assertEqual(self.ns["_api"].await_args.kwargs["request_timeout"].total, 2.0)
        reply = self.ns["_gdewtf_safe_answer"].await_args.args[1]
        self.assertIn("GDE.WTF API", reply)
        self.assertIn("Telegram Bot API", reply)


if __name__ == "__main__":
    unittest.main()
