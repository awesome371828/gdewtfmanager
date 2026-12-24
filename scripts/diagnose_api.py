#!/usr/bin/env python3
"""Read-only API diagnostics from the BOT HOST, without printing credentials."""
from __future__ import annotations

import argparse
import json
import os
import socket
import ssl
import sys
import time
from urllib.error import HTTPError, URLError
from urllib.parse import urlparse
from urllib.request import Request, urlopen


def probe(base: str, api_key: str, timeout: float = 6.0) -> dict:
    """Check DNS and GET /ping; return a safe report without secret values."""
    parsed = urlparse(base)
    if parsed.scheme != "https" or not parsed.hostname or parsed.username or parsed.password:
        raise ValueError("GDEWTF_API_BASE must be a plain HTTPS URL")
    host = parsed.hostname
    report: dict = {"host": host, "key_configured": bool(api_key), "checks": {}}
    started = time.monotonic()
    try:
        addresses = socket.getaddrinfo(host, parsed.port or 443, type=socket.SOCK_STREAM)
        report["checks"]["dns"] = {
            "ok": bool(addresses), "ms": round((time.monotonic() - started) * 1000)
        }
    except OSError as exc:
        report["checks"]["dns"] = {"ok": False, "error": type(exc).__name__}
        return report

    headers = {"Accept": "application/json"}
    if api_key:
        headers["Authorization"] = f"Bearer {api_key}"
        headers["X-API-Key"] = api_key
    req = Request(base.rstrip("/") + "/ping", headers=headers, method="GET")
    started = time.monotonic()
    try:
        with urlopen(req, timeout=timeout, context=ssl.create_default_context()) as response:
            status = response.status
            body = response.read(4096)
            outcome = {
                "ok": 200 <= status < 300,
                "http_status": status,
                "ms": round((time.monotonic() - started) * 1000),
            }
            try:
                payload = json.loads(body)
                if isinstance(payload, dict) and payload.get("ok") is False:
                    outcome["ok"] = False
                    outcome["api_error"] = "api_returned_error"
            except (UnicodeDecodeError, ValueError):
                outcome["response_type"] = "non_json"
            report["checks"]["ping"] = outcome
    except HTTPError as exc:
        report["checks"]["ping"] = {
            "ok": False, "http_status": exc.code,
            "ms": round((time.monotonic() - started) * 1000),
        }
    except (OSError, URLError, TimeoutError) as exc:
        # Never log exception messages: proxies may echo credentials.
        report["checks"]["ping"] = {
            "ok": False, "error": type(exc).__name__,
            "ms": round((time.monotonic() - started) * 1000),
        }
    return report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Diagnose GDE.WTF from bot host")
    parser.add_argument("--timeout", type=float, default=6.0)
    args = parser.parse_args(argv)
    if not 0.1 <= args.timeout <= 30:
        parser.error("--timeout must be between 0.1 and 30 seconds")
    try:
        result = probe(
            os.getenv("GDEWTF_API_BASE", "https://map.gde.wtf/api/ext"),
            os.getenv("GDEWTF_API_KEY", ""),
            timeout=args.timeout,
        )
    except ValueError as exc:
        print(json.dumps({"ok": False, "error": str(exc)}))
        return 2
    print(json.dumps(result, ensure_ascii=False))
    return 0 if result["checks"].get("ping", {}).get("ok") else 1


if __name__ == "__main__":
    sys.exit(main())
