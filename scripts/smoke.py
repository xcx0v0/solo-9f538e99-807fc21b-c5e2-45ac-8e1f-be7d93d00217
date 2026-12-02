#!/usr/bin/env python3
"""Smoke-check a running stack (docker compose up, or local uvicorn).

Usage:
    python3 scripts/smoke.py [BASE_URL]

Runs three scenarios through the JSON API and asserts the expected summaries:

1. healthy batch      -> all compatible, 1 request
2. legacy batch       -> old policies pinpointed, compatible peers cleared
3. reorder fault demo -> invalid response, everything unverified
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parent.parent
TARGET = "backup.example.com/v2"


def load(name: str) -> list[dict]:
    return json.loads((ROOT / "samples" / name).read_text(encoding="utf-8"))


def call(base_url: str, objects: list[dict], budget: int) -> dict:
    response = httpx.post(
        f"{base_url.rstrip('/')}/api/convert-check",
        json={
            "objects": objects,
            "target_api_version": TARGET,
            "max_requests": budget,
        },
        timeout=60,
    )
    response.raise_for_status()
    return response.json()


def main() -> int:
    base_url = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000"
    failures = 0

    healthy = call(base_url, load("healthy-batch.json"), 4)
    print("healthy:", healthy["requests_used"], healthy["summary"])
    if healthy["summary"] != {"compatible": 2, "incompatible": 0, "unverified": 0}:
        print("  FAIL: expected 2 compatible objects")
        failures += 1
    if healthy["requests_used"] != 1:
        print("  FAIL: healthy batch should take exactly 1 request")
        failures += 1

    legacy = call(base_url, load("backup-policies.json"), 20)
    print("legacy:", legacy["requests_used"], legacy["summary"])
    by_name = {o["name"]: o for o in legacy["objects"]}
    if by_name["weekly-archive"]["status"] != "incompatible":
        print("  FAIL: weekly-archive should be incompatible")
        failures += 1
    if by_name["legacy-fileserver"]["status"] != "incompatible":
        print("  FAIL: legacy-fileserver should be incompatible")
        failures += 1
    if legacy["summary"]["unverified"] != 0:
        print("  FAIL: generous budget should leave nothing unverified")
        failures += 1

    reorder = call(base_url, load("reorder-demo.json"), 4)
    print("reorder:", reorder["requests_used"], reorder["summary"])
    if reorder["batch_outcome"] != "invalid":
        print("  FAIL: reordered response must be treated as invalid")
        failures += 1
    if reorder["summary"]["unverified"] != 2:
        print("  FAIL: invalid response must leave both objects unverified")
        failures += 1

    if failures:
        print(f"{failures} check(s) failed")
        return 1
    print("all smoke checks passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
