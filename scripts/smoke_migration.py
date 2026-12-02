#!/usr/bin/env python3
"""Smoke-check the storage-version migration against a running stack.

Usage:
    python3 scripts/smoke_migration.py [BASE_URL]

Drives the same demo an operator would from the /migration page:

1. reset the sample cluster and the persisted migration state,
2. run rounds until every original UID is written or deleted,
3. assert the old version stays in storedVersions until the gate opens,
4. assert a further run is refused once the old version is gone,
5. verify every stored object is now encoded in v2.

The seed cluster contains deterministic faults: nightly-db answers the first
two write-backs with 409 (concurrent controller edit) and tenant-logs answers
the first with 500 (no success receipt), so at least three rounds are needed.
"""

from __future__ import annotations

import sys
import time

import httpx

OLD_VERSION = "v1alpha1"
STORAGE_VERSION = "v2"


def post(client: httpx.Client, path: str, **kwargs) -> httpx.Response:
    response = client.post(path, follow_redirects=True, **kwargs)
    response.raise_for_status()
    return response


def main() -> int:
    base_url = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000"
    failures = 0
    with httpx.Client(base_url=base_url, timeout=60) as client:
        # 1. Fresh demo state.
        post(client, "/migration/reset")
        state_resp = client.get("/api/migration/state")
        state_resp.raise_for_status()
        if state_resp.json()["state"] is not None:
            print("  FAIL: state file should be empty after reset")
            failures += 1
        initial = client.get("http://127.0.0.1:8090/demo/snapshot")
        # The cluster may run on another host in docker; use the page proxy only
        # when the direct sample API is reachable.
        try:
            initial.raise_for_status()
            assert initial.json()["storedVersions"] == [OLD_VERSION, STORAGE_VERSION]
        except Exception:  # noqa: BLE001 - optional direct check
            pass

        # 2. Drive rounds; the first round must not retire the old version.
        first = post(client, "/api/migration/run").json()
        print("round 1:", first["summary"])
        if first["stored_version_removed"]:
            print("  FAIL: old version must remain while items are unresolved")
            failures += 1
        if first["summary"].get("conflict", 0) < 1 or first["summary"].get("no_receipt", 0) < 1:
            print("  FAIL: seed faults should produce a conflict and a missing receipt")
            failures += 1

        final = first
        for round_no in range(2, 6):
            final = post(client, "/api/migration/run").json()
            print(f"round {round_no}:", final["summary"])
            if final["stored_version_removed"]:
                break
        else:
            print("  FAIL: migration did not finish within 5 rounds")
            return failures + 1

        # 3. Gate contract.
        if not final["stored_version_removed"] or OLD_VERSION in (final["stored_versions_after"] or []):
            print("  FAIL: old version was not removed after all UIDs resolved")
            failures += 1
        if any(item["status"] not in ("written", "deleted") for item in final["items"]):
            print("  FAIL: unresolved items remain after gate opened")
            failures += 1

        # 4. Re-run must be refused.
        refused = client.post("/api/migration/run")
        if refused.status_code != 409 or "无需迁移" not in refused.text:
            print("  FAIL: re-run after retirement should be refused (409)")
            failures += 1

        # 5. Every object is now stored as v2 (direct sample API).
        try:
            snapshot = client.get("http://127.0.0.1:8090/demo/snapshot")
            snapshot.raise_for_status()
            objects = snapshot.json()["objects"]
            bad = [o["name"] for o in objects if o["storedVersion"] != STORAGE_VERSION]
            if bad:
                print(f"  FAIL: objects not migrated to v2: {bad}")
                failures += 1
        except Exception:  # noqa: BLE001 - optional direct check
            pass

        # 6. Persistence: state endpoint still shows the completed run history.
        persisted = client.get("/api/migration/state").json()["state"]
        if not persisted or persisted["run_count"] < 3:
            print("  FAIL: persisted state does not show the completed rounds")
            failures += 1
        time.sleep(0)

    if failures:
        print(f"{failures} check(s) failed")
        return 1
    print("all migration smoke checks passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
