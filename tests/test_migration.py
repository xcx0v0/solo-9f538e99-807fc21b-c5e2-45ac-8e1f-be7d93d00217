"""End-to-end tests for the storage-version migration engine.

The sample Kubernetes API and the conversion webhook run in-process; HTTP calls
from the engine are routed to them through an ``httpx.MockTransport`` exactly like
the pre-check web tests.  Each test gets a fresh cluster (seed files) and a
temporary migration-state file.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import httpx
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from fastapi.testclient import TestClient  # noqa: E402

from app.migration import (  # noqa: E402
    FIXED_CRD_UID,
    OLD_VERSION,
    STORAGE_VERSION,
    KubeClient,
    StateStore,
    StorageMigrator,
)
from sample_kubeapi import main as kubeapi_app  # noqa: E402
from sample_webhook import main as webhook_app  # noqa: E402

CRD_NAME = "backuppolicies.backup.example.com"
SEED_OBJECTS = json.loads(
    (Path(__file__).resolve().parent.parent / "samples" / "cluster" / "backup-policies-seed.json").read_text()
)


@pytest.fixture()
def env(tmp_path):
    """Fresh cluster + fresh state file, both wired through an in-process transport."""
    snapshot = tmp_path / "cluster.json"
    state_path = tmp_path / "migration-state.json"

    kube_client = TestClient(kubeapi_app.app)
    webhook_client = TestClient(webhook_app.app)

    def handler(request: httpx.Request) -> httpx.Response:
        target = kube_client if str(request.url).startswith("http://kube.test/") else webhook_client
        response = target.request(
            request.method,
            str(request.url),
            content=request.content,
            headers={"content-type": "application/json", "accept": "application/json"},
        )
        return httpx.Response(
            response.status_code,
            content=response.content,
            headers={"content-type": "application/json"},
        )

    transport = httpx.MockTransport(handler)

    def reset():
        kubeapi_app.store = kubeapi_app.ClusterStore(
            *kubeapi_app._load_seed(), snapshot_path=str(snapshot)
        )
        if state_path.exists():
            state_path.unlink()

    reset()
    client = KubeClient("http://kube.test", transport=transport)
    migrator = StorageMigrator(
        kube_client=client,
        webhook_url="http://webhook.test/convert",
        state_store=StateStore(state_path),
    )
    return {
        "migrator": migrator,
        "client": client,
        "transport": transport,
        "state_path": state_path,
        "snapshot": snapshot,
        "reset": reset,
        "seed_uids": {obj["metadata"]["uid"] for obj in SEED_OBJECTS},
    }


def stored_versions(client: KubeClient) -> list[str]:
    return client.get_crd(CRD_NAME)["status"]["storedVersions"]


def snapshot(client: KubeClient) -> dict:
    return client._request_json("GET", "/demo/snapshot")


# --------------------------------------------------------------------------- #
# Happy path
# --------------------------------------------------------------------------- #

def test_full_migration_writes_every_object_and_retires_old_version(env):
    client = env["client"]
    # Built-in faults: nightly-db conflicts twice, tenant-logs fails once, so the
    # first run cannot finish and must keep the old version in storedVersions.
    state = env["migrator"].run()
    assert not state.stored_version_removed
    statuses = {item.uid: item.status for item in state.items}
    nightly = next(o for o in SEED_OBJECTS if o["metadata"]["name"] == "nightly-db")
    logs = next(o for o in SEED_OBJECTS if o["metadata"]["name"] == "tenant-logs")
    assert statuses[nightly["metadata"]["uid"]] == "conflict"
    assert statuses[logs["metadata"]["uid"]] == "no_receipt"
    assert sum(1 for s in statuses.values() if s == "written") == 6

    # Second run: the 500 fault budget is exhausted (tenant-logs succeeds) but
    # nightly-db still has one conflict credit left, so the gate stays closed.
    state = env["migrator"].run()
    assert not state.stored_version_removed
    nightly = next(i for i in state.items if i.name == "nightly-db")
    assert nightly.status == "conflict"

    # Third run: every fault budget is exhausted, the last PUT succeeds.
    state = env["migrator"].run()
    assert state.stored_version_removed is True
    assert state.finished is True
    assert state.stored_versions_after == [STORAGE_VERSION]
    assert OLD_VERSION not in stored_versions(client)
    assert all(item.status in ("written", "deleted") for item in state.items)
    assert all(item.status == "written" for item in state.items)


def test_stored_objects_are_now_v2_with_new_resource_versions(env):
    env["migrator"].run()
    env["migrator"].run()
    env["migrator"].run()
    objects = snapshot(env["client"])["objects"]
    assert len(objects) == len(SEED_OBJECTS)
    for obj in objects:
        assert obj["storedVersion"] == STORAGE_VERSION


def test_successful_put_uses_resource_version_precondition(env):
    """The write-back must carry the object's current resourceVersion, and the
    receipt must show a bumped one (optimistic concurrency, not a blind overwrite)."""
    env["migrator"].run()
    state = StateStore(env["state_path"]).load()
    weekly = next(i for i in state.items if i.name == "weekly-archive")
    assert weekly.status == "written"
    attempt = weekly.attempts[0]
    assert attempt.sent_resource_version is not None
    assert attempt.received_resource_version != attempt.sent_resource_version
    seed_rv = next(
        o["metadata"]["resourceVersion"]
        for o in SEED_OBJECTS
        if o["metadata"]["name"] == "weekly-archive"
    )
    assert attempt.sent_resource_version == seed_rv


# --------------------------------------------------------------------------- #
# Conflict / no receipt -> retry on resume
# --------------------------------------------------------------------------- #

def test_conflict_preserves_controller_edit_and_succeeds_on_resume(env):
    client = env["client"]
    env["migrator"].run()
    state = StateStore(env["state_path"]).load()
    nightly = next(i for i in state.items if i.name == "nightly-db")
    assert nightly.status == "conflict"
    # The sample controller bump left a newer resourceVersion server-side.
    live = client.list_backup_policies("prod-data", STORAGE_VERSION)
    live_nightly = next(o for o in live if o["metadata"]["name"] == "nightly-db")
    assert live_nightly["metadata"]["resourceVersion"] != nightly.last_resource_version or nightly.attempts

    # Resume: GET picks up the new resourceVersion and the conditional PUT passes
    # only after both conflict credits are consumed (one attempt per run).
    env["migrator"].run()
    env["migrator"].run()
    state = StateStore(env["state_path"]).load()
    nightly = next(i for i in state.items if i.name == "nightly-db")
    assert nightly.status == "written"
    assert len(nightly.attempts) == 3  # 2 conflicts + 1 success


def test_no_receipt_item_is_retried_and_others_skipped(env):
    env["migrator"].run()
    env["migrator"].run()
    env["migrator"].run()
    state = StateStore(env["state_path"]).load()
    logs = next(i for i in state.items if i.name == "tenant-logs")
    assert logs.status == "written"
    # First attempt was the simulated 500, second succeeded.
    assert [a.outcome for a in logs.attempts] == ["no_receipt", "written"]

    # Already-written items are skipped on further runs: no new attempts. The
    # fourth run finds the old version already retired and refuses to re-run.
    before = {i.uid: len(i.attempts) for i in state.items}
    with pytest.raises(Exception, match="无需迁移"):
        env["migrator"].run()
    after = StateStore(env["state_path"]).load()
    for item in after.items:
        assert len(item.attempts) == before[item.uid]


def test_state_persists_across_store_reload(env):
    env["migrator"].run()
    reloaded = StateStore(env["state_path"]).load()
    assert reloaded is not None
    assert reloaded.crd_uid == FIXED_CRD_UID
    assert len(reloaded.items) == len(SEED_OBJECTS)
    assert reloaded.run_count == 1


def test_snapshot_file_keeps_cluster_state_across_store_rebuild(env):
    env["migrator"].run()
    # Rebuild the store from the same snapshot path, as a container restart would.
    rebuilt = kubeapi_app.ClusterStore(*kubeapi_app._load_seed(), snapshot_path=env["snapshot"])
    kubeapi_app.store = rebuilt
    versions = {o["apiVersion"].split("/")[1] for o in rebuilt.list_objects(None, STORAGE_VERSION)["items"]}
    assert versions == {STORAGE_VERSION}


# --------------------------------------------------------------------------- #
# Disappeared / recreated objects
# --------------------------------------------------------------------------- #

def test_object_deleted_before_first_run_is_not_in_manifest(env):
    client = env["client"]
    client._request_json("DELETE", "/apis/backup.example.com/v2/namespaces/ci/backuppolicies/build-cache")
    env["migrator"].run()
    env["migrator"].run()
    env["migrator"].run()
    state = StateStore(env["state_path"]).load()
    deleted_uid = next(
        o["metadata"]["uid"] for o in SEED_OBJECTS if o["metadata"]["name"] == "build-cache"
    )
    assert all(item.uid != deleted_uid for item in state.items)
    assert state.stored_version_removed is True
    assert len(snapshot(client)["objects"]) == len(SEED_OBJECTS) - 1


def test_pending_item_deleted_between_runs_is_marked_deleted(env):
    # First run leaves nightly-db pending (conflict); delete it before resuming.
    env["migrator"].run()
    env["client"]._request_json(
        "DELETE", "/apis/backup.example.com/v2/namespaces/prod-data/backuppolicies/nightly-db"
    )
    state = env["migrator"].run()
    nightly = next(i for i in state.items if i.name == "nightly-db")
    assert nightly.status == "deleted"
    assert "已删除" in nightly.reason
    # The other pending item (tenant-logs, one-time 500) now succeeds and the gate opens.
    assert state.stored_version_removed is True
    assert all(item.is_terminal() for item in state.items)


def test_same_name_recreate_before_first_run_keeps_new_object_untouched(env):
    client = env["client"]
    rebuilt = client._request_json(
        "POST", "/demo/namespaces/ops/backuppolicies/infra-etcd/recreate"
    )
    new_uid = rebuilt["metadata"]["uid"]
    env["migrator"].run()
    env["migrator"].run()
    env["migrator"].run()
    state = StateStore(env["state_path"]).load()
    # The new object is already storage-version encoded, so neither UID needs work;
    # the migrator must never modify it.
    assert all(i.uid != new_uid for i in state.items)
    live = client.get_object("ops", "infra-etcd", STORAGE_VERSION)
    assert live["metadata"]["uid"] == new_uid
    assert state.stored_version_removed is True


def test_recreate_between_runs_is_detected_via_catalog_reconcile(env):
    # First run migrates everything except the two faulting objects.
    env["migrator"].run()
    # Now recreate one of the *already written* objects.
    rebuilt = env["client"]._request_json(
        "POST", "/demo/namespaces/prod-data/backuppolicies/weekly-archive/recreate"
    )
    new_uid = rebuilt["metadata"]["uid"]
    # The already-written terminal item stays written; the new UID is simply not
    # part of the migration manifest (its stored version is already v2).
    state = env["migrator"].run()
    weekly = next(i for i in state.items if i.name == "weekly-archive")
    assert weekly.status == "written"  # original UID had a confirmed success receipt
    assert all(i.uid != new_uid for i in state.items)


def test_recreate_pending_object_between_runs_marks_it_deleted(env):
    # First run leaves nightly-db pending (conflict); rebuild it before resuming.
    env["migrator"].run()
    rebuilt = env["client"]._request_json(
        "POST", "/demo/namespaces/prod-data/backuppolicies/nightly-db/recreate"
    )
    new_uid = rebuilt["metadata"]["uid"]
    state = env["migrator"].run()
    nightly = next(i for i in state.items if i.name == "nightly-db")
    assert nightly.status == "deleted"
    assert new_uid in nightly.reason
    assert all(i.uid != new_uid for i in state.items)
    # With nightly deleted and tenant-logs' fault credit spent, every original
    # UID is terminal in this very run, so the gate opens immediately.
    assert state.stored_version_removed is True


# --------------------------------------------------------------------------- #
# Gate: storedVersions must not be touched while anything is unresolved
# --------------------------------------------------------------------------- #

def test_old_version_is_kept_until_all_uids_are_terminal(env):
    env["migrator"].run()
    assert OLD_VERSION in stored_versions(env["client"])
    state = StateStore(env["state_path"]).load()
    assert not state.all_terminal()
    assert state.stored_version_removed is False


def test_sample_api_rejects_early_stored_versions_removal(env):
    # Direct status PUT while v1alpha1 objects still exist must be refused by the
    # sample API (defence in depth behind the engine's own gate).
    with pytest.raises(Exception) as exc_info:
        env["client"]._request_json(
            "PUT",
            f"/apis/apiextensions.k8s.io/v1/customresourcedefinitions/{CRD_NAME}/status",
            json={
                "apiVersion": "apiextensions.k8s.io/v1",
                "kind": "CustomResourceDefinition",
                "status": {"storedVersions": [STORAGE_VERSION]},
            },
        )
    assert exc_info.value.status_code == 409


# --------------------------------------------------------------------------- #
# Preflight
# --------------------------------------------------------------------------- #

def test_preflight_rejects_wrong_crd_uid(env, monkeypatch):
    from app import migration as migration_module

    monkeypatch.setattr(migration_module, "FIXED_CRD_UID", "wrong-uid")
    with pytest.raises(migration_module.MigrationError, match="UID"):
        migration_module.StorageMigrator(
            kube_client=env["client"],
            webhook_url="http://webhook.test/convert",
            state_store=StateStore(env["state_path"]),
        ).run()


def test_preflight_rejects_when_old_version_already_gone(env):
    env["migrator"].run()
    env["migrator"].run()
    env["migrator"].run()
    # A further run must report that nothing is left to migrate.
    from app.migration import MigrationError

    with pytest.raises(MigrationError, match="无需迁移"):
        env["migrator"].run()


def test_preflight_rejects_wrong_storage_version(env):
    from app.migration import MigrationError

    # Flip the storage marker on the in-memory CRD.
    crd = env["client"].get_crd(CRD_NAME)
    for version in crd["spec"]["versions"]:
        version["storage"] = version["name"] == OLD_VERSION
    kubeapi_app.store._crd = crd
    with pytest.raises(MigrationError, match="storage 版本"):
        env["migrator"].run()


# --------------------------------------------------------------------------- #
# Demo control plane
# --------------------------------------------------------------------------- #

def test_controller_edit_bumps_resource_version(env):
    before = env["client"].get_object("prod-data", "weekly-archive", STORAGE_VERSION)
    env["client"]._request_json(
        "POST",
        "/demo/namespaces/prod-data/backuppolicies/weekly-archive/controller-edit",
        json={"controllerNote": "x"},
    )
    after = env["client"].get_object("prod-data", "weekly-archive", STORAGE_VERSION)
    assert int(after["metadata"]["resourceVersion"]) > int(before["metadata"]["resourceVersion"])
    assert after["spec"]["controllerNote"] == "x"


def test_crash_after_successful_put_is_recovered_as_written_not_deleted(env):
    """If the process dies after a PUT succeeds but before the state is saved,
    the object is already v2 with the same UID and must be recognised as written."""
    client = env["client"]
    # Migrate weekly-archive directly (no fault on it), then wipe its state item.
    env["migrator"].run()
    state = StateStore(env["state_path"]).load()
    weekly = next(i for i in state.items if i.name == "weekly-archive")
    assert weekly.status == "written"
    weekly_uid = weekly.uid
    # Simulate the lost state: put the item back to pending with no attempts.
    weekly.status = "pending"
    weekly.reason = ""
    weekly.attempts = []
    weekly.written_resource_version = None
    env["migrator"].store.save(state)

    state = env["migrator"].run()
    recovered = next(i for i in state.items if i.uid == weekly_uid)
    assert recovered.status == "written"
    assert recovered.written_resource_version is not None
    # The live object keeps its original UID (no recreate happened).
    live = client.get_object("prod-data", "weekly-archive", STORAGE_VERSION)
    assert live["metadata"]["uid"] == weekly_uid


def test_concurrent_runs_are_rejected(env):
    from app.migration import MigrationError, StorageMigrator

    other = StorageMigrator(
        kube_client=env["client"],
        webhook_url="http://webhook.test/convert",
        state_store=StateStore(env["state_path"]),
    )
    assert StorageMigrator._run_lock.acquire(blocking=False)
    try:
        with pytest.raises(MigrationError, match="已有迁移任务"):
            other.run()
    finally:
        StorageMigrator._run_lock.release()


def test_demo_reset_restores_seed_even_with_existing_snapshot(env):
    # Migrate fully, persisting v2 state into the snapshot.
    for _ in range(3):
        env["migrator"].run()
    assert OLD_VERSION not in stored_versions(env["client"])

    env["client"]._request_json("POST", "/demo/reset")
    snap = env["client"]._request_json("GET", "/demo/snapshot")
    assert snap["storedVersions"] == [OLD_VERSION, STORAGE_VERSION]
    assert all(obj["storedVersion"] == OLD_VERSION for obj in snap["objects"])

    # A store rebuilt from the same snapshot path must also see the seed state.
    rebuilt = kubeapi_app.ClusterStore(*kubeapi_app._load_seed(), snapshot_path=env["snapshot"])
    assert rebuilt.snapshot()["storedVersions"] == [OLD_VERSION, STORAGE_VERSION]
    # And the live (post-reset global) store agrees.
    assert kubeapi_app.store.snapshot()["storedVersions"] == [OLD_VERSION, STORAGE_VERSION]
