"""End-to-end page tests for the storage-version migration dashboard."""

from __future__ import annotations

import sys
from pathlib import Path

import httpx
import pytest
from fastapi.testclient import TestClient

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import app.main as page_app  # noqa: E402
from app.migration import StateStore  # noqa: E402
from sample_kubeapi import main as kubeapi_app  # noqa: E402
from sample_webhook import main as webhook_app  # noqa: E402


@pytest.fixture()
def client(tmp_path, monkeypatch):
    snapshot = tmp_path / "cluster.json"
    state_path = tmp_path / "migration-state.json"

    kube = TestClient(kubeapi_app.app)
    webhook = TestClient(webhook_app.app)
    kubeapi_app.store = kubeapi_app.ClusterStore(*kubeapi_app._load_seed(), snapshot_path=str(snapshot))

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        target = webhook if url.startswith("http://webhook.test/") else kube
        response = target.request(
            request.method,
            url,
            content=request.content,
            headers={"content-type": "application/json", "accept": "application/json"},
        )
        return httpx.Response(
            response.status_code,
            content=response.content,
            headers={"content-type": "application/json"},
        )

    transport = httpx.MockTransport(handler)
    monkeypatch.setattr(page_app, "KUBEAPI_BASE_URL", "http://kube.test")
    monkeypatch.setattr(page_app, "WEBHOOK_URL", "http://webhook.test/convert")
    monkeypatch.setattr(page_app, "MIGRATION_STATE_PATH", str(state_path))
    monkeypatch.setattr(page_app, "KUBEAPI_TIMEOUT_SECONDS", 5.0)
    monkeypatch.setattr(page_app, "WEBHOOK_TIMEOUT_SECONDS", 5.0)

    # Every KubeClient built inside the app (including its conversion-webhook
    # calls, which reuse the client's transport) routes through the mock handler.
    from app import migration as migration_module

    original_init = migration_module.KubeClient.__init__

    def init_with_mock(self, base_url, timeout_seconds=migration_module.DEFAULT_TIMEOUT, transport=None):  # type: ignore[no-untyped-def]
        original_init(self, base_url, timeout_seconds=timeout_seconds, transport=transport or mock_transport)

    mock_transport = transport
    monkeypatch.setattr(migration_module.KubeClient, "__init__", init_with_mock)
    yield TestClient(page_app.app)


def test_migration_page_renders(client):
    response = client.get("/migration")
    assert response.status_code == 200
    assert "BackupPolicy Storage 版本迁移" in response.text
    assert "backuppolicies.backup.example.com" in response.text
    assert "v1alpha1" in response.text and "v2" in response.text


def test_migration_run_then_resume_via_pages(client):
    # First run: built-in faults leave two items pending.
    response = client.post("/migration/run", follow_redirects=False)
    assert response.status_code == 200
    assert "冲突待续跑" in response.text or "无回执待续跑" in response.text
    assert "旧版保留中" in response.text

    # JSON state endpoint.
    state = client.get("/api/migration/state").json()
    assert state["state"] is not None
    assert state["state"]["run_count"] == 1
    assert state["snapshot"]["storedVersions"] == ["v1alpha1", "v2"]

    # Drive remaining runs until the old version is retired.
    for _ in range(3):
        response = client.post("/api/migration/run")
        body = response.json()
        if body.get("stored_version_removed"):
            break
    assert body["stored_version_removed"] is True
    assert body["stored_versions_after"] == ["v2"]

    page = client.get("/migration").text
    assert "旧版已移除" in page
    assert "已写回" in page


def test_demo_controller_edit_proxy(client):
    response = client.post(
        "/api/demo/namespaces/prod-data/backuppolicies/weekly-archive/controller-edit",
        json={"controllerNote": "page-demo"},
    )
    assert response.status_code == 200
    assert response.json()["spec"]["controllerNote"] == "page-demo"


def test_demo_recreate_proxy(client):
    response = client.post(
        "/api/demo/namespaces/ops/backuppolicies/infra-etcd/recreate"
    )
    assert response.status_code == 200
    body = response.json()
    assert body["metadata"]["uid"].startswith("rebuilt-")


def test_migration_reset_clears_state_and_cluster(client):
    client.post("/api/migration/run")
    assert StateStore(page_app.MIGRATION_STATE_PATH).load() is not None
    response = client.post("/migration/reset", follow_redirects=False)
    assert response.status_code == 303
    assert StateStore(page_app.MIGRATION_STATE_PATH).load() is None
    snapshot = client.get("/api/migration/state").json()["snapshot"]
    assert snapshot["storedVersions"] == ["v1alpha1", "v2"]
    assert all(obj["storedVersion"] == "v1alpha1" for obj in snapshot["objects"])


def test_index_links_to_migration_dashboard(client):
    response = client.get("/")
    assert response.status_code == 200
    assert '/migration' in response.text
