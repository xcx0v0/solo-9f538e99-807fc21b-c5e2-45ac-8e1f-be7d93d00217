"""Sample Kubernetes-style API server for the storage-version migration demo.

It implements the small slice of the Kubernetes REST surface that the migrator
needs:

* ``GET  /apis/apiextensions.k8s.io/v1/customresourcedefinitions/{name}``
* ``PUT  /apis/apiextensions.k8s.io/v1/customresourcedefinitions/{name}/status``
* ``GET  /apis/backup.example.com/v1alpha1|v2/namespaces/{ns}/backuppolicies[/{name}]``
* ``PUT  /apis/backup.example.com/v2/namespaces/{ns}/backuppolicies/{name}``
* ``GET  /api/v1/namespaces``

plus demo control endpoints under ``/demo/`` (controller edit, same-name rebuild,
reset and a state snapshot).  Responses use Kubernetes status envelopes on error
(``apiVersion: v1, kind: Status``) and optimistic concurrency is enforced with
``metadata.resourceVersion`` exactly like a real apiserver.
"""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

from fastapi import Body, FastAPI
from fastapi.responses import JSONResponse

from .conversion import API_GROUP, PLURAL, SOURCE_VERSION, STORAGE_VERSION
from .store import ApiError, ClusterStore

SAMPLE_DIR = Path(__file__).resolve().parent.parent / "samples" / "cluster"
CRD_FILE = SAMPLE_DIR / "crd-backuppolicies.json"
SEED_FILE = SAMPLE_DIR / "backup-policies-seed.json"
# Empty/unset means purely in-memory state; docker-compose sets this to a
# mounted volume so restarts keep the demo cluster's state.
SNAPSHOT_PATH = os.environ.get("KUBEAPI_SNAPSHOT_PATH", "") or None

SUPPORTED_VERSIONS = {SOURCE_VERSION, STORAGE_VERSION}

app = FastAPI(title="样例 Kubernetes API（BackupPolicy 集群）")


def _load_seed() -> tuple[dict[str, Any], list[dict[str, Any]]]:
    crd = json.loads(CRD_FILE.read_text(encoding="utf-8"))
    objects = json.loads(SEED_FILE.read_text(encoding="utf-8"))
    return crd, objects


def _build_store() -> ClusterStore:
    crd, objects = _load_seed()
    return ClusterStore(crd, objects, snapshot_path=SNAPSHOT_PATH)


store = _build_store()


@app.exception_handler(ApiError)
async def api_error_handler(_request: Any, exc: ApiError) -> JSONResponse:
    status = {
        "apiVersion": "v1",
        "kind": "Status",
        "status": "Failure",
        "reason": exc.reason,
        "message": exc.message,
        "code": exc.status,
    }
    if exc.details:
        status["details"] = exc.details
    return JSONResponse(status, status_code=exc.status)


@app.get("/healthz")
def healthz() -> dict[str, str]:
    return {"status": "ok"}


# --------------------------------------------------------------------------- #
# Discovery
# --------------------------------------------------------------------------- #

@app.get("/api/v1/namespaces")
def list_namespaces() -> dict[str, Any]:
    names = store.list_namespaces()
    return {
        "apiVersion": "v1",
        "kind": "NamespaceList",
        "metadata": {"resourceVersion": "0"},
        "items": [
            {
                "apiVersion": "v1",
                "kind": "Namespace",
                "metadata": {"name": name, "resourceVersion": "0"},
            }
            for name in names
        ],
    }


# --------------------------------------------------------------------------- #
# CRD
# --------------------------------------------------------------------------- #

@app.get("/apis/apiextensions.k8s.io/v1/customresourcedefinitions/{name}")
def get_crd(name: str) -> dict[str, Any]:
    return store.get_crd(name)


@app.put("/apis/apiextensions.k8s.io/v1/customresourcedefinitions/{name}/status")
def put_crd_status(name: str, payload: dict[str, Any] = Body(...)) -> dict[str, Any]:
    status = payload.get("status") if isinstance(payload, dict) else None
    if not isinstance(status, dict) or "storedVersions" not in status:
        raise ApiError(422, "Invalid", "请求体必须包含 status.storedVersions")
    return store.patch_crd_status_stored_versions(name, status["storedVersions"])


# --------------------------------------------------------------------------- #
# BackupPolicy objects
# --------------------------------------------------------------------------- #

def _check_version(version: str) -> None:
    if version not in SUPPORTED_VERSIONS:
        raise ApiError(
            404,
            "NotFound",
            f"the server could not find the requested resource (version {version!r})",
        )


@app.get(f"/apis/{API_GROUP}/{{version}}/namespaces/{{namespace}}/{PLURAL}")
def list_namespaced(version: str, namespace: str) -> dict[str, Any]:
    _check_version(version)
    return store.list_objects(namespace, version)


@app.get(f"/apis/{API_GROUP}/{{version}}/{PLURAL}")
def list_cluster(version: str) -> dict[str, Any]:
    _check_version(version)
    return store.list_objects(None, version)


@app.get(f"/apis/{API_GROUP}/{{version}}/namespaces/{{namespace}}/{PLURAL}/{{name}}")
def get_namespaced(version: str, namespace: str, name: str) -> dict[str, Any]:
    _check_version(version)
    return store.get_object(namespace, name, version)


@app.put(f"/apis/{API_GROUP}/v2/namespaces/{{namespace}}/{PLURAL}/{{name}}")
def put_namespaced(namespace: str, name: str, payload: dict[str, Any] = Body(...)) -> dict[str, Any]:
    return store.put_object(namespace, name, payload)


@app.delete(f"/apis/{API_GROUP}/v2/namespaces/{{namespace}}/{PLURAL}/{{name}}")
def delete_namespaced(namespace: str, name: str) -> dict[str, Any]:
    store.delete_object(namespace, name)
    return {"apiVersion": "v1", "kind": "Status", "status": "Success", "code": 200}


# --------------------------------------------------------------------------- #
# Demo control plane
# --------------------------------------------------------------------------- #

@app.post("/demo/namespaces/{namespace}/backuppolicies/{name}/controller-edit")
def demo_controller_edit(namespace: str, name: str, patch: dict[str, Any] = Body(default_factory=dict)) -> dict[str, Any]:
    return store.controller_edit(namespace, name, patch)


@app.post("/demo/namespaces/{namespace}/backuppolicies/{name}/recreate")
def demo_recreate(namespace: str, name: str) -> dict[str, Any]:
    return store.recreate(namespace, name)


@app.post("/demo/reset")
def demo_reset() -> dict[str, Any]:
    global store
    crd, objects = _load_seed()
    # Rebuild straight from the seed files, ignoring any on-disk snapshot, then
    # overwrite whatever snapshot file the current store was using (if any) so a
    # subsequent process restart also starts clean.
    fresh = ClusterStore(
        crd, objects, snapshot_path=store.snapshot_path or SNAPSHOT_PATH, load_snapshot=False
    )
    fresh._persist_locked()
    store = fresh
    return {"status": "reset", "snapshot": store.snapshot()}


@app.get("/demo/snapshot")
def demo_snapshot() -> dict[str, Any]:
    return store.snapshot()
