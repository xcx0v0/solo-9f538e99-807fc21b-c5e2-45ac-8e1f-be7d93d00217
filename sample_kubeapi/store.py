"""In-memory etcd-like store for the sample Kubernetes API server.

The store keeps every BackupPolicy exactly as it was last written (the "stored"
representation) together with a monotonically increasing integer
``resourceVersion``.  Reads convert stored objects to the requested version on the
fly, mirroring how a real apiserver invokes the CRD conversion webhook.

Two fault annotations make the demo deterministic without mutating the objects
that a migration GET would observe:

* ``demo.platform.local/migrate-conflict: "N"`` — the next N storage-version PUTs
  for this object answer HTTP 409 (the controller is "editing" it concurrently).
* ``demo.platform.local/migrate-fail: "N"`` — the next N storage-version PUTs for
  this object answer HTTP 500, so the migrator receives no success receipt.

If ``snapshot_path`` is configured, every mutating operation is snapshotted to
disk atomically and reloaded on startup, so restarting the sample cluster keeps
the demo state.  ``POST /demo/reset`` restores the seed files.
"""

from __future__ import annotations

import copy
import json
import os
import threading
from pathlib import Path
from typing import Any

from .conversion import (
    API_GROUP,
    KIND,
    PLURAL,
    SOURCE_VERSION,
    STORAGE_API_VERSION,
    STORAGE_VERSION,
    to_storage_version,
)

CONFLICT_ANNOTATION = "demo.platform.local/migrate-conflict"
FAIL_ANNOTATION = "demo.platform.local/migrate-fail"


class ApiError(Exception):
    def __init__(self, status: int, reason: str, message: str, details: dict[str, Any] | None = None):
        super().__init__(message)
        self.status = status
        self.reason = reason
        self.message = message
        self.details = details or {}


class ClusterStore:
    """Thread-safe holder for the CRD and the BackupPolicy objects."""

    def __init__(
        self,
        crd: dict[str, Any],
        objects: list[dict[str, Any]],
        snapshot_path: str | os.PathLike[str] | None = None,
        load_snapshot: bool = True,
    ) -> None:
        self._lock = threading.RLock()
        self._crd: dict[str, Any] = copy.deepcopy(crd)
        # Key: (namespace, name) -> stored object dict.
        self._objects: dict[tuple[str, str], dict[str, Any]] = {}
        self._rv_counter = 0
        for obj in objects:
            key = (obj["metadata"]["namespace"], obj["metadata"]["name"])
            self._objects[key] = copy.deepcopy(obj)
            self._rv_counter = max(self._rv_counter, self._rv_of(obj))
        self._rv_counter = max(self._rv_counter, self._rv_of(self._crd))
        # Remaining per-object fault counters: key -> {"conflict": n, "fail": n}.
        self._faults: dict[tuple[str, str], dict[str, int]] = {}
        for key, obj in self._objects.items():
            self._faults[key] = self._read_fault_budget(obj)
        self.snapshot_path = Path(snapshot_path) if snapshot_path else None
        if self.snapshot_path is not None and load_snapshot:
            self._load_snapshot()

    # ------------------------------------------------------------------ #
    # Persistence
    # ------------------------------------------------------------------ #

    def _load_snapshot(self) -> None:
        assert self.snapshot_path is not None
        if not self.snapshot_path.exists():
            return
        try:
            data = json.loads(self.snapshot_path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return
        with self._lock:
            self._crd = copy.deepcopy(data["crd"])
            self._objects = {
                (item["metadata"]["namespace"], item["metadata"]["name"]): copy.deepcopy(item)
                for item in data["objects"]
            }
            self._rv_counter = int(data.get("rv_counter", self._rv_counter))

    def _persist_locked(self) -> None:
        if self.snapshot_path is None:
            return
        payload = {
            "crd": self._crd,
            "objects": list(self._objects.values()),
            "rv_counter": self._rv_counter,
        }
        tmp = self.snapshot_path.with_suffix(".tmp")
        tmp.parent.mkdir(parents=True, exist_ok=True)
        tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
        os.replace(tmp, self.snapshot_path)

    # ------------------------------------------------------------------ #
    # Helpers
    # ------------------------------------------------------------------ #

    @staticmethod
    def _rv_of(obj: dict[str, Any]) -> int:
        try:
            return int(obj.get("metadata", {}).get("resourceVersion", "0"))
        except (TypeError, ValueError):
            return 0

    def _next_rv_locked(self) -> str:
        self._rv_counter += 1
        return str(self._rv_counter)

    @staticmethod
    def _annotations(obj: dict[str, Any]) -> dict[str, Any]:
        meta = obj.get("metadata") or {}
        ann = meta.get("annotations")
        return ann if isinstance(ann, dict) else {}

    @classmethod
    def _read_fault_budget(cls, obj: dict[str, Any]) -> dict[str, int]:
        ann = cls._annotations(obj)
        return {
            "conflict": cls._non_negative_int(ann.get(CONFLICT_ANNOTATION)),
            "fail": cls._non_negative_int(ann.get(FAIL_ANNOTATION)),
        }

    @staticmethod
    def _non_negative_int(value: Any) -> int:
        try:
            return max(0, int(value))
        except (TypeError, ValueError):
            return 0

    def _bump_locked(self, obj: dict[str, Any], *, generation: bool = False) -> None:
        meta = obj.setdefault("metadata", {})
        meta["resourceVersion"] = self._next_rv_locked()
        if generation:
            try:
                meta["generation"] = int(meta.get("generation", 0)) + 1
            except (TypeError, ValueError):
                meta["generation"] = 1

    # ------------------------------------------------------------------ #
    # CRD
    # ------------------------------------------------------------------ #

    def get_crd(self, name: str) -> dict[str, Any]:
        with self._lock:
            if self._crd["metadata"]["name"] != name:
                raise ApiError(404, "NotFound", f"customresourcedefinitions.apiextensions.k8s.io \"{name}\" not found")
            return copy.deepcopy(self._crd)

    def patch_crd_status_stored_versions(self, name: str, stored_versions: list[str]) -> dict[str, Any]:
        with self._lock:
            if self._crd["metadata"]["name"] != name:
                raise ApiError(404, "NotFound", f"customresourcedefinitions \"{name}\" not found")
            if not isinstance(stored_versions, list) or not all(isinstance(v, str) for v in stored_versions):
                raise ApiError(422, "Invalid", "status.storedVersions 必须是字符串数组")
            removed = set(self._crd.setdefault("status", {}).get("storedVersions", [])) - set(stored_versions)
            if removed:
                # Defence in depth: the migrator performs the same gate itself.
                for obj in self._objects.values():
                    stored_version = obj["apiVersion"].split("/", 1)[1]
                    if stored_version in removed:
                        raise ApiError(
                            409,
                            "Invalid",
                            f"不能移除仍有对象以 {sorted(removed)} 编码存储的版本，"
                            f"请先完成 storage version 迁移",
                        )
            self._crd.setdefault("status", {})["storedVersions"] = list(stored_versions)
            self._bump_locked(self._crd)
            self._persist_locked()
            return copy.deepcopy(self._crd)

    # ------------------------------------------------------------------ #
    # Discovery
    # ------------------------------------------------------------------ #

    def list_namespaces(self) -> list[str]:
        with self._lock:
            return sorted({ns for ns, _ in self._objects})

    def list_objects(self, namespace: str | None, requested_version: str) -> dict[str, Any]:
        with self._lock:
            items: list[dict[str, Any]] = []
            for (ns, _name), obj in sorted(self._objects.items(), key=lambda kv: kv[0]):
                if namespace is not None and ns != namespace:
                    continue
                stored_version = obj["apiVersion"].split("/", 1)[1]
                # An object already encoded in the storage version is no longer
                # part of the old-version collection; list the versions that can
                # actually be served.
                if requested_version == SOURCE_VERSION and stored_version == STORAGE_VERSION:
                    continue
                items.append(self._serve_locked(obj, requested_version))
            return self._list_envelope(items, namespace)

    def get_object(self, namespace: str, name: str, requested_version: str) -> dict[str, Any]:
        with self._lock:
            obj = self._objects.get((namespace, name))
            if obj is None:
                raise ApiError(404, "NotFound", f"{PLURAL}.{API_GROUP} \"{name}\" not found")
            return self._serve_locked(obj, requested_version)

    def _serve_locked(self, stored: dict[str, Any], requested_version: str) -> dict[str, Any]:
        requested_api = f"{API_GROUP}/{requested_version}"
        if requested_version not in (SOURCE_VERSION, STORAGE_VERSION):
            raise ApiError(404, "NotFound", f"CRD 没有提供版本 {requested_version!r}")
        served = to_storage_version(stored) if requested_api == STORAGE_API_VERSION else copy.deepcopy(stored)
        if requested_version == SOURCE_VERSION and stored["apiVersion"] == STORAGE_API_VERSION:
            raise ApiError(
                501,
                "NotImplemented",
                "样例集群只实现 v1alpha1 -> v2 的正向转换；该对象已以 v2 存储，无法按旧版返回",
            )
        served["apiVersion"] = requested_api
        return served

    def _list_envelope(self, items: list[dict[str, Any]], namespace: str | None) -> dict[str, Any]:
        return {
            "apiVersion": f"{API_GROUP}/v1",
            "kind": f"{KIND}List",
            "metadata": {"resourceVersion": str(self._rv_counter)},
            "items": items,
        }

    # ------------------------------------------------------------------ #
    # Writes (the migration PUT path)
    # ------------------------------------------------------------------ #

    def put_object(self, namespace: str, name: str, payload: dict[str, Any]) -> dict[str, Any]:
        """Conditional replace, equivalent to a K8s PUT with resourceVersion."""
        with self._lock:
            key = (namespace, name)
            current = self._objects.get(key)
            if current is None:
                raise ApiError(404, "NotFound", f"{PLURAL}.{API_GROUP} \"{name}\" not found")

            self._validate_put_payload(payload, namespace, name)
            incoming_rv = str(payload["metadata"].get("resourceVersion", ""))
            current_rv = str(current["metadata"].get("resourceVersion", ""))
            if incoming_rv != current_rv:
                raise ApiError(
                    409,
                    "Conflict",
                    f"Operation cannot be fulfilled on {PLURAL}.{API_GROUP} \"{name}\": "
                    f"the object has been modified; apply your changes to the latest version "
                    f"and try (current resourceVersion={current_rv}, sent={incoming_rv})",
                    details={"currentResourceVersion": current_rv},
                )

            # Deterministic demo faults are evaluated *after* the precondition so
            # a stale write still reports the honest 409 first.
            faults = self._faults.setdefault(key, {"conflict": 0, "fail": 0})
            if faults["conflict"] > 0:
                faults["conflict"] -= 1
                # Simulate the controller bumping resourceVersion out from under us.
                self._bump_locked(current, generation=True)
                self._persist_locked()
                raise ApiError(
                    409,
                    "Conflict",
                    f"控制器在迁移期间修改了 \"{name}\"，resourceVersion 已变为 "
                    f"{current['metadata']['resourceVersion']}（演示用并发编辑）",
                    details={"currentResourceVersion": current["metadata"]["resourceVersion"]},
                )
            if faults["fail"] > 0:
                faults["fail"] -= 1
                self._persist_locked()
                raise ApiError(
                    500,
                    "InternalError",
                    f"样例 API 在写入 \"{name}\" 时返回 500（演示用瞬时故障，未收到成功回执）",
                )

            incoming_uid = payload["metadata"].get("uid")
            current_uid = current["metadata"].get("uid")
            if incoming_uid != current_uid:
                # Same name was deleted and recreated: the old UID is gone.
                raise ApiError(
                    409,
                    "Conflict",
                    f"同名对象已被重建：原 UID {current_uid} 已删除，当前 UID 为 {incoming_uid}，"
                    "迁移器不应改动新对象",
                    details={"oldUID": current_uid, "newUID": incoming_uid},
                )

            updated = copy.deepcopy(payload)
            meta = updated.setdefault("metadata", {})
            meta["namespace"] = namespace
            meta["name"] = name
            meta["uid"] = current_uid
            self._bump_locked(updated)
            self._objects[key] = updated
            self._persist_locked()
            return self._serve_locked(updated, updated["apiVersion"].split("/", 1)[1])

    def _validate_put_payload(self, payload: Any, namespace: str, name: str) -> None:
        if not isinstance(payload, dict):
            raise ApiError(422, "Invalid", "请求体必须是 JSON 对象")
        if payload.get("kind") != KIND:
            raise ApiError(422, "Invalid", f"kind 必须为 {KIND}")
        if payload.get("apiVersion") != STORAGE_API_VERSION:
            raise ApiError(
                422,
                "Invalid",
                f"storage version 写回只接受 {STORAGE_API_VERSION}，收到 {payload.get('apiVersion')!r}",
            )
        meta = payload.get("metadata")
        if not isinstance(meta, dict):
            raise ApiError(422, "Invalid", "metadata 必须是对象")
        if meta.get("namespace") not in (None, namespace) or meta.get("name") not in (None, name):
            raise ApiError(422, "Invalid", "metadata.name/namespace 与 URL 不一致")
        if not meta.get("resourceVersion"):
            raise ApiError(422, "Invalid", "PUT 必须携带 metadata.resourceVersion 作为前置条件")
        if not meta.get("uid"):
            raise ApiError(422, "Invalid", "PUT 必须携带 metadata.uid")

    # ------------------------------------------------------------------ #
    # Demo control plane
    # ------------------------------------------------------------------ #

    def controller_edit(self, namespace: str, name: str, patch: dict[str, Any]) -> dict[str, Any]:
        """Simulate a controller reconciling the object between migration runs."""
        with self._lock:
            key = (namespace, name)
            current = self._objects.get(key)
            if current is None:
                raise ApiError(404, "NotFound", f"{PLURAL}.{API_GROUP} \"{name}\" not found")
            if not isinstance(patch, dict):
                raise ApiError(422, "Invalid", "patch 必须是 JSON 对象")
            spec = current.setdefault("spec", {})
            if not isinstance(spec, dict):
                spec = {}
                current["spec"] = spec
            for patch_key, value in patch.items():
                spec[patch_key] = value
            ann = current.setdefault("metadata", {}).setdefault("annotations", {})
            ann["demo.platform.local/last-controller-touch"] = "true"
            self._bump_locked(current, generation=True)
            self._persist_locked()
            return self._serve_locked(current, current["apiVersion"].split("/", 1)[1])

    def recreate(self, namespace: str, name: str) -> dict[str, Any]:
        """Delete the object and create a fresh one with the same name, new UID."""
        with self._lock:
            key = (namespace, name)
            current = self._objects.get(key)
            if current is None:
                raise ApiError(404, "NotFound", f"{PLURAL}.{API_GROUP} \"{name}\" not found")
            import uuid

            fresh = copy.deepcopy(current)
            fresh["apiVersion"] = STORAGE_API_VERSION
            meta = fresh.setdefault("metadata", {})
            meta["uid"] = f"rebuilt-{uuid.uuid4()}"
            meta["generation"] = 1
            # A recreated object must not inherit pending demo faults.
            self._faults[key] = {"conflict": 0, "fail": 0}
            self._bump_locked(fresh)
            self._objects[key] = fresh
            self._persist_locked()
            return self._serve_locked(fresh, STORAGE_VERSION)

    def delete_object(self, namespace: str, name: str) -> None:
        with self._lock:
            key = (namespace, name)
            if key not in self._objects:
                raise ApiError(404, "NotFound", f"{PLURAL}.{API_GROUP} \"{name}\" not found")
            del self._objects[key]
            self._faults.pop(key, None)
            self._persist_locked()

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return {
                "resourceVersion": str(self._rv_counter),
                "namespaces": self.list_namespaces(),
                "objects": [
                    {
                        "namespace": ns,
                        "name": name,
                        "uid": obj["metadata"].get("uid"),
                        "storedVersion": obj["apiVersion"].split("/", 1)[1],
                        "resourceVersion": str(obj["metadata"].get("resourceVersion")),
                    }
                    for (ns, name), obj in sorted(self._objects.items())
                ],
                "storedVersions": list(self._crd.get("status", {}).get("storedVersions", [])),
            }
