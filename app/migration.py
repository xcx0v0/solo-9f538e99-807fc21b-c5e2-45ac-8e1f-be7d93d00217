"""Storage-version migration engine for the BackupPolicy CRD.

The platform team has already switched the CRD's ``storage: true`` marker to the
new version; this module retires the old storage version.  For every object that
is still encoded in the old version it:

1. reads the object (by UID, namespace by namespace) from the Kubernetes API,
2. converts it to the current storage version through the same ConversionReview
   v1 webhook used by the pre-check page,
3. writes it back with a conditional PUT whose ``resourceVersion`` precondition
   preserves concurrent controller edits,
4. records an honest per-item verdict and persists it, so a restart can resume.

Verdicts:

* ``written``        — a storage-version PUT returned a success receipt carrying
                       the same UID and a fresh resourceVersion.
* ``conflict``       — the PUT answered 409; the item is untouched and retried on
                       the next run.
* ``no_receipt``     — transport failure, timeout or 5xx: no trustworthy receipt,
                       retried on the next run.
* ``deleted``        — the original UID no longer exists (object deleted, or the
                       name was recreated with a different UID).  The new object
                       is never modified.
* ``conversion_failed`` — the conversion webhook could not produce a storage-
                       version object; nothing is written, retried on next run.

Only once every originally-observed UID is ``written`` or ``deleted`` is the old
version removed from the CRD's ``status.storedVersions``.
"""

from __future__ import annotations

import json
import os
import threading
import time
import uuid
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any, Sequence

import httpx

from .conversion import (
    InvalidResponse,
    build_conversion_review,
    inspect_conversion_review,
)

# --------------------------------------------------------------------------- #
# Fixed identity for this migration round (given by the platform team).
# --------------------------------------------------------------------------- #

CRD_NAME = "backuppolicies.backup.example.com"
CRD_GROUP = "backup.example.com"
CRD_KIND = "BackupPolicy"
PLURAL = "backuppolicies"
FIXED_CRD_UID = "4f8c2a1e-7d3b-4e29-9f05-aa6f1b2c8d40"
STORAGE_VERSION = "v2"
STORAGE_API_VERSION = f"{CRD_GROUP}/{STORAGE_VERSION}"
OLD_VERSION = "v1alpha1"
OLD_API_VERSION = f"{CRD_GROUP}/{OLD_VERSION}"

TERMINAL_STATUSES = {"written", "deleted"}

DEFAULT_KUBEAPI_BASE = os.environ.get("KUBEAPI_BASE_URL", "http://kubeapi:8090")
DEFAULT_WEBHOOK_URL = os.environ.get("WEBHOOK_URL", "http://webhook:8080/convert")
DEFAULT_STATE_PATH = os.environ.get(
    "MIGRATION_STATE_PATH", str(Path(__file__).resolve().parent.parent / "data" / "migration-state.json")
)
DEFAULT_TIMEOUT = float(os.environ.get("KUBEAPI_TIMEOUT_SECONDS", "10"))


class MigrationError(RuntimeError):
    """A configuration or preflight problem that prevents migration."""


class KubeApiError(Exception):
    def __init__(self, status_code: int | None, reason: str, message: str, details: dict[str, Any] | None = None):
        super().__init__(message)
        self.status_code = status_code
        self.reason = reason
        self.message = message
        self.details = details or {}


# --------------------------------------------------------------------------- #
# Persistent state
# --------------------------------------------------------------------------- #

@dataclass
class AttemptRecord:
    seq: int
    outcome: str  # written | conflict | no_receipt | deleted | conversion_failed
    reason: str
    http_status: int | None = None
    elapsed_ms: int = 0
    at: float = 0.0
    sent_resource_version: str | None = None
    received_resource_version: str | None = None


@dataclass
class MigrationItem:
    uid: str
    namespace: str
    name: str
    status: str = "pending"  # pending | written | conflict | no_receipt | deleted | conversion_failed
    reason: str = ""
    observed_version: str = OLD_VERSION
    last_resource_version: str | None = None
    attempts: list[AttemptRecord] = field(default_factory=list)
    written_resource_version: str | None = None
    updated_at: float = 0.0

    def is_terminal(self) -> bool:
        return self.status in TERMINAL_STATUSES


@dataclass
class MigrationState:
    crd_name: str
    crd_uid: str
    storage_version: str
    old_version: str
    started_at: float
    updated_at: float
    finished: bool = False
    stored_version_removed: bool = False
    stored_versions_before: list[str] = field(default_factory=list)
    stored_versions_after: list[str] | None = None
    items: list[MigrationItem] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)
    run_count: int = 0

    def item_by_uid(self, uid: str) -> MigrationItem | None:
        for item in self.items:
            if item.uid == uid:
                return item
        return None

    def all_terminal(self) -> bool:
        return bool(self.items) and all(item.is_terminal() for item in self.items)

    def summary(self) -> dict[str, int]:
        counts: dict[str, int] = {}
        for item in self.items:
            counts[item.status] = counts.get(item.status, 0) + 1
        return counts

    def as_dict(self) -> dict[str, Any]:
        return {
            "crd_name": self.crd_name,
            "crd_uid": self.crd_uid,
            "storage_version": self.storage_version,
            "old_version": self.old_version,
            "started_at": self.started_at,
            "updated_at": self.updated_at,
            "finished": self.finished,
            "stored_version_removed": self.stored_version_removed,
            "stored_versions_before": list(self.stored_versions_before),
            "stored_versions_after": list(self.stored_versions_after) if self.stored_versions_after else None,
            "run_count": self.run_count,
            "notes": list(self.notes),
            "summary": self.summary(),
            "items": [
                {
                    "uid": i.uid,
                    "namespace": i.namespace,
                    "name": i.name,
                    "status": i.status,
                    "reason": i.reason,
                    "observed_version": i.observed_version,
                    "last_resource_version": i.last_resource_version,
                    "written_resource_version": i.written_resource_version,
                    "updated_at": i.updated_at,
                    "attempts": [asdict(a) for a in i.attempts],
                }
                for i in self.items
            ],
        }


class StateStore:
    """Atomic JSON persistence of the migration state."""

    def __init__(self, path: str | os.PathLike[str]):
        self.path = Path(path)

    def load(self) -> MigrationState | None:
        if not self.path.exists():
            return None
        data = json.loads(self.path.read_text(encoding="utf-8"))
        items = [
            MigrationItem(
                uid=item["uid"],
                namespace=item["namespace"],
                name=item["name"],
                status=item["status"],
                reason=item.get("reason", ""),
                observed_version=item.get("observed_version", OLD_VERSION),
                last_resource_version=item.get("last_resource_version"),
                written_resource_version=item.get("written_resource_version"),
                updated_at=item.get("updated_at", 0.0),
                attempts=[AttemptRecord(**attempt) for attempt in item.get("attempts", [])],
            )
            for item in data.get("items", [])
        ]
        return MigrationState(
            crd_name=data["crd_name"],
            crd_uid=data["crd_uid"],
            storage_version=data["storage_version"],
            old_version=data["old_version"],
            started_at=data["started_at"],
            updated_at=data.get("updated_at", 0.0),
            finished=data.get("finished", False),
            stored_version_removed=data.get("stored_version_removed", False),
            stored_versions_before=data.get("stored_versions_before", []),
            stored_versions_after=data.get("stored_versions_after"),
            items=items,
            notes=data.get("notes", []),
            run_count=data.get("run_count", 0),
        )

    def save(self, state: MigrationState) -> None:
        state.updated_at = time.time()
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_suffix(".tmp")
        tmp.write_text(json.dumps(state.as_dict(), ensure_ascii=False, indent=2), encoding="utf-8")
        os.replace(tmp, self.path)


# --------------------------------------------------------------------------- #
# Kubernetes / webhook client
# --------------------------------------------------------------------------- #

class KubeClient:
    def __init__(self, base_url: str, timeout_seconds: float = DEFAULT_TIMEOUT, transport: httpx.BaseTransport | None = None):
        self.base_url = base_url.rstrip("/")
        self.timeout_seconds = timeout_seconds
        self._transport = transport

    def _client_kwargs(self) -> dict[str, Any]:
        kwargs: dict[str, Any] = {"timeout": self.timeout_seconds}
        if self._transport is not None:
            kwargs["transport"] = self._transport
        return kwargs

    def _request(self, method: str, path: str, **kwargs: Any) -> httpx.Response:
        url = f"{self.base_url}{path}"
        with httpx.Client(**self._client_kwargs()) as client:
            return client.request(method, url, headers={"Accept": "application/json"}, **kwargs)

    def _request_json(self, method: str, path: str, **kwargs: Any) -> dict[str, Any]:
        try:
            response = self._request(method, path, **kwargs)
        except httpx.TimeoutException as exc:
            raise KubeApiError(None, "Timeout", f"请求 {method} {path} 超时：{exc}") from exc
        except httpx.HTTPError as exc:
            raise KubeApiError(None, "TransportError", f"请求 {method} {path} 失败：{exc}") from exc
        try:
            body = response.json()
        except ValueError as exc:
            raise KubeApiError(
                response.status_code, "InvalidResponse", f"{method} {path} 返回非 JSON（HTTP {response.status_code}）"
            ) from exc
        if response.status_code >= 400:
            reason = body.get("reason") if isinstance(body, dict) else None
            message = body.get("message") if isinstance(body, dict) else None
            raise KubeApiError(
                response.status_code,
                reason or f"HTTP{response.status_code}",
                message or f"{method} {path} 返回 HTTP {response.status_code}",
                details=body.get("details", {}) if isinstance(body, dict) else {},
            )
        return body

    def get_crd(self, name: str) -> dict[str, Any]:
        return self._request_json(
            "GET", f"/apis/apiextensions.k8s.io/v1/customresourcedefinitions/{name}"
        )

    def put_crd_status(self, name: str, crd: dict[str, Any]) -> dict[str, Any]:
        return self._request_json(
            "PUT",
            f"/apis/apiextensions.k8s.io/v1/customresourcedefinitions/{name}/status",
            json={"apiVersion": "apiextensions.k8s.io/v1", "kind": "CustomResourceDefinition", "status": crd["status"]},
        )

    def list_namespaces(self) -> list[str]:
        body = self._request_json("GET", "/api/v1/namespaces")
        items = body.get("items", [])
        return [item["metadata"]["name"] for item in items if isinstance(item, dict) and item.get("metadata")]

    def list_backup_policies(self, namespace: str, version: str) -> list[dict[str, Any]]:
        body = self._request_json(
            "GET",
            f"/apis/{CRD_GROUP}/{version}/namespaces/{namespace}/{PLURAL}",
        )
        return body.get("items", [])

    def get_object(self, namespace: str, name: str, version: str) -> dict[str, Any]:
        return self._request_json(
            "GET",
            f"/apis/{CRD_GROUP}/{version}/namespaces/{namespace}/{PLURAL}/{name}",
        )

    def convert_via_webhook(self, obj: dict[str, Any], webhook_url: str) -> dict[str, Any]:
        """Ask the conversion webhook for the storage-version representation."""
        request_uid = str(uuid.uuid4())
        review = build_conversion_review([obj], STORAGE_API_VERSION, uid=request_uid)
        try:
            with httpx.Client(**self._client_kwargs()) as client:
                response = client.post(
                    webhook_url,
                    json=review,
                    headers={"Content-Type": "application/json", "Accept": "application/json"},
                )
        except httpx.HTTPError as exc:
            raise KubeApiError(None, "WebhookError", f"转换 webhook 调用失败：{exc}") from exc
        if response.status_code != 200:
            raise KubeApiError(
                response.status_code,
                "WebhookError",
                f"转换 webhook 返回 HTTP {response.status_code}",
            )
        try:
            document = response.json()
        except ValueError as exc:
            raise KubeApiError(response.status_code, "WebhookError", "转换 webhook 回包不是合法 JSON") from exc

        class _Candidate:
            kind = obj.get("kind")
            name = obj["metadata"]["name"]
            namespace = obj["metadata"].get("namespace")
            object_uid = obj["metadata"].get("uid")

            @property
            def identity(self) -> str:
                return f"{self.kind} {self.namespace or '-'}/{self.name}"

        verdict, detail = inspect_conversion_review(
            document, request_uid, [_Candidate()], STORAGE_API_VERSION
        )
        if verdict != "accepted":
            raise KubeApiError(None, "ConversionRejected", f"转换 webhook 拒绝转换：{detail}")
        return document["response"]["convertedObjects"][0]

    def put_backup_policy(self, namespace: str, payload: dict[str, Any]) -> dict[str, Any]:
        return self._request_json(
            "PUT",
            f"/apis/{CRD_GROUP}/{STORAGE_VERSION}/namespaces/{namespace}/{PLURAL}/{payload['metadata']['name']}",
            json=payload,
        )


# --------------------------------------------------------------------------- #
# Engine
# --------------------------------------------------------------------------- #

class StorageMigrator:
    # Process-wide guard: every request builds its own migrator, but a single
    # uvicorn worker must never run two rounds concurrently against one state
    # file. (Multi-worker deployments need a shared lease — see README.)
    _run_lock = threading.Lock()

    def __init__(
        self,
        kube_client: KubeClient,
        webhook_url: str,
        state_store: StateStore,
    ) -> None:
        self.kube = kube_client
        self.webhook_url = webhook_url
        self.store = state_store

    def run(self) -> MigrationState:
        if not self._run_lock.acquire(blocking=False):
            raise MigrationError("已有迁移任务在执行，请等待当前一轮结束")
        try:
            return self._run_locked()
        finally:
            self._run_lock.release()

    # -- preflight ------------------------------------------------------- #

    def _preflight(self) -> dict[str, Any]:
        crd = self.kube.get_crd(CRD_NAME)
        metadata = crd.get("metadata") or {}
        if metadata.get("name") != CRD_NAME:
            raise MigrationError(f"CRD 名称不符：期望 {CRD_NAME}，实际 {metadata.get('name')!r}")
        if metadata.get("uid") != FIXED_CRD_UID:
            raise MigrationError(
                f"CRD UID 与本轮固定值不符：期望 {FIXED_CRD_UID}，实际 {metadata.get('uid')!r}；"
                "为避免误操作已中止"
            )
        spec = crd.get("spec") or {}
        storage_versions = [v.get("name") for v in spec.get("versions", []) if v.get("storage")]
        if storage_versions != [STORAGE_VERSION]:
            raise MigrationError(
                f"CRD 当前 storage 版本应为 {STORAGE_VERSION!r}，实际 {storage_versions!r}；"
                "请先在 CRD spec 中切换 storage 标记"
            )
        stored_versions = list((crd.get("status") or {}).get("storedVersions") or [])
        if OLD_VERSION not in stored_versions:
            raise MigrationError(
                f"CRD status.storedVersions={stored_versions} 已不含旧版 {OLD_VERSION}，无需迁移"
            )
        return crd

    # -- main flow ------------------------------------------------------- #

    def _run_locked(self) -> MigrationState:
        crd = self._preflight()
        stored_versions = list((crd.get("status") or {}).get("storedVersions") or [])

        state = self.store.load()
        if state is None:
            state = MigrationState(
                crd_name=CRD_NAME,
                crd_uid=FIXED_CRD_UID,
                storage_version=STORAGE_VERSION,
                old_version=OLD_VERSION,
                started_at=time.time(),
                updated_at=time.time(),
                stored_versions_before=stored_versions,
            )
            state.notes.append(
                f"首轮迁移：CRD {CRD_NAME}（UID {FIXED_CRD_UID}）storage 版本已切到 {STORAGE_VERSION}，"
                f"status.storedVersions={stored_versions} 仍含旧版 {OLD_VERSION}"
            )
            self.store.save(state)
        else:
            self._verify_existing_state(state, stored_versions)
        state.run_count += 1
        state.notes.append(f"第 {state.run_count} 轮迁移开始")
        self.store.save(state)

        namespaces = self.kube.list_namespaces()
        observed = self._collect_catalog(state, namespaces)
        self.store.save(state)

        for uid in observed:
            item = state.item_by_uid(uid)
            if item is not None and item.is_terminal():
                continue
            self._migrate_item(item)
            self.store.save(state)

        if state.all_terminal():
            self._retire_old_version(state)
        else:
            pending = [i.uid for i in state.items if not i.is_terminal()]
            state.notes.append(
                f"仍有 {len(pending)} 个 UID 未确认（冲突或无成功回执），保留 {OLD_VERSION} 于 "
                "storedVersions，等待下一轮续跑"
            )
            state.finished = False
        self.store.save(state)
        return state

    def _verify_existing_state(self, state: MigrationState, stored_versions: Sequence[str]) -> None:
        if state.crd_uid != FIXED_CRD_UID:
            raise MigrationError("持久化状态中的 CRD UID 与本轮固定值不符，拒绝续跑")
        if state.storage_version != STORAGE_VERSION or state.old_version != OLD_VERSION:
            raise MigrationError("持久化状态中的版本信息与本轮固定值不符，拒绝续跑")
        if state.stored_version_removed and OLD_VERSION in stored_versions:
            state.notes.append("警告：状态显示旧版已移除，但 CRD 仍列出旧版，将以 CRD 实际状态为准")

    def _collect_catalog(self, state: MigrationState, namespaces: Sequence[str]) -> list[str]:
        """List objects per namespace; reconcile UIDs against the persistent state."""
        observed_uids: list[str] = []
        for namespace in namespaces:
            try:
                objects = self.kube.list_backup_policies(namespace, OLD_VERSION)
            except KubeApiError as exc:
                state.notes.append(f"列出命名空间 {namespace} 的旧版对象失败：{exc.message}，本轮跳过")
                continue
            for obj in objects:
                meta = obj.get("metadata") or {}
                uid = meta.get("uid")
                name = meta.get("name")
                if not uid or not name:
                    state.notes.append(f"{namespace} 中存在缺少 uid/name 的对象，已跳过：{obj}")
                    continue
                observed_uids.append(uid)
                item = state.item_by_uid(uid)
                if item is None:
                    state.items.append(
                        MigrationItem(
                            uid=uid,
                            namespace=namespace,
                            name=name,
                            observed_version=OLD_VERSION,
                            last_resource_version=meta.get("resourceVersion"),
                        )
                    )
                else:
                    item.last_resource_version = meta.get("resourceVersion")
        self._reconcile_missing_uids(state, set(observed_uids))
        return observed_uids

    def _reconcile_missing_uids(self, state: MigrationState, observed_uids: set[str]) -> None:
        """UIDs that vanished between runs are deleted; recreated names leave new UIDs alone."""
        for item in list(state.items):
            if item.uid in observed_uids or item.is_terminal():
                continue
            try:
                current = self.kube.list_backup_policies(item.namespace, STORAGE_VERSION)
            except KubeApiError as exc:
                item.status = "no_receipt"
                item.reason = f"无法确认对象是否仍存在：{exc.message}"
                continue
            same_name = [
                obj
                for obj in current
                if (obj.get("metadata") or {}).get("name") == item.name
                and (obj.get("metadata") or {}).get("namespace") == item.namespace
            ]
            if not same_name:
                item.status = "deleted"
                item.reason = "后续轮次中该 UID 已不存在，且同名对象也未找到，确认已删除"
            elif same_name[0]["metadata"].get("uid") == item.uid:
                # Crash between a successful PUT and the state save: the object
                # is already stored in v2 under the same UID, so it is written.
                self._confirm_already_written(item, same_name[0])
            else:
                new_uid = same_name[0]["metadata"].get("uid")
                item.status = "deleted"
                item.reason = (
                    f"同名对象已被重建：原 UID {item.uid} 记为已删除，新 UID {new_uid} 的对象保持不动"
                )
            item.updated_at = time.time()

    def _confirm_already_written(self, item: MigrationItem, live: dict[str, Any]) -> None:
        """Recognise a write-back that succeeded before a crash wiped its state."""
        if live.get("apiVersion") != STORAGE_API_VERSION:
            item.status = "no_receipt"
            item.reason = (
                f"原 UID 仍在但对象不是 {STORAGE_API_VERSION}（{live.get('apiVersion')}），"
                "状态与清单不一致，留待下一轮核实"
            )
            return
        new_rv = (live.get("metadata") or {}).get("resourceVersion")
        item.status = "written"
        item.written_resource_version = str(new_rv) if new_rv is not None else None
        item.reason = (
            "上一轮的写回已生效但状态未及落盘：对象已以同一 UID 按 "
            f"{STORAGE_API_VERSION} 存储（resourceVersion={new_rv}），补记为已写回"
        )
        item.attempts.append(
            AttemptRecord(
                seq=len(item.attempts) + 1,
                outcome="written",
                reason=item.reason,
                http_status=200,
                elapsed_ms=0,
                at=time.time(),
                received_resource_version=str(new_rv) if new_rv is not None else None,
            )
        )

    # -- per item -------------------------------------------------------- #

    def _migrate_item(self, item: MigrationItem | None) -> None:
        if item is None:  # defensive: every observed UID is registered by the catalog
            return
        seq = len(item.attempts) + 1
        started = time.monotonic()

        # 1. Fresh GET of the stored object, in the old version.
        try:
            old_objects = self.kube.list_backup_policies(item.namespace, OLD_VERSION)
        except KubeApiError as exc:
            self._record(item, seq, "no_receipt", f"读取旧版对象失败：{exc.message}", exc, started)
            return
        current = next(
            (o for o in old_objects if (o.get("metadata") or {}).get("uid") == item.uid),
            None,
        )
        if current is None:
            self._handle_disappeared(item, seq, started)
            return

        meta = current["metadata"]
        resource_version = meta.get("resourceVersion")
        item.last_resource_version = resource_version

        # 2. Convert to the storage version via the ConversionReview v1 webhook.
        try:
            converted = self.kube.convert_via_webhook(current, self.webhook_url)
        except KubeApiError as exc:
            self._record(item, seq, "conversion_failed", f"未取得转换结果：{exc.message}", exc, started, resource_version)
            return
        except InvalidResponse as exc:
            self._record(item, seq, "conversion_failed", f"转换回包无效：{exc.reason}", None, started, resource_version)
            return

        # 3. Conditional write-back. Keep the server-side resourceVersion as the
        #    precondition so controller edits are never overwritten.
        converted_meta = converted.setdefault("metadata", {})
        converted_meta["uid"] = item.uid
        converted_meta["namespace"] = item.namespace
        converted_meta["name"] = item.name
        converted_meta["resourceVersion"] = resource_version
        converted["apiVersion"] = STORAGE_API_VERSION
        converted["kind"] = CRD_KIND

        try:
            receipt = self.kube.put_backup_policy(item.namespace, converted)
        except KubeApiError as exc:
            elapsed = int((time.monotonic() - started) * 1000)
            if exc.status_code == 409:
                if exc.details.get("oldUID") == item.uid or "重建" in exc.message:
                    item.status = "deleted"
                    item.reason = exc.message
                    item.attempts.append(
                        AttemptRecord(
                            seq=seq,
                            outcome="deleted",
                            reason=exc.message,
                            http_status=409,
                            elapsed_ms=elapsed,
                            at=time.time(),
                            sent_resource_version=resource_version,
                        )
                    )
                    item.updated_at = time.time()
                    return
                item.status = "conflict"
                item.reason = f"写回冲突，保留控制器修改，留待续跑：{exc.message}"
                item.attempts.append(
                    AttemptRecord(
                        seq=seq,
                        outcome="conflict",
                        reason=exc.message,
                        http_status=409,
                        elapsed_ms=elapsed,
                        at=time.time(),
                        sent_resource_version=resource_version,
                        received_resource_version=exc.details.get("currentResourceVersion"),
                    )
                )
                item.updated_at = time.time()
                return
            self._record(item, seq, "no_receipt", f"未收到成功回执：{exc.message}", exc, started, resource_version)
            return

        # 4. Validate the success receipt before trusting it.
        receipt_meta = receipt.get("metadata") or {}
        if receipt_meta.get("uid") != item.uid:
            self._record(
                item, seq, "no_receipt",
                f"成功回执 UID 漂移（{receipt_meta.get('uid')} != {item.uid}），不予采信",
                None, started, resource_version,
            )
            return
        if receipt.get("apiVersion") != STORAGE_API_VERSION:
            self._record(
                item, seq, "no_receipt",
                f"成功回执 apiVersion={receipt.get('apiVersion')!r}，不是 {STORAGE_API_VERSION}",
                None, started, resource_version,
            )
            return
        new_rv = receipt_meta.get("resourceVersion")
        if not new_rv or str(new_rv) == str(resource_version):
            self._record(
                item, seq, "no_receipt",
                "成功回执缺少新的 resourceVersion，无法确认写入生效",
                None, started, resource_version,
            )
            return

        item.status = "written"
        item.reason = (
            f"已以 {STORAGE_API_VERSION} 写回：resourceVersion {resource_version} -> {new_rv}，"
            "条件 PUT 成功且回执 UID 一致"
        )
        item.written_resource_version = str(new_rv)
        item.updated_at = time.time()
        item.attempts.append(
            AttemptRecord(
                seq=seq,
                outcome="written",
                reason=item.reason,
                http_status=200,
                elapsed_ms=int((time.monotonic() - started) * 1000),
                at=time.time(),
                sent_resource_version=resource_version,
                received_resource_version=str(new_rv),
            )
        )

    def _handle_disappeared(self, item: MigrationItem, seq: int, started: float) -> None:
        """The UID vanished from the old-version listing mid-run."""
        try:
            current = self.kube.list_backup_policies(item.namespace, STORAGE_VERSION)
        except KubeApiError as exc:
            self._record(item, seq, "no_receipt", f"对象消失且无法复核：{exc.message}", exc, started)
            return
        same_name = [
            obj for obj in current
            if (obj.get("metadata") or {}).get("name") == item.name
        ]
        elapsed = int((time.monotonic() - started) * 1000)
        if not same_name:
            item.status = "deleted"
            item.reason = "对象已删除：旧版清单中找不到原 UID，同名对象也不存在"
        elif same_name[0]["metadata"].get("uid") == item.uid:
            # A previous round's write-back landed but its state was lost; the
            # object is now v2 under the same UID, so confirm it as written.
            self._confirm_already_written(item, same_name[0])
            item.attempts[-1].seq = seq
            item.attempts[-1].elapsed_ms = elapsed
            return
        else:
            new_uid = same_name[0]["metadata"].get("uid")
            item.status = "deleted"
            item.reason = (
                f"同名重建：原 UID {item.uid} 记为已删除，新 UID {new_uid} 的对象未被迁移器改动"
            )
        item.updated_at = time.time()
        item.attempts.append(
            AttemptRecord(seq=seq, outcome="deleted", reason=item.reason, elapsed_ms=elapsed, at=time.time())
        )

    def _record(
        self,
        item: MigrationItem,
        seq: int,
        outcome: str,
        reason: str,
        exc: KubeApiError | None,
        started: float,
        sent_rv: str | None = None,
    ) -> None:
        item.status = outcome
        item.reason = reason
        item.updated_at = time.time()
        item.attempts.append(
            AttemptRecord(
                seq=seq,
                outcome=outcome,
                reason=reason,
                http_status=exc.status_code if exc else None,
                elapsed_ms=int((time.monotonic() - started) * 1000),
                at=time.time(),
                sent_resource_version=sent_rv,
            )
        )

    # -- retirement ------------------------------------------------------ #

    def _retire_old_version(self, state: MigrationState) -> None:
        written = sum(1 for i in state.items if i.status == "written")
        deleted = sum(1 for i in state.items if i.status == "deleted")
        state.notes.append(
            f"全部 {len(state.items)} 个原 UID 已确认：{written} 个写入、{deleted} 个删除，"
            f"满足移除 {OLD_VERSION} 的前置条件"
        )
        # Re-read the CRD first so we PATCH against the live status.
        live_crd = self.kube.get_crd(CRD_NAME)
        live_versions = list((live_crd.get("status") or {}).get("storedVersions") or [])
        remaining = [version for version in live_versions if version != OLD_VERSION]
        if OLD_VERSION not in live_versions:
            state.stored_version_removed = True
            state.stored_versions_after = live_versions
            state.finished = True
            state.notes.append(f"{OLD_VERSION} 已不在 storedVersions 中，无需再次更新")
            return
        updated = self.kube.put_crd_status(CRD_NAME, {"status": {"storedVersions": remaining}})
        after = list((updated.get("status") or {}).get("storedVersions") or [])
        if OLD_VERSION in after:
            state.notes.append(f"警告：更新后 storedVersions={after} 仍含 {OLD_VERSION}")
            state.finished = False
            return
        state.stored_versions_after = after
        state.stored_version_removed = True
        state.finished = True
        state.notes.append(f"已从 status.storedVersions 移除 {OLD_VERSION}：{live_versions} -> {after}")


# --------------------------------------------------------------------------- #
# Convenience factory
# --------------------------------------------------------------------------- #

def build_migrator(
    kubeapi_base_url: str = DEFAULT_KUBEAPI_BASE,
    webhook_url: str = DEFAULT_WEBHOOK_URL,
    state_path: str = DEFAULT_STATE_PATH,
    timeout_seconds: float = DEFAULT_TIMEOUT,
    transport: httpx.BaseTransport | None = None,
) -> StorageMigrator:
    client = KubeClient(kubeapi_base_url, timeout_seconds=timeout_seconds, transport=transport)
    return StorageMigrator(
        kube_client=client,
        webhook_url=webhook_url,
        state_store=StateStore(state_path),
    )
