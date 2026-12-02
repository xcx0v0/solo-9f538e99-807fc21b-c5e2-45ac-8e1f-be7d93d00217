"""Kubernetes apiextensions ConversionReview (v1) probing engine.

The engine sends whole-batch ConversionReview requests to a configured webhook and
narrows down, within a hard request budget, which objects the webhook refuses to
convert.  Every HTTP request (including the first one) consumes one unit of the
budget.

Decision rules (see README for the full contract):

* A batch response must carry the request UID, the same object count, the same
  order/identity and the requested target apiVersion.  Anything else is an
  "invalid response" and yields no usable evidence.
* A group that is rejected as a whole is split into halves and re-tried within
  the remaining budget.  A single object sent alone and explicitly rejected is
  the only evidence that marks it incompatible.
* Timeouts, transport errors, invalid responses and budget exhaustion leave the
  affected objects as ``unverified``.
"""

from __future__ import annotations

import json
import time
import uuid
from dataclasses import dataclass, field
from typing import Any, Iterable, Mapping, Sequence

import httpx

CONVERSION_API_VERSION = "apiextensions.k8s.io/v1"
CONVERSION_REVIEW_KIND = "ConversionReview"

MAX_OBJECTS = 16
MAX_REQUEST_BUDGET = 64
DEFAULT_REQUEST_BUDGET = 8


class InputError(ValueError):
    """The submitted objects or parameters are not usable."""


class InvalidResponse(Exception):
    """The webhook answered, but not with a trustworthy ConversionReview."""

    def __init__(self, reason: str):
        super().__init__(reason)
        self.reason = reason


@dataclass(frozen=True)
class Candidate:
    """One submitted object, kept together with its display metadata."""

    index: int  # 1-based position as submitted
    name: str
    namespace: str | None
    group: str
    kind: str
    version: str
    object_uid: str | None
    raw: dict[str, Any]

    @property
    def identity(self) -> str:
        return f"{self.kind} {self.namespace or '-'}/{self.name}"


@dataclass
class RequestRecord:
    """One actual HTTP round-trip, for the request log and the request counter."""

    seq: int
    scope: str  # "batch" | "group" | "single"
    object_indexes: list[int]
    uid: str
    outcome: str  # accepted | rejected | invalid | error
    reason: str
    status_code: int | None = None
    elapsed_ms: int = 0


@dataclass
class ObjectFinding:
    candidate: Candidate
    status: str = "pending"  # compatible | incompatible | unverified
    reason: str = ""
    evidence_requests: list[int] = field(default_factory=list)


@dataclass
class ProbeReport:
    target_api_version: str
    max_requests: int
    objects: list[ObjectFinding] = field(default_factory=list)
    requests: list[RequestRecord] = field(default_factory=list)
    requests_used: int = 0
    batch_outcome: str = "not-sent"  # accepted | rejected | invalid | error | not-sent
    batch_reason: str = ""
    batch_uid: str | None = None
    notes: list[str] = field(default_factory=list)
    budget_exhausted: bool = False

    def summary(self) -> dict[str, int]:
        out = {"compatible": 0, "incompatible": 0, "unverified": 0}
        for finding in self.objects:
            out[finding.status] = out.get(finding.status, 0) + 1
        return out

    def as_dict(self) -> dict[str, Any]:
        return {
            "request_api_version": CONVERSION_API_VERSION,
            "target_api_version": self.target_api_version,
            "max_requests": self.max_requests,
            "requests_used": self.requests_used,
            "batch_outcome": self.batch_outcome,
            "batch_reason": self.batch_reason,
            "batch_uid": self.batch_uid,
            "budget_exhausted": self.budget_exhausted,
            "notes": list(self.notes),
            "summary": self.summary(),
            "objects": [
                {
                    "index": f.candidate.index,
                    "name": f.candidate.name,
                    "namespace": f.candidate.namespace,
                    "kind": f.candidate.kind,
                    "group": f.candidate.group,
                    "version": f.candidate.version,
                    "object_uid": f.candidate.object_uid,
                    "status": f.status,
                    "reason": f.reason,
                    "evidence_requests": list(f.evidence_requests),
                }
                for f in self.objects
            ],
            "requests": [
                {
                    "seq": r.seq,
                    "scope": r.scope,
                    "object_indexes": list(r.object_indexes),
                    "uid": r.uid,
                    "outcome": r.outcome,
                    "reason": r.reason,
                    "status_code": r.status_code,
                    "elapsed_ms": r.elapsed_ms,
                }
                for r in self.requests
            ],
        }


# --------------------------------------------------------------------------- #
# Parsing / validation of submitted JSON
# --------------------------------------------------------------------------- #

def _as_mapping(value: Any, label: str) -> dict[str, Any]:
    if not isinstance(value, Mapping):
        raise InputError(f"{label} 必须是 JSON 对象")
    return dict(value)


def _decode_multiple_objects(text: str) -> list[Any]:
    """Accept concatenated / line-delimited JSON values (pretty-printed included)."""
    decoder = json.JSONDecoder()
    values: list[Any] = []
    position = 0
    length = len(text)
    while position < length:
        while position < length and text[position].isspace():
            position += 1
        if position >= length:
            break
        try:
            value, position = decoder.raw_decode(text, position)
        except json.JSONDecodeError as exc:
            raise InputError(f"JSON 解析失败（偏移 {exc.pos}）：{exc.msg}") from exc
        values.append(value)
    return values


def parse_batch(text: str, max_objects: int = MAX_OBJECTS) -> list[Candidate]:
    """Parse a JSON array, a single object, or newline/concatenated objects."""
    stripped = (text or "").strip()
    if not stripped:
        raise InputError("请至少粘贴一个资源 JSON")
    payloads: list[Any]
    if stripped.startswith("["):
        try:
            loaded = json.loads(stripped)
        except json.JSONDecodeError as exc:
            raise InputError(f"整批 JSON 数组解析失败: {exc}") from exc
        if not isinstance(loaded, list):
            raise InputError("顶层 JSON 必须是对象或对象数组")
        payloads = loaded
    elif stripped.startswith("{"):
        try:
            loaded = json.loads(stripped)
        except json.JSONDecodeError:
            payloads = _decode_multiple_objects(stripped)
        else:
            payloads = loaded if isinstance(loaded, list) else [loaded]
    else:
        payloads = _decode_multiple_objects(stripped)
    if not payloads:
        raise InputError("没有解析到任何资源对象")
    if len(payloads) > max_objects:
        raise InputError(f"一次最多提交 {max_objects} 个对象，收到 {len(payloads)} 个")
    candidates = [parse_candidate(p, i) for i, p in enumerate(payloads, start=1)]
    _reject_duplicates(candidates)
    return candidates


def parse_candidate(payload: Any, index: int) -> Candidate:
    obj = _as_mapping(payload, f"对象 #{index}")
    for key in ("apiVersion", "kind", "metadata"):
        if key not in obj:
            raise InputError(f"对象 #{index} 缺少 {key}")
    api_version = obj["apiVersion"]
    if not isinstance(api_version, str) or "/" not in api_version:
        raise InputError(
            f"对象 #{index} 的 apiVersion 必须形如 '<group>/<version>'，当前为 {api_version!r}"
        )
    group, version = api_version.split("/", 1)
    if not group or not version or "/" in version:
        raise InputError(f"对象 #{index} 的 apiVersion 格式不正确：{api_version!r}")
    if not isinstance(obj["kind"], str) or not obj["kind"]:
        raise InputError(f"对象 #{index} 的 kind 必须是非空字符串")
    metadata = _as_mapping(obj["metadata"], f"对象 #{index} 的 metadata")
    name = metadata.get("name")
    if not isinstance(name, str) or not name:
        raise InputError(f"对象 #{index} 缺少 metadata.name")
    namespace = metadata.get("namespace")
    if namespace is not None and not isinstance(namespace, str):
        raise InputError(f"对象 #{index} 的 metadata.namespace 必须是字符串")
    object_uid = metadata.get("uid")
    if object_uid is not None and not isinstance(object_uid, str):
        raise InputError(f"对象 #{index} 的 metadata.uid 必须是字符串")
    return Candidate(
        index=index,
        name=name,
        namespace=namespace,
        group=group,
        kind=obj["kind"],
        version=version,
        object_uid=object_uid,
        raw=json.loads(json.dumps(obj)),  # detach from caller state
    )


def _reject_duplicates(candidates: Sequence[Candidate]) -> None:
    seen: dict[tuple, int] = {}
    for cand in candidates:
        key = (cand.group, cand.kind, cand.namespace, cand.name)
        if key in seen:
            raise InputError(
                f"对象 #{seen[key]} 与 #{cand.index} 身份重复（{cand.identity}），"
                "无法逐项区分结论"
            )
        seen[key] = cand.index


def validate_target_api_version(value: str) -> str:
    value = (value or "").strip()
    if "/" not in value:
        raise InputError("目标 apiVersion 必须形如 '<group>/<version>'")
    group, version = value.split("/", 1)
    if not group or not version or "/" in version:
        raise InputError("目标 apiVersion 格式不正确")
    return value


def validate_budget(value: int | str, cap: int = MAX_REQUEST_BUDGET) -> int:
    try:
        budget = int(value)
    except (TypeError, ValueError) as exc:
        raise InputError("回调次数上限必须是整数") from exc
    if budget < 1:
        raise InputError("回调次数上限必须 ≥ 1")
    if budget > cap:
        raise InputError(f"回调次数上限不能超过 {cap}")
    return budget


def validate_webhook_url(value: str) -> str:
    value = (value or "").strip()
    if not value.startswith(("http://", "https://")):
        raise InputError("Webhook 地址必须以 http:// 或 https:// 开头")
    return value


# --------------------------------------------------------------------------- #
# ConversionReview construction / validation
# --------------------------------------------------------------------------- #

def build_conversion_review(
    objects: Iterable[dict[str, Any]], target_api_version: str, uid: str | None = None
) -> dict[str, Any]:
    return {
        "apiVersion": CONVERSION_API_VERSION,
        "kind": CONVERSION_REVIEW_KIND,
        "request": {
            "uid": uid or str(uuid.uuid4()),
            "desiredAPIVersion": target_api_version,
            "objects": [json.loads(json.dumps(o)) for o in objects],
        },
    }


def _result_identity(obj: Any) -> tuple | None:
    if not isinstance(obj, Mapping):
        return None
    meta = obj.get("metadata")
    if not isinstance(meta, Mapping):
        return None
    kind = obj.get("kind")
    name = meta.get("name")
    if not isinstance(kind, str) or not isinstance(name, str):
        return None
    namespace = meta.get("namespace")
    return (kind, name, namespace or None)


def _check_converted_object(result: Any, candidate: Candidate, target_api_version: str) -> None:
    obj = _as_mapping(result, f"{candidate.identity} 的转换结果")
    if obj.get("apiVersion") != target_api_version:
        raise InvalidResponse(
            f"{candidate.identity}: 转换结果 apiVersion={obj.get('apiVersion')!r}，"
            f"期望 {target_api_version!r}"
        )
    if obj.get("kind") != candidate.kind:
        raise InvalidResponse(
            f"{candidate.identity}: 转换结果 kind={obj.get('kind')!r} 与原对象不符"
        )
    meta = _as_mapping(obj.get("metadata"), f"{candidate.identity} 的转换结果 metadata")
    if meta.get("name") != candidate.name:
        raise InvalidResponse(
            f"{candidate.identity}: 转换结果 metadata.name={meta.get('name')!r} 与原对象不符"
        )
    if (meta.get("namespace") or None) != (candidate.namespace or None):
        raise InvalidResponse(
            f"{candidate.identity}: 转换结果 metadata.namespace={meta.get('namespace')!r} "
            "与原对象不符"
        )
    if candidate.object_uid is not None and meta.get("uid") not in (None, candidate.object_uid):
        raise InvalidResponse(f"{candidate.identity}: 转换结果 metadata.uid 与原对象不符")


def inspect_conversion_review(
    document: Any, sent_uid: str, candidates: Sequence[Candidate], target_api_version: str
) -> tuple[str, str]:
    """Validate a ConversionReview response.

    Returns ``("accepted"|"rejected", detail)`` or raises :class:`InvalidResponse`.
    UID, count, order, identity and target version are verified before a rejection
    is trusted, so a malformed response can never produce a false "incompatible".
    """
    doc = _as_mapping(document, "Webhook 响应")
    if doc.get("apiVersion") != CONVERSION_API_VERSION:
        raise InvalidResponse(
            f"响应 apiVersion={doc.get('apiVersion')!r}，期望 {CONVERSION_API_VERSION!r}"
        )
    if doc.get("kind") != CONVERSION_REVIEW_KIND:
        raise InvalidResponse(
            f"响应 kind={doc.get('kind')!r}，期望 {CONVERSION_REVIEW_KIND!r}"
        )
    response = doc.get("response")
    if not isinstance(response, Mapping):
        raise InvalidResponse("响应缺少 response 对象")
    if response.get("uid") != sent_uid:
        raise InvalidResponse(
            f"响应 UID={response.get('uid')!r} 与请求 UID={sent_uid!r} 不匹配"
        )

    converted = response.get("convertedObjects")
    if converted is None:
        converted = []
    if not isinstance(converted, list):
        raise InvalidResponse("response.convertedObjects 必须是数组")
    result = response.get("result")
    if result is not None and not isinstance(result, Mapping):
        raise InvalidResponse("response.result 必须是对象")
    status = (result or {}).get("status")
    if status not in (None, "Success", "Failure"):
        raise InvalidResponse(f"response.result.status={status!r} 不是 Success/Failure")

    if status == "Failure":
        if converted:
            raise InvalidResponse("Webhook 同时返回 Failure 和非空 convertedObjects")
        message = (result or {}).get("message") or "Webhook 明确拒绝了转换"
        return "rejected", str(message)

    # Success (or status omitted, which the API server treats as success).
    if len(converted) != len(candidates):
        raise InvalidResponse(
            f"转换结果数量 {len(converted)} 与请求数量 {len(candidates)} 不一致"
        )
    expected = [(c.kind, c.name, c.namespace or None) for c in candidates]
    for idx, (obj, candidate) in enumerate(zip(converted, candidates)):
        identity = _result_identity(obj)
        if identity != (candidate.kind, candidate.name, candidate.namespace or None) and identity in expected:
            other = expected.index(identity) + 1
            raise InvalidResponse(
                f"转换结果顺序与请求不符：第 {idx + 1} 个结果是请求中的第 {other} 个对象"
                f"（{identity[0]} {identity[2] or '-'}/{identity[1]}），期望 "
                f"{candidate.identity}"
            )
        _check_converted_object(obj, candidate, target_api_version)
    detail = (result or {}).get("message") or "转换成功"
    return "accepted", str(detail)


# --------------------------------------------------------------------------- #
# Probe engine
# --------------------------------------------------------------------------- #

class ConversionProber:
    """Binary group-testing over a batch, bounded by ``max_requests``."""

    def __init__(
        self,
        webhook_url: str,
        target_api_version: str,
        max_requests: int,
        timeout_seconds: float = 10.0,
        transport: httpx.BaseTransport | None = None,
    ) -> None:
        self.webhook_url = webhook_url
        self.target_api_version = target_api_version
        self.max_requests = max_requests
        self.timeout_seconds = timeout_seconds
        self._transport = transport
        self.report = ProbeReport(
            target_api_version=target_api_version, max_requests=max_requests
        )

    # -- public ---------------------------------------------------------- #

    def run(self, candidates: Sequence[Candidate]) -> ProbeReport:
        self.report.objects = [ObjectFinding(candidate=c) for c in candidates]
        if not candidates:
            self.report.notes.append("没有可探测的对象")
            return self.report

        self.report.notes.append(f"首批包含 {len(candidates)} 个对象，使用 ConversionReview v1")
        self._resolve(self.report.objects, is_batch=True)
        for finding in self.report.objects:
            if finding.status == "pending":
                finding.status = "unverified"
                finding.reason = "未取得可用的个体级证据"
        if self.report.requests_used >= self.max_requests and any(
            f.status == "unverified" for f in self.report.objects
        ):
            self.report.budget_exhausted = True
        if len({(c.group, c.kind, c.version) for c in candidates}) > 1:
            self.report.notes.append("提交的对象包含多种 group/kind/version，结论按各自身份核对")
        return self.report

    # -- budget / transport --------------------------------------------- #

    @property
    def remaining(self) -> int:
        return self.max_requests - self.report.requests_used

    def _resolve(self, group: list[ObjectFinding], is_batch: bool = False, parent_seq: int | None = None) -> str:
        """Probe ``group``; recurse on rejected multi-object groups.

        Returns the direct outcome of this group's request:
        accepted | rejected | invalid | error | budget.
        """
        if self.remaining <= 0:
            for finding in group:
                if finding.status == "pending":
                    finding.status = "unverified"
                    if parent_seq is not None:
                        finding.reason = (
                            f"回调次数预算用尽：所属分组在第 {parent_seq} 次请求中整批被拒，"
                            "未能继续拆分到单对象确认"
                        )
                        finding.evidence_requests.append(parent_seq)
                    else:
                        finding.reason = "回调次数预算用尽，未对该对象取得直接证据"
            self.report.notes.append(
                f"分组 {self._label(group)} 因预算用尽未发送，相关对象记为待核实"
            )
            return "budget"

        request_uid = str(uuid.uuid4())
        review = build_conversion_review(
            [f.candidate.raw for f in group], self.target_api_version, uid=request_uid
        )
        self.report.requests_used += 1
        seq = self.report.requests_used
        scope = "batch" if is_batch else ("single" if len(group) == 1 else "group")
        started = time.monotonic()
        transport_result = self._post(review)
        elapsed_ms = int((time.monotonic() - started) * 1000)

        if transport_result["error"]:
            reason = transport_result["error"]
            record = RequestRecord(
                seq=seq,
                scope=scope,
                object_indexes=[f.candidate.index for f in group],
                uid=request_uid,
                outcome="error",
                reason=reason,
                status_code=transport_result["status_code"],
                elapsed_ms=elapsed_ms,
            )
            self.report.requests.append(record)
            if is_batch:
                self._set_batch("error", reason, request_uid)
            for finding in group:
                finding.status = "unverified"
                finding.reason = f"{reason}（第 {seq} 次请求未取得有效证据）"
                finding.evidence_requests.append(seq)
            self.report.notes.append(f"{self._label(group)}：{reason}，相关结论记为待核实")
            return "error"

        try:
            verdict, detail = inspect_conversion_review(
                transport_result["document"],
                request_uid,
                [f.candidate for f in group],
                self.target_api_version,
            )
        except InvalidResponse as exc:
            reason = f"无效回包：{exc.reason}"
            record = RequestRecord(
                seq=seq,
                scope=scope,
                object_indexes=[f.candidate.index for f in group],
                uid=request_uid,
                outcome="invalid",
                reason=reason,
                status_code=transport_result["status_code"],
                elapsed_ms=elapsed_ms,
            )
            self.report.requests.append(record)
            if is_batch:
                self._set_batch("invalid", reason, request_uid)
            for finding in group:
                finding.status = "unverified"
                finding.reason = f"{reason}（第 {seq} 次请求）"
                finding.evidence_requests.append(seq)
            self.report.notes.append(f"{self._label(group)}：{reason}，相关结论记为待核实")
            return "invalid"

        record = RequestRecord(
            seq=seq,
            scope=scope,
            object_indexes=[f.candidate.index for f in group],
            uid=request_uid,
            outcome=verdict,
            reason=detail,
            status_code=transport_result["status_code"],
            elapsed_ms=elapsed_ms,
        )
        self.report.requests.append(record)
        if is_batch:
            self._set_batch(verdict, detail, request_uid)

        if verdict == "accepted":
            for finding in group:
                finding.status = "compatible"
                if len(group) == 1:
                    finding.reason = f"单独提交时转换成功（第 {seq} 次请求）"
                else:
                    finding.reason = (
                        f"第 {seq} 次请求中的 {len(group)} 个对象整批转换成功，"
                        "数量、顺序、身份与目标版本均核对通过"
                    )
                finding.evidence_requests.append(seq)
            return "accepted"

        # Explicit rejection from a valid response.
        if len(group) == 1:
            finding = group[0]
            finding.status = "incompatible"
            finding.reason = f"单独提交时被明确拒绝：{detail}（第 {seq} 次请求）"
            finding.evidence_requests.append(seq)
            return "rejected"

        mid = len(group) // 2
        left, right = group[:mid], group[mid:]
        self.report.notes.append(
            f"第 {seq} 次请求的 {len(group)} 个对象整批被拒（{detail}），"
            f"剩余 {self.remaining} 次预算，拆分为 {len(left)}+{len(right)} 复查"
        )
        self._resolve(left, parent_seq=seq)
        self._resolve(right, parent_seq=seq)
        return "rejected"

    def _set_batch(self, outcome: str, reason: str, uid: str) -> None:
        self.report.batch_outcome = outcome
        self.report.batch_reason = reason
        self.report.batch_uid = uid

    def _label(self, group: Sequence[ObjectFinding]) -> str:
        if len(group) == 1:
            return f"单对象 #{group[0].candidate.index} {group[0].candidate.identity}"
        indexes = ", ".join(f"#{f.candidate.index}" for f in group[:4])
        if len(group) > 4:
            indexes += f" 等 {len(group)} 个"
        return f"分组 [{indexes}]"

    def _post(self, review: dict[str, Any]) -> dict[str, Any]:
        kwargs: dict[str, Any] = {"timeout": self.timeout_seconds}
        if self._transport is not None:
            kwargs["transport"] = self._transport
        try:
            with httpx.Client(**kwargs) as client:
                resp = client.post(
                    self.webhook_url,
                    json=review,
                    headers={"Content-Type": "application/json", "Accept": "application/json"},
                )
        except httpx.TimeoutException:
            return {"error": "Webhook 请求超时", "status_code": None, "document": None}
        except httpx.HTTPError as exc:
            return {"error": f"Webhook 请求失败：{exc}", "status_code": None, "document": None}
        except Exception as exc:  # noqa: BLE001 - one probe must not abort the batch
            return {"error": f"Webhook 调用异常：{exc}", "status_code": None, "document": None}

        if resp.status_code != 200:
            return {
                "error": f"Webhook 返回 HTTP {resp.status_code}",
                "status_code": resp.status_code,
                "document": None,
            }
        try:
            document = resp.json()
        except ValueError:
            return {
                "error": "Webhook 回包不是合法 JSON",
                "status_code": resp.status_code,
                "document": None,
            }
        return {"error": None, "status_code": resp.status_code, "document": document}


def run_probe(
    candidates: Sequence[Candidate],
    webhook_url: str,
    target_api_version: str,
    max_requests: int,
    timeout_seconds: float = 10.0,
    transport: httpx.BaseTransport | None = None,
) -> ProbeReport:
    prober = ConversionProber(
        webhook_url=validate_webhook_url(webhook_url),
        target_api_version=validate_target_api_version(target_api_version),
        max_requests=validate_budget(max_requests),
        timeout_seconds=timeout_seconds,
        transport=transport,
    )
    return prober.run(candidates)
