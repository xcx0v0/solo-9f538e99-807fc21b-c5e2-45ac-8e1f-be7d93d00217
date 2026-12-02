"""FastAPI front-end: CRD conversion pre-check and storage-version migration."""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

import httpx
from fastapi import FastAPI, Form, Request
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates

from .conversion import (
    DEFAULT_REQUEST_BUDGET,
    MAX_OBJECTS,
    MAX_REQUEST_BUDGET,
    InputError,
    parse_batch,
    run_probe,
    validate_budget,
    validate_target_api_version,
    validate_webhook_url,
)
from .migration import (
    CRD_NAME,
    DEFAULT_KUBEAPI_BASE,
    DEFAULT_STATE_PATH,
    DEFAULT_TIMEOUT,
    DEFAULT_WEBHOOK_URL,
    FIXED_CRD_UID,
    OLD_VERSION,
    STORAGE_VERSION,
    KubeApiError,
    MigrationError,
    StateStore,
    build_migrator,
)

BASE_DIR = Path(__file__).resolve().parent

WEBHOOK_URL = os.environ.get("WEBHOOK_URL", DEFAULT_WEBHOOK_URL)
WEBHOOK_TIMEOUT_SECONDS = float(os.environ.get("WEBHOOK_TIMEOUT_SECONDS", "10"))
KUBEAPI_BASE_URL = os.environ.get("KUBEAPI_BASE_URL", DEFAULT_KUBEAPI_BASE)
MIGRATION_STATE_PATH = os.environ.get("MIGRATION_STATE_PATH", DEFAULT_STATE_PATH)
KUBEAPI_TIMEOUT_SECONDS = float(os.environ.get("KUBEAPI_TIMEOUT_SECONDS", str(DEFAULT_TIMEOUT)))

app = FastAPI(title="CRD 转换兼容性预检 / Storage 版本迁移")
app.mount("/static", StaticFiles(directory=BASE_DIR / "static"), name="static")
templates = Jinja2Templates(directory=str(BASE_DIR / "templates"))

SAMPLE_DIR = BASE_DIR.parent / "samples"
SAMPLE_FILES = {
    "legacy": "backup-policies.json",
    "healthy": "healthy-batch.json",
    "reorder": "reorder-demo.json",
}
SAMPLES = {
    key: (SAMPLE_DIR / filename).read_text(encoding="utf-8")
    for key, filename in SAMPLE_FILES.items()
}
SAMPLE_BATCH = SAMPLES["legacy"]


def _form_context(**overrides: Any) -> dict[str, Any]:
    context: dict[str, Any] = {
        "webhook_url": WEBHOOK_URL,
        "max_objects": MAX_OBJECTS,
        "budget_cap": MAX_REQUEST_BUDGET,
        "default_budget": DEFAULT_REQUEST_BUDGET,
        "sample_batch": SAMPLE_BATCH,
        "samples": SAMPLES,
        "error": None,
        "submitted": None,
        "report": None,
        "target_api_version": "backup.example.com/v2",
        "budget": DEFAULT_REQUEST_BUDGET,
    }
    context.update(overrides)
    return context


def _migrator(transport: httpx.BaseTransport | None = None):
    return build_migrator(
        kubeapi_base_url=KUBEAPI_BASE_URL,
        webhook_url=WEBHOOK_URL,
        state_path=MIGRATION_STATE_PATH,
        timeout_seconds=KUBEAPI_TIMEOUT_SECONDS,
        transport=transport,
    )


def _kube_client(transport: httpx.BaseTransport | None = None):
    from .migration import KubeClient

    return KubeClient(KUBEAPI_BASE_URL, timeout_seconds=KUBEAPI_TIMEOUT_SECONDS, transport=transport)


def _load_state():
    return StateStore(MIGRATION_STATE_PATH).load()


def _cluster_snapshot() -> dict[str, Any] | None:
    try:
        return _kube_client()._request_json("GET", "/demo/snapshot")  # noqa: SLF001
    except KubeApiError:
        return None


@app.get("/healthz")
def healthz() -> dict[str, str]:
    return {"status": "ok"}


# --------------------------------------------------------------------------- #
# Conversion pre-check (existing feature)
# --------------------------------------------------------------------------- #

@app.get("/", response_class=HTMLResponse)
def index(request: Request) -> HTMLResponse:
    return templates.TemplateResponse(request, "index.html", _form_context())


@app.post("/convert-check", response_class=HTMLResponse)
def convert_check(
    request: Request,
    objects: str = Form(""),
    target_api_version: str = Form(""),
    max_requests: str = Form(""),
) -> HTMLResponse:
    submitted = {
        "objects": objects,
        "target_api_version": target_api_version,
        "max_requests": max_requests,
    }
    try:
        candidates = parse_batch(objects)
        target = validate_target_api_version(target_api_version)
        budget = validate_budget(max_requests)
        url = validate_webhook_url(WEBHOOK_URL)
    except InputError as exc:
        return templates.TemplateResponse(
            request,
            "index.html",
            _form_context(error=str(exc), submitted=submitted),
            status_code=400,
        )

    try:
        report = run_probe(
            candidates,
            webhook_url=url,
            target_api_version=target,
            max_requests=budget,
            timeout_seconds=WEBHOOK_TIMEOUT_SECONDS,
        )
    except InputError as exc:  # defensive: validation performed above
        return templates.TemplateResponse(
            request,
            "index.html",
            _form_context(error=str(exc), submitted=submitted),
            status_code=400,
        )

    return templates.TemplateResponse(
        request,
        "result.html",
        {
            "report": report,
            "report_json": json.dumps(report.as_dict(), ensure_ascii=False, indent=2),
            "submitted": submitted,
            "target_api_version": target,
            "budget": budget,
            "webhook_url": url,
            "webhook_configured": True,
        },
    )


@app.post("/api/convert-check")
def api_convert_check(payload: dict[str, Any]) -> JSONResponse:
    """JSON equivalent of the HTML form, handy for CI smoke tests.

    The webhook URL deliberately cannot be supplied here: it comes from the
    deployment configuration (``WEBHOOK_URL``) so the page cannot be pointed at
    arbitrary internal addresses.
    """
    objects = payload.get("objects")
    if isinstance(objects, list):
        objects_text = json.dumps(objects)
    elif isinstance(objects, str):
        objects_text = objects
    else:
        return JSONResponse({"error": "objects 必须是 JSON 数组或字符串"}, status_code=400)
    try:
        candidates = parse_batch(objects_text)
        target = validate_target_api_version(str(payload.get("target_api_version", "")))
        budget = validate_budget(payload.get("max_requests", DEFAULT_REQUEST_BUDGET))
        url = validate_webhook_url(WEBHOOK_URL)
    except InputError as exc:
        return JSONResponse({"error": str(exc)}, status_code=400)

    report = run_probe(
        candidates,
        webhook_url=url,
        target_api_version=target,
        max_requests=budget,
        timeout_seconds=WEBHOOK_TIMEOUT_SECONDS,
    )
    return JSONResponse(report.as_dict())


# --------------------------------------------------------------------------- #
# Storage-version migration
# --------------------------------------------------------------------------- #

def _migration_context(**overrides: Any) -> dict[str, Any]:
    context = {
        "crd_name": CRD_NAME,
        "crd_group": "backup.example.com",
        "crd_uid": FIXED_CRD_UID,
        "storage_version": STORAGE_VERSION,
        "old_version": OLD_VERSION,
        "kubeapi_base_url": KUBEAPI_BASE_URL,
        "webhook_url": WEBHOOK_URL,
        "state_path": MIGRATION_STATE_PATH,
        "state": _load_state(),
        "snapshot": _cluster_snapshot(),
        "error": None,
        "flash": None,
    }
    context.update(overrides)
    return context


@app.get("/migration", response_class=HTMLResponse)
def migration_page(request: Request) -> HTMLResponse:
    return templates.TemplateResponse(request, "migration.html", _migration_context())


@app.post("/migration/run", response_class=HTMLResponse)
def migration_run(request: Request) -> HTMLResponse:
    try:
        state = _migrator().run()
    except MigrationError as exc:
        return templates.TemplateResponse(
            request,
            "migration.html",
            _migration_context(error=str(exc)),
            status_code=409,
        )
    except KubeApiError as exc:
        return templates.TemplateResponse(
            request,
            "migration.html",
            _migration_context(error=f"Kubernetes API 调用失败：{exc.message}"),
            status_code=502,
        )
    flash = (
        f"迁移完成：旧版 {OLD_VERSION} 已从 storedVersions 移除"
        if state.stored_version_removed
        else "本轮结束：仍有冲突或无回执的项，状态已持久化，可再次启动续跑"
    )
    return templates.TemplateResponse(request, "migration.html", _migration_context(flash=flash))


@app.get("/api/migration/state")
def api_migration_state() -> JSONResponse:
    state = _load_state()
    return JSONResponse(
        {
            "state": state.as_dict() if state else None,
            "snapshot": _cluster_snapshot(),
            "config": {
                "crd_name": CRD_NAME,
                "crd_uid": FIXED_CRD_UID,
                "storage_version": STORAGE_VERSION,
                "old_version": OLD_VERSION,
                "kubeapi_base_url": KUBEAPI_BASE_URL,
                "state_path": MIGRATION_STATE_PATH,
            },
        }
    )


@app.post("/api/migration/run")
def api_migration_run() -> JSONResponse:
    try:
        state = _migrator().run()
    except MigrationError as exc:
        return JSONResponse({"error": str(exc)}, status_code=409)
    except KubeApiError as exc:
        return JSONResponse({"error": f"Kubernetes API 调用失败：{exc.message}"}, status_code=502)
    return JSONResponse(state.as_dict())


@app.post("/migration/reset")
def migration_reset() -> RedirectResponse:
    """Reset both the sample cluster and the local migration state (demo only)."""
    try:
        _kube_client()._request_json("POST", "/demo/reset")  # noqa: SLF001
    except KubeApiError:
        pass
    state_file = Path(MIGRATION_STATE_PATH)
    if state_file.exists():
        state_file.unlink()
    return RedirectResponse(url="/migration", status_code=303)


# --------------------------------------------------------------------------- #
# Demo control plane (proxied to the sample API so the browser needs one origin)
# --------------------------------------------------------------------------- #

@app.post("/api/demo/namespaces/{namespace}/backuppolicies/{name}/controller-edit")
def demo_controller_edit(namespace: str, name: str, payload: dict[str, Any] | None = None) -> JSONResponse:
    try:
        result = _kube_client()._request_json(  # noqa: SLF001
            "POST",
            f"/demo/namespaces/{namespace}/backuppolicies/{name}/controller-edit",
            json=payload or {},
        )
    except KubeApiError as exc:
        return JSONResponse({"error": exc.message}, status_code=exc.status_code or 502)
    return JSONResponse(result)


@app.post("/api/demo/namespaces/{namespace}/backuppolicies/{name}/recreate")
def demo_recreate(namespace: str, name: str) -> JSONResponse:
    try:
        result = _kube_client()._request_json(  # noqa: SLF001
            "POST", f"/demo/namespaces/{namespace}/backuppolicies/{name}/recreate"
        )
    except KubeApiError as exc:
        return JSONResponse({"error": exc.message}, status_code=exc.status_code or 502)
    return JSONResponse(result)
