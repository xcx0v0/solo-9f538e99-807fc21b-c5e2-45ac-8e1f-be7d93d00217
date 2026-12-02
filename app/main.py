"""FastAPI front-end for the Kubernetes CRD conversion pre-check."""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

from fastapi import FastAPI, Form, Request
from fastapi.responses import HTMLResponse, JSONResponse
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

BASE_DIR = Path(__file__).resolve().parent

WEBHOOK_URL = os.environ.get("WEBHOOK_URL", "http://webhook:8080/convert")
WEBHOOK_TIMEOUT_SECONDS = float(os.environ.get("WEBHOOK_TIMEOUT_SECONDS", "10"))

app = FastAPI(title="CRD 转换兼容性预检")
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


@app.get("/healthz")
def healthz() -> dict[str, str]:
    return {"status": "ok"}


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
