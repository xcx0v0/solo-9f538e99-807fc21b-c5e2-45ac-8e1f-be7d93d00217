"""Forward conversion used by the sample API server when serving stored objects.

Real Kubernetes asks the configured conversion webhook whenever a client reads an
object whose stored version differs from the requested version.  The sample cluster
cannot call back into the webhook service during every GET, so it embeds the same
``v1alpha1 -> v2`` field mapping here.  It deliberately mirrors
``sample_webhook.main._convert_object``; only the forward direction is needed
because the storage migration only ever writes the current storage version.
"""

from __future__ import annotations

from typing import Any

API_GROUP = "backup.example.com"
SOURCE_VERSION = "v1alpha1"
STORAGE_VERSION = "v2"
STORAGE_API_VERSION = f"{API_GROUP}/{STORAGE_VERSION}"
PLURAL = "backuppolicies"
KIND = "BackupPolicy"


def to_storage_version(obj: dict[str, Any]) -> dict[str, Any]:
    """Return a deep copy of ``obj`` rendered in the current storage version."""
    api_version = obj.get("apiVersion")
    if api_version == STORAGE_API_VERSION:
        return _clone(obj)
    if api_version != f"{API_GROUP}/{SOURCE_VERSION}":
        raise ValueError(f"sample cluster 只支持 {SOURCE_VERSION} -> {STORAGE_VERSION} 转换")

    spec = obj.get("spec")
    spec = dict(spec) if isinstance(spec, dict) else {}

    schedule = spec.get("schedule")
    if isinstance(schedule, dict):
        cron = schedule.get("cron", "")
    elif isinstance(schedule, str):
        cron = schedule
    else:
        cron = ""

    retention = spec.get("retention")
    if isinstance(retention, dict):
        retention_days = retention.get("days", 0)
    else:
        retention_days = spec.get("retentionDays", 0)

    target = spec.get("target")
    if isinstance(target, dict) and "pvc" in target:
        target = {"persistentVolumeClaim": target["pvc"]}

    converted_spec = {
        "schedule": {"cron": cron},
        "retentionDays": retention_days,
        "target": target,
    }
    for key, value in spec.items():
        if key not in {"schedule", "retention", "retentionDays", "target", "storage"}:
            converted_spec[key] = value

    converted = _clone(obj)
    converted["apiVersion"] = STORAGE_API_VERSION
    converted["spec"] = converted_spec
    return converted


def _clone(value: Any) -> Any:
    import json

    return json.loads(json.dumps(value))
