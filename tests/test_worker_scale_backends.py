from datetime import datetime, timezone
from types import SimpleNamespace
from uuid import uuid4

import pytest
from fastapi import HTTPException

from api.models import ExecutionTarget
from api.routes_execution_targets import scale_execution_target_workers
from api.schemas import ExecutionTargetWorkerScaleRequest


def request_scale(metadata, count):
    target = ExecutionTarget(
        id=uuid4(), target_key="fixture", display_name="Test compute target",
        metadata_json={
            "worker_manager_enabled": True,
            "worker_manager_seen_at": datetime.now(timezone.utc).isoformat(),
            **metadata,
        },
    )
    db = SimpleNamespace(
        scalars=lambda statement: SimpleNamespace(first=lambda: target),
        commit=lambda: None,
        refresh=lambda target: None,
    )
    return scale_execution_target_workers(
        target.id, ExecutionTargetWorkerScaleRequest(worker_instances=count),
        db=db, current_user=SimpleNamespace(role="admin"),
    ).metadata_json


def test_historical_manager_keeps_automatic_baseline():
    state = request_scale({"worker_instances_desired": 6, "worker_instances_baseline": 6}, 4)
    assert state["worker_instances_baseline"] == 4
    assert state["worker_instances_desired"] == 6
    assert state["worker_scale_state"] == "automatic"


def test_compose_manager_uses_explicit_count_and_drains():
    state = request_scale({"worker_manager_driver": "compose", "worker_autoscale_enabled": True}, 2)
    assert state["worker_instances_desired"] == 2
    assert state["worker_autoscale_enabled"] is False
    assert state["drain_new_jobs"] is True
    assert state["worker_scale_state"] == "requested"


def test_compose_manager_rejects_replacing_an_inflight_change():
    with pytest.raises(HTTPException) as error:
        request_scale({"worker_manager_driver": "compose", "worker_scale_state": "applying"}, 2)
    assert error.value.status_code == 409
