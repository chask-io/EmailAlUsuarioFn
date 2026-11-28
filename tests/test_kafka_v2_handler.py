import sys
from types import ModuleType, SimpleNamespace

import pytest

from chask_foundation.backend import dynamic_event_types
from chask_foundation.backend.dynamic_event_types import FALLBACK_EVENT_TYPES
from chask_foundation.backend.models import OrchestrationEvent


dynamic_event_types.get_valid_event_types = lambda force_refresh=False: FALLBACK_EVENT_TYPES


class FakeOrchestrator:
    def __init__(self, evolve_event):
        self.evolve_event = evolve_event
        self.calls = []

    def call(self, name, **kwargs):
        self.calls.append((name, kwargs))
        if name == "evolve_event":
            return self.evolve_event
        return {"status_code": 200}


def _load_handler(monkeypatch, orchestrator):
    api_module = ModuleType("api")
    requests_module = ModuleType("api.orchestrator_requests")
    requests_module.orchestrator_api_manager = orchestrator
    monkeypatch.setitem(sys.modules, "api", api_module)
    monkeypatch.setitem(sys.modules, "api.orchestrator_requests", requests_module)
    sys.modules.pop("handler", None)
    import handler

    return handler


def _payload(**changes):
    payload = {
        "contract_version": 2,
        "event_id": "parent-event",
        "job_id": "parent-job",
        "assignment_id": "parent-assignment",
        "event_type": "function_call",
        "branch": "test",
        "connection_key": "connection-1",
        "organization": {"organization_id": "org-1", "organization_name": "Synthetic"},
        "source": "orchestrator",
        "target": "agent",
        "orchestration_session_uuid": "session-1",
        "function_uuid": "function-1",
        "role": "agent",
        "actor": {"user_id": "actor-1", "allowed_actions": ["reply"]},
        "allowed_actions": ["reply"],
        "approval_required": True,
        "prompt": "run",
        "extra_params": {"tool_calls": [{"id": "tool-1", "name": "email"}]},
    }
    payload.update(changes)
    return payload


def _resolved_parent():
    parent = OrchestrationEvent.model_validate(_payload())
    object.__setattr__(
        parent,
        "_job_authority_context",
        SimpleNamespace(
            scope={
                "organization_id": "org-1",
                "branch": "test",
                "function_uuid": "function-1",
                "role": "agent",
                "approval_required": True,
                "allowed_actions": ["reply"],
            }
        ),
    )
    parent = parent.model_copy(update={"access_token": "parent-scoped-token"})
    return parent


def test_parse_v2_rejects_credentials_and_accepts_flat_event(monkeypatch):
    handler = _load_handler(monkeypatch, FakeOrchestrator({}))

    assert handler.parse_event(_payload()).contract_version == 2
    with pytest.raises(ValueError, match="forbidden credentials"):
        handler.parse_event(_payload(openai_api_key="must-not-be-used"))


def test_v2_exchange_failure_does_not_fallback(monkeypatch):
    handler = _load_handler(monkeypatch, FakeOrchestrator({}))

    class FailingClient:
        def resolve(self, event, *, request_id):
            raise RuntimeError("exchange denied")

    monkeypatch.setattr(handler, "KafkaJobAuthorityClient", FailingClient)
    with pytest.raises(RuntimeError, match="exchange denied"):
        handler._resolve_event(_payload())


def test_v2_response_forwards_canonical_child_with_parent_token(monkeypatch):
    child = _payload(
        event_id="child-event",
        job_id="child-job",
        assignment_id="child-assignment",
        event_type="function_call_response",
        source="agent",
        target="orchestrator",
        prompt="done",
        extra_params={"tool_call_id": "tool-1", "tool_name": "email", "is_error": False},
    )
    orchestrator = FakeOrchestrator(
        {"status_code": 201, "uuid": "child-event", "kafka_job_event": child}
    )
    handler = _load_handler(monkeypatch, orchestrator)
    parent = _resolved_parent()

    assert handler.send_response_to_orchestrator(parent, "done") is True
    forward = next(kwargs for name, kwargs in orchestrator.calls if name == "forward_oe_to_kafka")
    assert forward["access_token"] == "parent-scoped-token"
    assert forward["orchestration_event"]["event_id"] == "child-event"
    assert forward["orchestration_event"]["job_id"] == "child-job"
    assert forward["orchestration_event"]["assignment_id"] == "child-assignment"
