import importlib.util
import sys
import types
from pathlib import Path

from chask_foundation.api.kafka_job_authority import KafkaJobAuthorityClient
from chask_foundation.backend import dynamic_event_types
from chask_foundation.backend.dynamic_event_types import FALLBACK_EVENT_TYPES


class _Response:
    def __init__(self, status_code, body):
        self.status_code = status_code
        self._body = body

    def json(self):
        return self._body


class _Session:
    def __init__(self, exchange_body, complete_body):
        self.exchange_body = exchange_body
        self.complete_body = complete_body
        self.calls = []

    def post(self, url, **kwargs):
        self.calls.append((url, kwargs))
        if url.endswith("/exchange"):
            return _Response(200, self.exchange_body)
        if url.endswith("/complete"):
            return _Response(200, self.complete_body)
        raise AssertionError(f"unexpected authority URL: {url}")


class _ApiManager:
    def __init__(self, responses):
        self.responses = list(responses)
        self.calls = []

    def call(self, name, **kwargs):
        self.calls.append((name, kwargs))
        if name == "get_orchestration_session_channels":
            return {"channels": {"email_threads": [{"uuid": "thread-1", "customer_email": "user@example.test"}]}}
        if name == "forward_oe_to_kafka":
            return {"status_code": 200}
        return self.responses.pop(0)


def _parent():
    return {
        "contract_version": 2,
        "event_id": "parent-event",
        "job_id": "parent-job",
        "assignment_id": "parent-assignment",
        "event_type": "function_call",
        "source": "orchestrator",
        "target": "email_al_usuario",
        "prompt": "send email",
        "branch": "test",
        "connection_key": "connection-1",
        "environment": "dev",
        "physical_target": "EmailAlUsuarioFn",
        "orchestration_session_uuid": "session-1",
        "function_uuid": "function-1",
        "role": "email_reply",
        "organization": {"organization_id": "org-1", "organization_name": "Synthetic"},
        "actor": {"user_id": "actor-1", "allowed_actions": ["reply"]},
        "allowed_actions": ["reply"],
        "approval_required": True,
        "extra_params": {
            "tool_calls": [
                {"id": "tool-1", "name": "EmailAlUsuarioFn", "args": {"body": "hello"}}
            ]
        },
    }


def _child(parent, event_id, job_id, assignment_id, event_type, source, target, prompt):
    child = dict(parent)
    child.update(
        {
            "event_id": event_id,
            "job_id": job_id,
            "assignment_id": assignment_id,
            "event_type": event_type,
            "source": source,
            "target": target,
            "prompt": prompt,
            "extra_params": {},
        }
    )
    return child


def _response(child, route):
    return {
        "status_code": 201,
        "uuid": child["event_id"],
        "kafka_job_event": child,
        "kafka_job_transition": {
            "event_type": route[0],
            "source": route[1],
            "target": route[2],
        },
    }


def _load_handler(monkeypatch, manager):
    api = types.ModuleType("api")
    requests = types.ModuleType("api.orchestrator_requests")
    requests.orchestrator_api_manager = manager
    monkeypatch.setitem(sys.modules, "api", api)
    monkeypatch.setitem(sys.modules, "api.orchestrator_requests", requests)
    sys.modules.pop("backend", None)
    sys.modules.pop("backend.function_logic", None)
    path = Path(__file__).resolve().parents[1] / "src/handler.py"
    spec = importlib.util.spec_from_file_location("email_to_user_composition_handler", path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def test_nested_v2_reaches_real_foundation_resolution_business_notify_and_complete(monkeypatch):
    parent = _parent()
    email_child = _child(
        parent,
        "email-child",
        "email-job",
        "email-assignment",
        "email_to_user",
        "agent_EmailToUser",
        "email",
        "Correo al usuario",
    )
    response_child = _child(
        parent,
        "response-child",
        "response-job",
        "response-assignment",
        "function_call_response",
        "agent",
        "orchestrator",
        "ok",
    )
    available_child = _child(
        parent,
        "available-child",
        "available-job",
        "available-assignment",
        "agent_available",
        "agent",
        "agent_manager",
        "",
    )
    manager = _ApiManager(
        [
            _response(email_child, ("email_to_user", "agent_EmailToUser", "email")),
            _response(response_child, ("function_call_response", "agent", "orchestrator")),
            _response(available_child, ("agent_available", "agent", "agent_manager")),
        ]
    )
    complete = {
        "contract_version": 2,
        "assignment_id": parent["assignment_id"],
        "event_id": parent["event_id"],
        "job_id": parent["job_id"],
        "status": "completed",
        "outcome": "completed",
    }
    authority = {
        "contract_version": 2,
        "event": parent,
        "credential": {"access_token": "job-token", "expires_at": "2030-01-01T00:00:00Z"},
        "actor_credential": None,
        "scope": {
            "assignment_id": parent["assignment_id"],
            "event_id": parent["event_id"],
            "job_id": parent["job_id"],
            "organization_id": "org-1",
            "worker_id": "email-worker",
            "environment": "dev",
            "branch": "test",
            "target": "email_al_usuario",
            "session_uuid": "session-1",
            "function_uuid": "function-1",
            "action": "function_call",
            "role": "email_reply",
            "physical_target": "EmailAlUsuarioFn",
            "allowed_actions": ["reply"],
            "approval_required": True,
        },
        "execution": {
            "status": "active",
            "lease_id": "lease-1",
            "lease_expires_at": "2030-01-01T00:01:00Z",
            "attempt_count": 1,
            "business_idempotency_key": "business-1",
        },
    }
    session = _Session(authority, complete)
    client = KafkaJobAuthorityClient(
        base_url="https://app.chask.it/api/v2",
        worker_credential="worker-secret",
        worker_id="email-worker",
        session=session,
    )
    handler = _load_handler(monkeypatch, manager)
    monkeypatch.setattr(dynamic_event_types, "get_valid_event_types", lambda force_refresh=False: FALLBACK_EVENT_TYPES)
    monkeypatch.setattr(handler, "KafkaJobAuthorityClient", lambda: client)
    nested = {"orchestration_event": parent}
    assert handler.parse_event(nested).event_id == parent["event_id"]
    try:
        handler.parse_event({"provider_secrets": "synthetic", **nested})
    except Exception as exc:
        assert "credential" in str(exc).lower()
    else:
        raise AssertionError("outer provider-specific credentials must be rejected")
    resolved, authority_client, is_v2 = handler._resolve_event(nested)
    assert authority_client is client
    assert is_v2 is True
    assert client.scoped_headers(resolved)["X-Chask-Kafka-Physical-Target"] == "EmailAlUsuarioFn"
    wire_event = resolved.model_dump()
    assert wire_event["environment"] == "dev"
    assert wire_event["physical_target"] == "EmailAlUsuarioFn"
    from chask_foundation.backend.models import OrchestrationEvent

    reparsed = OrchestrationEvent.model_validate(wire_event)
    assert reparsed.environment == "dev"
    assert reparsed.physical_target == "EmailAlUsuarioFn"
    reresolved = client.resolve(reparsed, request_id="roundtrip-request")
    assert reresolved.environment == "dev"
    assert client.scoped_headers(reresolved)["X-Chask-Kafka-Physical-Target"] == "EmailAlUsuarioFn"

    result = handler.FunctionBackend(resolved).process_request()
    assert result.startswith("Se ha enviado un correo")
    assert handler.send_response_to_orchestrator(resolved, result) is True
    assert handler.notify_agent_available(resolved) is True
    client.complete(resolved, outcome="completed")
    assert len([url for url, _ in session.calls if url.endswith("/exchange")]) == 2
    assert len([url for url, _ in session.calls if url.endswith("/complete")]) == 1
