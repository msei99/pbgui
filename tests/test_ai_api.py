"""Contract tests for the authenticated minimal AI chat API."""

from __future__ import annotations

from types import SimpleNamespace

import pytest
from starlette.requests import Request

import api.ai as ai_api
from api.auth import require_auth


def _request() -> Request:
    """Build a minimal request for direct page rendering."""
    return Request(
        {
            "type": "http",
            "scheme": "http",
            "server": ("testserver", 80),
            "path": "/api/ai/main_page",
            "headers": [],
            "query_string": b"",
        }
    )


def test_ai_routes_require_auth_dependency() -> None:
    """Every AI route must retain shared PBGui authentication."""
    for route in ai_api.router.routes:
        dependency_calls = {dependency.call for dependency in route.dependant.dependencies}
        assert require_auth in dependency_calls


@pytest.mark.parametrize('method,path,body', [('POST','connect',b'not-json'), ('POST','connect',b'{}'), ('DELETE','connection',b'')])
def test_claude_connection_routes_are_owner_scoped_and_no_store(tmp_path, monkeypatch, method, path, body):
    """Native login and disconnect bind the authenticated owner and preserve legacy key files."""
    import httpx
    from fastapi import FastAPI
    from unittest.mock import Mock, AsyncMock
    test_ai_routes_require_auth_dependency()
    legacy = tmp_path / ('a'*32 + '.claude-code.json')
    legacy.write_bytes(b'synthetic legacy bytes; never read by the route')
    before = {item.name: item.read_bytes() for item in tmp_path.iterdir()}
    runtime=SimpleNamespace(start_login=AsyncMock(return_value={'started':True}))
    service=SimpleNamespace(claude=runtime,disconnect_claude=AsyncMock())
    monkeypatch.setattr(ai_api, 'get_ai_chat_service', lambda:service)
    application = FastAPI()
    application.include_router(ai_api.router, prefix="/api/ai")
    async def scenario():
        """No lifespan, real sessions, secrets or external traffic are involved."""
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=application),base_url='http://fixture') as client:
            application.dependency_overrides[require_auth] = lambda: SimpleNamespace(user_id='fixture-user')
            response = await client.request(method, '/api/ai/providers/claude-code/'+path,content=body,headers={'content-type':'application/json'})
            assert response.status_code == 200
            expected_owner=ai_api.owner_key('fixture-user')
            if path=='connect':
                runtime.start_login.assert_awaited_once_with(expected_owner)
                assert response.json()=={'started':True}
            else:
                service.disconnect_claude.assert_awaited_once_with(expected_owner)
                assert response.json()=={'connected':False}
            assert response.headers['cache-control'] == 'no-store'
            def unauthenticated():
                """Keep the shared authentication dependency authoritative."""
                from fastapi import HTTPException
                raise HTTPException(status_code=401)
            application.dependency_overrides[require_auth] = unauthenticated
            assert (await client.request(method, '/api/ai/providers/claude-code/'+path,content=body)).status_code == 401
    asyncio_run(scenario())
    assert {item.name: item.read_bytes() for item in tmp_path.iterdir()} == before


def test_main_page_is_cookie_only_and_no_store() -> None:
    """The AI page must not render or inspect the HttpOnly session token."""
    class CookieOnlySession:
        """Fail if page rendering reads a session field."""

        def __getattr__(self, name):
            raise AssertionError(f"session field accessed: {name}")

    response = ai_api.main_page(_request(), CookieOnlySession())
    html = response.body.decode("utf-8")

    assert response.headers["cache-control"] == "no-store"
    assert "%%API_BASE%%" not in html
    assert "%%TOKEN%%" not in html
    assert "Authorization" not in html
    assert "PBGUI_NAV_CONFIG" in html


def test_status_returns_only_non_secret_provider_projection(monkeypatch) -> None:
    """Provider status must not expose credentials or account email."""
    class FakeService:
        """Return a safe provider projection."""

        async def status(self, owner):
            assert len(owner) == 32
            return {
                "providers": {
                    "chatgpt": {"available": True, "connected": True, "plan": "plus"},
                    "opencode-go": {"available": True, "connected": True},
                }
            }

    monkeypatch.setattr(ai_api, "get_ai_chat_service", lambda: FakeService())
    response = asyncio_run(ai_api.status(SimpleNamespace(user_id="owner")))
    payload = response.body.decode("utf-8")

    assert response.headers["cache-control"] == "no-store"
    assert "api_key" not in payload
    assert "access_token" not in payload
    assert "refresh_token" not in payload
    assert "email" not in payload


def test_chat_forwards_only_validated_fields_to_service(monkeypatch) -> None:
    """The route should pass one bounded text turn to the owner-scoped service."""
    calls = []

    class FakeService:
        """Record one route invocation."""

        async def chat(self, *args):
            calls.append(args)
            return {"conversation_id": "a" * 32, "reply": "hello"}

    monkeypatch.setattr(ai_api, "get_ai_chat_service", lambda: FakeService())
    body = ai_api.ChatRequest(
        provider="opencode-go", model="gpt-5.6-luna", message="hi", effort="high"
    )
    response = asyncio_run(ai_api.chat(body, SimpleNamespace(user_id="owner")))

    assert response.headers["cache-control"] == "no-store"
    assert json_body(response) == {"conversation_id": "a" * 32, "reply": "hello"}
    assert calls[0][1:] == ("opencode-go", "gpt-5.6-luna", "hi", None, "high")


def test_conversation_is_created_before_first_chat_turn(monkeypatch) -> None:
    """The frontend needs a cancellable owner-bound ID before provider work starts."""
    class FakeService:
        """Return a deterministic conversation ID."""

        async def create_conversation(self, owner, provider, model, effort, context, service_tier=""):
            assert service_tier == "priority"
            assert len(owner) == 32
            assert provider == "chatgpt"
            assert model == "gpt-test"
            assert effort == ""
            assert context is None
            return "b" * 32

    monkeypatch.setattr(ai_api, "get_ai_chat_service", lambda: FakeService())
    body = ai_api.ConversationCreateRequest(provider="chatgpt", model="gpt-test", service_tier="priority")
    response = asyncio_run(ai_api.create_conversation(body, SimpleNamespace(user_id="owner")))

    assert response.status_code == 201
    assert json_body(response) == {"conversation_id": "b" * 32}


def test_conversation_activity_is_owner_scoped_and_no_store(monkeypatch) -> None:
    """The progress route should delegate through the owner-bound service projection."""
    class FakeService:
        """Return one non-sensitive activity label."""

        async def conversation_activity(self, owner, conversation_id):
            assert len(owner) == 32
            assert conversation_id == "c" * 32
            return {"busy": True, "activity": "Searching documentation", "step": 2}

    monkeypatch.setattr(ai_api, "get_ai_chat_service", lambda: FakeService())
    response = asyncio_run(
        ai_api.conversation_activity("c" * 32, SimpleNamespace(user_id="owner"))
    )

    assert response.headers["cache-control"] == "no-store"
    assert json_body(response) == {
        "busy": True,
        "activity": "Searching documentation",
        "step": 2,
    }


def test_persistent_history_and_detached_turn_routes_are_owner_scoped(monkeypatch) -> None:
    """History snapshots and detached turns should delegate only with the opaque owner key."""
    class FakeService:
        """Record persistent conversation route calls."""

        async def list_conversations(self, owner):
            assert len(owner) == 32
            return [{"conversation_id": "a" * 32, "title": "History"}]

        async def get_conversation(self, owner, conversation_id):
            assert len(owner) == 32 and conversation_id == "a" * 32
            return {"conversation_id": conversation_id, "messages": []}

        async def start_turn(self, owner, conversation_id, message, context, effort, model, provider, internal=False, jev_preview_id=None, service_tier=None):
            assert service_tier == "default"
            assert len(owner) == 32 and conversation_id == "a" * 32 and message == "Hello"
            assert context is None
            assert effort is None
            assert model is None
            assert provider is None
            assert internal is False and jev_preview_id is None
            return {"conversation_id": conversation_id, "turn_id": "b" * 32, "status": "queued"}

        async def record_local_action(self, owner, conversation_id, message, context):
            assert len(owner) == 32 and conversation_id == "a" * 32
            assert message == "Close log" and context is None
            return {"conversation_id": conversation_id, "messages": [{"role": "assistant", "content": "completed"}]}

        async def acknowledge_ui_action(self, owner, conversation_id, action_id):
            assert len(owner) == 32
            assert conversation_id == "a" * 32
            assert action_id == "c" * 32

    monkeypatch.setattr(ai_api, "get_ai_chat_service", lambda: FakeService())
    session = SimpleNamespace(user_id="owner")

    listed = asyncio_run(ai_api.list_conversations(session))
    detail = asyncio_run(ai_api.get_conversation("a" * 32, session))
    started = asyncio_run(ai_api.start_turn("a" * 32, ai_api.TurnCreateRequest(message="Hello", service_tier="default"), session))
    local = asyncio_run(
        ai_api.record_local_action(
            "a" * 32, ai_api.LocalActionRequest(message="Close log"), session
        )
    )
    acknowledged = asyncio_run(ai_api.acknowledge_ui_action("a" * 32, "c" * 32, session))

    assert json_body(listed)["conversations"][0]["title"] == "History"
    assert json_body(detail)["messages"] == []
    assert started.status_code == 202
    assert json_body(started)["status"] == "queued"
    assert json_body(local)["messages"][0]["content"] == "completed"
    assert json_body(acknowledged) == {"status": "acknowledged"}


def test_jev_preview_routes_are_owner_scoped_and_no_store(monkeypatch) -> None:
    """Preview and discard route only delegate with the authenticated owner."""
    class FakeService:
        """Record the explicit preview lifecycle."""

        async def preview_jev_transfer(self, owner, conversation_id, message, model, provider):
            assert len(owner) == 32 and conversation_id == "a" * 32
            assert message == "request" and model == "typesafe/jev-1.13"
            return {"preview_id": "b" * 32, "payload": {"state": "request"}}

        async def discard_jev_preview(self, owner, conversation_id, preview_id):
            assert len(owner) == 32 and conversation_id == "a" * 32
            assert preview_id == "b" * 32

    monkeypatch.setattr(ai_api, "get_ai_chat_service", lambda: FakeService())
    session = SimpleNamespace(user_id="owner")
    preview = asyncio_run(ai_api.preview_jev_transfer(
        "a" * 32, ai_api.JevPreviewRequest(message="request", provider="openrouter", model="typesafe/jev-1.13"), session,
    ))
    discarded = asyncio_run(ai_api.discard_jev_preview("a" * 32, "b" * 32, session))
    assert preview.headers["cache-control"] == "no-store"
    assert json_body(preview)["preview_id"] == "b" * 32
    assert json_body(discarded) == {"discarded": True}


def test_model_health_refresh_is_owner_scoped_and_async(monkeypatch) -> None:
    """Manual model health refresh should queue work without exposing credentials."""
    class FakeService:
        """Record one owner refresh request."""

        async def request_model_health_refresh(self, owner):
            assert len(owner) == 32

    monkeypatch.setattr(ai_api, "get_ai_chat_service", lambda: FakeService())
    response = asyncio_run(ai_api.refresh_model_health(SimpleNamespace(user_id="owner")))

    assert response.status_code == 202
    assert json_body(response) == {"status": "queued"}


def test_opencode_go_subscription_redirect_uses_public_referral_link() -> None:
    """The provider setup CTA should use the configured referral without exposing credentials."""
    response = ai_api.open_opencode_go_subscription(SimpleNamespace(user_id="owner"))

    assert response.status_code == 307
    assert response.headers["location"] == "https://opencode.ai/go?ref=XPFTXPFZVF"
    assert response.headers["cache-control"] == "no-store"


def test_ai_preferences_are_owner_scoped_merged_and_no_store(monkeypatch) -> None:
    """Drawer width, open state, and pin mode should use authenticated persistence."""
    class FakeService:
        """Return and record one drawer width."""

        def get_preferences(self, owner):
            assert len(owner) == 32
            return {"drawer_width": 540, "drawer_open": True, "drawer_pinned": False}

        def save_preferences(self, owner, width, drawer_open, drawer_pinned, jev_max_cost_usd):
            assert len(owner) == 32 and width == 620 and drawer_open is False
            assert drawer_pinned is True and jev_max_cost_usd is None
            return {
                "drawer_width": width,
                "drawer_open": drawer_open,
                "drawer_pinned": drawer_pinned,
            }

    monkeypatch.setattr(ai_api, "get_ai_chat_service", lambda: FakeService())
    session = SimpleNamespace(user_id="owner")
    loaded = asyncio_run(ai_api.get_preferences(session))
    saved = asyncio_run(
        ai_api.save_preferences(
            ai_api.AIPreferencesRequest(
                drawer_width=620,
                drawer_open=False,
                drawer_pinned=True,
            ),
            session,
        )
    )

    assert loaded.headers["cache-control"] == "no-store"
    assert json_body(loaded) == {
        "drawer_width": 540,
        "drawer_open": True,
        "drawer_pinned": False,
    }
    assert json_body(saved) == {
        "drawer_width": 620,
        "drawer_open": False,
        "drawer_pinned": True,
    }


def test_rewind_route_is_owner_scoped_and_restores_prompt(monkeypatch) -> None:
    """Rewind should delegate one validated message index to the owner-bound service."""
    class FakeService:
        async def rewind_conversation(self, owner, conversation_id, message_index):
            assert len(owner) == 32 and conversation_id == "a" * 32 and message_index == 2
            return {"conversation_id": conversation_id, "messages": [], "restored_prompt": "retry"}

    monkeypatch.setattr(ai_api, "get_ai_chat_service", lambda: FakeService())
    response = asyncio_run(
        ai_api.rewind_conversation(
            "a" * 32,
            ai_api.ConversationRewindRequest(message_index=2),
            SimpleNamespace(user_id="owner"),
        )
    )

    assert json_body(response)["restored_prompt"] == "retry"


def test_browser_login_returns_only_the_authorization_url(monkeypatch) -> None:
    """Browser OAuth should expose no access or refresh token to the page."""
    class FakeService:
        """Return one safe OAuth URL."""

        async def start_codex_browser_login(self, owner):
            assert len(owner) == 32
            return {"auth_url": "https://auth.openai.com/test"}

    monkeypatch.setattr(ai_api, "get_ai_chat_service", lambda: FakeService())
    response = asyncio_run(ai_api.start_chatgpt_browser_login(SimpleNamespace(user_id="owner")))

    assert json_body(response) == {"auth_url": "https://auth.openai.com/test"}
    assert "token" not in response.body.decode("utf-8")


def test_proposal_approval_is_owner_scoped_and_no_store(monkeypatch) -> None:
    """The approval route should delegate only through the owner-bound capability service."""
    class FakeCapabilities:
        """Record one approval request."""

        async def approve(self, owner, proposal_id, payload_digest, conversation_id):
            assert len(owner) == 32
            assert proposal_id == "a" * 32
            assert payload_digest == "sha256:" + "b" * 64
            assert conversation_id == "c" * 32
            return {"status": "executed", "action": "save"}

    class FakeChat:
        """Record the hidden API-owned continuation turn."""

        async def start_turn(self, owner, conversation_id, message, context, effort, model, provider, internal):
            assert len(owner) == 32
            assert conversation_id == "c" * 32
            assert "approved PBGui action completed" in message
            assert context is None and effort is None and model is None and provider is None
            assert internal is True
            return {"conversation_id": conversation_id, "turn_id": "d" * 32, "status": "queued"}

    monkeypatch.setattr(ai_api, "get_ai_capability_service", lambda: FakeCapabilities())
    monkeypatch.setattr(ai_api, "get_ai_chat_service", lambda: FakeChat())
    response = asyncio_run(
        ai_api.approve_proposal(
            "a" * 32,
            ai_api.ProposalDecisionRequest(
                payload_digest="sha256:" + "b" * 64,
                conversation_id="c" * 32,
            ),
            SimpleNamespace(user_id="owner"),
        )
    )

    assert response.headers["cache-control"] == "no-store"
    assert json_body(response) == {
        "status": "executed",
        "action": "save",
        "continuation": {"conversation_id": "c" * 32, "turn_id": "d" * 32, "status": "queued"},
    }


def test_python_approval_persists_and_forwards_bounded_analysis_output(monkeypatch) -> None:
    """Approved Python output must reach durable chat history and the hidden summary turn."""
    result = {
        "proposal_id": "a" * 32,
        "status": "executed",
        "action": "python_analysis",
        "analysis_status": "completed",
        "exit_code": 0,
        "output": {"format": "json", "value": {"winner": "candidate-1"}},
    }
    captured = {}

    class FakeCapabilities:
        async def approve(self, *args):
            return result

    class FakeChat:
        async def record_approved_action_result(self, owner, conversation_id, approved):
            captured["recorded"] = (owner, conversation_id, approved)
            return {
                "analysis_status": "completed",
                "exit_code": 0,
                "output": approved["output"],
            }

        async def start_turn(self, owner, conversation_id, message, *args):
            captured["message"] = message
            return {"conversation_id": conversation_id, "turn_id": "d" * 32, "status": "queued"}

    monkeypatch.setattr(ai_api, "get_ai_capability_service", lambda: FakeCapabilities())
    monkeypatch.setattr(ai_api, "get_ai_chat_service", lambda: FakeChat())
    response = asyncio_run(ai_api.approve_proposal(
        "a" * 32,
        ai_api.ProposalDecisionRequest(
            payload_digest="sha256:" + "b" * 64,
            conversation_id="c" * 32,
        ),
        SimpleNamespace(user_id="owner"),
    ))

    assert captured["recorded"][1:] == ("c" * 32, result)
    assert '"winner":"candidate-1"' in captured["message"]
    assert "without calling Jev again" not in captured["message"]
    assert "without creating another proposal" not in captured["message"]
    assert json_body(response)["continuation"]["status"] == "queued"

    class FailingRecordChat(FakeChat):
        async def record_approved_action_result(self, owner, conversation_id, approved):
            raise RuntimeError("persistence unavailable")

    monkeypatch.setattr(ai_api, "get_ai_chat_service", lambda: FailingRecordChat())
    monkeypatch.setattr(ai_api, "_log", lambda *args, **kwargs: None)
    retry_safe_response = asyncio_run(ai_api.approve_proposal(
        "a" * 32,
        ai_api.ProposalDecisionRequest(
            payload_digest="sha256:" + "b" * 64,
            conversation_id="c" * 32,
        ),
        SimpleNamespace(user_id="owner"),
    ))

    assert json_body(retry_safe_response)["status"] == "executed"
    assert json_body(retry_safe_response)["continuation"]["status"] == "queued"


def test_provider_errors_are_generic_for_unexpected_failures(monkeypatch) -> None:
    """Unexpected provider details must not be returned to the browser."""
    class FailingService:
        """Raise an internal exception without network access."""

        async def status(self, owner):
            raise RuntimeError("secret provider body")

    monkeypatch.setattr(ai_api, "get_ai_chat_service", lambda: FailingService())
    monkeypatch.setattr(ai_api, "_log", lambda *args, **kwargs: None)

    with pytest.raises(ai_api.HTTPException) as exc_info:
        asyncio_run(ai_api.status(SimpleNamespace(user_id="owner")))

    assert exc_info.value.status_code == 500
    assert exc_info.value.detail == "AI provider operation failed"
    assert exc_info.value.headers["Cache-Control"] == "no-store"


def test_capability_registry_and_action_history_are_owner_safe_and_no_store(monkeypatch) -> None:
    """Discovery is public-to-auth while history remains bound to the authenticated owner."""
    class FakeCapabilities:
        """Return path-free discovery and owner audit projections."""

        def capability_registry(self, owner):
            assert len(owner) == 32
            return {"effect_classes": ["read", "write"], "virtual_resources": ["pbgui://draft/{id}"]}

        async def list_action_history(self, owner, limit):
            assert len(owner) == 32
            assert limit == 7
            return [{"proposal_id": "a" * 32, "status": "executed"}]

    monkeypatch.setattr(ai_api, "get_ai_capability_service", lambda: FakeCapabilities())
    session = SimpleNamespace(user_id="owner")

    registry = asyncio_run(ai_api.capability_registry(session))
    history = asyncio_run(ai_api.action_history(7, session))

    assert registry.headers["cache-control"] == "no-store"
    assert json_body(registry)["effect_classes"] == ["read", "write"]
    assert history.headers["cache-control"] == "no-store"
    assert json_body(history)["actions"][0]["status"] == "executed"


def asyncio_run(awaitable):
    """Run one async route directly for a focused unit test."""
    import asyncio

    return asyncio.run(awaitable)


def json_body(response):
    """Decode one JSON response body."""
    import json

    return json.loads(response.body)


def test_approved_jev_result_is_forwarded_to_original_chat(monkeypatch) -> None:
    """The normal assistant receives Jev's approved decision for explanation."""
    class FakeCapabilities:
        """Return one completed Jev decision."""

        async def approve(self, owner, proposal_id, payload_digest, conversation_id):
            """Approve the owner-bound analysis."""
            return {"proposal_id": proposal_id, "status": "executed", "action": "jev_analysis",
                    "name": "Jev analysis", "jev_result": "Jev chose candidate A"}

    class FakeChat:
        """Capture the hidden continuation message."""

        async def start_turn(self, owner, conversation_id, message, *args):
            """Require the Jev result without a second Jev invocation."""
            assert "Jev chose candidate A" in message
            assert "without calling Jev again" in message
            return {"status": "queued"}

    monkeypatch.setattr(ai_api, "get_ai_capability_service", lambda: FakeCapabilities())
    monkeypatch.setattr(ai_api, "get_ai_chat_service", lambda: FakeChat())
    response = asyncio_run(ai_api.approve_proposal(
        "a" * 32,
        ai_api.ProposalDecisionRequest(payload_digest="sha256:" + "b" * 64,
                                       conversation_id="c" * 32),
        SimpleNamespace(user_id="owner"),
    ))
    assert json_body(response)["continuation"]["status"] == "queued"


@pytest.mark.parametrize('version', ['v8', 'v9'])
def test_approved_vast_job_identity_reaches_original_chat(monkeypatch, version):
    """Forward exact cloud identities for follow-up reads without leaking provider payloads."""
    receipt = dict(status='executed', action='run_vast_optimizer', name='owned_config',
                   version=version, job_id='1' * 32, worker_id='2' * 32,
                   worker_status='provisioning', rental_state='active', execution='cloud',
                   ai_loop=False, provider_response={'credential': 'must-not-be-forwarded'})
    class FakeCapabilities:
        """Represent only an already completed user approval."""
        async def approve(self, *args):
            """No queue publication, rental or network request is performed."""
            return dict(receipt)
    class FakeChat:
        """Inspect the internal continuation delivered to the same conversation."""
        async def start_turn(self, owner, conversation_id, message, *args):
            """Require usable job identity and read-only follow-up guidance."""
            import json
            assert conversation_id == 'c' * 32
            data = json.loads(message.split('Approved action result:\n', 1)[1])
            for key in ('version', 'job_id', 'worker_id', 'worker_status', 'rental_state', 'execution', 'ai_loop'):
                assert data[key] == receipt[key]
            assert 'get_vast_optimizer_job' in message
            assert 'Do not create or start another job' in message
            assert 'must-not-be-forwarded' not in message and 'provider_response' not in data
            assert args[-1] is True
            return {'status': 'queued'}
    monkeypatch.setattr(ai_api, 'get_ai_capability_service', lambda: FakeCapabilities())
    monkeypatch.setattr(ai_api, 'get_ai_chat_service', lambda: FakeChat())
    response = asyncio_run(ai_api.approve_proposal('a' * 32, ai_api.ProposalDecisionRequest(
        payload_digest='sha256:' + 'b' * 64, conversation_id='c' * 32), SimpleNamespace(user_id='owner')))
    assert json_body(response)['continuation']['status'] == 'queued'


def test_page_action_ack_passes_current_context(monkeypatch):
    """The authenticated acknowledgement route forwards newly collected page controls."""
    class FakeService:
        """No real conversation, provider or runtime data is touched."""
        async def acknowledge_ui_action(self, owner, conversation_id, action_id, context=None):
            """Verify the latest Queue section crosses the API boundary."""
            assert len(owner) == 32 and conversation_id == 'a' * 32 and action_id == 'c' * 32
            assert context == {'page_key': 'v8_optimize', 'section': 'loops-queue'}
    monkeypatch.setattr(ai_api, 'get_ai_chat_service', lambda: FakeService())
    body = ai_api.UIActionAcknowledgement(context={'page_key': 'v8_optimize', 'section': 'loops-queue'})
    response = asyncio_run(ai_api.acknowledge_ui_action('a' * 32, 'c' * 32, SimpleNamespace(user_id='owner'), body))
    assert json_body(response) == {'status': 'acknowledged'}


def test_approved_github_issue_url_is_forwarded_to_original_chat(monkeypatch) -> None:
    """The assistant sees the actual completed issue URL and publication receipt."""
    class FakeCapabilities:
        """Return one completed, already published issue."""
        async def approve(self, owner, proposal_id, payload_digest, conversation_id):
            """Represent the trusted approval result without making any external request."""
            return {'status':'executed','action':'publish_github_issue','publication_status':'published',
                    'issue_url':'https://github.com/msei99/pbgui/issues/123','review_id':'d'*32}
    class FakeChat:
        """Capture the continuation data delivered to the original model."""
        async def start_turn(self, owner, conversation_id, message, *args):
            """Require the published issue evidence rather than an inferred success."""
            assert 'https://github.com/msei99/pbgui/issues/123' in message
            assert '"review_id":"'+('d'*32)+'"' in message
            assert '"publication_status":"published"' in message
            return {'status':'queued'}
    monkeypatch.setattr(ai_api,'get_ai_capability_service',lambda:FakeCapabilities())
    monkeypatch.setattr(ai_api,'get_ai_chat_service',lambda:FakeChat())
    response=asyncio_run(ai_api.approve_proposal('a'*32,ai_api.ProposalDecisionRequest(
        payload_digest='sha256:'+'b'*64,conversation_id='c'*32),SimpleNamespace(user_id='owner')))
    assert json_body(response)['continuation']['status']=='queued'


def test_training_baseline_continuation(monkeypatch):
    """Forward only the approved suite identity and bounded follow-up instructions."""
    from unittest.mock import AsyncMock
    receipt = dict(status='executed', action='queue_backtests', version='v9', kind='training_baseline',
                   proposal_id='a' * 32, queued_count=1, private_path='never-forward')
    chat = AsyncMock()
    chat.start_turn.return_value = {'status': 'queued'}
    monkeypatch.setattr(ai_api, 'get_ai_chat_service', lambda: chat)
    monkeypatch.setattr(ai_api, 'get_ai_capability_service',
                        lambda: SimpleNamespace(approve=AsyncMock(return_value=receipt)))
    asyncio_run(ai_api.approve_proposal('a' * 32, ai_api.ProposalDecisionRequest(
        payload_digest='sha256:' + 'b' * 64, conversation_id='c' * 32), SimpleNamespace(user_id='owner')))
    message = chat.start_turn.await_args.args[2]
    assert 'get_pb9_training_baseline' in message and 'a' * 32 in message
    assert 'never-forward' not in message and 'Do not start other jobs' in message


def test_pb9_queue_continuation_contains_exact_startable_job(monkeypatch):
    """Approval forwards the UUID needed by the reviewed start tool, without config paths."""
    from unittest.mock import AsyncMock
    from uuid import uuid4
    job = str(uuid4())
    receipt = dict(status='executed', action='queue_backtests', version='v9', kind='result_rerun',
                   proposal_id='a' * 32, queued_count=1,
                   queued=[dict(filename=job, config_snapshot='/private/config.json')])
    chat = AsyncMock()
    chat.watch_jobs.return_value = True
    chat.start_turn.return_value = {'status': 'queued'}
    monkeypatch.setattr(ai_api, 'get_ai_chat_service', lambda: chat)
    monkeypatch.setattr(ai_api, 'get_ai_capability_service',
                        lambda: SimpleNamespace(approve=AsyncMock(return_value=receipt)))
    asyncio_run(ai_api.approve_proposal('a' * 32, ai_api.ProposalDecisionRequest(
        payload_digest='sha256:' + 'b' * 64, conversation_id='c' * 32), SimpleNamespace(user_id='owner')))
    message = chat.start_turn.await_args.args[2]
    assert job in message and 'filename' in message
    assert '/private' not in message and 'config_snapshot' not in message


def test_confirmed_migration_winner_is_bound_to_current_report(monkeypatch):
    """Only a matching, confirmed offer from the owner's visible chat reaches the writer."""
    import asyncio
    from unittest.mock import AsyncMock
    from fastapi import HTTPException

    offer = dict(proposal_id='a'*32, winner='test_winner')
    chat = SimpleNamespace(get_conversation=AsyncMock(return_value={'migration_chart':{'run_offer':offer}}))
    caps = SimpleNamespace(_owned_proposal=AsyncMock(return_value=object()),
                           _to_thread_uncancellable=AsyncMock(return_value={'disabled_run':'test'}))
    monkeypatch.setattr(ai_api,'get_ai_chat_service',lambda:chat)
    monkeypatch.setattr(ai_api,'get_ai_capability_service',lambda:caps)
    session = SimpleNamespace(user_id='test-owner')
    conversation = 'b'*32
    for changes, status in [({'confirmed':False},422),({'winner':'other'},409),({'proposal_id':'c'*32},409)]:
        body = ai_api.WinnerRunRequest(**(offer | {'confirmed':True} | changes))
        with pytest.raises(HTTPException) as error:
            asyncio.run(ai_api.migration_run(conversation,body,session))
        assert error.value.status_code == status
    caps._to_thread_uncancellable.assert_not_called()
    response = asyncio.run(ai_api.migration_run(conversation,ai_api.WinnerRunRequest(**offer,confirmed=True),session))
    caps._owned_proposal.assert_awaited_once_with(ai_api._owner(session),offer['proposal_id'])
    assert response.headers['cache-control'] == 'no-store'
    caps._to_thread_uncancellable.assert_awaited_once()
