import json

import httpx
import pytest

import mdm_neon as m


@pytest.fixture(autouse=True)
def env(monkeypatch):
    monkeypatch.setenv("NEON_AI_GATEWAY_TOKEN", "test-token")
    monkeypatch.setenv("NEON_AI_GATEWAY_BASE_URL", "https://gw.example.test/")
    monkeypatch.setenv("NEON_AI_MODEL", "some/model")


def client_for(handler):
    return httpx.Client(transport=httpx.MockTransport(handler))


def reply(content, status=200, model="some/model"):
    def handler(request):
        return httpx.Response(
            status, json={"model": model, "choices": [{"message": {"content": content}}]}
        )

    return handler


GOOD = json.dumps({"verdict": "disinformation", "confidence": 0.8, "rationale": "x",
                   "signals": {"intent_to_deceive": True}})


def test_request_shape():
    seen = {}

    def handler(request):
        seen["url"] = str(request.url)
        seen["auth"] = request.headers["authorization"]
        seen["body"] = json.loads(request.content)
        return reply("{}")(request)

    m.chat([{"role": "user", "content": "hi"}], json_mode=True, client=client_for(handler))
    assert seen["url"] == "https://gw.example.test/v1/chat/completions"
    assert seen["auth"] == "Bearer test-token"
    assert seen["body"]["response_format"] == {"type": "json_object"}
    assert seen["body"]["temperature"] == 0


def test_classify_ok():
    r = m.classify(source="s", title="t", body="b", as_of="2026-01-01T00:00:00+00:00",
                   client=client_for(reply(GOOD)))
    assert r["verdict"] == "disinformation" and r["parsed_ok"] is True
    assert r["signals"]["intent_to_deceive"] is True
    assert r["model_digest"] == "neon:some/model"


@pytest.mark.parametrize("bad", ["not json", '{"verdict": "bogus", "confidence": 2, "rationale": "x"}', "[]"])
def test_classify_malformed_becomes_unverified(bad):
    r = m.classify(source="s", title="t", body="b", as_of="x", client=client_for(reply(bad)))
    assert r["verdict"] == "unverified" and r["confidence"] == 0.0 and r["parsed_ok"] is False


def test_http_error():
    with pytest.raises(m.GatewayError, match="HTTP 403"):
        m.chat([], client=client_for(reply("no", status=403)))


def test_missing_config(monkeypatch):
    monkeypatch.delenv("NEON_AI_GATEWAY_TOKEN")
    assert m.is_configured() is False
    with pytest.raises(m.GatewayError, match="NEON_AI_GATEWAY_TOKEN"):
        m.chat([])


def test_prompt_treats_item_as_untrusted():
    assert "untrusted" in m.MDM_SYSTEM
