import json

from gateway.config import Platform, PlatformConfig
from gateway.platforms.rokid import (
    DEFAULT_WS_URL,
    RokidAdapter,
    RokidRequest,
    build_ws_url,
    make_answer_frame,
    make_tool_call_frame,
    parse_inbound_frame,
    redact_secret,
    redact_ws_url,
)


def test_build_ws_url_preserves_existing_query_and_adds_credentials():
    url = build_ws_url(DEFAULT_WS_URL + "?foo=bar", "9400", "super-secret")
    assert "foo=bar" in url
    assert "linkCode=9400" in url
    assert "linkSecret=super-secret" in url


def test_redact_secret_and_ws_url():
    assert redact_secret("abcdef123456") == "abcd...3456"
    redacted = redact_ws_url(build_ws_url(DEFAULT_WS_URL, "9400", "abcdef123456"))
    assert "abcdef123456" not in redacted
    assert "abcd...3456" in redacted
    assert "linkCode=9400" in redacted


def test_parse_request_and_cancel_frames():
    req = parse_inbound_frame(json.dumps({
        "requestId": "req-1",
        "sessionKey": "sess-1",
        "messages": [
            {"role": "user", "type": "text", "text": "hello"},
            {"role": "user", "type": "image", "image_url": "https://example.com/a.jpg"},
        ],
    }))
    assert isinstance(req, RokidRequest)
    assert req.request_id == "req-1"
    assert req.session_key == "sess-1"
    assert req.text == "hello"
    assert req.images == ["https://example.com/a.jpg"]

    cancel = parse_inbound_frame('{"type":"cancel","requestId":"req-1"}')
    assert cancel == {"type": "cancel", "requestId": "req-1"}


def test_frame_serialization_shapes():
    chunk = make_answer_frame("req-1", "hermes", "hi")
    done = make_answer_frame("req-1", "hermes", "", done=True)
    tool = make_tool_call_frame("req-1", "hermes", {"command": "take_photo"})
    assert chunk["event"] == "message"
    assert chunk["data"]["answer_stream"] == "hi"
    assert done["event"] == "done"
    assert done["data"]["is_finish"] is True
    assert tool["data"]["type"] == "tool_call"


def test_adapter_config_parsing_and_safe_log(monkeypatch):
    monkeypatch.setenv("ROKID_SECRET_FOR_TEST", "abcdef123456")
    cfg = PlatformConfig(enabled=True, extra={
        "linkCode": "9400",
        "linkSecret": "${ROKID_SECRET_FOR_TEST}",
        "wsUrl": DEFAULT_WS_URL,
        "reconnectMaxRetries": 3,
    })
    adapter = RokidAdapter(cfg)
    assert adapter.platform == Platform.ROKID
    assert adapter.link_code == "9400"
    assert adapter.link_secret == "abcdef123456"
    assert adapter.reconnect_max_retries == 3
    safe = adapter.safe_config_for_log()
    assert safe["link_secret"] == "abcd...3456"
