# Rokid RCS Gateway Platform

Hermes can run as a Rokid RCS / OpenClaw Gateway-compatible WebSocket client via the `rokid` gateway platform.

## Config

Add this to `~/.hermes/config.yaml`:

```yaml
platforms:
  rokid:
    enabled: true
    extra:
      wsUrl: wss://rcs.rokid.com/claw/ws/link
      linkCode: ${ROKID_LINK_CODE}
      linkSecret: ${ROKID_LINK_SECRET}
      agentId: hermes
      reconnectMaxRetries: 0      # 0 = retry forever
      reconnectBaseDelayMs: 1000
      reconnectMaxDelayMs: 30000
```

Put secrets in `~/.hermes/.env`:

```bash
ROKID_LINK_CODE=9400
ROKID_LINK_SECRET=replace-with-real-secret
ROKID_ALLOW_ALL_USERS=true
```

Never commit or log the real `linkSecret`; Hermes redacts it in adapter logs.

## Protocol mapping

Inbound Rokid frames are compatible with `rokid-openclaw-gateway-compatible`:

```json
{
  "requestId": "req-1",
  "sessionKey": "optional-session",
  "messages": [{"role": "user", "type": "text", "text": "你好"}]
}
```

Hermes replies with an answer chunk followed by a done frame:

```json
{"event":"message","data":{"role":"agent","message_id":"req-1","agent_id":"hermes","answer_stream":"...","is_finish":false,"type":"answer"}}
{"event":"done","data":{"role":"agent","message_id":"req-1","agent_id":"hermes","answer_stream":"","is_finish":true,"type":"answer"}}
```

Cancel frames (`{"type":"cancel","requestId":"req-1"}`) are translated into a gateway `/stop` event for the matching session.

## Current scope

Implemented MVP:

- Hermes-native gateway adapter (`gateway.platforms.rokid.RokidAdapter`)
- RCS WebSocket URL construction and secret redaction
- async WebSocket client with reconnect/backoff
- inbound text/image request parsing
- non-streaming Hermes response delivery as Rokid answer/done frames
- extension method for device tool-call frames

TODO for a later iteration:

- bind Rokid device commands (`take_photo`, `take_navigation`, `control_calendar`, `notify_agent_off`) as contextual Hermes tools that know the active Rokid request id;
- true token-level streaming if/when the gateway exposes platform streaming callbacks.
