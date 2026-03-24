# recall-audio-processing

Recall.ai orchestration service in Go:

- Creates meeting bots via Recall REST API
- Accepts realtime events over a Recall-initiated WebSocket connection
- Handles lifecycle webhooks (`bot.call_ended`, `bot.done`, `bot.fatal`, etc.)

## Project Structure

```
cmd/server/         — Main entry point (graceful shutdown, structured logging)
internal/
  api/              — Route registration and transport wiring
  config/           — Environment-based configuration (config.Load)
  dto/              — API + event DTOs
  middleware/       — Auth (API key), structured logger, error handler
  recall/           — HTTP + WebSocket handlers
  services/         — RecallService: create bot + event processing
tests/
  unit/             — Unit tests (middleware + handler behavior)
  integration/      — Integration tests (full Fiber app + mock Recall API)
```

## Configuration

Copy `.env.example` to `.env` and fill in the required values:

| Variable | Required | Default | Description |
|---|---|---|---|
| `API_KEY` | yes | — | Secret key clients must send on `/v1/*` |
| `RECALL_API_KEY` | yes | — | Recall API token |
| `RECALL_PUBLIC_WS_URL` | yes | — | Public websocket URL Recall should connect to |
| `RECALL_API_BASE_URL` | no | `https://api.recall.ai/api/v1` | Recall REST API base URL |
| `RECALL_AUTH_SCHEME` | no | `Token` | Authorization scheme for Recall API |
| `RECALL_REQUEST_TIMEOUT` | no | `15s` | Timeout for Recall API calls |
| `RECALL_REALTIME_EVENTS` | no | predefined list | Default events subscribed at bot creation |
| `RECALL_WS_INGEST_TOKEN` | no | empty | Optional token required on websocket ingest endpoint |
| `RECALL_WEBHOOK_SECRET` | no | empty | Optional lifecycle webhook secret |
| `NATS_ENABLED` | no | `true` | Enable JetStream publishing for inbound binary audio chunks |
| `NATS_URL` | no | `nats://localhost:4222` | NATS server URL |
| `NATS_STREAM_NAME` | no | `AUDIO_EVENTS` | JetStream stream name used for audio events |
| `NATS_SUBJECT_PREFIX` | no | `audio.chunk` | Subject prefix; chunks publish to `<prefix>.<session>` |
| `NATS_CONNECT_TIMEOUT` | no | `2s` | Timeout when initializing NATS connection/stream |
| `NATS_PUBLISH_TIMEOUT` | no | `3s` | Timeout for each JetStream publish call |
| `PORT` | no | `8080` | HTTP listen port |
| `API_KEY_HEADER` | no | `X-API-Key` | Header name for the API key |

## Running

```bash
# Local
cp .env.example .env   # fill in secrets
go run ./cmd/server

# Docker
docker compose up --build
```

## API

### `POST /v1/bots`

Requires `X-API-Key` header.

**Request:**

```bash
curl --request POST \
  --url https://us-west-2.recall.ai/api/v1/bot \
  --header 'Authorization: YOUR_RECALL_API_KEY' \
  --header 'accept: application/json' \
  --header 'content-type: application/json' \
  --data '{
    "meeting_url": "https://zoom.us/j/YOUR_MEETING_ID",
    "bot_name": "Audio-Streamer-Bot",
    "recording_config": {
      "audio_mixed_raw": {},
      "realtime_endpoints": [
        {
          "url": "wss://your-websocket-server.com/audio",
          "events": ["audio_mixed_raw.data"]
        }
      ]
    }
  }'
```

`events` is optional. If omitted, service default events are used from `RECALL_REALTIME_EVENTS`.

**Response:** `201 Created` with `bot_id` and raw Recall API response.

### `GET /ws/meeting-stream`

Realtime ingest endpoint that Recall connects to (WebSocket upgrade).

- Receives multiple event types over one stream (`audio_mixed_raw.data`, `transcript.data`, participant events)
- The service inspects the `event` field for text frames and handles binary frames as audio data
- Each binary audio frame is published to NATS JetStream subject `audio.chunk.<session_id>` (stream `AUDIO_EVENTS` by default)
- Optional `?token=` validation via `RECALL_WS_INGEST_TOKEN`

### `POST /webhooks/recall/lifecycle`

Receives lifecycle events such as:

- `bot.call_ended`
- `bot.in_waiting_room`
- `bot.done`
- `bot.fatal`

Optional header validation: `X-Recall-Webhook-Secret` when `RECALL_WEBHOOK_SECRET` is set.

### `GET /health`

Returns `{"status":"ok"}` — no auth required.

## Testing

```bash
RECALL_API_KEY=test API_KEY=test RECALL_PUBLIC_WS_URL=wss://test.ngrok.app/ws/meeting-stream go test ./...
```

