# ws_feed

A WebSocket live-data feed service written in Elixir, backed by **Redis Streams**.

Clients connect over WebSocket and subscribe to named Redis stream keys. The
server tails each active stream with `XREAD BLOCK` and pushes new entries to
all subscribed clients in real time.

```
Redis Stream ──► StreamConsumer (XREAD loop) ──► Registry.dispatch ──► WsHandler ──► Client
```

---

## Architecture

```
WsFeed.Application
└── Supervisor (one_for_one)
    ├── Registry  WsFeed.PubSubRegistry   (duplicate) — subscriber dispatch
    ├── Registry  WsFeed.ConsumerRegistry (unique)    — consumer pid lookup
    ├── WsFeed.ConsumerSupervisor         (DynamicSupervisor)
    │   └── WsFeed.StreamConsumer         (one per stream key, on demand)
    └── Cowboy HTTP/WebSocket server
          ├── GET /ws      → WsFeed.WsHandler
          └── GET /health  → WsFeed.HealthHandler
```

**Key design decisions:**

| Concern | Solution |
|---|---|
| One consumer per stream | `DynamicSupervisor` + `Registry` (unique) |
| Fan-out to N subscribers | `Registry` in `:duplicate` mode + `dispatch/3` |
| Backpressure-free reads | `XREAD BLOCK <ms>` in a dedicated Redix connection |
| Auto-cleanup | Consumer stopped when last subscriber disconnects |
| Crash isolation | Each consumer is its own supervised GenServer |

---

## Prerequisites

- Elixir ≥ 1.15 / Erlang/OTP ≥ 26
- Redis ≥ 5.0 (Streams support)

---

## Getting started

```bash
# 1. Fetch dependencies
mix deps.get

# 2. Start Redis (Docker example)
docker run -d -p 6379:6379 redis:7

# 3. Start the service
mix run --no-halt
# Listening on port 4000
# ws://localhost:4000/ws
# http://localhost:4000/health
```

### Environment variables

| Variable | Default | Description |
|---|---|---|
| `PORT` | `4000` | HTTP/WebSocket listen port |
| `REDIS_HOST` | `localhost` | Redis host |
| `REDIS_PORT` | `6379` | Redis port |
| `REDIS_PASSWORD` | _(none)_ | Redis password |
| `REDIS_DB` | `0` | Redis database index |

---

## WebSocket protocol

Connect to `ws://host:port/ws`.

### Client → Server (JSON)

#### Subscribe to a stream
```json
{"action": "subscribe", "stream": "prices:BTC"}
```

#### Unsubscribe from a stream
```json
{"action": "unsubscribe", "stream": "prices:BTC"}
```

#### Ping (keepalive)
```json
{"action": "ping"}
```

### Server → Client (JSON)

#### Acknowledgement
```json
{"type": "ack", "action": "subscribe", "stream": "prices:BTC"}
{"type": "ack", "action": "unsubscribe", "stream": "prices:BTC"}
{"type": "pong"}
```

#### Stream event
```json
{
  "type":   "event",
  "stream": "prices:BTC",
  "id":     "1700000000000-0",
  "fields": {"price": "42000", "volume": "1.5"}
}
```

#### Error
```json
{"type": "error", "message": "unknown action"}
```

---

## Publishing events

Use any Redis client. Example with `redis-cli`:

```bash
# Publish a single event
redis-cli XADD prices:BTC '*' price 42000 volume 1.5

# Simulate a continuous feed
while true; do
  redis-cli XADD metrics:cpu '*' usage $((RANDOM % 100)) host web-01
  sleep 0.5
done
```

---

## Try it with `websocat`

```bash
# Install: https://github.com/vi/websocat
websocat ws://localhost:4000/ws

# Then type:
{"action":"subscribe","stream":"prices:BTC"}
# ← {"type":"ack","action":"subscribe","stream":"prices:BTC"}

# In another terminal:
redis-cli XADD prices:BTC '*' price 42500 volume 0.8

# Back in websocat:
# ← {"type":"event","stream":"prices:BTC","id":"...","fields":{"price":"42500","volume":"0.8"}}
```

---

## Running tests

```bash
mix test
```

Integration tests (require a live Redis) are tagged `:integration`:

```bash
mix test --include integration
```

---

## Project structure

```
ws_feed/
├── config/
│   ├── config.exs          # shared + env import
│   ├── dev.exs
│   ├── prod.exs
│   └── test.exs
├── lib/
│   └── ws_feed/
│       ├── application.ex           # OTP Application + supervisor tree
│       ├── router.ex                # Cowboy routing table
│       ├── health_handler.ex        # GET /health
│       ├── ws_handler.ex            # WebSocket handler (subscribe/unsubscribe/events)
│       ├── subscription_registry.ex # Fan-out registry wrapper
│       ├── consumer_supervisor.ex   # DynamicSupervisor for StreamConsumers
│       └── stream_consumer.ex       # GenServer: XREAD loop for one stream key
├── test/
│   └── ws_feed/
│       ├── subscription_registry_test.exs
│       └── stream_consumer_test.exs
└── mix.exs
```
