defmodule WsFeed do
  @moduledoc """
  WsFeed — a WebSocket live-data feed service backed by Redis Streams.

  ## Overview

  Clients connect to `ws://host:port/ws` and subscribe to one or more Redis
  stream keys. The service maintains one `StreamConsumer` process per active
  stream key, which tails the Redis stream using `XREAD BLOCK` and forwards
  new entries to all subscribed WebSocket clients in real time.

  ## Quick start

      # Start the application
      mix run --no-halt

      # Publish an event to a stream
      redis-cli XADD prices:BTC '*' price 42000 volume 1.5

      # Connect and subscribe via WebSocket (requires websocat)
      websocat ws://localhost:4000/ws
      > {"action":"subscribe","stream":"prices:BTC"}

  See `WsFeed.WsHandler` for the full client message protocol.
  """
end
