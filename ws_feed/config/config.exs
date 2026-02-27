import Config

# HTTP port the Cowboy server listens on
config :ws_feed, :http_port, String.to_integer(System.get_env("PORT", "4000"))

# Redis connection options passed directly to Redix
config :ws_feed, :redis,
  host: System.get_env("REDIS_HOST", "localhost"),
  port: String.to_integer(System.get_env("REDIS_PORT", "6379")),
  password: System.get_env("REDIS_PASSWORD", nil),
  database: String.to_integer(System.get_env("REDIS_DB", "0"))

# How often (ms) each stream consumer polls Redis for new entries
config :ws_feed, :poll_interval_ms, 100

# XREAD block timeout in ms (0 = block indefinitely — we use a finite value
# so the consumer can check for shutdown signals)
config :ws_feed, :xread_block_ms, 2_000

import_config "#{config_env()}.exs"
