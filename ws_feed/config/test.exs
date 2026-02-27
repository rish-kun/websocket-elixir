import Config

config :ws_feed, :http_port, 4001
config :ws_feed, :poll_interval_ms, 50
config :ws_feed, :xread_block_ms, 500

config :logger, level: :warning
