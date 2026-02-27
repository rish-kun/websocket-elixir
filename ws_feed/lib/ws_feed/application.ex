defmodule WsFeed.Application do
  @moduledoc """
  OTP Application entry point.

  Supervision tree
  ================

    WsFeed.Application (Application)
    └── Supervisor (one_for_one)
        ├── Registry  (WsFeed.PubSubRegistry)   — subscriber dispatch
        ├── Registry  (WsFeed.ConsumerRegistry)  — consumer pid lookup
        ├── WsFeed.ConsumerSupervisor            — DynamicSupervisor for StreamConsumers
        └── {Cowboy}  (HTTP + WebSocket server)

  The two `Registry` processes must start before the `ConsumerSupervisor`
  and the Cowboy server, as both depend on them.
  """

  use Application

  require Logger

  @impl Application
  def start(_type, _args) do
    port = Application.get_env(:ws_feed, :http_port, 4000)

    cowboy_spec = cowboy_child_spec(port)

    children = [
      # Duplicate-mode registry for subscriber dispatch (many pids per key)
      {Registry, keys: :duplicate, name: WsFeed.PubSubRegistry},

      # Unique-mode registry for consumer pid lookup (one pid per key)
      {Registry, keys: :unique, name: WsFeed.ConsumerRegistry},

      # Dynamic supervisor for per-stream StreamConsumer processes
      WsFeed.ConsumerSupervisor,

      # Cowboy HTTP + WebSocket server
      cowboy_spec
    ]

    opts = [strategy: :one_for_one, name: WsFeed.Supervisor]

    case Supervisor.start_link(children, opts) do
      {:ok, pid} ->
        Logger.info("[WsFeed] Listening on port #{port}")
        Logger.info("[WsFeed] WebSocket endpoint: ws://localhost:#{port}/ws")
        Logger.info("[WsFeed] Health endpoint:    http://localhost:#{port}/health")
        {:ok, pid}

      error ->
        error
    end
  end

  # ── Private ─────────────────────────────────────────────────────────────────

  defp cowboy_child_spec(port) do
    dispatch = WsFeed.Router.dispatch()

    transport_opts = %{socket_opts: [port: port]}

    protocol_opts = %{env: %{dispatch: dispatch}}

    %{
      id: :cowboy_http,
      start: {:cowboy, :start_clear, [:ws_feed_http, transport_opts, protocol_opts]},
      restart: :permanent,
      shutdown: 5_000,
      type: :worker
    }
  end
end
