defmodule WsFeed.Router do
  @moduledoc """
  Cowboy routing table.

  Routes:
    GET /ws       — WebSocket upgrade endpoint
    GET /health   — simple health-check (returns 200 OK)
  """

  @doc """
  Returns the Cowboy dispatch table used by `:cowboy_router.compile/1`.
  """
  def dispatch do
    :cowboy_router.compile([
      {:_,
       [
         {"/ws", WsFeed.WsHandler, []},
         {"/health", WsFeed.HealthHandler, []}
       ]}
    ])
  end
end
