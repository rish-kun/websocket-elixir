defmodule WsFeed.HealthHandler do
  @moduledoc "Cowboy HTTP handler that responds to GET /health with 200 OK."

  @behaviour :cowboy_handler

  @impl :cowboy_handler
  def init(req, state) do
    req =
      :cowboy_req.reply(
        200,
        %{"content-type" => "application/json"},
        ~s({"status":"ok"}),
        req
      )

    {:ok, req, state}
  end
end
