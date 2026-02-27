defmodule WsFeed.MixProject do
  use Mix.Project

  def project do
    [
      app: :ws_feed,
      version: "0.1.0",
      elixir: "~> 1.15",
      start_permanent: Mix.env() == :prod,
      deps: deps()
    ]
  end

  def application do
    [
      extra_applications: [:logger],
      mod: {WsFeed.Application, []}
    ]
  end

  defp deps do
    [
      # Cowboy HTTP/WebSocket server
      {:cowboy, "~> 2.10"},
      # Plug adapter for Cowboy (used for HTTP routing)
      {:plug_cowboy, "~> 2.7"},
      # Pure Elixir Redis client
      {:redix, "~> 1.3"},
      # JSON encoding/decoding
      {:jason, "~> 1.4"}
    ]
  end
end
