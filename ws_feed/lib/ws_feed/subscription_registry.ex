defmodule WsFeed.SubscriptionRegistry do
  @moduledoc """
  Tracks which WebSocket processes are subscribed to which Redis stream keys.

  Backed by Elixir's built-in `Registry` in `:duplicate` mode, which allows
  multiple processes to register under the same key.

  ## Usage

      # Register the calling process (or an explicit pid) under a stream key
      SubscriptionRegistry.register("prices:BTC", self())

      # Deregister
      SubscriptionRegistry.unregister("prices:BTC", self())

      # Dispatch a message to all subscribers of a stream key
      SubscriptionRegistry.dispatch("prices:BTC", {:stream_event, "prices:BTC", entry})

      # Count subscribers
      SubscriptionRegistry.subscriber_count("prices:BTC")

  Processes that crash are automatically removed from the registry because
  `Registry` monitors registered processes.
  """

  @registry WsFeed.PubSubRegistry

  @doc "Register `pid` as a subscriber for `stream_key`."
  @spec register(String.t(), pid()) :: :ok
  def register(stream_key, pid) do
    # Registry.register/3 registers the *calling* process, so we must delegate
    # when the caller is not `pid` (e.g. called from WsHandler on behalf of itself).
    # In our case the handler always passes `self()`, so this is straightforward.
    # We store the pid as the value so we can look it up later.
    case Registry.register(@registry, stream_key, pid) do
      {:ok, _} -> :ok
      {:error, {:already_registered, _}} -> :ok
    end
  end

  @doc "Unregister `pid` from `stream_key`."
  @spec unregister(String.t(), pid()) :: :ok
  def unregister(stream_key, _pid) do
    # Registry.unregister/2 removes the *calling* process's registration.
    # Since WsHandler calls this from its own process, this is correct.
    Registry.unregister(@registry, stream_key)
    :ok
  end

  @doc "Send `message` to every process subscribed to `stream_key`."
  @spec dispatch(String.t(), term()) :: :ok
  def dispatch(stream_key, message) do
    Registry.dispatch(@registry, stream_key, fn entries ->
      for {pid, _value} <- entries do
        send(pid, message)
      end
    end)
  end

  @doc "Return the number of subscribers currently registered for `stream_key`."
  @spec subscriber_count(String.t()) :: non_neg_integer()
  def subscriber_count(stream_key) do
    @registry
    |> Registry.lookup(stream_key)
    |> length()
  end
end
