defmodule WsFeed.WsHandler do
  @moduledoc """
  Cowboy WebSocket handler.

  ## Upgrade path

      GET /ws  →  101 Switching Protocols  →  WebSocket

  ## Client → Server messages (JSON)

  ### Subscribe to a stream

      {"action": "subscribe", "stream": "prices:BTC"}

  ### Unsubscribe from a stream

      {"action": "unsubscribe", "stream": "prices:BTC"}

  ### Ping (keepalive)

      {"action": "ping"}

  ## Server → Client messages (JSON)

  ### Acknowledgement

      {"type": "ack", "action": "subscribe",   "stream": "prices:BTC"}
      {"type": "ack", "action": "unsubscribe", "stream": "prices:BTC"}
      {"type": "pong"}

  ### Stream event

      {
        "type":   "event",
        "stream": "prices:BTC",
        "id":     "1700000000000-0",
        "fields": {"price": "42000", "volume": "1.5"}
      }

  ### Error

      {"type": "error", "message": "unknown action"}
  """

  @behaviour :cowboy_websocket

  require Logger

  alias WsFeed.{ConsumerSupervisor, SubscriptionRegistry, StreamConsumer}

  # ── Cowboy callbacks ────────────────────────────────────────────────────────

  @impl :cowboy_websocket
  def init(req, _opts) do
    # Upgrade to WebSocket; idle_timeout in ms (5 minutes)
    {:cowboy_websocket, req, %{subscriptions: MapSet.new()}, %{idle_timeout: 300_000}}
  end

  @impl :cowboy_websocket
  def websocket_init(state) do
    Logger.debug("[WsHandler #{inspect(self())}] connected")
    {:ok, state}
  end

  @impl :cowboy_websocket
  def websocket_handle({:text, raw}, state) do
    case Jason.decode(raw) do
      {:ok, msg} ->
        handle_client_message(msg, state)

      {:error, _} ->
        {:reply, error_frame("invalid JSON"), state}
    end
  end

  # Ignore binary / ping / pong frames at the application level
  def websocket_handle(_frame, state), do: {:ok, state}

  @impl :cowboy_websocket
  def websocket_info({:stream_event, stream_key, entry}, state) do
    payload =
      Jason.encode!(%{
        "type" => "event",
        "stream" => stream_key,
        "id" => entry["id"],
        "fields" => entry["fields"]
      })

    {:reply, {:text, payload}, state}
  end

  def websocket_info(_msg, state), do: {:ok, state}

  @impl :cowboy_websocket
  def terminate(reason, _req, state) do
    Logger.debug("[WsHandler #{inspect(self())}] disconnected: #{inspect(reason)}")
    # Unregister from all subscribed streams
    Enum.each(state.subscriptions, &do_unsubscribe(&1, self()))
    :ok
  end

  # ── Client message dispatch ─────────────────────────────────────────────────

  defp handle_client_message(%{"action" => "subscribe", "stream" => stream}, state)
       when is_binary(stream) and byte_size(stream) > 0 do
    state =
      if MapSet.member?(state.subscriptions, stream) do
        # Already subscribed – idempotent
        state
      else
        do_subscribe(stream, self())
        %{state | subscriptions: MapSet.put(state.subscriptions, stream)}
      end

    ack = Jason.encode!(%{"type" => "ack", "action" => "subscribe", "stream" => stream})
    {:reply, {:text, ack}, state}
  end

  defp handle_client_message(%{"action" => "unsubscribe", "stream" => stream}, state)
       when is_binary(stream) do
    state =
      if MapSet.member?(state.subscriptions, stream) do
        do_unsubscribe(stream, self())
        %{state | subscriptions: MapSet.delete(state.subscriptions, stream)}
      else
        state
      end

    ack = Jason.encode!(%{"type" => "ack", "action" => "unsubscribe", "stream" => stream})
    {:reply, {:text, ack}, state}
  end

  defp handle_client_message(%{"action" => "ping"}, state) do
    {:reply, {:text, ~s({"type":"pong"})}, state}
  end

  defp handle_client_message(_unknown, state) do
    {:reply, error_frame("unknown action"), state}
  end

  # ── Subscription helpers ────────────────────────────────────────────────────

  defp do_subscribe(stream_key, pid) do
    # Ensure a StreamConsumer is running for this key
    ensure_consumer(stream_key)
    # Register this WebSocket process as a subscriber
    SubscriptionRegistry.register(stream_key, pid)
  end

  defp do_unsubscribe(stream_key, pid) do
    SubscriptionRegistry.unregister(stream_key, pid)

    # If no subscribers remain, stop the consumer to free resources
    if SubscriptionRegistry.subscriber_count(stream_key) == 0 do
      ConsumerSupervisor.stop_consumer(stream_key)
    end
  end

  defp ensure_consumer(stream_key) do
    case Registry.lookup(WsFeed.ConsumerRegistry, stream_key) do
      [] -> ConsumerSupervisor.start_consumer(stream_key)
      _ -> :ok
    end
  end

  # ── Frame helpers ───────────────────────────────────────────────────────────

  defp error_frame(msg),
    do: {:text, Jason.encode!(%{"type" => "error", "message" => msg})}
end
