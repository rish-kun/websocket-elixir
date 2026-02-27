defmodule WsFeed.StreamConsumer do
  @moduledoc """
  A GenServer that tails a single Redis Stream key using `XREAD BLOCK`.

  One `StreamConsumer` process is started per unique stream key that at least
  one WebSocket client has subscribed to. When the last subscriber leaves, the
  supervisor shuts down the consumer for that key.

  Architecture
  ============

    Redis Stream key  →  StreamConsumer (XREAD loop)
                              │
                              │  broadcast/2
                              ▼
                     Registry.dispatch/3
                              │
                    ┌─────────┴─────────┐
                    ▼                   ▼
               WsHandler           WsHandler   ...

  Message protocol sent to WebSocket processes
  =============================================

    {:stream_event, stream_key :: String.t(), entry :: map()}

  where `entry` is:

    %{
      "id"     => "1700000000000-0",   # Redis stream entry ID
      "fields" => %{"key" => "value", ...}
    }
  """

  use GenServer, restart: :transient

  require Logger

  alias WsFeed.SubscriptionRegistry

  @type stream_key :: String.t()

  # ── Public API ──────────────────────────────────────────────────────────────

  @doc "Start a consumer for `stream_key` under the DynamicSupervisor."
  @spec start_link(stream_key()) :: GenServer.on_start()
  def start_link(stream_key) do
    GenServer.start_link(__MODULE__, stream_key, name: via(stream_key))
  end

  @doc "Returns the `{:via, …}` name tuple for the given stream key."
  @spec via(stream_key()) :: {:via, Registry, term()}
  def via(stream_key) do
    {:via, Registry, {WsFeed.ConsumerRegistry, stream_key}}
  end

  # ── GenServer callbacks ──────────────────────────────────────────────────────

  @impl true
  def init(stream_key) do
    Logger.info("[StreamConsumer] Starting consumer for stream: #{stream_key}")

    redis_opts = Application.get_env(:ws_feed, :redis, [])

    case Redix.start_link(redis_opts) do
      {:ok, conn} ->
        state = %{
          stream_key: stream_key,
          conn: conn,
          # "$" means "only new entries produced after this consumer started"
          last_id: "$",
          block_ms: Application.get_env(:ws_feed, :xread_block_ms, 2_000)
        }

        # Kick off the read loop immediately
        send(self(), :read)
        {:ok, state}

      {:error, reason} ->
        Logger.error("[StreamConsumer] Failed to connect to Redis: #{inspect(reason)}")
        {:stop, reason}
    end
  end

  @impl true
  def handle_info(:read, state) do
    state = do_xread(state)
    send(self(), :read)
    {:noreply, state}
  end

  @impl true
  def handle_info({:redix_pubsub, _, _, _, _}, state), do: {:noreply, state}

  @impl true
  def terminate(_reason, %{conn: conn}) do
    Redix.stop(conn)
  end

  # ── Private helpers ──────────────────────────────────────────────────────────

  defp do_xread(%{stream_key: key, conn: conn, last_id: last_id, block_ms: block_ms} = state) do
    # XREAD BLOCK <ms> COUNT 100 STREAMS <key> <last_id>
    # Using "$" on first call means we only receive entries added after startup.
    case Redix.command(conn, ["XREAD", "BLOCK", to_string(block_ms), "COUNT", "100", "STREAMS", key, last_id]) do
      {:ok, nil} ->
        # Timeout expired, no new entries — keep last_id as-is
        state

      {:ok, stream_results} ->
        # stream_results :: [[stream_key, [[entry_id, fields_flat_list], ...]]]
        new_last_id = process_results(key, stream_results)
        %{state | last_id: new_last_id}

      {:error, reason} ->
        Logger.warning("[StreamConsumer] XREAD error for #{key}: #{inspect(reason)}")
        # Back off briefly on error
        Process.sleep(500)
        state
    end
  end

  # Returns the last entry ID seen (or existing last_id if nothing processed).
  defp process_results(stream_key, [[_key, entries] | _rest]) do
    Enum.reduce(entries, nil, fn [id, fields_list], _acc ->
      entry = %{
        "id" => id,
        "fields" => flat_list_to_map(fields_list)
      }

      broadcast(stream_key, entry)
      id
    end)
    |> case do
      nil ->
        # Should not happen given we got results, but guard anyway
        "$"

      last_id ->
        last_id
    end
  end

  defp process_results(_stream_key, _), do: "$"

  # Redis returns field/value pairs as a flat list: ["k1","v1","k2","v2",...]
  defp flat_list_to_map(list) do
    list
    |> Enum.chunk_every(2)
    |> Map.new(fn [k, v] -> {k, v} end)
  end

  defp broadcast(stream_key, entry) do
    SubscriptionRegistry.dispatch(stream_key, {:stream_event, stream_key, entry})
  end
end
