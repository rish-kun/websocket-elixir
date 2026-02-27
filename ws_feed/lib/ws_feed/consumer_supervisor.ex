defmodule WsFeed.ConsumerSupervisor do
  @moduledoc """
  A `DynamicSupervisor` that manages one `StreamConsumer` per Redis stream key.

  Consumers are started on demand when the first client subscribes to a stream
  and stopped when the last client unsubscribes.
  """

  use DynamicSupervisor

  alias WsFeed.StreamConsumer

  # ── Public API ──────────────────────────────────────────────────────────────

  @spec start_link(term()) :: Supervisor.on_start()
  def start_link(init_arg) do
    DynamicSupervisor.start_link(__MODULE__, init_arg, name: __MODULE__)
  end

  @doc "Start a `StreamConsumer` for `stream_key` if one isn't already running."
  @spec start_consumer(String.t()) :: :ok | {:error, term()}
  def start_consumer(stream_key) do
    child_spec = {StreamConsumer, stream_key}

    case DynamicSupervisor.start_child(__MODULE__, child_spec) do
      {:ok, _pid} ->
        :ok

      {:error, {:already_started, _pid}} ->
        # Another subscriber beat us to it — that's fine
        :ok

      {:error, reason} ->
        {:error, reason}
    end
  end

  @doc "Stop the `StreamConsumer` for `stream_key`."
  @spec stop_consumer(String.t()) :: :ok
  def stop_consumer(stream_key) do
    case Registry.lookup(WsFeed.ConsumerRegistry, stream_key) do
      [{pid, _}] ->
        DynamicSupervisor.terminate_child(__MODULE__, pid)
        :ok

      [] ->
        :ok
    end
  end

  # ── DynamicSupervisor callbacks ─────────────────────────────────────────────

  @impl DynamicSupervisor
  def init(_init_arg) do
    DynamicSupervisor.init(strategy: :one_for_one)
  end
end
