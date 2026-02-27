defmodule WsFeed.SubscriptionRegistryTest do
  use ExUnit.Case, async: false

  alias WsFeed.SubscriptionRegistry

  @stream "test:stream:#{:erlang.unique_integer([:positive])}"

  setup do
    # Each test runs in its own process; Registration is tied to the calling
    # process via Registry, so we spawn helpers for multi-subscriber tests.
    :ok
  end

  describe "register/2 and subscriber_count/1" do
    test "count is 0 for an unknown stream" do
      assert SubscriptionRegistry.subscriber_count("no:such:stream") == 0
    end

    test "count increases when a process registers" do
      stream = unique_stream()

      {:ok, pid} = Task.start(fn ->
        SubscriptionRegistry.register(stream, self())
        # Stay alive until the test is done
        Process.sleep(:infinity)
      end)

      # Give the Task time to register
      Process.sleep(20)
      assert SubscriptionRegistry.subscriber_count(stream) == 1

      Process.exit(pid, :kill)
      # Registry auto-removes dead processes — give it a moment
      Process.sleep(20)
      assert SubscriptionRegistry.subscriber_count(stream) == 0
    end

    test "re-registering the same process is idempotent" do
      stream = unique_stream()

      {:ok, pid} = Task.start(fn ->
        SubscriptionRegistry.register(stream, self())
        SubscriptionRegistry.register(stream, self())
        Process.sleep(:infinity)
      end)

      Process.sleep(20)
      assert SubscriptionRegistry.subscriber_count(stream) == 1

      Process.exit(pid, :kill)
    end
  end

  describe "dispatch/2" do
    test "dispatched message is received by registered process" do
      stream = unique_stream()
      test_pid = self()

      {:ok, _pid} = Task.start(fn ->
        SubscriptionRegistry.register(stream, self())
        send(test_pid, :registered)
        receive do
          msg -> send(test_pid, {:got, msg})
        end
      end)

      assert_receive :registered, 500
      SubscriptionRegistry.dispatch(stream, {:stream_event, stream, %{"id" => "1-0", "fields" => %{}}})
      assert_receive {:got, {:stream_event, ^stream, _}}, 500
    end

    test "dispatch to empty stream does not raise" do
      assert :ok = SubscriptionRegistry.dispatch("empty:stream", :whatever)
    end
  end

  describe "unregister/2" do
    test "subscriber count drops after unregister" do
      stream = unique_stream()
      test_pid = self()

      {:ok, _pid} = Task.start(fn ->
        SubscriptionRegistry.register(stream, self())
        send(test_pid, :registered)

        receive do
          :unregister ->
            SubscriptionRegistry.unregister(stream, self())
            send(test_pid, :unregistered)
            Process.sleep(:infinity)
        end
      end)

      assert_receive :registered, 500
      assert SubscriptionRegistry.subscriber_count(stream) == 1

      # Ask the task to unregister
      # (we can't call unregister from test process because Registry tracks
      #  the calling process, not the pid argument in :duplicate mode)
      send(Process.whereis(WsFeed.PubSubRegistry) && self(), :unregister)

      # Instead trigger via the task
      [{task_pid, _}] = Registry.lookup(WsFeed.PubSubRegistry, stream)
      send(task_pid, :unregister)

      assert_receive :unregistered, 500
      assert SubscriptionRegistry.subscriber_count(stream) == 0
    end
  end

  # ── Helpers ──────────────────────────────────────────────────────────────────

  defp unique_stream, do: "test:stream:#{:erlang.unique_integer([:positive])}"
end
