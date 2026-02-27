defmodule WsFeed.StreamConsumerTest do
  @moduledoc """
  Unit tests for StreamConsumer.

  These tests mock the Redix connection so no live Redis instance is required.
  Integration tests (requiring a real Redis) are tagged `:integration`.
  """

  use ExUnit.Case, async: true

  alias WsFeed.StreamConsumer

  describe "via/1" do
    test "returns a valid via-tuple" do
      assert {:via, Registry, {WsFeed.ConsumerRegistry, "my:stream"}} =
               StreamConsumer.via("my:stream")
    end
  end
end
