defmodule ExmqttcTest.MinimalCallback do
  @moduledoc false
  use Exmqttc.Callback

  def handle_connect(state) do
    send(:testclient, :connected)
    {:ok, state}
  end

  def handle_disconnect(state), do: {:ok, state}
  def handle_publish(_topic, _payload, state), do: {:ok, state}
end

defmodule ExmqttcTest.SlowReplyCallback do
  @moduledoc false
  use Exmqttc.Callback

  def handle_connect(state) do
    send(:testclient, :connected)
    {:ok, state}
  end

  def handle_disconnect(state), do: {:ok, state}

  def handle_publish("slow_reply", _payload, state) do
    send(:testclient, :handling_publish)
    Process.sleep(200)
    {:reply, "slow_reply_out", "pong", state}
  end

  def handle_publish(topic, payload, state) do
    send(:testclient, {:publish, topic, payload})
    {:ok, state}
  end
end

defmodule ExmqttcTest do
  use ExUnit.Case, async: false
  doctest Exmqttc

  setup do
    Process.register(self(), :testclient)
    :ok
  end

  test "connecting with minimal options" do
    {:ok, pid} = Exmqttc.start_link(Exmqttc.Testclient, [], host: '127.0.0.1')
    assert_receive :connected, 250
    Exmqttc.disconnect(pid)
  end

  test "connecting with registered names" do
    {:ok, pid} = Exmqttc.start_link(Exmqttc.Testclient, [name: :my_client], host: '127.0.0.1')
    assert_receive :connected, 250
    Exmqttc.disconnect(pid)
  end

  test "connecting with enhanced options" do
    {:ok, pid} =
      Exmqttc.start_link(
        Exmqttc.Testclient,
        [name: :my_client_2],
        keepalive: 30,
        host: '127.0.0.1'
      )

    assert_receive :connected, 250
    Exmqttc.disconnect(pid)
  end

  test "subscribing and sending" do
    {:ok, pid} =
      Exmqttc.start_link(
        Exmqttc.Testclient,
        [name: :my_client_3],
        keepalive: 30,
        host: '127.0.0.1'
      )

    assert_receive :connected, 250

    Exmqttc.subscribe(:my_client_3, "test")
    Exmqttc.publish(:my_client_3, "test", "foo")
    assert_receive {:publish, "test", "foo"}, 250
    Exmqttc.disconnect(pid)
  end

  test "synchronous subscribing and sending" do
    {:ok, pid} =
      Exmqttc.start_link(
        Exmqttc.Testclient,
        [name: :my_client_4],
        keepalive: 30,
        host: '127.0.0.1'
      )

    assert_receive :connected, 250

    Exmqttc.sync_subscribe(:my_client_4, "test2")
    Exmqttc.sync_publish(:my_client_4, "test2", "foo")
    assert_receive {:publish, "test2", "foo"}, 250
    Exmqttc.disconnect(pid)
  end

  test "subscribing to a list of topics, with or without their own qos" do
    {:ok, pid} =
      Exmqttc.start_link(Exmqttc.Testclient, [name: :my_client_10], host: '127.0.0.1')

    assert_receive :connected, 250

    assert Exmqttc.subscribe(:my_client_10, ["list_a", "list_b"]) == :ok
    assert Exmqttc.subscribe(:my_client_10, [{"list_c", :qos1}]) == :ok

    for topic <- ["list_a", "list_b", "list_c"] do
      Exmqttc.publish(:my_client_10, topic, "foo")
      assert_receive {:publish, ^topic, "foo"}, 250
    end

    Exmqttc.disconnect(pid)
  end

  test "an invalid topic argument is an error, not a crash" do
    {:ok, pid} =
      Exmqttc.start_link(Exmqttc.Testclient, [name: :my_client_11], host: '127.0.0.1')

    assert_receive :connected, 250

    for topics <- [[], [:not_a_topic], 42] do
      assert Exmqttc.subscribe(:my_client_11, topics) == {:error, :invalid_topics}
    end

    assert Process.alive?(pid)
    Exmqttc.disconnect(pid)
  end

  test "the default callbacks accept any stray call, cast or message" do
    {:ok, pid} =
      Exmqttc.start_link(ExmqttcTest.MinimalCallback, [name: :my_client_12], host: '127.0.0.1')

    assert_receive :connected, 250
    Process.flag(:trap_exit, true)

    send(:my_client_12, {:stray, make_ref()})
    GenServer.cast(:my_client_12, {:stray_cast, 1})
    assert GenServer.call(:my_client_12, {:stray_call, 1}) == :ok

    refute_receive {:EXIT, ^pid, _reason}, 250
    assert Process.alive?(pid)
    Exmqttc.disconnect(pid)
  end

  test "the default callbacks log an unexpected message by shape only" do
    previous = Logger.level()
    Logger.configure(level: :debug)
    on_exit(fn -> Logger.configure(level: previous) end)

    log =
      ExUnit.CaptureLog.capture_log(fn ->
        Exmqttc.Callback.log_unexpected(:info, {:late_suback, "device-secret-payload", 7})
        Exmqttc.Callback.log_unexpected(:cast, :stray)
        Exmqttc.Callback.log_unexpected(:call, "raw-binary-secret")
      end)

    assert log =~ "ignored an unexpected info: {:late_suback, ...}/3"
    assert log =~ "ignored an unexpected cast: :stray"
    assert log =~ "ignored an unexpected call: other"
    refute log =~ "device-secret-payload"
    refute log =~ "raw-binary-secret"
  end

  test "a reply publish does not deadlock with a call forwarded to the callback" do
    {:ok, pid} =
      Exmqttc.start_link(ExmqttcTest.SlowReplyCallback, [name: :my_client_13], host: '127.0.0.1')

    assert_receive :connected, 250
    Exmqttc.subscribe(:my_client_13, "slow_reply")
    Exmqttc.subscribe(:my_client_13, "slow_reply_out")
    Exmqttc.publish(:my_client_13, "slow_reply", "ping")
    assert_receive :handling_publish, 250

    # The connection now blocks forwarding this call while the callback is
    # still in handle_publish, about to publish its reply through it.
    assert GenServer.call(:my_client_13, :forwarded, 2_000) == :ok
    assert_receive {:publish, "slow_reply_out", "pong"}, 500
    Exmqttc.disconnect(pid)
  end

  test "unsubscribing and sending" do
    {:ok, pid} =
      Exmqttc.start_link(
        Exmqttc.Testclient,
        [name: :my_client_3],
        keepalive: 30,
        host: '127.0.0.1'
      )

    assert_receive :connected, 250

    Exmqttc.subscribe(:my_client_3, "test")
    Exmqttc.publish(:my_client_3, "test", "foo")
    assert_receive {:publish, "test", "foo"}, 250

    Exmqttc.unsubscribe(:my_client_3, "test")
    Exmqttc.publish(:my_client_3, "test", "foo")
    refute_receive {:publish, "test", "foo"}, 250
    Exmqttc.disconnect(pid)
  end

  test "replying in the callback module" do
    {:ok, pid} =
      Exmqttc.start_link(
        Exmqttc.Testclient,
        [name: :my_client_6],
        keepalive: 30,
        host: '127.0.0.1'
      )

    assert_receive :connected, 250

    Exmqttc.subscribe(:my_client_6, "reply_topic")
    Exmqttc.subscribe(:my_client_6, "foobar")
    Exmqttc.publish(:my_client_6, "reply_topic", "foo")
    assert_receive {:publish, "reply_topic", "foo"}, 250
    assert_receive {:publish, "foobar", "testmessage"}, 250
    Exmqttc.disconnect(pid)
  end

  test "passing through messages" do
    {:ok, pid} =
      Exmqttc.start_link(
        Exmqttc.Testclient,
        [name: :my_client_7],
        keepalive: 30,
        host: '127.0.0.1'
      )

    assert_receive :connected, 250
    send(:my_client_7, :test)
    assert_receive :test_info, 250
    Exmqttc.disconnect(pid)
  end

  test "passing through calls" do
    {:ok, pid} =
      Exmqttc.start_link(
        Exmqttc.Testclient,
        [name: :my_client_8],
        keepalive: 30,
        host: '127.0.0.1'
      )

    assert_receive :connected, 250
    GenServer.call(:my_client_8, :test)
    assert_receive :test_call, 250
    Exmqttc.disconnect(pid)
  end

  test "passing through casts" do
    {:ok, pid} =
      Exmqttc.start_link(
        Exmqttc.Testclient,
        [name: :my_client_9],
        keepalive: 30,
        host: '127.0.0.1'
      )

    assert_receive :connected, 250
    GenServer.cast(:my_client_9, :test)
    assert_receive :test_cast, 250
    Exmqttc.disconnect(pid)
  end
end
