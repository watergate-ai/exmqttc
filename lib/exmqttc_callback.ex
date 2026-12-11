defmodule Exmqttc.Callback do
  require Logger

  @moduledoc """
  Behaviour module for Exmqttc callbacks
  """
  use GenServer

  @doc """
  Initializing the callback module, returned data is passed in as state on the next call. Params are taken from Exmqttc.start_link
  """
  @callback init(params :: any) :: {:ok, state :: any()}

  @doc """
  Called once a connection has been established.
  """
  @callback handle_connect(state :: any()) :: {:ok, state :: any()}

  @doc """
  Called on disconnection from the broker.
  """
  @callback handle_disconnect(state :: any()) :: {:ok, state :: any()}

  @doc """
  Called upon reception of a MQTT message, passes in topic and message.
  """
  @callback handle_publish(topic :: String.t(), message :: String.t(), state :: any()) ::
              {:ok, state :: any()}

  @doc """
  Called if the connection process or the callback handler process receive unknown `handle_call/3` calls.
  """
  @callback handle_call(message :: term(), from :: {pid(), atom()}, state :: term()) ::
              {:ok, state :: term()}

  @doc """
  Called if the connection process or the callback handler process receive unknown `handle_cast/2` calls.
  """
  @callback handle_cast(message :: term(), state :: term()) ::
              {:ok, state :: term()} :: {:ok, state :: term()}

  @doc """
  Called if the connection process or the callback handler process receive unknown `handle_info/2` calls, and by extend also unknown Elixir messages.
  """
  @callback handle_info(message :: term(), state :: term()) ::
              {:ok, state :: term()} :: {:ok, state :: term()}

  @doc false
  defmacro __using__(_opts) do
    quote location: :keep do
      @behaviour Exmqttc.Callback
      def init(_params) do
        {:ok, []}
      end

      # Catch-alls: the connection forwards every unknown call, cast and
      # message here (late acks, stray replies, monitor messages), and a
      # crash would take the linked connection down with it.
      def handle_call(message, _from, state) do
        Exmqttc.Callback.log_unexpected(:call, message)
        {:ok, state}
      end

      def handle_cast(message, state) do
        Exmqttc.Callback.log_unexpected(:cast, message)
        {:ok, state}
      end

      def handle_info(message, state) do
        Exmqttc.Callback.log_unexpected(:info, message)
        {:ok, state}
      end

      defoverridable init: 1, handle_call: 3, handle_info: 2, handle_cast: 2
    end
  end

  # Only the shape (tag and arity, or the atom): payloads can be device data.
  @doc false
  def log_unexpected(kind, message) do
    Logger.debug(fn -> "Exmqttc callback ignored an unexpected #{kind}: #{shape(message)}" end)
  end

  defp shape(message) when is_atom(message), do: inspect(message)

  defp shape(message) when is_tuple(message) and tuple_size(message) > 0 do
    case elem(message, 0) do
      tag when is_atom(tag) -> "{#{inspect(tag)}, ...}/#{tuple_size(message)}"
      _other -> "tuple/#{tuple_size(message)}"
    end
  end

  defp shape(_message), do: "other"

  @doc false
  def start_link(module, params) do
    GenServer.start_link(__MODULE__, {module, self(), params})
  end

  @doc false
  def init({cb, connection_pid, params}) do
    {:ok, state} = cb.init(params)
    {:ok, %{cb: cb, state: state, connection_pid: connection_pid}}
  end

  @doc false
  def handle_cast(:connect, %{cb: cb, state: state, connection_pid: connection_pid}) do
    {:ok, new_state} = cb.handle_connect(state)
    {:noreply, %{cb: cb, state: new_state, connection_pid: connection_pid}}
  end

  @doc false
  def handle_cast(:disconnect, %{cb: cb, state: state, connection_pid: connection_pid}) do
    {:ok, new_state} = cb.handle_disconnect(state)
    {:noreply, %{cb: cb, state: new_state, connection_pid: connection_pid}}
  end

  @doc false
  def handle_cast({:publish, topic, message}, %{
        cb: cb,
        state: state,
        connection_pid: connection_pid
      }) do
    case cb.handle_publish(topic, message, state) do
      {:ok, new_state} ->
        {:noreply, %{cb: cb, state: new_state, connection_pid: connection_pid}}

      {:reply, reply_topic, reply_message, new_state} ->
        # A cast: the connection may itself be blocked in a call to this
        # process (a forwarded unknown call), and two calls would deadlock.
        GenServer.cast(connection_pid, {:publish_message, reply_topic, reply_message, []})
        {:noreply, %{cb: cb, state: new_state, connection_pid: connection_pid}}
    end
  end

  # Pass unknown casts through
  @doc false
  def handle_cast(message, %{cb: cb, state: state, connection_pid: connection_pid}) do
    {:ok, new_state} = cb.handle_cast(message, state)
    {:noreply, %{cb: cb, state: new_state, connection_pid: connection_pid}}
  end

  # Pass unknown calls through
  @doc false
  def handle_call(message, from, %{cb: cb, state: state, connection_pid: connection_pid}) do
    {:ok, new_state} = cb.handle_call(message, from, state)
    {:reply, :ok, %{cb: cb, state: new_state, connection_pid: connection_pid}}
  end

  # Pass unknown infos through
  @doc false
  def handle_info(message, %{cb: cb, state: state, connection_pid: connection_pid}) do
    {:ok, new_state} = cb.handle_info(message, state)
    {:noreply, %{cb: cb, state: new_state, connection_pid: connection_pid}}
  end
end
