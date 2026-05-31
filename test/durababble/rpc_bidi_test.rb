# typed: false
# frozen_string_literal: true

require "async"
require "async/http/endpoint"
require "async/grpc"
require "timeout"
require_relative "../test_helper"

# Live async-grpc integration coverage for bidirectional RPCs: a real
# `Rpc::Server` whose `bidi_handler` drives a `BidiChannel` over localhost h2c
# and a real `Rpc::Client#call_bidi` consumes/produces on the symmetric channel.
# Mirrors `DurababbleRpcStreamTest`; the helper boots a loopback server on
# `port: 0` and tears it down per test.
class DurababbleRpcBidiTest < DurababbleTestCase
  def setup
    @durababble_backend = durababble_store_backends.first
    @durababble_schema = "#{@durababble_backend.default_schema_prefix}_rpc_bidi_test_#{Process.pid}_#{SecureRandom.hex(4)}"
    @durababble_store = Durababble::Store.connect(database_url:, schema:)
    @durababble_store.migrate!
  end

  def teardown
    @durababble_store&.drop_schema!
    @durababble_store&.close
    @durababble_store = nil
    @durababble_schema = nil
    @durababble_backend = nil
  end

  # 3.1
  test "round-trips values in both directions then ends cleanly" do
    with_bidi_server(->(channel:, **) do
      while (msg = channel.receive)
        channel.send("echo:#{msg}")
      end
    end) do |server|
      client = Durababble::Rpc::Client.new(address: server.address)

      replies = []
      client.call_bidi(worker_pool: "default", class_name: "Echo", durable_object_id: "echo-1", method: "echo", args: {}) do |channel|
        %w[a b c].each do |msg|
          channel.send(msg)
          replies << channel.receive
        end
      end

      assert_equal(["echo:a", "echo:b", "echo:c"], replies)
    end
  end

  # 3.2
  test "server receives the open frame request fields" do
    seen = Async::Queue.new
    with_bidi_server(->(request:, args:, channel:) do
      seen.enqueue([request.class_name, request.durable_object_id, request["method"], args])
      channel.close_send
    end) do |server|
      client = Durababble::Rpc::Client.new(address: server.address)

      client.call_bidi(
        worker_pool: "default",
        class_name: "Ledger",
        durable_object_id: "ledger-7",
        method: "tail",
        args: { "limit" => 5 },
      ) { |channel| channel.each { |_| } }

      assert_equal(["Ledger", "ledger-7", "tail", { "limit" => 5 }], Async::Task.current.with_timeout(5) { seen.dequeue })
    end
  end

  # 3.3
  test "client receives server-initiated values before sending anything" do
    with_bidi_server(->(channel:, **) do
      channel.send(:pushed)
      channel.close_send
    end) do |server|
      client = Durababble::Rpc::Client.new(address: server.address)

      received = nil
      client.call_bidi(worker_pool: "default", method: "push", args: {}) do |channel|
        received = channel.receive
      end

      assert_equal(:pushed, received)
    end
  end

  # 3.4
  test "client half-close delivers nil to the server receive loop" do
    seen = Async::Queue.new
    with_bidi_server(->(channel:, **) do
      values = []
      while (msg = channel.receive)
        values << msg
      end
      seen.enqueue(values)
    end) do |server|
      client = Durababble::Rpc::Client.new(address: server.address)

      client.call_bidi(worker_pool: "default", method: "drain", args: {}) do |channel|
        channel.send(:only)
        channel.close_send
      end

      assert_equal([:only], Async::Task.current.with_timeout(5) { seen.dequeue })
    end
  end

  # 3.5
  test "server half-close delivers nil to the client receive loop" do
    with_bidi_server(->(channel:, **) do
      channel.send(:a)
      channel.send(:b)
      channel.close_send
    end) do |server|
      client = Durababble::Rpc::Client.new(address: server.address)

      values = nil
      trailing = :unset
      client.call_bidi(worker_pool: "default", method: "fanout", args: {}) do |channel|
        values = channel.each.to_a
        trailing = channel.receive
      end

      assert_equal([:a, :b], values)
      assert_nil(trailing)
    end
  end

  # 3.6
  test "re-raises a handler error after delivering prior values" do
    with_bidi_server(->(channel:, **) do
      channel.send(:first)
      raise Durababble::WorkflowRpc::StaleLease, "lease lost mid-bidi"
    end) do |server|
      client = Durababble::Rpc::Client.new(address: server.address)

      seen = []
      error = assert_raises(Durababble::WorkflowRpc::StaleLease) do
        client.call_bidi(worker_pool: "default", method: "fail", args: {}) do |channel|
          channel.each { |value| seen << value }
        end
      end

      assert_equal([:first], seen)
      assert_match(/lease lost mid-bidi/, error.message)
    end
  end

  # 3.7
  test "maps an unreachable node to NodeUnavailable" do
    client = Durababble::Rpc::Client.new(address: "127.0.0.1:1", timeout: 0.5)

    assert_raises(Durababble::WorkflowRpc::NodeUnavailable) do
      client.call_bidi(worker_pool: "default", method: "chat", args: {}) { |channel| channel.receive }
    end
  end

  # 3.8
  test "times out an idle conversation after headers arrive" do
    with_bidi_server(->(channel:, **) do
      sleep(0.01) until channel.cancelled?
    end) do |server|
      client = Durababble::Rpc::Client.new(address: server.address, timeout: 0.2)

      Async::Task.current.with_timeout(2) do
        assert_raises(Durababble::WorkflowRpc::NodeUnavailable) do
          client.call_bidi(worker_pool: "default", method: "chat", args: {}) { |channel| channel.receive }
        end
      end
    end
  end

  # 3.9
  test "closing the client mid-conversation cancels the server handler" do
    observed_cancel = Async::Queue.new
    client_bailed = Class.new(StandardError)
    with_bidi_server(->(channel:, **) do
      channel.send(:tick)
      sleep(0.01) until channel.cancelled?
      observed_cancel.enqueue(:cancelled)
    end) do |server|
      client = Durababble::Rpc::Client.new(address: server.address)

      assert_raises(client_bailed) do
        client.call_bidi(worker_pool: "default", method: "chat", args: {}) do |channel|
          assert_equal(:tick, channel.receive)
          raise client_bailed, "client leaving early"
        end
      end

      assert_equal(:cancelled, Async::Task.current.with_timeout(5) { observed_cancel.dequeue })
    end
  end

  # 3.10
  test "enforces bidi open-frame argument byte limits before sending" do
    args = { "body" => "x" * 64 }
    size = Durababble::Rpc::SERIALIZER.dump(args).bytesize
    calls = []
    with_bidi_server(->(args:, channel:, **) do
      calls << args
      channel.close_send
    end) do |server|
      client = Durababble::Rpc::Client.new(address: server.address)

      with_payload_limit(:rpc_argument, size) do
        client.call_bidi(worker_pool: "default", method: "chat", args:) { |channel| channel.each { |_| } }
      end
      assert_equal([args], calls)

      error = with_payload_limit(:rpc_argument, size - 1) do
        assert_raises(Durababble::PayloadTooLarge) do
          client.call_bidi(worker_pool: "default", method: "chat", args:) { |channel| channel.receive }
        end
      end
      assert_equal(:rpc_argument, error.surface)
      assert_match(/CallBidi chat args/, error.message)
      assert_equal(1, calls.length)
    end
  end

  # 3.11
  test "enforces bidi open-frame argument byte limits server-side" do
    args = { "body" => "x" * 64 }
    size = Durababble::Rpc::SERIALIZER.dump(args).bytesize
    calls = []
    with_bidi_server(->(args:, channel:, **) do
      calls << args
      channel.close_send
    end) do |server|
      raw_args = Durababble::Rpc::SERIALIZER.dump(args)
      raw_request = Durababble::Rpc::Messages::TransientRequest.new(worker_pool: "default", method: "chat", args: raw_args)
      open_frame = Durababble::Rpc::Messages::BidiFrame.new(kind: :open, request: raw_request)

      frames = with_payload_limit(:rpc_argument, size - 1) do
        raw_grpc_call_bidi(server.address, [open_frame])
      end

      assert_equal(1, frames.size)
      assert(frames.first.error?)
      assert_equal("Durababble::PayloadTooLarge", frames.first.error.klass)
      assert_empty(calls)
    end
  end

  # 3.12
  test "transmits large mid-conversation values without a per-message byte limit" do
    open_args = {}
    open_size = Durababble::Rpc::SERIALIZER.dump(open_args).bytesize
    big = "x" * 4096
    with_bidi_server(->(channel:, **) do
      while (msg = channel.receive)
        channel.send(msg)
      end
    end) do |server|
      client = Durababble::Rpc::Client.new(address: server.address)

      received = nil
      with_payload_limit(:rpc_argument, open_size) do
        client.call_bidi(worker_pool: "default", method: "echo", args: open_args) do |channel|
          channel.send(big)
          received = channel.receive
        end
      end

      assert_equal(big, received)
    end
  end

  # 3.13
  test "unauthenticated open is rejected trailers-only before any data" do
    handler_calls = []
    with_bidi_server(
      ->(channel:, **) do
        handler_calls << :invoked
        channel.close_send
      end,
      authorize: ->(_call) { false },
    ) do |server|
      client = Durababble::Rpc::Client.new(address: server.address)

      assert_raises(Durababble::Rpc::Unauthenticated) do
        client.call_bidi(worker_pool: "default", method: "chat", args: {}) { |channel| channel.receive }
      end
      assert_empty(handler_calls)
    end
  end

  # 3.14
  test "a missing bidi handler raises UnknownCommand" do
    with_bidi_server(nil) do |server|
      client = Durababble::Rpc::Client.new(address: server.address)

      assert_raises(Durababble::WorkflowRpc::UnknownCommand) do
        client.call_bidi(worker_pool: "default", method: "chat", args: {}) { |channel| channel.each { |_| } }
      end
    end
  end

  # 3.15
  test "resumes delivery after the peer idles past the poll window" do
    idle_gap = Durababble::Rpc::STREAM_POLL_TIMEOUT * 3
    with_bidi_server(->(channel:, **) do
      channel.send(:before_idle)
      sleep(idle_gap)
      channel.send(:after_idle)
      channel.close_send
    end) do |server|
      client = Durababble::Rpc::Client.new(address: server.address)

      values = nil
      client.call_bidi(worker_pool: "default", method: "chat", args: {}) do |channel|
        values = channel.each.to_a
      end

      assert_equal([:before_idle, :after_idle], values)
    end
  end

  # 3.16
  test "interleaves sends and receives without deadlock" do
    rounds = 50
    with_bidi_server(->(channel:, **) do
      while (msg = channel.receive)
        channel.send(msg * 2)
      end
    end) do |server|
      client = Durababble::Rpc::Client.new(address: server.address)

      results = []
      client.call_bidi(worker_pool: "default", method: "double", args: {}) do |channel|
        (1..rounds).each do |i|
          channel.send(i)
          results << channel.receive
        end
      end

      assert_equal((1..rounds).map { |i| i * 2 }, results)
    end
  end

  private

  def with_bidi_server(bidi_handler, **server_options)
    server = nil
    runner = lambda do |task|
      server = Durababble::Rpc::Server.new(
        node_id: "node-a",
        store:,
        bidi_handler:,
        port: 0,
        **server_options,
      )
      server.start_async(parent: task)
      yield server
    ensure
      server&.stop
    end

    if (task = Async::Task.current?)
      runner.call(task)
    else
      Async(&runner).wait
    end
  end

  # Low-level bidi caller used to drive server-side paths the high-level
  # `Client#call_bidi` cannot (e.g. a hand-built oversized open frame). Writes
  # the given frames, half-closes, then reads every response frame to EOF.
  def raw_grpc_call_bidi(address, frames_to_send)
    endpoint = Async::HTTP::Endpoint.parse("http://#{address}", protocol: Async::HTTP::Protocol::HTTP2)
    client = Async::HTTP::Client.new(endpoint, protocol: Async::HTTP::Protocol::HTTP2)
    service = Durababble::Rpc::Interface.new(Durababble::Rpc::SERVICE_NAME)
    request_body = Protocol::GRPC::Body::WritableBody.new(message_class: Durababble::Rpc::Messages::BidiFrame)
    frames_to_send.each { |frame| request_body.write(frame) }
    request_body.close_write
    headers = Protocol::GRPC::Methods.build_headers(metadata: {}, timeout: 5.0, content_type: "application/grpc+proto")
    response = client.call(Protocol::HTTP::Request["POST", service.path(:CallBidi), headers, request_body])
    readable = Protocol::GRPC::Body::ReadableBody.wrap(
      response,
      message_class: Durababble::Rpc::Messages::BidiFrame,
      encoding: response.headers["grpc-encoding"],
    )
    frames = []
    while (frame = readable&.read)
      frames << frame
    end
    frames
  ensure
    client&.close
  end

  def with_payload_limit(surface, value)
    configured = Durababble.instance_variable_defined?(:@payload_limits)
    previous = Durababble.instance_variable_get(:@payload_limits) if configured
    Durababble.payload_limits = { surface => value }
    yield
  ensure
    if configured
      Durababble.instance_variable_set(:@payload_limits, previous)
    elsif Durababble.instance_variable_defined?(:@payload_limits)
      Durababble.remove_instance_variable(:@payload_limits)
    end
  end

  def database_url
    backend_descriptor.database_url
  end
end
