# typed: false
# frozen_string_literal: true

require "async"
require "timeout"
require_relative "../test_helper"

# Send/receive unit semantics for `Rpc::BidiChannel` over two injected in-memory
# ports, no transport and no DB. The channel is symmetric, so a single port
# double serves as both a send sink (`write`/`close_write`/`closed?`) and a
# receive source (`read`, nil at EOF). `receive`/`each` require a reactor, so
# those tests run inside `Sync { }`.
class DurababbleBidiChannelTest < DurababbleTestCase
  BidiChannel = Durababble::Rpc::BidiChannel
  BidiFrame = Durababble::Rpc::Messages::BidiFrame
  RemoteError = Durababble::Rpc::Messages::RemoteError

  # FIFO port double. `write` appends (and records for assertions); `read` pops
  # the front, returning `nil` when drained (clean EOF). Two channels wired
  # tail-to-tail share a pair of these (one per direction).
  class InMemoryPort
    attr_reader :written

    def initialize(inbound = [])
      @buffer = inbound.dup
      @written = []
      @write_closed = false
    end

    def write(frame)
      raise IOError, "bidi port written after close_write" if @write_closed

      @written << frame
      @buffer << frame
      frame
    end

    def close_write
      @write_closed = true
    end

    def closed?
      @write_closed
    end

    def read
      @buffer.shift
    end
  end

  test "emit writes a value frame to the send port" do
    send_port = InMemoryPort.new
    channel = BidiChannel.new(send_port:, recv_port: InMemoryPort.new)

    channel.emit("hello")

    assert_equal 1, send_port.written.length
    frame = send_port.written.first
    assert_equal :value, frame.kind
    assert_equal "hello", frame.value
  end

  test "emit returns the value and << chains" do
    send_port = InMemoryPort.new
    channel = BidiChannel.new(send_port:, recv_port: InMemoryPort.new)

    assert_equal "a", channel.emit("a")
    chained = channel << "b"

    assert_same channel, chained
    assert_equal ["a", "b"], send_port.written.map(&:value)
  end

  test "receive returns the next inbound value" do
    recv_port = InMemoryPort.new([BidiFrame.new(kind: :value, value: "first")])
    channel = BidiChannel.new(send_port: InMemoryPort.new, recv_port:)

    assert_equal "first", Sync { channel.receive }
  end

  test "receive returns nil at clean EOF" do
    channel = BidiChannel.new(send_port: InMemoryPort.new, recv_port: InMemoryPort.new)

    Sync do
      assert_nil channel.receive
      assert_nil channel.receive # idempotent: the EOF latch short-circuits
      assert channel.eof?
    end
  end

  test "receive re-raises a terminal error frame" do
    error_frame = BidiFrame.new(
      kind: :error,
      error: RemoteError.new(
        klass: "Durababble::WorkflowRpc::StaleLease",
        message: "lease moved away",
        backtrace: ["a.rb:1"],
      ),
    )
    channel = BidiChannel.new(send_port: InMemoryPort.new, recv_port: InMemoryPort.new([error_frame]))

    error = Sync do
      assert_raises(Durababble::WorkflowRpc::StaleLease) { channel.receive }
    end

    assert_match(/lease moved away/, error.message)
    assert channel.eof?
  end

  test "each yields every value then stops at EOF" do
    frames = [
      BidiFrame.new(kind: :value, value: 1),
      BidiFrame.new(kind: :value, value: 2),
      BidiFrame.new(kind: :value, value: 3),
    ]
    channel = BidiChannel.new(send_port: InMemoryPort.new, recv_port: InMemoryPort.new(frames))

    collected = []
    result = Sync { channel.each { |v| collected << v } }

    assert_equal [1, 2, 3], collected
    assert_same channel, result

    enum = BidiChannel.new(send_port: InMemoryPort.new, recv_port: InMemoryPort.new).each
    assert_kind_of Enumerator, enum
  end

  test "close_send half-closes the send direction and aliases close_write" do
    send_port = InMemoryPort.new
    recv_port = InMemoryPort.new([BidiFrame.new(kind: :value, value: "late")])
    channel = BidiChannel.new(send_port:, recv_port:)

    channel.close_send
    assert send_port.closed?
    assert_raises(BidiChannel::Closed) { channel.emit("nope") }
    assert_equal "late", Sync { channel.receive } # receive still works after half-close

    other = BidiChannel.new(send_port: InMemoryPort.new, recv_port: InMemoryPort.new)
    other.close_write # alias
    assert_raises(BidiChannel::Closed) { other.emit("nope") }
  end

  test "emit after close_send raises a closed error" do
    channel = BidiChannel.new(send_port: InMemoryPort.new, recv_port: InMemoryPort.new)
    channel.close_send

    error = assert_raises(BidiChannel::Closed) { channel.emit("x") }
    assert_match(/closed bidi channel/, error.message)
  end

  test "closed? reflects both directions being done" do
    channel = BidiChannel.new(send_port: InMemoryPort.new, recv_port: InMemoryPort.new)

    refute channel.closed?
    channel.close_send
    refute channel.closed? # send closed, but receive not yet at EOF

    Sync do
      assert_nil channel.receive
      assert channel.closed?
    end
  end

  test "cancelled? reflects the send port being closed/reset" do
    send_port = InMemoryPort.new
    channel = BidiChannel.new(send_port:, recv_port: InMemoryPort.new)

    refute channel.cancelled?
    send_port.close_write # transport reset the body out from under us
    assert channel.cancelled?
  end

  test "receive off the reactor raises NotOnReactor" do
    channel = BidiChannel.new(
      send_port: InMemoryPort.new,
      recv_port: InMemoryPort.new([BidiFrame.new(kind: :value, value: "x")]),
    )

    assert_raises(Durababble::ResultStream::NotOnReactor) { channel.receive }
  end

  test "emit and receive round-trip through a paired in-memory channel" do
    a_to_b = InMemoryPort.new
    b_to_a = InMemoryPort.new
    client = BidiChannel.new(send_port: a_to_b, recv_port: b_to_a)
    server = BidiChannel.new(send_port: b_to_a, recv_port: a_to_b)

    Sync do
      client.emit("ping")
      assert_equal "ping", server.receive
      server.emit("pong")
      assert_equal "pong", client.receive

      client.close_send
      assert_nil server.receive
      assert server.eof?

      server.close_send
      assert_nil client.receive
      assert client.eof?
    end
  end

  test "interaction count increments on emit and receive for bounded re-resolve" do
    sender = BidiChannel.new(send_port: InMemoryPort.new, recv_port: InMemoryPort.new)
    refute sender.interacted?
    sender.emit("x")
    assert sender.interacted?

    receiver = BidiChannel.new(
      send_port: InMemoryPort.new,
      recv_port: InMemoryPort.new([BidiFrame.new(kind: :value, value: "y")]),
    )
    refute receiver.interacted?
    Sync { receiver.receive }
    assert receiver.interacted?
  end

  test "nil values are transmissible and distinct from EOF" do
    a_to_b = InMemoryPort.new
    client = BidiChannel.new(send_port: a_to_b, recv_port: InMemoryPort.new)
    server = BidiChannel.new(send_port: InMemoryPort.new, recv_port: a_to_b)

    client.emit(nil) # a real nil value, not a half-close
    frame = a_to_b.written.first
    assert_equal :value, frame.kind
    assert_nil frame.value

    Sync do
      assert_nil server.receive # the transmitted nil value...
      refute server.eof?        # ...is NOT end-of-stream

      client.close_send
      assert_nil server.receive # now the genuine EOF
      assert server.eof?
    end
  end
end
