# typed: false
# frozen_string_literal: true

require "digest"
require "json"
require "net/http"
require "securerandom"
require "socket"
require "uri"

require_relative "../test_helper"
require_relative "../../examples/websocket-bidi/guessing_game"
require_relative "../../examples/websocket-bidi/server"

class WebSocketBidiExampleTest < DurababbleTestCase
  test "serves the static guessing-game UI at GET /" do
    with_server do |base|
      response = Net::HTTP.get_response(URI("#{base}/"))
      assert_equal("200", response.code)
      assert_match(%r{text/html}, response.fetch("content-type"))
      assert_includes(response.body, "Guess the number")
      assert_includes(response.body, "/play")
    end
  end

  test "plays a full game over a WebSocket routed onto the bidi channel" do
    with_server do |base|
      uri = URI(base)
      socket = TCPSocket.new(uri.host, uri.port)
      ws_handshake(socket, uri.host, uri.port)

      welcome = JSON.parse(ws_read_text(socket))
      assert_equal("welcome", welcome.fetch("type"))
      low = welcome.fetch("low")
      high = welcome.fetch("high")

      verdict = nil
      attempts = 0
      until verdict == "correct"
        guess = (low + high) / 2
        ws_send_text(socket, JSON.dump({ "type" => "guess", "value" => guess }))

        frame = ws_read_text(socket)
        refute_nil(frame, "expected a verdict frame, got a closed channel")
        message = JSON.parse(frame)
        assert_equal("verdict", message.fetch("type"))
        assert_equal(guess, message.fetch("guess"))

        verdict = message.fetch("value")
        case verdict
        when "higher" then low = guess + 1
        when "lower" then high = guess - 1
        end

        attempts += 1
        assert_operator(attempts, :<=, 10, "binary search over 1..100 should converge within 10 guesses")
      end

      assert_equal("correct", verdict)
      assert_operator(attempts, :>=, 1)
    ensure
      socket&.close
    end
  end

  private

  def with_server
    backend = durababble_store_backends.first
    with_durababble_store(backend, "websocket_bidi", migrate: false) do
      port = pick_free_port
      server = WebSocketBidiExample::Server.new(
        host: "127.0.0.1",
        port: port,
        database_url: backend.database_url,
        schema: schema,
      )
      server_thread = Thread.new { server.run }
      wait_for_server!("127.0.0.1", port)
      yield "http://127.0.0.1:#{port}"
    ensure
      server&.close
      server_thread&.join(2)
      server_thread&.kill if server_thread&.alive?
    end
  end

  def pick_free_port
    server = TCPServer.new("127.0.0.1", 0)
    port = server.addr.fetch(1)
    server.close
    port
  end

  def wait_for_server!(host, port, timeout: 5)
    deadline = Time.now + timeout
    loop do
      socket = TCPSocket.new(host, port)
      socket.close
      return
    rescue Errno::ECONNREFUSED, Errno::ECONNRESET
      raise "server did not start on #{host}:#{port} within #{timeout}s" if Time.now >= deadline

      sleep(0.05)
    end
  end

  def ws_handshake(socket, host, port)
    key = [SecureRandom.random_bytes(16)].pack("m0")
    socket.write(
      "GET /play HTTP/1.1\r\n" \
        "Host: #{host}:#{port}\r\n" \
        "Upgrade: websocket\r\n" \
        "Connection: Upgrade\r\n" \
        "Sec-WebSocket-Key: #{key}\r\n" \
        "Sec-WebSocket-Version: 13\r\n" \
        "\r\n",
    )

    status_line = socket.gets
    assert_match(%r{\A HTTP/1\.1\ 101 }x, status_line.to_s, "expected a WebSocket upgrade, got #{status_line.inspect}")

    headers = {}
    while (line = socket.gets)
      line = line.chomp
      break if line.empty?

      name, value = line.split(":", 2)
      headers[name.downcase] = value.to_s.strip
    end

    expected = [Digest::SHA1.digest(key + WebSocketBidiExample::Server::WS_GUID)].pack("m0")
    assert_equal(expected, headers.fetch("sec-websocket-accept"))
  end

  # Client -> server frames must be masked per RFC 6455; payloads here are well
  # under 126 bytes so a single-byte length is always enough.
  def ws_send_text(socket, text)
    payload = text.b
    mask = SecureRandom.random_bytes(4)
    masked = payload.bytes.each_index.map { |i| payload.getbyte(i) ^ mask.getbyte(i % 4) }.pack("C*")
    socket.write([0x80 | 0x1, 0x80 | payload.bytesize].pack("C2") + mask + masked)
  end

  # Reads one server -> client text frame (unmasked), returning the UTF-8
  # payload, or nil on a close frame.
  def ws_read_text(socket)
    byte0, byte1 = read_exactly(socket, 2).bytes
    opcode = byte0 & 0x0F
    length = byte1 & 0x7F
    length = read_exactly(socket, 2).unpack1("n") if length == 126
    length = read_exactly(socket, 8).unpack1("Q>") if length == 127
    payload = length.zero? ? "".b : read_exactly(socket, length)
    return if opcode == 0x8

    payload.force_encoding("UTF-8")
  end

  def read_exactly(socket, count)
    buffer = +"".b
    while buffer.bytesize < count
      chunk = socket.read(count - buffer.bytesize)
      raise "unexpected EOF reading #{count} bytes from WebSocket" if chunk.nil?

      buffer << chunk
    end
    buffer
  end
end
