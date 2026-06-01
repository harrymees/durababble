# typed: false
# frozen_string_literal: true

require "digest"
require "json"
require "securerandom"
require "socket"
require "uri"

require_relative "guessing_game"

module WebSocketBidiExample
  # Routes a browser WebSocket straight onto a durable-object bidi channel. The
  # realtime protocol — `welcome`, `guess`, `verdict` JSON frames — is defined by
  # `GuessingGame#play` (see guessing_game.rb); this server is a dumb pipe. Each
  # accepted connection gets a fresh game id, arms it with a random secret, opens
  # a bidi `play` conversation, and bridges WebSocket frames <-> channel values
  # in both directions until either side hangs up.
  #
  # Two pumps run concurrently per connection, each with a single writer so no
  # locking is needed: a reader task copies inbound WebSocket frames into
  # `channel.emit`, and the main fiber copies `channel.receive` values out as
  # WebSocket frames. Because the object's `emit`/`receive` calls *are* the wire
  # protocol, the frontend talks to the durable object with nothing in between.
  class Server
    OBJECT_WORKER_POOL = "websocket-bidi"
    WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

    def initialize(host:, port:, database_url:, schema:)
      @host = host
      @port = port
      @store = Durababble::Store.connect(database_url:, schema:)
      @store.migrate!
      @runtime = Durababble::WorkerRuntime.new(
        workflows: [],
        objects: [GuessingGame],
        database_url:,
        schema:,
        worker_pool: OBJECT_WORKER_POOL,
        poll_interval: 0.05,
      )
      @tcp_server = TCPServer.new(@host, @port)
    end

    def url
      "http://#{@host}:#{@tcp_server.addr.fetch(1)}"
    end

    def run
      Async do |task|
        @runtime.start
        puts "WebSocket bidi example listening on #{url}"
        loop do
          socket = @tcp_server.accept
          task.async { handle(socket) }
        end
      rescue IOError
        nil
      ensure
        @runtime&.shutdown
      end
    rescue Interrupt, IOError
      nil
    ensure
      close
    end

    def close
      @tcp_server.close unless @tcp_server.closed?
      @store&.close
    rescue IOError
      nil
    end

    private

    def handle(socket)
      request_line = socket.gets&.strip
      return unless request_line

      method, raw_path, = request_line.split(" ")
      headers = read_headers(socket)
      path = URI.parse(raw_path).path

      if path == "/play" && headers["upgrade"]&.downcase == "websocket"
        play_websocket(socket, headers)
      elsif method == "GET" && path == "/"
        write_response(socket, 200, "text/html; charset=utf-8", html)
      else
        write_response(socket, 404, "text/plain; charset=utf-8", "not found")
      end
    rescue StandardError
      nil
    ensure
      socket.close unless socket.closed?
    end

    def read_headers(socket)
      headers = {}
      while (line = socket.gets)
        line = line.chomp
        break if line.empty?

        key, value = line.split(":", 2)
        headers[key.downcase] = value.to_s.strip
      end
      headers
    end

    def play_websocket(socket, headers)
      websocket = WebSocket.new(socket)
      websocket.handshake(headers.fetch("sec-websocket-key"))
      object_id = SecureRandom.uuid
      secret = LOW + SecureRandom.random_number(HIGH)
      game = GuessingGame.at(object_id, store: @store, worker_pool: OBJECT_WORKER_POOL)
      game.arm(secret)
      bridge(websocket, game)
    rescue KeyError, Durababble::WorkflowRpc::Error
      nil
    ensure
      websocket&.close
    end

    # Pure relay: one fiber pumps WebSocket -> channel, the block's own fiber
    # pumps channel -> WebSocket. The object half-closes after the winning
    # verdict, which surfaces here as `channel.receive` returning nil; the
    # browser hanging up surfaces as `read_message` returning nil. Either way
    # both pumps wind down and `game.play` returns.
    def bridge(websocket, game)
      game.play do |channel|
        reader = Async::Task.current.async do
          while (frame = websocket.read_message)
            channel.emit(JSON.parse(frame))
          end
        rescue JSON::ParserError, IOError
          nil
        ensure
          channel.close_send
        end

        while (reply = channel.receive)
          websocket.write_text(JSON.dump(reply))
        end
      ensure
        reader&.stop
      end
    end

    def write_response(socket, status, content_type, body)
      reason = { 200 => "OK", 404 => "Not Found" }.fetch(status, "OK")
      socket.write("HTTP/1.1 #{status} #{reason}\r\n")
      socket.write("Content-Type: #{content_type}\r\n")
      socket.write("Content-Length: #{body.bytesize}\r\n")
      socket.write("Cache-Control: no-store\r\n")
      socket.write("Connection: close\r\n")
      socket.write("\r\n")
      socket.write(body)
    end

    def html
      <<~HTML
        <!doctype html>
        <html lang="en">
        <head>
          <meta charset="utf-8">
          <meta name="viewport" content="width=device-width, initial-scale=1">
          <title>WebSocket over a durable bidi channel</title>
          <style>
            :root {
              color-scheme: light;
              --bg: #f6f5f0;
              --ink: #20242b;
              --muted: #667085;
              --line: #d9d6ca;
              --panel: #ffffff;
              --accent: #0f766e;
              --soft: #eef6f2;
              --win: #0f766e;
              --danger: #b42318;
            }

            * { box-sizing: border-box; }

            body {
              margin: 0;
              min-height: 100vh;
              display: flex;
              align-items: flex-start;
              justify-content: center;
              background: var(--bg);
              color: var(--ink);
              font: 15px/1.5 system-ui, -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif;
              padding: 40px 16px;
            }

            .card {
              width: min(520px, 100%);
              background: var(--panel);
              border: 1px solid var(--line);
              border-radius: 12px;
              padding: 22px;
            }

            h1 { margin: 0 0 4px; font-size: 19px; }
            p.sub { margin: 0 0 18px; color: var(--muted); font-size: 13px; }

            .prompt {
              padding: 12px 14px;
              border: 1px dashed var(--line);
              border-radius: 8px;
              background: var(--soft);
              margin-bottom: 14px;
              min-height: 22px;
            }

            .row { display: flex; gap: 8px; }

            input {
              flex: 1;
              border: 1px solid var(--line);
              border-radius: 8px;
              padding: 10px 12px;
              font: inherit;
            }

            button {
              border: 0;
              border-radius: 8px;
              padding: 10px 16px;
              font: inherit;
              font-weight: 650;
              color: #fff;
              background: var(--accent);
              cursor: pointer;
            }

            button:disabled { opacity: 0.5; cursor: not-allowed; }
            button.secondary { background: #eef0eb; color: var(--ink); }

            .log {
              margin-top: 16px;
              display: flex;
              flex-direction: column;
              gap: 6px;
              max-height: 320px;
              overflow-y: auto;
            }

            .entry {
              display: flex;
              justify-content: space-between;
              gap: 10px;
              padding: 7px 10px;
              border: 1px solid var(--line);
              border-radius: 8px;
              background: #fafaf6;
              font-variant-numeric: tabular-nums;
            }

            .entry .verdict { color: var(--muted); }
            .entry.correct { border-color: var(--win); background: #e7f4f0; }
            .entry.correct .verdict { color: var(--win); font-weight: 650; }

            .status { margin-top: 14px; font-size: 13px; color: var(--muted); }
            .status.error { color: var(--danger); }
          </style>
        </head>
        <body>
          <main class="card">
            <h1>Guess the number</h1>
            <p class="sub">Each guess is a JSON frame sent over a WebSocket that is piped straight onto a durable object's <code>expose_bidi</code> channel. The object scores it and streams a verdict back over the same channel.</p>

            <div class="prompt" id="prompt">Connecting…</div>

            <div class="row">
              <input id="guess" type="number" placeholder="your guess" autocomplete="off" disabled>
              <button id="guess-btn" disabled>Guess</button>
            </div>

            <div class="log" id="log"></div>

            <p class="status" id="status"></p>
            <button id="new-btn" class="secondary" style="margin-top:12px; display:none">New game</button>
          </main>

          <script>
            const $ = (id) => document.getElementById(id);
            const promptNode = $("prompt");
            const guessInput = $("guess");
            const guessBtn = $("guess-btn");
            const logNode = $("log");
            const statusNode = $("status");
            const newBtn = $("new-btn");

            let socket = null;

            function setStatus(text, isError) {
              statusNode.textContent = text;
              statusNode.className = isError ? "status error" : "status";
            }

            function setPlaying(playing) {
              guessInput.disabled = !playing;
              guessBtn.disabled = !playing;
              if (playing) guessInput.focus();
            }

            function addEntry(guess, verdict) {
              const entry = document.createElement("div");
              entry.className = "entry" + (verdict === "correct" ? " correct" : "");
              const label = { higher: "go higher ⬆", lower: "go lower ⬇", correct: "correct! 🎉" }[verdict];
              const left = document.createElement("span");
              left.textContent = "guessed " + guess;
              const right = document.createElement("span");
              right.className = "verdict";
              right.textContent = label;
              entry.append(left, right);
              logNode.append(entry);
              logNode.scrollTop = logNode.scrollHeight;
            }

            function handle(message) {
              if (message.type === "welcome") {
                promptNode.textContent = `I'm thinking of a number between ${message.low} and ${message.high}.`;
                guessInput.min = message.low;
                guessInput.max = message.high;
                setPlaying(true);
                setStatus("");
              } else if (message.type === "verdict") {
                addEntry(message.guess, message.value);
                if (message.value === "correct") {
                  promptNode.textContent = `Got it in ${message.attempts} ${message.attempts === 1 ? "guess" : "guesses"}!`;
                  setPlaying(false);
                } else {
                  setStatus(`${message.attempts} guess${message.attempts === 1 ? "" : "es"} so far.`);
                }
              }
            }

            function connect() {
              logNode.replaceChildren();
              newBtn.style.display = "none";
              promptNode.textContent = "Connecting…";
              const proto = location.protocol === "https:" ? "wss:" : "ws:";
              socket = new WebSocket(`${proto}//${location.host}/play`);
              socket.onmessage = (event) => handle(JSON.parse(event.data));
              socket.onerror = () => setStatus("WebSocket error.", true);
              socket.onclose = () => {
                setPlaying(false);
                newBtn.style.display = "inline-block";
              };
            }

            function sendGuess() {
              const value = Number(guessInput.value);
              if (!Number.isInteger(value)) {
                setStatus("Enter a whole number.", true);
                return;
              }
              socket.send(JSON.stringify({ type: "guess", value }));
              guessInput.value = "";
              guessInput.focus();
            }

            guessBtn.addEventListener("click", sendGuess);
            guessInput.addEventListener("keydown", (event) => {
              if (event.key === "Enter") sendGuess();
            });
            newBtn.addEventListener("click", connect);

            connect();
          </script>
        </body>
        </html>
      HTML
    end

    # A deliberately minimal RFC 6455 server endpoint: just enough to carry the
    # JSON protocol frames a browser sends. It handles single (unfragmented) text
    # frames and a close frame; it does not implement fragmentation, ping/pong,
    # or extensions. That keeps every socket write on one fiber — the handshake
    # before the pumps start, data frames from the writer pump, and the close
    # frame after both pumps wind down — so no write locking is needed.
    class WebSocket
      OP_TEXT = 0x1
      OP_CLOSE = 0x8

      def initialize(socket)
        @socket = socket
        @closed = false
      end

      def handshake(key)
        accept = [Digest::SHA1.digest(key + WS_GUID)].pack("m0")
        @socket.write(
          "HTTP/1.1 101 Switching Protocols\r\n" \
            "Upgrade: websocket\r\n" \
            "Connection: Upgrade\r\n" \
            "Sec-WebSocket-Accept: #{accept}\r\n" \
            "\r\n",
        )
      end

      # Returns the next text message as a UTF-8 String, or nil once the peer
      # closes the connection (close frame or socket EOF). Non-text frames are
      # skipped.
      def read_message
        loop do
          frame = read_frame
          return if frame.nil?

          opcode, payload = frame
          return payload.force_encoding("UTF-8") if opcode == OP_TEXT
          return if opcode == OP_CLOSE
        end
      end

      def write_text(text)
        write_frame(OP_TEXT, text.to_s.b)
      end

      def close
        return if @closed

        @closed = true
        write_frame(OP_CLOSE, "".b)
        @socket.close unless @socket.closed?
      rescue IOError
        nil
      end

      private

      def read_frame
        header = read_exactly(2)
        return if header.nil?

        byte0, byte1 = header.bytes
        opcode = byte0 & 0x0F
        masked = byte1.anybits?(0x80)
        length = byte1 & 0x7F
        length = read_exactly(2).unpack1("n") if length == 126
        length = read_exactly(8).unpack1("Q>") if length == 127

        mask = masked ? read_exactly(4).bytes : nil
        payload = length.zero? ? "".b : read_exactly(length)
        return if payload.nil?

        [opcode, mask ? unmask(payload, mask) : payload]
      end

      def unmask(payload, mask)
        bytes = payload.bytes
        bytes.each_index { |i| bytes[i] ^= mask[i % 4] }
        bytes.pack("C*")
      end

      def write_frame(opcode, payload)
        length = payload.bytesize
        header = [0x80 | opcode].pack("C")
        header +=
          if length < 126
            [length].pack("C")
          elsif length < 65_536
            [126, length].pack("Cn")
          else
            [127, length].pack("CQ>")
          end
        @socket.write(header + payload)
      end

      def read_exactly(count)
        buffer = +"".b
        while buffer.bytesize < count
          chunk = @socket.read(count - buffer.bytesize)
          return if chunk.nil?

          buffer << chunk
        end
        buffer
      end
    end
  end
end

if $PROGRAM_NAME == __FILE__
  host = ENV.fetch("WEBSOCKET_BIDI_HOST", "127.0.0.1")
  port = Integer(ENV.fetch("WEBSOCKET_BIDI_PORT", "9294"))
  database_url = ENV.fetch("DURABABBLE_DATABASE_URL", Durababble.default_database_url)
  schema = ENV.fetch("DURABABBLE_SCHEMA") do
    Durababble.workspace_schema(__dir__, prefix: "durababble_websocket_bidi")
  end
  server = WebSocketBidiExample::Server.new(host:, port:, database_url:, schema:)
  server.run
end
