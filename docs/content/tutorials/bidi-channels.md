---
title: "Build A Live Bidirectional Channel"
linkTitle: "Bidirectional Channels"
weight: 30
---

# Build A Live Bidirectional Channel

This tutorial walks through `expose_bidi`, the durable-object feature that opens a live **bidirectional channel** between a caller and the object that owns a durable id. By the end you will have an object that plays a number-guessing game, and a tiny WebSocket server that routes a browser socket _straight onto that channel_ — so the frontend speaks a custom realtime protocol directly with the durable object, with nothing in between.

The finished version lives in [`examples/websocket-bidi`](https://github.com/harrymees/durababble-gamma/tree/main/examples/websocket-bidi) — open that directory in another tab if you want to compare while you read.

## Why A Live Conversation Needs Bidi

A durable object already has two ways to talk to a caller. `expose_command` is one-shot and durable: the caller sends a request, the object mutates state exactly-once and returns one reply. `expose_stream` is one-shot the other way: the object streams many values out to the caller. Neither fits a conversation where each side's next move _depends on_ what the other side just said.

A guessing game is exactly that shape. The browser's next guess depends on the verdict the object just sent; the object's next verdict depends on the guess the browser just made. That back-and-forth, over a single long-lived connection, is what `expose_bidi` is for. The channel stays open for the life of the conversation and both ends can `emit` and `receive` whenever they have something to say — which is also exactly what a WebSocket is: a long-lived duplex pipe. The two map onto each other one-to-one, and that is what this tutorial builds.

The secret number itself is still object-shaped, durable state — so we will seed it with a command and read it from inside the conversation.

## What We Are Building

Two files:

1. `guessing_game.rb` — a `Durababble::DurableObject` whose state holds the secret number and which exposes a bidi `play` conversation. This file defines the realtime protocol and knows nothing about WebSockets.
2. `server.rb` — a small HTTP/WebSocket server that hosts the object, arms a fresh game per connection, and bridges WebSocket frames onto the channel in both directions. This file is a dumb pipe and knows nothing about the game rules.

The protocol that flows over the channel is just JSON-ish hashes:

```text
object -> browser   { "type" => "welcome", "low" => 1, "high" => 100 }
browser -> object   { "type" => "guess",   "value" => 42 }
object -> browser   { "type" => "verdict", "value" => "higher" | "lower" | "correct", ... }
```

## Prerequisites

You should already have Durababble installed and a database the store can connect to. If not, follow [Installation](../install.md) first.

```ruby
require "durababble"
require "securerandom"
require "active_support/isolated_execution_state"

ActiveSupport::IsolatedExecutionState.isolation_level = :fiber

LOW = 1
HIGH = 100
```

The `:fiber` isolation level matters here: each WebSocket connection is handled on its own reactor fiber, and that setting gives each fiber its own ActiveRecord connection so concurrent players do not share one.

## Step 1: A Durable Object With A Secret

The object owns one piece of durable state — the number to guess — seeded by an `expose_command` so it is persisted exactly-once and dedupes on retries. A small `expose` query reports whether the game has been armed.

```ruby
class GuessingGame < Durababble::DurableObject
  object_type "guessing_game"

  def initialize_state
    { "secret" => nil }
  end

  expose_command def arm(secret)
    secret = Integer(secret)
    raise ArgumentError, "secret must be within #{LOW}..#{HIGH}" unless (LOW..HIGH).cover?(secret)

    update_state(current_state.merge("secret" => secret))
    { "armed" => true }
  end

  expose def armed?
    !current_state.fetch("secret").nil?
  end
end
```

Nothing here is new — this is an ordinary durable object. The interesting part is that this durable state is what the _live conversation_ will read.

## Step 2: A Bidirectional Play Method

`expose_bidi` registers a method that receives the live channel as its **first positional argument**. Inside the method you interleave `channel.receive` (block until the caller sends; `nil` once the caller half-closes) and `channel.emit` (push one value back). The handler runs in a **query context** — durable state is readable via `current_state`, but writes such as `update_state` raise — so per-conversation bookkeeping lives in plain locals.

```ruby
class GuessingGame < Durababble::DurableObject
  # ... object_type, initialize_state, arm, armed? from Step 1 ...

  expose_bidi def play(channel)
    secret = current_state.fetch("secret")
    raise "arm the game with #arm(n) before playing" if secret.nil?

    channel.emit({ "type" => "welcome", "low" => LOW, "high" => HIGH })

    attempts = 0
    while (message = channel.receive)
      next unless message["type"] == "guess"

      guess = Integer(message.fetch("value"))
      attempts += 1
      verdict =
        if guess < secret
          "higher"
        elsif guess > secret
          "lower"
        else
          "correct"
        end
      channel.emit({ "type" => "verdict", "value" => verdict, "guess" => guess, "attempts" => attempts })
      break if verdict == "correct"
    end
  end
end
```

Two things worth noticing. First, bidi lets either side speak first: the object opens with a server-driven `welcome` frame before it has received anything, then settles into a turn-based loop. Second, the `while (message = channel.receive)` loop is the whole protocol — park until the caller guesses, score it, emit the verdict, and stop once the caller is correct. Because `receive` returns `nil` when the caller half-closes, the same loop also exits cleanly if the player closes the browser tab mid-game.

Values you `emit` and `receive` cross the wire with the same serialization as command arguments, so keep them to plain JSON-ish data: strings, numbers, booleans, `nil`, arrays, and hashes. That is the same shape a browser's `JSON.parse`/`JSON.stringify` produces, which is what makes the WebSocket bridge in the next step a pure relay.

## Step 3: Bridging A WebSocket Onto The Channel

Now the transport. A caller opens a bidi by calling the exposed method on an object ref **with a block**. The channel is the only handle to the conversation, so the block is required, and the block runs on a reactor because `receive` parks a fiber.

The bridge runs two pumps concurrently: a reader task copies inbound WebSocket frames into `channel.emit`, and the block's own fiber copies `channel.receive` values out as WebSocket frames. Because the object's `emit`/`receive` calls _are_ the wire protocol, the browser talks to the durable object directly.

```ruby
def bridge(websocket, game)
  game.play do |channel|
    # WebSocket -> channel
    reader = Async::Task.current.async do
      while (frame = websocket.read_message)
        channel.emit(JSON.parse(frame))
      end
    rescue JSON::ParserError, IOError
      nil
    ensure
      channel.close_send                 # browser hung up -> half-close the channel
    end

    # channel -> WebSocket
    while (reply = channel.receive)
      websocket.write_text(JSON.dump(reply))
    end
  ensure
    reader&.stop
  end
end
```

The object half-closes after the winning verdict, which surfaces here as `channel.receive` returning `nil`; the browser closing the tab surfaces as `read_message` returning `nil`. Either way both pumps wind down and `game.play` returns. `close_send` is idempotent and `receive` returns `nil` stickily at EOF, so the two teardown directions converge cleanly without extra bookkeeping.

The `websocket` object here is a minimal RFC 6455 endpoint — just enough to carry single text frames and a close frame. The finished example implements it in about sixty lines in `server.rb`; the WebSocket framing is incidental to the durable-object story, so we will not reproduce it here.

## Step 4: Hosting And Accepting Connections

To host the object we use a `Worker`: it stands up the RPC server, wires the bidi dispatcher, and renews the object's lease. Called inside an `Async` block, `start` is non-blocking and attaches the worker to the current reactor, so the same block can both host the object and accept sockets. Each accepted connection gets its own fiber, its own game id, and its own random secret, seeded with the durable `arm` command before the channel opens.

```ruby
worker_pool = "websocket-bidi"

runtime = Durababble::Worker.new(
  workflows: [],
  objects: [GuessingGame],
  database_url:,
  schema:,
  worker_pool:,
  poll_interval: 0.05,
)

Async do |task|
  runtime.start
  tcp_server = TCPServer.new("127.0.0.1", 9294)

  loop do
    socket = tcp_server.accept
    task.async do
      websocket = WebSocket.new(socket)
      websocket.handshake(read_handshake_key(socket))

      object_id = SecureRandom.uuid
      secret = LOW + SecureRandom.random_number(HIGH)
      game = GuessingGame.at(object_id, store:, worker_pool:)
      game.arm(secret)                          # durable, exactly-once seed

      bridge(websocket, game)
    ensure
      websocket&.close
    end
  end
ensure
  runtime.shutdown
end
```

Seeding the secret with `arm` is the canonical pattern for combining bidi with state: the conversation is read-only, so any durable mutation it needs happens through an `expose_command` _outside_ the channel. The channel itself is reserved for the live protocol.

## Step 5: Running It

Run the server and open the printed URL in a browser:

```sh
examples/websocket-bidi/run-server.sh
```

```text
WebSocket bidi example listening on http://127.0.0.1:9294
```

The page connects a WebSocket to `/play`, the server arms a fresh game and opens the bidi channel, and the object's `welcome` frame primes the UI. Each guess you type is a `{ "type": "guess", "value": n }` frame that rides the WebSocket onto `channel.receive`; each verdict the object emits rides back out and updates the page. Open a second tab and you get a second game id with its own secret, hosted by the same object class on the same worker.

## Where To Go Next

Because a bidi conversation is pinned to whichever node holds the object's lease, losing that lease tears the conversation down with `Durababble::WorkflowRpc::StaleLease`. If the lease moves _before_ either side has exchanged a single frame, the caller transparently re-resolves the new owner once and reconnects, so a hand-off that lands in the gap between resolving the owner and serving the call is invisible. Once any frame has crossed — the conversation is no longer idempotent — a `StaleLease` propagates so the caller can decide how to recover. In the example the bridge lets it close the WebSocket, and the browser reconnects onto the new owner with a fresh game.

The real [`examples/websocket-bidi`](https://github.com/harrymees/durababble-gamma/tree/main/examples/websocket-bidi) is the same object and the same bridge, wrapped in a runnable server with a database bootstrap, a complete RFC 6455 WebSocket endpoint, and a static web UI. From here, useful directions:

- Hold richer per-conversation state in locals: a wizard that walks a caller through steps, a negotiation that converges on a price, or an agent loop that streams partial tool calls and waits for approval between turns.
- Split hosting across nodes. The WebSocket-terminating process and the lease owner can be different nodes; the channel runs over the same h2c RPC transport, and the lease-loss handling above is what makes a hand-off survivable.
- Combine bidi with commands. The conversation is read-only, so when a turn needs to durably mutate state, have the caller (or a workflow) issue an `expose_command` for that turn and keep the channel for the live negotiation around it — exactly as `arm` seeds the secret here.
