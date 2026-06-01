# WebSocket over a durable bidi channel

This example routes a browser **WebSocket** straight onto a durable object's **bidirectional channel** (`expose_bidi`), so the frontend speaks a custom realtime protocol directly with the durable object that owns its state. There is no message bus, no polling, and no per-message database write on the read path — the object's `emit`/`receive` calls _are_ the wire protocol.

Where `expose_command` is one-shot request/response and `expose_stream` is one-shot server-to-caller streaming, `expose_bidi` lets both sides send and receive over the same channel for the life of a conversation. That maps cleanly onto a WebSocket, which is also a long-lived duplex pipe.

The demo is a number-guessing game. The secret number is durable object state; a whole play-through is one live duplex conversation:

```text
object -> browser   { "type": "welcome", "low": 1, "high": 100 }
browser -> object   { "type": "guess",   "value": 42 }
object -> browser   { "type": "verdict", "value": "higher" | "lower" | "correct", ... }
```

Read `guessing_game.rb` first — it defines that protocol and knows nothing about WebSockets. Then read `server.rb`, which is a dumb pipe: it accepts a WebSocket, arms a fresh game, and bridges frames between the socket and the channel in both directions.

## Run it

```sh
examples/websocket-bidi/run-server.sh
```

That boots an in-process worker hosting the object and an HTTP/WebSocket server. Open the printed URL (default `http://127.0.0.1:9294`) in a browser and play. Each browser tab gets its own game id and its own secret.

You can also run it manually against any MySQL the test suite uses:

```sh
mise exec -- env \
  DURABABBLE_DATABASE_URL=mysql://root@127.0.0.1:3306/sidekick_server_test \
  DURABABBLE_SCHEMA=durababble_websocket_bidi_dev \
  bundle exec ruby examples/websocket-bidi/server.rb
```

Useful environment variables:

```sh
WEBSOCKET_BIDI_HOST=127.0.0.1
WEBSOCKET_BIDI_PORT=9294
DURABABBLE_DATABASE_URL=mysql://root@127.0.0.1:3306/sidekick_server_test
DURABABBLE_SCHEMA=durababble_websocket_bidi_dev
```

## When to reach for `expose_bidi`

| Macro | Shape | Use it for |
| --- | --- | --- |
| `expose_command` | caller → object, one reply, **durable** | mutating state exactly-once (idempotency keys, retries) |
| `expose` (query) | caller → object, one reply, read-only | reading a snapshot of durable state |
| `expose_stream` | object → caller, many values | tailing/streaming results out of an object |
| `expose_bidi` | caller ↔ object, many values **both ways** | interactive sessions where each side reacts to the other |

Reach for `expose_bidi` when a single request/response is not enough because the next thing one side says _depends on_ what the other side just said — a realtime protocol over a WebSocket, an interactive negotiation, a guided wizard, a live agent loop, or any protocol with turns.

## The object side

An `expose_bidi` method receives the live channel as its **first positional argument**; any declared positional/keyword arguments follow it and are sent by the caller. `guessing_game.rb` defines the whole protocol:

```ruby
class GuessingGame < Durababble::DurableObject
  object_type "guessing_game"

  expose_bidi def play(channel)
    secret = current_state.fetch("secret")              # durable state is READABLE here
    channel.emit({ "type" => "welcome", "low" => LOW, "high" => HIGH })

    attempts = 0
    while (message = channel.receive)                   # parks until the browser sends; nil at hang-up
      next unless message["type"] == "guess"

      guess = Integer(message.fetch("value"))
      attempts += 1
      verdict = guess < secret ? "higher" : (guess > secret ? "lower" : "correct")
      channel.emit({ "type" => "verdict", "value" => verdict, "guess" => guess, "attempts" => attempts })
      break if verdict == "correct"
    end
  end
end
```

The channel mirrors a socket-like duplex:

- `channel.emit(value)` / `channel << value` — push one value to the peer. `emit` returns the value; `<<` returns the channel so it chains.
- `channel.receive` — block until the next value arrives; returns `nil` at a clean half-close (and re-raises a terminal error from the peer).
- `channel.each { |v| ... }` — yield each value until the peer half-closes; with no block it returns an `Enumerator`.
- `channel.close_send` / `close_write` — half-close _this_ side's send direction. The receive direction stays open so trailing values still arrive. Returning from the handler half-closes automatically.
- `channel.cancelled?` — true once this side half-closed _or_ the transport reset under you (peer hung up, or this node lost the lease). Use it as a poll-loop guard.

### Two things to keep in mind

**Bidi runs in a query context.** Like `expose_stream`, the handler holds the object's exclusive lease but may only _read_ durable state (`current_state`). Calling `update_state` raises. Per-conversation bookkeeping lives in plain local variables (the attempt tally in `play` is just a local). If a turn needs to durably mutate state, call an `expose_command` for that turn from outside the conversation — that is exactly how `server.rb` seeds the secret, with `arm` before opening the channel.

**`receive` needs a reactor.** It parks the fiber, so it must run on the async reactor. Inside an exposed method on a hosted object you are always already on one. On the caller side, drive the channel from within `Async { }` / `Sync { }`. Off-reactor `receive` raises `NotOnReactor`.

## The caller side: bridging a WebSocket

A caller opens a bidi by calling the exposed method on an object ref **with a block**. The channel is the only handle to the conversation, so the block is required. `server.rb` opens the channel and runs two pumps so the browser and the object talk through it with nothing in between:

```ruby
game = GuessingGame.at(object_id, store:, worker_pool: "websocket-bidi")
game.arm(secret)                                  # durable, exactly-once seed

game.play do |channel|
  # WebSocket -> channel: copy each inbound frame in as a channel value.
  reader = Async::Task.current.async do
    while (frame = websocket.read_message)
      channel.emit(JSON.parse(frame))
    end
  ensure
    channel.close_send                            # browser hung up -> half-close the channel
  end

  # channel -> WebSocket: copy each value the object emits out as a frame.
  while (reply = channel.receive)
    websocket.write_text(JSON.dump(reply))
  end
ensure
  reader&.stop
end
```

The object half-closes after the winning verdict, which surfaces here as `channel.receive` returning `nil`; the browser closing the tab surfaces as `read_message` returning `nil`. Either way both pumps wind down and `game.play` returns.

Values cross the wire with the same serialization as command arguments and results, so the protocol sticks to plain JSON-ish data (strings, numbers, booleans, nil, arrays, hashes) — which is also exactly what a browser's `JSON.parse`/`JSON.stringify` produces.

## Hosting

`expose_bidi` is object-only and routes to whichever node holds the object's unified lease, just like an object stream. A `WorkerRuntime` is all you need to host one — it stands up the RPC server, wires the bidi dispatcher, and renews the lease:

```ruby
runtime = Durababble::WorkerRuntime.new(
  workflows: [],
  objects: [GuessingGame],
  database_url:,
  schema:,
  worker_pool: "websocket-bidi",
)

Async do
  runtime.start                       # non-blocking: spawns the worker on this reactor
  # … accept WebSockets and open bidi conversations against GuessingGame.at(id) …
ensure
  runtime.shutdown
end
```

In this single-process example the WebSocket server and the object host share a reactor, so the bidi routes over loopback to the resident instance the runtime owns. In a real deployment the WebSocket-terminating node and the object owner can be different processes; the channel runs over the same h2c RPC transport either way, so the same frontend protocol survives the object's lease living on another node.

### Lease loss

Because a conversation is pinned to the lease holder, losing the lease tears it down with `Durababble::WorkflowRpc::StaleLease`. If the lease moves _before_ either side has sent or received a single frame, the caller transparently re-resolves the new owner once and reconnects — a hand-off that lands in the gap between resolving the owner and the server taking the lease is invisible to you. Once any frame has crossed (the conversation is no longer idempotent), a `StaleLease` propagates to the caller so it can decide how to recover — here the bridge lets it close the WebSocket, and the browser reconnects onto the new owner with a fresh game. Inside the handler, a `receive` parked on a slow peer still unblocks promptly on lease loss rather than stranding the fiber.
