# Bidirectional channels with `expose_bidi`

This example is a tutorial for `expose_bidi`, the durable-object feature that opens a **bidirectional channel** between a caller and the object that owns a durable id. Where `expose_command` is one-shot request/response and `expose_stream` is one-shot server-to-caller streaming, `expose_bidi` lets both sides send and receive over the same channel for the life of a conversation.

The example is a number-guessing game. The secret number is durable object state; a single play-through is a live duplex conversation. Read `guessing_game.rb` top to bottom — it is short and self-contained — then run it.

## Run it

```sh
examples/guessing-game/run.sh
```

That boots an in-process worker that hosts the object, arms a game with a random secret, plays it via binary search, and streams a countdown. You should see:

```text
armed the game with a secret in 1..100
guessed 26 in 6 attempts via binary search
countdown: 5 4 3 2 1 liftoff
```

You can also run it manually against any MySQL the test suite uses:

```sh
mise exec -- env \
  DURABABBLE_DATABASE_URL=mysql://root@127.0.0.1:3306/sidekick_server_test \
  DURABABBLE_SCHEMA=durababble_guessing_game_dev \
  bundle exec ruby examples/guessing-game/guessing_game.rb
```

## When to reach for `expose_bidi`

| Macro | Shape | Use it for |
| --- | --- | --- |
| `expose_command` | caller → object, one reply, **durable** | mutating state exactly-once (idempotency keys, retries) |
| `expose` (query) | caller → object, one reply, read-only | reading a snapshot of durable state |
| `expose_stream` | object → caller, many values | tailing/streaming results out of an object |
| `expose_bidi` | caller ↔ object, many values **both ways** | interactive sessions where each side reacts to the other |

Reach for `expose_bidi` when a single request/response is not enough because the next thing one side says *depends on* what the other side just said — interactive negotiation, a guided wizard, a live agent loop, or any protocol with turns.

## The object side

An `expose_bidi` method receives the live channel as its **first positional argument**; any declared positional/keyword arguments follow it and are sent by the caller:

```ruby
class GuessingGame < Durababble::DurableObject
  object_type "guessing_game"

  # caller-driven: receive a guess, send back a verdict, repeat
  expose_bidi def play(channel)
    secret = current_state.fetch("secret")     # durable state is READABLE here
    while (guess = channel.receive)             # parks until the caller sends; nil at half-close
      verdict = guess < secret ? "higher" : (guess > secret ? "lower" : "correct")
      channel.send(verdict)
      break if verdict == "correct"
    end
  end

  # server-driven: push values, then return to half-close
  expose_bidi def countdown(channel, from:)
    Integer(from).downto(1) { |n| channel.send(n) }
    channel.send("liftoff")
  end
end
```

The channel mirrors a socket-like duplex:

- `channel.send(value)` / `channel.emit(value)` / `channel << value` — push one value to the peer. `send` returns the value; `<<` returns the channel so it chains.
- `channel.receive` — block until the next value arrives; returns `nil` at a clean half-close (and re-raises a terminal error from the peer).
- `channel.each { |v| ... }` — yield each value until the peer half-closes; with no block it returns an `Enumerator`.
- `channel.close_send` / `close_write` — half-close *this* side's send direction. The receive direction stays open so trailing values still arrive. Returning from the handler half-closes automatically.
- `channel.cancelled?` — true once this side half-closed *or* the transport reset under you (peer hung up, or this node lost the lease). Use it as a poll-loop guard.

### Two things to keep in mind

**Bidi runs in a query context.** Like `expose_stream`, the handler holds the object's exclusive lease but may only *read* durable state (`current_state`). Calling `update_state` raises. Per-conversation bookkeeping lives in plain local variables (the attempt tally in `play` is just a local). If a turn needs to durably mutate state, call an `expose_command` for that turn from outside the conversation, or model the mutation as a command.

**`receive` needs a reactor.** It parks the fiber, so it must run on the async reactor. Inside an exposed method on a hosted object you are always already on one. On the caller side, drive the channel from within `Async { }` / `Sync { }` (the example's `Async do … end` provides it). Off-reactor `receive` raises `NotOnReactor`.

## The caller side

A caller opens a bidi by calling the exposed method on an object ref **with a block**. The channel is the only handle to the conversation, so the block is required — and whatever the block returns becomes the return value of the call, exactly like an ordinary method:

```ruby
game = GuessingGame.at("table-1", store:, worker_pool: "guessing-game")

result = game.play do |channel|
  low, high, attempts = 1, 100, 0
  loop do
    guess = (low + high) / 2
    channel.send(guess)
    attempts += 1
    case channel.receive
    when "higher" then low = guess + 1
    when "lower"  then high = guess - 1
    else
      channel.close_send
      break({ "secret" => guess, "attempts" => attempts })
    end
  end
end
# result => { "secret" => 26, "attempts" => 6 }
```

For a server-driven stream the caller just consumes:

```ruby
ticks = []
game.countdown(from: 5) { |channel| channel.each { |t| ticks << t } }
# ticks => [5, 4, 3, 2, 1, "liftoff"]
```

Values cross the wire with the same serialization as command arguments and results, so stick to plain JSON-ish data (strings, numbers, booleans, nil, arrays, hashes). The block's *return* value, by contrast, is computed locally and is never serialized.

## Hosting

`expose_bidi` is object-only and routes to whichever node holds the object's unified lease, just like an object stream. A `WorkerRuntime` is all you need to host one — it stands up the RPC server, wires the bidi dispatcher, and renews the lease:

```ruby
runtime = Durababble::WorkerRuntime.new(
  workflows: [],
  objects: [GuessingGame],
  database_url:,
  schema:,
  worker_pool: "guessing-game",
)

Async do
  runtime.start                       # non-blocking: spawns the worker on this reactor
  game = GuessingGame.at("table-1", store:, worker_pool: "guessing-game")
  # … open bidi conversations against `game` …
ensure
  runtime.shutdown
end
```

In this single-process example the caller and the host share a reactor, so the bidi routes over loopback to the resident instance the runtime owns. In a real deployment the caller and the owner can be different nodes; the channel runs over the same h2c RPC transport either way.

### Lease loss

Because a conversation is pinned to the lease holder, losing the lease tears it down with `Durababble::WorkflowRpc::StaleLease`. If the lease moves *before* either side has sent or received a single frame, the caller transparently re-resolves the new owner once and reconnects — a hand-off that lands in the gap between resolving the owner and the server taking the lease is invisible to you. Once any frame has crossed (the conversation is no longer idempotent), a `StaleLease` propagates to the caller so it can decide how to recover. Inside the handler, a `receive` parked on a slow peer still unblocks promptly on lease loss rather than stranding the fiber.
