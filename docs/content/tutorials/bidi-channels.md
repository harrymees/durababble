---
title: "Build A Live Bidirectional Channel"
linkTitle: "Bidirectional Channels"
weight: 30
---

# Build A Live Bidirectional Channel

This tutorial walks through `expose_bidi`, the durable-object feature that opens a live **bidirectional channel** between a caller and the object that owns a durable id. By the end you will have an object that plays a number-guessing game: the caller streams guesses in, the object streams verdicts back, and both sides keep talking over one channel until the caller wins.

The finished version lives in [`examples/guessing-game`](https://github.com/harrymees/durababble-gamma/tree/main/examples/guessing-game) — open that directory in another tab if you want to compare while you read.

## Why A Live Conversation Needs Bidi

A durable object already has two ways to talk to a caller. `expose_command` is one-shot and durable: the caller sends a request, the object mutates state exactly-once and returns one reply. `expose_stream` is one-shot the other way: the object streams many values out to the caller. Neither fits a conversation where each side's next move *depends on* what the other side just said.

A guessing game is exactly that shape. The caller's next guess depends on the verdict the object just sent; the object's next verdict depends on the guess the caller just made. That back-and-forth, over a single long-lived connection, is what `expose_bidi` is for. The channel stays open for the life of the conversation and both ends can `send` and `receive` whenever they have something to say.

The secret number itself is still object-shaped, durable state — so we will seed it with a command and read it from inside the conversation.

## What We Are Building

A Ruby file with two things in it:

1. `GuessingGame`, a `Durababble::DurableObject` whose state holds the secret number and which exposes a bidi `play` conversation plus a server-driven `countdown`.
2. A short boot script that runs a worker to host the object, arms a game, and drives both conversations from a caller.

Create `guessing_game.rb` next to your application code and follow along.

## Prerequisites

You should already have Durababble installed and a database the store can connect to. If not, follow [Installation](../install.md) first.

```ruby
require "durababble"
require "securerandom"
require "active_support/isolated_execution_state"

ActiveSupport::IsolatedExecutionState.isolation_level = :fiber

database_url = Durababble.default_database_url
schema = Durababble.default_schema

store = Durababble::Store.connect(database_url:, schema:)
store.migrate!

LOW = 1
HIGH = 100
```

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

Nothing here is new — this is an ordinary durable object. The interesting part is that this durable state is what the *live conversation* will read.

## Step 2: A Bidirectional Play Method

`expose_bidi` registers a method that receives the live channel as its **first positional argument**. Inside the method you interleave `channel.receive` (block until the caller sends; `nil` once the caller half-closes) and `channel.send` (push one value back). The handler runs in a **query context** — durable state is readable via `current_state`, but writes such as `update_state` raise — so per-conversation bookkeeping lives in plain locals.

```ruby
class GuessingGame < Durababble::DurableObject
  # ... object_type, initialize_state, arm, armed? from Step 1 ...

  expose_bidi def play(channel)
    secret = current_state.fetch("secret")
    raise "arm the game with #arm(n) before playing" if secret.nil?

    while (guess = channel.receive)
      verdict = guess < secret ? "higher" : (guess > secret ? "lower" : "correct")
      channel.send(verdict)
      break if verdict == "correct"
    end
  end
end
```

The `while (guess = channel.receive)` loop is the whole protocol: park until the caller guesses, score it, send the verdict, and stop once the caller is correct. Because `receive` returns `nil` when the caller half-closes, the same loop also exits cleanly if the caller gives up and walks away.

Values you `send` and `receive` cross the wire with the same serialization as command arguments, so keep them to plain JSON-ish data: strings, numbers, booleans, `nil`, arrays, and hashes.

## Step 3: A Server-Driven Stream

A bidi channel does not have to be turn-based. Either side can talk whenever it wants, so the object can also just push a sequence and then hang up. Returning from the handler half-closes its send direction, which the caller observes as a clean end-of-stream. Declared arguments follow the channel, so `countdown` takes a keyword argument the caller supplies.

```ruby
class GuessingGame < Durababble::DurableObject
  # ... everything above ...

  expose_bidi def countdown(channel, from:)
    Integer(from).downto(1) { |n| channel.send(n) }
    channel.send("liftoff")
  end
end
```

## Step 4: Driving It From A Caller

A caller opens a bidi by calling the exposed method on an object ref **with a block**. The channel is the only handle to the conversation, so the block is required — and whatever the block returns becomes the return value of the call, exactly like an ordinary method.

To host the object we use a `WorkerRuntime`: it stands up the RPC server, wires the bidi dispatcher, and renews the object's lease. `start` is non-blocking and spawns the worker onto the current reactor, so the same `Async` block can both host the object and drive conversations against it. The caller drives the channel from inside that reactor because `receive` parks a fiber and must run on one.

```ruby
worker_pool = "guessing-game"

runtime = Durababble::WorkerRuntime.new(
  workflows: [],
  objects: [GuessingGame],
  database_url:,
  schema:,
  worker_pool:,
  poll_interval: 0.05,
)

Async do
  runtime.start
  game = GuessingGame.at("table-1", store:, worker_pool:)

  secret = LOW + SecureRandom.random_number(HIGH)
  game.arm(secret)

  # Caller-driven request/response over one channel: binary search.
  result = game.play do |channel|
    low = LOW
    high = HIGH
    attempts = 0
    loop do
      guess = (low + high) / 2
      channel.send(guess)
      attempts += 1
      case channel.receive
      when "higher" then low = guess + 1
      when "lower" then high = guess - 1
      else
        channel.close_send
        break({ "secret" => guess, "attempts" => attempts })
      end
    end
  end
  puts "guessed #{result.fetch("secret")} in #{result.fetch("attempts")} attempts"

  # Server-driven streaming the caller consumes with `each`.
  ticks = []
  game.countdown(from: 5) { |channel| channel.each { |t| ticks << t } }
  puts "countdown: #{ticks.join(" ")}"
ensure
  runtime.shutdown
  store.close
end
```

Two things to notice in the caller block. First, `channel.close_send` half-closes the caller's send direction once it has won — the receive direction stays open so any trailing value from the object still arrives, and returning from the block ends the conversation. Second, `break({ ... })` returns a plain Ruby hash from the `loop`, and that becomes the value of `game.play`. The block's return value is computed locally and never crosses the wire; only the guesses and verdicts do.

For the server-driven `countdown`, the caller just consumes with `channel.each`, which yields each value until the object half-closes and then stops.

## Step 5: Running It

Run the file. The secret is random, so your numbers will differ, but the shape is fixed:

```text
guessed 26 in 6 attempts
countdown: 5 4 3 2 1 liftoff
```

The binary search converges in at most seven guesses across `1..100`, each guess a round trip over the live channel. The countdown arrives as five integers and a string, terminated by the object half-closing.

## Where To Go Next

Because a bidi conversation is pinned to whichever node holds the object's lease, losing that lease tears the conversation down with `Durababble::WorkflowRpc::StaleLease`. If the lease moves *before* either side has exchanged a single frame, the caller transparently re-resolves the new owner once and reconnects, so a hand-off that lands in the gap between resolving the owner and serving the call is invisible. Once any frame has crossed — the conversation is no longer idempotent — a `StaleLease` propagates so the caller can decide how to recover.

The real [`examples/guessing-game`](https://github.com/harrymees/durababble-gamma/tree/main/examples/guessing-game) is the same object and the same two conversations, wrapped in a runnable script with a database bootstrap. From here, useful directions:

- Hold richer per-conversation state in locals: a wizard that walks a caller through steps, a negotiation that converges on a price, or an agent loop that streams partial tool calls and waits for approval between turns.
- Split hosting across nodes. The caller and the lease owner can be different processes; the channel runs over the same h2c RPC transport, and the lease-loss handling above is what makes a hand-off survivable.
- Combine bidi with commands. The conversation is read-only, so when a turn needs to durably mutate state, have the caller (or a workflow) issue an `expose_command` for that turn and keep the channel for the live negotiation around it.
