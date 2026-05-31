# typed: false
# frozen_string_literal: true

require "securerandom"
require "active_support/isolated_execution_state"

require_relative "../../lib/durababble"

# Durababble requires :fiber isolation so each reactor fiber checks out its own
# ActiveRecord connection. In a Rails+Falcon host the Falcon Railtie sets this
# defensively; standalone scripts like this one set it explicitly.
ActiveSupport::IsolatedExecutionState.isolation_level = :fiber

module GuessingGameExample
  LOW = 1
  HIGH = 100

  # A durable object that runs a number-guessing game. The number to guess is
  # ordinary durable state, seeded by an `expose_command` (persisted, dedupes by
  # idempotency key, survives restarts). The live back-and-forth of a single
  # play-through is an `expose_bidi`: it opens a bidirectional channel so the
  # object and the caller can talk in *both* directions for the life of the
  # conversation, instead of the one-shot request/response of a command.
  #
  # `expose_bidi` methods take the live channel as their first positional
  # argument and run in a query context — durable state is readable but writes
  # (`update_state`) raise — so the channel is for conversation, not mutation.
  class GuessingGame < Durababble::DurableObject
    object_type "guessing_game"

    def initialize_state
      { "secret" => nil }
    end

    # Durable, exactly-once: seeds the number to guess.
    expose_command def arm(secret)
      secret = Integer(secret)
      raise ArgumentError, "secret must be within #{LOW}..#{HIGH}" unless (LOW..HIGH).cover?(secret)

      update_state(current_state.merge("secret" => secret))
      { "armed" => true }
    end

    expose def armed?
      !current_state.fetch("secret").nil?
    end

    # Caller-driven bidi: the caller streams guesses in, the object streams a
    # verdict back for each one, until the caller lands on the secret. Every
    # `channel.receive` parks this handler until the caller sends; every
    # `channel.send` pushes a verdict back over the same channel. `receive`
    # returns nil when the caller half-closes, so the `while` loop also exits
    # cleanly if the caller gives up early.
    expose_bidi def play(channel)
      secret = current_state.fetch("secret")
      raise "arm the game with #arm(n) before playing" if secret.nil?

      while (guess = channel.receive)
        verdict =
          if guess < secret
            "higher"
          elsif guess > secret
            "lower"
          else
            "correct"
          end
        channel.send(verdict)
        break if verdict == "correct"
      end
    end

    # Server-driven bidi: the object pushes a countdown and then returns, which
    # half-closes its send direction. The caller observes that as a clean EOF at
    # the end of `channel.each`. The keyword argument shows that bidi methods
    # carry ordinary positional/keyword args alongside the channel.
    expose_bidi def countdown(channel, from:)
      Integer(from).downto(1) { |n| channel.send(n) }
      channel.send("liftoff")
    end
  end
end

# Boots a single in-process worker that hosts the object, then drives two bidi
# conversations against it and prints the results. Run it with:
#
#   examples/guessing-game/run.sh
#
if __FILE__ == $PROGRAM_NAME
  database_url = Durababble.default_database_url
  schema = ENV.fetch("DURABABBLE_SCHEMA", "durababble_guessing_game_dev")
  worker_pool = "guessing-game"

  store = Durababble::Store.connect(database_url:, schema:)
  store.migrate!

  # A WorkerRuntime hosts the durable object: it stands up the RPC server, wires
  # the bidi dispatcher, and renews the object lease. Once it is running, a bidi
  # opened against the same object in this process routes over loopback to the
  # resident instance the runtime owns.
  runtime = Durababble::WorkerRuntime.new(
    workflows: [],
    objects: [GuessingGameExample::GuessingGame],
    database_url:,
    schema:,
    worker_pool:,
    poll_interval: 0.05,
  )

  Async do
    runtime.start
    game = GuessingGameExample::GuessingGame.at("table-1", store:, worker_pool:)

    secret = GuessingGameExample::LOW + SecureRandom.random_number(GuessingGameExample::HIGH)
    game.arm(secret)
    puts "armed the game with a secret in #{GuessingGameExample::LOW}..#{GuessingGameExample::HIGH}"

    # 1) Caller-driven request/response over one channel: binary search. The
    #    block's return value becomes the return value of `game.play`, exactly
    #    like a plain method call — the channel is just how we got there.
    result = game.play do |channel|
      low = GuessingGameExample::LOW
      high = GuessingGameExample::HIGH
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
    puts "guessed #{result.fetch("secret")} in #{result.fetch("attempts")} attempts via binary search"

    # 2) Server-driven streaming the caller consumes with `each`. The object
    #    half-closes when its handler returns, so `each` stops at EOF.
    ticks = []
    game.countdown(from: 5) { |channel| channel.each { |tick| ticks << tick } }
    puts "countdown: #{ticks.join(" ")}"
  ensure
    runtime.shutdown
    store.close
  end
end
