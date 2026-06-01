# typed: false
# frozen_string_literal: true

require "active_support/isolated_execution_state"

require_relative "../../lib/durababble"

# Durababble requires :fiber isolation so each reactor fiber checks out its own
# ActiveRecord connection. In a Rails+Falcon host the Falcon Railtie sets this
# defensively; standalone scripts like this one set it explicitly.
ActiveSupport::IsolatedExecutionState.isolation_level = :fiber

module WebSocketBidiExample
  LOW = 1
  HIGH = 100

  # A durable object that defines a tiny realtime guessing protocol. The number
  # to guess is ordinary durable state, seeded by an `expose_command` (persisted,
  # dedupes by idempotency key, survives restarts). A whole play-through is an
  # `expose_bidi`: it opens a bidirectional channel so the object and the caller
  # exchange protocol frames in *both* directions for the life of one
  # conversation, instead of the one-shot request/response of a command.
  #
  # The protocol itself is just JSON-ish hashes flowing over the channel:
  #
  #   object -> caller   { "type" => "welcome",  "low" => 1, "high" => 100 }
  #   caller -> object   { "type" => "guess",    "value" => 42 }
  #   object -> caller   { "type" => "verdict",  "value" => "higher"|"lower"|"correct", ... }
  #
  # `server.rb` routes a browser WebSocket straight onto this channel, so the
  # object's `emit`/`receive` frames *are* the wire protocol the frontend speaks.
  # Nothing in this class knows about WebSockets; the protocol is defined here and
  # the transport is bridged there.
  #
  # `expose_bidi` methods take the live channel as their first positional argument
  # and run in a query context: durable state is readable (`current_state`) but
  # writes (`update_state`) raise, so the channel is for conversation, not
  # mutation.
  class GuessingGame < Durababble::DurableObject
    object_type "guessing_game"

    def initialize_state
      { "secret" => nil }
    end

    # Durable, exactly-once: seeds the number to guess. `server.rb` arms a fresh
    # game id per WebSocket connection so every browser tab gets its own secret.
    expose_command def arm(secret)
      secret = Integer(secret)
      raise ArgumentError, "secret must be within #{LOW}..#{HIGH}" unless (LOW..HIGH).cover?(secret)

      update_state(current_state.merge("secret" => secret))
      { "armed" => true }
    end

    expose def armed?
      !current_state.fetch("secret").nil?
    end

    # The live conversation. The object opens with a server-driven `welcome`
    # frame (bidi lets either side speak first), then runs turn-based: every
    # `channel.receive` parks this handler until the caller sends a guess; every
    # `channel.emit` pushes a verdict back over the same channel. `receive`
    # returns nil when the caller half-closes (the browser closed the socket), so
    # the loop also exits cleanly if the player walks away mid-game.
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
end
