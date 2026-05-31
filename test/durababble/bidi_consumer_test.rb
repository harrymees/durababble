# typed: false
# frozen_string_literal: true

require "async"
require "timeout"
require_relative "../test_helper"

# Level 5 of the `expose_bidi` test manifest: consumer-entrypoint coverage off a
# `DurableObjectRef`, exercising the remote-lease, scheduler-pull, and bounded
# re-resolve routes end-to-end. The remote paths run a real `Rpc::Server` whose
# `bidi_handler` is a `BidiDispatcher`, so each test drives the full
# DurableObjectRef -> rpc_client_factory -> Client -> Server -> dispatcher ->
# object handler round-trip over localhost gRPC. Mirrors
# `DurababbleStreamConsumerTest`.
#
# Tests that move or claim a lease while the reactor is live use a SECOND,
# independent store connection (`control_store`) so the control-plane SQL never
# shares the reactor's AR connection with the consumer's polls or the object
# host's renewal loop (a shared connection corrupts when trilogy yields
# mid-query across fibers).
class DurababbleBidiConsumerTest < DurababbleTestCase
  def setup
    @durababble_backend = durababble_store_backends.first
    @durababble_schema = "#{@durababble_backend.default_schema_prefix}_bidi_consumer_test_#{Process.pid}_#{SecureRandom.hex(4)}"
    @durababble_store = Durababble::Store.connect(database_url:, schema:)
    @durababble_store.migrate!
    @servers = []
    @object_hosts = []
  end

  def teardown
    @object_hosts.each(&:stop!)
    @servers.each(&:stop)
    @object_hosts = nil
    @servers = nil
    @durababble_control_store&.close
    @durababble_control_store = nil
    @durababble_store&.drop_schema!
    @durababble_store&.close
    @durababble_store = nil
    @durababble_schema = nil
    @durababble_backend = nil
  end

  # 5.1
  test "routes a bidi to the worker that holds the object lease" do
    object_class = Class.new(Durababble::DurableObject) do
      object_type "bidi_consumer_route"
      expose_bidi def echo(channel, prefix)
        while (msg = channel.receive)
          channel.send("#{prefix}:#{msg}")
        end
      end
    end

    Async do
      server = start_dispatch_server(objects: [object_class])
      store.claim_object_lease(
        worker_pool: "default",
        object_type: object_class.object_type,
        object_id: "echo-1",
        worker_id: server.node_id,
        lease_seconds: 60,
      )

      replies = []
      object_class.at("echo-1", store:).echo("E") do |channel|
        %w[a b c].each do |msg|
          channel.send(msg)
          replies << channel.receive
        end
      end

      assert_equal(["E:a", "E:b", "E:c"], replies)
    end.wait
  end

  # 5.2
  test "bootstraps an owner via upsert_target_activation and routes remote" do
    object_class = Class.new(Durababble::DurableObject) do
      object_type "bidi_consumer_pull"
      expose_bidi def echo(channel, prefix)
        while (msg = channel.receive)
          channel.send("#{prefix}:#{msg}")
        end
      end
    end

    Async do |task|
      server = start_dispatch_server(objects: [object_class])
      # The lease is unclaimed when the consumer starts, so `open_object_bidi`
      # takes the no-lease pull path: it upserts an activation and polls
      # `current_object_lease`. We claim the lease mid-poll from an independent
      # connection, modelling a worker that picks up the activation and becomes
      # the owner while the consumer is waiting.
      claimer = task.async do
        sleep(0.1)
        control_store.claim_object_lease(
          worker_pool: "default",
          object_type: object_class.object_type,
          object_id: "echo-1",
          worker_id: server.node_id,
          lease_seconds: 60,
        )
      end

      replies = []
      with_bidi_pull_tunables(timeout: 5.0, poll_interval: 0.02, reupsert_interval: 0.2) do
        object_class.at("echo-1", store:).echo("E") do |channel|
          %w[a b c].each do |msg|
            channel.send(msg)
            replies << channel.receive
          end
        end
      end
      claimer.wait

      assert_equal(["E:a", "E:b", "E:c"], replies)
    end.wait
  end

  # 5.3
  test "raises NoActiveLease with no lease and no local host after the pull timeout" do
    # Same unsoundness fix as the stream lane: a plain consumer (no
    # `Durababble.local_stream_host`, reset before every test) must NOT run the
    # bidi handler against a local snapshot. With no worker ever claiming the
    # activation, the consumer polls until the wait window elapses, then raises
    # `NoActiveLease`; the caller block never runs.
    object_class = Class.new(Durababble::DurableObject) do
      object_type "bidi_consumer_no_owner"
      expose_bidi def echo(channel)
        channel.send(channel.receive)
      end
    end

    with_bidi_pull_tunables(timeout: 0.5, poll_interval: 0.05, reupsert_interval: 0.2) do
      assert_raises(Durababble::WorkflowRpc::NoActiveLease) do
        object_class.at("missing-1", store:).echo { |channel| channel.send("x") }
      end
    end
  end

  # 5.4
  test "ends with StaleLease when the lease moves mid-conversation" do
    object_class = Class.new(Durababble::DurableObject) do
      object_type "bidi_consumer_lease_move"
      expose_bidi def stream_ticks(channel)
        loop do
          channel.send("tick")
          Kernel.sleep(0.02)
        end
      end
    end

    Async do
      # Short renewal interval so the host notices the hand-off (and flips
      # `entry.lost`, which the next handler `send` raises as `StaleLease`)
      # within a fraction of a second instead of the default cadence.
      server = start_dispatch_server(objects: [object_class], renew_interval: 0.1)
      store.claim_object_lease(
        worker_pool: "default",
        object_type: object_class.object_type,
        object_id: "ticker-1",
        worker_id: server.node_id,
        lease_seconds: 60,
      )

      ref = object_class.at("ticker-1", store:)
      assert_raises(Durababble::WorkflowRpc::StaleLease) do
        Timeout.timeout(5) do
          ref.stream_ticks do |channel|
            # One interaction first, so the consumer treats a later StaleLease as
            # terminal (no transparent re-resolve once frames have flowed).
            assert_equal "tick", channel.receive
            move_object_lease(object_class.object_type, "ticker-1", to: "node-other")
            loop { channel.receive }
          end
        end
      end
    end.wait
  end

  # 5.5
  test "returns the block's value to the caller" do
    object_class = Class.new(Durababble::DurableObject) do
      object_type "bidi_consumer_block_value"
      expose_bidi def greet(channel)
        channel.send("hello")
        channel.close_send
      end
    end

    Async do
      server = start_dispatch_server(objects: [object_class])
      store.claim_object_lease(
        worker_pool: "default",
        object_type: object_class.object_type,
        object_id: "greet-1",
        worker_id: server.node_id,
        lease_seconds: 60,
      )

      result = object_class.at("greet-1", store:).greet do |channel|
        reply = channel.receive
        channel.close_send
        "wrapped:#{reply}"
      end

      assert_equal "wrapped:hello", result
    end.wait
  end

  # 5.6
  test "re-resolves once on an immediate StaleLease before any interaction" do
    object_class = Class.new(Durababble::DurableObject) do
      object_type "bidi_consumer_reresolve"
      expose_bidi def greet(channel)
        channel.send("hello")
        channel.close_send
      end
    end

    Async do
      # `serving` genuinely owns the object and answers `greet`. `stale` is the
      # owner the consumer resolves first; its handler hands the lease off to
      # `serving` and raises StaleLease before the caller block exchanges a
      # single frame — so `interacted?` is false and the consumer re-resolves.
      serving = start_dispatch_server(objects: [object_class])
      stale_contacted = false
      stale = start_raw_bidi_server do |channel:, **|
        stale_contacted = true
        move_object_lease(object_class.object_type, "greet-1", to: serving.node_id)
        raise Durababble::WorkflowRpc::StaleLease, "handed off to #{serving.node_id}"
      end

      store.claim_object_lease(
        worker_pool: "default",
        object_type: object_class.object_type,
        object_id: "greet-1",
        worker_id: stale.node_id,
        lease_seconds: 60,
      )

      result = object_class.at("greet-1", store:).greet { |channel| channel.receive }

      assert stale_contacted, "expected the first (stale) owner to be contacted before re-resolve"
      assert_equal "hello", result
    end.wait
  end

  # 5.7
  test "does not re-resolve after any interaction has occurred" do
    object_class = Class.new(Durababble::DurableObject) do
      object_type "bidi_consumer_no_reresolve"
      expose_bidi def echo_once(channel)
        channel.receive
      end
    end

    Async do
      # A raw owner that accepts one client frame (so the caller has interacted)
      # and then dies with StaleLease. After an interaction the consumer must
      # propagate the error rather than silently replaying the conversation, so
      # the handler is contacted exactly once.
      contacts = 0
      stale = start_raw_bidi_server do |channel:, **|
        contacts += 1
        channel.receive
        raise Durababble::WorkflowRpc::StaleLease, "owner lost the lease mid-call"
      end

      store.claim_object_lease(
        worker_pool: "default",
        object_type: object_class.object_type,
        object_id: "once-1",
        worker_id: stale.node_id,
        lease_seconds: 60,
      )

      ref = object_class.at("once-1", store:)
      assert_raises(Durababble::WorkflowRpc::StaleLease) do
        ref.echo_once do |channel|
          channel.send("a")
          channel.receive
        end
      end

      assert_equal 1, contacts, "an interacted conversation must not be re-resolved"
    end.wait
  end

  private

  # Starts a live RPC server whose `bidi_handler` dispatches to a
  # `BidiDispatcher` bound to its own (post-start) node_id, backed by an
  # `ObjectStreamHost` so the conversation runs under the unified object lease.
  # In the in-process default topology `node_id == address`, so claiming the
  # object lease with `worker_id: server.node_id` makes `rpc_client_factory`
  # resolve the consumer right back to this server.
  def start_dispatch_server(objects: [], renew_interval: 1.0)
    dispatcher = nil
    server = Durababble::Rpc::Server.new(
      node_id: nil,
      store:,
      port: 0,
      bidi_handler: ->(request:, args:, channel:) { dispatcher.call(request:, args:, channel:) },
    )
    task = Async::Task.current? || raise("start_dispatch_server requires an active Async task")
    server.start_async(parent: task)
    object_host = if objects.empty?
      nil
    else
      Durababble::ObjectStreamHost.new(store:, worker_id: server.node_id, node_id: server.node_id, worker_pool: "default", lease_seconds: 60, renew_interval:, objects:)
    end
    dispatcher = Durababble::BidiDispatcher.new(store:, workflows: [], objects:, node_id: server.node_id, object_stream_host: object_host, lease_seconds: 60)
    @object_hosts << object_host if object_host
    @servers << server
    server
  end

  # Starts a live RPC server whose `bidi_handler` is the given block, bypassing
  # the dispatcher. Used to script owner-side failures (immediate StaleLease)
  # that the real dispatcher would not produce on demand.
  def start_raw_bidi_server(&bidi_handler)
    server = Durababble::Rpc::Server.new(node_id: nil, store:, port: 0, bidi_handler:)
    task = Async::Task.current? || raise("start_raw_bidi_server requires an active Async task")
    server.start_async(parent: task)
    @servers << server
    server
  end

  # Moves the unified object lease to another worker on the control-plane
  # connection so it never races reactor-side SQL on the shared connection.
  def move_object_lease(object_type, object_id, to:)
    current = control_store.current_object_lease(object_type, object_id)
    control_store.release_object_lease(object_type:, object_id:, worker_id: current.fetch("worker_id")) if current
    control_store.claim_object_lease(worker_pool: "default", object_type:, object_id:, worker_id: to, lease_seconds: 60)
  end

  # An independent store connection (its own AR pool) for control-plane lease
  # surgery that runs concurrently with reactor activity on `@durababble_store`.
  def control_store
    @durababble_control_store ||= Durababble::Store.connect(database_url:, schema:)
  end

  # Temporarily shrinks the consumer-pull tunables on `DurableObjectRef` (shared
  # with the stream lane) so the no-owner test does not block for the full
  # production timeout. Restores the originals even if the block raises.
  def with_bidi_pull_tunables(timeout:, poll_interval:, reupsert_interval:)
    klass = Durababble::DurableObjectRef
    original_timeout = klass.send(:remove_const, :STREAM_PULL_TIMEOUT)
    original_poll = klass.send(:remove_const, :STREAM_PULL_POLL_INTERVAL)
    original_upsert = klass.send(:remove_const, :STREAM_PULL_REUPSERT_INTERVAL)
    klass.const_set(:STREAM_PULL_TIMEOUT, timeout)
    klass.const_set(:STREAM_PULL_POLL_INTERVAL, poll_interval)
    klass.const_set(:STREAM_PULL_REUPSERT_INTERVAL, reupsert_interval)
    yield
  ensure
    klass.send(:remove_const, :STREAM_PULL_TIMEOUT)
    klass.const_set(:STREAM_PULL_TIMEOUT, original_timeout)
    klass.send(:remove_const, :STREAM_PULL_POLL_INTERVAL)
    klass.const_set(:STREAM_PULL_POLL_INTERVAL, original_poll)
    klass.send(:remove_const, :STREAM_PULL_REUPSERT_INTERVAL)
    klass.const_set(:STREAM_PULL_REUPSERT_INTERVAL, original_upsert)
  end

  def database_url
    backend_descriptor.database_url
  end
end
