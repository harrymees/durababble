# typed: false
# frozen_string_literal: true

require_relative "../test_helper"
require "async"

# Unit coverage for the bidi pieces that need neither a database nor a live
# transport: the `expose_bidi` DSL registration (Level 1) and the server-side
# `BidiDispatcher` driven against a fake store + capturing in-memory channel
# (Level 2). Mirrors `DurababbleStreamDispatcherTest`. See
# EXPOSE_BIDI_TEST_MANIFEST.md for the row-by-row invariants (1.1-1.7, 2.1-2.13).
class DurababbleBidiDispatcherTest < DurababbleTestCase
  # Stands in for a live `BidiChannel`: records every `send`, feeds a scripted
  # list of inbound values to `receive` (then `nil` at EOF), and exposes a
  # settable `cancelled?`. Implements the full channel surface the handler may
  # touch so the dispatcher runs without a duplex body.
  class CapturingChannel
    attr_reader :sent
    attr_writer :cancelled

    def initialize(inbound: [], cancelled: false)
      @inbound = inbound.dup
      @sent = []
      @cancelled = cancelled
      @send_closed = false
      @interactions = 0
    end

    def send(value)
      @sent << value
      @interactions += 1
      value
    end
    alias_method :emit, :send

    def <<(value)
      send(value)
      self
    end

    def receive
      @interactions += 1
      @inbound.shift
    end

    def each
      return enum_for(:each) unless block_given?

      while (value = @inbound.shift)
        yield value
      end
      self
    end

    def close_send
      @send_closed = true
    end
    alias_method :close_write, :close_send

    def closed?
      @send_closed
    end

    def eof?
      @inbound.empty?
    end

    def cancelled?
      @cancelled
    end

    def interacted?
      @interactions.positive?
    end
  end

  # Minimal store double exposing only what the dispatcher touches. Records
  # claims/releases so a host-wired test can assert sticky residency. Borrowed
  # in spirit from `DurababbleStreamDispatcherTest::FakeStreamStore`.
  class FakeStreamStore
    attr_reader :object_claims, :object_releases

    def initialize(object_state: nil, object_lease_holder: "node-a")
      @object_state = object_state
      @object_lease_holder = object_lease_holder
      @object_claims = []
      @object_releases = []
    end

    def object_state_entry(object_type:, object_id:)
      @object_state.nil? ? Durababble::Store::NO_OBJECT_STATE : @object_state
    end

    def current_object_lease(_object_type, _object_id)
      { "worker_id" => @object_lease_holder }
    end

    def claim_object_lease(worker_pool:, object_type:, object_id:, worker_id:, lease_seconds: 60)
      @object_claims << { worker_pool:, object_type:, object_id:, worker_id:, lease_seconds: }
      { "worker_id" => worker_id, "worker_pool" => worker_pool }
    end

    def renew_object_lease(**_kwargs)
      true
    end

    def release_object_lease(object_type:, object_id:, worker_id:)
      @object_releases << { object_type:, object_id:, worker_id: }
      true
    end
  end

  # ---- Level 1: DSL / registration -----------------------------------------

  test "expose_bidi registers bidi methods on durable objects" do
    explicit = Class.new(Durababble::DurableObject) do
      object_type "bidi_dsl_explicit"
      expose_bidi :echo
      def echo(channel) = nil
    end
    assert explicit.exposed_bidis.key?(:echo)

    bare = Class.new(Durababble::DurableObject) do
      object_type "bidi_dsl_bare"
      expose_bidi
      def echo(channel) = nil
    end
    assert bare.exposed_bidis.key?(:echo)
  end

  test "expose_bidi with an explicit symbol registers without method_added" do
    klass = Class.new(Durababble::DurableObject) do
      object_type "bidi_dsl_explicit_late"
      def echo(channel) = nil
      expose_bidi :echo
    end
    assert klass.exposed_bidis.key?(:echo)
  end

  test "expose_bidi pending macro applies to the next def only" do
    klass = Class.new(Durababble::DurableObject) do
      object_type "bidi_dsl_pending"
      expose_bidi
      def first(channel) = nil
      def second(channel) = nil
    end
    assert klass.exposed_bidis.key?(:first)
    refute klass.exposed_bidis.key?(:second)
  end

  test "exposed_bidis is per-subclass and not shared" do
    a = Class.new(Durababble::DurableObject) do
      object_type "bidi_sibling_a"
      expose_bidi :alpha
      def alpha(channel) = nil
    end
    b = Class.new(Durababble::DurableObject) do
      object_type "bidi_sibling_b"
      expose_bidi :beta
      def beta(channel) = nil
    end

    assert a.exposed_bidis.key?(:alpha)
    refute a.exposed_bidis.key?(:beta)
    assert b.exposed_bidis.key?(:beta)
    refute b.exposed_bidis.key?(:alpha)
  end

  test "exposed_bidis is not inherited by further subclasses" do
    parent = Class.new(Durababble::DurableObject) do
      object_type "bidi_parent"
      expose_bidi :chat
      def chat(channel) = nil
    end
    child = Class.new(parent) do
      object_type "bidi_child"
    end

    assert parent.exposed_bidis.key?(:chat)
    # `initialize_durable_method_dsl` seeds a fresh `{}` per subclass via the
    # `inherited` hook, so a subclass does not see the parent's registration —
    # identical to the streams/queries/commands registries. Re-declare to
    # re-expose.
    refute child.exposed_bidis.key?(:chat)
    assert_empty child.exposed_bidis
  end

  test "respond_to_missing? on a ref reports exposed bidi methods" do
    object_class = Class.new(Durababble::DurableObject) do
      object_type "bidi_respond_to"
      expose_bidi :echo
      def echo(channel) = nil
    end
    ref = Durababble::DurableObjectRef.new(object_class, "obj-1", store: FakeStreamStore.new)

    assert ref.respond_to?(:echo)
    refute ref.respond_to?(:nope)
  end

  test "expose_bidi does not collide with expose_stream/expose/expose_command registries" do
    bidi_class = Class.new(Durababble::DurableObject) do
      object_type "reg_bidi"
      expose_bidi :act
      def act(channel) = nil
    end
    stream_class = Class.new(Durababble::DurableObject) do
      object_type "reg_stream"
      expose_stream :act
      def act(&block) = nil
    end
    query_class = Class.new(Durababble::DurableObject) do
      object_type "reg_query"
      expose :act
      def act = nil
    end
    command_class = Class.new(Durababble::DurableObject) do
      object_type "reg_command"
      expose_command :act
      def act = nil
    end

    assert bidi_class.exposed_bidis.key?(:act)
    refute bidi_class.exposed_streams.key?(:act)
    refute bidi_class.exposed_queries.key?(:act)
    refute bidi_class.exposed_commands.key?(:act)

    assert stream_class.exposed_streams.key?(:act)
    refute stream_class.exposed_bidis.key?(:act)

    assert query_class.exposed_queries.key?(:act)
    refute query_class.exposed_bidis.key?(:act)

    assert command_class.exposed_commands.key?(:act)
    refute command_class.exposed_bidis.key?(:act)
  end

  # ---- Level 2: Dispatcher + leasing / lifecycle ---------------------------

  test "dispatches an object bidi only when this node owns the object lease" do
    object_class = Class.new(Durababble::DurableObject) do
      object_type "bidi_owned"
      expose_bidi :converse
      define_method(:converse) do |channel|
        while (msg = channel.receive)
          channel.send("echo:#{msg}")
        end
        channel.send("done")
      end
    end
    channel = CapturingChannel.new(inbound: ["a", "b"])
    request = transient_request(class_name: "bidi_owned", method: "converse")

    dispatcher(objects: [object_class], store: FakeStreamStore.new)
      .call(request:, args: empty_args, channel:)

    assert_equal(["echo:a", "echo:b", "done"], channel.sent)
  end

  test "rejects object bidi dispatch without an object lease" do
    object_class = Class.new(Durababble::DurableObject) do
      object_type "bidi_unowned"
      expose_bidi :converse
      define_method(:converse) { |channel| channel.send("should not run") }
    end
    store = FakeStreamStore.new
    store.define_singleton_method(:current_object_lease) { |_object_type, _object_id| nil }
    channel = CapturingChannel.new
    request = transient_request(class_name: "bidi_unowned", method: "converse")

    assert_raises(Durababble::WorkflowRpc::NoActiveLease) do
      dispatcher(objects: [object_class], store:).call(request:, args: empty_args, channel:)
    end
    assert_empty channel.sent
  end

  test "passes the channel as the first positional arg and forwards remaining args/kwargs" do
    object_class = Class.new(Durababble::DurableObject) do
      object_type "bidi_args"
      expose_bidi :chat
      define_method(:chat) do |channel, prefix, limit:|
        limit.times { |index| channel.send("#{prefix}-#{index}") }
      end
    end
    channel = CapturingChannel.new
    request = transient_request(class_name: "bidi_args", method: "chat")

    dispatcher(objects: [object_class], store: FakeStreamStore.new)
      .call(request:, args: { "args" => ["p"], "kwargs" => { "limit" => 2 } }, channel:)

    assert_equal(["p-0", "p-1"], channel.sent)
  end

  test "object bidi runs with exposed-query mutation guards" do
    starter_class = Class.new(Durababble::Workflow) do
      workflow_name "bidi_forbidden_start"
    end
    mutation_store = Object.new
    mutation_store.define_singleton_method(:enqueue_workflow) do |**_kwargs|
      raise "object bidi escaped the exposed-query context"
    end
    object_class = Class.new(Durababble::DurableObject) do
      const_set(:STARTER, starter_class)
      const_set(:MUTATION_STORE, mutation_store)
      object_type "bidi_query_guard"
      expose_bidi :unsafe
      define_method(:unsafe) do |channel|
        self.class::STARTER.enqueue({}, store: self.class::MUTATION_STORE, worker_pool: "default")
      end
    end
    channel = CapturingChannel.new
    request = transient_request(class_name: "bidi_query_guard", method: "unsafe")

    error = assert_raises(Durababble::Error) do
      dispatcher(objects: [object_class], store: FakeStreamStore.new).call(request:, args: empty_args, channel:)
    end
    assert_match(/cannot start workflows from an exposed query/, error.message)
    assert_empty channel.sent
  end

  test "raises UnknownCommand for an unregistered object" do
    request = transient_request(class_name: "nope", method: "converse")

    assert_raises(Durababble::WorkflowRpc::UnknownCommand) do
      dispatcher(objects: [], store: FakeStreamStore.new).call(request:, args: empty_args, channel: CapturingChannel.new)
    end
  end

  test "raises UnknownCommand for an object method that is not an exposed bidi" do
    object_class = Class.new(Durababble::DurableObject) do
      object_type "bidi_guarded"
      expose_bidi :converse
      define_method(:converse) { |channel| nil }
      expose_stream :ticks
      def ticks(&block) = nil

      # A plain public method that is NOT registered with expose_bidi.
      def secret(channel) = channel.send(:leaked)
    end

    # Plain public method is not callable as a bidi.
    plain_channel = CapturingChannel.new
    assert_raises(Durababble::WorkflowRpc::UnknownCommand) do
      dispatcher(objects: [object_class], store: FakeStreamStore.new)
        .call(request: transient_request(class_name: "bidi_guarded", method: "secret"), args: empty_args, channel: plain_channel)
    end
    assert_empty plain_channel.sent

    # A method exposed only as a stream is not callable as a bidi either.
    stream_channel = CapturingChannel.new
    assert_raises(Durababble::WorkflowRpc::UnknownCommand) do
      dispatcher(objects: [object_class], store: FakeStreamStore.new)
        .call(request: transient_request(class_name: "bidi_guarded", method: "ticks"), args: empty_args, channel: stream_channel)
    end
    assert_empty stream_channel.sent
  end

  test "claims the unified object lease and retains it for residency when wired with a host" do
    object_class = Class.new(Durababble::DurableObject) do
      object_type "bidi_leased"
      expose_bidi :converse
      define_method(:converse) do |channel|
        msg = channel.receive
        channel.send("got:#{msg}")
      end
    end
    store = FakeStreamStore.new
    host = Durababble::ObjectStreamHost.new(store:, worker_id: "host-worker", node_id: "host-worker", lease_seconds: 30, renew_interval: 1.0, objects: [object_class])
    channel = CapturingChannel.new(inbound: ["hi"])
    request = transient_request(class_name: "bidi_leased", method: "converse")

    dispatcher_with_host = Durababble::BidiDispatcher.new(
      store:,
      workflows: [],
      objects: [object_class],
      node_id: "host-worker",
      object_stream_host: host,
      lease_seconds: 30,
    )
    dispatcher_with_host.call(request:, args: empty_args, channel:)

    assert_equal(["got:hi"], channel.sent)
    # Sticky residency: one claim, lease retained after the conversation ends.
    assert_equal(1, store.object_claims.size)
    assert_empty(store.object_releases)
    assert(host.holds?(worker_pool: "default", object_type: "bidi_leased", object_id: "obj-1"))

    assert(host.evict!(worker_pool: "default", object_type: "bidi_leased", object_id: "obj-1"))
    assert_equal(1, store.object_releases.size)
  ensure
    host&.stop!
  end

  test "raises StaleLease when the host loses the lease before any interaction" do
    object_class = Class.new(Durababble::DurableObject) do
      object_type "bidi_evicted"
      expose_bidi :idle
      define_method(:idle) { |channel| nil } # no send/receive
    end
    store = FakeStreamStore.new
    host = Durababble::ObjectStreamHost.new(store:, worker_id: "host-worker", node_id: "host-worker", lease_seconds: 30, renew_interval: 1.0, objects: [object_class])
    # Inject a pre-lost entry so `resident_instance` still materializes via the
    # registry, then let the dispatcher's post-producer `entry.lost` check
    # surface `StaleLease` rather than a clean half-close.
    host.define_singleton_method(:with_lease) do |worker_pool: nil, object_type: nil, object_id: nil, lease_seconds: nil, &block|
      _ = [worker_pool, lease_seconds]
      key = [object_type, object_id]
      entry = Durababble::ObjectStreamHost::Entry.new(refcount: 1, lost: true)
      instance_variable_get(:@entries)[key] = entry
      begin
        block.call(entry)
      ensure
        instance_variable_get(:@entries).delete(key)
      end
    end

    dispatcher_with_host = Durababble::BidiDispatcher.new(
      store:,
      workflows: [],
      objects: [object_class],
      node_id: "host-worker",
      object_stream_host: host,
      lease_seconds: 30,
    )
    channel = CapturingChannel.new
    request = transient_request(class_name: "bidi_evicted", method: "idle")

    assert_raises(Durababble::WorkflowRpc::StaleLease) do
      dispatcher_with_host.call(request:, args: empty_args, channel:)
    end
  ensure
    host&.stop!
  end

  test "raises StaleLease when ownership is lost after the final send" do
    captured_entries = []
    object_class = Class.new(Durababble::DurableObject) do
      const_set(:ENTRIES, captured_entries)
      object_type "bidi_final_send_stale"
      expose_bidi :once
      define_method(:once) do |channel|
        channel.send("only")
        self.class::ENTRIES.first.lost = true
      end
    end
    store = FakeStreamStore.new
    host = Durababble::ObjectStreamHost.new(store:, worker_id: "host-worker", node_id: "host-worker", lease_seconds: 30, renew_interval: 1.0, objects: [object_class])
    host.define_singleton_method(:with_lease) do |worker_pool: nil, object_type: nil, object_id: nil, lease_seconds: nil, &block|
      _ = [worker_pool, lease_seconds]
      key = [object_type, object_id]
      entry = Durababble::ObjectStreamHost::Entry.new(refcount: 1, lost: false)
      captured_entries << entry
      instance_variable_get(:@entries)[key] = entry
      begin
        block.call(entry)
      ensure
        instance_variable_get(:@entries).delete(key)
      end
    end

    dispatcher_with_host = Durababble::BidiDispatcher.new(
      store:,
      workflows: [],
      objects: [object_class],
      node_id: "host-worker",
      object_stream_host: host,
      lease_seconds: 30,
    )
    channel = CapturingChannel.new
    request = transient_request(class_name: "bidi_final_send_stale", method: "once")

    assert_raises(Durababble::WorkflowRpc::StaleLease) do
      dispatcher_with_host.call(request:, args: empty_args, channel:)
    end
    # The one send landed before the lease moved.
    assert_equal(["only"], channel.sent)
  ensure
    host&.stop!
  end

  test "BidiLeaseChannel raises StaleLease on send when entry.lost flips" do
    entry = Durababble::ObjectStreamHost::Entry.new(refcount: 1, lost: false)
    inner = CapturingChannel.new
    leased = Durababble::BidiDispatcher::BidiLeaseChannel.new(inner, entry:)

    leased.send("ok")
    entry.lost = true

    assert_raises(Durababble::WorkflowRpc::StaleLease) { leased.send("late") }
    assert_equal(["ok"], inner.sent)
    assert leased.cancelled?
  end

  test "BidiLeaseChannel cancelled? ORs entry.lost with inner cancellation" do
    entry = Durababble::ObjectStreamHost::Entry.new(refcount: 1, lost: false)
    inner_alive = CapturingChannel.new
    leased_alive = Durababble::BidiDispatcher::BidiLeaseChannel.new(inner_alive, entry:)

    refute leased_alive.cancelled?
    entry.lost = true
    assert leased_alive.cancelled?

    inner_dead = CapturingChannel.new(cancelled: true)
    leased_dead = Durababble::BidiDispatcher::BidiLeaseChannel.new(
      inner_dead,
      entry: Durababble::ObjectStreamHost::Entry.new(refcount: 1, lost: false),
    )
    assert leased_dead.cancelled?
  end

  test "BidiLeaseChannel receive surfaces lease loss as StaleLease" do
    entry = Durababble::ObjectStreamHost::Entry.new(refcount: 1, lost: false)
    blocking_inner = Object.new
    # `receive` parks forever on a never-signaled notification, modelling a
    # handler blocked waiting for the peer when the lease is yanked.
    blocking_inner.define_singleton_method(:receive) { Async::Notification.new.wait }

    Async do |task|
      leased = Durababble::BidiDispatcher::BidiLeaseChannel.new(blocking_inner, entry:)
      task.async do
        task.sleep(0.05)
        entry.lost = true
      end

      assert_raises(Durababble::WorkflowRpc::StaleLease) { leased.receive }
    end.wait
  end

  test "dispatcher rebinds the resident instance in query context" do
    object_class = Class.new(Durababble::DurableObject) do
      object_type "bidi_query_ctx"
      expose_bidi :touch
      define_method(:touch) do |channel|
        channel.send(current_state) # read path works
        update_state("nope")        # mutation guard fires
      end
    end
    channel = CapturingChannel.new
    request = transient_request(class_name: "bidi_query_ctx", method: "touch")

    error = assert_raises(Durababble::Error) do
      dispatcher(objects: [object_class], store: FakeStreamStore.new(object_state: { "count" => 5 }))
        .call(request:, args: empty_args, channel:)
    end
    assert_match(/cannot update durable object state from an exposed query/, error.message)
    assert_equal([{ "count" => 5 }], channel.sent)
  end

  private

  def dispatcher(store:, workflows: [], objects: [], node_id: "node-a")
    Durababble::BidiDispatcher.new(store:, workflows:, objects:, node_id:)
  end

  def transient_request(class_name:, method:, object_id: "obj-1", worker_pool: "default", workflow_id: "")
    Durababble::Rpc::Messages::TransientRequest.new(
      worker_pool:,
      class_name:,
      durable_object_id: object_id,
      method:,
      workflow_id:,
    )
  end

  def empty_args
    { "args" => [], "kwargs" => {} }
  end
end
