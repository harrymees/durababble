# typed: false
# frozen_string_literal: true

require_relative "../test_helper"

class DurababbleDurableObjectTest < DurababbleTestCase
  AccountState = Data.define(:balance_cents) do
    def credit(amount)
      with(balance_cents: balance_cents + amount)
    end

    def debit(amount)
      with(balance_cents: balance_cents - amount)
    end
  end

  class ApiTestAccount < Durababble::DurableObject
    def initialize_state
      AccountState.new(balance_cents: 0)
    end

    expose_command retry: { maximum_attempts: 2 }
    def credit(amount_cents)
      update_state(current_state.credit(amount_cents))
    end

    expose_command def debit(amount_cents)
      raise ArgumentError, "insufficient funds" if current_state.balance_cents < amount_cents

      update_state(current_state.debit(amount_cents))
    end

    expose def balance
      current_state.balance_cents
    end
  end

  class EmptyMailboxStore
    attr_reader :claimed

    def initialize
      @claimed = []
    end

    def claim_inbox_messages(**kwargs)
      @claimed << kwargs
      []
    end

    # The executor drains inside an ephemeral residency host, which claims the
    # unified object lease before the loop and evicts (releasing it) after.
    # Doubles that don't model leases answer with the requested worker so the
    # host's ownership assertion passes, and no-op the release.
    def claim_object_lease(worker_id:, **) = { "worker_id" => worker_id }
    def release_object_lease(**) = false
  end

  class ClaimlessTestObject < Durababble::DurableObject
    expose_command def mutate
      update_state({ "mutated" => true })
    end
  end

  class BranchCommandStore
    attr_reader :completed, :failed, :retried

    def initialize(complete_result: ActiveRecord::Result.empty(affected_rows: 1), messages: nil, state: { "value" => 1 })
      @complete_result = complete_result
      @state = state
      @completed = []
      @failed = []
      @retried = []
      @messages = messages || [
        {
          "id" => "cmd-1",
          "target_kind" => "object",
          "target_type" => "clean_command_object",
          "target_id" => "clean",
          "message_kind" => "ask",
          "method_name" => "read_only",
          "payload" => { "method_name" => "read_only", "args" => [], "kwargs" => {} },
          "attempts" => 1,
        },
      ]
    end

    def claim_inbox_messages(**)
      message = @messages.shift
      message ? [message] : []
    end

    def object_state(object_type:, object_id:) = @state

    def object_state_entry(object_type:, object_id:)
      @state.nil? ? Durababble::Store::NO_OBJECT_STATE : @state
    end

    def complete_object_command(command_id:, result:, **kwargs)
      @completed << [command_id, result]
      @state = kwargs.fetch(:state) if kwargs.key?(:state) && !kwargs.fetch(:state).equal?(Durababble::Store::NO_OBJECT_STATE)
      @complete_result
    end

    def fail_object_command(command_id:, error:, worker_id:, terminal: false)
      @failed << [command_id, error, worker_id, terminal]
    end

    def retry_object_command(command_id:, error:, worker_id:, ready_at:)
      @retried << [command_id, error, worker_id, ready_at]
    end

    # See EmptyMailboxStore: the drain runs inside an ephemeral residency host
    # that claims the lease before the loop and evicts it after, so doubles must
    # answer both calls even when they don't model leases.
    def claim_object_lease(worker_id:, **) = { "worker_id" => worker_id }
    def release_object_lease(**) = false
  end

  class AskWaitStore
    attr_reader :enqueued, :waits, :deliveries, :migrations

    def initialize
      @enqueued = []
      @waits = []
      @deliveries = []
      @migrations = 0
    end

    def migrate!
      @migrations += 1
      true
    end

    def enqueue_object_command(**kwargs)
      @enqueued << kwargs
      "cmd-#{@enqueued.length}"
    end

    def deliver_target_message(**kwargs)
      @deliveries << kwargs
      false
    end

    def wait_for_inbox_message(message_id, poll_interval: 0.05, timeout: 10)
      @waits << { message_id:, poll_interval:, timeout: }
      "waited:#{message_id}"
    end
  end

  class MaterializedMailboxPoolStore < AskWaitStore
    def initialize(worker_pool)
      super()
      @worker_pool = worker_pool
    end

    def inbox_message(_message_id)
      { "worker_pool" => @worker_pool }
    end
  end

  class QueryRoutingClient
    attr_reader :calls

    def initialize(result: "remote-result", error: nil)
      @result = result
      @error = error
      @calls = []
    end

    def call_transient(**kwargs)
      @calls << kwargs
      raise @error if @error

      @result
    end
  end

  class QueryRoutingStore
    attr_reader :object_state_reads, :client, :claims, :releases, :activations
    attr_accessor :local_worker_id, :local_transient_handler, :local_stream_host

    def initialize(lease: nil, messages: [], state: { "value" => "local" }, client: QueryRoutingClient.new, activation_owner: nil)
      @lease = lease
      @messages = messages
      @state = state
      @client = client
      @activation_owner = activation_owner
      @object_state_reads = 0
      @claims = []
      @releases = []
      @activations = []
      @local_worker_id = nil
      @local_transient_handler = nil
      @local_stream_host = nil
    end

    def current_object_lease(_object_type, _object_id) = @lease

    # Models the scheduler activating the object: once a client upserts an
    # activation, a worker claims the per-object lease, so the next poll finds an
    # owner. When no `activation_owner` is configured, the lease never appears and
    # `pull_object_owner` times out into `NoActiveLease`.
    def upsert_target_activation(**kwargs)
      @activations << kwargs
      @lease ||= @activation_owner
    end

    def claim_object_lease(worker_pool:, object_type:, object_id:, worker_id:, lease_seconds:)
      @claims << { worker_pool:, object_type:, object_id:, worker_id:, lease_seconds: }
      return if @lease && @lease.fetch("worker_id") != worker_id

      @lease = {
        "worker_pool" => worker_pool,
        "object_type" => object_type,
        "object_id" => object_id,
        "worker_id" => worker_id,
        "locked_until" => Time.now + lease_seconds,
      }
    end

    def release_object_lease(object_type:, object_id:, worker_id:)
      @releases << { object_type:, object_id:, worker_id: }
      @lease = nil if @lease&.fetch("worker_id") == worker_id
      true
    end

    def rpc_client_factory = ->(_address) { @client }

    def inbox_messages_for(**) = @messages

    def object_state_entry(object_type:, object_id:)
      @object_state_reads += 1
      @state.nil? ? Durababble::Store::NO_OBJECT_STATE : @state
    end

    def object_state(object_type:, object_id:, worker_pool: "default") = object_state_entry(object_type:, object_id:)
  end

  class HandoffRoutingStore < QueryRoutingStore
    def initialize(leases:, clients:)
      super(lease: nil)
      @leases = leases
      @clients = clients
    end

    def current_object_lease(_object_type, _object_id)
      @leases.length > 1 ? @leases.shift : @leases.first
    end

    def rpc_client_factory = ->(worker_id) { @clients.fetch(worker_id) }
  end

  class LeaseLossStore
    def initialize(store, worker_id:)
      @store = store
      @worker_id = worker_id
      @lease_checks = 0
    end

    def current_object_lease(object_type, object_id)
      @lease_checks += 1
      @store.release_worker_leases!(worker_id: @worker_id) if @lease_checks == 2
      @store.current_object_lease(object_type, object_id)
    end

    def method_missing(method_name, *args, **kwargs, &block)
      @store.public_send(method_name, *args, **kwargs, &block)
    end

    def respond_to_missing?(method_name, include_private = false)
      @store.respond_to?(method_name, include_private) || super
    end
  end

  class CleanCommandObject < Durababble::DurableObject
    expose_command def read_only
      "unchanged"
    end
  end

  class QueryRoutingObject < Durababble::DurableObject
    object_type "query_routing_object"

    def initialize_state
      { "value" => "initial" }
    end

    expose def value(prefix: nil)
      [prefix, current_state.fetch("value")].compact.join(":")
    end
  end

  class QueryStartsWorkflowObject < Durababble::DurableObject
    object_type "query_starts_workflow_object"

    def initialize_state
      { "value" => "initial" }
    end

    expose def boom
      start_workflow(Object, nil)
    end
  end

  class ColocateChildWorkflow < Durababble::Workflow
    workflow_name "colocate_child_workflow"

    def run(input) = input
  end

  # Captures the colocate argument the durable object public API forwards to the
  # store, so we can assert start_workflow / start_object pass true/false/String
  # through verbatim (owner resolution itself is covered at the store layer).
  class ColocateForwardingStore
    attr_reader :workflow_starts, :object_starts

    def initialize
      @workflow_starts = []
      @object_starts = []
    end

    def start_child_workflow(**kwargs)
      @workflow_starts << kwargs
      colocate = kwargs.fetch(:colocate)
      owner_id = colocate == true ? kwargs.fetch(:parent_object_id) : (colocate || nil)
      # Echo the request back as the persisted child row so ChildWorkflowReuse
      # validation (run by start_workflow) sees a matching, consistent record.
      {
        "origin_kind" => kwargs.fetch(:origin_kind),
        "parent_workflow_id" => kwargs[:parent_workflow_id],
        "parent_command_id" => kwargs[:parent_command_id],
        "parent_object_type" => kwargs[:parent_object_type],
        "parent_object_id" => kwargs[:parent_object_id],
        "parent_object_command_id" => kwargs[:parent_object_command_id],
        "child_workflow_name" => kwargs.fetch(:child_workflow_name),
        "child_workflow_id" => kwargs.fetch(:child_workflow_id),
        "input" => kwargs.fetch(:input),
        "worker_pool" => kwargs.fetch(:worker_pool),
        "cancellation_policy" => kwargs.fetch(:cancellation_policy),
        "colocated_owner_object_type" => owner_id.nil? ? nil : kwargs.fetch(:parent_object_type),
        "colocated_owner_object_id" => owner_id,
      }
    end

    def start_child_object(**kwargs)
      @object_starts << kwargs
      nil
    end
  end

  # Records every lifecycle hook and command/query body on a class-level log so
  # residency tests can prove the warm-instance contract end to end: on_create /
  # on_load fires exactly once before the first op, the resident instance is
  # reused across follow-up ops (no reload), and on_destroy fires on handoff.
  class LifecycleTestObject < Durababble::DurableObject
    object_type "lifecycle_test_object"

    class << self
      attr_accessor :events

      def record(event, id)
        (self.events ||= []) << [event, id]
      end
    end

    def initialize_state
      { "count" => 0 }
    end

    def on_create = self.class.record(:on_create, durable_id)
    def on_load = self.class.record(:on_load, durable_id)
    def on_destroy = self.class.record(:on_destroy, durable_id)

    expose_command def bump
      self.class.record(:bump_body, durable_id)
      update_state({ "count" => current_state.fetch("count") + 1 })
      current_state.fetch("count")
    end

    expose def count
      self.class.record(:count_query, durable_id)
      current_state.fetch("count")
    end
  end

  class ReadGateObject < Durababble::DurableObject
    object_type "read_gate_object"

    def initialize_state
      { "value" => "initial" }
    end

    expose_command def set(value)
      update_state({ "value" => value })
    end

    expose_command def fail_head
      raise "blocked head"
    end

    expose def value
      current_state.fetch("value")
    end

    expose def prefixed_value(prefix:)
      "#{prefix}:#{current_state.fetch("value")}"
    end

    expose def unsafe_set_from_query(value)
      update_state({ "value" => value })
    end
  end

  class LongScheduleAskObject < Durababble::DurableObject
    expose_command retry: { maximum_attempts: 3, schedule: [11, 13] }
    def eventually
      "ok"
    end
  end

  class ExponentialBackoffAskObject < Durababble::DurableObject
    expose_command retry: { maximum_attempts: 4, initial_interval: 2, backoff_coefficient: 3, maximum_interval: 10 }
    def eventually
      "ok"
    end
  end

  class UnboundedAskObject < Durababble::DurableObject
    expose_command retry: { maximum_attempts: nil, schedule: [11] }
    def eventually
      "ok"
    end
  end

  class WakeTestObject < Durababble::DurableObject
    def on_wake(name:, payload:)
      update_state(payload.merge("woken" => true, "wake_name" => name))
      "awake"
    end
  end

  class AlarmTestObject < Durababble::DurableObject
    def initialize_state
      { "scheduled" => [], "wakes" => [], "canceled" => [] }
    end

    expose_command def schedule_alarm(name, at, payload)
      schedule_wake(name:, at:, payload:)
      update_state(current_state.merge("scheduled" => current_state.fetch("scheduled") + [name]))
      "scheduled"
    end

    expose_command def schedule_many(specs)
      specs.each { |spec| schedule_wake(name: spec.fetch("name"), at: spec.fetch("at"), payload: spec.fetch("payload")) }
      update_state(current_state.merge("scheduled" => current_state.fetch("scheduled") + specs.map { |spec| spec.fetch("name") }))
      "scheduled-many"
    end

    expose_command def schedule_alarm_without_state(name, at, payload)
      schedule_wake(name:, at:, payload:)
      payload
    end

    expose_command def cancel_alarm(name)
      cancel_wake(name:)
      update_state(current_state.merge("canceled" => current_state.fetch("canceled") + [name]))
      "canceled"
    end

    expose_command def cancel_all_alarms
      cancel_all_wakes
      update_state(current_state.merge("canceled_all" => true))
      "canceled-all"
    end

    expose def snapshot
      current_state
    end

    def on_wake(name:, payload:)
      update_state(current_state.merge("wakes" => current_state.fetch("wakes") + [{ "name" => name, "payload" => payload }]))
      payload
    end
  end

  class NoWakeTestObject < Durababble::DurableObject
  end

  class PersistedNilStateObject < Durababble::DurableObject
    object_type "persisted_nil_state_object"

    def initialize_state
      { "initialized" => true }
    end

    expose def snapshot
      current_state
    end
  end

  class RetryStateTestCounter < Durababble::DurableObject
    def initialize_state
      { "count" => 0 }
    end

    expose_command retry: { maximum_attempts: 2, schedule: [0] }
    def increment_with_transient_failure
      update_state({ "count" => current_state.fetch("count") + 1 })
      raise "transient after state update" if command_context.attempt_number == 1

      current_state
    end

    expose_command def increment_and_fail
      update_state({ "count" => current_state.fetch("count") + 1 })
      raise "permanent after state update"
    end

    expose def count
      current_state.fetch("count")
    end
  end

  class CloudflareCounterExample < Durababble::DurableObject
    object_type "cloudflare_counter_example"

    def initialize_state
      { "value" => 0 }
    end

    expose_command def increment(amount = 1)
      update_state("value" => current_state.fetch("value") + amount)
    end

    expose_command def decrement(amount = 1)
      update_state("value" => current_state.fetch("value") - amount)
    end

    expose def value
      current_state.fetch("value")
    end
  end

  class CloudflareRpcTargetExample < Durababble::DurableObject
    object_type "cloudflare_rpc_target_example"

    def initialize_state
      { "sessions" => {} }
    end

    expose_command def connect(session_id, metadata)
      update_state(
        "sessions" => current_state.fetch("sessions").merge(
          session_id => metadata.merge("operation_id" => command_context.idempotency_key),
        ),
      )
    end

    expose def metadata_for(session_id)
      current_state.fetch("sessions").fetch(session_id)
    end
  end

  class CloudflareBatcherExample < Durababble::DurableObject
    object_type "cloudflare_batcher_example"

    def initialize_state
      { "messages" => [], "flushes" => [] }
    end

    expose_command def add(message)
      update_state(current_state.merge("messages" => current_state.fetch("messages") + [message]))
    end

    def on_wake(name:, payload:)
      messages = current_state.fetch("messages")
      update_state(
        "messages" => [],
        "flushes" => current_state.fetch("flushes") + [
          {
            "messages" => messages,
            "reason" => payload.fetch("reason"),
            "wake" => name,
          },
        ],
      )
    end

    expose def snapshot
      current_state
    end
  end

  class CloudflareTtlExample < Durababble::DurableObject
    object_type "cloudflare_ttl_example"

    def initialize_state
      { "value" => nil, "expires_at" => nil, "expired" => false }
    end

    expose_command def put(value, expires_at:)
      update_state("value" => value, "expires_at" => expires_at, "expired" => false)
    end

    def on_wake(name:, payload:)
      expires_at = current_state.fetch("expires_at")
      return current_state unless expires_at && payload.fetch("now") >= expires_at

      update_state("value" => nil, "expires_at" => nil, "expired" => true)
    end

    expose def snapshot
      current_state
    end
  end

  class CloudflareKvCoordinatorExample < Durababble::DurableObject
    object_type "cloudflare_kv_coordinator_example"

    def initialize_state
      { "kv" => {}, "versions" => {} }
    end

    expose_command def put(key, value)
      update_state(
        "kv" => current_state.fetch("kv").merge(key => value),
        "versions" => current_state.fetch("versions").merge(key => command_context.idempotency_key),
      )
    end

    expose def get(key)
      current_state.fetch("kv").fetch(key)
    end

    expose def version_for(key)
      current_state.fetch("versions").fetch(key)
    end
  end

  class CloudflareRoomExample < Durababble::DurableObject
    object_type "cloudflare_room_example"

    def initialize_state
      { "sessions" => {}, "messages" => [] }
    end

    expose_command def join(session_id, metadata)
      update_state(current_state.merge("sessions" => current_state.fetch("sessions").merge(session_id => metadata)))
    end

    expose_command def broadcast(body, from:)
      update_state(
        current_state.merge(
          "messages" => current_state.fetch("messages") + [
            {
              "from" => from,
              "body" => body,
              "member_count" => current_state.fetch("sessions").length,
            },
          ],
        ),
      )
    end

    expose def members
      current_state.fetch("sessions")
    end

    expose def transcript
      current_state.fetch("messages")
    end
  end

  class CloudflareReadableStreamExample < Durababble::DurableObject
    object_type "cloudflare_readable_stream_example"

    def initialize_state
      { "chunks" => [], "cursor" => 0 }
    end

    expose_command def append_chunks(chunks)
      update_state(current_state.merge("chunks" => current_state.fetch("chunks") + chunks))
    end

    expose_command def read_next(limit)
      cursor = current_state.fetch("cursor")
      next_cursor = [cursor + limit, current_state.fetch("chunks").length].min
      chunk = current_state.fetch("chunks")[cursor...next_cursor]
      update_state(current_state.merge("cursor" => next_cursor))
      chunk
    end

    expose def cursor
      current_state.fetch("cursor")
    end
  end

  test "does not execute a durable object command when no mailbox row can be claimed" do
    store = EmptyMailboxStore.new
    executor = Durababble::DurableObjectExecutor.new(
      store:,
      objects: { ClaimlessTestObject.object_type => ClaimlessTestObject },
      worker_id: "worker-a",
      lease_seconds: 9,
    )

    assert_equal 0, executor.drain_object_inbox(ClaimlessTestObject.object_type, object_id: "object-1")
    assert_equal(
      [
        {
          worker_pool: "default",
          target_kind: "object",
          target_type: ClaimlessTestObject.object_type,
          target_id: "object-1",
          worker_id: "worker-a",
          lease_seconds: 9,
          limit: 1,
        },
      ],
      store.claimed,
    )
  end

  test "derives fallback object types, ignores unknown macros, and saves state through the store" do
    anonymous_object = Class.new(Durababble::DurableObject)
    assert_match(/\A\d+\z/, anonymous_object.object_type)

    odd_object = Class.new(Durababble::DurableObject)
    odd_object.instance_variable_set(:@pending_durable_macro, [:unknown, {}])
    odd_object.class_eval { def ignored_macro = true }

    save_store = Object.new
    saved = []
    save_store.define_singleton_method(:save_object_state) { |**kwargs| saved << kwargs }
    object = anonymous_object.new(durable_id: "obj-1", store: save_store)
    object.update_state({ "saved" => true })
    assert_equal [{ worker_pool: "default", object_type: anonymous_object.object_type, object_id: "obj-1", state: { "saved" => true } }], saved
  end

  test "memoizes nil initialized durable object state" do
    nil_state_object = Class.new(Durababble::DurableObject) do
      attr_reader :initializations

      def initialize(*args, **kwargs)
        @initializations = 0
        super
      end

      def initialize_state
        @initializations += 1
        nil
      end
    end
    object = nil_state_object.new

    assert_nil object.current_state
    assert_nil object.current_state
    assert_equal 1, object.initializations
  end

  test "records and rejects durable object wake changes in the right contexts" do
    wake_at = Time.utc(2026, 5, 25, 14, 0, 0)
    later_at = Time.utc(2026, 5, 25, 15, 0, 0)
    context = Durababble::CommandContext.new(object_type: "alarm_test_object", durable_id: "alarm-guard", command_id: "cmd-guard", attempt_number: 1, idempotency_key: "idem", worker_id: "worker", lease_seconds: 60)

    command_object = AlarmTestObject.new(durable_id: "alarm-guard", command_context: context)
    assert_same wake_at, command_object.schedule_wake(name: "ttl", at: wake_at, payload: { "name" => "guard" })
    assert_same later_at, command_object.schedule_wake(name: "retry", at: later_at)
    assert_equal true, command_object.cancel_wake(name: "ttl")
    assert_equal true, command_object.cancel_all_wakes

    changes = command_object.wakeup_changes
    assert_equal 4, changes.length
    assert_equal [:schedule, :schedule, :cancel, :cancel_all], changes.map(&:action)
    assert_equal ["ttl", "retry", "ttl", nil], changes.map(&:name)
    assert_equal [wake_at, later_at, nil, nil], changes.map(&:wake_at)
    assert_equal({ "name" => "guard" }, changes.first.payload)
    assert_nil changes.fetch(1).payload

    assert_raises_matching(Durababble::Error, /wake name cannot be empty/) do
      command_object.schedule_wake(name: "", at: wake_at)
    end
    assert_raises_matching(Durababble::Error, /wake name cannot exceed 191 bytes/) do
      command_object.schedule_wake(name: "a" * 192, at: wake_at)
    end
    assert_raises_matching(Durababble::Error, /wake name cannot be empty/) do
      command_object.cancel_wake(name: "")
    end

    no_command_object = AlarmTestObject.new(durable_id: "alarm-guard")
    assert_raises_matching(Durababble::Error, /can only be scheduled from object commands/) do
      no_command_object.schedule_wake(name: "ttl", at: wake_at)
    end
    assert_raises_matching(Durababble::Error, /can only be canceled from object commands/) do
      no_command_object.cancel_wake(name: "ttl")
    end
    assert_raises_matching(Durababble::Error, /can only be canceled from object commands/) do
      no_command_object.cancel_all_wakes
    end

    query_object = AlarmTestObject.new(durable_id: "alarm-guard", command_context: context)
    query_object.instance_variable_set(:@__durababble_query_context, true)
    assert_raises_matching(Durababble::Error, /cannot schedule durable object wakeups from an exposed query/) do
      query_object.schedule_wake(name: "ttl", at: wake_at)
    end
    assert_raises_matching(Durababble::Error, /cannot cancel durable object wakeups from an exposed query/) do
      query_object.cancel_wake(name: "ttl")
    end
    assert_raises_matching(Durababble::Error, /cannot cancel durable object wakeups from an exposed query/) do
      query_object.cancel_all_wakes
    end
  end

  durababble_store_backends.each do |backend|
    test "does not reinitialize persisted nil durable object state with #{backend.name}" do
      with_durababble_store(backend, "nil_object_state") do |store|
        store.save_object_state(object_type: PersistedNilStateObject.object_type, object_id: "nil-state", state: nil)
        make_resident_node(store, PersistedNilStateObject, worker_id: "nil-state-node")

        assert_nil PersistedNilStateObject.handle("nil-state", store:).snapshot
      end
    end
  end

  test "completes read-only commands and fails them when the completion lease is lost" do
    clean_command_store = BranchCommandStore.new
    clean_executor = Durababble::DurableObjectExecutor.new(
      store: clean_command_store,
      objects: { CleanCommandObject.object_type => CleanCommandObject },
      worker_id: "worker-a",
      lease_seconds: 30,
    )
    assert_equal 1, clean_executor.drain_object_inbox(CleanCommandObject.object_type, object_id: "clean")
    assert_equal 1, clean_command_store.completed.length

    lost_lease_store = BranchCommandStore.new(complete_result: ActiveRecord::Result.empty(affected_rows: 0))
    lost_executor = Durababble::DurableObjectExecutor.new(
      store: lost_lease_store,
      objects: { CleanCommandObject.object_type => CleanCommandObject },
      worker_id: "worker-a",
      lease_seconds: 30,
    )
    assert_raises(Durababble::LeaseConflict) do
      lost_executor.drain_object_inbox(CleanCommandObject.object_type, object_id: "clean")
    end
    assert_empty lost_lease_store.failed
  end

  test "fails unsupported and unknown object mailbox messages without running user commands" do
    unsupported = BranchCommandStore.new(messages: [
      {
        "id" => "msg-unsupported",
        "target_kind" => "object",
        "target_type" => CleanCommandObject.object_type,
        "target_id" => "clean",
        "message_kind" => "mystery",
        "payload" => {},
        "attempts" => 1,
      },
    ])
    unsupported_executor = Durababble::DurableObjectExecutor.new(
      store: unsupported,
      objects: [CleanCommandObject],
      worker_id: "worker-a",
      lease_seconds: 30,
    )
    assert_equal 1, unsupported_executor.drain_object_inbox(CleanCommandObject.object_type, object_id: "clean")
    assert_equal [["msg-unsupported", "Durababble::Error: unsupported object inbox message mystery", "worker-a", true]], unsupported.failed

    unknown = BranchCommandStore.new(messages: [
      {
        "id" => "msg-unknown",
        "target_kind" => "object",
        "target_type" => CleanCommandObject.object_type,
        "target_id" => "clean",
        "message_kind" => "ask",
        "method_name" => "missing",
        "payload" => { "method_name" => "missing", "args" => [], "kwargs" => {} },
        "attempts" => 1,
      },
    ])
    unknown_executor = Durababble::DurableObjectExecutor.new(
      store: unknown,
      objects: [CleanCommandObject],
      worker_id: "worker-a",
      lease_seconds: 30,
    )
    assert_equal 1, unknown_executor.drain_object_inbox(CleanCommandObject.object_type, object_id: "clean")
    assert_equal [["msg-unknown", "Durababble::WorkflowRpc::UnknownCommand: missing", "worker-a", true]], unknown.failed
  end

  test "handles object wake messages with and without lifecycle handlers" do
    wake = BranchCommandStore.new(
      messages: [
        {
          "id" => "wake-1",
          "target_kind" => "object",
          "target_type" => WakeTestObject.object_type,
          "target_id" => "wake-object",
          "message_kind" => "wake",
          "method_name" => "timer-wake",
          "payload" => { "reason" => "timer" },
          "attempts" => 1,
        },
      ],
      state: nil,
    )
    wake_executor = Durababble::DurableObjectExecutor.new(
      store: wake,
      objects: [WakeTestObject],
      worker_id: "worker-a",
      lease_seconds: 30,
    )
    assert_equal 1, wake_executor.drain_object_inbox(WakeTestObject.object_type, object_id: "wake-object")
    assert_equal [["wake-1", "awake"]], wake.completed
    assert_equal(
      { "reason" => "timer", "woken" => true, "wake_name" => "timer-wake" },
      wake.object_state(object_type: WakeTestObject.object_type, object_id: "wake-object"),
    )

    no_wake = BranchCommandStore.new(messages: [
      {
        "id" => "wake-2",
        "target_kind" => "object",
        "target_type" => NoWakeTestObject.object_type,
        "target_id" => "wake-object",
        "message_kind" => "wake",
        "payload" => {},
        "attempts" => 1,
      },
    ])
    no_wake_executor = Durababble::DurableObjectExecutor.new(
      store: no_wake,
      objects: [NoWakeTestObject],
      worker_id: "worker-a",
      lease_seconds: 30,
    )
    assert_equal 1, no_wake_executor.drain_object_inbox(NoWakeTestObject.object_type, object_id: "wake-object")
    assert_equal [["wake-2", nil]], no_wake.completed
  end

  test "covers object at, unknown tell, and unbounded retry metadata branches" do
    assert_instance_of Durababble::DurableObjectRef, CleanCommandObject.at("clean", store: Object.new)
    assert_instance_of Durababble::DurableObjectRef, CleanCommandObject.handle("clean", store: Object.new)
    assert_instance_of Durababble::DurableObjectRef, CleanCommandObject.at("clean", engine: Durababble::Engine.new(store: Object.new))
    assert_not_respond_to CleanCommandObject, :ref
    assert_raises(NoMethodError) { CleanCommandObject.tell("clean", :missing, store: Object.new) }
    assert_raises(ArgumentError) { CleanCommandObject.at("clean", store: Object.new, engine: Durababble::Engine.new(store: Object.new)) }

    unbounded = Durababble::RetryPolicy.new(maximum_attempts: nil)
    assert_nil unbounded.maximum_attempts_limit
    assert_equal 3, Durababble::RetryPolicy.new(maximum_attempts: 3).maximum_attempts_limit
  end

  test "durable object handles and tells use default and explicit engines" do
    explicit_store = AskWaitStore.new
    explicit_engine = Durababble::Engine.new(store: explicit_store)
    assert_equal("waited:cmd-1", CleanCommandObject.at("object-1", engine: explicit_engine).read_only)
    assert_equal("cmd-2", CleanCommandObject.tell("object-1", :read_only, engine: explicit_engine))
    assert_equal(["ask", "tell"], explicit_store.enqueued.map { |command| command.fetch(:message_kind) })
    assert_equal(0, explicit_store.migrations)

    default_store = AskWaitStore.new
    Durababble.default_engine = Durababble::Engine.new(store: default_store)
    assert_equal("waited:cmd-1", CleanCommandObject.at("object-2").read_only)
    assert_equal("cmd-2", CleanCommandObject.tell("object-2", :read_only))
    assert_equal(["ask", "tell"], default_store.enqueued.map { |command| command.fetch(:message_kind) })
    assert_equal(0, default_store.migrations)
  ensure
    Durababble.default_store = nil
  end

  test "waits long enough for synchronous asks to exhaust finite retry policies" do
    long_schedule_store = AskWaitStore.new
    assert_equal "waited:cmd-1", LongScheduleAskObject.handle("object-1", store: long_schedule_store).eventually
    assert_equal 3, long_schedule_store.enqueued.first.fetch(:max_attempts)
    assert_equal 34, long_schedule_store.waits.first.fetch(:timeout)

    exponential_store = AskWaitStore.new
    assert_equal "waited:cmd-1", ExponentialBackoffAskObject.handle("object-1", store: exponential_store).eventually
    assert_equal 4, exponential_store.enqueued.first.fetch(:max_attempts)
    assert_equal 28, exponential_store.waits.first.fetch(:timeout)
  end

  test "does not impose the default ask wait timeout on unbounded retry policies" do
    store = AskWaitStore.new
    assert_equal "waited:cmd-1", UnboundedAskObject.handle("object-1", store:).eventually
    assert_nil store.enqueued.first.fetch(:max_attempts)
    assert_nil store.waits.first.fetch(:timeout)
  end

  test "durable object handles use configured worker pool and idempotency defaults" do
    store = AskWaitStore.new
    handle = CleanCommandObject.handle("object-1", store:, worker_pool: "priority", idempotency_key: "default-key")

    assert_equal "waited:cmd-1", handle.read_only
    assert_equal "default-key", store.enqueued.first.fetch(:idempotency_key)
    assert_equal "priority", store.deliveries.first.fetch(:worker_pool)

    assert_equal "waited:cmd-2", handle.read_only(idempotency_key: "override-key")
    assert_equal "override-key", store.enqueued.last.fetch(:idempotency_key)
    assert_equal "priority", store.deliveries.last.fetch(:worker_pool)
  end

  test "routes exposed object queries through the active owner instead of reading caller state" do
    client = QueryRoutingClient.new(result: "owner-value")
    store = QueryRoutingStore.new(
      lease: { "worker_id" => "owner-node", "worker_pool" => "owner-pool", "locked_until" => Time.now + 30 },
      state: { "value" => "caller-stale" },
      client:,
    )

    assert_equal "owner-value", QueryRoutingObject.handle("object-1", store:, worker_pool: "priority").value(prefix: "seen")
    assert_equal 0, store.object_state_reads
    assert_empty store.claims
    assert_equal(
      [
        {
          worker_pool: "owner-pool",
          class_name: QueryRoutingObject.object_type,
          durable_object_id: "object-1",
          method: "value",
          args: { "args" => [], "kwargs" => { prefix: "seen" } },
        },
      ],
      client.calls,
    )
  end

  test "uses a local transient fast path when the current runtime owns the object" do
    client = QueryRoutingClient.new(result: "remote-value")
    store = QueryRoutingStore.new(
      lease: { "worker_id" => "owner-node", "locked_until" => Time.now + 30 },
      state: { "value" => "caller-stale" },
      client:,
    )
    local_calls = []
    store.local_worker_id = "owner-node"
    store.local_transient_handler = lambda do |request:, args:|
      local_calls << [request.class_name, request["object_id"], request["method"], args]
      "local-owner-value"
    end

    assert_equal "local-owner-value", QueryRoutingObject.handle("object-1", store:).value(prefix: "seen")
    assert_empty client.calls
    assert_equal 0, store.object_state_reads
    assert_empty store.claims
    assert_equal [[QueryRoutingObject.object_type, "object-1", "value", { "args" => [], "kwargs" => { prefix: "seen" } }]], local_calls
  end

  test "routes to the lease owner when this node is not the owner" do
    client = QueryRoutingClient.new(result: "owner-value")
    store = QueryRoutingStore.new(
      lease: { "worker_id" => "owner-node", "worker_pool" => "owner-pool", "locked_until" => Time.now + 30 },
      state: { "value" => "caller-stale" },
      client:,
    )

    assert_equal "owner-value", QueryRoutingObject.handle("object-1", store:).value
    assert_equal 1, client.calls.length
    assert_equal 0, store.object_state_reads
    assert_empty store.claims
  end

  test "stops retrying transient routing once the owner keeps reporting a stale lease" do
    store = QueryRoutingStore.new(
      lease: { "worker_id" => "owner-node", "worker_pool" => "owner-pool", "locked_until" => Time.now + 30 },
      client: QueryRoutingClient.new(error: Durababble::WorkflowRpc::StaleLease.new("lease moved")),
    )

    assert_raises_matching(Durababble::WorkflowRpc::StaleLease, /lease moved/) do
      QueryRoutingObject.handle("object-1", store:).value
    end
    assert_equal Durababble::DurableObjectRef::TRANSIENT_ROUTE_ATTEMPTS, store.client.calls.length
  end

  test "a no-host process never claims a caller-local lease; it activate-poll-routes the read to the owner" do
    store = QueryRoutingStore.new(
      lease: nil,
      client: QueryRoutingClient.new(result: "routed-value"),
      activation_owner: { "worker_id" => "owner-node", "locked_until" => Time.now + 30 },
    )
    store.local_worker_id = "claimer-node"

    assert_equal "routed-value", QueryRoutingObject.handle("object-1", store:).value
    assert_empty store.claims
    assert_empty store.releases
    assert_equal 1, store.activations.length
  end

  test "a no-owner read in a residency-host process claims the lease, becomes the resident owner, and stays resident" do
    store = QueryRoutingStore.new(lease: nil, state: { "value" => "resident-value" })
    store.local_worker_id = "claimer-node"
    host = Durababble::ObjectStreamHost.new(
      store:,
      worker_id: "claimer-node",
      node_id: "claimer-node",
      lease_seconds: 30,
      renew_interval: 1.0,
      objects: [QueryRoutingObject],
    )
    with_local_stream_host(store, host) do
      assert_equal "resident-value", QueryRoutingObject.handle("object-1", store:).value
      assert_equal 1, store.claims.length
      assert_equal "claimer-node", store.claims.first.fetch(:worker_id)
      assert_empty store.releases
      assert host.holds?(worker_pool: "default", object_type: QueryRoutingObject.object_type, object_id: "object-1")
    end
  end

  test "a residency host owned by a different worker id does not claim locally; it activate-poll-routes to the owner" do
    store = QueryRoutingStore.new(
      lease: nil,
      client: QueryRoutingClient.new(result: "routed-value"),
      activation_owner: { "worker_id" => "owner-node", "locked_until" => Time.now + 30 },
    )
    store.local_worker_id = "claimer-node"
    host = Durababble::ObjectStreamHost.new(
      store:,
      worker_id: "other-node",
      node_id: "other-node",
      lease_seconds: 30,
      renew_interval: 1.0,
      objects: [QueryRoutingObject],
    )
    with_local_stream_host(store, host) do
      assert_equal "routed-value", QueryRoutingObject.handle("object-1", store:).value
      assert_empty store.claims
      assert_empty store.releases
      assert_equal 1, store.activations.length
      refute host.holds?(worker_pool: "default", object_type: QueryRoutingObject.object_type, object_id: "object-1")
    end
  end

  test "a residency host with no store-local worker id does not claim locally; it activate-poll-routes to the owner" do
    store = QueryRoutingStore.new(
      lease: nil,
      client: QueryRoutingClient.new(result: "routed-value"),
      activation_owner: { "worker_id" => "owner-node", "locked_until" => Time.now + 30 },
    )
    store.local_worker_id = nil
    host = Durababble::ObjectStreamHost.new(
      store:,
      worker_id: "host-node",
      node_id: "host-node",
      lease_seconds: 30,
      renew_interval: 1.0,
      objects: [QueryRoutingObject],
    )
    with_local_stream_host(store, host) do
      assert_equal "routed-value", QueryRoutingObject.handle("object-1", store:).value
      assert_empty store.claims
      assert_equal 1, store.activations.length
      refute host.holds?(worker_pool: "default", object_type: QueryRoutingObject.object_type, object_id: "object-1")
    end
  end

  test "rejects starting a workflow from within an exposed query" do
    store = QueryRoutingStore.new(lease: nil, state: { "value" => "initial" })
    make_resident_node(store, QueryStartsWorkflowObject, worker_id: "query-node")

    assert_raises_matching(Durababble::Error, /cannot start workflows from an exposed query/) do
      QueryStartsWorkflowObject.handle("object-1", store:).boom
    end
  end

  test "start_workflow and start_object forward the colocate argument verbatim to the store" do
    context = Durababble::CommandContext.new(object_type: "read_gate_object", durable_id: "owner-1", command_id: "cmd-1", attempt_number: 1, idempotency_key: "idem", worker_id: "worker", lease_seconds: 60)

    [false, true, "sibling-7"].each do |colocate|
      store = ColocateForwardingStore.new
      object = ReadGateObject.new(durable_id: "owner-1", command_context: context, store:)

      object.start_workflow(ColocateChildWorkflow, { "value" => "v" }, id: "wf-#{colocate}", colocate:)
      object.start_object(ReadGateObject, id: "child-#{colocate}", colocate:)

      assert_equal 1, store.workflow_starts.length
      assert_equal 1, store.object_starts.length
      assert_equal colocate, store.workflow_starts.first.fetch(:colocate)
      assert_equal colocate, store.object_starts.first.fetch(:colocate)
    end
  end

  test "a no-owner read raises NoActiveLease after the activate-poll-route window when no worker ever claims" do
    store = QueryRoutingStore.new(lease: nil, activation_owner: nil)
    store.local_worker_id = nil

    with_stream_pull_tunables(timeout: 0.2, poll_interval: 0.02, reupsert_interval: 0.1) do
      assert_raises_matching(Durababble::WorkflowRpc::NoActiveLease, /no worker established ownership/) do
        QueryRoutingObject.handle("object-1", store:).value
      end
    end
    refute_empty store.activations
    assert_empty store.claims
  end

  test "refreshes object ownership once when a transient RPC reports a stale lease" do
    old_client = QueryRoutingClient.new(error: Durababble::WorkflowRpc::StaleLease.new("object moved"))
    new_client = QueryRoutingClient.new(result: "new-owner-value")
    store = HandoffRoutingStore.new(
      leases: [
        { "worker_id" => "old-node", "locked_until" => Time.now + 30 },
        { "worker_id" => "new-node", "locked_until" => Time.now + 30 },
      ],
      clients: {
        "old-node" => old_client,
        "new-node" => new_client,
      },
    )

    assert_equal "new-owner-value", QueryRoutingObject.handle("object-1", store:).value
    assert_equal 1, old_client.calls.length
    assert_equal 1, new_client.calls.length
  end

  test "does not fall back to persisted object state when the owner RPC is unavailable" do
    store = QueryRoutingStore.new(
      lease: { "worker_id" => "owner-node", "locked_until" => Time.now + 30 },
      state: { "value" => "caller-stale" },
      client: QueryRoutingClient.new(error: Durababble::WorkflowRpc::NodeUnavailable.new("owner-node unavailable")),
    )

    assert_raises_matching(Durababble::WorkflowRpc::NodeUnavailable, /unavailable/) do
      QueryRoutingObject.handle("object-1", store:).value
    end
    assert_equal 0, store.object_state_reads
    assert_empty store.claims
    assert_equal 1, store.client.calls.length
    assert_equal "owner-node", store.current_object_lease(QueryRoutingObject.object_type, "object-1").fetch("worker_id")
  end

  test "becomes the resident owner when an unavailable short-lived owner releases before retry" do
    client = QueryRoutingClient.new(error: Durababble::WorkflowRpc::NodeUnavailable.new("raw worker unavailable"))
    store = HandoffRoutingStore.new(
      leases: [
        { "worker_id" => "raw-worker", "locked_until" => Time.now + 30 },
        nil,
      ],
      clients: {
        "raw-worker" => client,
      },
    )
    store.local_worker_id = "claimer-node"
    host = Durababble::ObjectStreamHost.new(
      store:,
      worker_id: "claimer-node",
      node_id: "claimer-node",
      lease_seconds: 30,
      renew_interval: 1.0,
      objects: [QueryRoutingObject],
    )

    # The first owner is unavailable and its lease then disappears, so the retry
    # finds no owner. With a residency host this process claims the lease and
    # serves the read from its own resident instance — never a throwaway. The
    # lease is retained (sticky) so the next read reuses the warm instance.
    with_local_stream_host(store, host) do
      assert_equal "local", QueryRoutingObject.handle("object-1", store:).value
      assert_equal 1, client.calls.length
      assert_equal 1, store.claims.length
      assert_equal "claimer-node", store.claims.first.fetch(:worker_id)
      assert_empty store.releases
      assert host.holds?(worker_pool: "default", object_type: QueryRoutingObject.object_type, object_id: "object-1")
    end
  end

  test "reroutes an exposed query when an unavailable owner has handed off" do
    old_client = QueryRoutingClient.new(error: Durababble::WorkflowRpc::NodeUnavailable.new("old owner unavailable"))
    new_client = QueryRoutingClient.new(result: "new-owner-value")
    store = HandoffRoutingStore.new(
      leases: [
        { "worker_id" => "old-node", "locked_until" => Time.now + 30 },
        { "worker_id" => "new-node", "locked_until" => Time.now + 30 },
      ],
      clients: {
        "old-node" => old_client,
        "new-node" => new_client,
      },
    )

    assert_equal "new-owner-value", QueryRoutingObject.handle("object-1", store:).value
    assert_equal 1, old_client.calls.length
    assert_equal 1, new_client.calls.length
    assert_equal 0, store.object_state_reads
    assert_empty store.claims
  end

  test "a residency host claims the object lease with the caller's worker pool and stays resident" do
    store = QueryRoutingStore.new(lease: nil, state: { "value" => "local" })
    store.local_worker_id = "claimer-node"
    host = Durababble::ObjectStreamHost.new(
      store:,
      worker_id: "claimer-node",
      node_id: "claimer-node",
      lease_seconds: 30,
      renew_interval: 1.0,
      objects: [QueryRoutingObject],
    )

    with_local_stream_host(store, host) do
      assert_equal "seen:local", QueryRoutingObject.handle("object-1", store:, worker_pool: "priority").value(prefix: "seen")
      assert_equal 1, store.claims.length
      assert_equal "priority", store.claims.first.fetch(:worker_pool)
      assert_equal QueryRoutingObject.object_type, store.claims.first.fetch(:object_type)
      assert_equal "object-1", store.claims.first.fetch(:object_id)
      assert_equal 30, store.claims.first.fetch(:lease_seconds)
      assert_equal "claimer-node", store.claims.first.fetch(:worker_id)
      # The resident read retains the lease (sticky) instead of releasing it.
      assert_empty store.releases
      assert host.holds?(worker_pool: "priority", object_type: QueryRoutingObject.object_type, object_id: "object-1")
    end
  end

  test "a resident read serves object queries even when a mailbox head is pending" do
    store = QueryRoutingStore.new(
      lease: nil,
      messages: [
        {
          "id" => "msg-1",
          "status" => "pending",
          "message_kind" => "tell",
          "sequence" => 1,
        },
      ],
      state: { "value" => "persisted" },
    )
    store.local_worker_id = "claimer-node"
    host = Durababble::ObjectStreamHost.new(
      store:,
      worker_id: "claimer-node",
      node_id: "claimer-node",
      lease_seconds: 30,
      renew_interval: 1.0,
      objects: [QueryRoutingObject],
    )

    # No node owns the object, so this process claims the lease and serves the
    # read from its resident instance. A pending mailbox head does not block it.
    with_local_stream_host(store, host) do
      assert_equal "persisted", QueryRoutingObject.handle("object-1", store:).value
      assert_equal 1, store.claims.length
      assert_empty store.releases
      assert host.holds?(worker_pool: "default", object_type: QueryRoutingObject.object_type, object_id: "object-1")
    end
  end

  test "durable object commands deliver through the persisted mailbox worker pool" do
    store = MaterializedMailboxPoolStore.new("materialized")
    handle = CleanCommandObject.handle("object-1", store:, worker_pool: "requested")

    assert_equal "waited:cmd-1", handle.read_only
    assert_equal "cmd-2", CleanCommandObject.tell("object-1", :read_only, store:, worker_pool: "requested")
    assert_equal ["requested", "requested"], store.enqueued.map { |command| command.fetch(:worker_pool) }
    assert_equal ["materialized", "materialized"], store.deliveries.map { |delivery| delivery.fetch(:worker_pool) }
  end

  durababble_store_backends.each do |backend|
    test "routes exposed object reads to an active owner with #{backend.name}" do
      with_durababble_store(backend, "durable_object_read_route") do |store|
        store.save_object_state(object_type: ReadGateObject.object_type, object_id: "object-1", state: { "value" => "caller-stale" })
        store.claim_object_lease(worker_pool: "default", object_type: ReadGateObject.object_type, object_id: "object-1", worker_id: "owner-node", lease_seconds: 30)
        store.rearm_target_activation(
          target_kind: "object",
          target_type: ReadGateObject.object_type,
          target_id: "object-1",
          ready_at: Time.now,
        )
        store.claim_target_activation(worker_id: "owner-node", lease_seconds: 30, target_kinds: ["object"], target_types: [ReadGateObject.object_type])
        client = QueryRoutingClient.new(result: "owner-local")
        store.rpc_client_factory = ->(address) do
          assert_equal("owner-node", address)
          client
        end

        assert_equal "owner-local", ReadGateObject.handle("object-1", store:).value
        assert_equal 1, client.calls.length
        assert_equal ReadGateObject.object_type, client.calls.first.fetch(:class_name)
      end
    end

    test "owner-local object transient handler validates ownership and serves reads alongside running mailbox heads with #{backend.name}" do
      with_durababble_store(backend, "durable_object_read_gate") do |store|
        store.save_object_state(object_type: ReadGateObject.object_type, object_id: "object-1", state: { "value" => "persisted" })
        message_id = store.enqueue_object_command(
          object_type: ReadGateObject.object_type,
          object_id: "object-1",
          method_name: "set",
          args: ["new"],
          kwargs: {},
        )
        store.claim_object_lease(worker_pool: "default", object_type: ReadGateObject.object_type, object_id: "object-1", worker_id: "owner-node", lease_seconds: 30)
        store.claim_target_activation(worker_id: "owner-node", lease_seconds: 30, target_kinds: ["object"], target_types: [ReadGateObject.object_type])
        store.claim_object_command(command_id: message_id, worker_id: "owner-node", lease_seconds: 30)
        publish_owner_residency_host(store, ReadGateObject)
        handler = Durababble::DurableObjectTransientHandler.new(store:, objects: [ReadGateObject], node_id: "owner-node")
        request = Class.new do
          attr_reader :class_name

          def initialize(class_name, object_id)
            @class_name = class_name
            @object_id = object_id
          end

          def [](key)
            case key
            when "method"
              "value"
            when "object_id"
              @object_id
            end
          end
        end.new(ReadGateObject.object_type, "object-1")

        # A running command head no longer blocks the read; the owner serves the
        # persisted state directly.
        assert_equal "persisted", handler.call(request:, args: { "args" => [], "kwargs" => {} })

        stale_handler = Durababble::DurableObjectTransientHandler.new(store:, objects: [ReadGateObject], node_id: "stale-node")
        assert_raises_matching(Durababble::WorkflowRpc::StaleLease, /stale-node no longer owns/) do
          stale_handler.call(request:, args: { "args" => [], "kwargs" => {} })
        end
      end
    end

    test "owner-local transient handler rejects lease loss after a read with #{backend.name}" do
      with_durababble_store(backend, "durable_object_read_lease_loss") do |store|
        store.save_object_state(object_type: ReadGateObject.object_type, object_id: "object-1", state: { "value" => "persisted" })
        store.claim_object_lease(worker_pool: "default", object_type: ReadGateObject.object_type, object_id: "object-1", worker_id: "owner-node", lease_seconds: 30)
        store.rearm_target_activation(
          target_kind: "object",
          target_type: ReadGateObject.object_type,
          target_id: "object-1",
          ready_at: Time.now,
        )
        store.claim_target_activation(worker_id: "owner-node", lease_seconds: 30, target_kinds: ["object"], target_types: [ReadGateObject.object_type])
        # The host runs against the real store (its lease ops never touch
        # `current_object_lease`), but is published so `LeaseLossStore` delegates
        # the read to it. The lease-loss is triggered by the handler's own
        # post-read `current_object_lease` check, not by the host.
        publish_owner_residency_host(store, ReadGateObject)
        handler = Durababble::DurableObjectTransientHandler.new(store: LeaseLossStore.new(store, worker_id: "owner-node"), objects: [ReadGateObject], node_id: "owner-node")
        request = Class.new do
          attr_reader :class_name

          def initialize(class_name, object_id)
            @class_name = class_name
            @object_id = object_id
          end

          def [](key)
            case key
            when "method"
              "value"
            when "object_id"
              @object_id
            end
          end
        end.new(ReadGateObject.object_type, "object-1")

        assert_raises_matching(Durababble::WorkflowRpc::NoActiveLease, /no active owner/) do
          handler.call(request:, args: { "args" => [], "kwargs" => {} })
        end
      end
    end

    test "owner-local transient handler accepts rpc-shaped requests with #{backend.name}" do
      with_durababble_store(backend, "durable_object_rpc_request_read") do |store|
        store.save_object_state(object_type: ReadGateObject.object_type, object_id: "object-1", state: { "value" => "persisted" })
        store.claim_object_lease(worker_pool: "priority", object_type: ReadGateObject.object_type, object_id: "object-1", worker_id: "owner-node", lease_seconds: 30)
        publish_owner_residency_host(store, ReadGateObject)
        handler = Durababble::DurableObjectTransientHandler.new(
          store:,
          objects: { ReadGateObject.object_type => ReadGateObject },
          node_id: -> { "owner-node" },
        )

        request = Durababble::Rpc::Messages::TransientRequest.new(
          worker_pool: "priority",
          class_name: ReadGateObject.object_type,
          durable_object_id: "object-1",
          method: "value",
        )
        assert_equal "persisted", handler.call(request:, args: { "args" => [], "kwargs" => {} })

        request = Durababble::Rpc::Messages::TransientRequest.new(
          worker_pool: "priority",
          class_name: ReadGateObject.object_type,
          durable_object_id: "object-1",
          method: "prefixed_value",
        )
        assert_equal "seen:persisted", handler.call(request:, args: { "args" => [], "kwargs" => { "prefix" => "seen" } })

        request = Durababble::Rpc::Messages::TransientRequest.new(
          worker_pool: "priority",
          class_name: ReadGateObject.object_type,
          durable_object_id: "object-1",
          method: "not_exposed",
        )
        assert_raises_matching(Durababble::WorkflowRpc::UnknownCommand, /not_exposed/) do
          handler.call(request:, args: { "args" => [], "kwargs" => {} })
        end
      end
    end

    test "dead-lettered object mailbox heads no longer block transient reads with #{backend.name}" do
      with_durababble_store(backend, "durable_object_dead_letter_read_gate") do |store|
        worker = object_worker(store, ReadGateObject)
        ReadGateObject.tell("object-1", :fail_head, store:)
        wait_for_object_activation(ReadGateObject, "object-1")
        assert_equal :worked, worker.tick

        # The failing command never mutated state, so the read serves the initial
        # state; a dead-lettered head no longer blocks reads.
        assert_equal "initial", ReadGateObject.handle("object-1", store:).value
      end
    end

    test "owner-local transient reads keep mutation prohibition with #{backend.name}" do
      with_durababble_store(backend, "durable_object_transient_mutation_gate") do |store|
        store.save_object_state(object_type: ReadGateObject.object_type, object_id: "object-1", state: { "value" => "persisted" })
        store.claim_object_lease(worker_pool: "default", object_type: ReadGateObject.object_type, object_id: "object-1", worker_id: "owner-node", lease_seconds: 30)
        store.rearm_target_activation(
          target_kind: "object",
          target_type: ReadGateObject.object_type,
          target_id: "object-1",
          ready_at: Time.now,
        )
        store.claim_target_activation(worker_id: "owner-node", lease_seconds: 30, target_kinds: ["object"], target_types: [ReadGateObject.object_type])
        publish_owner_residency_host(store, ReadGateObject)
        handler = Durababble::DurableObjectTransientHandler.new(store:, objects: [ReadGateObject], node_id: "owner-node")
        request = Class.new do
          attr_reader :class_name

          def initialize(class_name, object_id)
            @class_name = class_name
            @object_id = object_id
          end

          def [](key)
            case key
            when "method"
              "unsafe_set_from_query"
            when "object_id"
              @object_id
            end
          end
        end.new(ReadGateObject.object_type, "object-1")

        assert_raises_matching(Durababble::Error, /cannot update durable object state from an exposed query/) do
          handler.call(request:, args: { "args" => ["mutated"], "kwargs" => {} })
        end
        assert_equal({ "value" => "persisted" }, store.object_state(object_type: ReadGateObject.object_type, object_id: "object-1"))
      end
    end

    test "owner-local transient handler raises StaleLease when residency moved out mid-call with #{backend.name}" do
      with_durababble_store(backend, "durable_object_residency_moved") do |store|
        store.save_object_state(object_type: ReadGateObject.object_type, object_id: "object-1", state: { "value" => "persisted" })
        store.claim_object_lease(worker_pool: "default", object_type: ReadGateObject.object_type, object_id: "object-1", worker_id: "owner-node", lease_seconds: 30)
        # The lease still names owner-node, so the pre-read ownership check passes,
        # but no residency host is published — modelling the resident instance
        # having been evicted out from under the handler. `invoke_query` must
        # surface StaleLease so the caller re-resolves the owner rather than
        # serving a throwaway snapshot.
        handler = Durababble::DurableObjectTransientHandler.new(store:, objects: [ReadGateObject], node_id: "owner-node")
        request = Durababble::Rpc::Messages::TransientRequest.new(
          worker_pool: "default",
          class_name: ReadGateObject.object_type,
          durable_object_id: "object-1",
          method: "value",
        )
        assert_raises_matching(Durababble::WorkflowRpc::StaleLease, /no longer resident on owner-node/) do
          handler.call(request:, args: { "args" => [], "kwargs" => {} })
        end
      end
    end

    test "runs exposed object asks on a worker and leaves caller-side state untouched with #{backend.name}" do
      with_durababble_store(backend, "durable_object_api") do |store|
        worker = object_worker(store, ApiTestAccount)

        assert_not_respond_to(ApiTestAccount, :step)
        assert_equal(0, ApiTestAccount.at("acct-1", store:).balance)

        caller = call_object_command_async(backend, ApiTestAccount, "acct-1", [:credit, 500])
        wait_for_object_activation(ApiTestAccount, "acct-1")
        assert_nil(store.object_state(object_type: ApiTestAccount.object_type, object_id: "acct-1"))
        run_worker_until_result(worker, caller.fetch(:queue))

        status, value = caller.fetch(:queue).pop
        caller.fetch(:thread).join
        assert_equal(:ok, status)
        assert_equal(500, value.balance_cents)
        assert_equal(500, ApiTestAccount.at("acct-1", store:).balance)
      ensure
        caller&.fetch(:thread)&.kill if caller&.fetch(:thread)&.alive?
      end
    end

    test "materializes a no-owner object once via on_create before the command, then warm-reuses it for follow-up ops with #{backend.name}" do
      with_durababble_store(backend, "lifecycle_warm") do |store|
        LifecycleTestObject.events = []
        worker = object_worker(store, LifecycleTestObject)

        assert_equal(1, run_object_command(worker, backend, LifecycleTestObject, "obj-1", [:bump]))
        # A fresh object materializes via on_create exactly once, before the body —
        # never on_load, never a transient throwaway.
        assert_equal([[:on_create, "obj-1"], [:bump_body, "obj-1"]], LifecycleTestObject.events)

        assert_equal(2, run_object_command(worker, backend, LifecycleTestObject, "obj-1", [:bump]))
        # The second command reuses the warm resident instance: no reload.
        assert_equal(
          [[:on_create, "obj-1"], [:bump_body, "obj-1"], [:bump_body, "obj-1"]],
          LifecycleTestObject.events,
        )

        # A same-node query is served by that same warm instance — still no reload.
        assert_equal(2, LifecycleTestObject.at("obj-1", store:).count)
        assert_equal(
          [[:on_create, "obj-1"], [:bump_body, "obj-1"], [:bump_body, "obj-1"], [:count_query, "obj-1"]],
          LifecycleTestObject.events,
        )
      end
    end

    test "a fresh resident node loads a persisted object via on_load before serving a read with #{backend.name}" do
      with_durababble_store(backend, "lifecycle_load") do |store|
        store.save_object_state(object_type: LifecycleTestObject.object_type, object_id: "obj-1", state: { "count" => 7 })
        LifecycleTestObject.events = []
        make_resident_node(store, LifecycleTestObject, worker_id: "reader-node")

        # No owner yet: the read claims the lease and materializes the persisted
        # object via on_load (never on_create), exactly once, before the query.
        assert_equal(7, LifecycleTestObject.at("obj-1", store:).count)
        assert_equal([[:on_load, "obj-1"], [:count_query, "obj-1"]], LifecycleTestObject.events)

        # The instance stays warm: a second read reuses it with no reload.
        assert_equal(7, LifecycleTestObject.at("obj-1", store:).count)
        assert_equal(
          [[:on_load, "obj-1"], [:count_query, "obj-1"], [:count_query, "obj-1"]],
          LifecycleTestObject.events,
        )
      end
    end

    test "orders tells before later asks for the same object with #{backend.name}" do
      with_durababble_store(backend, "durable_object_tell_order") do |store|
        worker = object_worker(store, ApiTestAccount)

        tell_id = ApiTestAccount.tell("acct-2", :credit, 500, store:)
        caller = call_object_command_async(backend, ApiTestAccount, "acct-2", [:debit, 125])
        wait_for_object_activation(ApiTestAccount, "acct-2")
        run_worker_until_result(worker, caller.fetch(:queue))

        status, value = caller.fetch(:queue).pop
        caller.fetch(:thread).join
        assert_equal(:ok, status)
        assert_equal(375, value.balance_cents)
        assert_equal(375, ApiTestAccount.handle("acct-2", store:).balance)

        messages = store.inbox_messages_for(target_kind: "object", target_type: ApiTestAccount.object_type, target_id: "acct-2")
        assert_equal([tell_id, messages.last.fetch("id")], messages.map { |message| message.fetch("id") })
        assert_equal(["completed", "completed"], messages.map { |message| message.fetch("status") })
      ensure
        caller&.fetch(:thread)&.kill if caller&.fetch(:thread)&.alive?
      end
    end

    test "persists durable object state atomically with command completion with #{backend.name}" do
      with_durababble_store(backend, "durable_object_api") do |store|
        worker = object_worker(store, RetryStateTestCounter)
        counter = RetryStateTestCounter.handle("counter-1", store:)

        caller = call_object_command_async(backend, RetryStateTestCounter, "counter-1", [:increment_with_transient_failure])
        wait_for_object_activation(RetryStateTestCounter, "counter-1")
        run_worker_until_result(worker, caller.fetch(:queue))
        status, result = caller.fetch(:queue).pop
        caller.fetch(:thread).join
        assert_equal(:ok, status)
        assert_equal({ "count" => 1 }, result)
        assert_equal(1, counter.count)

        failing = call_object_command_async(backend, RetryStateTestCounter, "counter-1", [:increment_and_fail])
        wait_for_object_activation(RetryStateTestCounter, "counter-1")
        run_worker_until_result(worker, failing.fetch(:queue))
        failed_status, error = failing.fetch(:queue).pop
        failing.fetch(:thread).join
        assert_equal(:error, failed_status)
        assert_match(/permanent after state update/, error.message)
        assert_equal({ "count" => 1 }, store.object_state(object_type: RetryStateTestCounter.object_type, object_id: "counter-1"))
        # The dead-lettered head no longer blocks reads; the persisted count is served.
        assert_equal(1, counter.count)
      ensure
        caller&.fetch(:thread)&.kill if caller&.fetch(:thread)&.alive?
        failing&.fetch(:thread)&.kill if failing&.fetch(:thread)&.alive?
      end
    end

    test "rejects state mutation from exposed queries with #{backend.name}" do
      with_durababble_store(backend, "durable_object_api") do |store|
        unsafe_object = Class.new(Durababble::DurableObject) do
          object_type "unsafe_query_object"

          def initialize_state
            { "count" => 0 }
          end

          expose def bump_from_query
            update_state({ "count" => current_state.fetch("count") + 1 })
          end

          expose def snapshot
            current_state
          end
        end
        make_resident_node(store, unsafe_object, worker_id: "unsafe-node")
        object = unsafe_object.handle("object-1", store:)

        assert_raises_matching(Durababble::Error, /cannot update durable object state from an exposed query/) do
          object.bump_from_query
        end
        assert_equal({ "count" => 0 }, object.snapshot)
      end
    end

    test "keeps a command idempotency key stable across retry with #{backend.name}" do
      with_durababble_store(backend, "durable_object_api") do |store|
        seen_keys = []
        retrying_object = Class.new(Durababble::DurableObject) do
          object_type "retrying_object"

          def initialize_state
            { "committed_attempts" => 0 }
          end

          define_method(:write_with_retry) do |value|
            seen_keys << command_context.idempotency_key
            update_state({
              "committed_attempts" => current_state.fetch("committed_attempts") + 1,
              "value" => value,
            })
            raise "transient command failure" if command_context.attempt_number == 1

            current_state
          end
          expose_command :write_with_retry, retry: { maximum_attempts: 2, schedule: [0] }

          expose def snapshot
            current_state
          end
        end
        object = retrying_object.handle("object-1", store:)
        worker = object_worker(store, retrying_object)

        caller = call_object_command_async(backend, retrying_object, "object-1", [:write_with_retry, "persisted"])
        wait_for_object_activation(retrying_object, "object-1")
        run_worker_until_result(worker, caller.fetch(:queue))
        status, result = caller.fetch(:queue).pop
        caller.fetch(:thread).join

        assert_equal(:ok, status)
        assert_equal({ "committed_attempts" => 1, "value" => "persisted" }, result)
        assert_equal(2, seen_keys.length)
        assert_equal(1, seen_keys.uniq.length)
        assert_equal(result, object.snapshot)
        assert_equal(
          2,
          store.inbox_messages_for(target_kind: "object", target_type: retrying_object.object_type, target_id: "object-1").first.fetch("attempts").to_i,
        )
      ensure
        caller&.fetch(:thread)&.kill if caller&.fetch(:thread)&.alive?
      end
    end

    test "schedules replaces cancels and delivers multiple named durable object wakes with #{backend.name}" do
      with_durababble_store(backend, "durable_object_wake_api") do |store|
        worker = object_worker(store, AlarmTestObject)
        wake_at = Time.utc(2026, 5, 25, 12, 0, 0)

        # Two independently named wakes on one object, scheduled in separate commands.
        AlarmTestObject.tell("alarm-1", :schedule_alarm, "ttl", wake_at, { "kind" => "ttl" }, store:)
        assert_equal :worked, worker.tick
        AlarmTestObject.tell("alarm-1", :schedule_alarm, "retry", wake_at, { "kind" => "retry" }, store:)
        assert_equal :worked, worker.tick
        # Re-scheduling an existing name replaces its payload without adding a second row.
        AlarmTestObject.tell("alarm-1", :schedule_alarm, "ttl", wake_at, { "kind" => "ttl-v2" }, store:)
        assert_equal :worked, worker.tick
        assert_equal ["ttl", "retry", "ttl"], AlarmTestObject.at("alarm-1", store:).snapshot.fetch("scheduled")

        assert_equal 0, store.wake_due_timers(now: wake_at - 1)
        assert_empty wake_inbox(store, "alarm-1")

        # Both surviving named wakes mature into separate wake inbox messages.
        assert_equal 2, store.wake_due_timers(now: wake_at + 1)
        wake_messages = wake_inbox(store, "alarm-1")
        assert_equal 2, wake_messages.length
        assert_equal ["retry", "ttl"], wake_messages.map { |message| message.fetch("method_name") }.sort
        payloads = wake_messages.map { |message| message.fetch("payload") }
        assert_includes payloads, { "kind" => "ttl-v2" }
        assert_includes payloads, { "kind" => "retry" }

        # One tick drains every matured wake; each delivers its own name to on_wake.
        assert_equal :worked, worker.tick
        delivered = AlarmTestObject.at("alarm-1", store:).snapshot.fetch("wakes").map { |wake| [wake.fetch("name"), wake.fetch("payload")] }.sort_by(&:first)
        assert_equal([["retry", { "kind" => "retry" }], ["ttl", { "kind" => "ttl-v2" }]], delivered)

        # schedule_many records several names atomically in a single command.
        AlarmTestObject.tell(
          "alarm-many",
          :schedule_many,
          [
            { "name" => "a", "at" => wake_at, "payload" => { "n" => 1 } },
            { "name" => "b", "at" => wake_at, "payload" => { "n" => 2 } },
            { "name" => "c", "at" => wake_at, "payload" => { "n" => 3 } },
          ],
          store:,
        )
        assert_equal :worked, worker.tick
        assert_equal 3, store.wake_due_timers(now: wake_at + 1)
        assert_equal 3, wake_inbox(store, "alarm-many").length
        assert_equal :worked, worker.tick
        assert_equal ["a", "b", "c"], AlarmTestObject.at("alarm-many", store:).snapshot.fetch("wakes").map { |wake| wake.fetch("name") }.sort

        # Stateless command (no update_state) still persists and delivers its wake.
        AlarmTestObject.tell("alarm-stateless", :schedule_alarm_without_state, "solo", wake_at, { "kind" => "solo" }, store:)
        assert_equal :worked, worker.tick
        assert_nil store.object_state(object_type: AlarmTestObject.object_type, object_id: "alarm-stateless")
        assert_equal 1, store.wake_due_timers(now: wake_at + 1)
        assert_equal :worked, worker.tick
        assert_equal ["solo"], AlarmTestObject.at("alarm-stateless", store:).snapshot.fetch("wakes").map { |wake| wake.fetch("name") }

        # cancel_wake removes one named wake while others survive.
        AlarmTestObject.tell("alarm-cancel", :schedule_alarm, "keep", wake_at, { "kind" => "keep" }, store:)
        assert_equal :worked, worker.tick
        AlarmTestObject.tell("alarm-cancel", :schedule_alarm, "drop", wake_at, { "kind" => "drop" }, store:)
        assert_equal :worked, worker.tick
        AlarmTestObject.tell("alarm-cancel", :cancel_alarm, "drop", store:)
        assert_equal :worked, worker.tick
        assert_equal 1, store.wake_due_timers(now: wake_at + 1)
        assert_equal ["keep"], wake_inbox(store, "alarm-cancel").map { |message| message.fetch("method_name") }
        assert_equal :worked, worker.tick
        assert_equal ["keep"], AlarmTestObject.at("alarm-cancel", store:).snapshot.fetch("wakes").map { |wake| wake.fetch("name") }
        assert_equal ["drop"], AlarmTestObject.at("alarm-cancel", store:).snapshot.fetch("canceled")

        # cancel_all_wakes clears every remaining named wake for the object.
        AlarmTestObject.tell(
          "alarm-clear",
          :schedule_many,
          [
            { "name" => "x", "at" => wake_at, "payload" => { "n" => 1 } },
            { "name" => "y", "at" => wake_at, "payload" => { "n" => 2 } },
          ],
          store:,
        )
        assert_equal :worked, worker.tick
        AlarmTestObject.tell("alarm-clear", :cancel_all_alarms, store:)
        assert_equal :worked, worker.tick
        assert_equal 0, store.wake_due_timers(now: wake_at + 2)
        assert_empty wake_inbox(store, "alarm-clear")
        assert_equal true, AlarmTestObject.at("alarm-clear", store:).snapshot.fetch("canceled_all")
      end
    end

    test "delivers named object wakes after store restart and due wake conversion with #{backend.name}" do
      with_durababble_store(backend, "durable_object_wake_recovery") do |initial_store|
        wake_at = Time.utc(2026, 5, 25, 13, 0, 0)
        worker = object_worker(initial_store, AlarmTestObject)
        AlarmTestObject.tell("alarm-recovery", :schedule_alarm, "recovered", wake_at, { "kind" => "recovered" }, store: initial_store)
        assert_equal :worked, worker.tick

        schema_name = schema
        initial_store.close
        @durababble_store = Durababble::Store.connect(database_url: backend.database_url, schema: schema_name)
        assert_equal 1, store.wake_due_timers(now: wake_at + 1)

        store.close
        @durababble_store = Durababble::Store.connect(database_url: backend.database_url, schema: schema_name)
        recovered_worker = object_worker(store, AlarmTestObject)
        assert_equal :worked, recovered_worker.tick
        wakes = AlarmTestObject.at("alarm-recovery", store:).snapshot.fetch("wakes")
        assert_equal([["recovered", { "kind" => "recovered" }]], wakes.map { |wake| [wake.fetch("name"), wake.fetch("payload")] })
        wake_message = wake_inbox(store, "alarm-recovery").find { |message| message.fetch("method_name") == "recovered" }
        assert_equal "completed", wake_message.fetch("status")
      end
    end

    test "dead-lettered object mailbox heads block later messages with #{backend.name}" do
      with_durababble_store(backend, "durable_object_blocked_head") do |store|
        failing_object = Class.new(Durababble::DurableObject) do
          object_type "blocked_head_object"

          expose_command def fail_first
            raise "blocked head"
          end

          expose_command def second
            update_state({ "ran" => true })
          end
        end
        worker = object_worker(store, failing_object)

        first = failing_object.tell("object-1", :fail_first, store:)
        second = failing_object.tell("object-1", :second, store:)

        assert_equal :worked, worker.tick
        messages = store.inbox_messages_for(target_kind: "object", target_type: failing_object.object_type, target_id: "object-1")
        assert_equal [first, second], messages.map { |message| message.fetch("id") }
        assert_equal ["dead_lettered", "pending"], messages.map { |message| message.fetch("status") }
        assert_nil store.object_state(object_type: failing_object.object_type, object_id: "object-1")
        assert_equal :idle, worker.tick
      end
    end

    test "ports Cloudflare counter example to persisted local behavior with #{backend.name}" do
      with_durababble_store(backend, "cloudflare_counter_example") do |store|
        worker = object_worker(store, CloudflareCounterExample)
        counter = CloudflareCounterExample.at("global", store:)

        assert_equal(0, counter.value)

        CloudflareCounterExample.tell("global", :increment, 3, store:)
        CloudflareCounterExample.tell("global", :decrement, 1, store:)
        wait_for_object_activation(CloudflareCounterExample, "global")
        assert_equal(1, worker.run_until_idle)
        assert_equal(2, counter.value)

        messages = store.inbox_messages_for(target_kind: "object", target_type: CloudflareCounterExample.object_type, target_id: "global")
        assert_equal(["increment", "decrement"], messages.map { |message| message.fetch("method_name") })
        assert_equal(["completed", "completed"], messages.map { |message| message.fetch("status") })
      end
    end

    test "ports Cloudflare RpcTarget metadata example to persisted local behavior with #{backend.name}" do
      with_durababble_store(backend, "cloudflare_rpc_target_example") do |store|
        worker = object_worker(store, CloudflareRpcTargetExample)

        CloudflareRpcTargetExample.tell(
          "socket-worker",
          :connect,
          "session-1",
          { "country" => "US", "plan" => "pro" },
          store:,
        )
        wait_for_object_activation(CloudflareRpcTargetExample, "socket-worker")
        assert_equal(1, worker.run_until_idle)

        metadata = CloudflareRpcTargetExample.at("socket-worker", store:).metadata_for("session-1")
        assert_hash_includes(metadata, "country" => "US", "plan" => "pro")
        assert_match(/\Adurababble:v1:object:cloudflare_rpc_target_example:socket-worker:command:/, metadata.fetch("operation_id"))
      end
    end

    test "ports Cloudflare alarm batcher example to persisted local behavior with #{backend.name}" do
      with_durababble_store(backend, "cloudflare_batcher_example") do |store|
        worker = object_worker(store, CloudflareBatcherExample)

        CloudflareBatcherExample.tell("batcher", :add, "first", store:)
        CloudflareBatcherExample.tell("batcher", :add, "second", store:)
        wait_for_object_activation(CloudflareBatcherExample, "batcher")
        assert_equal(1, worker.run_until_idle)
        assert_equal({ "messages" => ["first", "second"], "flushes" => [] }, CloudflareBatcherExample.at("batcher", store:).snapshot)

        store.enqueue_inbox_message(
          target_kind: "object",
          target_type: CloudflareBatcherExample.object_type,
          target_id: "batcher",
          message_kind: "wake",
          method_name: "flush",
          payload: { "reason" => "alarm" },
        )
        wait_for_object_activation(CloudflareBatcherExample, "batcher")
        assert_equal(1, worker.run_until_idle)
        assert_equal(
          {
            "messages" => [],
            "flushes" => [{ "messages" => ["first", "second"], "reason" => "alarm", "wake" => "flush" }],
          },
          CloudflareBatcherExample.at("batcher", store:).snapshot,
        )
      end
    end

    test "ports Cloudflare TTL cache example to persisted local behavior with #{backend.name}" do
      with_durababble_store(backend, "cloudflare_ttl_example") do |store|
        worker = object_worker(store, CloudflareTtlExample)

        CloudflareTtlExample.tell("cache-key", :put, "cached", expires_at: 100, store:)
        wait_for_object_activation(CloudflareTtlExample, "cache-key")
        assert_equal(1, worker.run_until_idle)

        store.enqueue_inbox_message(
          target_kind: "object",
          target_type: CloudflareTtlExample.object_type,
          target_id: "cache-key",
          message_kind: "wake",
          method_name: "expire",
          payload: { "now" => 99 },
        )
        wait_for_object_activation(CloudflareTtlExample, "cache-key")
        assert_equal(1, worker.run_until_idle)
        assert_equal({ "value" => "cached", "expires_at" => 100, "expired" => false }, CloudflareTtlExample.at("cache-key", store:).snapshot)

        store.enqueue_inbox_message(
          target_kind: "object",
          target_type: CloudflareTtlExample.object_type,
          target_id: "cache-key",
          message_kind: "wake",
          method_name: "expire",
          payload: { "now" => 101 },
        )
        wait_for_object_activation(CloudflareTtlExample, "cache-key")
        assert_equal(1, worker.run_until_idle)
        assert_equal({ "value" => nil, "expires_at" => nil, "expired" => true }, CloudflareTtlExample.at("cache-key", store:).snapshot)
      end
    end

    test "ports Cloudflare KV coordinator example to persisted local behavior with #{backend.name}" do
      with_durababble_store(backend, "cloudflare_kv_coordinator_example") do |store|
        worker = object_worker(store, CloudflareKvCoordinatorExample)

        CloudflareKvCoordinatorExample.tell("namespace", :put, "feature:enabled", true, store:, idempotency_key: "kv-put-1")
        wait_for_object_activation(CloudflareKvCoordinatorExample, "namespace")
        assert_equal(1, worker.run_until_idle)
        # The worker keeps the object warm (sticky lease). Model that owner going
        # away so a fresh reader process must become the resident owner by loading
        # the persisted state — exercising the no-owner read path end to end.
        store.local_stream_host.evict_all!

        reopened = Durababble::Store.connect(database_url: backend.database_url, schema:)
        begin
          make_resident_node(reopened, CloudflareKvCoordinatorExample, worker_id: "kv-reader")
          kv = CloudflareKvCoordinatorExample.at("namespace", store: reopened)
          assert_equal(true, kv.get("feature:enabled"))
          assert_match(/\Adurababble:v1:object:cloudflare_kv_coordinator_example:namespace:command:/, kv.version_for("feature:enabled"))
        ensure
          reopened.close
        end
      end
    end

    test "ports Cloudflare WebSocket room example to persisted local behavior with #{backend.name}" do
      with_durababble_store(backend, "cloudflare_room_example") do |store|
        worker = object_worker(store, CloudflareRoomExample)

        CloudflareRoomExample.tell("lobby", :join, "session-a", { "name" => "Ada" }, store:)
        CloudflareRoomExample.tell("lobby", :join, "session-b", { "name" => "Grace" }, store:)
        CloudflareRoomExample.tell("lobby", :broadcast, "hello", from: "session-a", store:)
        wait_for_object_activation(CloudflareRoomExample, "lobby")
        assert_equal(1, worker.run_until_idle)

        room = CloudflareRoomExample.at("lobby", store:)
        assert_equal(["session-a", "session-b"], room.members.keys)
        assert_equal([{ "from" => "session-a", "body" => "hello", "member_count" => 2 }], room.transcript)
      end
    end

    test "ports Cloudflare readable stream example to persisted local behavior with #{backend.name}" do
      with_durababble_store(backend, "cloudflare_readable_stream_example") do |store|
        worker = object_worker(store, CloudflareReadableStreamExample)

        CloudflareReadableStreamExample.tell("feed", :append_chunks, ["a", "b", "c"], store:)
        wait_for_object_activation(CloudflareReadableStreamExample, "feed")
        assert_equal(1, worker.run_until_idle)

        reader = call_object_command_async(backend, CloudflareReadableStreamExample, "feed", [:read_next, 2])
        wait_for_object_activation(CloudflareReadableStreamExample, "feed")
        run_worker_until_result(worker, reader.fetch(:queue))
        status, chunk = reader.fetch(:queue).pop
        reader.fetch(:thread).join

        assert_equal(:ok, status)
        assert_equal(["a", "b"], chunk)
        assert_equal(2, CloudflareReadableStreamExample.at("feed", store:).cursor)
      ensure
        reader&.fetch(:thread)&.kill if reader&.fetch(:thread)&.alive?
      end
    end
  end

  private

  # Publishes `host` as the store-local residency host for the block, then
  # restores the previous value and stops the host's renewal task on the way out.
  def with_local_stream_host(store, host)
    previous = store.local_stream_host
    store.local_stream_host = host
    yield
  ensure
    store.local_stream_host = previous
    host.stop!
  end

  # Temporarily shrink the activate-poll-route tunables on `DurableObjectRef` so
  # a no-owner query resolves (or times out) in milliseconds instead of blocking
  # for the full production window. Restores the originals in an ensure.
  def with_stream_pull_tunables(timeout:, poll_interval:, reupsert_interval:)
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

  def object_worker(store, *objects)
    # `Worker.new` installs a synchronous (reactor-free) residency host on the
    # store at construction, so an in-process query/command driven via `tick`
    # resolves through the owned path to the one warm resident instance instead
    # of a transient throwaway load. The host's renewal task no-ops without a
    # reactor, and the per-test store is dropped at the end of the block.
    Durababble::Worker.new(store:, workflows: {}, objects:, worker_id: "object-worker", lease_seconds: 30, migrate: false)
  end

  # Publishes a residency host whose worker id matches `node_id` onto `store`, so
  # an owner-routed transient handler (also keyed to `node_id`) resolves to the
  # host's resident instance. The handler raises `StaleLease` when no matching
  # host is wired, so owner-local handler tests must publish one first.
  def publish_owner_residency_host(store, *objects, node_id: "owner-node", lease_seconds: 30)
    host = Durababble::ObjectStreamHost.new(store:, worker_id: node_id, node_id:, objects:, lease_seconds:)
    store.local_stream_host = host
    host
  end

  # Constructs a `Worker` bound to `store`, which installs a synchronous
  # (reactor-free) residency node — worker id + host + transient handler — onto
  # the store at construction. An in-process query on a no-owner object then
  # claims the lease and materializes the one warm resident instance locally
  # (running on_create/on_load) instead of routing to a remote owner over RPC.
  # Used by query/example tests that drive the public API without a running RPC
  # server. The host's renewal task no-ops without a reactor, and the per-test
  # store is dropped at block end.
  def make_resident_node(store, *objects, worker_id:, lease_seconds: 30)
    Durababble::Worker.new(store:, workflows: {}, objects:, worker_id:, lease_seconds:, migrate: false)
  end

  def wake_inbox(store, object_id, object_type: AlarmTestObject.object_type)
    store
      .inbox_messages_for(target_kind: "object", target_type: object_type, target_id: object_id)
      .select { |message| message.fetch("message_kind") == "wake" }
  end

  def run_object_command(worker, backend, object_class, object_id, command)
    caller = call_object_command_async(backend, object_class, object_id, command)
    wait_for_object_activation(object_class, object_id)
    run_worker_until_result(worker, caller.fetch(:queue))
    status, value = caller.fetch(:queue).pop
    caller.fetch(:thread).join
    assert_equal(:ok, status)
    value
  ensure
    caller&.fetch(:thread)&.kill if caller&.fetch(:thread)&.alive?
  end

  def call_object_command_async(backend, object_class, object_id, command)
    method_name, *args = command
    result_queue = Queue.new
    caller = Thread.new do
      caller_store = Durababble::Store.connect(database_url: backend.database_url, schema:)
      begin
        result_queue << [:ok, object_class.handle(object_id, store: caller_store).public_send(method_name, *args)]
      rescue StandardError => e
        result_queue << [:error, e]
      ensure
        caller_store.close
      end
    end
    { thread: caller, queue: result_queue }
  end

  def wait_for_object_activation(object_class, object_id, timeout: 10)
    deadline = Time.now + timeout
    loop do
      activation = store.target_activation(target_kind: "object", target_type: object_class.object_type, target_id: object_id)
      return activation if activation
      raise "object activation not created before timeout" if Time.now >= deadline

      sleep(0.01)
    end
  end

  def run_worker_until_result(worker, result_queue, timeout: 3)
    deadline = Time.now + timeout
    loop do
      return unless result_queue.empty?

      worker.tick
      raise "object command did not complete before timeout" if Time.now >= deadline

      sleep(0.01)
    end
  end

  # Fixture object exposing a single stream method. Used only by the routing
  # unit tests below; the actual stream body never executes since we stub the
  # RPC layer.
  class RouterStreamObject < Durababble::DurableObject
    expose_stream :ticks
    def ticks
      # No-op; the test exercises the routing layer, not the stream body.
    end
  end

  # Minimal RPC client double that scripts the per-call behaviour the
  # `open_remote_object_stream` bounded re-resolve depends on. Each scripted
  # entry is one consumer iteration's worth of behaviour: either a list of
  # values to yield, or an exception class to raise before yielding.
  class ScriptedRpcClient
    def initialize(script)
      @script = script
      @calls = []
    end

    attr_reader :calls

    def call_transient_stream(**kwargs)
      @calls << kwargs
      entry = @script.shift or raise "ScriptedRpcClient ran out of script entries"
      if entry.is_a?(Class) && entry < Exception
        Enumerator.new { |_y| raise entry, "scripted #{entry}" }
      else
        Enumerator.new { |y| entry.each { |v| y << v } }
      end
    end
  end

  # Fake store providing only the surface `open_remote_object_stream` reaches:
  # a `current_object_lease` reader and an `rpc_client_factory`. The first
  # `current_object_lease` call returns the *initial* lease passed to the ref
  # (the stream caller already has one), then subsequent calls return the
  # *next* lease in the script so the re-resolve picks up the new owner.
  class ScriptedLeaseStore
    attr_reader :lookups

    def initialize(leases:, client_factory:)
      @leases = leases
      @client_factory = client_factory
      @lookups = []
    end

    def current_object_lease(object_type, object_id)
      @lookups << [object_type, object_id]
      @leases.shift
    end

    def rpc_client_factory
      ->(_address) { @client_factory }
    end
  end

  # `open_pulled_object_stream` also bootstraps an activation before routing, so
  # it needs the `upsert_target_activation` surface `pull_object_owner` reaches.
  # The first `current_object_lease` resolves the pulled owner; later lookups
  # feed the bounded re-resolve, exactly as in `ScriptedLeaseStore`.
  class PulledLeaseStore < ScriptedLeaseStore
    attr_reader :activations

    def initialize(leases:, client_factory:)
      super
      @activations = []
    end

    def upsert_target_activation(**kwargs)
      @activations << kwargs
    end
  end

  test "open_remote_object_stream re-resolves once after StaleLease before any value emits" do
    # Two leases: pre-call (passed to the ref) and a re-resolve lease for the
    # retry. Two scripted RPC calls: first raises StaleLease before yielding,
    # second yields one value cleanly.
    client = ScriptedRpcClient.new(
      [Durababble::WorkflowRpc::StaleLease, [{ "tick" => 1 }]],
    )
    store = ScriptedLeaseStore.new(
      leases: [{ "worker_id" => "host-b@127.0.0.1:1" }],
      client_factory: client,
    )
    ref = Durababble::DurableObjectRef.new(RouterStreamObject, "obj-1", store:)
    stream = ref.send(
      :open_remote_object_stream,
      :ticks,
      args: [],
      kwargs: {},
      lease: { "worker_id" => "host-a@127.0.0.1:1" },
    )

    values = stream.to_a
    assert_equal([{ "tick" => 1 }], values)
    assert_equal(2, client.calls.size)
  end

  test "open_remote_object_stream propagates StaleLease after the first value has emitted" do
    # Yield one value, then on the next iteration the producer raises. We can't
    # script that within a single Enumerator easily, so model it as two RPC
    # calls — but the first one's enumerator yields then raises. Once one value
    # is emitted, the bounded re-resolve must NOT retry; the exception propagates.
    raising_enum = Enumerator.new do |y|
      y << { "tick" => 1 }
      raise Durababble::WorkflowRpc::StaleLease, "lost mid-stream"
    end
    client = Object.new
    client.define_singleton_method(:call_transient_stream) { |**_kwargs| raising_enum }
    store = Object.new
    store.define_singleton_method(:current_object_lease) { |_t, _i| nil }
    store.define_singleton_method(:rpc_client_factory) { ->(_a) { client } }

    ref = Durababble::DurableObjectRef.new(RouterStreamObject, "obj-1", store:)
    stream = ref.send(
      :open_remote_object_stream,
      :ticks,
      args: [],
      kwargs: {},
      lease: { "worker_id" => "host-a@127.0.0.1:1" },
    )

    emitted = []
    err = assert_raises(Durababble::WorkflowRpc::StaleLease) do
      stream.each { |v| emitted << v }
    end
    assert_equal([{ "tick" => 1 }], emitted)
    assert_match(/lost mid-stream/, err.message)
  end

  test "open_remote_object_stream raises StaleLease when re-resolve returns no fresh lease" do
    client = ScriptedRpcClient.new([Durababble::WorkflowRpc::StaleLease])
    store = ScriptedLeaseStore.new(leases: [nil], client_factory: client)
    ref = Durababble::DurableObjectRef.new(RouterStreamObject, "obj-1", store:)
    stream = ref.send(
      :open_remote_object_stream,
      :ticks,
      args: [],
      kwargs: {},
      lease: { "worker_id" => "host-a@127.0.0.1:1" },
    )

    assert_raises(Durababble::WorkflowRpc::StaleLease) { stream.to_a }
    assert_equal(1, client.calls.size, "no retry attempted when re-resolve has no fresh lease")
  end

  test "open_remote_object_stream gives up after one re-resolve when the second attempt also fails" do
    # Drives the `attempts >= 2` branch of the bounded re-resolve: the first
    # RPC raises StaleLease, re-resolve produces a fresh lease, the second RPC
    # also raises — and we propagate rather than spin forever.
    client = ScriptedRpcClient.new(
      [Durababble::WorkflowRpc::StaleLease, Durababble::WorkflowRpc::NodeUnavailable],
    )
    store = ScriptedLeaseStore.new(
      leases: [{ "worker_id" => "host-b@127.0.0.1:1" }],
      client_factory: client,
    )
    ref = Durababble::DurableObjectRef.new(RouterStreamObject, "obj-1", store:)
    stream = ref.send(
      :open_remote_object_stream,
      :ticks,
      args: [],
      kwargs: {},
      lease: { "worker_id" => "host-a@127.0.0.1:1" },
    )

    assert_raises(Durababble::WorkflowRpc::NodeUnavailable) { stream.to_a }
    assert_equal(2, client.calls.size, "second failure must propagate; no third attempt")
  end

  test "open_pulled_object_stream pulls an owner, then re-resolves once after StaleLease" do
    # pull_object_owner upserts an activation and resolves the first lease; the
    # initial RPC raises StaleLease before any value, so the bounded re-resolve
    # fetches a fresh owner and the retry yields cleanly.
    client = ScriptedRpcClient.new(
      [Durababble::WorkflowRpc::StaleLease, [{ "tick" => 1 }]],
    )
    store = PulledLeaseStore.new(
      leases: [{ "worker_id" => "host-a@127.0.0.1:1" }, { "worker_id" => "host-b@127.0.0.1:1" }],
      client_factory: client,
    )
    ref = Durababble::DurableObjectRef.new(RouterStreamObject, "obj-1", store:)
    stream = ref.send(:open_pulled_object_stream, :ticks, args: [], kwargs: {})

    assert_equal([{ "tick" => 1 }], stream.to_a)
    assert_equal(2, client.calls.size)
    assert_equal(1, store.activations.size, "activation bootstrapped once before the owner appeared")
  end

  test "open_pulled_object_stream raises StaleLease when re-resolve finds no fresh owner" do
    client = ScriptedRpcClient.new([Durababble::WorkflowRpc::StaleLease])
    store = PulledLeaseStore.new(
      leases: [{ "worker_id" => "host-a@127.0.0.1:1" }, nil],
      client_factory: client,
    )
    ref = Durababble::DurableObjectRef.new(RouterStreamObject, "obj-1", store:)
    stream = ref.send(:open_pulled_object_stream, :ticks, args: [], kwargs: {})

    assert_raises(Durababble::WorkflowRpc::StaleLease) { stream.to_a }
    assert_equal(1, client.calls.size, "no retry when re-resolve has no fresh owner")
  end

  test "open_pulled_object_stream gives up after one re-resolve when the retry also fails" do
    client = ScriptedRpcClient.new(
      [Durababble::WorkflowRpc::StaleLease, Durababble::WorkflowRpc::NodeUnavailable],
    )
    store = PulledLeaseStore.new(
      leases: [{ "worker_id" => "host-a@127.0.0.1:1" }, { "worker_id" => "host-b@127.0.0.1:1" }],
      client_factory: client,
    )
    ref = Durababble::DurableObjectRef.new(RouterStreamObject, "obj-1", store:)
    stream = ref.send(:open_pulled_object_stream, :ticks, args: [], kwargs: {})

    assert_raises(Durababble::WorkflowRpc::NodeUnavailable) { stream.to_a }
    assert_equal(2, client.calls.size, "second failure must propagate; no third attempt")
  end

  test "open_object_stream routes to the lease holder when the store reports a live lease" do
    # Drives the `if lease` branch of the open_object_stream router. The store
    # returns a lease, so the ref must call open_remote_object_stream with it
    # and route through the scripted RPC client.
    client = ScriptedRpcClient.new([[{ "tick" => 1 }]])
    store_obj = Object.new
    store_obj.define_singleton_method(:current_object_lease) do |_t, _i|
      { "worker_id" => "host-a@127.0.0.1:1" }
    end
    store_obj.define_singleton_method(:rpc_client_factory) { ->(_a) { client } }
    ref = Durababble::DurableObjectRef.new(RouterStreamObject, "obj-1", store: store_obj)

    stream = ref.send(:open_object_stream, :ticks, args: [], kwargs: {})

    assert_equal([{ "tick" => 1 }], stream.to_a)
    assert_equal(1, client.calls.size)
  end

  test "open_object_stream self-routes through the store's local_stream_host when no lease exists" do
    # Drives the `elsif (host = @store.local_stream_host)` branch — no live
    # lease in the store, but this process is a worker, so the router self-
    # routes to the local host's RPC server.
    client = ScriptedRpcClient.new([[{ "tick" => 1 }]])
    fake_host = Object.new
    fake_host.define_singleton_method(:worker_id) { "host-self@127.0.0.1:9" }
    fake_host.define_singleton_method(:worker_pool) { "default" }
    store_obj = Object.new
    store_obj.define_singleton_method(:current_object_lease) { |_t, _i| nil }
    store_obj.define_singleton_method(:rpc_client_factory) { ->(_a) { client } }
    store_obj.define_singleton_method(:local_stream_host) { fake_host }
    ref = Durababble::DurableObjectRef.new(RouterStreamObject, "obj-1", store: store_obj)

    stream = ref.send(:open_object_stream, :ticks, args: [], kwargs: {})
    assert_equal([{ "tick" => 1 }], stream.to_a)
    assert_equal(1, client.calls.size)
    assert_equal("default", client.calls.first[:worker_pool])
  end
end
