# typed: true
# frozen_string_literal: true

require "async"
require "securerandom"
require "time"

module Durababble
  # The single public worker. It is both the synchronous execution engine
  # (`tick` / `run_until_idle` / `deliver_target`, driven directly by tests and
  # the deterministic harness) and the long-running supervisor (`start` /
  # `shutdown`, which owns the Async reactor, the gRPC `Rpc::Server`, and the
  # object residency host).
  #
  # Residency is installed at construction: every `Worker` publishes its
  # `ObjectStreamHost` + transient handler on the store (the residency "trio"),
  # so object reads/commands are served from one warm resident instance even on
  # the synchronous path with no reactor running. `start` later replaces that
  # synchronous host with a renewal-backed one bound to the RPC `node_id`.
  class Worker
    # Base delay before re-attempting to forward a target activation that could
    # not be delivered. Applied through Backoff.jittered so a fleet of workers
    # racing on the same activation does not retry in lockstep.
    ACTIVATION_FORWARD_RETRY_SECONDS = 1
    DEFAULT_POLL_INTERVAL = 0.1
    DEFAULT_SHUTDOWN_TIMEOUT = 10
    DUPLICATE_TARGET_RETRY_SECONDS = 0.1
    WorkItem = Data.define(:kind, :target_key, :payload)

    #: Store
    attr_reader :store
    #: Object
    attr_reader :workflows, :objects
    #: String
    attr_reader :worker_pool, :worker_id
    #: Integer
    attr_reader :concurrency
    #: StandardError?
    attr_reader :last_error
    #: String?
    attr_reader :rpc_address

    class << self
      #: (**Object?) -> Worker
      def start(**kwargs)
        klass = self #: as untyped
        klass.new(**kwargs).tap(&:start)
      end
    end

    #: (?workflows: Object, ?worker_pool: String, ?objects: Object, ?store: Store?, ?database_url: String?, ?schema: String?, ?worker_id: String?, ?lease_seconds: Numeric, ?object_idle_ttl: Numeric?, ?poll_interval: Numeric, ?concurrency: Object, ?migrate: bool, ?rpc_host: String?, ?rpc_port: Integer?, ?workflow_query_registry: Object?) -> void
    def initialize(
      workflows: [],
      worker_pool: "default",
      objects: [],
      store: nil,
      database_url: nil,
      schema: nil,
      worker_id: nil,
      lease_seconds: Engine::DEFAULT_LEASE_SECONDS,
      object_idle_ttl: nil,
      poll_interval: DEFAULT_POLL_INTERVAL,
      concurrency: 1,
      migrate: true,
      rpc_host: "127.0.0.1",
      rpc_port: 0,
      workflow_query_registry: nil
    )
      schema ||= Durababble.default_schema unless store
      raise ArgumentError, "provide either store: or database_url:" unless store || database_url

      @rpc_host = rpc_host || raise(ArgumentError, "rpc_host is required")
      @rpc_port = rpc_port.nil? ? raise(ArgumentError, "rpc_port is required") : rpc_port

      raw_concurrency = concurrency #: as untyped
      parsed_concurrency = begin
        Integer(raw_concurrency)
      rescue ArgumentError, TypeError
        raise ArgumentError, "concurrency must be a positive integer"
      end
      parsed_concurrency = parsed_concurrency #: as Integer
      raise ArgumentError, "concurrency must be a positive integer" unless parsed_concurrency.positive?

      database_url = database_url #: as untyped
      schema = schema #: as untyped
      @store = store || Store.connect(database_url:, schema:) #: as untyped
      @owns_store = store.nil?
      @workflows = Durababble.normalize_workflows(workflows)
      @objects = Durababble.normalize_objects(objects)
      @worker_pool = worker_pool
      @worker_identity_id = worker_id || "#{worker_pool}-#{SecureRandom.hex(6)}"
      @worker_id = @worker_identity_id
      @lease_seconds = lease_seconds
      # How long a resident object instance stays warm after its last
      # command/query/stream before idle-TTL eviction runs `on_destroy` and
      # releases the lease. Defaults to `lease_seconds` (the host applies that
      # fallback when nil).
      @object_idle_ttl = object_idle_ttl
      @poll_interval = poll_interval
      @concurrency = parsed_concurrency
      @migrate = migrate
      @engines = {} #: Hash[String, Engine]
      # @mutex guards the lifecycle state shared between the control path and
      # the runtime owner (@stopping, @task, @runner_thread, @deliveries).
      # @wakeups is only a hint channel to interrupt the polling fiber's idle
      # sleep, and is only safe to push from inside the reactor's own thread.
      @mutex = Mutex.new
      @wakeups = Async::Queue.new
      @deliveries = []
      @stopping = false
      @task = nil
      @runner_thread = nil
      @raise_loop_errors = false
      @last_error = nil
      @consecutive_errors = 0
      @rpc_server = nil
      @rpc_address = nil
      @stream_dispatcher = nil
      @bidi_dispatcher = nil
      @object_stream_host = nil
      @transient_handler = nil
      @workflow_query_registry = workflow_query_registry || WorkflowQueryRegistry.new
      @workflow_rpc_handlers = workflow_rpc_handlers
      @store.migrate! if migrate
      # Publish a synchronous (reactor-free) residency host so `tick` /
      # `run_until_idle` serve object reads and commands from one warm instance
      # without an RPC server. `start` swaps this for a renewal-backed host.
      install_residency!(node_id: @worker_id)
    end

    # --- Synchronous execution engine -------------------------------------

    #: () -> Symbol
    def tick
      reassert_local_residency!
      attributes = { "durababble.worker.id" => @worker_id }
      Observability.measure("durababble.worker.tick", attributes) do
        work_item = claim_work
        unless work_item
          Observability.count("durababble.worker.ticks", attributes.merge("durababble.worker.tick.result" => "idle"))
          return :idle
        end

        perform_work(work_item)
        Observability.count("durababble.worker.ticks", attributes.merge("durababble.worker.tick.result" => "worked"))
        :worked
      end
    end

    #: (?excluding_target_keys: untyped) -> untyped
    def claim_work(excluding_target_keys: nil)
      activation = claim_next_target_activation
      return target_activation_work_item(activation) if activation

      claimed = @store.claim_runnable_workflow(
        worker_id: @worker_id,
        lease_seconds: @lease_seconds,
        workflow_names: @workflows.keys,
        worker_pool: @worker_pool,
        excluding_workflow_ids: excluded_workflow_ids(excluding_target_keys),
      )
      return unless claimed

      workflow_name = claimed.fetch("name")
      WorkItem.new(
        :workflow,
        target_key(worker_pool: @worker_pool, target_kind: "workflow", target_type: workflow_name, target_id: claimed.fetch("id")),
        [workflow_name, claimed],
      )
    end

    #: (target_kind: untyped, target_type: untyped, target_id: untyped, ?worker_pool: String) -> untyped
    def delivery_work(target_kind:, target_type:, target_id:, worker_pool: @worker_pool)
      return unless worker_pool == @worker_pool
      return unless registered_target?(target_kind:, target_type:)

      activation = {
        "target_kind" => target_kind,
        "target_type" => target_type,
        "target_id" => target_id,
        "worker_pool" => worker_pool,
      }
      WorkItem.new(
        :delivery,
        target_key(worker_pool:, target_kind:, target_type:, target_id:),
        activation,
      )
    end

    #: (WorkItem) -> untyped
    def perform_work(work_item)
      case work_item.kind
      when :target_activation
        process_target_activation(work_item.payload)
      when :delivery
        process_target_activation(work_item.payload, advisory: true)
      when :workflow
        workflow_name, claimed = work_item.payload
        workflow = @workflows.fetch(workflow_name)
        engine_for(@worker_pool).resume(workflow, workflow_id: claimed.fetch("id"), claimed:)
      else
        raise ArgumentError, "unknown worker work item #{work_item.kind.inspect}"
      end
    end

    #: (WorkItem, ready_at: Time) -> untyped
    def defer_claimed_work(work_item, ready_at:)
      return unless work_item.kind == :target_activation

      activation = work_item.payload
      worker_pool = activation_worker_pool(activation)
      complete_activation_target(
        activation_target(activation, worker_pool:),
        worker_id: @worker_id,
        now: ready_at,
      )
    end

    #: (target_kind: untyped, target_type: untyped, target_id: untyped, ?worker_pool: String) -> untyped
    def deliver_target(target_kind:, target_type:, target_id:, worker_pool: @worker_pool)
      reassert_local_residency!
      work_item = delivery_work(target_kind:, target_type:, target_id:, worker_pool:)
      return :idle unless work_item

      perform_work(work_item)
      :worked
    end

    #: (?max_ticks: Integer) -> Integer
    def run_until_idle(max_ticks: 100)
      worked = 0
      max_ticks.times do
        case tick
        when :worked
          worked += 1
        when :idle
          break
        end
      end
      worked
    end

    # --- Supervisor lifecycle ---------------------------------------------

    # Starts the polling loop. Adapts to its caller: when invoked inside an
    # Async reactor it attaches to it; otherwise it owns a reactor on a
    # background thread and blocks until the RPC server is listening. Either
    # way the worker is `running?` and `rpc_address` is set when this returns.
    #: () -> Worker
    def start
      return self if running?

      parent = Async::Task.current?
      if parent
        @mutex.synchronize do
          return self if running?

          prepare_start_locked(async_parent: parent, raise_loop_errors: false)
          @task = parent.async { |task| run_loop(task, self) }
        end
        return self
      end

      start_on_background_thread
      self
    end

    #: (?parent: Object?) -> Object
    def start_async(parent: Async::Task.current?)
      raise ConfigurationError, "Worker#start_async requires an active Async task; pass parent: from an Async block" unless parent

      @mutex.synchronize do
        return @task if running? && @task

        prepare_start_locked(async_parent: parent, raise_loop_errors: true)
        @task = parent.async { |task| run_loop(task, self) }
      end
    end

    #: (?timeout: Numeric) -> Symbol
    def shutdown(timeout: DEFAULT_SHUTDOWN_TIMEOUT)
      thread, task = @mutex.synchronize do
        @stopping = true
        [@runner_thread, @task]
      end

      attributes = {
        "durababble.worker.pool" => @worker_pool,
        "durababble.worker.id" => @worker_id,
      }

      if thread
        # Background-thread reactor: the loop observes @stopping and exits within
        # one @poll_interval (await_work times out). We must NOT push @wakeups
        # cross-thread — Async::Queue is fiber-safe, not thread-safe. run_loop's
        # ensure runs stop_rpc_server inside the reactor thread before it exits.
        if thread.join(timeout)
          @mutex.synchronize { @runner_thread = nil }
          Observability.count("durababble.worker.runtime.shutdowns", attributes.merge("durababble.worker.runtime.result" => "stopped"))
          return :stopped
        end

        released = @store.release_worker_leases!(worker_id: @worker_id)
        Observability.count("durababble.leases.expired_recovery", attributes, by: released.fetch("workflows", 0).to_i)
        Observability.count("durababble.worker.runtime.shutdowns", attributes.merge("durababble.worker.runtime.result" => "timeout"))
        return :timeout
      end

      @wakeups.push(:stop)
      unless task
        stop_rpc_server
        return :stopped
      end

      if wait_for_task_stop(task, timeout:)
        stop_rpc_server
        Observability.count("durababble.worker.runtime.shutdowns", attributes.merge("durababble.worker.runtime.result" => "stopped"))
        return :stopped
      end

      released = @store.release_worker_leases!(worker_id: @worker_id)
      stop_rpc_server
      Observability.count("durababble.leases.expired_recovery", attributes, by: released.fetch("workflows", 0).to_i)
      Observability.count("durababble.worker.runtime.shutdowns", attributes.merge("durababble.worker.runtime.result" => "timeout"))
      :timeout
    end

    alias_method :stop, :shutdown

    #: (?timeout: Numeric?) -> Object?
    def wait(timeout: nil)
      task = @mutex.synchronize { @task }
      return unless task

      wait_for_task_stop(task, timeout:) ? task : nil
    end

    #: () -> bool
    def running?
      @task&.running? || false
    end

    #: () -> void
    def close
      shutdown
      @store.close if @owns_store
    end

    private

    # Engines hold only per-worker config (store, worker_id, lease_seconds,
    # worker_pool) and build a fresh WorkflowExecution per call, so one instance
    # per worker_pool is reusable across ticks. Memoize them rather than
    # allocating a new Engine on every workflow claim and activation.
    #: (String) -> Engine
    def engine_for(worker_pool)
      @engines[worker_pool] ||= Engine.new(
        store: @store,
        worker_id: @worker_id,
        lease_seconds: @lease_seconds,
        worker_pool:,
        workflow_query_registry: @workflow_query_registry,
      )
    end

    #: (untyped, ?advisory: untyped) -> untyped
    def process_target_activation(activation, advisory: false)
      case activation.fetch("target_kind")
      when "workflow"
        process_workflow_activation(activation, advisory:)
      when "object"
        process_object_activation(activation, advisory:)
      end
    end

    #: (untyped, ?advisory: untyped) -> untyped
    def process_workflow_activation(activation, advisory: false)
      workflow_id = activation.fetch("target_id")
      workflow = @workflows.fetch(activation.fetch("target_type"))
      worker_pool = activation_worker_pool(activation)
      engine = engine_for(worker_pool)
      claimed = @store.claim_workflow_for_activation(workflow_id:, worker_id: @worker_id, lease_seconds: @lease_seconds, worker_pool:)
      engine.resume(workflow, workflow_id:, claimed:) if claimed
      target = activation_target(activation, worker_pool:)
      if advisory
        if claimed
          reconcile_activation_target(target)
        else
          forward_target_activation(activation)
          rearm_activation_target(target, ready_at: activation_retry_time(workflow_id))
        end
        return
      end

      forward_target_activation(activation) unless claimed
      complete_activation_target(target, worker_id: @worker_id, now: claimed ? Time.now : activation_retry_time(workflow_id))
    end

    #: (untyped, ?advisory: untyped) -> untyped
    def process_object_activation(activation, advisory: false)
      object_type = activation.fetch("target_type")
      object_id = activation.fetch("target_id")
      worker_pool = activation_worker_pool(activation)
      target = activation_target(activation, worker_pool:)

      # Establish ownership before any inbox work, mirroring
      # `claim_workflow_for_activation` in `process_workflow_activation`.
      # Without this, an activation that fires on an empty inbox never
      # claims the unified per-object lease (the lazy claim inside
      # `claim_inbox_messages` is gated on finding rows), so consumers
      # polling `current_object_lease` have nothing to find. Claiming
      # eagerly here makes the activation itself the ownership signal.
      holder = @store.claim_object_lease(worker_pool:, object_type:, object_id:, worker_id: @worker_id, lease_seconds: @lease_seconds)

      drained = 0
      if holder
        # The executor drains against this worker's own residency host.
        # Commands run on the one warm instance, and the host holds the lease
        # sticky past the drain so a stream RPC arriving mid-activation keeps it
        # alive and follow-on RPCs reuse the warm object instead of reloading
        # it. The host's `acquire` re-claims the lease idempotently for the same
        # `worker_id`, a no-op write on the row the eager activation claim above
        # already took.
        executor = DurableObjectExecutor.new(store: @store, objects: @objects, worker_id: @worker_id, lease_seconds: @lease_seconds, worker_pool:, object_stream_host: @object_stream_host)
        drained = executor.drain_object_inbox(object_type, object_id:)
      end

      claimed_and_drained = holder && drained.positive?
      if advisory
        if claimed_and_drained
          reconcile_activation_target(target)
        else
          forward_target_activation(activation)
          rearm_activation_target(target, ready_at: object_activation_retry_time(object_type, object_id))
        end
        return
      end

      forward_target_activation(activation) unless claimed_and_drained
      complete_activation_target(target, worker_id: @worker_id, now: claimed_and_drained ? Time.now : object_activation_retry_time(object_type, object_id))
    end

    #: (untyped) -> untyped
    def forward_target_activation(activation)
      deliver_activation_target(activation_target(activation, worker_pool: activation_worker_pool(activation)))
    end

    #: (untyped) -> untyped
    def activation_retry_time(workflow_id)
      retry_at = Time.now + Backoff.jittered(ACTIVATION_FORWARD_RETRY_SECONDS)
      row = @store.workflow(workflow_id)
      locked_until = row["locked_until"]
      if row.fetch("status") == "running" && locked_until
        lease_deadline = Time.parse(locked_until.to_s)
        return [lease_deadline, retry_at].min
      end

      Time.now
    rescue KeyError
      Time.now
    end

    # Object equivalent of `activation_retry_time`: when another worker holds
    # the per-object lease, bound the rearm/complete `ready_at` by their
    # `locked_until` so we don't busy-poll while they're still draining.
    # Shape differs from the workflow helper (takes `(object_type, object_id)`)
    # because lease identity is `durable_objects.(object_type, object_id)`.
    #: (String, String) -> Time
    def object_activation_retry_time(object_type, object_id)
      retry_at = Time.now + Backoff.jittered(ACTIVATION_FORWARD_RETRY_SECONDS)
      row = @store.current_object_lease(object_type, object_id)
      return Time.now if row.nil?

      locked_until = row["locked_until"]
      if locked_until
        lease_deadline = Time.parse(locked_until.to_s)
        return [lease_deadline, retry_at].min
      end

      Time.now
    rescue ArgumentError, TypeError
      Time.now + Backoff.jittered(ACTIVATION_FORWARD_RETRY_SECONDS)
    end

    #: () -> untyped
    def claim_next_target_activation
      unless @workflows.empty?
        activation = @store.claim_target_activation(
          worker_id: @worker_id,
          lease_seconds: @lease_seconds,
          target_kinds: ["workflow"],
          target_types: @workflows.keys,
          worker_pool: @worker_pool,
        )
        return activation if activation
      end

      return if @objects.empty?

      @store.claim_target_activation(
        worker_id: @worker_id,
        lease_seconds: @lease_seconds,
        target_kinds: ["object"],
        target_types: @objects.keys,
        worker_pool: @worker_pool,
      )
    end

    #: (untyped) -> Array[String]
    def excluded_workflow_ids(target_keys)
      Array(target_keys).filter_map do |target_key|
        key = Array(target_key)
        next unless key[0] == @worker_pool
        next unless key[1] == "workflow"
        next unless @workflows.key?(key[2])

        key[3].to_s
      end
    end

    #: (untyped) -> WorkItem
    def target_activation_work_item(activation)
      worker_pool = activation_worker_pool(activation)
      WorkItem.new(
        :target_activation,
        target_key(
          worker_pool:,
          target_kind: activation.fetch("target_kind"),
          target_type: activation.fetch("target_type"),
          target_id: activation.fetch("target_id"),
        ),
        activation,
      )
    end

    #: (untyped) -> String
    def activation_worker_pool(activation)
      String(activation.fetch("worker_pool", @worker_pool))
    end

    # The target-identity keywords every reconcile/rearm/complete/deliver store
    # call shares for a given activation. Splat with `**` and add the call's own
    # keywords (ready_at:, now:, worker_id:) so the four-key bundle lives once.
    #: (untyped, worker_pool: String) -> Hash[Symbol, String]
    def activation_target(activation, worker_pool:)
      {
        target_kind: String(activation.fetch("target_kind")),
        target_type: String(activation.fetch("target_type")),
        target_id: String(activation.fetch("target_id")),
        worker_pool:,
      }
    end

    #: (Hash[Symbol, String]) -> Object?
    def reconcile_activation_target(target)
      @store.reconcile_target_activation(
        target_kind: target.fetch(:target_kind),
        target_type: target.fetch(:target_type),
        target_id: target.fetch(:target_id),
        worker_pool: target.fetch(:worker_pool),
      )
    end

    #: (Hash[Symbol, String], ready_at: Time) -> Object?
    def rearm_activation_target(target, ready_at:)
      @store.rearm_target_activation(
        target_kind: target.fetch(:target_kind),
        target_type: target.fetch(:target_type),
        target_id: target.fetch(:target_id),
        worker_pool: target.fetch(:worker_pool),
        ready_at:,
      )
    end

    #: (Hash[Symbol, String], worker_id: String, now: Time) -> Object?
    def complete_activation_target(target, worker_id:, now:)
      @store.complete_target_activation(
        target_kind: target.fetch(:target_kind),
        target_type: target.fetch(:target_type),
        target_id: target.fetch(:target_id),
        worker_pool: target.fetch(:worker_pool),
        worker_id:,
        now:,
      )
    end

    #: (Hash[Symbol, String]) -> bool
    def deliver_activation_target(target)
      @store.deliver_target_message(
        target_kind: target.fetch(:target_kind),
        target_type: target.fetch(:target_type),
        target_id: target.fetch(:target_id),
        worker_pool: target.fetch(:worker_pool),
      )
    end

    #: (worker_pool: String, target_kind: untyped, target_type: untyped, target_id: untyped) -> Array[String]
    def target_key(worker_pool:, target_kind:, target_type:, target_id:)
      [worker_pool, target_kind, target_type, target_id].map(&:to_s).freeze
    end

    #: (target_kind: untyped, target_type: untyped) -> bool
    def registered_target?(target_kind:, target_type:)
      case target_kind
      when "workflow"
        @workflows.key?(target_type)
      when "object"
        @objects.key?(target_type)
      else
        false
      end
    end

    # --- Residency --------------------------------------------------------

    # Builds this worker's transient handler + object residency host and
    # publishes the trio on the store. With `async_parent: nil` the host is
    # reactor-free (its renewal task no-ops), so synchronous `tick` callers get
    # warm residency without a reactor. `start` passes a parent so the host
    # renews its leases in the background.
    #: (node_id: String, ?async_parent: Object?, ?transient_handler: Object?) -> void
    def install_residency!(node_id:, async_parent: nil, transient_handler: nil)
      @transient_handler = transient_handler || DurableObjectTransientHandler.new(store: @store, objects: @objects, node_id: -> { @worker_id })
      @object_stream_host = ObjectStreamHost.new(
        store: @store,
        worker_id: @worker_id,
        node_id:,
        worker_pool: @worker_pool,
        lease_seconds: @lease_seconds.to_i,
        objects: @objects,
        idle_ttl: @object_idle_ttl,
      )
      @object_stream_host.start_async(parent: async_parent) if async_parent
      publish_residency!
    end

    # Publishes this worker's residency on the store. Scoped to this store so
    # multiple workers in one process (test HA) each route to their own host.
    #: () -> void
    def publish_residency!
      @store.local_worker_id = @worker_id
      @store.local_transient_handler = @transient_handler
      @store.local_stream_host = @object_stream_host
      configure_local_workflow_rpc(@store)
    end

    # Re-publishes this worker's residency at the synchronous entry points so a
    # second worker constructed against the same store (a test pattern) does not
    # leave the store pointing at the wrong host. Cheap idempotent ivar writes.
    #: () -> void
    def reassert_local_residency!
      host = @object_stream_host
      return unless host
      return if @store.local_stream_host.equal?(host)

      publish_residency!
    end

    # Evicts and stops the residency host installed at construction so `start`
    # can replace it with a renewal-backed host bound to the RPC node_id.
    #: () -> void
    def teardown_residency!
      host = @object_stream_host
      return unless host

      host.evict_all!
      host.stop!
      @object_stream_host = nil
    end

    #: (async_parent: Object?, raise_loop_errors: bool) -> void
    def prepare_start_locked(async_parent:, raise_loop_errors:)
      Durababble.assert_fiber_isolation!
      @stopping = false
      @last_error = nil
      @consecutive_errors = 0
      @deliveries.clear
      clear_wakeups
      @raise_loop_errors = raise_loop_errors
      Observability.count(
        "durababble.worker.runtime.starts",
        "durababble.worker.pool" => @worker_pool,
        "durababble.worker.id" => @worker_id,
      )
      start_rpc_server(parent: async_parent)
    rescue StandardError
      stop_rpc_server
      @raise_loop_errors = false
      raise
    end

    # Owns a reactor on a background thread for callers that are not already
    # inside one. Blocks until the RPC server is listening (or re-raises a boot
    # failure), so `start` returns with `running?` true and `rpc_address` set.
    #: () -> void
    def start_on_background_thread
      boot = Thread::Queue.new
      @runner_thread = Thread.new do
        Sync do |task|
          begin
            @mutex.synchronize do
              prepare_start_locked(async_parent: task, raise_loop_errors: false)
              @task = task.async { |loop_task| run_loop(loop_task, self) }
            end
          rescue Exception => e # rubocop:disable Lint/RescueException
            boot.push(e)
            next
          end
          boot.push(:ready)
          @task&.wait
        end
      rescue Exception => e # rubocop:disable Lint/RescueException
        boot.push(e)
      end

      result = boot.pop
      raise result if result.is_a?(Exception)
    end

    #: (?parent: Object?) -> untyped
    def start_rpc_server(parent: nil)
      # Replace the synchronous residency host installed at construction; the
      # server assigns the authoritative node_id below, which the renewal host
      # binds to.
      teardown_residency!
      transient_handler = DurableObjectTransientHandler.new(store: @store, objects: @objects, node_id: -> { @worker_id })
      server = Rpc::Server.new(
        node_id: nil,
        store: @store,
        worker_pool: @worker_pool,
        workflow_handlers: @workflow_rpc_handlers,
        transient_handler:,
        host: @rpc_host,
        port: @rpc_port,
        verify_deliver_message_owner: false,
        identity_id: @worker_identity_id,
        deliver_message: method(:enqueue_delivery),
        stream_handler: method(:handle_stream),
        bidi_handler: method(:handle_bidi),
        evict_lease: method(:handle_evict_lease),
      )
      @rpc_server = parent ? server.start_async(parent:) : server.start
      @rpc_address = @rpc_server.address
      # The server assigns its `node_id` during `start`, so it is non-nil here.
      node_id = @rpc_server.node_id #: as String
      @worker_id = node_id
      # The Engine memoized the pre-RPC worker_id; drop it so it rebuilds bound
      # to the node_id.
      @engines.clear
      # The host's renewal task uses `Store#with_dedicated_connection` so its
      # writes do not contend with the worker loop's reactor connection.
      install_residency!(node_id:, async_parent: parent, transient_handler:)
      # Build the dispatcher once, now that `@worker_id` and the host are
      # assigned. It normalizes the workflow/object registries up front, so
      # reusing it avoids re-running `normalize_registry` per stream open.
      @stream_dispatcher = StreamDispatcher.new(
        store: @store,
        workflows: @workflows,
        objects: @objects,
        node_id:,
        object_stream_host: @object_stream_host,
        lease_seconds: @lease_seconds.to_i,
      )
      # Object-only duplex lane. Shares the residency host with the stream
      # dispatcher so a bidi conversation observes the same warm resident
      # instance under the same exclusive lease.
      @bidi_dispatcher = BidiDispatcher.new(
        store: @store,
        workflows: @workflows,
        objects: @objects,
        node_id:,
        object_stream_host: @object_stream_host,
        lease_seconds: @lease_seconds.to_i,
      )
    end

    # Handles `Rpc::Server` `evict_lease` calls. For `target_kind == "object"`
    # this surfaces a `StaleLease` terminal frame to in-flight stream consumers
    # and releases the row. Workflow eviction continues to flow through the
    # workflow runtime; this is intentionally object-only here.
    #: (worker_pool: String, target_kind: String, target_class: String, target_id: String) -> void
    def handle_evict_lease(worker_pool:, target_kind:, target_class:, target_id:)
      return unless target_kind == "object"

      @object_stream_host&.evict!(worker_pool:, object_type: target_class, object_id: target_id)
    end

    # Routes a `call_transient_stream` RPC to the memoized `StreamDispatcher` built
    # in `start_rpc_server`.
    #: (request: untyped, args: untyped, writer: untyped) -> void
    def handle_stream(request:, args:, writer:)
      @stream_dispatcher&.call(request:, args:, writer:)
    end

    # Routes a `call_bidi` RPC to the memoized `BidiDispatcher` built in
    # `start_rpc_server`. Mirrors `handle_stream` for the duplex lane.
    #: (request: untyped, args: untyped, channel: untyped) -> void
    def handle_bidi(request:, args:, channel:)
      @bidi_dispatcher&.call(request:, args:, channel:)
    end

    #: () -> untyped
    def stop_rpc_server
      server = @rpc_server
      return unless server

      # Evict in-flight object streams BEFORE the reactor interrupts; consumers
      # then receive a terminal `StaleLease` frame instead of a dropped gRPC
      # stream. The host's renewal task is stopped on the way out.
      host = @object_stream_host
      if host
        host.evict_all!
        host.stop!
      end

      @store.local_stream_host = nil if @store.local_stream_host.equal?(host)

      @store.local_worker_id = nil
      @store.local_transient_handler = nil
      clear_local_workflow_rpc(@store)
      @rpc_server = nil
      @rpc_address = nil
      @stream_dispatcher = nil
      @bidi_dispatcher = nil
      @object_stream_host = nil
      server.stop
    end

    #: (untyped, timeout: Numeric?) -> bool
    def wait_for_task_stop(task, timeout:)
      return false unless task

      deadline = timeout && Time.now + timeout
      while task.running?
        return false if deadline && Time.now >= deadline

        sleep_interval = deadline ? [0.005, deadline - Time.now].min : 0.005
        sleep(sleep_interval) if sleep_interval.positive?
      end
      true
    end

    #: () -> void
    def clear_wakeups
      @wakeups.dequeue(timeout: 0) until @wakeups.empty?
    end

    #: () -> Hash[String, Object]
    def workflow_rpc_handlers
      handlers = {}
      @workflows.each_value do |workflow_class|
        workflow_class = workflow_class #: as untyped
        workflow_class.exposed_queries.each_key do |method_name|
          handlers[method_name.to_s] = lambda do |payload|
            @workflow_query_registry.call(
              workflow_id: payload.fetch("workflow_id"),
              method_name: payload.fetch("method", method_name.to_s),
              args: payload.fetch("args", []),
              kwargs: payload.fetch("kwargs", {}),
            )
          end
        end
      end
      handlers
    end

    #: (untyped) -> void
    def configure_local_workflow_rpc(store)
      return unless store.respond_to?(:local_workflow_rpc_node_id=)

      store.local_workflow_rpc_node_id = @worker_id
      store.local_workflow_rpc_handlers = @workflow_rpc_handlers
    end

    #: (untyped) -> void
    def clear_local_workflow_rpc(store)
      return unless store.respond_to?(:local_workflow_rpc_node_id)
      return unless store.local_workflow_rpc_node_id == @worker_id

      store.local_workflow_rpc_node_id = nil
      store.local_workflow_rpc_handlers = nil
    end

    #: (**untyped) -> untyped
    def enqueue_delivery(**delivery)
      return unless delivery.fetch(:worker_pool) == @worker_pool

      @mutex.synchronize do
        @deliveries << {
          worker_pool: delivery.fetch(:worker_pool),
          target_kind: delivery.fetch(:target_kind),
          target_type: delivery[:target_type] || delivery.fetch(:target_class),
          target_id: delivery.fetch(:target_id),
        }
      end
      @wakeups.push(:delivery)
    end

    #: (untyped, untyped) -> untyped
    def run_loop(task, worker)
      active_targets = {}
      loop do
        if stopping?
          break if active_targets.empty?

          await_active_work(task)
          next
        end

        begin
          scheduled = schedule_available_work(task, worker, active_targets)
          next if scheduled

          if active_targets.length >= @concurrency
            await_active_work(task)
          else
            await_work(task)
          end
        rescue LeaseConflict => e
          record_worker_error(e)
        rescue StandardError => e
          record_worker_error(e)
          raise if @raise_loop_errors

          await_work(task)
        end
      end
    ensure
      stop_rpc_server
      @mutex.synchronize do
        @task = nil if Async::Task.current?.equal?(@task)
        @raise_loop_errors = false unless @task
      end
    end

    #: (untyped, untyped, Hash[Array[String], untyped]) -> bool
    def schedule_available_work(task, worker, active_targets)
      scheduled_count = 0
      while active_targets.length < @concurrency && !stopping?
        work_item = next_delivery_work(worker) || worker.claim_work(excluding_target_keys: active_targets.keys)
        break unless work_item

        if active_targets.key?(work_item.target_key)
          defer_duplicate_work(worker, work_item)
          next
        end

        scheduled_count += 1
        active_targets[work_item.target_key] = true
        schedule_work_item(task, worker, active_targets, work_item)
      end
      scheduled_count.positive?
    end

    #: (untyped, untyped, Hash[Array[String], untyped], untyped) -> void
    def schedule_work_item(task, worker, active_targets, scheduled_item)
      task.async do
        worker.perform_work(scheduled_item)
        @consecutive_errors = 0
      rescue LeaseConflict => e
        record_worker_error(e)
      rescue StandardError => e
        record_worker_error(e)
      ensure
        active_targets.delete(scheduled_item.target_key)
        @wakeups.push(:finished)
      end
    end

    #: (untyped) -> untyped
    def next_delivery_work(worker)
      delivery = next_delivery
      return unless delivery

      worker.delivery_work(
        worker_pool: delivery.fetch(:worker_pool),
        target_kind: delivery.fetch(:target_kind),
        target_type: delivery.fetch(:target_type),
        target_id: delivery.fetch(:target_id),
      )
    end

    #: (untyped, untyped) -> void
    def defer_duplicate_work(worker, work_item)
      return unless work_item.kind == :target_activation

      worker.defer_claimed_work(
        work_item,
        ready_at: Time.now + Backoff.jittered(DUPLICATE_TARGET_RETRY_SECONDS),
      )
    end

    #: (StandardError) -> void
    def record_worker_error(error)
      @last_error = error
      return if error.is_a?(LeaseConflict)

      @consecutive_errors += 1
      log_loop_error(error)
    end

    #: () -> untyped
    def stopping?
      @mutex.synchronize { @stopping }
    end

    #: () -> untyped
    def next_delivery
      @mutex.synchronize { @deliveries.shift }
    end

    #: () -> bool
    def deliveries_empty?
      @mutex.synchronize { @deliveries.empty? }
    end

    # Park the polling fiber until a wakeup arrives or @poll_interval elapses,
    # whichever comes first. Wakeup tokens are only hints: the real work lives in
    # @deliveries and the store, so draining stale tokens afterward is safe and
    # prevents the loop from spinning through a backlog of signals.
    #: (untyped) -> void
    def await_work(task)
      return if stopping? || !deliveries_empty?

      task.with_timeout(@poll_interval) { @wakeups.dequeue }
    rescue Async::TimeoutError
      nil
    ensure
      clear_wakeups
    end

    #: (untyped) -> void
    def await_active_work(task)
      task.with_timeout(@poll_interval) { @wakeups.dequeue }
    rescue Async::TimeoutError
      nil
    ensure
      clear_wakeups
    end

    # Surface unexpected polling failures so a worker that is silently spinning
    # on a recurring error (bad migration, broken handler, lost DB) is visible
    # instead of looking idle. LeaseConflict is normal contention and skips this.
    #: (Exception) -> void
    def log_loop_error(error)
      Durababble.logger&.warn(
        "Durababble worker #{@worker_id} hit an unexpected polling error " \
          "(#{@consecutive_errors} in a row): #{error.class}: #{error.message}",
      )
    end
  end
end
