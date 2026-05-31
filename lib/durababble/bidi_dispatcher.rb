# typed: true
# frozen_string_literal: true

require_relative "execution_context"

module Durababble
  # Server-side handler for `call_bidi` RPCs. Resolves the target durable-object
  # class from the request, binds an owner-local instance, then invokes the
  # `expose_bidi` method, passing the live `BidiChannel` as the method's first
  # positional argument so the handler can interleave `channel.send` /
  # `channel.receive` for the life of the conversation.
  #
  # Bidi is object-only for v1: there is no workflow lane (a workflow's
  # orchestration fiber is not a place to hold a synchronous duplex peer). The
  # handler runs in QUERY CONTEXT under the exclusive unified object lease, just
  # like `expose_stream` — durable state is readable but mutations
  # (`update_state`, `start_workflow`, wake scheduling) raise.
  #
  # The lease is held through an `ObjectStreamHost` (refcounted on this node,
  # renewed by an Async task) when one is wired. Lease loss tears the
  # conversation down with `StaleLease`: a `BidiLeaseChannel` wrapper raises it
  # on the next `send`, and — because the handler is usually blocked in
  # `receive` — `receive` itself races the blocking read against the `lost`
  # flag so a hand-off cannot strand the handler. When no host is wired the
  # dispatcher still requires the current object lease to belong to this node,
  # asserting it before and after the handler runs; it never serves a lease-free
  # conversation.
  #
  # The wire `args` payload is `{ "args" => [...positional], "kwargs" => {...} }`,
  # matching what `DurableObjectRef` sends when routing a bidi remotely.
  class BidiDispatcher
    #: (store: untyped, workflows: untyped, objects: untyped, node_id: String, ?object_stream_host: ObjectStreamHost?, ?lease_seconds: Integer) -> void
    def initialize(store:, workflows:, objects:, node_id:, object_stream_host: nil, lease_seconds: ObjectStreamHost::DEFAULT_LEASE_SECONDS)
      @store = store
      @objects = normalize_registry(objects, &:object_type)
      @node_id = node_id
      @object_stream_host = object_stream_host
      @lease_seconds = lease_seconds
    end

    # Matches the `bidi_handler` contract: called with the decoded request, the
    # decoded `args` payload, and the live `BidiChannel` over the duplex bodies.
    #: (request: Rpc::Messages::TransientRequest, args: Hash[String, untyped]?, channel: untyped) -> void
    def call(request:, args:, channel:)
      unless request.workflow_id.to_s.empty?
        raise WorkflowRpc::UnknownCommand, "bidi channels are only supported on durable objects"
      end

      dispatch_object_bidi(request:, args:, channel:)
    end

    private

    #: (request: Rpc::Messages::TransientRequest, args: Hash[String, untyped]?, channel: untyped) -> void
    def dispatch_object_bidi(request:, args:, channel:)
      object_class = @objects.fetch(request.class_name) do
        raise WorkflowRpc::UnknownCommand, "unknown durable object #{request.class_name}"
      end
      worker_pool = request.worker_pool.to_s.empty? ? "default" : request.worker_pool
      object_type = object_class.object_type
      object_id = request.durable_object_id

      if @object_stream_host
        @object_stream_host.with_lease(worker_pool:, object_type:, object_id:, lease_seconds: @lease_seconds) do |entry|
          run_object_handler(object_class:, object_id:, worker_pool:, request:, args:, channel:, entry:)
          # Eviction with no in-flight send/receive must still surface as
          # `StaleLease` rather than as a clean half-close, so the caller can
          # reconnect onto the new owner instead of believing the peer hung up.
          raise WorkflowRpc::StaleLease, "object lease for #{worker_pool}/#{object_type}/#{object_id} lost" if entry.lost
        end
      else
        assert_object_lease!(object_type:, object_id:)
        run_object_handler(object_class:, object_id:, worker_pool:, request:, args:, channel:, entry: nil)
        assert_object_lease!(object_type:, object_id:)
      end
    end

    #: (object_class: untyped, object_id: String, worker_pool: String, request: Rpc::Messages::TransientRequest, args: Hash[String, untyped]?, channel: untyped, entry: ObjectStreamHost::Entry?) -> void
    def run_object_handler(object_class:, object_id:, worker_pool:, request:, args:, channel:, entry:)
      object_type = object_class.object_type
      state = DurableObject.state_from_store(@store, object_type:, object_id:)
      # Inside `with_lease` the host owns the lease, so the conversation observes
      # the one warm resident instance (rebound for a query context). Without a
      # host the dispatcher serves a lease-asserted throwaway snapshot.
      object = if @object_stream_host
        resident = @object_stream_host.resident_instance(object_type:, object_id:, worker_pool:) #: as untyped
        resident.__durababble_rebind!(state:, store: @store, worker_pool:, command_context: nil, query: true)
        resident
      else
        built = object_class.new(durable_id: object_id, state:, store: @store, worker_pool:) #: as untyped
        built.instance_variable_set(:@__durababble_query_context, true)
        built
      end
      lease_channel = entry ? BidiLeaseChannel.new(channel, entry:) : channel
      invoke_bidi(object, request:, args:, channel: lease_channel)
    end

    #: (untyped, request: Rpc::Messages::TransientRequest, args: Hash[String, untyped]?, channel: untyped) -> void
    def invoke_bidi(target, request:, args:, channel:)
      method_name = request["method"].to_s.to_sym
      assert_exposed_bidi!(target.class, method_name)
      payload = args || {}
      positional = Array(payload["args"])
      keywords = symbolize_keys(payload["kwargs"])
      BidiExecutionContext.with_current(channel) do
        ObjectQueryExecutionContext.with_current(target) do
          if keywords.empty?
            target.public_send(method_name, channel, *positional)
          else
            target.public_send(method_name, channel, *positional, **keywords)
          end
        end
      end
    end

    # Only methods registered with `expose_bidi` may be invoked over the wire.
    # Without this guard a `call_bidi` request could `public_send` any public
    # method on the owner-local instance. Mirrors the `exposed_streams` guard on
    # the streaming path.
    #: (untyped, Symbol) -> void
    def assert_exposed_bidi!(target_class, method_name)
      return if target_class.exposed_bidis.key?(method_name)

      raise WorkflowRpc::UnknownCommand, "#{method_name} is not an exposed bidi on #{target_class}"
    end

    #: (object_type: String, object_id: String) -> void
    def assert_object_lease!(object_type:, object_id:)
      lease = @store.current_object_lease(object_type, object_id)
      raise WorkflowRpc::NoActiveLease, "durable object #{object_type}/#{object_id} has no active lease" unless lease
      return if lease.fetch("worker_id") == @node_id

      raise WorkflowRpc::StaleLease, "#{@node_id} does not own durable object #{object_type}/#{object_id}; current owner is #{lease.fetch("worker_id")}"
    end

    #: (untyped) -> Hash[Symbol, untyped]
    def symbolize_keys(value)
      return {} unless value.is_a?(Hash)

      value.transform_keys(&:to_sym)
    end

    #: (untyped) { (untyped) -> untyped } -> Hash[String, untyped]
    def normalize_registry(registry, &name_for)
      case registry
      when Hash
        registry.transform_keys(&:to_s)
      else
        Array(registry).to_h { |klass| [name_for.call(klass), klass] }
      end
    end

    # Wraps the server-side `BidiChannel` for an object conversation so the
    # handler fails fast when this node has lost the unified object lease.
    # `ObjectStreamHost` flips `entry.lost` in its renewal task; `send` raises
    # `StaleLease` on the next attempt, and `receive` races the blocking read
    # against the flag so a handler parked in `receive` (the common case) is not
    # stranded by a hand-off.
    #
    # No store re-check happens here; the renewal task already drives that
    # in-process, so sends stay cheap. `cancelled?` ORs `entry.lost` with the
    # inner cancel signal so a `until cancelled?` poll loop also unblocks on
    # lease loss, not just on caller disconnect. Delegation otherwise preserves
    # the `BidiChannel` surface exactly (`close_send`, `closed?`, `eof?`,
    # `interacted?`, `each`).
    class BidiLeaseChannel
      # How often a `receive` parked on the blocking read wakes to check whether
      # the lease was lost. Short enough to tear a conversation down promptly on
      # a hand-off, long enough not to busy-spin while waiting on a slow peer.
      LOST_POLL_INTERVAL = 0.1 #: Float
      private_constant :LOST_POLL_INTERVAL

      #: (untyped, entry: ObjectStreamHost::Entry) -> void
      def initialize(inner, entry:)
        @inner = inner
        @entry = entry
      end

      #: (Object?) -> Object?
      def send(value)
        raise_stale_lease if @entry.lost

        @inner.send(value)
      end
      alias_method :emit, :send

      #: (Object?) -> BidiLeaseChannel
      def <<(value)
        send(value)
        self
      end

      # Returns the next value from the peer, or `nil` at clean EOF. Raises
      # `StaleLease` if the lease is lost before a frame arrives. The inner read
      # runs in a child task so the timeout-driven poll loop can observe a
      # mid-read hand-off without interrupting (and thereby losing) the read on
      # every tick; the child is only stopped once loss is confirmed.
      #: () -> Object?
      def receive
        task = Async::Task.current?
        return @inner.receive unless task

        raise_stale_lease if @entry.lost

        receiver = task.async { @inner.receive } #: as untyped
        loop do
          begin
            return task.with_timeout(LOST_POLL_INTERVAL) { receiver.wait }
          rescue Async::TimeoutError
            next unless @entry.lost

            receiver.stop
            raise_stale_lease
          end
        end
      end

      #: () ?{ (Object?) -> void } -> (BidiLeaseChannel | Enumerator[Object?])
      def each
        return enum_for(:each) unless block_given?

        loop do
          value = receive
          break if value.nil? && @inner.eof?

          yield value
        end
        self
      end

      #: () -> void
      def close_send
        @inner.close_send
      end
      alias_method :close_write, :close_send

      #: () -> bool
      def closed?
        @inner.closed?
      end

      #: () -> bool
      def eof?
        @inner.eof?
      end

      #: () -> bool
      def cancelled?
        @entry.lost || @inner.cancelled?
      end

      #: () -> bool
      def interacted?
        @inner.interacted?
      end

      private

      #: () -> bot
      def raise_stale_lease
        raise WorkflowRpc::StaleLease, "object lease lost"
      end
    end
  end
end
