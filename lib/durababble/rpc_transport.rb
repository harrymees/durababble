# typed: true
# frozen_string_literal: true

require "paquito"
require "async"
require "async/grpc"
require "async/http"
require "async/http/endpoint"
require "protocol/http/middleware"
require "protocol/grpc"
require_relative "rpc_messages"
require_relative "result_stream"
require_relative "worker_identity"

module Durababble
  module Rpc
    SERIALIZER = Paquito::SingleBytePrefixVersion.new(1, 1 => Marshal)
    DEFAULT_TIMEOUT = 5.0
    STREAM_POLL_TIMEOUT = 0.25

    SERVICE_NAME = "durababble.v1.Rpc"

    class Error < Durababble::Error; end
    class Unavailable < Error; end
    class Unauthenticated < Error; end
    class RemoteError < Error; end

    GRPC_CLIENT_CACHE_KEY = :__durababble_rpc_grpc_clients

    class Interface < Protocol::GRPC::Interface
      rpc :AwakenBatch, Messages::AwakenBatchRequest, Messages::AwakenBatchResponse
      rpc :EvictLease, Messages::EvictLeaseRequest, Messages::EvictLeaseResponse
      rpc :DeliverMessage, Messages::DeliverMessageRequest, Messages::DeliverMessageResponse
      rpc :CallTransient, Messages::TransientRequest, Messages::TransientResponse
      rpc :CallTransientStream, Messages::TransientRequest, stream(Messages::StreamFrame)
      rpc :CallBidi, stream(Messages::BidiFrame), stream(Messages::BidiFrame)
    end

    class << self
      # `surface:`/`context:` opt this dump into `Durababble.enforce_payload_limit!`
      # (see #71). Only the request-argument leg passes a surface; response and
      # message-envelope encodings leave it nil and stay unenforced.
      #: (Object?, ?surface: Symbol?, ?context: String?) -> String
      def dump(value, surface: nil, context: nil)
        serialized = SERIALIZER.dump(value)
        Durababble.enforce_payload_limit!(surface:, bytesize: serialized.bytesize, context:) if surface
        serialized
      end

      #: (String?) -> Object?
      def load(bytes) = bytes.nil? || bytes.empty? ? nil : SERIALIZER.load(bytes)

      # Thread-local cache of `Async::GRPC::Client` keyed by remote address so
      # repeated RPC calls to the same peer reuse the same HTTP/2 connection
      # pool. The cache is per-thread because each client is tied to whichever
      # fiber scheduler created it; sharing one across threads would cross
      # schedulers.
      #
      # There is no per-entry eviction: the underlying HTTP client reconnects a
      # downed peer on the next request. The cache retires entries on
      # `shutdown_grpc_clients!` (process/thread shutdown) or process exit.
      #: (String) -> Async::GRPC::Client
      def grpc_client_for(address)
        cache = grpc_client_cache
        cache[address] ||= begin
          endpoint = Async::HTTP::Endpoint.parse(address.include?("://") ? address : "http://#{address}", protocol: Async::HTTP::Protocol::HTTP2)
          http_client = Async::HTTP::Client.new(endpoint, protocol: Async::HTTP::Protocol::HTTP2)
          Async::GRPC::Client.new(http_client)
        end
      end

      #: (String) -> bool
      def grpc_client_cached?(address)
        cache = Thread.current.thread_variable_get(GRPC_CLIENT_CACHE_KEY)
        return false unless cache.is_a?(Hash)

        cache.key?(address)
      end

      #: () -> void
      def shutdown_grpc_clients!
        cache = Thread.current.thread_variable_get(GRPC_CLIENT_CACHE_KEY)
        return unless cache.is_a?(Hash)

        cache.each_value do |client|
          client.close
        rescue StandardError
          # Best-effort: a client whose underlying scheduler is already gone
          # will raise here; the cache entry is being dropped anyway.
        end
        cache.clear
      end

      #: (Object) -> bool
      def deadline_exceeded?(call)
        call = call #: as untyped
        call.respond_to?(:deadline_exceeded?) && call.deadline_exceeded?
      end

      #: (Exception) -> Async::TimeoutError?
      def timeout_error_cause(error)
        current = error #: Exception?
        while current
          return current if current.is_a?(Async::TimeoutError)

          current = current.cause
        end
        nil
      end

      #: (String, String) -> Exception
      def build_remote_error(klass, message)
        WorkflowRpc.remote_error_from_fields(klass, message) ||
          Durababble::Rpc::RemoteError.new("#{klass}: #{message}")
      end

      private

      #: () -> Hash[String, untyped]
      def grpc_client_cache
        cache = Thread.current.thread_variable_get(GRPC_CLIENT_CACHE_KEY)
        return cache if cache.is_a?(Hash)

        cache = {}
        Thread.current.thread_variable_set(GRPC_CLIENT_CACHE_KEY, cache)
        cache
      end
    end

    class NodeDirectory
      #: (?Hash[String, String]) -> void
      def initialize(entries = {})
        @entries = {}
        entries.each { |node_id, rpc_address| register(node_id:, rpc_address:) }
      end

      #: (node_id: String, rpc_address: String) -> String
      def register(node_id:, rpc_address:)
        @entries[node_id] = rpc_address
      end

      #: (String) -> String?
      def rpc_address_for(node_id)
        @entries[node_id] || WorkerIdentity.address_for(node_id)
      end
    end

    # Server-side producer handle passed to a `call_transient_stream` handler.
    # async-grpc owns the HTTP/2 stream and protobuf-style framing; this writer
    # only wraps application values in `Messages::StreamFrame`.
    class StreamWriter
      #: (Object) -> void
      def initialize(output)
        @output = output
        @closed = false
      end

      #: (Object?) -> void
      def emit(value)
        output = @output #: as untyped
        output.write(Messages::StreamFrame.new(kind: :value, value:))
      end

      #: () -> bool
      def cancelled?
        output = @output #: as untyped
        @closed || (output.respond_to?(:closed?) && output.closed?)
      end

      #: () -> void
      def close
        @closed = true
      end
    end

    # Symmetric duplex handle for a `CallBidi` RPC, used identically on both ends:
    # the client builds one over its (request_body, response_body) pair and the
    # server over its (output, input) pair. `emit`/`<<` write application
    # values as `Messages::BidiFrame`; `receive`/`each` read them back. A `nil`
    # from `receive` means the peer half-closed (clean EOF), and a terminal
    # `:error` frame is re-raised as the original error. async-grpc owns the
    # HTTP/2 duplex framing; this object only wraps/unwraps application payloads
    # and tracks whether the conversation has progressed (for the consumer's
    # resolve-once retry; see `DurableObjectRef#open_object_bidi`).
    class BidiChannel
      class Closed < Durababble::Error; end

      RECV_OFF_REACTOR_MESSAGE = "bidi channel must be received on a reactor; wrap consumption in Sync { } or Async { }"
      private_constant :RECV_OFF_REACTOR_MESSAGE

      # Distinguishes a transmitted `nil` value from end-of-stream inside `each`
      # (which must yield real `nil`s but stop at EOF). `receive` collapses both
      # to `nil`; callers tell them apart with `eof?`.
      EOF = Object.new
      private_constant :EOF

      # `recv_timeout:` bounds how long a single `receive` waits for the next
      # frame before raising `Async::TimeoutError` (mapped to NodeUnavailable
      # upstream). The client passes its RPC timeout so an idle peer cannot pin
      # the caller; the server passes nil and blocks until the client sends or
      # half-closes (the client owns the deadline).
      #: (send_port: Object, recv_port: Object, ?recv_timeout: Numeric?) -> void
      def initialize(send_port:, recv_port:, recv_timeout: nil)
        @send_port = send_port
        @recv_port = recv_port
        @recv_timeout = recv_timeout
        @send_closed = false
        @eof = false
        @interactions = 0
      end

      # Sends one application value to the peer. Named `emit` rather than `send`
      # so it does not shadow `Object#send`. Returns the value so it composes;
      # the `<<` alias returns self.
      #: (Object?) -> Object?
      def emit(value)
        raise Closed, "cannot send on a closed bidi channel" if @send_closed

        port = @send_port #: as untyped
        port.write(Messages::BidiFrame.new(kind: :value, value:))
        @interactions += 1
        value
      end

      #: (Object?) -> BidiChannel
      def <<(value)
        emit(value)
        self
      end

      # Returns the next application value from the peer, or `nil` at clean EOF
      # (peer half-closed). Re-raises a terminal `:error` frame. Must run on a
      # reactor; off-reactor callers get `NotOnReactor`.
      #: () -> Object?
      def receive
        value = pull
        value.equal?(EOF) ? nil : value
      end

      # Yields each value from the peer until EOF; returns an Enumerator without
      # a block. Like `receive`, must run on a reactor.
      #: () ?{ (Object?) -> void } -> (BidiChannel | Enumerator[Object?])
      def each(&block)
        return enum_for(:each) unless block

        loop do
          value = pull
          break if value.equal?(EOF)

          block.call(value)
        end
        self
      end

      # Half-closes the send direction so the peer's `receive` observes EOF. The
      # receive direction stays open so trailing peer values can still be read.
      #: () -> void
      def close_send
        return if @send_closed

        @send_closed = true
        port = @send_port #: as untyped
        port.close_write if port.respond_to?(:close_write)
        nil
      end
      alias_method :close_write, :close_send

      #: () -> bool
      def closed?
        @send_closed && @eof
      end

      #: () -> bool
      def eof? = @eof

      # Mirrors `StreamWriter#cancelled?`: true once this side has half-closed or
      # the underlying send body has been reset/closed by the transport (peer
      # cancelled).
      #: () -> bool
      def cancelled?
        port = @send_port #: as untyped
        @send_closed || (port.respond_to?(:closed?) && port.closed?)
      end

      # True once any value has been sent or received — lets the consumer decide
      # whether a `StaleLease` is safe to retry transparently (only before the
      # conversation has produced observable effects).
      #: () -> bool
      def interacted? = @interactions.positive?

      private

      # Reads the next frame and returns its value, the `EOF` sentinel at clean
      # end-of-stream, or raises on a terminal `:error` frame.
      #: () -> Object?
      def pull
        return EOF if @eof

        task = Async::Task.current? #: as untyped
        raise ResultStream::NotOnReactor, RECV_OFF_REACTOR_MESSAGE unless task

        frame = read_frame(task)
        if frame.nil?
          @eof = true
          return EOF
        end

        frame = frame #: as Messages::BidiFrame
        raise_remote(frame) if frame.error?

        @interactions += 1
        frame.value
      end

      #: (Object) -> Messages::BidiFrame?
      def read_frame(task)
        task = task #: as untyped
        port = @recv_port #: as untyped
        if @recv_timeout
          task.with_timeout(@recv_timeout) { port.read }
        else
          port.read
        end
      end

      #: (Messages::BidiFrame) -> bot
      def raise_remote(frame)
        @eof = true
        error = frame.error #: as untyped
        raise Rpc.build_remote_error(error.klass.to_s, error.message.to_s)
      end
    end

    class Client
      #: String
      attr_reader :address

      class << self
        # Accepts any value that ducks `Messages::TransientResponse` (the test
        # suite passes a Struct with the same `result`/`ok`/`err`/`moved`
        # surface), so the parameter is a duck-typed `Object` rather than the
        # concrete class. The `result` accessor returns one of `:ok`/`:err`/`:not_running`/
        # `:moved` matching the populated field, and `nil` for an empty response.
        #: (Object) -> Object?
        def decode_transient_response(response)
          response = response #: as untyped
          case response.result
          when :ok
            Rpc.load(response.ok)
          when :err
            raise_remote_error(response.err)
          when :not_running
            raise WorkflowRpc::NoActiveLease, "transient target is not running"
          when :moved
            moved = response.moved
            raise WorkflowRpc::StaleLease, "lease moved to #{moved.new_node_id} at #{moved.new_rpc_address}"
          end
        end

        private

        # Same duck-typed contract as `decode_transient_response`; accepts the
        # concrete `Messages::RemoteError` or the test's lookalike Struct.
        # Reconstruction goes through the shared `build_remote_error` helper so
        # the unary and streaming response paths rebuild the same typed errors
        # rather than diverging.
        #: (Object) -> bot
        def raise_remote_error(error)
          error = error #: as untyped
          raise Rpc.build_remote_error(error.klass.to_s, error.message.to_s)
        end
      end

      # `grpc_client:` is an injection seam for tests; production callers leave
      # it nil and a cached `Async::GRPC::Client` is built inside the request
      # `Sync` block.
      #: (address: String, ?timeout: Numeric, ?grpc_client: Object?) -> void
      def initialize(address:, timeout: DEFAULT_TIMEOUT, grpc_client: nil)
        @address = address
        @timeout = timeout
        @injected_client = grpc_client
      end

      #: (worker_pool: String, workflow_ids: Array[String]) -> bool
      def awaken_batch(worker_pool:, workflow_ids:)
        Observability.trace("durababble.rpc.client.awaken_batch", "durababble.worker.pool" => worker_pool) do
          unary(:awaken_batch, Messages::AwakenBatchRequest.new(worker_pool:, workflow_ids:))
        end
        true
      end

      #: (worker_pool: String, target_kind: String, target_id: String, ?target_class: String, ?expected_worker_id: String) -> bool
      def evict_lease(worker_pool:, target_kind:, target_id:, target_class: "", expected_worker_id: "")
        Observability.trace("durababble.rpc.client.evict_lease", "durababble.worker.pool" => worker_pool, "durababble.rpc.target_kind" => target_kind, "durababble.rpc.target_class" => target_class) do
          unary(:evict_lease, Messages::EvictLeaseRequest.new(worker_pool:, target_kind:, target_class:, target_id:, expected_worker_id:))
        end
        true
      end

      #: (worker_pool: String, target_kind: String, target_id: String, ?target_class: String, ?expected_worker_id: String) -> bool
      def deliver_message(worker_pool:, target_kind:, target_id:, target_class: "", expected_worker_id: "")
        Observability.trace("durababble.rpc.client.deliver_message", "durababble.worker.pool" => worker_pool, "durababble.rpc.target_kind" => target_kind, "durababble.rpc.target_class" => target_class) do
          unary(:deliver_message, Messages::DeliverMessageRequest.new(worker_pool:, target_kind:, target_class:, target_id:, expected_worker_id:))
        end
        true
      end

      #: (worker_pool: String, method: String, args: Object?, ?class_name: String, ?durable_object_id: String, ?workflow_id: String, ?deadline_ms: Integer, ?expected_worker_id: String) -> Object?
      def call_transient_response(worker_pool:, method:, args:, class_name: "", durable_object_id: "", workflow_id: "", deadline_ms: 0, expected_worker_id: "")
        Observability.trace("durababble.rpc.client.call_transient", "durababble.worker.pool" => worker_pool, "durababble.rpc.method" => method, "durababble.workflow.id" => workflow_id, "durababble.object.type" => class_name, "durababble.object.id" => durable_object_id) do
          unary(
            :call_transient,
            Messages::TransientRequest.new(
              worker_pool:,
              class_name:,
              durable_object_id:,
              workflow_id:,
              method:,
              args: Rpc.dump(args, surface: :rpc_argument, context: "CallTransient #{method} args"),
              deadline_ms:,
              expected_worker_id:,
            ),
          )
        end
      end

      #: (worker_pool: String, method: String, args: Object?, ?class_name: String, ?durable_object_id: String, ?workflow_id: String, ?deadline_ms: Integer, ?expected_worker_id: String) -> Object?
      def call_transient(worker_pool:, method:, args:, class_name: "", durable_object_id: "", workflow_id: "", deadline_ms: 0, expected_worker_id: "")
        self.class.decode_transient_response(
          call_transient_response(worker_pool:, method:, args:, class_name:, durable_object_id:, workflow_id:, deadline_ms:, expected_worker_id:),
        )
      rescue Unavailable => e
        raise WorkflowRpc::NodeUnavailable, e.message
      end

      # Opens a streaming-result RPC and returns a `ResultStream`. The gRPC
      # request is not sent until the stream is iterated (`each`/`read`). The
      # configured timeout applies to the full response body, not only to the
      # initial response headers, so an idle or never-ending peer cannot pin the
      # consumer forever.
      #
      # Stream RPCs intentionally do not send `expected_worker_id`. Streams are
      # fenced server-side by lease ownership: workflows verify the lease up
      # front and re-check while emitting, while objects run under
      # `ObjectStreamHost`'s claimed/renewed lease. The consumer observes a
      # hand-off via a terminal `StaleLease`, not a rejected request.
      #: (**Object?) -> ResultStream
      def call_transient_stream(**kwargs)
        worker_pool = kwargs.fetch(:worker_pool) #: as String
        method = kwargs.fetch(:method) #: as String
        args = kwargs.fetch(:args)
        class_name = kwargs.fetch(:class_name, "") #: as String
        durable_object_id = kwargs.fetch(:durable_object_id, "") #: as String
        workflow_id = kwargs.fetch(:workflow_id, "") #: as String
        deadline_ms = kwargs.fetch(:deadline_ms, 0) #: as Integer
        request = Messages::TransientRequest.new(
          worker_pool:,
          class_name:,
          durable_object_id:,
          workflow_id:,
          method:,
          args: Rpc.dump(args, surface: :rpc_argument, context: "CallTransientStream #{method} args"),
          deadline_ms:,
        )
        ResultStream.new { |writer| open_stream(request, writer) }
      end

      # Opens a bidirectional RPC and runs `block` with a `BidiChannel` for the
      # full duplex conversation. Unlike `call_transient_stream`, the request body
      # stays open so the caller can interleave sends and receives; the channel is
      # half-closed when the block returns and the terminal gRPC status is checked
      # after the server finishes. Like streams, bidi RPCs are fenced server-side
      # by lease ownership and observe a hand-off through a terminal `StaleLease`
      # rather than a rejected request, so they do not send `expected_worker_id`.
      #: (**Object?) ?{ (BidiChannel) -> Object? } -> Object?
      def call_bidi(**kwargs, &block)
        raise ArgumentError, "call_bidi requires a block" unless block

        worker_pool = kwargs.fetch(:worker_pool) #: as String
        method = kwargs.fetch(:method) #: as String
        args = kwargs.fetch(:args)
        class_name = kwargs.fetch(:class_name, "") #: as String
        durable_object_id = kwargs.fetch(:durable_object_id, "") #: as String
        workflow_id = kwargs.fetch(:workflow_id, "") #: as String
        deadline_ms = kwargs.fetch(:deadline_ms, 0) #: as Integer
        request = Messages::TransientRequest.new(
          worker_pool:,
          class_name:,
          durable_object_id:,
          workflow_id:,
          method:,
          args: Rpc.dump(args, surface: :rpc_argument, context: "CallBidi #{method} args"),
          deadline_ms:,
        )
        open_bidi(request, &block)
      end

      private

      # Performs one unary gRPC request. Runs inside `Sync` so it is callable
      # both from a plain thread (worker control-plane) and from the ambient
      # reactor (engine/server handler). Injected clients bypass the cache and
      # are owned by the caller.
      #: (Symbol, Object) -> Object?
      def unary(method, request_value)
        with_rpc_errors do
          Sync do |task|
            task.with_timeout(@timeout) do
              client = @injected_client || Rpc.grpc_client_for(@address) #: as untyped
              stub = client.stub(Interface, SERVICE_NAME)
              stub.public_send(method, request_value)
            end
          end
        end
      end

      # Runs on the `ResultStream` producer task. async-grpc/protocol-grpc owns
      # the gRPC request/response framing and decodes `Messages::StreamFrame`
      # messages; this loop only enforces the absolute client deadline and closes
      # the response body when the consumer cancels.
      #: (Messages::TransientRequest, ResultStream::Writer) -> void
      def open_stream(request, writer)
        with_rpc_errors do
          Sync do |task|
            deadline_at = monotonic_now + @timeout.to_f
            response = nil
            body = nil
            begin
              response, body = task.with_timeout(remaining_stream_timeout(deadline_at)) do
                open_grpc_stream(request)
              end
              consume_grpc_stream(response, body, writer, task, deadline_at)
            ensure
              cancel_grpc_stream(response, body)
            end
          end
        end
      rescue Unavailable => e
        raise WorkflowRpc::NodeUnavailable, e.message
      end

      #: (Messages::TransientRequest) -> [Object, Object?]
      def open_grpc_stream(request)
        client = @injected_client || Rpc.grpc_client_for(@address) #: as untyped
        service = Interface.new(SERVICE_NAME)
        request_body = Protocol::GRPC::Body::WritableBody.new(message_class: Messages::TransientRequest)
        request_body.write(request)
        request_body.close_write
        headers = Protocol::GRPC::Methods.build_headers(
          metadata: {},
          timeout: @timeout,
          content_type: "application/grpc+proto",
        )
        response = client.call(Protocol::HTTP::Request["POST", service.path(:CallTransientStream), headers, request_body])
        response = response #: as untyped
        response_body = Protocol::GRPC::Body::ReadableBody.wrap(
          response,
          message_class: Messages::StreamFrame,
          encoding: response.headers["grpc-encoding"],
        )
        check_grpc_status!(response) unless response_body
        [response, response_body]
      end

      #: (Object?, Object?) -> void
      def cancel_grpc_stream(response, body)
        body = body #: as untyped
        body&.close
        response = response #: as untyped
        stream = response&.respond_to?(:stream) ? response.stream : nil
        stream&.send_reset_stream(Protocol::HTTP2::Error::CANCEL) unless stream&.closed?
        response&.close
      rescue StandardError => e
        raise if e.is_a?(Protocol::HTTP2::Error)

        nil
      end

      #: (Object, Object?, ResultStream::Writer, Object, Float) -> void
      def consume_grpc_stream(response, body, writer, task, deadline_at)
        return unless body

        loop do
          break if writer.cancelled?

          frame = read_stream_frame(body, task, deadline_at)
          next if frame == :timeout
          break unless frame

          deliver_frame(frame, writer)
        end

        check_grpc_status!(response) unless writer.cancelled?
      end

      #: (Object, Object, Float) -> (Messages::StreamFrame | Symbol)?
      def read_stream_frame(body, task, deadline_at)
        body = body #: as untyped
        task = task #: as untyped
        remaining = remaining_stream_timeout(deadline_at)
        deadline_limited = remaining <= STREAM_POLL_TIMEOUT
        read_timeout = deadline_limited ? remaining : STREAM_POLL_TIMEOUT

        begin
          task.with_timeout(read_timeout) { body.read }
        rescue Async::TimeoutError
          raise if deadline_limited

          :timeout
        end
      end

      #: (Object?, ResultStream::Writer) -> void
      def deliver_frame(frame, writer)
        frame = frame #: as Messages::StreamFrame
        if frame.error?
          error = frame.error #: as untyped
          raise Rpc.build_remote_error(error.klass.to_s, error.message.to_s)
        end

        writer.emit(frame.value)
      end

      # Runs on the calling reactor for the lifetime of the bidi conversation.
      # async-grpc/protocol-grpc owns the gRPC duplex framing and decodes
      # `Messages::BidiFrame`s; this method opens the stream, hands a `BidiChannel`
      # to the caller's block, then half-closes, drains any trailing server frames
      # (so a terminal `:error` surfaces), and verifies the final status.
      #: (Messages::TransientRequest) { (BidiChannel) -> Object? } -> Object?
      def open_bidi(request, &block)
        with_rpc_errors do
          Sync do |task|
            response = nil
            response_body = nil
            begin
              request_body, response, response_body = task.with_timeout(@timeout) do
                open_grpc_bidi(request)
              end
              run_bidi_block(request_body, response, response_body, &block)
            ensure
              cancel_grpc_stream(response, response_body)
            end
          end
        end
      rescue Unavailable => e
        raise WorkflowRpc::NodeUnavailable, e.message
      end

      # Sends the request headers plus the `:open` frame (carrying the dumped
      # `TransientRequest`) but deliberately leaves the request body open so the
      # `BidiChannel` can keep sending. Returns the open request body alongside the
      # response and its readable body.
      #: (Messages::TransientRequest) -> [Object, Object, Object?]
      def open_grpc_bidi(request)
        client = @injected_client || Rpc.grpc_client_for(@address) #: as untyped
        service = Interface.new(SERVICE_NAME)
        request_body = Protocol::GRPC::Body::WritableBody.new(message_class: Messages::BidiFrame)
        request_body.write(Messages::BidiFrame.new(kind: :open, request:))
        # No `grpc-timeout` deadline: the client owns the bidi deadline locally
        # (`recv_timeout` on its `BidiChannel`). Propagating `@timeout` as a
        # server deadline would both cap legitimately long-lived conversations
        # and race the client's idle timeout — the server's expiry frame would
        # surface as a generic `RemoteError` instead of `NodeUnavailable`.
        headers = Protocol::GRPC::Methods.build_headers(
          metadata: {},
          content_type: "application/grpc+proto",
        )
        response = client.call(Protocol::HTTP::Request["POST", service.path(:CallBidi), headers, request_body])
        response = response #: as untyped
        response_body = Protocol::GRPC::Body::ReadableBody.wrap(
          response,
          message_class: Messages::BidiFrame,
          encoding: response.headers["grpc-encoding"],
        )
        check_grpc_status!(response) unless response_body
        [request_body, response, response_body]
      end

      # Returns the caller block's value (after a clean drain + status check) so
      # `ref.chat { |ch| ...; result }` resolves to `result`, matching a plain
      # method call. A handler error surfaces from `drain_bidi`/`check_grpc_status!`
      # instead, so the value is only returned on a fully clean conversation.
      #: (Object, Object, Object?) { (BidiChannel) -> Object? } -> Object?
      def run_bidi_block(request_body, response, response_body, &block)
        raise Unavailable, "bidi stream produced no response body" unless response_body

        channel = BidiChannel.new(send_port: request_body, recv_port: response_body, recv_timeout: @timeout)
        result = nil
        begin
          result = block.call(channel)
        ensure
          channel.close_send
        end
        drain_bidi(channel)
        check_grpc_status!(response)
        result
      end

      # After the caller's block returns, consume any frames the server still has
      # queued. Discards trailing values the caller chose not to read, but re-raises
      # a terminal `:error` frame (e.g. a server-side `StaleLease`).
      #: (BidiChannel) -> void
      def drain_bidi(channel)
        channel.each { |_value| nil }
      end

      #: (Float) -> Float
      def remaining_stream_timeout(deadline_at)
        remaining = deadline_at - monotonic_now
        raise Async::TimeoutError, "execution expired" unless remaining.positive?

        remaining
      end

      #: () -> Float
      def monotonic_now
        Process.clock_gettime(Process::CLOCK_MONOTONIC).to_f
      end

      #: (Object) -> void
      def check_grpc_status!(response)
        response = response #: as untyped
        status = Protocol::GRPC::Metadata.extract_status(response.headers)
        return if status == Protocol::GRPC::Status::OK

        message = Protocol::GRPC::Metadata.extract_message(response.headers)
        raise Protocol::GRPC::Error.for(status, message)
      end

      #: () { () -> Object? } -> Object?
      def with_rpc_errors(&block)
        block.call
      rescue Unauthenticated, Unavailable, Error
        raise
      rescue Async::TimeoutError, Errno::ECONNREFUSED, Errno::ECONNRESET, Errno::EPIPE, Errno::ETIMEDOUT, Errno::EHOSTUNREACH, SocketError, IOError => e
        raise Unavailable, e.message
      rescue Protocol::GRPC::Unauthenticated => e
        raise Unauthenticated, grpc_error_message(e, "durababble RPC peer is not authorized")
      rescue Protocol::GRPC::Unavailable, Protocol::GRPC::DeadlineExceeded, Protocol::GRPC::Cancelled => e
        raise Unavailable, grpc_error_message(e, "durababble RPC node is unavailable")
      rescue Protocol::GRPC::Internal => e
        raise Error, grpc_error_message(e, "durababble RPC handler raised on the peer")
      rescue Protocol::GRPC::Error => e
        raise Error, grpc_error_message(e, "durababble RPC failed with gRPC status #{e.status_code}")
      rescue StandardError => e
        raise Unavailable, e.message if e.is_a?(Protocol::HTTP2::Error)

        raise
      end

      #: (Exception, String) -> String
      def grpc_error_message(error, default)
        cause = error.cause
        message = cause&.message.to_s
        message = error.message.to_s if message.empty? || message == cause.class.name.to_s
        message.empty? ? default : message
      end
    end

    class WorkflowClient
      #: (address: String, ?worker_pool: String, ?timeout: Numeric) -> void
      def initialize(address:, worker_pool: "default", timeout: DEFAULT_TIMEOUT)
        @client = Client.new(address:, timeout:)
        @worker_pool = worker_pool
      end

      #: (String, Hash[String, Object?]) -> Object?
      def request(command, payload)
        raise WorkflowRpc::UnknownCommand, command unless command == "workflow_rpc"

        @client.call_transient(
          worker_pool: @worker_pool,
          workflow_id: payload.fetch("workflow_id"),
          method: payload.fetch("command"),
          args: payload.fetch("payload", {}),
          expected_worker_id: payload.fetch("expected_worker_id"),
        )
      end
    end

    class Server
      #: String?
      attr_reader :node_id
      #: String
      attr_reader :host
      #: Integer?
      attr_reader :port

      # `identity_id:` seeds the generated `node_id` (`<id>@<address>`) so a worker
      # keeps a stable identity across address reuse (see #68/#69).
      #: (node_id: String?, store: Store, ?worker_pool: String, ?workflow_handlers: Hash[String, Object], ?transient_handler: (Proc | Method | DurableObjectTransientHandler)?, ?stream_handler: (Proc | Method)?, ?bidi_handler: (Proc | Method)?, ?node_directory: NodeDirectory, ?host: String, ?port: Integer, ?authorize: (Proc | Method)?, ?awaken_batch: (Proc | Method)?, ?evict_lease: (Proc | Method)?, ?deliver_message: (Proc | Method)?, ?verify_deliver_message_owner: bool, ?identity_id: String?) -> void
      def initialize(
        node_id:,
        store:,
        worker_pool: "default",
        workflow_handlers: {},
        transient_handler: nil,
        stream_handler: nil,
        bidi_handler: nil,
        node_directory: NodeDirectory.new,
        host: "127.0.0.1",
        port: 50_051,
        authorize: nil,
        awaken_batch: nil,
        evict_lease: nil,
        deliver_message: nil,
        verify_deliver_message_owner: true,
        identity_id: nil
      )
        @node_id = node_id
        @store = store
        @worker_pool = worker_pool
        @workflow_handlers = workflow_handlers
        @transient_handler = transient_handler
        @stream_handler = stream_handler
        @bidi_handler = bidi_handler
        @node_directory = node_directory
        @host = host
        @requested_port = port
        @authorize = authorize
        @awaken_batch = awaken_batch
        @evict_lease = evict_lease
        @deliver_message = deliver_message
        @verify_deliver_message_owner = verify_deliver_message_owner
        @identity_id = identity_id
        @reactor = nil
      end

      class ReactorCallback
        #: () { () -> Object? } -> void
        def initialize(&block)
          @block = block #: Proc?
        end

        #: () -> bool
        def alive?
          !@block.nil?
        end

        #: () -> Object?
        def transfer
          block = @block
          @block = nil
          block&.call #: as Object?
        end
      end
      private_constant :ReactorCallback

      #: () -> Server
      def start
        start_async(parent: current_async_task!("Durababble::Rpc::Server#start"))
      end

      #: (?parent: Object) -> Server
      def start_async(parent: nil)
        parent ||= current_async_task!("Durababble::Rpc::Server#start_async")
        return self if @task

        async_parent = parent #: as untyped
        server = build_http_server
        @task = async_parent.async(transient: true, finished: false) { server.run.wait }
        @reactor = @task.reactor
        self
      end

      #: () -> void
      def stop
        task = @task
        reactor = @reactor || task&.reactor
        bound = @bound #: as untyped

        @task = nil
        @reactor = nil
        @bound = nil
        @port = nil

        stop_task(task, reactor, bound)
      end

      #: () -> String
      def address
        "#{host}:#{@port || @requested_port}"
      end

      private

      #: (String) -> Object
      def current_async_task!(operation)
        Async::Task.current || raise(RuntimeError)
      rescue RuntimeError
        raise ConfigurationError, "#{operation} must be called from inside a running Async reactor; pass parent: from your application's Async supervisor"
      end

      #: (Object?, Object?, Object?) -> void
      def stop_task(task, reactor, bound)
        bound = bound #: as untyped
        unless task
          bound&.close
          return
        end

        task = task #: as untyped
        reactor = reactor #: as untyped
        if reactor && Fiber.scheduler.equal?(reactor)
          task.stop
          bound&.close
        elsif reactor&.respond_to?(:unblock)
          reactor.unblock(nil, ReactorCallback.new do
            task.stop
          ensure
            bound&.close
          end)
        else
          task.stop
          bound&.close
        end
      end

      #: () -> Async::HTTP::Server
      def build_http_server
        http_endpoint = Async::HTTP::Endpoint.parse("http://#{@host}:#{@requested_port}", protocol: Async::HTTP::Protocol::HTTP2)
        @bound = http_endpoint.bound
        @port = @bound.sockets.first.local_address.ip_port
        @node_id ||= WorkerIdentity.generate(address:, id: @identity_id)
        dispatcher = Async::GRPC::Dispatcher.new(Protocol::HTTP::Middleware::NotFound)
        dispatcher.register(build_grpc_service)
        Async::HTTP::Server.new(dispatcher, @bound, protocol: http_endpoint.protocol, scheme: http_endpoint.scheme)
      end

      #: () -> RpcService
      def build_grpc_service
        RpcService.new(build_service)
      end

      #: () -> Service
      def build_service
        node_id = @node_id #: as String
        Service.new(
          node_id:,
          store: @store,
          worker_pool: @worker_pool,
          workflow_handlers: @workflow_handlers,
          transient_handler: @transient_handler,
          stream_handler: @stream_handler,
          bidi_handler: @bidi_handler,
          node_directory: @node_directory,
          authorize: @authorize,
          awaken_batch: @awaken_batch,
          evict_lease: @evict_lease,
          deliver_message: @deliver_message,
          verify_deliver_message_owner: @verify_deliver_message_owner,
        )
      end
    end

    class RpcService < Async::GRPC::Service
      #: (Service) -> void
      def initialize(service)
        super(Interface, SERVICE_NAME)
        @service = service
      end

      #: (Object, Object, Object) -> void
      def awaken_batch(input, output, call)
        dispatch(:awaken_batch, input, output, call)
      end

      #: (Object, Object, Object) -> void
      def evict_lease(input, output, call)
        dispatch(:evict_lease, input, output, call)
      end

      #: (Object, Object, Object) -> void
      def deliver_message(input, output, call)
        dispatch(:deliver_message, input, output, call)
      end

      #: (Object, Object, Object) -> void
      def call_transient(input, output, call)
        dispatch(:call_transient, input, output, call)
      end

      #: (Object, Object, Object) -> void
      def call_transient_stream(input, output, call)
        rpc_input = input #: as untyped
        @service.call_transient_stream(rpc_input.read, output, call)
      rescue Unauthenticated => e
        assign_status(call, Protocol::GRPC::Status::UNAUTHENTICATED, e)
      rescue StandardError => e
        assign_status(call, Protocol::GRPC::Status::INTERNAL, e)
      end

      # Bidi is request-streaming, so `input` is the readable body of incoming
      # client frames (not a single decoded request); the service reads the
      # leading `:open` frame itself and keeps reading the rest as the
      # conversation. Auth/transport failures are surfaced as gRPC trailer
      # statuses, mirroring `call_transient_stream`.
      #: (Object, Object, Object) -> void
      def call_bidi(input, output, call)
        @service.call_bidi(input, output, call)
      rescue Unauthenticated => e
        assign_status(call, Protocol::GRPC::Status::UNAUTHENTICATED, e)
      rescue StandardError => e
        assign_status(call, Protocol::GRPC::Status::INTERNAL, e)
      end

      private

      #: (Symbol, Object, Object, Object) -> void
      def dispatch(method, input, output, call)
        rpc_input = input #: as untyped
        rpc_output = output #: as untyped
        rpc_output.write(@service.public_send(method, rpc_input.read, call))
      rescue Unauthenticated => e
        raise Protocol::GRPC::Unauthenticated, e.message
      rescue Async::TimeoutError => e
        raise_deadline_timeout_or_internal!(e, call)
      rescue StandardError => e
        raise Protocol::GRPC::Internal, e.message
      end

      #: (Async::TimeoutError, Object) -> bot
      def raise_deadline_timeout_or_internal!(error, call)
        raise error if Rpc.deadline_exceeded?(call)

        raise Protocol::GRPC::Internal, error.message
      end

      #: (Object, Integer, StandardError) -> void
      def assign_status(call, status, error)
        call = call #: as untyped
        Protocol::GRPC::Metadata.assign_status!(call.response.headers, status:, message: error.message, error:)
      end
    end

    class Service
      #: (node_id: String, store: Store, worker_pool: String, workflow_handlers: Hash[String, Object], transient_handler: (Proc | Method | DurableObjectTransientHandler)?, node_directory: NodeDirectory, authorize: (Proc | Method)?, awaken_batch: (Proc | Method)?, evict_lease: (Proc | Method)?, deliver_message: (Proc | Method)?, ?stream_handler: (Proc | Method)?, ?bidi_handler: (Proc | Method)?, ?verify_deliver_message_owner: bool) -> void
      def initialize(
        node_id:,
        store:,
        worker_pool:,
        workflow_handlers:,
        transient_handler:,
        node_directory:,
        authorize:,
        awaken_batch:,
        evict_lease:,
        deliver_message:,
        stream_handler: nil,
        bidi_handler: nil,
        verify_deliver_message_owner: true
      )
        @node_id = node_id
        @store = store
        @worker_pool = worker_pool
        @workflow_handlers = workflow_handlers
        @transient_handler = transient_handler
        @stream_handler = stream_handler
        @bidi_handler = bidi_handler
        @node_directory = node_directory
        @authorize = authorize
        @awaken_batch = awaken_batch
        @evict_lease = evict_lease
        @deliver_message = deliver_message
        @verify_deliver_message_owner = verify_deliver_message_owner
      end

      #: (Messages::AwakenBatchRequest, Object) -> Messages::AwakenBatchResponse
      def awaken_batch(request, call)
        Observability.trace("durababble.rpc.server.awaken_batch", "durababble.worker.pool" => request.worker_pool, "durababble.worker.id" => @node_id) do
          authorize!(call)
          @awaken_batch&.call(worker_pool: request.worker_pool, workflow_ids: request.workflow_ids.to_a)
          Messages::AwakenBatchResponse.new
        end
      end

      #: (Messages::EvictLeaseRequest, Object) -> Messages::EvictLeaseResponse
      def evict_lease(request, call)
        Observability.trace("durababble.rpc.server.evict_lease", "durababble.worker.pool" => request.worker_pool, "durababble.worker.id" => @node_id, "durababble.rpc.target_kind" => request.target_kind, "durababble.rpc.target_class" => request.target_class) do
          authorize!(call)
          return Messages::EvictLeaseResponse.new if expected_worker_mismatch?(request)

          @evict_lease&.call(
            worker_pool: request.worker_pool,
            target_kind: request.target_kind,
            target_class: request.target_class,
            target_id: request.target_id,
          )
          Messages::EvictLeaseResponse.new
        end
      end

      #: (Messages::DeliverMessageRequest, Object) -> Messages::DeliverMessageResponse
      def deliver_message(request, call)
        Observability.trace("durababble.rpc.server.deliver_message", "durababble.worker.pool" => request.worker_pool, "durababble.worker.id" => @node_id, "durababble.rpc.target_kind" => request.target_kind, "durababble.rpc.target_class" => request.target_class) do
          authorize!(call)
          unless expected_worker_mismatch?(request) || (@verify_deliver_message_owner && stale_workflow_message?(request))
            @deliver_message&.call(
              worker_pool: request.worker_pool,
              target_kind: request.target_kind,
              target_class: request.target_class,
              target_id: request.target_id,
            )
          end
          Messages::DeliverMessageResponse.new
        end
      end

      #: (Messages::TransientRequest, Object) -> Messages::TransientResponse
      def call_transient(request, call)
        Observability.trace("durababble.rpc.server.call_transient", "durababble.worker.pool" => request.worker_pool, "durababble.worker.id" => @node_id, "durababble.rpc.method" => request["method"], "durababble.workflow.id" => request.workflow_id, "durababble.object.type" => request.class_name, "durababble.object.id" => request.durable_object_id) do
          authorize!(call)
          result = if request.workflow_id.empty?
            call_custom_transient(request)
          else
            call_workflow_transient(request)
          end
          Messages::TransientResponse.new(ok: Rpc.dump(result))
        end
      rescue WorkflowRpc::NoActiveLease
        Messages::TransientResponse.new(not_running: true)
      rescue WorkflowRpc::StaleLease => e
        moved_response(request) || remote_error_response(e)
      rescue Unauthenticated
        # Let the wire-level unauthenticated status stand. Without this re-raise the catch-all
        # `rescue StandardError` below would convert authorization failures
        # into a 200 with an `err` frame, defeating the status-code contract
        # that `RpcService` translates `Unauthenticated` into gRPC unauthenticated.
        raise
      rescue Async::TimeoutError => e
        raise if Rpc.deadline_exceeded?(call)

        observe_transient_error(request, e)
        remote_error_response(e)
      rescue StandardError => e
        timeout_error = Rpc.timeout_error_cause(e)
        raise timeout_error if timeout_error && Rpc.deadline_exceeded?(call)

        observe_transient_error(request, e)
        remote_error_response(e)
      end

      #: (Messages::TransientRequest, Object, Object) -> void
      def call_transient_stream(request, output, call)
        Observability.trace("durababble.rpc.server.call_transient_stream", "durababble.worker.pool" => request.worker_pool, "durababble.worker.id" => @node_id, "durababble.rpc.method" => request["method"], "durababble.workflow.id" => request.workflow_id, "durababble.object.type" => request.class_name, "durababble.object.id" => request.durable_object_id) do
          authorize!(call)
          raise WorkflowRpc::UnknownCommand, "no streaming RPC handler registered" unless @stream_handler

          args = load_request_args(request, context: "CallTransientStream #{request["method"]} args")
          writer = StreamWriter.new(output)
          begin
            @stream_handler.call(request:, args:, writer:)
          ensure
            writer.close
          end
        end
      rescue Unauthenticated
        raise
      rescue StandardError => e
        observe_transient_error(request, e)
        write_stream_error(output, e)
      end

      # Server end of a `CallBidi`. `input` is the readable body of client frames;
      # the leading `:open` frame carries the dumped request, after which a
      # `BidiChannel` over (output, input) drives the duplex conversation. The
      # handler half-closes on exit so the client observes EOF; any raised error
      # becomes a terminal `:error` frame the client re-raises.
      #: (Object, Object, Object) -> void
      def call_bidi(input, output, call)
        request = nil
        request = read_open_frame(input)
        Observability.trace("durababble.rpc.server.call_bidi", "durababble.worker.pool" => request.worker_pool, "durababble.worker.id" => @node_id, "durababble.rpc.method" => request["method"], "durababble.workflow.id" => request.workflow_id, "durababble.object.type" => request.class_name, "durababble.object.id" => request.durable_object_id) do
          authorize!(call)
          raise WorkflowRpc::UnknownCommand, "no bidi RPC handler registered" unless @bidi_handler

          args = load_request_args(request, context: "CallBidi #{request["method"]} args")
          channel = BidiChannel.new(send_port: output, recv_port: input)
          @bidi_handler.call(request:, args:, channel:)
          # Half-close only on the success path. `close_send` actually closes the
          # output body (unlike `StreamWriter#close`, which is a soft flag), so
          # closing it in an ensure would shut the body before the rescue could
          # emit the terminal `:error` frame — the client would then observe a
          # clean EOF and never re-raise the handler's error. On the error path we
          # leave the body open for `write_bidi_error`; the dispatcher closes it
          # afterward when it writes the trailer.
          channel.close_send
        end
      rescue Unauthenticated
        raise
      rescue StandardError => e
        observe_transient_error(request, e) if request
        write_bidi_error(output, e)
      end

      private

      # The remote caller learns about the failure through remote_error_response,
      # but the serving node would otherwise have no local trace of an unexpected
      # error it absorbed. Count it and log it so node-side operators can see it.
      #: (Messages::TransientRequest, StandardError) -> void
      def observe_transient_error(request, error)
        request = request #: as untyped
        method = request["method"]
        Observability.count(
          "durababble.rpc.server.errors",
          "durababble.worker.id" => @node_id,
          "durababble.rpc.method" => method,
          "durababble.workflow.id" => request.workflow_id,
          "error.type" => error.class.name,
        )
        Durababble.logger&.warn(
          "Durababble RPC server #{@node_id} returning remote error for #{method}: " \
            "#{error.class}: #{error.message}",
        )
      end

      #: (Object) -> void
      def authorize!(call)
        return unless @authorize
        return if @authorize.call(call)

        raise Unauthenticated, "durababble RPC peer is not authorized"
      end

      #: (Messages::TransientRequest) -> Object?
      def call_workflow_transient(request)
        expected_worker_id = request.expected_worker_id.to_s.empty? ? @node_id : request.expected_worker_id
        payload = {
          "workflow_id" => request.workflow_id,
          "expected_worker_id" => expected_worker_id,
          "command" => request["method"],
          "payload" => load_request_args(request, context: "CallTransient #{request["method"]} args") || {},
        }
        WorkflowRpc.with_store(@store) do |store|
          WorkflowRpc::Handler.new(
            store:,
            node_id: @node_id,
            handlers: @workflow_handlers,
          ).call(payload)
        end
      end

      #: (Messages::TransientRequest) -> Object?
      def call_custom_transient(request)
        unless @transient_handler
          raise WorkflowRpc::UnknownCommand, "unknown transient RPC method #{request["method"]}"
        end

        @transient_handler.call(request:, args: load_request_args(request, context: "CallTransient #{request["method"]} args"))
      end

      # Inbound counterpart to the client's `Rpc.dump(..., surface: :rpc_argument)`:
      # re-checks the byte limit on the receiving node before deserializing, so a
      # peer that skipped the client-side guard still can't push an oversized
      # payload through. A raised `PayloadTooLarge` is turned into an `err` frame
      # by `call_transient`'s rescue (see #71).
      #: (Messages::TransientRequest, context: String) -> Object?
      def load_request_args(request, context:)
        bytes = request.args.to_s
        Durababble.enforce_payload_limit!(surface: :rpc_argument, bytesize: bytes.bytesize, context:)
        Rpc.load(request.args)
      end

      #: (Object, StandardError) -> void
      def write_stream_error(output, error)
        output = output #: as untyped
        return if output.respond_to?(:closed?) && output.closed?

        output.write(
          Messages::StreamFrame.new(
            kind: :error,
            error: Messages::RemoteError.new(
              klass: error.class.name.to_s,
              message: error.message.to_s,
              backtrace: error.backtrace || [],
            ),
          ),
        )
      rescue Protocol::HTTP::Body::Writable::Closed, IOError
        nil
      end

      # Reads and validates the leading `:open` frame of a bidi conversation,
      # returning the carried `TransientRequest`. A missing/closed stream or a
      # non-open first frame is a protocol violation surfaced as `UnknownCommand`.
      #: (Object) -> Messages::TransientRequest
      def read_open_frame(input)
        input = input #: as untyped
        frame = input.read
        raise WorkflowRpc::UnknownCommand, "bidi stream closed before sending an open frame" if frame.nil?

        frame = frame #: as Messages::BidiFrame
        raise WorkflowRpc::UnknownCommand, "expected a bidi open frame, got #{frame.kind}" unless frame.open?

        request = frame.request
        raise WorkflowRpc::UnknownCommand, "bidi open frame did not carry a request" if request.nil?

        request #: as Messages::TransientRequest
      end

      #: (Object, StandardError) -> void
      def write_bidi_error(output, error)
        output = output #: as untyped
        return if output.respond_to?(:closed?) && output.closed?

        output.write(
          Messages::BidiFrame.new(
            kind: :error,
            error: Messages::RemoteError.new(
              klass: error.class.name.to_s,
              message: error.message.to_s,
              backtrace: error.backtrace || [],
            ),
          ),
        )
      rescue Protocol::HTTP::Body::Writable::Closed, IOError
        nil
      end

      #: (Messages::DeliverMessageRequest) -> bool
      def stale_workflow_message?(request)
        return false unless request.target_kind == "workflow"

        lease = @store.current_workflow_lease(request.target_id, worker_pool: request.worker_pool)
        !lease || lease.fetch("worker_id") != @node_id
      end

      # Fences recycled worker addresses (see #68/#69): when the caller named the
      # worker it expected to reach and this node is not that worker, the message
      # was routed to a reused address and must be ignored. Both
      # `Messages::EvictLeaseRequest` and `Messages::DeliverMessageRequest` are
      # `Messages::TargetRequest` subclasses and share the `expected_worker_id`
      # field, so the helper takes the common base.
      #: (Messages::TargetRequest) -> bool
      def expected_worker_mismatch?(request)
        expected_worker_id = request.expected_worker_id.to_s
        !expected_worker_id.empty? && expected_worker_id != @node_id
      end

      #: (Messages::TransientRequest) -> Messages::TransientResponse?
      def moved_response(request)
        lease = if workflow_id(request).empty?
          @store.current_object_lease(request.class_name, durable_object_id(request))
        else
          @store.current_workflow_lease(workflow_id(request), worker_pool: request.worker_pool)
        end
        return unless lease

        new_node_id = lease.fetch("worker_id").to_s
        return if new_node_id == @node_id

        Messages::TransientResponse.new(
          moved: Messages::LeaseMoved.new(
            new_node_id:,
            new_rpc_address: @node_directory.rpc_address_for(new_node_id).to_s,
          ),
        )
      end

      #: (untyped) -> String
      def workflow_id(request)
        request.workflow_id.to_s
      end

      #: (untyped) -> String
      def durable_object_id(request)
        request.respond_to?(:durable_object_id) ? request.durable_object_id.to_s : request["object_id"].to_s
      end

      #: (StandardError) -> Messages::TransientResponse
      def remote_error_response(error)
        Messages::TransientResponse.new(
          err: Messages::RemoteError.new(
            klass: error.class.name.to_s,
            message: error.message,
            backtrace: error.backtrace || [],
          ),
        )
      end
    end
  end
end
