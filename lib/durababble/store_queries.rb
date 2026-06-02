# typed: true
# frozen_string_literal: true

module Durababble
  module StoreQueries
    Query = Struct.new(:id, :backend, :description, :builder, keyword_init: true)

    QUERIES = {}
    POSTGRES_WORKFLOW_CLAIM_EXPRESSION = <<~SQL.chomp.freeze
      CASE
        WHEN status IN ('pending', 'canceling') THEN COALESCE(next_run_at, created_at)
        WHEN status = 'waiting' AND next_run_at IS NOT NULL THEN next_run_at
        WHEN status = 'failed' AND next_run_at IS NOT NULL THEN next_run_at
        WHEN status = 'running' AND locked_until IS NOT NULL THEN locked_until
        ELSE NULL
      END
    SQL
    POSTGRES_TARGET_ACTIVATION_CLAIM_EXPRESSION = <<~SQL.chomp.freeze
      CASE
        WHEN status = 'pending' THEN ready_at
        WHEN status = 'running' AND locked_until IS NOT NULL THEN locked_until
        ELSE NULL
      END
    SQL
    POSTGRES_OUTBOX_CLAIM_EXPRESSION = <<~SQL.chomp.freeze
      CASE
        WHEN status = 'pending' THEN created_at
        WHEN status = 'processing' AND locked_until IS NOT NULL THEN locked_until
        ELSE NULL
      END
    SQL

    class << self
      #: (untyped, backend: untyped, ?description: String?) { (untyped) -> untyped } -> void
      def define(id, backend:, description: nil, &builder)
        query_id = id.to_sym
        raise ArgumentError, "duplicate store query id: #{query_id}" if QUERIES.key?(query_id)

        QUERIES[query_id] = Query.new(
          id: query_id,
          backend: backend.to_sym,
          description: description || inferred_description(query_id),
          builder:,
        )
      end

      #: (untyped, untyped, ?untyped) -> String
      def sql(id, store, locals = {})
        query = QUERIES.fetch(id.to_sym)
        query.builder.call(store, **locals)
      end

      #: (untyped) -> untyped
      def query_ids(backend)
        QUERIES.values.select { |query| query.backend == backend.to_sym }.map(&:id).sort
      end

      #: (untyped) -> bool
      def defined?(id)
        QUERIES.key?(id.to_sym)
      end

      #: (untyped) -> String
      def description_for(id)
        QUERIES.fetch(id.to_sym).description
      end

      #: () -> untyped
      def hot_query_coverage
        HOT_QUERY_COVERAGE
      end

      private

      #: (untyped, untyped) -> untyped
      def table(store, name)
        store.send(:table, name)
      end

      #: (untyped, untyped, untyped) -> untyped
      def index_name(store, table_name, suffix)
        store.send(:index_name, table_name, suffix)
      end

      #: (Symbol) -> String
      def inferred_description(id)
        suffix = id.to_s.sub(/\A(?:pg|mysql|sqlite)_/, "")
        "Run the #{suffix.tr("_", " ")} store query."
      end
    end

    HOT_QUERY_COVERAGE = {
      "workflow queue claim" => {
        methods: ["Store.claim_runnable_workflow", "PostgresStore.claim_runnable_workflow", "MysqlStore.claim_runnable_workflow"],
        indexes: ["workflows_claim_idx"],
        assertions: ["no sequential/full table scan", "allowed queue indexes", "LIMIT 1 probes", "FOR UPDATE SKIP LOCKED"],
        benchmarks: ["claim_runnable_workflows", "large_table_claim_scan"],
      },
      "workflow lease lifecycle" => {
        methods: ["Store.claim_workflow", "Store.heartbeat", "Store.release_worker_leases!", "Store.steal_expired_leases!"],
        # release_worker_leases! and steal_expired_leases! also release/reclaim
        # durable object leases; the lifecycle coverage lists those real
        # durable_objects indexes alongside the workflow lease indexes.
        indexes: ["workflows_pkey", "workflows_expired_lease_idx", "workflows_worker_lease_idx", "durable_objects_expired_lease_idx", "durable_objects_worker_lease_idx", "inbox_expired_lease_idx", "inbox_worker_lease_idx", "target_activations_worker_lease_idx"],
        assertions: ["primary-key lease updates", "expired lease index", "worker release index"],
        benchmarks: ["lease_heartbeat", "lease_conflict_check", "expired_workflow_lease_recovery"],
      },
      "timer wake claims" => {
        methods: ["Store.record_wait", "Store.claim_runnable_workflow", "Store.complete_object_wakeups"],
        indexes: ["workflows_claim_idx", "object_wakeups_due_idx"],
        assertions: ["workflow claim index covers waiting timers", "object wake batches remain bounded"],
        benchmarks: ["claim_runnable_workflows", "bulk_due_timer_wake_parallel"],
      },
      "step attempt counts" => {
        methods: ["WorkflowStepRunner.attempt_number_for", "Store.step_attempt_count_for"],
        indexes: ["step_attempts_workflow_position_status_started_idx"],
        assertions: ["attempt count remains index-backed"],
        benchmarks: ["step_attempt_number_lookup"],
      },
      "outbox delivery" => {
        methods: ["Store.enqueue_outbox", "Store.claim_outbox", "Store.ack_outbox", "Store.release_worker_leases!"],
        indexes: ["outbox_key_key", "outbox_claim_idx", "outbox_worker_lease_idx"],
        assertions: ["unique key lookup", "unified claim index", "worker release index"],
        benchmarks: ["outbox_claim_ack", "outbox_expired_reclaim"],
      },
      "durable object mailbox" => {
        methods: ["Store.object_state", "Store.save_object_state", "Store.enqueue_inbox_message", "Store.claim_object_command", "Store.complete_object_command"],
        indexes: ["durable_objects_pkey", "inbox_pkey", "inbox_target_status_sequence_idx", "inbox_idempotency_hash_idx", "target_activations_pkey", "target_activations_claim_idx"],
        assertions: ["object primary-key lookup", "mailbox primary-key claim", "target-sequence and activation claim indexes"],
        benchmarks: ["durable_object_command_claim"],
      },
    }.freeze

    # Colocation folds into the single claim round-trip with no extra statement:
    #   * the candidate filter skips any colocated child whose owner object is
    #     actively held by another worker (the OR short-circuits to a no-op for
    #     the common colocated_owner_object_type IS NULL row, so non-colocated
    #     claims pay nothing);
    #   * the data-modifying own CTE acquires/renews the owner object's own lease
    #     for a colocated candidate under the same co-tenancy condition as every
    #     other lease acquire, serializing concurrent same-owner claims on the
    #     owner row;
    #   * the final UPDATE only lands when the candidate is non-colocated or the
    #     owner acquire succeeded, so losing the owner race claims nothing and the
    #     child stays put for whoever holds the owner.
    define(:pg_claim_runnable_workflow, backend: :postgres, description: "Probe the unified workflow queue for one runnable candidate in this worker pool.") do |store, name_filter:|
      workflows = table(store, "workflows")
      objects = table(store, "durable_objects")
      <<~SQL.chomp
        WITH candidate AS (
          SELECT id, status AS claimed_status, next_run_at AS claimed_next_run_at,
                 colocated_owner_object_type, colocated_owner_object_id FROM #{workflows}
          WHERE worker_pool = $1
            AND (#{POSTGRES_WORKFLOW_CLAIM_EXPRESSION}) <= now()
            AND (
              colocated_owner_object_type IS NULL
              OR NOT EXISTS (
                SELECT 1 FROM #{objects} o
                WHERE o.object_type = #{workflows}.colocated_owner_object_type
                  AND o.object_id = #{workflows}.colocated_owner_object_id
                  AND o.locked_by IS NOT NULL AND o.locked_by <> $2 AND o.locked_until >= now()
              )
            )
            #{name_filter}
          ORDER BY (#{POSTGRES_WORKFLOW_CLAIM_EXPRESSION}), created_at
          LIMIT 1
          FOR UPDATE SKIP LOCKED
        ),
        own AS (
          UPDATE #{objects} o
          SET locked_by = $2, locked_until = now() + ($3::bigint * interval '1 microsecond'), updated_at = now()
          FROM candidate
          WHERE o.object_type = candidate.colocated_owner_object_type
            AND o.object_id = candidate.colocated_owner_object_id
            AND (o.locked_by IS NULL OR o.locked_until < now() OR o.locked_by = $2)
          RETURNING o.object_type
        )
        UPDATE #{workflows} AS workflows
        SET status = 'running', locked_by = $2, locked_until = now() + ($3::bigint * interval '1 microsecond'), next_run_at = NULL, updated_at = now()
        FROM candidate
        WHERE workflows.id = candidate.id AND workflows.worker_pool = $1
          AND (candidate.colocated_owner_object_type IS NULL OR EXISTS (SELECT 1 FROM own))
        RETURNING workflows.*, candidate.claimed_status, candidate.claimed_next_run_at
      SQL
    end

    define(:pg_claim_workflow_already_owned, backend: :postgres) do |store|
      <<~SQL.chomp
        SELECT * FROM #{table(store, "workflows")}
        WHERE id = $1 AND worker_pool = $2 AND status = 'running' AND locked_by = $3 AND locked_until >= now()
      SQL
    end

    define(:pg_claim_workflow_update, backend: :postgres) do |store|
      # Targeted resume claim with the colocation co-tenancy gate folded in. The
      # candidate CTE locks the target row and carries its owner object columns;
      # own acquires/renews the owner object's lease (free / expired / ours) when
      # colocated; the member UPDATE only fires when non-colocated or the owner is
      # now held. One atomic statement, so non-colocated claims pay nothing beyond
      # an empty own.
      workflows = table(store, "workflows")
      objects = table(store, "durable_objects")
      <<~SQL.chomp
        WITH candidate AS (
          SELECT id, colocated_owner_object_type, colocated_owner_object_id FROM #{workflows}
          WHERE id = $1 AND worker_pool = $2
            AND (
              (status = 'pending' AND (next_run_at IS NULL OR next_run_at <= now()))
              OR (status = 'waiting' AND next_run_at IS NOT NULL AND next_run_at <= now())
              OR (status = 'failed' AND next_run_at IS NOT NULL AND next_run_at <= now())
              OR (status = 'canceling' AND (next_run_at IS NULL OR next_run_at <= now()))
              OR (status = 'running' AND (locked_by = $3 OR locked_until < now()))
            )
          FOR UPDATE
        ),
        own AS (
          UPDATE #{objects} o
          SET locked_by = $3, locked_until = now() + ($4::bigint * interval '1 microsecond'), updated_at = now()
          FROM candidate
          WHERE o.object_type = candidate.colocated_owner_object_type
            AND o.object_id = candidate.colocated_owner_object_id
            AND (o.locked_by IS NULL OR o.locked_until < now() OR o.locked_by = $3)
          RETURNING o.object_type
        )
        UPDATE #{workflows} AS workflows
        SET status = 'running', error = NULL, locked_by = $3,
            locked_until = now() + ($4::bigint * interval '1 microsecond'), next_run_at = NULL, updated_at = now()
        FROM candidate
        WHERE workflows.id = candidate.id
          AND (candidate.colocated_owner_object_type IS NULL OR EXISTS (SELECT 1 FROM own))
        RETURNING workflows.*
      SQL
    end

    define(:pg_heartbeat_workflow, backend: :postgres) do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "workflows")}
        SET locked_until = now() + ($3::bigint * interval '1 microsecond'), updated_at = now()
        WHERE id = $1 AND locked_by = $2 AND status = 'running' AND locked_until >= now()
      SQL
    end

    define(:pg_workflow_owned, backend: :postgres) do |store|
      <<~SQL.chomp
        SELECT 1
        FROM #{table(store, "workflows")}
        WHERE id = $1 AND locked_by = $2 AND status = 'running' AND locked_until >= now()
      SQL
    end

    define(:pg_release_workflow_leases, backend: :postgres) do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "workflows")}
        SET status = CASE
            WHEN cancel_requested_at IS NOT NULL THEN 'canceling'
            ELSE 'pending'
          END,
          locked_by = NULL, locked_until = NULL, updated_at = now()
        WHERE status = 'running' AND locked_by = $1
      SQL
    end

    define(:pg_release_outbox_leases, backend: :postgres) do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "outbox")}
        SET status = 'pending', locked_by = NULL, locked_until = NULL
        WHERE status = 'processing' AND locked_by = $1
      SQL
    end

    define(:pg_release_inbox_leases, backend: :postgres) do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "inbox")}
        SET status = 'pending', locked_by = NULL, locked_until = NULL, updated_at = now()
        WHERE status = 'running' AND locked_by = $1
      SQL
    end

    define(:pg_release_target_activation_leases, backend: :postgres) do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "target_activations")}
        SET status = 'pending', locked_by = NULL, locked_until = NULL, updated_at = now()
        WHERE status = 'running' AND locked_by = $1
      SQL
    end

    define(:pg_heartbeat_step_workflow, backend: :postgres) do |store|
      # Returns the owner object columns so the heartbeat keepalive can renew the
      # owner lease in the same round-trip without a second read. NULL for the
      # non-colocated common case, where the keepalive short-circuits.
      <<~SQL.chomp
        UPDATE #{table(store, "workflows")}
        SET locked_until = now() + ($3::bigint * interval '1 microsecond'), updated_at = now()
        WHERE id = $1 AND locked_by = $2 AND status = 'running' AND locked_until >= now()
        RETURNING locked_until, colocated_owner_object_type, colocated_owner_object_id
      SQL
    end

    define(:pg_heartbeat_step_row, backend: :postgres) do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "steps")}
        SET heartbeat_cursor = $3::bytea, updated_at = now()
        WHERE workflow_id = $1 AND position = $2 AND status = 'running'
        RETURNING heartbeat_cursor
      SQL
    end

    define(:pg_heartbeat_latest_attempt, backend: :postgres) do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "step_attempts")}
        SET heartbeat_cursor = $3::bytea
        WHERE id = (
          SELECT id FROM #{table(store, "step_attempts")}
          WHERE workflow_id = $1 AND position = $2 AND status = 'running'
          ORDER BY started_at DESC
          LIMIT 1
        )
      SQL
    end

    define(:pg_current_workflow_lease, backend: :postgres) do |store|
      <<~SQL.chomp
        SELECT id AS workflow_id, worker_pool, locked_by AS worker_id, locked_until
        FROM #{table(store, "workflows")}
        WHERE id = $1 AND status = 'running' AND locked_by IS NOT NULL AND locked_until >= now()
      SQL
    end

    define(:pg_steal_expired_leases, backend: :postgres) do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "workflows")}
        SET status = CASE
            WHEN cancel_requested_at IS NOT NULL THEN 'canceling'
            ELSE 'pending'
          END,
          locked_by = NULL, locked_until = NULL, updated_at = now()
        WHERE status = 'running' AND locked_until < $1::timestamptz
      SQL
    end

    define(:pg_supersede_running_step_attempts, backend: :postgres) do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "step_attempts")}
        SET status = 'failed', error = 'superseded by retry', completed_at = now()
        WHERE workflow_id = $1 AND position = $2 AND status = 'running'
      SQL
    end

    define(:pg_upsert_step_running, backend: :postgres) do |store|
      <<~SQL.chomp
        INSERT INTO #{table(store, "steps")} (workflow_id, position, name, status, started_at, updated_at)
        VALUES ($1, $2, $3, 'running', now(), now())
        ON CONFLICT (workflow_id, position) DO UPDATE
          SET status = 'running', error = NULL, started_at = COALESCE(#{table(store, "steps")}.started_at, now()), updated_at = now()
      SQL
    end

    define(:pg_insert_step_attempt, backend: :postgres) do |store|
      <<~SQL.chomp
        INSERT INTO #{table(store, "step_attempts")} (id, workflow_id, position, name, status)
        VALUES ($1, $2, $3, $4, 'running')
      SQL
    end

    define(:pg_upsert_waiting_step, backend: :postgres) do |store|
      <<~SQL.chomp
        INSERT INTO #{table(store, "steps")} (workflow_id, position, name, status, result, started_at, updated_at)
        VALUES ($1, $2, $3, 'waiting', $4::bytea, now(), now())
        ON CONFLICT (workflow_id, position) DO UPDATE
          SET status = 'waiting', result = $4::bytea, error = NULL, updated_at = now()
      SQL
    end

    define(:pg_insert_fence, backend: :postgres) do |store|
      <<~SQL.chomp
        INSERT INTO #{table(store, "fences")} (workflow_id, key, status, locked_by, locked_until)
        VALUES ($1, $2, 'running', $3, now() + ($4::int * interval '1 second'))
        ON CONFLICT (workflow_id, key) DO NOTHING
      SQL
    end

    define(:pg_claim_expired_fence, backend: :postgres) do |store|
      "UPDATE #{table(store, "fences")}\n" \
        "SET locked_by = $1, locked_until = now() + ($2::int * interval '1 second'), result = NULL, error = NULL, completed_at = NULL\n" \
        "WHERE workflow_id = $3 AND key = $4 AND status = 'running' AND locked_until < now()"
    end

    define(:pg_complete_fence, backend: :postgres) do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "fences")}
        SET status = 'completed', result = $4::bytea, error = NULL, completed_at = now()
        WHERE workflow_id = $1 AND key = $2 AND locked_by = $3
      SQL
    end

    define(:pg_fail_fence, backend: :postgres) do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "fences")}
        SET status = 'failed', error = $4, completed_at = now()
        WHERE workflow_id = $1 AND key = $2 AND locked_by = $3
      SQL
    end

    define(:pg_read_fence, backend: :postgres) do |store|
      "SELECT status, result, error FROM #{table(store, "fences")} WHERE workflow_id = $1 AND key = $2"
    end

    define(:pg_outbox_by_key, backend: :postgres) do |store|
      "SELECT id FROM #{table(store, "outbox")} WHERE key = $1"
    end

    define(:pg_insert_outbox, backend: :postgres) do |store|
      <<~SQL.chomp
        INSERT INTO #{table(store, "outbox")} (id, workflow_id, topic, payload, key, status)
        VALUES ($1, $2, $3, $4::bytea, $5, 'pending')
        ON CONFLICT (key) DO NOTHING
        RETURNING id
      SQL
    end

    define(:pg_claim_outbox, backend: :postgres, description: "Probe the unified outbox queue and attach this sender lease to one available message.") do |store|
      outbox = table(store, "outbox")
      <<~SQL.chomp
        WITH candidate AS (
          SELECT id FROM #{outbox}
          WHERE (#{POSTGRES_OUTBOX_CLAIM_EXPRESSION}) <= now()
          ORDER BY (#{POSTGRES_OUTBOX_CLAIM_EXPRESSION}), created_at
          LIMIT 1
          FOR UPDATE SKIP LOCKED
        )
        UPDATE #{outbox} AS outbox
        SET status = 'processing', locked_by = $1, locked_until = now() + ($2::bigint * interval '1 microsecond')
        FROM candidate
        WHERE outbox.id = candidate.id
        RETURNING outbox.*
      SQL
    end

    define(:pg_ack_outbox, backend: :postgres) do |store|
      # [DURABABBLE-WF-1] Acks require the live sender lease: an owner whose lease
      # expired before another worker reclaimed the row cannot mark it processed.
      "UPDATE #{table(store, "outbox")} SET status = 'processed', processed_at = now() WHERE id = $1 AND locked_by = $2 AND locked_until >= now()"
    end

    define(:pg_outbox_message, backend: :postgres) do |store|
      "SELECT * FROM #{table(store, "outbox")} WHERE id = $1"
    end

    define(:pg_workflow, backend: :postgres) do |store|
      "SELECT * FROM #{table(store, "workflows")} WHERE id = $1"
    end

    define(:pg_child_workflow_by_child_id_for_update, backend: :postgres) do |store|
      "SELECT * FROM #{table(store, "workflows")} WHERE id = $1 AND child_origin_kind IS NOT NULL FOR UPDATE"
    end

    define(:pg_child_workflow_rows_for_parent, backend: :postgres) do |store|
      "SELECT * FROM #{table(store, "workflows")} WHERE child_origin_kind = 'workflow' AND parent_workflow_id = $1 ORDER BY created_at ASC"
    end

    define(:pg_child_workflow_rows_for_object, backend: :postgres) do |store|
      "SELECT * FROM #{table(store, "workflows")} WHERE child_origin_kind = 'object' AND parent_object_type = $1 AND parent_object_id = $2 ORDER BY created_at ASC"
    end

    define(:pg_insert_child_workflow, backend: :postgres) do |store|
      <<~SQL.chomp
        INSERT INTO #{table(store, "workflows")} (
          id, name, worker_pool, status, input,
          child_origin_kind, parent_workflow_id, parent_command_id,
          parent_object_type, parent_object_id, parent_object_command_id,
          child_cancellation_policy, colocated_owner_object_type, colocated_owner_object_id
        ) VALUES (
          $1, $2, $3, $4, $5::bytea,
          $6, $7, $8,
          $9, $10, $11,
          $12, $13, $14
        )
      SQL
    end

    define(:pg_steps_for, backend: :postgres) do |store|
      "SELECT * FROM #{table(store, "steps")} WHERE workflow_id = $1 ORDER BY position"
    end

    define(:pg_step_attempts_for, backend: :postgres) do |store|
      "SELECT * FROM #{table(store, "step_attempts")} WHERE workflow_id = $1 ORDER BY started_at, position"
    end

    define(:pg_step_attempt_count_for, backend: :postgres) do |store|
      "SELECT COUNT(*) AS count FROM #{table(store, "step_attempts")} WHERE workflow_id = $1 AND position = $2"
    end

    # Lease-only rows (`claim_object_lease` inserts a row before state has been written)
    # carry a NULL `state`; the IS NOT NULL filter makes the read return zero rows in
    # that case so `object_state_entry` reports `NO_OBJECT_STATE` and the caller treats
    # the object as uninitialized.
    define(:pg_object_state, backend: :postgres) do |store|
      "SELECT state FROM #{table(store, "durable_objects")} WHERE object_type = $1 AND object_id = $2 AND state IS NOT NULL"
    end

    # worker_pool is routing metadata, not identity — on conflict the clause leaves it at the first
    # writer's value so the routing pool for an object is fixed at creation time.
    define(:pg_save_object_state, backend: :postgres) do |store|
      <<~SQL.chomp
        INSERT INTO #{table(store, "durable_objects")} (worker_pool, object_type, object_id, state)
        VALUES ($1, $2, $3, $4::bytea)
        ON CONFLICT (object_type, object_id) DO UPDATE
          SET state = $4::bytea, updated_at = now()
      SQL
    end

    define(:pg_upsert_object_wakeup, backend: :postgres) do |store|
      <<~SQL.chomp
        INSERT INTO #{table(store, "object_wakeups")} (worker_pool, object_type, object_id, name, wake_at, payload)
        VALUES ($1, $2, $3, $4, $5::timestamptz, $6::bytea)
        ON CONFLICT (worker_pool, object_type, object_id, name) DO UPDATE
          SET wake_at = EXCLUDED.wake_at,
              payload = EXCLUDED.payload,
              updated_at = now()
      SQL
    end

    define(:pg_delete_object_wakeup, backend: :postgres) do |store|
      "DELETE FROM #{table(store, "object_wakeups")} WHERE worker_pool = $1 AND object_type = $2 AND object_id = $3 AND name = $4"
    end

    define(:pg_delete_all_object_wakeups, backend: :postgres) do |store|
      "DELETE FROM #{table(store, "object_wakeups")} WHERE worker_pool = $1 AND object_type = $2 AND object_id = $3"
    end

    define(:pg_complete_step, backend: :postgres) do |store|
      "UPDATE #{table(store, "steps")} SET status = 'completed', result = $3::bytea, error = NULL, completed_at = now(), updated_at = now() WHERE workflow_id = $1 AND position = $2"
    end

    define(:pg_update_latest_attempt, backend: :postgres) do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "step_attempts")}
        SET status = $3, result = $4::bytea, error = $5, completed_at = now()
        WHERE id = (
          SELECT id FROM #{table(store, "step_attempts")}
          WHERE workflow_id = $1 AND position = $2 AND status IN ('running', 'waiting')
          ORDER BY started_at DESC
          LIMIT 1
        )
      SQL
    end

    # MySQL claims in two statements (candidate select, then lease UPDATE), so
    # colocation rides the existing split: the candidate filter skips a workflow
    # whose owner object is actively held by another worker (the subquery carries
    # no FOR UPDATE, so the outer locking read never locks the owner row), keeping
    # an owner-busy colocated child from stalling the queue head. The orchestration
    # then wedges acquire_owner_object_lease_for_claim between the two statements as
    # the authoritative co-tenancy gate. Non-colocated rows short-circuit on the
    # leading colocated_owner_object_type IS NULL; the candidate is SELECT * so its
    # owner columns ride back for that gate.
    define(:mysql_claim_runnable_workflow, backend: :mysql, description: "Probe the unified workflow queue for one runnable candidate in this worker pool.") do |store, name_sql:|
      objects = table(store, "durable_objects")
      workflows = table(store, "workflows")
      <<~SQL.chomp
        SELECT * FROM #{workflows} FORCE INDEX (#{index_name(store, "workflows", "claim")})
        WHERE worker_pool = ?
          AND queue_available_at <= NOW(6)
          AND (
            colocated_owner_object_type IS NULL
            OR NOT EXISTS (
              SELECT 1 FROM #{objects} o
              WHERE o.object_type = #{workflows}.colocated_owner_object_type
                AND o.object_id = #{workflows}.colocated_owner_object_id
                AND o.locked_by IS NOT NULL AND o.locked_by <> ? AND o.locked_until >= NOW(6)
            )
          )
          #{name_sql}
        ORDER BY queue_available_at, created_at
        LIMIT 1
        FOR UPDATE SKIP LOCKED
      SQL
    end

    define(:mysql_claim_selected_workflow, backend: :mysql, description: "Attach this worker lease to the selected workflow candidate.") do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "workflows")}
        SET status = 'running', locked_by = ?, locked_until = DATE_ADD(NOW(6), INTERVAL ? MICROSECOND), next_run_at = NULL, updated_at = NOW(6)
        WHERE id = ? AND worker_pool = ?
          AND (
            (status = 'pending' AND (next_run_at IS NULL OR next_run_at <= NOW(6)))
            OR (status = 'waiting' AND next_run_at IS NOT NULL AND next_run_at <= NOW(6))
            OR (status = 'failed' AND next_run_at IS NOT NULL AND next_run_at <= NOW(6))
            OR (status = 'canceling' AND (next_run_at IS NULL OR next_run_at <= NOW(6)))
            OR (status = 'running' AND locked_until < NOW(6))
          )
      SQL
    end

    define(:mysql_claim_workflow_lock, backend: :mysql, description: "Lock a target workflow row before a MySQL lease update.") do |store|
      <<~SQL.chomp
        SELECT * FROM #{table(store, "workflows")}
        WHERE id = ? AND worker_pool = ?
          AND (
            (status = 'pending' AND (next_run_at IS NULL OR next_run_at <= NOW(6)))
            OR (status = 'waiting' AND next_run_at IS NOT NULL AND next_run_at <= NOW(6))
            OR (status = 'failed' AND next_run_at IS NOT NULL AND next_run_at <= NOW(6))
            OR (status = 'canceling' AND (next_run_at IS NULL OR next_run_at <= NOW(6)))
            OR (status = 'running' AND (locked_by = ? OR locked_until < NOW(6)))
          )
        FOR UPDATE SKIP LOCKED
      SQL
    end

    define(:mysql_claim_workflow_update, backend: :mysql, description: "Move a target workflow to running and attach this worker lease.") do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "workflows")}
        SET status = 'running', error = NULL, locked_by = ?, locked_until = DATE_ADD(NOW(6), INTERVAL ? MICROSECOND), next_run_at = NULL, updated_at = NOW(6)
        WHERE id = ? AND worker_pool = ?
      SQL
    end

    define(:mysql_heartbeat_workflow, backend: :mysql) do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "workflows")}
        SET locked_until = DATE_ADD(NOW(6), INTERVAL ? MICROSECOND), updated_at = NOW(6)
        WHERE id = ? AND locked_by = ? AND status = 'running' AND locked_until >= NOW(6)
      SQL
    end

    define(:mysql_workflow_owned, backend: :mysql) do |store|
      <<~SQL.chomp
        SELECT 1
        FROM #{table(store, "workflows")}
        WHERE id = ? AND locked_by = ? AND status = 'running' AND locked_until >= NOW(6)
      SQL
    end

    define(:mysql_heartbeat_step_workflow, backend: :mysql) do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "workflows")}
        SET locked_until = DATE_ADD(NOW(6), INTERVAL ? MICROSECOND), updated_at = NOW(6)
        WHERE id = ? AND locked_by = ? AND status = 'running' AND locked_until >= NOW(6)
      SQL
    end

    define(:mysql_running_step_exists, backend: :mysql) do |store|
      "SELECT 1 FROM #{table(store, "steps")} WHERE workflow_id = ? AND position = ? AND status = 'running'"
    end

    define(:mysql_heartbeat_step_row, backend: :mysql) do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "steps")}
        SET heartbeat_cursor = ?, updated_at = NOW(6)
        WHERE workflow_id = ? AND position = ? AND status = 'running'
      SQL
    end

    define(:mysql_heartbeat_latest_attempt, backend: :mysql) do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "step_attempts")}
        SET heartbeat_cursor = ?
        WHERE workflow_id = ? AND position = ? AND status = 'running'
        ORDER BY started_at DESC
        LIMIT 1
      SQL
    end

    define(:mysql_workflow_locked_until, backend: :mysql) do |store|
      # The owner object columns ride along so the heartbeat keepalive can renew the
      # owner object's lease without a second read (NULL for non-colocated workflows).
      "SELECT locked_until, colocated_owner_object_type, colocated_owner_object_id FROM #{table(store, "workflows")} WHERE id = ?"
    end

    define(:mysql_current_workflow_lease, backend: :mysql) do |store|
      <<~SQL.chomp
        SELECT id AS workflow_id, worker_pool, locked_by AS worker_id, locked_until
        FROM #{table(store, "workflows")}
        WHERE id = ? AND status = 'running' AND locked_by IS NOT NULL AND locked_until >= NOW(6)
      SQL
    end

    define(:mysql_supersede_running_step_attempts, backend: :mysql) do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "step_attempts")}
        SET status = 'failed', error = 'superseded by retry', completed_at = NOW(6)
        WHERE workflow_id = ? AND position = ? AND status = 'running'
      SQL
    end

    define(:mysql_upsert_step_running, backend: :mysql) do |store|
      <<~SQL.chomp
        INSERT INTO #{table(store, "steps")} (workflow_id, position, name, status, started_at, updated_at)
        VALUES (?, ?, ?, 'running', NOW(6), NOW(6))
        ON DUPLICATE KEY UPDATE status = 'running', error = NULL, started_at = COALESCE(#{table(store, "steps")}.started_at, NOW(6)), updated_at = NOW(6)
      SQL
    end

    define(:mysql_insert_step_attempt, backend: :mysql) do |store|
      <<~SQL.chomp
        INSERT INTO #{table(store, "step_attempts")} (id, workflow_id, position, name, status)
        VALUES (?, ?, ?, ?, 'running')
      SQL
    end

    define(:mysql_count_workflow_leases, backend: :mysql) do |store, index:|
      "SELECT COUNT(*) AS count FROM #{table(store, "workflows")} FORCE INDEX (#{index}) WHERE status = 'running' AND locked_by = ?"
    end

    define(:mysql_release_workflow_leases, backend: :mysql) do |store, index:|
      <<~SQL.chomp
        UPDATE #{table(store, "workflows")} FORCE INDEX (#{index})
        SET status = CASE
            WHEN cancel_requested_at IS NOT NULL THEN 'canceling'
            ELSE 'pending'
          END,
          locked_by = NULL, locked_until = NULL, updated_at = NOW(6)
        WHERE status = 'running' AND locked_by = ?
      SQL
    end

    define(:mysql_release_outbox_leases, backend: :mysql) do |store, index:|
      <<~SQL.chomp
        UPDATE #{table(store, "outbox")} FORCE INDEX (#{index})
        SET status = 'pending', locked_by = NULL, locked_until = NULL
        WHERE status = 'processing' AND locked_by = ?
      SQL
    end

    define(:mysql_count_outbox_leases, backend: :mysql) do |store, index:|
      "SELECT COUNT(*) AS count FROM #{table(store, "outbox")} FORCE INDEX (#{index}) WHERE status = 'processing' AND locked_by = ?"
    end

    define(:mysql_claim_outbox, backend: :mysql, description: "Probe the unified outbox queue for one available message.") do |store|
      <<~SQL.chomp
        SELECT * FROM #{table(store, "outbox")} FORCE INDEX (#{index_name(store, "outbox", "claim")})
        WHERE queue_available_at <= NOW(6)
        LIMIT 1
        FOR UPDATE SKIP LOCKED
      SQL
    end

    define(:mysql_claim_selected_outbox, backend: :mysql) do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "outbox")}
        SET status = 'processing', locked_by = ?, locked_until = DATE_ADD(NOW(6), INTERVAL ? MICROSECOND)
        WHERE id = ?
      SQL
    end

    define(:mysql_ack_outbox, backend: :mysql) do |store|
      # [DURABABBLE-WF-1] Acks require the live sender lease: an owner whose lease
      # expired before another worker reclaimed the row cannot mark it processed.
      "UPDATE #{table(store, "outbox")} SET status = 'processed', processed_at = NOW(6) WHERE id = ? AND locked_by = ? AND locked_until >= NOW(6)"
    end

    define(:mysql_outbox_message, backend: :mysql) do |store|
      "SELECT * FROM #{table(store, "outbox")} WHERE id = ?"
    end

    define(:mysql_workflow, backend: :mysql, description: "Read one workflow row by id after a claim or for runtime state.") do |store|
      "SELECT * FROM #{table(store, "workflows")} WHERE id = ?"
    end

    define(:mysql_child_workflow_by_child_id_for_update, backend: :mysql) do |store|
      "SELECT * FROM #{table(store, "workflows")} WHERE id = ? AND child_origin_kind IS NOT NULL FOR UPDATE"
    end

    define(:mysql_child_workflow_rows_for_parent, backend: :mysql) do |store|
      "SELECT * FROM #{table(store, "workflows")} WHERE child_origin_kind = 'workflow' AND parent_workflow_id = ? ORDER BY created_at ASC"
    end

    define(:mysql_child_workflow_rows_for_object, backend: :mysql) do |store|
      "SELECT * FROM #{table(store, "workflows")} WHERE child_origin_kind = 'object' AND parent_object_type = ? AND parent_object_id = ? ORDER BY created_at ASC"
    end

    define(:mysql_insert_child_workflow, backend: :mysql) do |store|
      <<~SQL.chomp
        INSERT INTO #{table(store, "workflows")} (
          id, name, worker_pool, status, input,
          child_origin_kind, parent_workflow_id, parent_command_id,
          parent_object_type, parent_object_id, parent_object_command_id,
          child_cancellation_policy, colocated_owner_object_type, colocated_owner_object_id, created_at, updated_at
        ) VALUES (
          ?, ?, ?, ?, ?,
          ?, ?, ?,
          ?, ?, ?,
          ?, ?, ?, NOW(6), NOW(6)
        )
      SQL
    end

    define(:mysql_steps_for, backend: :mysql, description: "Read step rows for a workflow in command order.") do |store|
      "SELECT * FROM #{table(store, "steps")} WHERE workflow_id = ? ORDER BY position"
    end

    define(:mysql_outbox_by_key, backend: :mysql) do |store|
      "SELECT id FROM #{table(store, "outbox")} WHERE `key` = ?"
    end

    define(:mysql_insert_outbox, backend: :mysql) do |store|
      <<~SQL.chomp
        INSERT IGNORE INTO #{table(store, "outbox")} (id, workflow_id, topic, payload, `key`, status)
        VALUES (?, ?, ?, ?, ?, 'pending')
      SQL
    end

    define(:mysql_step_attempts_for, backend: :mysql, description: "Read step attempts for a workflow in replay order.") do |store|
      "SELECT * FROM #{table(store, "step_attempts")} WHERE workflow_id = ? ORDER BY started_at, position"
    end

    define(:mysql_step_attempt_count_for, backend: :mysql, description: "Count attempts for one workflow command.") do |store|
      "SELECT COUNT(*) AS count FROM #{table(store, "step_attempts")} WHERE workflow_id = ? AND position = ?"
    end

    # See pg_object_state — the IS NOT NULL filter hides lease-only rows so reads
    # of an uninitialized object return zero rows.
    define(:mysql_object_state, backend: :mysql) do |store|
      "SELECT state FROM #{table(store, "durable_objects")} WHERE object_type = ? AND object_id = ? AND state IS NOT NULL"
    end

    define(:pg_drop_schema, backend: :postgres) do |store|
      "DROP SCHEMA IF EXISTS #{store.send(:quoted_schema)} CASCADE"
    end

    define(:pg_insert_workflow, backend: :postgres) do |store|
      "INSERT INTO #{table(store, "workflows")} (id, name, worker_pool, status, input) VALUES ($1, $2, $3, $4, $5::bytea)"
    end

    define(:pg_insert_workflow_with_worker, backend: :postgres) do |store|
      "INSERT INTO #{table(store, "workflows")} (id, name, worker_pool, status, input, locked_by, locked_until) VALUES ($1, $2, $3, $4, $5::bytea, $6, now() + ($7::bigint * interval '1 microsecond'))"
    end

    define(:pg_claim_workflow_for_activation_update, backend: :postgres) do |store|
      # Activation-path claim with the same folded colocation gate as
      # pg_claim_workflow_update; the only difference is the wider waiting clause
      # (activation resumes a waiting workflow unconditionally).
      workflows = table(store, "workflows")
      objects = table(store, "durable_objects")
      <<~SQL.chomp
        WITH candidate AS (
          SELECT id, colocated_owner_object_type, colocated_owner_object_id FROM #{workflows}
          WHERE id = $1 AND worker_pool = $2
            AND (
              (status = 'pending' AND (next_run_at IS NULL OR next_run_at <= now()))
              OR status = 'waiting'
              OR (status = 'canceling' AND (next_run_at IS NULL OR next_run_at <= now()))
              OR (status = 'failed' AND next_run_at IS NOT NULL AND next_run_at <= now())
              OR (status = 'running' AND (locked_by = $3 OR locked_until < now()))
            )
          FOR UPDATE
        ),
        own AS (
          UPDATE #{objects} o
          SET locked_by = $3, locked_until = now() + ($4::bigint * interval '1 microsecond'), updated_at = now()
          FROM candidate
          WHERE o.object_type = candidate.colocated_owner_object_type
            AND o.object_id = candidate.colocated_owner_object_id
            AND (o.locked_by IS NULL OR o.locked_until < now() OR o.locked_by = $3)
          RETURNING o.object_type
        )
        UPDATE #{workflows} AS workflows
        SET status = 'running', error = NULL, locked_by = $3,
            locked_until = now() + ($4::bigint * interval '1 microsecond'), next_run_at = NULL, updated_at = now()
        FROM candidate
        WHERE workflows.id = candidate.id
          AND (candidate.colocated_owner_object_type IS NULL OR EXISTS (SELECT 1 FROM own))
        RETURNING workflows.*
      SQL
    end

    define(:pg_schedule_workflow_retry, backend: :postgres) do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "workflows")}
        SET status = CASE
            WHEN cancel_requested_at IS NOT NULL THEN 'canceling'
            ELSE 'pending'
          END,
          locked_by = NULL, locked_until = NULL,
          next_run_at = CASE
            WHEN cancel_requested_at IS NOT NULL AND cancel_delivered_at IS NULL THEN NULL
            ELSE $3::timestamptz
          END,
          updated_at = now()
        WHERE id = $1 AND status = 'running' AND locked_by = $2 AND locked_until >= now()
      SQL
    end

    define(:pg_suspend_workflow, backend: :postgres) do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "workflows")}
        SET status = CASE
            WHEN cancel_requested_at IS NOT NULL THEN 'canceling'
            WHEN $3::timestamptz IS NOT NULL THEN 'waiting'
            ELSE 'pending'
          END,
          locked_by = NULL, locked_until = NULL,
          next_run_at = CASE
            WHEN cancel_requested_at IS NOT NULL THEN NULL
            ELSE $3::timestamptz
          END,
          updated_at = now()
        WHERE id = $1 AND status = 'running'
          AND ($2::text IS NULL OR (locked_by = $2::text AND locked_until >= now()))
      SQL
    end

    define(:pg_make_workflow_due, backend: :postgres) do |store|
      "UPDATE #{table(store, "workflows")} SET next_run_at = CASE WHEN status = 'waiting' THEN $2::timestamptz ELSE NULL END, updated_at = $2::timestamptz WHERE id = $1"
    end

    define(:pg_wake_parent_workflow_if_child_terminal, backend: :postgres) do |store|
      workflows = table(store, "workflows")
      <<~SQL.chomp
        UPDATE #{workflows} AS parent
        SET next_run_at = $2::timestamptz, updated_at = $2::timestamptz
        FROM #{workflows} AS child
        WHERE child.id = $1
          AND child.child_origin_kind = 'workflow'
          AND child.parent_workflow_id = parent.id
          AND (child.status IN ('completed', 'canceled', 'terminated') OR (child.status = 'failed' AND child.next_run_at IS NULL))
          AND parent.status = 'waiting'
      SQL
    end

    define(:pg_request_workflow_cancellation, backend: :postgres) do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "workflows")}
        SET cancel_reason = $2, cancel_requested_at = now(), updated_at = now()
        WHERE id = $1
      SQL
    end

    define(:pg_mark_workflow_canceling_for_request, backend: :postgres) do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "workflows")}
        SET status = 'canceling', locked_by = NULL, locked_until = NULL, next_run_at = NULL, updated_at = now()
        WHERE id = $1 AND status NOT IN ('completed', 'canceled')
      SQL
    end

    define(:pg_workflow_cancellation, backend: :postgres) do |store|
      <<~SQL.chomp
        SELECT id AS workflow_id, cancel_reason AS reason,
        cancel_requested_at AS requested_at, cancel_delivered_at AS delivered_at
        FROM #{table(store, "workflows")}
        WHERE id = $1 AND cancel_requested_at IS NOT NULL
      SQL
    end

    define(:pg_mark_workflow_cancellation_delivered, backend: :postgres) do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "workflows")}
        SET cancel_delivered_at = COALESCE(cancel_delivered_at, now()), updated_at = now()
        WHERE id = $1 AND cancel_requested_at IS NOT NULL
      SQL
    end

    define(:pg_step_heartbeat_cursor, backend: :postgres) do |store|
      "SELECT heartbeat_cursor FROM #{table(store, "steps")} WHERE workflow_id = $1 AND position = $2"
    end

    # Live ownership of the unified object lease: the row exists on the durable_objects
    # table (locked_by / locked_until columns), filled by claim_object_lease and cleared on
    # release / expiry. Routes both stream and command lanes to the holder.
    define(:pg_current_object_lease, backend: :postgres) do |store|
      <<~SQL.chomp
        SELECT worker_pool, object_type, object_id, locked_by AS worker_id, locked_until
        FROM #{table(store, "durable_objects")}
        WHERE object_type = $1 AND object_id = $2
          AND locked_by IS NOT NULL AND locked_until >= now()
        LIMIT 1
      SQL
    end

    # Atomic object-lease claim. Inserts the durable_objects row if missing; takes
    # ownership only when no live lease exists OR the caller is already the holder.
    # `RETURNING` emits a row only when the INSERT/UPDATE actually fires — on
    # rejection the result is empty, and `Postgres#claim_object_lease` translates
    # that to `nil`. Callers compare against nil to detect a lost claim; we
    # deliberately do not surface the competing holder's identity here.
    define(:pg_claim_object_lease, backend: :postgres) do |store|
      # Object-lease claim with the colocation co-tenancy gate folded in. The
      # `existing` CTE locks the current row (if any) and carries its owner object
      # columns; `own` takes the owner object's lease (free / expired / ours) when
      # this object is itself a colocated child. The upsert's INSERT branch (a
      # brand-new, never-colocated object) is unaffected; only the ON CONFLICT
      # UPDATE is gated, firing only when non-colocated or the owner is now held.
      # One atomic statement, so non-colocated claims pay only an empty `own`.
      objects = table(store, "durable_objects")
      <<~SQL.chomp
        WITH existing AS (
          SELECT colocated_owner_object_type, colocated_owner_object_id FROM #{objects}
          WHERE object_type = $2 AND object_id = $3
          FOR UPDATE
        ),
        own AS (
          UPDATE #{objects} o
          SET locked_by = $4, locked_until = now() + ($5::bigint * interval '1 microsecond'), updated_at = now()
          FROM existing
          WHERE o.object_type = existing.colocated_owner_object_type
            AND o.object_id = existing.colocated_owner_object_id
            AND (o.locked_by IS NULL OR o.locked_until < now() OR o.locked_by = $4)
          RETURNING o.object_type
        )
        INSERT INTO #{objects}
          (worker_pool, object_type, object_id, locked_by, locked_until, created_at, updated_at)
        VALUES ($1, $2, $3, $4, now() + ($5::bigint * interval '1 microsecond'), now(), now())
        ON CONFLICT (object_type, object_id) DO UPDATE
        SET locked_by = EXCLUDED.locked_by,
            locked_until = EXCLUDED.locked_until,
            updated_at = now()
        WHERE (#{objects}.locked_by IS NULL
            OR #{objects}.locked_until < now()
            OR #{objects}.locked_by = EXCLUDED.locked_by)
          AND ((SELECT colocated_owner_object_type FROM existing) IS NULL OR EXISTS (SELECT 1 FROM own))
        RETURNING worker_pool, object_type, object_id, locked_by AS worker_id, locked_until, colocated_owner_object_type, colocated_owner_object_id
      SQL
    end

    # Conditional renew: only succeeds while the caller still holds a live lease.
    # Returning row lets the host detect lost ownership (no row = lost).
    define(:pg_renew_object_lease, backend: :postgres) do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "durable_objects")}
        SET locked_until = now() + ($4::bigint * interval '1 microsecond'), updated_at = now()
        WHERE object_type = $1 AND object_id = $2
          AND locked_by = $3 AND locked_until >= now()
        RETURNING worker_pool, object_type, object_id, locked_by AS worker_id, locked_until
      SQL
    end

    # Command outcome commits must still own the unified object lease. This
    # mirrors workflow commit fencing: the inbox row lease alone is not enough once
    # reads and streams route to durable_objects.locked_by as the active owner.
    define(:pg_lock_owned_object_for_update, backend: :postgres) do |store|
      <<~SQL.chomp
        SELECT colocated_owner_object_type, colocated_owner_object_id, locked_until
        FROM #{table(store, "durable_objects")}
        WHERE object_type = $1 AND object_id = $2
          AND locked_by = $3 AND locked_until >= now()
        FOR UPDATE
      SQL
    end

    # Idempotent release; non-owner workers cannot release someone else's lease.
    # When this object owns colocated children the release is also held back while
    # any child is still live, so holder(child) always implies holder(owner): the
    # owner cannot be released out from under a running colocated child workflow or
    # a leased colocated child object. When every child has gone idle the dual
    # NOT EXISTS passes and the owner re-homes together with them.
    define(:pg_release_object_lease, backend: :postgres) do |store|
      objects = table(store, "durable_objects")
      workflows = table(store, "workflows")
      <<~SQL.chomp
        UPDATE #{objects} AS d
        SET locked_by = NULL, locked_until = NULL, updated_at = now()
        WHERE d.object_type = $1 AND d.object_id = $2 AND d.locked_by = $3
          AND NOT EXISTS (
            SELECT 1 FROM #{workflows} w
            WHERE w.colocated_owner_object_type = $1 AND w.colocated_owner_object_id = $2
              AND w.status = 'running' AND w.locked_until IS NOT NULL AND w.locked_until >= now()
          )
          AND NOT EXISTS (
            SELECT 1 FROM #{objects} c
            WHERE c.colocated_owner_object_type = $1 AND c.colocated_owner_object_id = $2
              AND c.locked_by IS NOT NULL AND c.locked_until IS NOT NULL AND c.locked_until >= now()
          )
      SQL
    end

    # Reclaim object leases past their locked_until deadline. Paired with the
    # workflow-side steal sweep on the same expiry timer.
    define(:pg_steal_expired_object_leases, backend: :postgres) do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "durable_objects")}
        SET locked_by = NULL, locked_until = NULL, updated_at = now()
        WHERE locked_by IS NOT NULL AND locked_until < $1::timestamptz
      SQL
    end

    # Reset stale running inbox rows whose lease expired without being completed
    # or released. A worker crashing mid-claim_inbox_messages leaves the row in
    # status='running' with a locked_until in the past; without this sweep it
    # stays stuck forever because steal_expired_leases! is the only broad expiry
    # path and it previously only covered workflows and durable objects.
    define(:pg_steal_expired_inbox_leases, backend: :postgres) do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "inbox")}
        SET status = 'pending', locked_by = NULL, locked_until = NULL, updated_at = now()
        WHERE status = 'running' AND locked_until < $1::timestamptz
      SQL
    end

    # Graceful release of every object lease this worker still owns. Called from
    # release_worker_leases! on shutdown.
    define(:pg_release_worker_object_leases, backend: :postgres) do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "durable_objects")}
        SET locked_by = NULL, locked_until = NULL, updated_at = now()
        WHERE locked_by = $1
      SQL
    end

    # --- Colocation -----------------------------------------------------------
    # Colocation is object-parent-only and rides the parent object's own lease
    # (durable_objects.locked_by/locked_until) — there is no separate group row.
    # A colocated child (workflow or object) records the flattened root owner in
    # colocated_owner_object_type/id; NULL means not colocated and every path
    # short-circuits, so non-colocated work pays nothing. The claim queries above
    # fold the owner acquire into a single statement; these are the helpers used
    # by the claim paths that hold the candidate in Ruby (MySQL queue/targeted
    # claims, PG already-owned re-entry) and by the colocated child-object create.

    # Conditional acquire of the owner object's lease. Co-tenancy condition: free,
    # expired, or already ours. Placeholder numbering mirrors the MySQL mirror's
    # textual order (SET params first, then WHERE) so callers pass one positional
    # array to either backend; $1 and $5 are both the worker id.
    define(:pg_acquire_owner_object_lease, backend: :postgres) do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "durable_objects")}
        SET locked_by = $1, locked_until = now() + ($2::bigint * interval '1 microsecond'), updated_at = now()
        WHERE object_type = $3 AND object_id = $4
          AND (locked_by IS NULL OR locked_until < now() OR locked_by = $5)
      SQL
    end

    # Keepalive: extend the owner object's lease while this worker still holds it.
    # Driven off a live colocated child workflow's step heartbeat so the owner (and
    # its siblings) stays pinned for as long as the child is alive.
    define(:pg_renew_owner_object_lease, backend: :postgres) do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "durable_objects")}
        SET locked_until = now() + ($1::bigint * interval '1 microsecond'), updated_at = now()
        WHERE object_type = $2 AND object_id = $3 AND locked_by = $4
      SQL
    end

    # Idempotent create of a lease-only child object row carrying its colocation
    # owner. The deterministic child id is the PK; a retried command re-runs this
    # and the existing row wins (DO NOTHING), after which start_child_object reads
    # the owner back to confirm it matches. NULL state leaves the child reporting
    # uninitialized so initialize_state still runs on its first claim.
    define(:pg_insert_child_object, backend: :postgres) do |store|
      <<~SQL.chomp
        INSERT INTO #{table(store, "durable_objects")}
          (worker_pool, object_type, object_id, colocated_owner_object_type, colocated_owner_object_id, created_at, updated_at)
        VALUES ($1, $2, $3, $4, $5, now(), now())
        ON CONFLICT (object_type, object_id) DO NOTHING
      SQL
    end

    # Read back a child object's recorded colocation owner for the idempotency
    # check in start_child_object.
    define(:pg_object_colocated_owner, backend: :postgres) do |store|
      <<~SQL.chomp
        SELECT colocated_owner_object_type, colocated_owner_object_id
        FROM #{table(store, "durable_objects")}
        WHERE object_type = $1 AND object_id = $2
      SQL
    end

    define(:pg_mark_workflow_running, backend: :postgres) do |store|
      # [DURABABBLE-WF-1] The unfenced create path only activates a fresh, unowned pending row.
      <<~SQL.chomp
        UPDATE #{table(store, "workflows")}
        SET status = 'running', error = NULL, next_run_at = NULL, updated_at = now()
        WHERE id = $1 AND worker_pool = $2 AND status = 'pending' AND locked_by IS NULL
      SQL
    end

    define(:pg_mark_workflow_running_with_worker, backend: :postgres) do |store|
      # [DURABABBLE-WF-1] Terminal rows must stay terminal even when a worker holds a lease.
      <<~SQL.chomp
        UPDATE #{table(store, "workflows")}
        SET status = 'running', error = NULL, locked_by = $1,
            locked_until = now() + ($2::bigint * interval '1 microsecond'), next_run_at = NULL, updated_at = now()
        WHERE id = $3 AND worker_pool = $4
          AND NOT (status IN ('completed', 'canceled', 'terminated') OR (status = 'failed' AND next_run_at IS NULL))
      SQL
    end

    define(:pg_lock_workflow_for_termination, backend: :postgres) do |store|
      "SELECT * FROM #{table(store, "workflows")} WHERE id = $1 FOR UPDATE"
    end

    define(:pg_terminate_workflow, backend: :postgres) do |store|
      "UPDATE #{table(store, "workflows")}\n" \
        "SET status = 'terminated', result = $2::bytea, error = $3,\n  " \
        "locked_by = NULL, locked_until = NULL, next_run_at = NULL, updated_at = now()\n" \
        "WHERE id = $1"
    end

    define(:pg_complete_workflow_with_worker, backend: :postgres) do |store|
      # [DURABABBLE-WF-1] Workflow completion requires the running lease; live durable work
      # is cleaned up after the UPDATE by the surrounding helper.
      "UPDATE #{table(store, "workflows")} SET status = 'completed', result = $2::bytea, error = NULL, locked_by = NULL, locked_until = NULL, next_run_at = NULL, updated_at = now() " \
        "WHERE id = $1 AND status = 'running' AND locked_by = $3 AND locked_until >= now()"
    end

    define(:pg_complete_workflow, backend: :postgres) do |store|
      # [DURABABBLE-WF-1] Unfenced completion still rejects terminal rows and live durable work.
      "UPDATE #{table(store, "workflows")} SET status = 'completed', result = $2::bytea, error = NULL, locked_by = NULL, locked_until = NULL, next_run_at = NULL, updated_at = now() " \
        "WHERE id = $1 " \
        "AND status <> 'waiting' " \
        "AND NOT (status IN ('completed', 'canceled', 'terminated') OR (status = 'failed' AND next_run_at IS NULL)) " \
        "AND NOT EXISTS (SELECT 1 FROM #{table(store, "steps")} WHERE workflow_id = $1 AND status IN ('scheduled', 'running', 'waiting')) " \
        "AND NOT EXISTS (SELECT 1 FROM #{table(store, "step_attempts")} WHERE workflow_id = $1 AND status IN ('running', 'waiting'))"
    end

    define(:pg_cancel_workflow_with_worker, backend: :postgres) do |store|
      "UPDATE #{table(store, "workflows")} SET status = 'canceled', result = $2::bytea, error = $3, cancel_reason = COALESCE(cancel_reason, $3), cancel_requested_at = COALESCE(cancel_requested_at, now()), locked_by = NULL, locked_until = NULL, next_run_at = NULL, updated_at = now() WHERE id = $1 AND status = 'running' AND locked_by = $4 AND locked_until >= now()"
    end

    define(:pg_cancel_workflow, backend: :postgres) do |store|
      # [DURABABBLE-WF-1] Unfenced cancel never stomps a terminal row.
      "UPDATE #{table(store, "workflows")} SET status = 'canceled', result = $2::bytea, error = $3, cancel_reason = COALESCE(cancel_reason, $3), cancel_requested_at = COALESCE(cancel_requested_at, now()), locked_by = NULL, locked_until = NULL, next_run_at = NULL, updated_at = now() WHERE id = $1 AND NOT (status IN ('completed', 'canceled', 'terminated') OR (status = 'failed' AND next_run_at IS NULL))"
    end

    define(:pg_fail_workflow_with_worker, backend: :postgres) do |store|
      "UPDATE #{table(store, "workflows")} SET status = 'failed', error = $2, locked_by = NULL, locked_until = NULL, next_run_at = NULL, updated_at = now() WHERE id = $1 AND status = 'running' AND locked_by = $3 AND locked_until >= now()"
    end

    define(:pg_fail_workflow, backend: :postgres) do |store|
      # [DURABABBLE-WF-1] Unfenced fail never stomps a terminal row.
      "UPDATE #{table(store, "workflows")} SET status = 'failed', error = $2, locked_by = NULL, locked_until = NULL, next_run_at = NULL, updated_at = now() WHERE id = $1 AND NOT (status IN ('completed', 'canceled', 'terminated') OR (status = 'failed' AND next_run_at IS NULL))"
    end

    define(:pg_terminate_workflow_steps, backend: :postgres) do |store|
      "UPDATE #{table(store, "steps")} SET status = 'canceled', error = $2, updated_at = now() WHERE workflow_id = $1 AND status IN ('scheduled', 'running', 'waiting')"
    end

    define(:pg_terminate_workflow_step_attempts, backend: :postgres) do |store|
      "UPDATE #{table(store, "step_attempts")} SET status = 'canceled', error = $2, completed_at = now() WHERE workflow_id = $1 AND status IN ('running', 'waiting')"
    end

    define(:pg_terminate_workflow_inbox, backend: :postgres) do |store|
      "UPDATE #{table(store, "inbox")}\n" \
        "SET status = 'dead_lettered', error = $2, locked_by = NULL, locked_until = NULL, dead_lettered_at = now(), updated_at = now()\n" \
        "WHERE target_kind = 'workflow' AND target_id = $1 AND status IN ('pending', 'failed', 'running')"
    end

    define(:pg_terminate_workflow_target_activations, backend: :postgres) do |store|
      "DELETE FROM #{table(store, "target_activations")} WHERE target_kind = 'workflow' AND target_id = $1"
    end

    define(:pg_insert_scheduled_step, backend: :postgres) do |store|
      <<~SQL.chomp
        INSERT INTO #{table(store, "steps")} (workflow_id, position, name, status, updated_at)
        VALUES ($1, $2, $3, 'scheduled', now())
        ON CONFLICT (workflow_id, position) DO NOTHING
      SQL
    end

    define(:pg_cancel_step, backend: :postgres) do |store|
      "UPDATE #{table(store, "steps")} SET status = 'canceled', error = $3, updated_at = now() WHERE workflow_id = $1 AND position = $2 AND status IN ('scheduled', 'running', 'waiting')"
    end

    define(:pg_fail_step, backend: :postgres) do |store|
      "UPDATE #{table(store, "steps")} SET status = 'failed', error = $3, updated_at = now() WHERE workflow_id = $1 AND position = $2"
    end

    define(:pg_cancel_waiting_steps_for_workflow, backend: :postgres) do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "steps")}
        SET status = 'canceled', error = 'workflow cancellation requested', updated_at = now()
        WHERE workflow_id = $1 AND status = 'waiting'
      SQL
    end

    define(:pg_cancel_waiting_step_attempts_for_workflow, backend: :postgres) do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "step_attempts")}
        SET status = 'canceled', error = 'workflow cancellation requested', completed_at = now()
        WHERE workflow_id = $1 AND status = 'waiting'
      SQL
    end

    define(:pg_cancel_live_steps_for_workflow, backend: :postgres) do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "steps")}
        SET status = 'canceled', error = 'workflow cancellation requested', updated_at = now()
        WHERE workflow_id = $1 AND status IN ('scheduled', 'running', 'waiting')
      SQL
    end

    define(:pg_cancel_live_step_attempts_for_workflow, backend: :postgres) do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "step_attempts")}
        SET status = 'canceled', error = 'workflow cancellation requested', completed_at = now()
        WHERE workflow_id = $1 AND status IN ('running', 'waiting')
      SQL
    end

    define(:pg_fail_live_steps_for_workflow, backend: :postgres) do |store|
      # Failing a workflow turns any actively-running step into a 'failed' step
      # that carries the workflow's error. Scheduled and waiting steps stay on
      # the cancel cleanup path — they never observed the error, so 'canceled'
      # is the truer post-condition.
      <<~SQL.chomp
        UPDATE #{table(store, "steps")}
        SET status = 'failed', error = $2, updated_at = now()
        WHERE workflow_id = $1 AND status = 'running'
      SQL
    end

    define(:pg_fail_live_step_attempts_for_workflow, backend: :postgres) do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "step_attempts")}
        SET status = 'failed', error = $2, completed_at = now()
        WHERE workflow_id = $1 AND status = 'running'
      SQL
    end

    define(:pg_claim_target_activation, backend: :postgres) do |store, filter_sql:|
      <<~SQL.chomp
        SELECT worker_pool, target_kind, target_type, target_id, ready_at, created_at FROM #{table(store, "target_activations")}
        WHERE worker_pool = $1
          AND (#{POSTGRES_TARGET_ACTIVATION_CLAIM_EXPRESSION}) <= $2::timestamptz
          #{filter_sql}
        ORDER BY (#{POSTGRES_TARGET_ACTIVATION_CLAIM_EXPRESSION}), created_at
        LIMIT 1
        FOR UPDATE SKIP LOCKED
      SQL
    end

    define(:pg_claim_selected_target_activation, backend: :postgres) do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "target_activations")}
        SET status = 'running', locked_by = $5, locked_until = now() + ($6::bigint * interval '1 microsecond'), updated_at = now()
        WHERE worker_pool = $1 AND target_kind = $2 AND target_type = $3 AND target_id = $4
        RETURNING *
      SQL
    end

    define(:pg_lock_target_activation_for_completion, backend: :postgres) do |store|
      <<~SQL.chomp
        SELECT 1 FROM #{table(store, "target_activations")}
        WHERE worker_pool = $1 AND target_kind = $2 AND target_type = $3 AND target_id = $4
          AND status = 'running' AND locked_by = $5
          AND locked_until >= now()
        FOR UPDATE
      SQL
    end

    # worker_pool is routing metadata, not identity — on conflict the clause leaves it at the first
    # writer's value so the routing pool for a target activation is fixed at creation time.
    define(:pg_upsert_target_activation, backend: :postgres) do |store|
      <<~SQL.chomp
        INSERT INTO #{table(store, "target_activations")} (worker_pool, target_kind, target_type, target_id, status, ready_at)
        VALUES ($1, $2, $3, $4, 'pending', $5::timestamptz)
        ON CONFLICT (target_kind, target_type, target_id) DO UPDATE
          SET status = CASE WHEN #{table(store, "target_activations")}.status = 'running' THEN #{table(store, "target_activations")}.status ELSE 'pending' END,
          ready_at = LEAST(#{table(store, "target_activations")}.ready_at, EXCLUDED.ready_at), updated_at = now()
      SQL
    end

    define(:pg_delete_target_activation, backend: :postgres) do |store|
      "DELETE FROM #{table(store, "target_activations")} WHERE worker_pool = $1 AND target_kind = $2 AND target_type = $3 AND target_id = $4"
    end

    # Explicit rearm/reconcile writes are scoped to the activation's routing
    # pool; a caller from another pool must not clear an active lease.
    define(:pg_set_target_activation_pending, backend: :postgres) do |store|
      <<~SQL.chomp
        INSERT INTO #{table(store, "target_activations")} (worker_pool, target_kind, target_type, target_id, status, ready_at)
        VALUES ($1, $2, $3, $4, 'pending', $5::timestamptz)
        ON CONFLICT (target_kind, target_type, target_id) DO UPDATE
          SET status = 'pending', ready_at = EXCLUDED.ready_at, locked_by = NULL, locked_until = NULL, updated_at = now()
          WHERE #{table(store, "target_activations")}.worker_pool = EXCLUDED.worker_pool
      SQL
    end

    # worker_pool is routing metadata, not identity — DO NOTHING on conflict keeps the first
    # writer's value so the routing pool for a mailbox is fixed at creation time.
    define(:pg_insert_mailbox_sequence, backend: :postgres) do |store|
      <<~SQL.chomp
        INSERT INTO #{table(store, "mailbox_sequences")} (worker_pool, target_kind, target_type, target_id, last_sequence)
        VALUES ($1, $2, $3, $4, 0)
        ON CONFLICT (target_kind, target_type, target_id) DO NOTHING
      SQL
    end

    define(:pg_mailbox_sequence_for_update, backend: :postgres) do |store|
      <<~SQL.chomp
        SELECT worker_pool, last_sequence
        FROM #{table(store, "mailbox_sequences")}
        WHERE target_kind = $1 AND target_type = $2 AND target_id = $3
        FOR UPDATE
      SQL
    end

    define(:pg_update_mailbox_sequence, backend: :postgres) do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "mailbox_sequences")}
        SET last_sequence = $1, updated_at = now()
        WHERE target_kind = $2 AND target_type = $3 AND target_id = $4
      SQL
    end

    define(:pg_existing_inbox_message_for_idempotency, backend: :postgres) do |store|
      <<~SQL.chomp
        SELECT id, worker_pool, target_kind, target_type, target_id, status, ready_at, shape_hash
        FROM #{table(store, "inbox")}
        WHERE idempotency_hash = $1
        FOR UPDATE
      SQL
    end

    define(:pg_lock_workflow_for_update, backend: :postgres) do |store|
      "SELECT * FROM #{table(store, "workflows")} WHERE id = $1 FOR UPDATE"
    end

    # Fences a workflow-origin child start against the parent workflow's live
    # lease. Returning a column (rather than `SELECT 1`) keeps the boolean
    # truthiness callers rely on — a present row is a non-nil hash. Workflow
    # parents never own colocation, so no owner columns are read here.
    define(:pg_lock_owned_workflow_for_update, backend: :postgres) do |store|
      <<~SQL.chomp
        SELECT locked_until
        FROM #{table(store, "workflows")}
        WHERE id = $1 AND status = 'running' AND locked_by = $2 AND locked_until >= now()
        FOR UPDATE
      SQL
    end

    define(:pg_insert_inbox_message, backend: :postgres) do |store|
      <<~SQL.chomp
        INSERT INTO #{table(store, "inbox")} (
        id, worker_pool, target_kind, target_type, target_id, sequence, message_kind, method_name,
        operation_id, idempotency_key, idempotency_hash, shape_hash, payload, status, ready_at, max_attempts
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13::bytea, 'pending', $14::timestamptz, $15)
      SQL
    end

    define(:pg_inbox_claim_rows_for_update, backend: :postgres) do |store|
      <<~SQL.chomp
        SELECT *
        FROM #{table(store, "inbox")}
        WHERE worker_pool = $1 AND target_kind = $2 AND target_type = $3 AND target_id = $4
          AND status IN ('pending', 'failed', 'running', 'dead_lettered')
        ORDER BY sequence
        LIMIT $5
        FOR UPDATE
      SQL
    end

    define(:pg_inbox_head_for_update, backend: :postgres) do |store|
      <<~SQL.chomp
        SELECT *
        FROM #{table(store, "inbox")}
        WHERE worker_pool = $1 AND target_kind = $2 AND target_type = $3 AND target_id = $4
          AND status IN ('pending', 'failed', 'running', 'dead_lettered')
        ORDER BY sequence
        LIMIT 1
        FOR UPDATE
      SQL
    end

    define(:pg_inbox_head_metadata_for_update, backend: :postgres) do |store|
      <<~SQL.chomp
        SELECT id, status, ready_at, locked_until
        FROM #{table(store, "inbox")}
        WHERE worker_pool = $1 AND target_kind = $2 AND target_type = $3 AND target_id = $4
          AND status IN ('pending', 'failed', 'running', 'dead_lettered')
        ORDER BY sequence
        LIMIT 1
        FOR UPDATE
      SQL
    end

    define(:pg_lock_inbox_message_for_worker, backend: :postgres) do |store|
      <<~SQL.chomp
        SELECT * FROM #{table(store, "inbox")}
        WHERE id = $1 AND status = 'running' AND locked_by = $2 AND locked_until >= now()
        FOR UPDATE
      SQL
    end

    define(:pg_lock_inbox_message, backend: :postgres) do |store|
      "SELECT * FROM #{table(store, "inbox")} WHERE id = $1 FOR UPDATE"
    end

    define(:pg_mark_inbox_row_running, backend: :postgres) do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "inbox")}
        SET status = 'running', attempts = attempts + 1, locked_by = $2, locked_until = now() + ($3::bigint * interval '1 microsecond'), updated_at = now()
        WHERE id = $1
      SQL
    end

    define(:pg_complete_inbox_message, backend: :postgres) do |store|
      "UPDATE #{table(store, "inbox")} SET status = 'completed', result = $2::bytea, error = NULL, locked_by = NULL, locked_until = NULL, completed_at = now(), updated_at = now() WHERE id = $1"
    end

    define(:pg_fail_inbox_message, backend: :postgres) do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "inbox")}
        SET status = CASE WHEN max_attempts IS NOT NULL AND attempts >= max_attempts THEN 'dead_lettered' ELSE 'failed' END,
          error = $2, locked_by = NULL, locked_until = NULL,
          dead_lettered_at = CASE WHEN max_attempts IS NOT NULL AND attempts >= max_attempts THEN now() ELSE dead_lettered_at END,
          updated_at = now()
        WHERE id = $1
      SQL
    end

    define(:pg_retry_inbox_message, backend: :postgres) do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "inbox")}
        SET status = 'pending', error = $2, ready_at = $3::timestamptz, locked_by = NULL, locked_until = NULL, updated_at = now()
        WHERE id = $1
      SQL
    end

    define(:pg_dead_letter_inbox_message, backend: :postgres) do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "inbox")}
        SET status = 'dead_lettered', error = $2, locked_by = NULL, locked_until = NULL, dead_lettered_at = now(), updated_at = now()
        WHERE id = $1
      SQL
    end

    define(:pg_due_object_wakeups, backend: :postgres) do |store|
      <<~SQL.chomp
        SELECT *
        FROM #{table(store, "object_wakeups")}
        WHERE wake_at <= $1::timestamptz
        ORDER BY wake_at, created_at
        LIMIT $2
        FOR UPDATE SKIP LOCKED
      SQL
    end

    # The single-lease invariant means the caller already holds the workflows row
    # lock, so no re-lock is needed; PK uniqueness guards against stray duplicates.
    define(:pg_insert_workflow_history_at, backend: :postgres) do |store|
      <<~SQL.chomp
        INSERT INTO #{table(store, "workflow_history")} (workflow_id, event_index, kind, command_id, name, attempt_id, payload, error)
        VALUES ($1, $2, $3, $4, $5, $6, $7::bytea, $8)
      SQL
    end

    define(:pg_workflow_history_for, backend: :postgres) do |store|
      "SELECT * FROM #{table(store, "workflow_history")} WHERE workflow_id = $1 ORDER BY event_index"
    end

    define(:pg_last_workflow_history_for, backend: :postgres) do |store|
      "SELECT event_index FROM #{table(store, "workflow_history")} WHERE workflow_id = $1 ORDER BY event_index DESC LIMIT 1"
    end

    define(:pg_workflow_history_count_for, backend: :postgres) do |store|
      "SELECT COUNT(*) AS count FROM #{table(store, "workflow_history")} WHERE workflow_id = $1"
    end

    define(:pg_inbox_message, backend: :postgres) do |store|
      "SELECT * FROM #{table(store, "inbox")} WHERE id = $1"
    end

    define(:pg_inbox_messages_for, backend: :postgres) do |store|
      <<~SQL.chomp
        SELECT * FROM #{table(store, "inbox")}
        WHERE target_kind = $1 AND target_type = $2 AND target_id = $3
        ORDER BY sequence
      SQL
    end

    define(:pg_inbox_messages_for_worker_pool, backend: :postgres) do |store|
      <<~SQL.chomp
        SELECT * FROM #{table(store, "inbox")}
        WHERE worker_pool = $1 AND target_kind = $2 AND target_type = $3 AND target_id = $4
        ORDER BY sequence
      SQL
    end

    define(:pg_target_activation, backend: :postgres) do |store|
      "SELECT * FROM #{table(store, "target_activations")} WHERE worker_pool = $1 AND target_kind = $2 AND target_type = $3 AND target_id = $4"
    end

    define(:mysql_drop_table, backend: :mysql) do |store, table_name:|
      "DROP TABLE IF EXISTS #{table(store, table_name)}"
    end

    define(:mysql_insert_workflow, backend: :mysql, description: "Insert a pending workflow row with serialized input.") do |store|
      "INSERT INTO #{table(store, "workflows")} (id, name, worker_pool, status, input, created_at, updated_at) VALUES (?, ?, ?, ?, ?, NOW(6), NOW(6))"
    end

    define(:mysql_insert_workflow_with_worker, backend: :mysql, description: "Insert a running workflow row with an initial worker lease.") do |store|
      "INSERT INTO #{table(store, "workflows")} (id, name, worker_pool, status, input, locked_by, locked_until, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, DATE_ADD(NOW(6), INTERVAL ? MICROSECOND), NOW(6), NOW(6))"
    end

    define(:mysql_mark_workflow_running_with_worker, backend: :mysql, description: "Move a workflow to running and attach a worker lease.") do |store|
      # [DURABABBLE-WF-1] Terminal rows must stay terminal even when a worker holds a lease.
      <<~SQL.chomp
        UPDATE #{table(store, "workflows")}
        SET status = 'running', locked_by = ?, locked_until = DATE_ADD(NOW(6), INTERVAL ? MICROSECOND), updated_at = NOW(6)
        WHERE id = ? AND worker_pool = ?
          AND NOT (status IN ('completed', 'canceled', 'terminated') OR (status = 'failed' AND next_run_at IS NULL))
      SQL
    end

    define(:mysql_mark_workflow_running, backend: :mysql, description: "Move a workflow to running without attaching a lease.") do |store|
      # [DURABABBLE-WF-1] The unfenced create path only activates a fresh, unowned pending row.
      "UPDATE #{table(store, "workflows")} SET status = 'running', error = NULL, updated_at = NOW(6) WHERE id = ? AND worker_pool = ? AND status = 'pending' AND locked_by IS NULL"
    end

    define(:mysql_claim_workflow_for_activation_lock, backend: :mysql, description: "Lock a workflow activation target before claiming it.") do |store|
      <<~SQL.chomp
        SELECT * FROM #{table(store, "workflows")}
        WHERE id = ? AND worker_pool = ?
          AND (
            (status = 'pending' AND (next_run_at IS NULL OR next_run_at <= NOW(6)))
            OR status = 'waiting'
            OR (status = 'canceling' AND (next_run_at IS NULL OR next_run_at <= NOW(6)))
            OR (status = 'failed' AND next_run_at IS NOT NULL AND next_run_at <= NOW(6))
            OR (status = 'running' AND (locked_by = ? OR locked_until < NOW(6)))
          )
        FOR UPDATE SKIP LOCKED
      SQL
    end

    define(:mysql_claim_workflow_for_activation_update, backend: :mysql, description: "Claim a workflow through its activation path.") do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "workflows")}
        SET status = 'running', error = NULL, locked_by = ?, locked_until = DATE_ADD(NOW(6), INTERVAL ? MICROSECOND), next_run_at = NULL, updated_at = NOW(6)
        WHERE id = ? AND worker_pool = ?
      SQL
    end

    define(:mysql_count_inbox_leases, backend: :mysql) do |store, index:|
      "SELECT COUNT(*) AS count FROM #{table(store, "inbox")} FORCE INDEX (#{index}) WHERE status = 'running' AND locked_by = ?"
    end

    define(:mysql_release_inbox_leases, backend: :mysql) do |store, index:|
      <<~SQL.chomp
        UPDATE #{table(store, "inbox")} FORCE INDEX (#{index})
        SET status = 'pending', locked_by = NULL, locked_until = NULL, updated_at = NOW(6)
        WHERE status = 'running' AND locked_by = ?
      SQL
    end

    define(:mysql_count_target_activation_leases, backend: :mysql) do |store, index:|
      "SELECT COUNT(*) AS count FROM #{table(store, "target_activations")} FORCE INDEX (#{index}) WHERE status = 'running' AND locked_by = ?"
    end

    define(:mysql_release_target_activation_leases, backend: :mysql) do |store, index:|
      <<~SQL.chomp
        UPDATE #{table(store, "target_activations")} FORCE INDEX (#{index})
        SET status = 'pending', locked_by = NULL, locked_until = NULL, updated_at = NOW(6)
        WHERE status = 'running' AND locked_by = ?
      SQL
    end

    define(:mysql_schedule_workflow_retry, backend: :mysql) do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "workflows")}
        SET status = CASE
            WHEN cancel_requested_at IS NOT NULL THEN 'canceling'
            ELSE 'pending'
          END,
          locked_by = NULL, locked_until = NULL,
          next_run_at = CASE
            WHEN cancel_requested_at IS NOT NULL AND cancel_delivered_at IS NULL THEN NULL
            ELSE ?
          END,
          updated_at = NOW(6)
        WHERE id = ? AND status = 'running' AND locked_by = ? AND locked_until >= NOW(6)
      SQL
    end

    define(:mysql_suspend_workflow, backend: :mysql) do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "workflows")}
        SET status = CASE
            WHEN cancel_requested_at IS NOT NULL THEN 'canceling'
            WHEN ? IS NOT NULL THEN 'waiting'
            ELSE 'pending'
          END,
          locked_by = NULL, locked_until = NULL,
          next_run_at = CASE
            WHEN cancel_requested_at IS NOT NULL THEN NULL
            ELSE ?
          END,
          updated_at = NOW(6)
        WHERE id = ? AND status = 'running'
          AND (? IS NULL OR (locked_by = ? AND locked_until >= NOW(6)))
      SQL
    end

    define(:mysql_make_workflow_due, backend: :mysql) do |store|
      "UPDATE #{table(store, "workflows")} SET next_run_at = CASE WHEN status = 'waiting' THEN ? ELSE NULL END, updated_at = ? WHERE id = ?"
    end

    define(:mysql_wake_parent_workflow_if_child_terminal, backend: :mysql) do |store|
      workflows = table(store, "workflows")
      <<~SQL.chomp
        UPDATE #{workflows} AS parent
        JOIN #{workflows} AS child
          ON child.parent_workflow_id = parent.id
        SET parent.next_run_at = ?, parent.updated_at = ?
        WHERE child.id = ?
          AND child.child_origin_kind = 'workflow'
          AND (child.status IN ('completed', 'canceled', 'terminated') OR (child.status = 'failed' AND child.next_run_at IS NULL))
          AND parent.status = 'waiting'
      SQL
    end

    define(:mysql_request_workflow_cancellation, backend: :mysql) do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "workflows")}
        SET cancel_reason = ?, cancel_requested_at = NOW(6), updated_at = NOW(6)
        WHERE id = ?
      SQL
    end

    define(:mysql_mark_workflow_canceling_for_request, backend: :mysql) do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "workflows")}
        SET status = 'canceling', locked_by = NULL, locked_until = NULL, next_run_at = NULL, updated_at = NOW(6)
        WHERE id = ? AND status NOT IN ('completed', 'canceled')
      SQL
    end

    define(:mysql_workflow_cancellation, backend: :mysql) do |store|
      <<~SQL.chomp
        SELECT id AS workflow_id, cancel_reason AS reason,
        cancel_requested_at AS requested_at, cancel_delivered_at AS delivered_at
        FROM #{table(store, "workflows")}
        WHERE id = ? AND cancel_requested_at IS NOT NULL
      SQL
    end

    define(:mysql_mark_workflow_cancellation_delivered, backend: :mysql) do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "workflows")}
        SET cancel_delivered_at = COALESCE(cancel_delivered_at, NOW(6)), updated_at = NOW(6)
        WHERE id = ? AND cancel_requested_at IS NOT NULL
      SQL
    end

    define(:mysql_step_heartbeat_cursor, backend: :mysql) do |store|
      "SELECT heartbeat_cursor FROM #{table(store, "steps")} WHERE workflow_id = ? AND position = ?"
    end

    # MySQL mirror of pg_current_object_lease — see notes on the PG variant.
    define(:mysql_current_object_lease, backend: :mysql) do |store|
      <<~SQL.chomp
        SELECT worker_pool, object_type, object_id, locked_by AS worker_id, locked_until
        FROM #{table(store, "durable_objects")}
        WHERE object_type = ? AND object_id = ?
          AND locked_by IS NOT NULL AND locked_until >= NOW(6)
        LIMIT 1
      SQL
    end

    # MySQL object-lease claim. MySQL has no RETURNING, so win/loss is read off the
    # UPDATE's affected_rows. The trilogy adapter forces `CLIENT_FOUND_ROWS`, so a
    # no-op "row matched but unchanged" UPDATE reports affected_rows >= 1 — but every
    # branch of these conditional WHEREs only matches a row we legitimately won, so
    # the count stays unambiguous (insert-then-claim, takeover, or refresh-self).
    #
    # The claim is three statements. `mysql_ensure_object_row` guarantees the PK
    # exists so an UPDATE has something to match. `mysql_claim_uncolocated_object_lease`
    # is the fast path: the overwhelming majority of objects are not colocated, and
    # they claim in that single conditional UPDATE with no owner read — the same
    # two-statement cost as before colocation existed. Only a colocated child (the
    # rare case) misses that UPDATE and falls to the lock-then-claim cold path
    # (`mysql_claim_object_lease_lock` → owner-lease acquire → `mysql_claim_object_lease`),
    # which reads the child's owner and takes the owner lease before the child lease.
    define(:mysql_ensure_object_row, backend: :mysql) do |store|
      <<~SQL.chomp
        INSERT IGNORE INTO #{table(store, "durable_objects")}
          (worker_pool, object_type, object_id, created_at, updated_at)
        VALUES (?, ?, ?, NOW(6), NOW(6))
      SQL
    end

    # Fast path for non-colocated objects: one conditional UPDATE that claims the
    # lease when it is free, expired, or already ours. The
    # `colocated_owner_object_type IS NULL` clause keeps colocated children out of
    # this path so they always take their owner's lease first via the cold path.
    # affected_rows >= 1 means we won; 0 means either a genuine loss or a colocated
    # child, and the caller resolves both on the cold path.
    define(:mysql_claim_uncolocated_object_lease, backend: :mysql) do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "durable_objects")}
        SET locked_by = ?, locked_until = DATE_ADD(NOW(6), INTERVAL ? MICROSECOND), updated_at = NOW(6)
        WHERE object_type = ? AND object_id = ?
          AND (locked_by IS NULL OR locked_until < NOW(6) OR locked_by = ?)
          AND colocated_owner_object_type IS NULL
      SQL
    end

    # Cold-path claimability lock, reached only for a colocated child (or a rare
    # late-freeing non-colocated row). The PG claim folds the owner-lease gate into
    # one upsert, but MySQL has no RETURNING and cannot learn the candidate's owner
    # object without a read — so the cold path is lock-then-claim: this
    # SELECT ... FOR UPDATE matches the same free / expired / ours predicate as the
    # claim UPDATE, locks the row for the rest of the transaction, and surfaces the
    # owner object columns so the caller can acquire the owner lease before writing
    # the child lease. No matching row means we lost the claim outright.
    define(:mysql_claim_object_lease_lock, backend: :mysql) do |store|
      <<~SQL.chomp
        SELECT colocated_owner_object_type, colocated_owner_object_id
        FROM #{table(store, "durable_objects")}
        WHERE object_type = ? AND object_id = ?
          AND (locked_by IS NULL OR locked_until < NOW(6) OR locked_by = ?)
        FOR UPDATE
      SQL
    end

    # Conditional claim against the guaranteed-present row. The WHERE only
    # matches when the lease is free, expired, or already ours; on a match the
    # UPDATE writes new values and `affected_rows = 1` (under CLIENT_FOUND_ROWS,
    # a matched-but-unchanged row also reports 1, but every matching branch of
    # this WHERE legitimately means we won, so the count is still unambiguous).
    define(:mysql_claim_object_lease, backend: :mysql) do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "durable_objects")}
        SET locked_by = ?, locked_until = DATE_ADD(NOW(6), INTERVAL ? MICROSECOND), updated_at = NOW(6)
        WHERE object_type = ? AND object_id = ?
          AND (locked_by IS NULL OR locked_until < NOW(6) OR locked_by = ?)
      SQL
    end

    # MySQL mirror of pg_renew_object_lease.
    define(:mysql_renew_object_lease, backend: :mysql) do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "durable_objects")}
        SET locked_until = DATE_ADD(NOW(6), INTERVAL ? MICROSECOND), updated_at = NOW(6)
        WHERE object_type = ? AND object_id = ?
          AND locked_by = ? AND locked_until >= NOW(6)
      SQL
    end

    # MySQL mirror of pg_lock_owned_object_for_update.
    define(:mysql_lock_owned_object_for_update, backend: :mysql) do |store|
      <<~SQL.chomp
        SELECT colocated_owner_object_type, colocated_owner_object_id, locked_until
        FROM #{table(store, "durable_objects")}
        WHERE object_type = ? AND object_id = ?
          AND locked_by = ? AND locked_until >= NOW(6)
        FOR UPDATE
      SQL
    end

    # MySQL mirror of pg_release_object_lease. Same dual NOT EXISTS guard: an owner
    # cannot be released while it still has a live colocated child (a running child
    # workflow, or a leased child object), so holder(child) always implies
    # holder(owner) and the owner re-homes with its children only once they all go
    # idle. MySQL forbids referencing the UPDATE target table directly in a
    # subquery, so the child-object probe wraps durable_objects in a derived table
    # to force materialization (the child-workflow probe hits a different table and
    # needs no wrap). Params: object_type, object_id, worker_id, then object_type +
    # object_id once per NOT EXISTS branch.
    define(:mysql_release_object_lease, backend: :mysql) do |store|
      objects = table(store, "durable_objects")
      workflows = table(store, "workflows")
      <<~SQL.chomp
        UPDATE #{objects}
        SET locked_by = NULL, locked_until = NULL, updated_at = NOW(6)
        WHERE object_type = ? AND object_id = ? AND locked_by = ?
          AND NOT EXISTS (
            SELECT 1 FROM #{workflows} w
            WHERE w.colocated_owner_object_type = ? AND w.colocated_owner_object_id = ?
              AND w.status = 'running' AND w.locked_until IS NOT NULL AND w.locked_until >= NOW(6)
          )
          AND NOT EXISTS (
            SELECT 1 FROM (
              SELECT colocated_owner_object_type, colocated_owner_object_id, locked_by, locked_until
              FROM #{objects}
            ) c
            WHERE c.colocated_owner_object_type = ? AND c.colocated_owner_object_id = ?
              AND c.locked_by IS NOT NULL AND c.locked_until IS NOT NULL AND c.locked_until >= NOW(6)
          )
      SQL
    end

    # MySQL mirror of pg_steal_expired_object_leases.
    define(:mysql_steal_expired_object_leases, backend: :mysql) do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "durable_objects")}
        SET locked_by = NULL, locked_until = NULL, updated_at = NOW(6)
        WHERE locked_by IS NOT NULL AND locked_until < ?
      SQL
    end

    # MySQL mirror of pg_steal_expired_inbox_leases.
    define(:mysql_steal_expired_inbox_leases, backend: :mysql) do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "inbox")} FORCE INDEX (#{index_name(store, "inbox", "expired_lease")})
        SET status = 'pending', locked_by = NULL, locked_until = NULL, updated_at = NOW(6)
        WHERE status = 'running' AND locked_until < ?
      SQL
    end

    # MySQL mirror of pg_release_worker_object_leases.
    define(:mysql_release_worker_object_leases, backend: :mysql) do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "durable_objects")}
        SET locked_by = NULL, locked_until = NULL, updated_at = NOW(6)
        WHERE locked_by = ?
      SQL
    end

    # --- Colocation (MySQL mirrors of the pg owner-lease helpers) --------------
    # Object-parent-only colocation rides the parent object's own lease; there is
    # no separate group row. These mirror pg_acquire_owner_object_lease,
    # pg_renew_owner_object_lease, pg_insert_child_object, and
    # pg_object_colocated_owner. Placeholder order matches the PG variants so one
    # positional param array drives either backend.

    # Conditional acquire of the owner object's lease: free, expired, or ours.
    # Params: worker_id, lease_microseconds, owner_object_type, owner_object_id,
    # worker_id.
    define(:mysql_acquire_owner_object_lease, backend: :mysql) do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "durable_objects")}
        SET locked_by = ?, locked_until = DATE_ADD(NOW(6), INTERVAL ? MICROSECOND), updated_at = NOW(6)
        WHERE object_type = ? AND object_id = ?
          AND (locked_by IS NULL OR locked_until < NOW(6) OR locked_by = ?)
      SQL
    end

    # Keepalive: extend the owner object's lease while this worker still holds it.
    # Params: lease_microseconds, owner_object_type, owner_object_id, worker_id.
    define(:mysql_renew_owner_object_lease, backend: :mysql) do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "durable_objects")}
        SET locked_until = DATE_ADD(NOW(6), INTERVAL ? MICROSECOND), updated_at = NOW(6)
        WHERE object_type = ? AND object_id = ? AND locked_by = ?
      SQL
    end

    # Idempotent create of a lease-only child object row carrying its colocation
    # owner. INSERT IGNORE swallows the PK conflict on retry (durable_objects has no
    # foreign keys, so the only conflict the ignore can mask is the PK); NULL state
    # leaves the child uninitialized so initialize_state runs on its first claim.
    # Params: worker_pool, object_type, object_id, colocated_owner_object_type,
    # colocated_owner_object_id.
    define(:mysql_insert_child_object, backend: :mysql) do |store|
      <<~SQL.chomp
        INSERT IGNORE INTO #{table(store, "durable_objects")}
          (worker_pool, object_type, object_id, colocated_owner_object_type, colocated_owner_object_id, created_at, updated_at)
        VALUES (?, ?, ?, ?, ?, NOW(6), NOW(6))
      SQL
    end

    # Read back a child object's recorded colocation owner for the idempotency
    # check in start_child_object. Params: object_type, object_id.
    define(:mysql_object_colocated_owner, backend: :mysql) do |store|
      <<~SQL.chomp
        SELECT colocated_owner_object_type, colocated_owner_object_id
        FROM #{table(store, "durable_objects")}
        WHERE object_type = ? AND object_id = ?
      SQL
    end

    define(:mysql_count_expired_workflow_leases, backend: :mysql) do |store|
      "SELECT COUNT(*) AS count FROM #{table(store, "workflows")} FORCE INDEX (#{index_name(store, "workflows", "expired_lease")}) WHERE status = 'running' AND locked_until < ?"
    end

    define(:mysql_steal_expired_leases, backend: :mysql) do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "workflows")} FORCE INDEX (#{index_name(store, "workflows", "expired_lease")})
        SET status = CASE
            WHEN cancel_requested_at IS NOT NULL THEN 'canceling'
            ELSE 'pending'
          END,
          locked_by = NULL, locked_until = NULL, updated_at = NOW(6)
        WHERE status = 'running' AND locked_until < ?
      SQL
    end

    define(:mysql_insert_scheduled_step, backend: :mysql) do |store|
      <<~SQL.chomp
        INSERT IGNORE INTO #{table(store, "steps")} (workflow_id, position, name, status, updated_at)
        VALUES (?, ?, ?, 'scheduled', NOW(6))
      SQL
    end

    define(:mysql_complete_step, backend: :mysql) do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "steps")}
        SET status = 'completed', result = ?, error = NULL, completed_at = NOW(6), updated_at = NOW(6)
        WHERE workflow_id = ? AND position = ?
      SQL
    end

    define(:mysql_lock_workflow_for_termination, backend: :mysql) do |store|
      "SELECT * FROM #{table(store, "workflows")} WHERE id = ? FOR UPDATE"
    end

    define(:mysql_terminate_workflow, backend: :mysql) do |store|
      "UPDATE #{table(store, "workflows")}\n" \
        "SET status = 'terminated', result = ?, error = ?, locked_by = NULL, locked_until = NULL, next_run_at = NULL, updated_at = NOW(6)\n" \
        "WHERE id = ?"
    end

    define(:mysql_complete_workflow_with_worker, backend: :mysql, description: "Mark a workflow completed while verifying the worker lease.") do |store|
      # [DURABABBLE-WF-1] Workflow completion requires the running lease; live durable work
      # is cleaned up after the UPDATE by the surrounding helper.
      <<~SQL.chomp
        UPDATE #{table(store, "workflows")}
        SET status = 'completed', result = ?, error = NULL, locked_by = NULL, locked_until = NULL, next_run_at = NULL, updated_at = NOW(6)
        WHERE id = ? AND status = 'running' AND locked_by = ? AND locked_until >= NOW(6)
      SQL
    end

    define(:mysql_complete_workflow, backend: :mysql, description: "Mark a workflow completed when no worker lease check is required.") do |store|
      # [DURABABBLE-WF-1] Unfenced completion still rejects terminal rows and live durable work.
      <<~SQL.chomp
        UPDATE #{table(store, "workflows")}
        SET status = 'completed', result = ?, error = NULL, locked_by = NULL, locked_until = NULL, next_run_at = NULL, updated_at = NOW(6)
        WHERE id = ?
          AND status <> 'waiting'
          AND NOT (status IN ('completed', 'canceled', 'terminated') OR (status = 'failed' AND next_run_at IS NULL))
          AND NOT EXISTS (SELECT 1 FROM #{table(store, "steps")} WHERE workflow_id = ? AND status IN ('scheduled', 'running', 'waiting'))
          AND NOT EXISTS (SELECT 1 FROM #{table(store, "step_attempts")} WHERE workflow_id = ? AND status IN ('running', 'waiting'))
      SQL
    end

    define(:mysql_cancel_workflow_with_worker, backend: :mysql) do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "workflows")}
        SET status = 'canceled', result = ?, error = ?, cancel_reason = COALESCE(cancel_reason, ?),
          cancel_requested_at = COALESCE(cancel_requested_at, NOW(6)), locked_by = NULL, locked_until = NULL, next_run_at = NULL, updated_at = NOW(6)
        WHERE id = ? AND status = 'running' AND locked_by = ? AND locked_until >= NOW(6)
      SQL
    end

    define(:mysql_cancel_workflow, backend: :mysql) do |store|
      # [DURABABBLE-WF-1] Unfenced cancel never stomps a terminal row.
      <<~SQL.chomp
        UPDATE #{table(store, "workflows")}
        SET status = 'canceled', result = ?, error = ?, cancel_reason = COALESCE(cancel_reason, ?),
          cancel_requested_at = COALESCE(cancel_requested_at, NOW(6)), locked_by = NULL, locked_until = NULL, next_run_at = NULL, updated_at = NOW(6)
        WHERE id = ? AND NOT (status IN ('completed', 'canceled', 'terminated') OR (status = 'failed' AND next_run_at IS NULL))
      SQL
    end

    define(:mysql_fail_workflow_with_worker, backend: :mysql) do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "workflows")}
        SET status = 'failed', error = ?, locked_by = NULL, locked_until = NULL, next_run_at = NULL, updated_at = NOW(6)
        WHERE id = ? AND status = 'running' AND locked_by = ? AND locked_until >= NOW(6)
      SQL
    end

    define(:mysql_fail_workflow, backend: :mysql) do |store|
      # [DURABABBLE-WF-1] Unfenced fail never stomps a terminal row.
      <<~SQL.chomp
        UPDATE #{table(store, "workflows")}
        SET status = 'failed', error = ?, locked_by = NULL, locked_until = NULL, next_run_at = NULL, updated_at = NOW(6)
        WHERE id = ? AND NOT (status IN ('completed', 'canceled', 'terminated') OR (status = 'failed' AND next_run_at IS NULL))
      SQL
    end

    define(:mysql_terminate_workflow_steps, backend: :mysql) do |store|
      "UPDATE #{table(store, "steps")} SET status = 'canceled', error = ?, updated_at = NOW(6) WHERE workflow_id = ? AND status IN ('scheduled', 'running', 'waiting')"
    end

    define(:mysql_terminate_workflow_step_attempts, backend: :mysql) do |store|
      "UPDATE #{table(store, "step_attempts")} SET status = 'canceled', error = ?, completed_at = NOW(6) WHERE workflow_id = ? AND status IN ('running', 'waiting')"
    end

    define(:mysql_terminate_workflow_inbox, backend: :mysql) do |store|
      "UPDATE #{table(store, "inbox")}\n" \
        "SET status = 'dead_lettered', error = ?, locked_by = NULL, locked_until = NULL, dead_lettered_at = NOW(6), updated_at = NOW(6)\n" \
        "WHERE target_kind = 'workflow' AND target_id = ? AND status IN ('pending', 'failed', 'running')"
    end

    define(:mysql_terminate_workflow_target_activations, backend: :mysql) do |store|
      "DELETE FROM #{table(store, "target_activations")} WHERE target_kind = 'workflow' AND target_id = ?"
    end

    define(:mysql_cancel_step, backend: :mysql) do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "steps")}
        SET status = 'canceled', error = ?, updated_at = NOW(6)
        WHERE workflow_id = ? AND position = ? AND status IN ('scheduled', 'running', 'waiting')
      SQL
    end

    define(:mysql_fail_step, backend: :mysql) do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "steps")}
        SET status = 'failed', error = ?, updated_at = NOW(6)
        WHERE workflow_id = ? AND position = ?
      SQL
    end

    define(:mysql_upsert_waiting_step, backend: :mysql) do |store|
      <<~SQL.chomp
        INSERT INTO #{table(store, "steps")} (workflow_id, position, name, status, result, started_at, updated_at)
        VALUES (?, ?, ?, 'waiting', ?, NOW(6), NOW(6))
        ON DUPLICATE KEY UPDATE status = 'waiting', result = VALUES(result), error = NULL, updated_at = NOW(6)
      SQL
    end

    define(:mysql_insert_fence, backend: :mysql) do |store|
      <<~SQL.chomp
        INSERT IGNORE INTO #{table(store, "fences")} (workflow_id, `key`, status, locked_by, locked_until)
        VALUES (?, ?, 'running', ?, DATE_ADD(NOW(6), INTERVAL ? SECOND))
      SQL
    end

    define(:mysql_claim_expired_fence, backend: :mysql) do |store|
      "UPDATE #{table(store, "fences")}\n" \
        "SET locked_by = ?, locked_until = DATE_ADD(NOW(6), INTERVAL ? SECOND), result = NULL, error = NULL, completed_at = NULL\n" \
        "WHERE workflow_id = ? AND `key` = ? AND status = 'running' AND locked_until < NOW(6)"
    end

    define(:mysql_lock_fence_for_worker, backend: :mysql) do |store|
      "SELECT 1 FROM #{table(store, "fences")} WHERE workflow_id = ? AND `key` = ? AND locked_by = ? AND status = 'running'"
    end

    define(:mysql_complete_fence, backend: :mysql) do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "fences")}
        SET status = 'completed', result = ?, error = NULL, completed_at = NOW(6)
        WHERE workflow_id = ? AND `key` = ? AND locked_by = ?
      SQL
    end

    define(:mysql_fail_fence, backend: :mysql) do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "fences")}
        SET status = 'failed', error = ?, completed_at = NOW(6)
        WHERE workflow_id = ? AND `key` = ? AND locked_by = ?
      SQL
    end

    define(:mysql_read_fence, backend: :mysql) do |store|
      "SELECT status, result, error FROM #{table(store, "fences")} WHERE workflow_id = ? AND `key` = ?"
    end

    # worker_pool is routing metadata, not identity — on conflict the clause leaves it at the first
    # writer's value so the routing pool for an object is fixed at creation time.
    define(:mysql_save_object_state, backend: :mysql) do |store|
      <<~SQL.chomp
        INSERT INTO #{table(store, "durable_objects")} (worker_pool, object_type, object_id, state)
        VALUES (?, ?, ?, ?)
        ON DUPLICATE KEY UPDATE state = VALUES(state), updated_at = NOW(6)
      SQL
    end

    define(:mysql_upsert_object_wakeup, backend: :mysql) do |store|
      <<~SQL.chomp
        INSERT INTO #{table(store, "object_wakeups")} (worker_pool, object_type, object_id, name, wake_at, payload)
        VALUES (?, ?, ?, ?, ?, ?)
        ON DUPLICATE KEY UPDATE
          wake_at = VALUES(wake_at),
          payload = VALUES(payload),
          updated_at = NOW(6)
      SQL
    end

    define(:mysql_delete_object_wakeup, backend: :mysql) do |store|
      "DELETE FROM #{table(store, "object_wakeups")} WHERE worker_pool = ? AND object_type = ? AND object_id = ? AND name = ?"
    end

    define(:mysql_delete_all_object_wakeups, backend: :mysql) do |store|
      "DELETE FROM #{table(store, "object_wakeups")} WHERE worker_pool = ? AND object_type = ? AND object_id = ?"
    end

    define(:mysql_claim_target_activation, backend: :mysql, description: "Probe the unified target activation queue for one claimable candidate in this worker pool.") do |store, filter_sql:|
      <<~SQL.chomp
        SELECT * FROM #{table(store, "target_activations")} FORCE INDEX (#{index_name(store, "target_activations", "claim")})
        WHERE worker_pool = ?
          AND queue_available_at <= ?
          #{filter_sql}
        ORDER BY queue_available_at, created_at
        LIMIT 1
        FOR UPDATE SKIP LOCKED
      SQL
    end

    define(:mysql_claim_selected_target_activation, backend: :mysql, description: "Attach this worker lease to the selected target activation.") do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "target_activations")}
        SET status = 'running', locked_by = ?, locked_until = DATE_ADD(NOW(6), INTERVAL ? MICROSECOND), updated_at = NOW(6)
        WHERE worker_pool = ? AND target_kind = ? AND target_type = ? AND target_id = ?
      SQL
    end

    define(:mysql_lock_target_activation_for_completion, backend: :mysql, description: "Lock an owned target activation before reconciliation.") do |store|
      <<~SQL.chomp
        SELECT 1 FROM #{table(store, "target_activations")}
        WHERE worker_pool = ? AND target_kind = ? AND target_type = ? AND target_id = ?
          AND status = 'running' AND locked_by = ?
          AND locked_until >= NOW(6)
        FOR UPDATE
      SQL
    end

    define(:mysql_lock_owned_workflow_for_update, backend: :mysql) do |store|
      <<~SQL.chomp
        SELECT locked_until
        FROM #{table(store, "workflows")}
        WHERE id = ? AND status = 'running' AND locked_by = ? AND locked_until >= NOW(6)
        FOR UPDATE
      SQL
    end

    define(:mysql_cancel_waiting_steps_for_workflow, backend: :mysql) do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "steps")}
        SET status = 'canceled', error = 'workflow cancellation requested', updated_at = NOW(6)
        WHERE workflow_id = ? AND status = 'waiting'
      SQL
    end

    define(:mysql_cancel_waiting_step_attempts_for_workflow, backend: :mysql) do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "step_attempts")}
        SET status = 'canceled', error = 'workflow cancellation requested', completed_at = NOW(6)
        WHERE workflow_id = ? AND status = 'waiting'
      SQL
    end

    define(:mysql_cancel_live_steps_for_workflow, backend: :mysql) do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "steps")}
        SET status = 'canceled', error = 'workflow cancellation requested', updated_at = NOW(6)
        WHERE workflow_id = ? AND status IN ('scheduled', 'running', 'waiting')
      SQL
    end

    define(:mysql_cancel_live_step_attempts_for_workflow, backend: :mysql) do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "step_attempts")}
        SET status = 'canceled', error = 'workflow cancellation requested', completed_at = NOW(6)
        WHERE workflow_id = ? AND status IN ('running', 'waiting')
      SQL
    end

    define(:mysql_fail_live_steps_for_workflow, backend: :mysql) do |store|
      # Failing a workflow turns any actively-running step into a 'failed' step
      # that carries the workflow's error. Scheduled and waiting steps stay on
      # the cancel cleanup path — they never observed the error, so 'canceled'
      # is the truer post-condition.
      <<~SQL.chomp
        UPDATE #{table(store, "steps")}
        SET status = 'failed', error = ?, updated_at = NOW(6)
        WHERE workflow_id = ? AND status = 'running'
      SQL
    end

    define(:mysql_fail_live_step_attempts_for_workflow, backend: :mysql) do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "step_attempts")}
        SET status = 'failed', error = ?, completed_at = NOW(6)
        WHERE workflow_id = ? AND status = 'running'
      SQL
    end

    define(:mysql_lock_inbox_message_for_worker, backend: :mysql) do |store|
      <<~SQL.chomp
        SELECT * FROM #{table(store, "inbox")}
        WHERE id = ? AND status = 'running' AND locked_by = ? AND locked_until >= NOW(6)
        FOR UPDATE
      SQL
    end

    define(:mysql_lock_inbox_message, backend: :mysql) do |store|
      "SELECT * FROM #{table(store, "inbox")} WHERE id = ? FOR UPDATE"
    end

    # worker_pool is routing metadata, not identity — on conflict the clause leaves it at the first
    # writer's value so the routing pool for a target activation is fixed at creation time.
    define(:mysql_upsert_target_activation, backend: :mysql, description: "Create or refresh a target activation wakeup.") do |store|
      <<~SQL.chomp
        INSERT INTO #{table(store, "target_activations")} (worker_pool, target_kind, target_type, target_id, status, ready_at)
        VALUES (?, ?, ?, ?, 'pending', ?)
        ON DUPLICATE KEY UPDATE status = IF(status = 'running', status, 'pending'), ready_at = LEAST(ready_at, VALUES(ready_at)), updated_at = NOW(6)
      SQL
    end

    define(:mysql_delete_target_activation, backend: :mysql, description: "Delete a target activation with no claimable mailbox head.") do |store|
      "DELETE FROM #{table(store, "target_activations")} WHERE worker_pool = ? AND target_kind = ? AND target_type = ? AND target_id = ?"
    end

    # Explicit rearm/reconcile writes are scoped to the activation's routing
    # pool; a caller from another pool must not clear an active lease.
    define(:mysql_set_target_activation_pending, backend: :mysql, description: "Return a target activation to pending at the chosen ready time.") do |store|
      <<~SQL.chomp
        INSERT INTO #{table(store, "target_activations")} (worker_pool, target_kind, target_type, target_id, status, ready_at)
        VALUES (?, ?, ?, ?, 'pending', ?)
        ON DUPLICATE KEY UPDATE
          status = IF(worker_pool = VALUES(worker_pool), 'pending', status),
          ready_at = IF(worker_pool = VALUES(worker_pool), VALUES(ready_at), ready_at),
          locked_by = IF(worker_pool = VALUES(worker_pool), NULL, locked_by),
          locked_until = IF(worker_pool = VALUES(worker_pool), NULL, locked_until),
          updated_at = IF(worker_pool = VALUES(worker_pool), NOW(6), updated_at)
      SQL
    end

    # worker_pool is routing metadata, not identity — INSERT IGNORE on conflict keeps the first
    # writer's value so the routing pool for a mailbox is fixed at creation time.
    define(:mysql_insert_mailbox_sequence, backend: :mysql, description: "Create the mailbox sequence row if it does not exist.") do |store|
      <<~SQL.chomp
        INSERT IGNORE INTO #{table(store, "mailbox_sequences")} (worker_pool, target_kind, target_type, target_id, last_sequence)
        VALUES (?, ?, ?, ?, 0)
      SQL
    end

    define(:mysql_mailbox_sequence_for_update, backend: :mysql, description: "Lock the mailbox sequence row before assigning the next message number.") do |store|
      <<~SQL.chomp
        SELECT worker_pool, last_sequence
        FROM #{table(store, "mailbox_sequences")}
        WHERE target_kind = ? AND target_type = ? AND target_id = ?
        FOR UPDATE
      SQL
    end

    define(:mysql_update_mailbox_sequence, backend: :mysql, description: "Persist the next mailbox sequence number.") do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "mailbox_sequences")}
        SET last_sequence = ?, updated_at = NOW(6)
        WHERE target_kind = ? AND target_type = ? AND target_id = ?
      SQL
    end

    define(:mysql_existing_inbox_message_for_idempotency, backend: :mysql, description: "Find an existing inbox message for an idempotent command.") do |store|
      <<~SQL.chomp
        SELECT id, worker_pool, target_kind, target_type, target_id, status, ready_at, shape_hash
        FROM #{table(store, "inbox")}
        WHERE idempotency_hash = ?
        FOR UPDATE
      SQL
    end

    define(:mysql_lock_workflow_for_update, backend: :mysql, description: "Lock a workflow row before a dependent durable mutation.") do |store|
      "SELECT * FROM #{table(store, "workflows")} WHERE id = ? FOR UPDATE"
    end

    define(:mysql_insert_inbox_message, backend: :mysql, description: "Insert a durable inbox message with serialized payload.") do |store|
      <<~SQL.chomp
        INSERT INTO #{table(store, "inbox")} (
        id, worker_pool, target_kind, target_type, target_id, sequence, message_kind, method_name,
        operation_id, idempotency_key, idempotency_hash, shape_hash, payload, status, ready_at, max_attempts
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'pending', ?, ?)
      SQL
    end

    define(:mysql_inbox_claim_rows_for_update, backend: :mysql, description: "Lock claimable inbox messages for a single target mailbox.") do |store, limit:|
      <<~SQL.chomp
        SELECT *
        FROM #{table(store, "inbox")}
        WHERE worker_pool = ? AND target_kind = ? AND target_type = ? AND target_id = ?
          AND status IN ('pending', 'failed', 'running', 'dead_lettered')
        ORDER BY sequence
        LIMIT #{Integer(limit)}
        FOR UPDATE
      SQL
    end

    define(:mysql_inbox_head_for_update, backend: :mysql, description: "Lock the current mailbox head for activation reconciliation.") do |store|
      <<~SQL.chomp
        SELECT *
        FROM #{table(store, "inbox")}
        WHERE worker_pool = ? AND target_kind = ? AND target_type = ? AND target_id = ?
          AND status IN ('pending', 'failed', 'running', 'dead_lettered')
        ORDER BY sequence
        LIMIT 1
        FOR UPDATE
      SQL
    end

    define(:mysql_inbox_head_metadata_for_update, backend: :mysql, description: "Lock current mailbox head metadata for activation reconciliation.") do |store|
      <<~SQL.chomp
        SELECT id, status, ready_at, locked_until
        FROM #{table(store, "inbox")}
        WHERE worker_pool = ? AND target_kind = ? AND target_type = ? AND target_id = ?
          AND status IN ('pending', 'failed', 'running', 'dead_lettered')
        ORDER BY sequence
        LIMIT 1
        FOR UPDATE
      SQL
    end

    define(:mysql_mark_inbox_row_running, backend: :mysql, description: "Attach this worker lease to an inbox message.") do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "inbox")}
        SET status = 'running', attempts = attempts + 1, locked_by = ?, locked_until = DATE_ADD(NOW(6), INTERVAL ? MICROSECOND), updated_at = NOW(6)
        WHERE id = ?
      SQL
    end

    define(:mysql_complete_inbox_message, backend: :mysql, description: "Mark an inbox message completed with serialized result.") do |store|
      "UPDATE #{table(store, "inbox")} SET status = 'completed', result = ?, error = NULL, locked_by = NULL, locked_until = NULL, completed_at = NOW(6), updated_at = NOW(6) WHERE id = ?"
    end

    define(:mysql_fail_inbox_message, backend: :mysql, description: "Mark an inbox message failed.") do |store|
      "UPDATE #{table(store, "inbox")} SET status = CASE WHEN max_attempts IS NOT NULL AND attempts >= max_attempts THEN 'dead_lettered' ELSE 'failed' END, error = ?, locked_by = NULL, locked_until = NULL, dead_lettered_at = CASE WHEN max_attempts IS NOT NULL AND attempts >= max_attempts THEN NOW(6) ELSE dead_lettered_at END, updated_at = NOW(6) WHERE id = ?"
    end

    define(:mysql_retry_inbox_message, backend: :mysql, description: "Schedule a failed inbox message for retry.") do |store|
      "UPDATE #{table(store, "inbox")} SET status = 'pending', error = ?, ready_at = ?, locked_by = NULL, locked_until = NULL, updated_at = NOW(6) WHERE id = ?"
    end

    define(:mysql_dead_letter_inbox_message, backend: :mysql, description: "Permanently dead-letter an inbox message.") do |store|
      "UPDATE #{table(store, "inbox")} SET status = 'dead_lettered', error = ?, locked_by = NULL, locked_until = NULL, dead_lettered_at = NOW(6), updated_at = NOW(6) WHERE id = ?"
    end

    define(:mysql_update_latest_attempt, backend: :mysql, description: "Mirror the latest command outcome onto its latest step attempt.") do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "step_attempts")}
        SET status = ?, result = ?, error = ?, completed_at = NOW(6)
        WHERE workflow_id = ? AND position = ? AND status IN ('running', 'waiting')
        ORDER BY started_at DESC
        LIMIT 1
      SQL
    end

    define(:mysql_due_object_wakeups, backend: :mysql, description: "Lock due durable object wakeups in a bounded batch.") do |store, limit:|
      <<~SQL.chomp
        SELECT *
        FROM #{table(store, "object_wakeups")}
        WHERE wake_at <= ?
        ORDER BY wake_at, created_at
        LIMIT #{Integer(limit)}
        FOR UPDATE SKIP LOCKED
      SQL
    end

    define(:mysql_insert_workflow_history_at, backend: :mysql, description: "Append a workflow replay history event at a Ruby-supplied event index.") do |store|
      <<~SQL.chomp
        INSERT INTO #{table(store, "workflow_history")} (workflow_id, event_index, kind, command_id, name, attempt_id, payload, error)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
      SQL
    end

    define(:mysql_workflow_history_for, backend: :mysql, description: "Read workflow history events in replay order.") do |store|
      "SELECT * FROM #{table(store, "workflow_history")} WHERE workflow_id = ? ORDER BY event_index"
    end

    define(:mysql_last_workflow_history_for, backend: :mysql, description: "Read the highest-indexed history row for out-of-band index allocation.") do |store|
      "SELECT event_index FROM #{table(store, "workflow_history")} WHERE workflow_id = ? ORDER BY event_index DESC LIMIT 1"
    end

    define(:mysql_workflow_history_count_for, backend: :mysql, description: "Count workflow history events for the replay guard.") do |store|
      "SELECT COUNT(*) AS count FROM #{table(store, "workflow_history")} WHERE workflow_id = ?"
    end

    define(:mysql_inbox_message, backend: :mysql, description: "Read one inbox message by id.") do |store|
      "SELECT * FROM #{table(store, "inbox")} WHERE id = ?"
    end

    define(:mysql_inbox_messages_for, backend: :mysql, description: "Read inbox messages for one target mailbox.") do |store|
      <<~SQL.chomp
        SELECT * FROM #{table(store, "inbox")}
        WHERE target_kind = ? AND target_type = ? AND target_id = ?
        ORDER BY sequence
      SQL
    end

    define(:mysql_inbox_messages_for_worker_pool, backend: :mysql, description: "Read inbox messages for one worker-pool target mailbox.") do |store|
      <<~SQL.chomp
        SELECT * FROM #{table(store, "inbox")}
        WHERE worker_pool = ? AND target_kind = ? AND target_type = ? AND target_id = ?
        ORDER BY sequence
      SQL
    end

    define(:mysql_target_activation, backend: :mysql, description: "Read a target activation by worker pool and target key.") do |store|
      "SELECT * FROM #{table(store, "target_activations")} WHERE worker_pool = ? AND target_kind = ? AND target_type = ? AND target_id = ?"
    end

    # SQLite-specific upsert variants. The SqliteStore resolves every other query
    # by falling back to its :mysql_* sibling and translating the rendered SQL
    # (NOW(6) -> dura_now(), DATE_ADD -> +, FOR UPDATE/FORCE INDEX stripped,
    # INSERT IGNORE -> INSERT OR IGNORE, LEAST/GREATEST -> MIN/MAX). The six
    # upserts below cannot be regex-translated because ON DUPLICATE KEY UPDATE
    # needs an explicit conflict target and VALUES()/IF() rewrites, so they are
    # written directly in SQLite dialect. dura_now() is the per-connection UDF
    # returning the store's integer clock.
    define(:sqlite_upsert_step_running, backend: :sqlite) do |store|
      <<~SQL.chomp
        INSERT INTO #{table(store, "steps")} (workflow_id, position, name, status, started_at, updated_at)
        VALUES (?, ?, ?, 'running', dura_now(), dura_now())
        ON CONFLICT(workflow_id, position) DO UPDATE SET status = 'running', error = NULL, started_at = COALESCE(started_at, dura_now()), updated_at = dura_now()
      SQL
    end

    define(:sqlite_upsert_waiting_step, backend: :sqlite) do |store|
      <<~SQL.chomp
        INSERT INTO #{table(store, "steps")} (workflow_id, position, name, status, result, started_at, updated_at)
        VALUES (?, ?, ?, 'waiting', ?, dura_now(), dura_now())
        ON CONFLICT(workflow_id, position) DO UPDATE SET status = 'waiting', result = excluded.result, error = NULL, updated_at = dura_now()
      SQL
    end

    define(:sqlite_save_object_state, backend: :sqlite) do |store|
      <<~SQL.chomp
        INSERT INTO #{table(store, "durable_objects")} (worker_pool, object_type, object_id, state)
        VALUES (?, ?, ?, ?)
        ON CONFLICT(object_type, object_id) DO UPDATE SET state = excluded.state, updated_at = dura_now()
      SQL
    end

    define(:sqlite_upsert_object_wakeup, backend: :sqlite) do |store|
      <<~SQL.chomp
        INSERT INTO #{table(store, "object_wakeups")} (worker_pool, object_type, object_id, name, wake_at, payload)
        VALUES (?, ?, ?, ?, ?, ?)
        ON CONFLICT(worker_pool, object_type, object_id, name) DO UPDATE SET wake_at = excluded.wake_at, payload = excluded.payload, updated_at = dura_now()
      SQL
    end

    define(:sqlite_upsert_target_activation, backend: :sqlite) do |store|
      <<~SQL.chomp
        INSERT INTO #{table(store, "target_activations")} (worker_pool, target_kind, target_type, target_id, status, ready_at)
        VALUES (?, ?, ?, ?, 'pending', ?)
        ON CONFLICT(target_kind, target_type, target_id) DO UPDATE SET status = CASE WHEN status = 'running' THEN status ELSE 'pending' END, ready_at = MIN(ready_at, excluded.ready_at), updated_at = dura_now()
      SQL
    end

    define(:sqlite_set_target_activation_pending, backend: :sqlite) do |store|
      <<~SQL.chomp
        INSERT INTO #{table(store, "target_activations")} (worker_pool, target_kind, target_type, target_id, status, ready_at)
        VALUES (?, ?, ?, ?, 'pending', ?)
        ON CONFLICT(target_kind, target_type, target_id) DO UPDATE SET status = 'pending', ready_at = excluded.ready_at, locked_by = NULL, locked_until = NULL, updated_at = dura_now()
        WHERE worker_pool = excluded.worker_pool
      SQL
    end

    define(:sqlite_wake_parent_workflow_if_child_terminal, backend: :sqlite) do |store|
      workflows = table(store, "workflows")
      <<~SQL.chomp
        UPDATE #{workflows}
        SET next_run_at = ?, updated_at = ?
        WHERE id = (
          SELECT child.parent_workflow_id
          FROM #{workflows} AS child
          WHERE child.id = ?
            AND child.child_origin_kind = 'workflow'
            AND (child.status IN ('completed', 'canceled', 'terminated') OR (child.status = 'failed' AND child.next_run_at IS NULL))
        )
          AND status = 'waiting'
      SQL
    end

    # Standard SQLite builds do not support UPDATE ... ORDER BY ... LIMIT, so the
    # two "latest attempt" writers select the target primary key via an ordered
    # subquery and update by id. Param order matches the :mysql_* siblings (the
    # WHERE-clause binds move into the subquery unchanged).
    define(:sqlite_update_latest_attempt, backend: :sqlite) do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "step_attempts")}
        SET status = ?, result = ?, error = ?, completed_at = dura_now()
        WHERE id = (
          SELECT id FROM #{table(store, "step_attempts")}
          WHERE workflow_id = ? AND position = ? AND status IN ('running', 'waiting')
          ORDER BY started_at DESC, id DESC
          LIMIT 1
        )
      SQL
    end

    define(:sqlite_heartbeat_latest_attempt, backend: :sqlite) do |store|
      <<~SQL.chomp
        UPDATE #{table(store, "step_attempts")}
        SET heartbeat_cursor = ?
        WHERE id = (
          SELECT id FROM #{table(store, "step_attempts")}
          WHERE workflow_id = ? AND position = ? AND status = 'running'
          ORDER BY started_at DESC, id DESC
          LIMIT 1
        )
      SQL
    end

    define(:sqlite_insert_workflow_history_at, backend: :sqlite) do |store|
      <<~SQL.chomp
        INSERT INTO #{table(store, "workflow_history")} (workflow_id, event_index, kind, command_id, name, attempt_id, payload, error)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
      SQL
    end

    # No :sqlite_claim_object_lease override: the object-claim statements
    # (:mysql_ensure_object_row, the :mysql_claim_uncolocated_object_lease fast
    # path, and the cold-path :mysql_claim_object_lease_lock +
    # :mysql_claim_object_lease) translate cleanly through #translate_to_sqlite
    # (INSERT IGNORE → INSERT OR IGNORE, DATE_ADD(NOW(6), INTERVAL n MICROSECOND)
    # → dura_now()-based arithmetic, `colocated_owner_object_type IS NULL` is
    # plain SQL). SQLite needs no CLIENT_FOUND_ROWS workaround — `db.changes`
    # reports the actual matched-and-updated count, so the same UPDATE-WHERE
    # win/loss signal applies on both the fast and cold paths.
  end
end
