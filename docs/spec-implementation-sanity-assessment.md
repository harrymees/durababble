# Spec/implementation sanity assessment

This report compares the durable-execution contract in `docs/spec.md` and `docs/content/internals/architecture.md` with the current Ruby implementation, signatures, tests, and formal model. It is an assessment artifact only: it does not change the contract or implementation.

## Summary

Durababble is no longer a tiny prototype with a speculative spec pasted ahead of the code. Large parts of the current contract are implemented and exercised: workflow starts and handles, child workflows, durable object commands and wakes, unified inbox routing, workflow/object streams, Paquito binary storage, history limits, MySQL/PostgreSQL backend conformance, deterministic scheduling checks, and the Alloy/sigil workflow all have concrete code and tests.

The remaining divergence is concentrated in four areas:

- Spec-only public contracts that are described as current but have no corresponding API or storage shape.
- Implementation-only support surfaces that are intentionally outside the public contract but are easy to mistake for supported behavior.
- Docs-to-docs inconsistencies where one page correctly calls something prototype/future work while `docs/spec.md` still phrases it as a hard requirement.
- Formal model coverage that tracks core workflow/inbox invariants, but not some newer spec families such as patch markers, child workflow metadata, object wakes, and streaming RPC.

## Spec-Only

### Workflow patch markers

`docs/spec.md` defines `patched(patch_id)` and `deprecate_patch(patch_id)` as current workflow code-evolution APIs, including marker history persistence, replay behavior, admin/observability exposure, crash behavior, and a required test matrix. The implementation has no public `patched` or `deprecate_patch` methods in `lib/`, no RBS entries in `sig/durababble.rbs`, no patch-marker store methods or migration columns, and no tests with those names beyond the spec text. The only `patch` references in Ruby are the internal `AsyncTaskWorkflowContextPatch`, which is unrelated. Evidence: `docs/spec.md:327`, `docs/spec.md:645`, `docs/spec.md:679`, `docs/spec.md:698`, `lib/durababble/workflow.rb`, `sig/durababble.rbs`.

Suggested unification: either implement patch markers end-to-end as a durable command-history family, or reclassify the spec section and guarantee/crash/test rows as target work rather than current contract.

### Top-level idempotent workflow starts

The spec says every durable public entry point accepts `idempotency_key:`, explicitly including workflow starts, and says idempotent starts scope keys to worker pool, workflow class, operation kind, and argument fingerprint. The current top-level `Workflow.enqueue` and `Workflow.start` signatures accept the keyword but reject it unless the call occurs inside workflow execution or a durable object command; outside workflow execution, deduplication is workflow-id based through `WorkflowAlreadyExists`. Evidence: `docs/spec.md:87`, `docs/spec.md:392`, `lib/durababble/workflow.rb:83`, `lib/durababble/workflow.rb:114`, `lib/durababble/workflow.rb:125`, `lib/durababble/workflow.rb:156`.

Suggested unification: either add real top-level idempotency-key storage/shape checking for workflow starts, or narrow the spec to say top-level start idempotency is expressed by caller-provided workflow ids while `idempotency_key:` is only valid for workflow/object-origin child starts.

### Durable object management APIs

The spec says current durable object management APIs are limited to `list`, `find`, `cancel`, `destroy!`, `evict`, and explicit `relocate_worker_pool`. Those public APIs do not appear in `Durababble::DurableObject`, `Durababble::DurableObjectRef`, or the RBS surface. There is an internal `ObjectStreamHost#evict!`, but that is a residency-host helper, not the advertised durable-object management API. Evidence: `docs/spec.md:160`, `lib/durababble/durable_object.rb:35`, `lib/durababble/durable_object.rb:400`, `sig/durababble.rbs`.

Suggested unification: describe the management APIs as future operator work until they exist, or implement a clear public management surface with persistence, authorization expectations, and tests.

### Sticky placement lease tokens and relocation

`docs/spec.md` describes every acquired lease writing a fresh `lease_token`, a `LeaseRenewer` refreshing by token, cache eviction on token-related events, and explicit `relocate_worker_pool` regional failover. The storage migrations and hot queries use `locked_by` plus `locked_until`; there is no `lease_token` column or token-checked renewal path. Object residency renewal is implemented by `ObjectStreamHost`, and workflow/object leases are fenced by the full worker identity and deadline. Evidence: `docs/spec.md:482`, `docs/spec.md:489`, `docs/spec.md:491`, `lib/durababble/store/mysql_migrations.rb`, `lib/durababble/store/postgres_migrations.rb`, `lib/durababble/store_queries.rb`, `lib/durababble/object_stream_host.rb`.

Suggested unification: align the sticky-placement section with the implemented `locked_by`/`locked_until` fencing model, or add token columns and token-aware renewers if the token model is still the intended contract.

### Operational integrations: Bugsnag, slow-step warnings, circuit breakers, richer health metrics

The observability section requires Bugsnag/error integration, slow-step warnings, routing/RPC server health metrics, and a typed `Durababble::CircuitBreakerOpen` database circuit breaker. The implementation has OpenTelemetry-oriented `Durababble::Observability` spans and metrics, but no `CircuitBreakerOpen` error class, Bugsnag integration, slow-step warning subsystem, or explicit RPC server saturation/drop metrics. `docs/content/internals/architecture.md` presents a smaller implemented metric list and marks some metrics as future/reserved, which conflicts with `docs/spec.md` treating these as requirements. Evidence: `docs/spec.md:589`, `docs/spec.md:598`, `docs/spec.md:601`, `docs/spec.md:683`, `docs/content/internals/architecture.md:184`, `docs/content/internals/architecture.md:195`, `lib/durababble/observability.rb`, `lib/durababble.rb`.

Suggested unification: split current observability guarantees from desired production hardening, and only keep requirements in the contract when they have error types, callsites, and tests.

### Formal model is narrower than the current spec

The spec says the Alloy model covers workflow state, leases, storage rows, waits/signals, fences, outbox, target activations, and FIFO inbox command rows. That is broadly true for the core rows, and sigil drift is enforced by `test/durababble/formal_sigil_drift_test.rb`. However, the model does not currently include patch markers, child workflow origin columns/cancellation policy, object wake rows, payload limits, or streaming RPC ownership behavior, even though those appear in the spec guarantee/crash/testing matrices. Evidence: `docs/spec.md:17`, `docs/spec.md:604`, `formal/workflow_storage.als:1`, `formal/workflow_storage.als:1046`, `test/durababble/formal_sigil_drift_test.rb:9`.

Suggested unification: either narrow the spec's model claim to the invariants actually modeled, or extend the Alloy model and sigil set to cover newer durable contracts.

## Implementation-Only

### Test-only SQLite store

The public docs say SQLite is not supported and `Store.from_active_record` rejects unsupported adapters. The implementation nevertheless ships `Durababble::SqliteStore` and SQLite query variants, but its file header and test backend helper explicitly say it is test-only, single-serialized-connection infrastructure for DST/conformance rather than production support. Evidence: `docs/content/install.md:22`, `lib/durababble/store.rb:71`, `lib/durababble/store/sqlite.rb:9`, `test/support/store_backends.rb:106`.

Suggested unification: keep this implementation-only, but mention in testing/DST docs that SQLite exists only as a harness store and is not a supported adapter. Avoid including it in public API docs or supported database lists.

### Store and query internals are public-looking

Many `Store` methods are public Ruby methods because the adapters share orchestration through inheritance, including low-level inbox, target activation, outbox, lease release, and workflow-history operations. The spec correctly presents `Store#migrate!` and high-level durable behavior, not these methods as user-facing API. Evidence: `lib/durababble/store.rb:214`, `lib/durababble/store.rb:223`, `lib/durababble/store/sql_common.rb`, `docs/spec.md:410`.

Suggested unification: leave these APIs internal unless the project wants a supported operator API. If they remain internal, generated/reference docs should avoid exposing them as stable user methods.

### Documentation advertises a Reference page that is empty

README links a docs-site Reference page as if it is useful navigation, but `docs/content/reference.md` is still a TODO. This is not an implementation behavior mismatch, but it is an implementation/docs-site mismatch because the repository orientation claims the docs site covers reference material. Evidence: `README.md:5`, `README.md:18`, `docs/content/reference.md:8`.

Suggested unification: either fill the reference page with the current public API surface or remove/soften the README navigation entry until the page exists.

## Divergences

### Object stream fallback behavior is inconsistent across spec and implementation comments

`docs/spec.md` says a plain object-stream consumer with no live owner and no local residency host falls back to a latest-state snapshot. The implementation explicitly does not serve a snapshot in that lane: `DurableObjectRef#open_object_stream` upserts a target activation, polls for a worker to claim the object lease, and raises `NoActiveLease` on timeout. This behavior is more consistent with the single-owner object model, but it diverges from the spec text. Evidence: `docs/spec.md:150`, `lib/durababble/durable_object.rb:471`, `lib/durababble/durable_object.rb:529`.

Suggested unification: update the object-stream spec to match the implemented pull-to-owner behavior, or deliberately reintroduce snapshot fallback with tests that prove it cannot violate single-resident semantics.

### Architecture says cancellation metrics are reserved after cancellation exists

The architecture page's primary metrics table says workflow cancellation metrics are reserved until the cancel API lands, but cooperative cancellation and termination are implemented and documented in the spec and workflow handle. This appears to be stale wording rather than runtime drift. Evidence: `docs/content/internals/architecture.md:199`, `docs/spec.md:303`, `lib/durababble/workflow.rb:502`.

Suggested unification: update the architecture metrics description to reflect the current cancellation API and whatever metric coverage is actually emitted.

### Architecture path in ticket guidance is stale

The ticket guidance requested `docs/architecture.md`, but the repository stores architecture at `docs/content/internals/architecture.md`, and README points to that path. This caused no implementation risk, but it is a navigation inconsistency for future assessment work. Evidence: `README.md:20`, `docs/content/internals/architecture.md:1`.

Suggested unification: if external workflow templates still mention `docs/architecture.md`, update them to the docs-site path or add a short redirect file.

## Areas that are mostly aligned

- Workflow public helpers, handles, cancellation, termination, commands, streams, direct waits, child workflows, and durable handle RPCs have matching implementation surfaces in `Workflow`, `WorkflowRef`, `WorkflowExecution`, and tests.
- Durable object `at`/`handle`/`tell`, exposed commands, transient reads, object streams, command idempotency, named wakes, object-origin child starts, and command-only workflow starts are implemented and tested.
- Storage is consistently Paquito/binary for runtime values; migrations use `bytea` on PostgreSQL/YSQL and blob-compatible columns on MySQL/MariaDB.
- The unified inbox and target-activation model is present in store queries, workers, tests, DST scenarios, and the Alloy model.
- MySQL/MariaDB and PostgreSQL/YSQL are the public supported backends; SQLite is isolated as test-only infrastructure.
- The explicit migration responsibility described in the spec and architecture matches `Store.connect`/`Store.from_active_record` plus application-owned `migrate!`; runtime class helpers do not auto-migrate.

## Recommendations

1. Treat `docs/spec.md` as a current contract only where a public API, store shape, RBS surface, and tests exist. Move unimplemented production hardening and operator tools into "target work" language.
2. Decide whether patch markers are in scope for the current prototype. They are the biggest spec-only correctness feature because the spec includes API, crash, guarantee, and testing commitments with no implementation.
3. Clarify idempotency wording: distinguish workflow-id deduplication for top-level starts from `idempotency_key:` deduplication for inbox-backed commands and child starts.
4. Keep the SQLite store documented only as test harness infrastructure, since the implementation itself correctly prevents `Store.connect`/`from_active_record` from making it a supported adapter.
5. Refresh docs navigation and the empty reference page so repository orientation does not imply missing documentation is complete.
6. Expand the Alloy model only for invariants the team wants to keep proving formally; otherwise, narrow the spec language so formal coverage is not overstated.
