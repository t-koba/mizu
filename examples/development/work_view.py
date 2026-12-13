"""Project declared work messages into one current item view.

The CLI is an operator-only userland proof, not a product command or runtime path::

    python3 examples/development/work_view.py PROJECT [--pages N] [--status STATE]
    python3 examples/development/work_view.py PROJECT --catalog [--pages N] [--item WI_ID]
    python3 examples/development/work_view.py PROJECT --catalog-summary [--pages N] [--item WI_ID]
    python3 examples/development/work_view.py PROJECT --item WI_ID [--deliveries [--deliveries-for PRINCIPAL | --delivery-audit]]
    python3 examples/development/work_view.py PROJECT --item WI_ID --object-wait-liveness
    python3 examples/development/work_view.py PROJECT --item WI_ID --object-wait-resolution-plan
    python3 examples/development/work_view.py PROJECT --item WI_ID --outside-fact-liveness
    python3 examples/development/work_view.py PROJECT --item WI_ID --outside-fact-resolution-plan
    python3 examples/development/work_view.py PROJECT --item WI_ID --code-change-resolution-plan --current-snapshot SNAPSHOT_ID
    python3 examples/development/work_view.py PROJECT --item WI_ID --wait-results
    python3 examples/development/work_view.py PROJECT --item WI_ID --open-requests [--pages N]
    python3 examples/development/work_view.py PROJECT --open-request-result REQUEST_ID
    python3 examples/development/work_view.py PROJECT --global-delivery-audit [--pages N] [--summary-only]
    python3 examples/development/work_view.py PROJECT --global-delivery-audit --audit-limit N [--audit-cursor TOKEN]
    python3 examples/development/work_view.py PROJECT [--pages N] --inventory-summary
    python3 examples/development/work_view.py PROJECT --changes [--change-cursor TOKEN] [--limit N] [--integrity-audit]

``--pages`` defaults to 64 and bounds full-history reads. The default and
``--inventory-summary`` views accept larger positive budgets when explicitly
requested; catalog, catalog-summary and one-shot global-delivery-audit accept 1-64. ``--status``
filters fully replayed full-history views to one of
``open``, ``doing``, ``blocked``, ``done``, ``dropped`` or ``continued``;
``--item`` uses the work queue's exact item index to replay one thread, or with
``--catalog`` or ``--catalog-summary`` filters candidate diagnostics to that exact item.
``--catalog`` uses indexed candidate and activation queries to report validated
active, stale, and incomplete catalog evidence without scanning the global
``work`` queue. Each indexed query is consistently paged/bounded, but separate
catalog, activation, and exact work-thread observations are not one atomic
snapshot and can span concurrent changes; counts/evidence can become stale or
omit a newly completed candidate, so rerun before acting. Its output always sets
``source_coverage_proved`` to false: ``coverage_incomplete`` describes only
discovered catalog gaps, not missing source items. Item-scoped catalog output
reports only indexed evidence for the requested ID; absence does not prove that
the source or queue lacks that item. Use
``verify_work_conversion.py --catalog-coverage`` for the separate source-bound
check. ``--catalog-summary`` reuses the same bounded indexed evidence and
validation as ``--catalog`` but returns only a compact ``catalog_summary`` with
the same ``catalog_scope``/``item_filter`` markers, ``active_count``/``stale_count``/
``incomplete_count``, sorted ``incomplete_reasons`` counts, ``page_limit`` (the
per-query ``--pages`` bound, not pages consumed), ``coverage_incomplete`` and
``source_coverage_proved`` set to false. Counts are catalog candidates, not
unique work items; the summary carries no per-candidate facts and claims no
source-queue completeness. Like ``--catalog``, it is not one atomic snapshot;
rerun before acting. ``--status`` cannot be combined with
``--item``, ``--catalog`` or ``--catalog-summary``; ``--catalog`` and
``--catalog-summary`` cannot be combined with each other or with
``--deliveries``; and ``--item`` cannot be combined with ``--pages`` unless
``--catalog``, ``--catalog-summary`` or ``--open-requests`` is selected. ``--changes`` cannot be combined with any other view flag or ``--pages``;
``--change-cursor`` and ``--limit`` require ``--changes``, and ``--integrity-audit``
requires ``--changes``. This read-only,
pre-cutover feed scans one bounded ``seq`` page per response and pins a fixed
high-water fence. In-progress pages resume with the native query continuation;
the versioned outer cursor carries the prior watermark, fence, content
generation, pinned view time, last sequence, continuation and limit. Completed
checkpoints retain the generation, so retroactive content changes between
polls fail closed; resync cannot repair a queue with expired gaps. Each row is
checked against a bounded exact ``body.item`` scope query and emitted only when
it is the item's latest event in the window. Selected threads and work-queue
dependencies replay through the same fence and pinned visibility time; rows
that become due after that time fail closed. Other queue facts are validated
when needed but are not one atomic cross-queue snapshot. Output contains only
the validated current projection, including terminal items. ``has_more``
tracks sequence pagination even when a page coalesces to no items, and
``window_complete`` marks exhaustion. Coverage is page-local, never source-wide;
the outer cursor is advisory/unauthenticated, and the store-backed
``mizu work-items --changes`` remains authoritative. No parity or cutover is
claimed. ``--changes --integrity-audit`` reuses the same fixed-fence cursor and
bounded page scan through one shared bounded page/cursor implementation with an
explicit integrity-audit mode but, instead of emitting current projections,
validates each latest item thread independently: only per-item thread replay
validation failures are collected as thread validation failures (never labeled
proven corruption) while the scan continues with the other latest items in the
page. Malformed or incomplete global pages, cursor or generation changes,
fence/query-coherence failures, and other page-level evidence failures still
refuse the whole report without partial output, as does a typed fence failure
observed inside a per-item replay. The report carries only page-local
``checked``/``validated``/``failed`` item ids with bounded error diagnostics,
``source_coverage_proved`` false, no consistency claim, and the same
``next_cursor``/``window_complete`` for resumption.
``--open-requests`` requires one ``--item`` and
uses the exact ``work_open_requests.body.item`` index, with an exhaustive
stable-view query bounded by ``--pages`` (default 64, maximum 64). It lists
request ids and validated deterministic result summaries, plus the current
revision/status from the exact replayed item thread when present. A missing
thread is only ``thread_found: false``/``current: null`` at this read, not proof
of source absence. A missing result is only ``not_present_at_read``, never
pending or source absence; current work state does not establish whether the
separate result was written. The request index query is non-consuming, but its
result point reads and work thread replay are not one atomic snapshot. Coverage is limited to that exact item index and selected thread; it
never proves source-wide request coverage.
``--open-request-result``
continues to inspect one exact request id. Each full-history budget page covers
at most 512 work rows through the
non-consuming public ``query_queue`` interface: at most 512 query pages per
budget page, each with up to 64 rows and subject to the 256 KiB response-byte
limit. This permits short byte-limited pages while bounding requests by the
row budget. The pages share one stable ``view_at`` and a coherent
cursor chain; an unfinished final page is a refusal, never a partial view.
The global query selects the kernel ``seq``, ``queue``, ``id``, ``author``,
``at``, ``removed`` and ``message`` fields, validates every row like the
indexed thread path (authenticated author, exact ``id``/``refs`` shape, no
removed, null or malformed rows), replays history in ``seq`` order and never
records delivery facts or changes work-item authority. The
``--item`` query uses the read-only ``Project`` and non-consuming indexed queue
queries; its JSON ``thread`` value contains the replayed item, exact selected
events and direct seal, or is null when a complete index query finds no thread.
It does not create queue-delivery facts. ``--deliveries`` requires ``--item``
and adds a top-level diagnostic alongside the unchanged thread output:
``{"project": ..., "thread": ..., "deliveries": {"actor": "operator",
"coverage": "selected_thread_events_only", "events": [{"id": ...,
"delivered": true|false}, ...]}}``. Only exact selected replay events are
covered (not the separately reported seal or superseded history). An absent
thread has an empty event list. Non-consuming indexed existence and
non-existence queries are chunked to at most 64 exact event sequences; each
query has at most 64 pages of up to 64 rows and a stable view time. The results
must cover the selected events exactly once. A read-only same-actor check of
each selected event by sequence must agree with the query partition. Removed,
missing, malformed or inconsistent evidence refuses the entire output; retry
from the beginning, not from a saved cursor. The queries are not an atomic
snapshot or evidence of other principals' activity, work status, terminal-event
acknowledgement or wait-result acknowledgement.
``--deliveries-for PRINCIPAL`` requires ``--deliveries`` (and thus the exact
``--item`` thread) and reports that named target's delivery facts for the same
exact selected events instead of the requester's own. This operator-only audit
is authorized only by the exact ``work`` queue's configured ``delivery_audit``
mapping for the requesting actor (for example ``operator = ["role:worker"]``);
both requester and target need queue ``read``. It uses the same bounded,
non-consuming, metadata-only exact id/seq ``deliveries``-relation lookups
anchored to ``body.item`` with a read-only target point-lookup cross-check.
Unauthorized, unreadable, or otherwise unavailable targets are never reported
as undelivered: the entire output is refused with no JSON. The audited output
adds explicit ``target`` and ``authorization`` labels:
``{"actor": "operator", "target": ..., "authorization": "delivery_audit",
"coverage": ..., "events": ...}``. ``--delivery-audit`` instead reports the
requester's own facts plus each configured authorized target for the same
selected thread; every target is preflighted and any unavailable target refuses
the whole report. Its coverage is limited to those configured targets and
selected thread events, never source-wide delivery or acknowledgement evidence.
Without either audit option only the requester's own facts are reported and no
cross-principal visibility occurs.
By default ``--global-delivery-audit`` is an operator-only mode over the complete
bounded full-history replay with a 1-64 ``--pages`` budget (it bounds the same
``read_global_messages`` history as the default global view). It replays that full history in ``seq``
order with the same validation as the global view, then reports exact
per-event delivery facts for the requester plus every configured authorized
``delivery_audit`` target for that same replayed history. Output keeps the
replayed ``items`` alongside ``global_deliveries``:
``{"project": ..., "items": [...], "global_deliveries": {"actor":
"operator", "authorization": "delivery_audit", "coverage":
"replayed_history_events_only", "source_coverage_proved": false,
"replay_page_budget": N, "replay_event_count": M, "events": [{"item": ...,
"id": ..., "delivered": true|false}], "targets": [{"target": ..., "events":
[...]}]}}``. ``replay_page_budget`` is the requested ``--pages`` bound, not
pages consumed; delivery facts run one complete bounded ``exists``/``not_exists``
``deliveries``-relation scan per partition and principal with no per-chunk ``seq``
filter. Each scan's page bound is ``ceil(2*history_rows/64)`` from the exact
full-history row count and the 64-examined-row bound (the metadata-only
responses stay below the byte cap); the global history holds at most 512 rows
per ``--pages`` budget page. Every scan row's ``seq``/``id``/``author``/``item``/
``queue``/``removal`` is checked against the same complete raw
``read_global_messages`` history (including validated seal rows) and facts are
projected only for ``_replay``'s selected events. ``events`` holds the requester's own facts in global ``seq``
order; each ``targets`` entry holds the same replayed events for one
preflighted target in the same order. ``coverage`` is limited to those
replayed history events and configured targets, never source-wide delivery or
acknowledgement evidence; no output claims acknowledgement, and an empty
target list means no cross-principal targets are configured, not that no
deliveries occurred. Every target is preflighted for queue ``read`` before
any fact is reported; unauthorized, unreadable, malformed or otherwise
unavailable targets, and any incomplete, ambiguous, mismatched or unavailable
delivery evidence, refuse the whole report with no JSON. Reads are
non-consuming and not one atomic snapshot; rerun before acting. It cannot be
combined with ``--item``, ``--catalog``, ``--status``, ``--deliveries``
(including ``--deliveries-for`` or ``--delivery-audit``), ``--thread-audit``
or any wait/result/request mode. ``--summary-only`` is valid only alongside
``--global-delivery-audit`` and reuses the same bounded full-history replay and
per-principal delivery validation, then omits ``items`` and all per-event
``events`` arrays and returns only
``{"project": ..., "global_delivery_summary": {"actor": "operator",
"authorization": "delivery_audit", "coverage":
"replayed_history_events_only", "source_coverage_proved": false,
"replay_page_budget": N, "replay_event_count": M,
"delivered_count": D, "not_delivered_count": U, "targets": [{"target": ...,
"delivered_count": D, "not_delivered_count": U}]}}``. Counts are derived from the same validated
``_global_deliveries`` per-event facts in global ``seq`` order, so the summary
agrees exactly with the detailed report and preserves configured target
order. The summary carries no per-event facts and claims no acknowledgement.

``--global-delivery-audit --audit-limit N [--audit-cursor TOKEN]`` instead
scans one descending page of 1-64 raw rows (at most N); neither ``--pages``
nor ``--summary-only`` applies. Each distinct item gets one bounded indexed
replay through the ``--changes`` fence. ``global_delivery_window`` returns
``actor``, ``authorization``, ``coverage: validated_window_history_events_only``,
``source_coverage_proved: false``, ``replay_event_count`` and the detailed
``events``/``targets`` above in ascending sequence order within this page.
Only selected events on this page count, not seals or unselected history.
After read preflight, each event costs one non-consuming ``delivered`` lookup
per principal, not the full-history relation cross-check. Delivery facts
have no exposed generation; they are live, not atomic or pinned to ``view_at``.

Use ``next_cursor`` verbatim with the same ``--audit-limit``, even after an
empty event list. ``cursor``, ``after``, ``fence``/``high_water``, ``view_at``,
``generation``, ``limit``, ``has_more`` and ``window_complete`` follow
``--changes``. This advisory cursor also binds the ordered target digest.
An in-progress retry pins work rows, not newly recorded deliveries or external
evidence. A completed checkpoint starts a new window for later appends; it
does not revisit earlier delivery facts. Restart without a cursor to refresh
those facts or resync after invalidation. Invalid cursors, unavailable targets
or failed validation refuse the entire page. Exhaustion proves no source
coverage, acknowledgement, parity or cutover.

``--inventory-summary`` is a separate operator-only mode over the same
complete bounded full-history replay and validation as the default full-history view
(``--pages`` bounds the same ``read_global_messages`` history). It reuses that
replay exactly, then omits ``items`` and all per-event arrays and returns only
``{"project": ..., "inventory_summary": {"coverage":
"replayed_work_items_only", "source_coverage_proved": false,
"replay_page_budget": N, "item_count": C, "status_counts": {...}}}``.
``replay_page_budget`` is the requested ``--pages`` bound, not pages consumed;
``item_count`` is the number of replayed work items; ``status_counts`` holds
one entry for every declared status from ``status_choices()``, including zero
counts, derived from the same validated replay so the counts agree exactly
with the detailed view. The summary carries no per-event facts and claims no
acknowledgement or delivery. It cannot be combined with ``--item``,
``--catalog``, ``--status``, ``--deliveries`` (including ``--deliveries-for``
or ``--delivery-audit``), ``--global-delivery-audit`` (including
``--summary-only`` and the ``--audit-cursor``/``--audit-limit`` window), ``--thread-audit`` or any wait/result/request mode; only
``--pages`` is allowed alongside it. Reads are non-consuming and not one
atomic snapshot; rerun before acting.
``MIZU_CONFIG`` and
``PYTHONPATH`` are handled by the CLI helper in ``convert_work.py``.

``--object-wait-liveness`` requires ``--item`` and excludes ``--catalog``,
``--status``, ``--deliveries`` (including ``--deliveries-for`` or
``--delivery-audit``), ``--pages``,
``--object-wait-resolution-plan``, ``--outside-fact-liveness``,
``--outside-fact-resolution-plan`` and ``--code-change-resolution-plan`` (with
``--current-snapshot``). It uses
bounded, exact work-item index reads to replay the blocked waiter and its
work-item target, with trusted, authorized, non-consuming snapshot and message
lookups for prior resolutions. It returns only
``{"project": ..., "object_wait_liveness": {"status": ..., "reason": ...}}``. An empty target index is ``unknown``, not proof of source
absence. Invalid or unavailable evidence refuses the output. The reads are
non-consuming and not atomic across threads; the result is not a resolution proof.

``--object-wait-resolution-plan`` requires the blocked waiter's ``--item`` and
excludes ``--catalog``, ``--status``, ``--deliveries`` (including
``--deliveries-for`` or ``--delivery-audit``),
``--pages``,
``--object-wait-liveness``, ``--outside-fact-liveness``,
``--outside-fact-resolution-plan`` and ``--code-change-resolution-plan``. It uses the same bounded, non-consuming exact
item index reads and trusted, authorized, non-consuming snapshot and message
lookups for prior resolutions, then requires a validated terminal target and a
current ``role:worker`` holder. The selected tail must also be appendable: a
native worker-authored tail or a directly sealed converted chain. It
returns the project's validated ``work_item_wait_resolution`` policy
(``reopen`` or ``manual``) with ``project`` and ``object_wait_resolution_plan``. Under ``manual`` it still
prints the no-write candidate; policy prevents automatic reconciliation, not
explicit holder action. On refusal, retry from the beginning. The plan does not
append a transition, resolve the wait or prove a status change.

``--outside-fact-liveness`` requires the blocked waiter's ``--item`` and
excludes ``--catalog``, ``--status``, ``--deliveries`` (including
``--deliveries-for`` or ``--delivery-audit``),
``--pages``, ``--object-wait-liveness``, ``--object-wait-resolution-plan``,
``--outside-fact-resolution-plan`` and ``--code-change-resolution-plan``.
It replays the blocked waiter through the exact work-item index, then queries
only the wait's named queue through its exact ``body.outside_fact_digest``
index for the SHA-256 digest of the exact UTF-8 ``observation``. A queue is
supported only when its project declaration has a string ``body`` field and
indexes the digest field; the shipped ``proposals`` and ``notices`` declarations
opt in. Other queues are ``unknown``. To make a message discoverable, the
writer stores ``outside_fact_digest`` as the 64-hex SHA-256 of the exact UTF-8
``body`` text alongside ``body``; the digest keeps the index fixed-size (no
raw ``body`` index). It returns only ``{"project": ...,
"outside_fact_liveness": {"status": ..., "reason": ...[, "candidate": ...]}}``:
``due`` with ``single_due_match`` and the exact message id only when exactly
one due live ``host``/``operator`` message matches both digest and verbatim
body; otherwise ``unknown`` with ``no_live_match``, ``ambiguous_match`` or
``unsupported_queue``. A delayed or pending message, a removed row, a missing
or mismatched digest, a body mismatch, a role-authored message, an ambiguous
pair and an empty index are all ``unknown``, never proof the source lacks the
fact. Invalid or unavailable evidence refuses the output. The reads are
non-consuming and not atomic across queues; the candidate is diagnostic only,
not truth or a resolution proof.

``--outside-fact-resolution-plan`` requires the blocked waiter's ``--item`` and
excludes ``--catalog``, ``--status``, ``--deliveries`` (including
``--deliveries-for`` or ``--delivery-audit``),
``--pages``, ``--object-wait-liveness``, ``--object-wait-resolution-plan``,
``--outside-fact-liveness`` and ``--code-change-resolution-plan``. It replays that one waiter through the exact work-item
index, then requires the waiter to be held by ``role:worker`` and the same currently
matching single due live ``host``/``operator`` candidate from the wait's named
declaration-backed ``body.outside_fact_digest`` index
used by ``--outside-fact-liveness``. It returns the project's validated
``work_item_wait_resolution`` policy (``reopen`` or ``manual``) with ``project`` and
``outside_fact_resolution_plan``: the no-write ``mizu:wait-resolution-v1`` append
arguments with status ``open``, holder ``role:worker`` and scope, wait revision
and canonical wait digest, evidence ``{queue, message_id}``, the proof digest and
bundle,
and refs ``[current wait-event id, candidate id]``. The candidate queue's current
``read`` declaration must grant the holder access; otherwise the plan refuses instead
of widening access. Under ``manual`` it still prints the
no-write candidate; policy prevents automatic reconciliation, not explicit holder
action. It refuses when liveness is ``unknown``, the match is absent, ambiguous,
delayed, removed, unsupported or malformed, the holder cannot read the candidate queue,
or the waiter is not an appendable blocked wait held by ``role:worker``; on refusal
retry from the beginning. The plan is neither external truth nor proof until appended by an
authorized writer and queue-replayed; it does not append, resolve the wait or prove a
status change.

``--code-change-resolution-plan`` requires the blocked waiter's ``--item`` with
an explicitly selected ``--current-snapshot`` snapshot id and excludes
``--catalog``, ``--status``, ``--deliveries`` (including ``--deliveries-for`` or ``--delivery-audit``),
``--pages``, ``--object-wait-liveness``, ``--object-wait-resolution-plan``,
``--outside-fact-liveness``, ``--outside-fact-resolution-plan`` and
``--wait-results``. The CLI checks the selected snapshot id against the current
published snapshot. It replays that one waiter through the exact work-item
index and requires the waiter to be held by ``role:worker`` with an appendable
tail, then binds the snapshot through the trusted, authorized, non-consuming
snapshot lookup and requires its
``code_digest`` to differ from the wait baseline. It returns the project's
validated ``work_item_wait_resolution`` policy (``reopen`` or ``manual``) with
``project`` and ``code_change_resolution_plan``: the no-write
``mizu:wait-resolution-v1`` append arguments with status ``open``, holder
``role:worker`` and scope, wait revision and canonical wait digest, evidence
``{snapshot_id, code_digest}``, the proof digest and bundle, and refs
``[current wait-event id]``. Under ``manual`` it still prints the no-write
candidate; policy prevents automatic reconciliation, not explicit holder
action. It refuses when the waiter is absent, non-blocked, not held by
``role:worker`` or without an exact ``code_change`` wait, the tail is
unappendable, the selected snapshot is malformed, missing, mismatched or
unavailable, or its digest equals the
baseline (pending, not due); on refusal retry from the beginning. The
current-pointer check, waiter replay and snapshot binding are separate bounded
observations, not one atomic snapshot: a publication or waiter update can race
with the command, so the candidate may be stale by return. Rerun from the latest
waiter and current snapshot before acting. The plan is neither external truth nor
proof until appended by an authorized writer and queue-replayed; it does not
append, resolve the wait or prove a status change.

``--wait-results`` requires exactly one held waiter ``--item`` and excludes
``--catalog``, ``--status``, ``--deliveries`` (including ``--deliveries-for`` or ``--delivery-audit``),
``--pages``, ``--object-wait-liveness``, ``--object-wait-resolution-plan``,
``--outside-fact-liveness``, ``--outside-fact-resolution-plan`` and ``--code-change-resolution-plan``. It replays that one
waiter through the exact work-item index, requires a current held ``blocked`` or
``doing`` wait whose parsed kind is ``ci``, ``publication_ci`` or ``proposal_merged``
with holder ``role:worker``, then queries only ``work_wait_results`` through its exact
``body.wait_event`` index for the current wait-event id. Pages are bounded (16 rows,
16 pages), exhaustive, stable-view and non-consuming; each candidate is checked with
``work_wait_results.validate_result`` against the exact replayed wait event and holder
and duplicate result kinds are refused. Each current candidate is then checked for a
live acknowledgement by querying only ``work_wait_result_acks`` through its exact
``body.source_id`` index for that candidate id. Those pages are bounded (at most 16
rows in at most 16 pages per candidate), exhaustive, stable-view and non-consuming and
include removed rows; each live row is checked as host-authored with the exact
acknowledgement schema, ``source_queue`` ``work_wait_results``, ``source_id`` equal to
the candidate id, ``refs`` exactly ``[candidate id]``, a valid timezone-aware
``at``, no delayed ``deliver_at``, source and refs digests against
the exact candidate body and refs, the computed
``mizu.message_acks.Source(..., ACK_QUEUE).token('worker')``, row id equal to
``token[:32]`` and principal ``role:worker``. Removed, malformed, duplicate,
unexhausted or inconsistent acknowledgement evidence refuses the entire output. It
never calls ``message_read`` (which would record a delivery) and never writes, removes,
acknowledges, wakes, or changes work status, readiness, runtime, store or authority.
It returns only ``{"project": ...,
"wait_results": {...}}`` with the current ``wait_event``, ``wait_kind``, ``holder``,
live ``candidates`` (each ``{id, kind, observed_at, source_digest, detail,
acknowledgement}`` listed in stable index order, possibly empty), ``coverage``
``exact_current_wait_event_only``, explicit ``*_proved`` false labels for source truth,
delivery, resolution and historical coverage, and aggregate ``acknowledgement_proved``.
Each ``acknowledgement`` is ``{status: live_receipt, receipt, principal}`` with the
exact receipt id and principal, or ``{status: no_live_receipt_observed}`` when no live
receipt is observed; the latter is only the absence of a live receipt in this view,
never proof of historical non-acknowledgement. Aggregate ``acknowledgement_proved`` is
true only when there is at least one candidate and every current candidate has a
verified live receipt; false otherwise, and false never proves non-acknowledgement.
Candidate details are diagnostic only: not source truth, result delivery, work
resolution, or historical/source coverage. Only a per-candidate ``live_receipt``
proves that exact candidate's acknowledgement; ``no_live_receipt_observed`` and a
false aggregate never prove non-acknowledgement. The work, result and acknowledgement queue
reads are not one atomic snapshot; concurrent waiter changes can stale candidates, so
rerun before any separate action. Invalid or unavailable evidence refuses the output;
retry from the beginning.

Queue-backed readers require authenticated ``author`` metadata alongside the
integer ``seq``, 32-hex ``id`` and object ``body``; live outside-fact resolutions
also require an authenticated fact ref and trusted timestamps. A worker
transition applying an operator open request requires the exact live request
ref. Every body is checked against ``queues.toml`` ``[queues.work.schema]``, including undeclared
keys. Converted v2–v5 events require a valid post-chain ``chain-seal``
manifest; an unsealed prefix leaves the previous complete
view in use, or fails closed when no prior view exists. A seal verifies the
converted manifest and links, not lifecycle completeness: replay the full
sealed/live chain before ranking it against archival views, and refuse invalid
live history even when inventory is newer. Invalid v1 archival chains are excluded; use another valid complete
candidate or refuse if none remains. Native ordinary-id threads must
form a linear chain from the seed; after conversion, live descendants continue
from the final converted event. Forks, disconnected rows, malformed refs and
interleaving with an incomplete generation fail closed.

``project_query_pages(pages, item, schema)`` replays role-authorized
``queue_query`` results for one item without CLI or configuration access. Pass
``(cursor_used, result)`` pairs for one unchanged query from start to exhaustion
and supply the declared work schema. Like indexed item and catalog replay,
this accepts up to ``MAX_THREAD_PAGES`` pages for one thread. Select kernel ``at`` metadata to expose
native seed creation times; it is required for live outside-fact resolutions.
The reader ignores
visible rows for other items and fails closed on removed rows or null messages
with unavailable attribution, except for an older inventory or archival-chain
candidate explicitly superseded by a later live host v2 projection for the same
item. That projection must authenticate as host, bind its body and refs in its
id, and list the exact tombstone id in its refs. A removed newest v2
projection, malformed row or unrelated tombstone still fails closed. An
exhausted query with no rows yields no view, not evidence of an absent wait.
Use ``project_by_id`` when lineage evidence is needed; it reads indexed work
histories and returns a validated direct page. ``project_thread`` uses the same
indexed reads and returns the exact selected events without a lineage listing;
the CLI's ``--item`` mode exposes this proof without scanning global history.

``project(messages)`` replays kernel rows in queue order. In lifecycle chains,
``item`` seeds revision 1 and a ``transition`` advances exactly one revision
and replaces the declared field set. A host v2 inventory projection whose id
binds its body and refs is a separate fallback. Legacy v1 inventory rows are
archival only; re-run inventory conversion once to make those items replayable
as inventory. An archival ``wait`` companion is valid only for ``blocked``
or ``doing`` state and appears at most once per revision. Archival blocked seeds
and transitions require a same-revision wait companion before any later event
or end of thread; a doing wait is optional. Live blocked transitions carry the
normalized wait inline in the transition body, and live doing waits remain
optional same-revision overlays. A same-status blocked transition in an
archival chain is effective only when its companion wait differs from the
current parsed wait; replay validates that companion before accepting the
transition. A validated inline or companion wait is exposed as ``wait``. Replay
refuses missing, duplicate or out-of-state archival companions and malformed
live inline waits. For live ``role:worker`` events,
completion is event-specific: ``done`` carries its digest-bound proof bundle
inline on the transition and has no companion receipt; ``dropped`` is its own
proof-free completion. A live ``continued`` split instead has an authenticated
worker transition and an immediate same-revision proof-free completion
receipt, plus an exact outgoing lineage edge. Archival chains keep their
same-revision completion receipts: archival ``done`` receipts require a
digest-bound proof bundle with a supported completion format, while archival
``dropped`` receipts may be reason-only and cannot carry completion policy or
evidence fields. A receipt cannot rewrite existing closed state and must repeat
any snapshot/check fields already present. At ``MAX_REVISIONS``, the distinct
retirement completion clears exhausted state with a normalized reason and no
proof fields. A done item reopens only through an
audited challenge; that transition cannot retain holder/snapshot state.
Archival transitions omit completion proof fields except for an evidenced
``mizu:wait-resolution-v1`` event; live ``done`` transitions carry proof inline.
Dropped work can
only be corrected to done. A seed's ``origin`` and ``created_at`` are immutable.
Only host-authored item projections can carry an explicit ``created_at``;
converted chains put it on the seed only. For a native ``role:worker`` seed,
replay uses authenticated row ``at`` when available, not a value from its body.
Both sources must be timezone-aware ISO timestamps. Old conversions and native
rows lacking that metadata keep the field absent. Host-authored
archival history preserves title and optional description exactly; an
authenticated live ``role:worker`` transition may revise them only when both
the previous and next states are active; omitting the optional ``body``
description clears it. Closing transitions, reopen transitions and
completions preserve the latest content. Scope is optional for
legacy seeds; an existing value cannot be cleared, changes require a reason,
and done/reopen transitions cannot change an accepted value. A live worker
may revise scope only when both states are nonterminal; a ``dropped`` closure
must retain the scope already in force. A first scope at ``done`` is archival-only:
both the transition and completion must have authenticated host authorship,
and the completion bundle must lack ``delivery_schema``. Transitions use an
explicit delivery-binding projection: ``delivery_schema`` (integer version 1)
and ``delivery`` (bounded canonical JSON string holding the exact
``{snapshot_id, code_digest, scope_digest, binding_rev}`` object, or canonical
``null`` when the source carries the schema but no binding; ``scope_digest``
is null when the item has no accepted scope). Only ``transition``
messages may carry these fields; old chains without them stay replayable and
replay never infers a binding from status alone. A historical object is
preserved exactly across a later accepted scope revision and stays valid
history even when its ``scope_digest`` differs from the current scope. A new
or rebound delivery must name the scope in force with a matching
``scope_digest`` at its binding revision, and a binding change is allowed
only doing-to-doing with unchanged scope; omission never infers, clears, or
rebinds. Every represented object is checked
against a trusted retained snapshot lookup for that exact snapshot id and
matching code digest; malformed or noncanonical objects, wrong digests or
revisions, missing or mismatched lookups, and out-of-rule bindings fail closed.
A completion bundle that carries delivery data must agree with the binding
represented by its transition; legacy completions whose transitions have no new
fields stay replayable. A same-status ``doing`` transition with a represented
binding change is effective, while a represented identical binding with no other
state change is refused; legacy doing-to-doing histories remain replayable
because their bindings are unrepresented, and doing wait updates stay separate
overlay events. The seed's ``origin``
is carried forward, and declared
``holder`` principals are kept verbatim. A completion's
``proof`` must come with a canonical ``proof_bundle`` string; replay parses and rehashes
that bundle to bind the digest before accepting the completion, so the attested
evidence stays inspectable after the dedicated store is retired. The bundle is
bounded by the durable work-item event ceiling, not the evidence-object ceiling.
Completion replay checks format, not role policy selection, snapshot receipts
or CI. Native live seeds start open and unheld. For live ``role:worker``
transitions, ``doing``
assigns ``role:worker``, ``blocked`` retains the existing holder or assigns
``role:worker``, and ordinary open or terminal transitions release the holder.
An evidenced ``mizu:wait-resolution-v1`` transition is the sole exception: it
reopens a blocked revision for its current holder. Live evidence must match a
trusted snapshot/message lookup (publisher supersession requires an authenticated
``snapshot_lookup.supersession`` reader; other result waits require a host result or its bound tombstone
for the exact current wait event) or the exact terminal projection that is the
target's last validated state before the resolution sequence: the selected
``rev``/``state``/``digest`` of a fully replayed target history proven complete
before the resolution, including a valid terminal v2 inventory
projection. A prior terminal later reopened before the resolution does not
prove it; an immutable terminal proof stays valid when the target reopens only
after the resolution. Claims against incomplete, unsealed, active or missing
targets fail closed. Sequential non-overlapping waits are allowed; overlapping
active waits cannot both prove terminal evidence.
A worker cannot transition an open item held by another principal. Live wait
overlays cannot change the
holder, and completion metadata cannot claim one.
Host-authored archival rows remain projections and keep their recorded holder.
Duplicate message ids, unknown kinds, duplicate seeds, gaps, conflicts and
malformed or unbounded values fail closed. A v2–v5 chain is selected only after
a matching post-chain seal
validates; an unsealed prefix leaves the prior complete view selected. Version-2 and version-3 seals
restore audited reopen markers for archival done-to-open transitions. Live
challenges require a proof-bearing prior completion, authenticated worker
author and bounded reason. Explicitly linked live descendants extend a sealed
chain; forks and unlinked events fail closed.
The result is one current view per item, sorted by id, with the fields of its
latest declared body, preserved seed fields, parsed ``wait``, bound
``wait_resolution`` and verified ``reopen`` when present.
"""
from __future__ import annotations

import argparse
import base64
import datetime as dt
import hashlib
import json
import os
import re
import sys
from bisect import bisect_left
from collections.abc import Callable, Iterable
from functools import cache
from pathlib import Path

from convert_work import (
    CHAIN_SEAL_REASON, WAIT_RESOLUTION_REASON, ConversionError, IDENTIFIER, ITEM_ID,
    MAX_EVENT_BYTES, MAX_REOPEN_EVENTS, MAX_REOPEN_REV, MAX_REVISIONS, MAX_TEXT,
    MESSAGE_ID, bounded, canonical, chain_event_version, chain_manifest, chain_message_id_v5,
    chain_seal_id, declaration, declared, integer, inventory_version,
    origin_field, reject_constant, scope_field, smoke_refs_field, timestamp, validate,
)

if __package__:
    from .work_completion_evidence import (
        HOLDER_ATTESTATION, VERIFIED_SNAPSHOT, CompletionEvidenceError,
        recorded_policy, validate_attestation,
    )
else:
    from work_completion_evidence import (
        HOLDER_ATTESTATION, VERIFIED_SNAPSHOT, CompletionEvidenceError,
        recorded_policy, validate_attestation,
    )
from mizu.errors import Denied, MizuError
from mizu.fs import DIGEST
from mizu.kernel.query import INTEGER_LIMIT, MAX_IN_VALUES
from mizu.kernel.queue_query import MAX_CURSOR_CHARS, MAX_ROWS, query_queue

import work_lineage
import work_open_requests

if __package__:
    from .work_wait_results import validate_resolution_result
else:
    from work_wait_results import validate_resolution_result

QUEUE = "work"
PAGE_LIMIT = 512
MAX_PAGES = 64
MAX_DEPENDENCY_THREADS = 64
# A byte-limited query may return just one event per page. Allow a state
# and companion per revision plus a final same-revision retirement.
MAX_THREAD_PAGES = 2 * MAX_REVISIONS + 1
EVENT_KINDS = frozenset({"item", "transition", "wait", "completion"})
KINDS = EVENT_KINDS
TERMINAL = frozenset({"done", "dropped"})  # States that can prove object_resolved.
CONTINUED = "continued"
CLOSED = TERMINAL | {CONTINUED}


def status_choices(schema: dict | None = None) -> tuple[str, ...]:
    """Return the work queue's declared status values for the CLI filter."""
    spec = declared(declaration() if schema is None else schema, "status")
    values = spec.get("values")
    if (
        spec.get("type") != "string" or not isinstance(values, list) or not values
        or any(not isinstance(value, str) or not value.strip() for value in values)
        or len(set(values)) != len(values)
    ):
        raise ConversionError("work status declaration is malformed")
    return tuple(sorted(values))


FactLookup = Callable[[str], dict | None]
QueueQuery = Callable[[dict], dict]
StateEvents = dict[str, tuple[dict, dict]]


class Parser(argparse.ArgumentParser):
    """Turn argument failures into the same bounded exit as replay failures."""

    def error(self, message):
        raise ConversionError("argument error: " + bounded(message))


class ItemAction(argparse.Action):
    """Keep the last item value and record repeats for mode-specific validation."""

    def __call__(self, parser, namespace, values, option_string=None):
        setattr(namespace, self.dest, values)
        setattr(namespace, "_item_occurrences",
                getattr(namespace, "_item_occurrences", 0) + 1)


_SINGLE_ITEM_VIEW_OPTIONS = (
    "--catalog-summary", "--catalog", "--wait-results", "--open-requests",
    "--thread-audit", "--object-wait-liveness", "--object-wait-resolution-plan",
    "--outside-fact-liveness", "--outside-fact-resolution-plan",
    "--code-change-resolution-plan", "--deliveries-for", "--delivery-audit",
    "--deliveries",
)


def _long_option_prefix(token: str, options: tuple[str, ...], *,
                        exact_shadow_options: tuple[str, ...] = ()) -> str | None:
    """Resolve long-option prefixes, honoring exact shadow options first."""
    if not token.startswith("--"):
        return None
    option = token.partition("=")[0]
    if option in options:
        return option
    if option in exact_shadow_options:
        return None
    matches = [candidate for candidate in options if candidate.startswith(option)]
    return matches[0] if len(matches) == 1 else None


_SINGLE_VALUE_SELECTOR_OPTIONS = (
    "--current-snapshot", "--open-request-result", "--deliveries-for",
    "--change-cursor", "--limit", "--audit-cursor", "--audit-limit",
)


def _help_option(token: str) -> bool:
    return token == "-h" or ("=" not in token
                             and _long_option_prefix(token, ("--help",)) == "--help")


def _repeated_value_selector(argv: list[str] | None) -> str | None:
    """Reject repeated exact ids/targets before parser construction."""
    arguments = sys.argv[1:] if argv is None else argv
    counts: dict[str, int] = {}
    for token in arguments:
        if token == "--":
            break
        if _help_option(token):
            return None
        selector = _long_option_prefix(
            token, _SINGLE_VALUE_SELECTOR_OPTIONS,
            exact_shadow_options=_SINGLE_ITEM_VIEW_OPTIONS)
        if selector is not None:
            counts[selector] = counts.get(selector, 0) + 1
    return next((selector for selector in _SINGLE_VALUE_SELECTOR_OPTIONS
                 if counts.get(selector, 0) > 1), None)


def _repeated_item_view(argv: list[str] | None) -> str | None:
    """Return a single-item view flag on repeated selectors before parser setup."""
    arguments = sys.argv[1:] if argv is None else argv
    seen_modes: set[str] = set()
    item_count = 0
    for token in arguments:
        if token == "--":
            break
        if _help_option(token):
            return None
        if _long_option_prefix(token, ("--item",)) == "--item":
            item_count += 1
            continue
        mode = _long_option_prefix(token, _SINGLE_ITEM_VIEW_OPTIONS)
        if mode is not None:
            seen_modes.add(mode)
    if item_count < 2:
        return None
    return next((mode for mode in _SINGLE_ITEM_VIEW_OPTIONS if mode in seen_modes), None)


def _selected_repeated_item_view(args: argparse.Namespace) -> str | None:
    """Find a parsed exact-item mode for option abbreviations and aliases."""
    if getattr(args, "_item_occurrences", 0) < 2:
        return None
    for mode in _SINGLE_ITEM_VIEW_OPTIONS:
        value = getattr(args, mode[2:].replace("-", "_"), None)
        if value is True or (mode == "--deliveries-for" and value is not None):
            return mode
    return None


def parser(*, validate_status: bool = True) -> argparse.ArgumentParser:
    """Build the CLI parser, optionally deferring status schema validation."""
    cli_parser = Parser(description="Operator-only proof reader for declared work messages.")
    cli_parser.add_argument("project", help="Managed project name")
    cli_parser.add_argument("--pages", type=int, default=None,
                            help="History page budget (default: 64; >64 only for default/inventory/terminal-rows views; catalog modes stay at 1-64)")
    cli_parser.add_argument("--catalog", action="store_true",
                            help="Inspect indexed advisory catalog evidence, optionally for one item")
    cli_parser.add_argument("--catalog-summary", action="store_true",
                            help="Show only compact counts for indexed advisory catalog evidence, optionally for one item")
    cli_parser.add_argument("--item", action=ItemAction,
                            help="Replay one indexed work item; with --catalog/--catalog-summary, filter to that item")
    cli_parser.add_argument("--thread-audit", action="store_true",
                            help="With --item, print metadata-only audit of that exact thread")
    cli_parser.add_argument("--deliveries", action="store_true",
                            help="With --item, show only your own delivery facts for selected events")
    cli_parser.add_argument("--deliveries-for", metavar="PRINCIPAL", default=None,
                            help="With --deliveries and --item, show named audit target's delivery facts "
                            "where the work queue's delivery_audit authorizes operator (operator-only)")
    cli_parser.add_argument("--delivery-audit", action="store_true",
                            help="With --deliveries and --item, show own and all configured audit-target facts")
    cli_parser.add_argument("--global-delivery-audit", action="store_true",
                            help="Show own and configured audit-target facts (full history or --audit-limit page)")
    cli_parser.add_argument("--summary-only", action="store_true",
                            help="With --global-delivery-audit, show only delivery summary counts")
    cli_parser.add_argument("--audit-cursor", metavar="TOKEN", default=None,
                            help="With --audit-limit, resume from the previous next_cursor")
    cli_parser.add_argument("--audit-limit", type=int, default=None,
                            help="With --global-delivery-audit, scan one window page (1-64 raw rows)")
    cli_parser.add_argument("--inventory-summary", action="store_true",
                            help="With the default full history, show only inventory status counts")
    cli_parser.add_argument("--terminal-rows", action="store_true",
                            help="Print one JSONL terminal row per current terminal chain for the receipt CLI")
    cli_parser.add_argument("--object-wait-liveness", action="store_true",
                            help="Requires --item; report only object-wait liveness")
    cli_parser.add_argument("--object-wait-resolution-plan", action="store_true",
                            help="Requires --item; print a no-write object-wait resolution plan")
    cli_parser.add_argument("--outside-fact-liveness", action="store_true",
                            help="Requires --item; report only outside-fact liveness")
    cli_parser.add_argument("--outside-fact-resolution-plan", action="store_true",
                            help="Requires --item; print a no-write outside-fact resolution plan")
    cli_parser.add_argument("--code-change-resolution-plan", action="store_true",
                            help="Requires --item and --current-snapshot; print a no-write code-change resolution plan")
    cli_parser.add_argument("--current-snapshot", metavar="SNAPSHOT_ID", default=None,
                            help="Explicitly selected current snapshot for --code-change-resolution-plan")
    cli_parser.add_argument("--wait-results", action="store_true",
                            help="Requires --item; report only current live wait result candidates")
    cli_parser.add_argument("--open-requests", action="store_true",
                            help="With --item, list exact requests, current item summary, and validated results")
    cli_parser.add_argument("--open-request-result", metavar="REQUEST_ID", default=None,
                            help="Inspect one exact operator open-request result without delivery")
    cli_parser.add_argument("--status", choices=status_choices() if validate_status else None,
                            help="Filter fully replayed full-history views by current status")
    cli_parser.add_argument("--changes", action="store_true",
                            help="Show a bounded queue-backed incremental current-item view (pre-cutover advisory)")
    cli_parser.add_argument("--change-cursor", metavar="TOKEN", default=None,
                            help="With --changes, resume or poll from an opaque change cursor")
    cli_parser.add_argument("--limit", type=int, default=None,
                            help="With --changes, items per incremental page (1-64; default 25)")
    cli_parser.add_argument("--integrity-audit", action="store_true",
                            help="With --changes, validate each latest item thread independently "
                            "and report page-local thread validation failures")
    return cli_parser


def check_row(row: object, index: int, *, require_author: bool = False) -> dict:
    """Check one kernel row's shape before its body is interpreted."""
    if not isinstance(row, dict):
        raise ConversionError(f"queue row {index} is not an object")
    if row.get("removed", False) is not False or row.get("queue", QUEUE) != QUEUE:
        raise ConversionError(f"queue row {index} is removed or is not a work row")
    if type(row.get("seq")) is not int or row["seq"] < 1:
        raise ConversionError(f"queue row {index} has an invalid sequence")
    identifier = row.get("id")
    if not isinstance(identifier, str) or not MESSAGE_ID.fullmatch(identifier):
        raise ConversionError(f"queue row {index} has an invalid message id")
    if not isinstance(row.get("body"), dict):
        raise ConversionError(f"queue row {index} has a non-object body")
    author = row.get("author")
    if author is not None and (not isinstance(author, str) or not author):
        raise ConversionError(f"queue row {index} has an invalid author")
    if require_author and author is None:
        raise ConversionError(f"queue row {index} has no authenticated author")
    return row


# The byte cap can reduce progress to one row; bound requests by the row budget.
MAX_QUERY_PAGES_PER_BUDGET = PAGE_LIMIT


def read_global_messages(queue_query: QueueQuery, pages: int = MAX_PAGES) -> list[dict]:
    """Replay the bounded global work history without recording delivery.

    ``pages`` is a positive row budget; its ``pages * 512`` query-page bound
    must fit ``sys.maxsize``. The CLI defaults to 64, and explicit full-history
    requests may be larger; catalog, catalog-summary and global-delivery-audit stay at 1-64.
    Each budget page covers at most 512 work rows and allows at most 512
    ``query_queue`` pages
    of up to 64 rows, so byte-limited responses may be short without shrinking
    the row budget; the request ceiling is derived from its 512-row maximum.
    Rows arrive newest-first from the non-consuming query and are replayed
    oldest-first. Removed, null, malformed or incomplete evidence refuses the
    entire output.
    """
    max_budget = sys.maxsize // MAX_QUERY_PAGES_PER_BUDGET
    if type(pages) is not int or not 1 <= pages <= max_budget:
        raise ConversionError(f"work queue exceeds {pages} pages")
    args = {"queue": QUEUE, "query": {
        "select": ["seq", "queue", "id", "author", "at", "removed", "message"],
        "limit": MAX_ROWS,
    }}
    collected: dict[int, dict] = {}
    query_pages = pages * MAX_QUERY_PAGES_PER_BUDGET
    limit_message = f"work queue exceeds {pages} pages"
    rows = _query_result_rows(
        _query_pages(queue_query, args, query_pages, limit_message=limit_message),
        query_pages, limit_message=limit_message)
    for raw in rows:
        if not isinstance(raw, dict):
            raise ConversionError("work query row is not an object")
        removed = raw.get("removed")
        message = raw.get("message")
        if removed is not False or message is None:
            raise ConversionError("work query row is removed, null or missing its removal flag")
        if not isinstance(message, dict) or set(message) != {"body", "refs"}:
            raise ConversionError("malformed work query message")
        refs = message["refs"]
        if (not isinstance(refs, list) or any(
                not isinstance(ref, str) or not MESSAGE_ID.fullmatch(ref) for ref in refs)):
            raise ConversionError("malformed work query message refs")
        row = check_row({"seq": raw.get("seq"), "id": raw.get("id"),
                         "author": raw.get("author"), "at": raw.get("at"),
                         "queue": raw.get("queue"), "removed": removed,
                         **message}, len(collected), require_author=True)
        if row["seq"] in collected:
            raise ConversionError("duplicate work query sequence")
        collected[row["seq"]] = row
        if len(collected) > pages * PAGE_LIMIT:
            raise ConversionError(f"work queue exceeds {pages} pages")
    return [collected[seq] for seq in sorted(collected)]


def check_transition_scope(current: dict, body: dict, author: str | None = None) -> None:
    """Match accepted scope rules, including live closure boundaries."""
    previous = current.get("scope")
    following = body.get("scope")
    if body["status"] == CONTINUED and previous != following:
        raise ConversionError("continued transition cannot introduce or change scope")
    if previous is not None and following is None:
        raise ConversionError("work transition clears accepted scope")
    if previous == following:
        return
    if author == "role:worker" and body["status"] == "dropped":
        raise ConversionError("worker dropped transition changes accepted scope")
    if current["status"] == "done" or (body["status"] == "done" and previous is not None):
        raise ConversionError("done transition or reopen cannot change accepted scope")
    reason = body.get("reason")
    if not isinstance(reason, str) or not reason.strip():
        raise ConversionError("work scope change requires a nonempty reason")


DELIVERY_SCHEMA_VERSION = 1
DELIVERY_OBJECT_KEYS = frozenset({"snapshot_id", "code_digest", "scope_digest", "binding_rev"})


def _delivery_scope_digest(scope) -> str | None:
    """Mirror the kernel scope digest: SHA-256 over the canonical scope."""
    if scope is None:
        return None
    return hashlib.sha256(canonical(scope)).hexdigest()


def _parse_delivery(body: dict) -> tuple[bool, dict | None]:
    """Parse the explicit delivery representation on one transition body."""
    has_schema = "delivery_schema" in body
    has_delivery = "delivery" in body
    if not has_schema and not has_delivery:
        return (False, None)
    if not (has_schema and has_delivery):
        raise ConversionError("work delivery representation requires both delivery_schema and delivery")
    if type(body["delivery_schema"]) is not int or body["delivery_schema"] != DELIVERY_SCHEMA_VERSION:
        raise ConversionError("work delivery schema is invalid")
    payload = body["delivery"]
    if not isinstance(payload, str):
        raise ConversionError("work delivery is not a string")
    try:
        value = json.loads(payload, parse_constant=reject_constant)
        encoded = canonical(value).decode("utf-8")
    except (ValueError, TypeError, RecursionError, UnicodeError) as exc:
        raise ConversionError("malformed work delivery: " + bounded(exc)) from exc
    if encoded != payload:
        raise ConversionError("work delivery is not canonical JSON")
    if value is None:
        return (True, None)
    if not isinstance(value, dict) or set(value) != set(DELIVERY_OBJECT_KEYS):
        raise ConversionError("work delivery object has an unexpected shape")
    if (not is_digest(value["snapshot_id"]) or not is_digest(value["code_digest"])
            or (value["scope_digest"] is not None and not is_digest(value["scope_digest"]))):
        raise ConversionError("work delivery snapshot binding is invalid")
    if type(value["binding_rev"]) is not int or not 1 <= value["binding_rev"] <= MAX_REVISIONS:
        raise ConversionError("work delivery binding revision is invalid")
    return (True, value)


def delivery_value(body: dict) -> dict | None:
    """Decode one explicit delivery representation; null means no binding."""
    return _parse_delivery(body)[1]


def checked_delivery_binding(current: dict, body: dict, *, snapshot_lookup,
                             is_reopening: bool = False,
                             author: str | None = None) -> dict | None:
    """Validate a represented delivery against scope, revision and snapshot facts."""
    body_repr, decoded = _parse_delivery(body)
    current_repr = "delivery_schema" in current or "delivery" in current
    if not body_repr:
        if current_repr:
            # Live worker tails predate runtime wiring and omit the explicit
            # projection. Replay may carry the prior binding forward, but it
            # must not infer a clear during a completion reopen.
            if author == "role:worker":
                _, current_decoded = _parse_delivery(current)
                # A carried binding is preserved exactly as scope history;
                # never relabel it when a live transition changes the scope.
                if is_reopening and current_decoded is not None:
                    raise ConversionError("completion reopen omits its delivery projection")
                return current_decoded
            raise ConversionError("work transition removes its delivery schema")
        return None
    current_decoded = None
    if current_repr:
        _, current_decoded = _parse_delivery(current)
    if decoded is None:
        # Explicit null carries no binding. Only a reopen may discard one.
        if current_decoded is not None and not is_reopening:
            raise ConversionError("work delivery cannot be cleared without a completion reopen")
        return None
    if decoded["binding_rev"] > body["rev"]:
        raise ConversionError("work delivery binding revision mismatch")
    current_value = current_decoded
    binding = decoded != current_value
    if binding:
        # A new or rebound delivery must name the scope in force at its
        # binding revision and be established doing-to-doing with unchanged
        # scope. A carried object is preserved exactly as scope history.
        expected_digest = _delivery_scope_digest(body.get("scope"))
        if decoded["scope_digest"] != expected_digest:
            raise ConversionError("work delivery scope digest mismatch")
        if not (current.get("status") == "doing" and body["status"] == "doing"
                and current.get("scope") == body.get("scope")):
            raise ConversionError("delivery binding requires doing-to-doing with unchanged scope")
        if decoded["binding_rev"] != body["rev"]:
            raise ConversionError("work delivery binding revision mismatch")
    if snapshot_lookup is None:
        raise ConversionError("delivery snapshot fact source is unavailable")
    binding_record = lookup_fact(snapshot_lookup, decoded["snapshot_id"], "delivery")
    if (binding_record.get("id") != decoded["snapshot_id"]
            or binding_record.get("code_digest") != decoded["code_digest"]):
        raise ConversionError("delivery snapshot binding mismatch")
    return decoded


def checked_completion_delivery(current: dict, bundle: dict | None) -> None:
    """Match completion delivery to its transition and current verified scope."""
    current_repr = "delivery_schema" in current or "delivery" in current
    if not current_repr:
        # Legacy chains carry delivery only inside old completion bundles;
        # their transitions have no new fields and stay replayable.
        return
    bundle_has = isinstance(bundle, dict) and ("delivery" in bundle or "delivery_schema" in bundle)
    if current.get("status") == "done" and not bundle_has:
        raise ConversionError("completion delivery schema is missing or invalid")
    if not bundle_has:
        return
    if (type(bundle.get("delivery_schema")) is not int
            or bundle["delivery_schema"] != DELIVERY_SCHEMA_VERSION):
        raise ConversionError("completion delivery schema is missing or invalid")
    _, current_decoded = _parse_delivery(current)
    if current_decoded is None:
        if "delivery" in bundle and bundle["delivery"] is not None:
            raise ConversionError("completion delivery does not match its transition")
    elif (not isinstance(bundle.get("delivery"), dict)
          or set(bundle["delivery"]) != set(DELIVERY_OBJECT_KEYS)
          or bundle["delivery"] != current_decoded):
        raise ConversionError("completion delivery does not match its transition")
    if current.get("status") == "done":
        try:
            policy = recorded_policy(bundle)
        except CompletionEvidenceError as exc:
            raise ConversionError(str(exc)) from exc
        if policy == VERIFIED_SNAPSHOT:
            # Verified-snapshot done still requires the carried binding to
            # name the current accepted scope; attested completion follows
            # its own contract.
            if (current_decoded is None
                    or current_decoded["scope_digest"] != _delivery_scope_digest(current.get("scope"))):
                raise ConversionError("work delivery scope digest mismatch")


def check_transition_effect(current: dict, body: dict, *, replacement_wait: bool = False) -> None:
    """Reject no-op transitions while accounting for separately validated effects."""
    if body["status"] != current["status"]:
        return
    if replacement_wait:
        # The caller has already validated the inline or companion wait; a
        # changed wait is an effective state change even at the same status.
        return
    if body["status"] == "doing":
        current_repr = "delivery_schema" in current or "delivery" in current
        body_repr = "delivery_schema" in body or "delivery" in body
        if not current_repr and not body_repr:
            # Legacy doing-to-doing histories are replayable because their
            # bindings are unrepresented; wait updates stay separate overlays.
            return
        try:
            _, current_decoded = _parse_delivery(current) if current_repr else (False, None)
            _, body_decoded = _parse_delivery(body) if body_repr else (False, None)
        except ConversionError:
            # Malformed delivery fails in its own check; do not mask it here.
            return
        if body_decoded != current_decoded:
            # A represented doing-to-doing binding change is effective.
            return
        # A separate doing wait is cleared by this transition, matching the
        # source lifecycle's wait-change effect. An inline wait on this body is
        # not a clearing event and must differ to be effective.
        if current.get("wait") and "wait" not in body:
            return
        # A represented identical binding needs another state change below.
    fields = ("title", "body", "scope", "holder", "smoke_refs", "snapshot",
              "checks", "proof", "proof_bundle")
    defaults = {"smoke_refs": [], "checks": []}
    if any(body.get(name, defaults.get(name)) != current.get(name, defaults.get(name))
           for name in fields):
        return
    raise ConversionError("same-status work transition has no effective state change")


def check_event_scope(current: dict, body: dict, kind: str) -> None:
    """A wait overlay or completion cannot rewrite the accepted scope."""
    if "scope" in body and body["scope"] != current.get("scope"):
        raise ConversionError(f"work {kind} changes accepted scope")


def check_live_seed(row: dict, body: dict) -> None:
    """Require the live writer's initial state to match source creation."""
    if (row.get("author") == "role:worker"
            and (body["status"] != "open" or body.get("holder") is not None)):
        raise ConversionError("live work seed must start open and unheld")


def check_live_transition(current: dict, row: dict, body: dict,
                          wait_resolution: dict | None = None) -> None:
    """Tie a live holder projection to the source transition's actor rule."""
    author = row.get("author")
    if author != "role:worker":
        return  # Host-authored conversion history is a projection, not an action.
    if ("smoke_refs" in current and "smoke_refs" not in body
            or wait_resolution is not None and body.get("smoke_refs") != current.get("smoke_refs")):
        raise ConversionError("live transition lost or resolution changed item smoke references")
    if (current["status"] == "open"
            and current.get("holder") not in (None, author)):
        raise ConversionError("live transition does not own held-open work")
    status = body["status"]
    expected = (current.get("holder") if wait_resolution is not None else
                author if status == "doing" else
                (current.get("holder") or author) if status == "blocked" else None)
    if body.get("holder") != expected:
        raise ConversionError("live work transition holder does not match its source transition")


def check_live_wait_holder(current: dict, row: dict, body: dict) -> None:
    """A live wait overlay may describe, but never change, the holder."""
    if (row.get("author") == "role:worker" and "holder" in body
            and body["holder"] != current.get("holder")):
        raise ConversionError("live work wait changes holder state")


def check_immutable_fields(current: dict, body: dict, *, has_description: bool,
                           allow_content_revision: bool = False) -> None:
    """Preserve source fields except on an explicitly allowed live revision."""
    if not allow_content_revision and body["title"] != current["title"]:
        raise ConversionError("work message changes the immutable title")
    if "origin" in body and ("origin" not in current or body["origin"] != current["origin"]):
        raise ConversionError("work message changes the immutable origin")
    if (has_description and not allow_content_revision
            and (("body" in current) != ("body" in body)
                 or body.get("body") != current.get("body"))):
        raise ConversionError("work message changes the immutable description")


def check_origin_field(body: dict) -> None:
    """Validate the canonical queue encoding of one optional source origin."""
    if "origin" not in body:
        return
    payload = body["origin"]
    try:
        value = json.loads(payload, parse_constant=reject_constant)
        encoded = canonical(value).decode("utf-8")
    except (ValueError, TypeError, RecursionError, UnicodeError) as exc:
        raise ConversionError("work-item origin is not canonical JSON: " + bounded(exc)) from exc
    if value is None or encoded != payload:
        raise ConversionError("work-item origin is not canonical JSON")
    origin_field(value)


def checked_body(row: dict, schema: dict) -> dict:
    """Validate a declared body; the schema owns every value bound."""
    body = row["body"]
    unknown = set(body) - set(schema)
    if unknown:
        raise ConversionError("undeclared work fields: " + ", ".join(sorted(unknown)))
    for name in sorted(body):
        validate(body[name], declared(schema, name), name)
    check_origin_field(body)
    if "scope" in body:
        scope_field(body["scope"])
    if body.get("kind") not in KINDS:
        raise ConversionError("unknown work message kind")
    if "created_at" in body and (body["kind"] != "item" or row.get("author") != "host"):
        raise ConversionError("work created_at is only valid on host-authored item messages")
    if "smoke_refs" in body:
        if body["kind"] not in {"item", "transition"}:
            raise ConversionError("work smoke_refs are only valid on item or transition messages")
        smoke_refs_field(body["smoke_refs"], "work message smoke_refs")
    if "delivery_schema" in body or "delivery" in body:
        if body["kind"] != "transition":
            raise ConversionError("work delivery is only valid on transition messages")
    if "wait" in body:
        if body.get("kind") != "transition" or body.get("status") not in {"doing", "blocked"}:
            raise ConversionError("work inline wait is only valid on doing or blocked transitions")
        parsed_wait(body["wait"], schema)
    item = body.get("item")
    if not isinstance(item, str) or not ITEM_ID.fullmatch(item):
        raise ConversionError("malformed work item id")
    if type(body.get("rev")) is not int or body["rev"] < 1:
        raise ConversionError("malformed work message revision")
    if "title" not in body or "status" not in body:
        raise ConversionError("work message lacks title or status")
    if body["status"] == CONTINUED:
        if row.get("author") != "role:worker" or body["kind"] not in {"transition", "completion"}:
            raise ConversionError("continued requires a worker-authored transition and completion")
        if {"proof", "proof_bundle", "completion_policy", "completion_evidence"} & body.keys():
            raise ConversionError("continued events cannot carry completion proof fields")
    return body


def checked_seal(row: dict, body: dict) -> dict:
    """Read a deterministic chain-completion marker and its canonical manifest."""
    payload = body.get("body")
    try:
        manifest = json.loads(payload, parse_constant=reject_constant)
        encoded = canonical(manifest).decode("utf-8").rstrip("\n")
    except (ValueError, TypeError, RecursionError, UnicodeError) as exc:
        raise ConversionError("malformed chain-seal manifest: " + bounded(exc)) from exc
    if not isinstance(manifest, dict):
        raise ConversionError("malformed chain-seal manifest fields")
    version = manifest.get("version")
    fields = {"version", "count", "last", "digest"}
    if version == 3:
        fields.add("native_digest")
        if body["status"] not in TERMINAL or not is_digest(manifest.get("native_digest")):
            raise ConversionError("malformed chain-seal native terminal binding")
    if version == 2 or (version == 3 and "reopens" in manifest):
        fields.add("reopens")
    if set(manifest) != fields:
        raise ConversionError("malformed chain-seal manifest fields")
    if (type(version) is not int or version not in (1, 2, 3)
            or type(manifest["count"]) is not int
            or manifest["count"] < 1 or not isinstance(manifest["last"], str)
            or not MESSAGE_ID.fullmatch(manifest["last"])
            or not is_digest(manifest["digest"])):
        raise ConversionError("malformed chain-seal manifest values")
    if "reopens" in manifest:
        reopens = manifest["reopens"]
        if not isinstance(reopens, list) or not reopens or len(reopens) > MAX_REOPEN_EVENTS:
            raise ConversionError("malformed chain-seal reopen entries")
        previous_rev = 1
        seen = set()
        for entry in reopens:
            if not isinstance(entry, list) or len(entry) != 5:
                raise ConversionError("malformed chain-seal reopen entry")
            identifier, event_rev, challenged_rev, challenger, reason_digest = entry
            if (not isinstance(identifier, str) or not MESSAGE_ID.fullmatch(identifier)
                    or type(event_rev) is not int or not 2 <= event_rev <= MAX_REVISIONS
                    or event_rev <= previous_rev or challenged_rev != event_rev - 1
                    or type(challenged_rev) is not int or not isinstance(challenger, str)
                    or not IDENTIFIER.fullmatch(challenger) or not is_digest(reason_digest)
                    or chain_event_version(body["item"], event_rev, "transition", identifier) < 2
                    or identifier in seen):
                raise ConversionError("malformed chain-seal reopen values")
            previous_rev = event_rev
            seen.add(identifier)
    if payload != encoded:
        raise ConversionError("chain-seal manifest is not canonical JSON")
    if (body["kind"] != "transition" or body.get("reason") != CHAIN_SEAL_REASON):
        raise ConversionError("chain-seal does not use its reserved transition form")
    if row["id"] != chain_seal_id(body["item"], manifest["count"], manifest["digest"]):
        raise ConversionError("chain-seal id does not match its manifest")
    if row.get("refs", []) != [manifest["last"]]:
        raise ConversionError("chain-seal does not reference its final event")
    return manifest


def reopen_map(manifest: dict) -> dict[str, dict]:
    """Recover the exact source markers committed by a version-2 or version-3 seal."""
    return {entry[0]: {"challenged_rev": entry[2], "challenger": entry[3],
                       "reason_digest": entry[4]}
            for entry in manifest.get("reopens", [])}


def validate_sealed_events(
        seal: tuple[dict, dict, dict], events: list[tuple[dict, dict]]) -> dict[str, dict]:
    """Check a seal against every earlier event in its converted generation."""
    row, body, manifest = seal
    ordered = sorted(events, key=lambda entry: entry[0]["seq"])
    if not ordered or len(ordered) != manifest["count"]:
        raise ConversionError("chain-seal event count does not match")
    previous = None
    for event_row, event_body in ordered:
        expected = [] if previous is None else [previous]
        if event_row.get("refs", []) != expected:
            raise ConversionError("converted work chain refs do not follow the previous event")
        if previous is None and (event_body["kind"] != "item" or event_body["rev"] != 1):
            raise ConversionError("converted work chain does not begin at its seed")
        previous = event_row["id"]
    last_row, last_body = ordered[-1]
    if (row["seq"] <= last_row["seq"] or manifest["last"] != last_row["id"]
            or body["rev"] != last_body["rev"] or body["status"] != last_body["status"]
            or body["title"] != last_body["title"]):
        raise ConversionError("chain-seal does not match the final event")
    material = [{"id": event_row["id"], "body": event_body,
                 "refs": event_row.get("refs", [])} for event_row, event_body in ordered]
    expected_manifest = chain_manifest(material, manifest.get("reopens"), manifest.get("native_digest"))
    if expected_manifest != manifest:
        raise ConversionError("chain-seal digest does not match its events")
    return reopen_map(manifest)


def follows_live_predecessor(row: dict, body: dict, previous: str) -> bool:
    refs = row.get("refs", [])
    # Additional refs are only candidates here; replay proves their bindings.
    return refs == [previous] or (
        work_open_requests.is_request_transition(row, body) and refs[0] == previous
    ) or (
        row.get("author") == "role:worker" and body["kind"] == "transition"
        and body.get("reason") == WAIT_RESOLUTION_REASON and isinstance(refs, list)
        and len(refs) == 2 and refs.count(previous) == 1
    )


def validate_native_events(events: list[tuple[dict, dict]]) -> None:
    """Require ordinary work messages to form one predecessor-linked thread."""
    previous = None
    for row, body in sorted(events, key=lambda entry: entry[0]["seq"]):
        if body["kind"] == "item":
            if previous is not None:
                raise ConversionError("duplicate work item seed")
            if body["rev"] != 1:
                raise ConversionError("work item seed is not at revision 1")
        else:
            if previous is None:
                raise ConversionError("native work event has no seed")
            if not follows_live_predecessor(row, body, previous):
                raise ConversionError(
                    "native work event refs do not follow the previous event "
                    f"(id {row['id']} at seq {row['seq']})")
        previous = row["id"]


def parsed_wait(payload: object, schema: dict) -> dict:
    """Decode a declared wait body into its bounded object."""
    if not isinstance(payload, str):
        raise ConversionError("work wait body is not a string")
    try:
        wait = json.loads(payload, parse_constant=reject_constant)
        size = len(canonical(wait)) - 1  # canonical framing adds one LF
    except (ValueError, TypeError, RecursionError) as exc:
        raise ConversionError("malformed work wait: " + bounded(exc)) from exc
    if not isinstance(wait, dict):
        raise ConversionError("work wait is not an object")
    if size > declared(schema, "body").get("max", 32768):
        raise ConversionError("work wait exceeds its declared bound")
    if "smoke_refs" in wait:
        smoke_refs_field(wait["smoke_refs"], "work wait smoke_refs")
    return wait


def checked_proof_bundle(body: dict) -> dict | None:
    """Bind the declared proof digest to the exact canonical bundle it carries."""
    has_proof, has_bundle = "proof" in body, "proof_bundle" in body
    if has_proof and not has_bundle:
        raise ConversionError("work proof bundle is missing")
    if has_bundle and not has_proof:
        raise ConversionError("orphan work proof bundle without a proof digest")
    if not has_proof:
        return None
    payload = body["proof_bundle"]
    if not isinstance(payload, str):
        raise ConversionError("work proof bundle is not a string")
    try:
        size = len(payload.encode("utf-8"))
        bundle = json.loads(payload, parse_constant=reject_constant)
        encoded = canonical(bundle)
    except (ValueError, TypeError, RecursionError, UnicodeError) as exc:
        raise ConversionError("malformed work proof bundle: " + bounded(exc)) from exc
    if size > MAX_EVENT_BYTES:
        raise ConversionError("work proof bundle exceeds its byte bound")
    if not isinstance(bundle, dict) or encoded.decode("utf-8") != payload:
        raise ConversionError("work proof bundle is not canonical JSON")
    if hashlib.sha256(encoded).hexdigest() != body["proof"]:
        raise ConversionError("work proof bundle does not match its digest")
    return bundle


def checked_completion_bundle(body: dict) -> dict | None:
    """Check the recorded format, without re-verifying the underlying result."""
    bundle = checked_proof_bundle(body)
    if body["status"] != "done":
        if bundle is not None and {"completion_policy", "completion_evidence"}.intersection(bundle):
            raise ConversionError("only done completions carry completion policy and evidence")
        return bundle
    if bundle is None:
        raise ConversionError("done completion has no digest-bound proof bundle")
    evidence = bundle.get("completion_evidence")
    try:
        policy = recorded_policy(bundle)
        if policy == HOLDER_ATTESTATION:
            validate_attestation(evidence)
    except CompletionEvidenceError as exc:
        raise ConversionError(str(exc)) from exc
    if policy == VERIFIED_SNAPSHOT and evidence is not None:
        raise ConversionError(f"{policy}: inline evidence is not accepted")
    return bundle


def lookup_fact(lookup: FactLookup | None, key: str, kind: str) -> dict:
    """Read a trusted exact-key fact without exposing source errors."""
    if lookup is None:
        raise ConversionError(f"{kind} resolution fact source is unavailable")
    try:
        fact = lookup(key)
    except Exception:
        raise ConversionError(f"{kind} resolution fact source is unavailable") from None
    if not isinstance(fact, dict):
        raise ConversionError(f"{kind} resolution fact is missing")
    return fact


def is_digest(value) -> bool:
    return isinstance(value, str) and DIGEST.fullmatch(value) is not None


def checked_instant(value, source: str) -> dt.datetime:
    """Parse one bounded, timezone-aware kernel timestamp or fail closed."""
    try:
        return timestamp(value, source)
    except ConversionError:
        raise ConversionError(f"{source} timestamp is unavailable") from None


def terminal_digest_of(view: dict) -> str:
    """Hash terminal state without creation metadata to preserve existing proof digests."""
    if "created_at" in view:
        view = {name: value for name, value in view.items() if name != "created_at"}
    return hashlib.sha256(canonical(view)).hexdigest()


def record_terminal(proofs: list | None, rev: int, state: str, view: dict, seq: int) -> str:
    """Append one fully replayed terminal projection and return its digest."""
    digest = terminal_digest_of(view)
    if proofs is not None:
        proofs.append((rev, state, digest, seq))
    return digest


def record_state(timeline: list | None, rev: int, state: str, digest: str | None,
                 seq: int) -> None:
    """Append a bounded state fact; only completed terminal states need a digest."""
    if timeline is not None:
        timeline.append((rev, state, digest, seq))


def supersession_evidence(snapshot_lookup, blocked, wait, event):
    """Read the publisher decision and exact receipt, never a caller projection."""
    delivery = delivery_value(blocked)
    if not delivery or blocked["status"] != "blocked" or wait["kind"] != "publication_ci":
        raise ConversionError("publication supersession requires a delivered block")
    try:
        evidence = snapshot_lookup.supersession(blocked, wait, event)
    except Exception:
        raise ConversionError("publication supersession unavailable") from None
    if (not isinstance(evidence, dict) or set(evidence) != {
            "snapshot_id", "code_digest", "publication_id", "receipt_digest", "source_digest"}
            or not all(is_digest(value) for value in evidence.values())
            or evidence["code_digest"] in (wait["code_digest"], delivery["code_digest"])):
        raise ConversionError("publication does not supersede wait and delivery")
    return evidence


def checked_wait_resolution(current: dict, row: dict, body: dict,
                            verify_resolution=None, *, wait_event: dict | None = None) -> dict | None:
    """Verify a live resolution's exact wait binding and bounded evidence bundle."""
    has_proof = "proof" in body or "proof_bundle" in body
    marked = body.get("reason") == WAIT_RESOLUTION_REASON
    if not marked:
        return None
    if not has_proof:
        if row.get("author") == "role:worker":
            raise ConversionError("live wait resolution proof bundle is missing")
        return None  # Older host-authored records may use this ordinary reason text.
    bundle = checked_proof_bundle(body)
    wait = current.get("wait")
    evidence = bundle.get("evidence") if isinstance(bundle, dict) else None
    if (not isinstance(bundle, dict)
            or set(bundle) != {"wait_rev", "wait_digest", "evidence"}
            or type(bundle["wait_rev"]) is not int
            or bundle["wait_rev"] != current["rev"]
            or not isinstance(wait, dict)
            or bundle["wait_digest"] != hashlib.sha256(canonical(wait)).hexdigest()
            or not isinstance(evidence, dict) or not evidence
            or current["status"] != "blocked" or body["status"] != "open"
            or current.get("holder") is None
            or body.get("holder") != current["holder"]
            or body.get("scope") != current.get("scope")):
        raise ConversionError("wait resolution is not bound to the held blocked state")
    if "queue" in wait and (
            not isinstance(wait["queue"], str) or not wait["queue"]
            or evidence.get("queue") != wait["queue"]
            or not isinstance(evidence.get("message_id"), str)
            or not MESSAGE_ID.fullmatch(evidence["message_id"])):
        raise ConversionError("outside-fact resolution lacks its matching message reference")
    if row.get("author") == "role:worker":
        if current.get("holder") != row["author"]:
            raise ConversionError("live wait resolution was not authored by its holder")
        if verify_resolution is None:
            raise ConversionError("live wait resolution verifier is unavailable")
        if wait.get("kind") == "publication_ci" and "source_digest" in evidence:
            if (not wait_event or row.get("refs") != [wait_event["id"]] or "wait" in body
                    or body.get("snapshot") != evidence.get("snapshot_id")
                    or body.get("publication_id") != evidence.get("publication_id")
                    or any(body.get(k) != current.get(k) for k in ("delivery", "smoke_refs"))):
                raise ConversionError("publication supersession binding mismatch")
            if wait_event["body"].get("kind") == "wait":
                item, rev = current["item"], current["rev"]
                check_resolution_wait_event(
                    wait_event, wait, item=item, rev=rev, holder=current["holder"], split=True,
                    expected_id=chain_message_id_v5(item, rev, "wait"),
                    expected_ref=chain_message_id_v5(item, rev, "transition"))
        verify_resolution(current, bundle, row, wait_event)
    return bundle


def check_resolution_wait_event(wait_event: dict | None, wait: dict, *, item: str,
                                rev: int, holder: str, expected_id: str,
                                expected_ref: str, split: bool = False) -> None:
    """Bind the live inline block or host split overlay to its exact predecessor."""
    if not isinstance(wait_event, dict):
        raise ConversionError("wait resolution lacks its exact current wait event")
    body = wait_event.get("body")
    if (wait_event.get("id") != expected_id
            or wait_event.get("queue") != "work"
            or wait_event.get("removed", False) is not False
            or wait_event.get("refs") != [expected_ref]
            or wait_event.get("author") not in (("host",) if split else ("host", holder))
            or not isinstance(body, dict)
            or body.get("kind") != ("wait" if split else "transition")
            or body.get("item") != item or body.get("rev") != rev
            or body.get("status") != "blocked" or body.get("holder") != holder):
        raise ConversionError(
            "wait resolution does not bind the exact current wait event")
    if split:
        if ("wait" in body or "delivery" in body or "delivery_schema" in body
                or body.get("body") != canonical(wait).decode().removesuffix("\n")):
            raise ConversionError("invalid sealed wait overlay")
        return
    payload = body.get("wait")
    if not isinstance(payload, str):
        raise ConversionError(
            "wait resolution does not bind the exact current wait event")
    try:
        decoded = json.loads(payload, parse_constant=reject_constant)
    except (ValueError, TypeError, RecursionError) as exc:
        raise ConversionError(
            "wait resolution does not bind the exact current wait event") from exc
    if decoded != wait:
        raise ConversionError(
            "wait resolution does not bind the exact current wait event")


def check_wait_result_resolution(wait: dict, bundle: dict, wait_event: dict | None,
                                 resolution_row: dict, *,
                                 message_lookup: FactLookup | None) -> None:
    """Validate one receipt resolution against its exact trusted host result.

    Shared by replay and the live writer: the evidence projection, the
    deterministic ``[wait_event, result]`` refs and the trusted host result
    identity, body binding and availability are all checked. Anything
    missing or mismatched fails closed; caller evidence is never trusted.
    """
    evidence = bundle.get("evidence") if isinstance(bundle, dict) else None
    kind = wait.get("kind") if isinstance(wait, dict) else None
    refs = resolution_row.get("refs", []) if isinstance(resolution_row, dict) else []
    result_id = evidence.get("result_id") if isinstance(evidence, dict) else None
    if (not isinstance(evidence, dict)
            or set(evidence) != {"result_id", "observed_at", "detail"}
            or not isinstance(result_id, str)
            or not MESSAGE_ID.fullmatch(result_id) or wait_event is None
            or not isinstance(wait_event, dict)
            or refs != [wait_event.get("id"), result_id]):
        raise ConversionError(
            "wait-result resolution lacks its matching result reference")
    result = lookup_fact(message_lookup, result_id, "wait-result")
    try:
        validate_resolution_result(result, wait_event,
                                   holder=resolution_row.get("author"),
                                   wait_kind=kind, bundle=bundle,
                                   resolution_at=resolution_row.get("at"))
    except (TypeError, ValueError, RecursionError) as exc:
        raise ConversionError(
            "invalid wait-result resolution: " + bounded(exc)) from exc


def check_outside_fact_resolution(wait: dict, bundle: dict, wait_event: dict | None,
                                   resolution_row: dict, *,
                                   message_lookup: FactLookup | None) -> None:
    """Validate one outside-fact resolution against its exact trusted message.

    Shared by replay and the live writer: the evidence projection, the
    deterministic ``[wait_event, message]`` refs and the trusted host
    message identity, verbatim body and availability are all checked.
    Anything missing or mismatched fails closed; caller evidence is never
    trusted.
    """
    evidence = bundle.get("evidence") if isinstance(bundle, dict) else None
    observation = wait.get("observation") if isinstance(wait, dict) else None
    message_id = evidence.get("message_id") if isinstance(evidence, dict) else None
    queue = wait.get("queue") if isinstance(wait, dict) else None
    refs = resolution_row.get("refs", []) if isinstance(resolution_row, dict) else []
    if (not isinstance(evidence, dict)
            or set(evidence) != {"queue", "message_id"}
            or not isinstance(queue, str) or not queue
            or evidence.get("queue") != queue or not isinstance(message_id, str)
            or not MESSAGE_ID.fullmatch(message_id) or wait_event is None
            or not isinstance(wait_event, dict)
            or refs != [wait_event.get("id"), message_id]
            or not isinstance(observation, str) or not observation.strip()):
        raise ConversionError(
            "outside-fact resolution lacks its matching message reference")
    message = lookup_fact(message_lookup, message_id, "outside-fact")
    body = message.get("body")
    if (message.get("id") != message_id or message.get("queue") != queue
            or message.get("author") not in ("operator", "host")
            or message.get("removed", False) is not False
            or not isinstance(body, dict) or body.get("body") != observation):
        raise ConversionError(
            "outside-fact resolution message does not match the wait")
    checked_instant(message.get("at"), "outside-fact message")
    resolution_at = checked_instant(resolution_row.get("at"), "outside-fact resolution")
    deliver_at = message.get("deliver_at")
    if (deliver_at is not None
            and checked_instant(deliver_at, "outside-fact delivery") >= resolution_at):
        raise ConversionError(
            "outside-fact message was not available before the resolution")


def check_open_request(current: dict, row: dict, body: dict, previous: str,
                       message_lookup: FactLookup | None) -> None:
    request_id = row["refs"][1]
    request = lookup_fact(message_lookup, request_id, "open-request")
    expected = work_open_requests.transition_args(request, current, previous)
    if (request.get("id") != request_id or row["id"] != expected["id"]
            or row["refs"] != expected["refs"] or body != expected["body"]):
        raise ConversionError("open request does not bind the exact work transition")
    deliver_at = request.get("deliver_at")
    if deliver_at is not None:
        due = checked_instant(deliver_at, "open request delivery")
        if due > checked_instant(row.get("at"), "open request transition"):
            raise ConversionError("open request was not due at the transition")


def apply_completion(current: dict | None, row: dict, body: dict,
                     legacy_done_scope_pending: bool) -> tuple[dict, bool]:
    """Validate one terminal proof against its transition and apply it.

    The archive carries this proof as a separate completion message; a live
    terminal transition may carry the same proof fields in one event. Both
    paths share this validation, so the resulting state is identical.
    """
    if current is None:
        raise ConversionError("work completion has no state")
    check_immutable_fields(current, body, has_description=True)
    check_event_scope(current, body, "completion")
    if row.get("author") == "role:worker" and body.get("holder") is not None:
        raise ConversionError("live work completion cannot claim a holder")
    if body["rev"] != current["rev"]:
        raise ConversionError("work completion revision mismatch")
    if body["status"] not in CLOSED:
        raise ConversionError("work completion status is not terminal")
    if current.get("kind") == "completion":
        raise ConversionError("duplicate work completion")
    if current["status"] in CLOSED:
        if body["status"] != current["status"]:
            raise ConversionError("work completion disagrees with terminal state")
        for name in ("title", "body", "scope", "reason", "holder"):
            if name in body and body[name] != current.get(name):
                raise ConversionError("work completion rewrites terminal transition state")
        for name in ("snapshot", "checks"):
            if name in current:
                if name not in body:
                    raise ConversionError("work completion omits terminal transition field")
                if body[name] != current[name]:
                    raise ConversionError("work completion rewrites terminal transition state")
    else:
        retirement_fields = {"holder", "snapshot", "checks", "proof", "proof_bundle"}
        reason = body.get("reason")
        retirement = (
            current["status"] in {"open", "doing", "blocked"}
            and current["rev"] == MAX_REVISIONS
            and body["status"] == "dropped"
            and isinstance(reason, str) and bool(reason.strip())
            and reason.strip() == reason
            and not retirement_fields.intersection(body)
        )
        if not retirement:
            raise ConversionError("work completion has no terminal state transition")
    proof_bundle = checked_completion_bundle(body)
    checked_completion_delivery(current, proof_bundle)
    if legacy_done_scope_pending:
        if row.get("author") != "host":
            raise ConversionError("first scope at done requires an authenticated host completion")
        if proof_bundle is None:
            raise ConversionError("legacy done scope introduction lacks completion metadata")
        if "delivery_schema" in proof_bundle:
            raise ConversionError("delivery-schema completion cannot introduce accepted scope")
        legacy_done_scope_pending = False
    updated = dict(current)
    updated["kind"] = "completion"
    updated["status"] = body["status"]
    for name in ("title", "body", "scope", "reason"):
        if name in body:
            updated[name] = body[name]
    for name in ("holder", "snapshot", "checks", "proof", "proof_bundle"):
        if name in body:
            updated[name] = body[name]
        else:
            updated.pop(name, None)
    updated.pop("wait", None)
    return updated, legacy_done_scope_pending


def replay_item(events: list[tuple[dict, dict]], schema: dict,
                inventory_ids: set[str],
                reopen_markers: dict[str, dict] | None = None, *,
                verify_resolution=None, message_lookup: FactLookup | None = None,
                snapshot_lookup: FactLookup | None = None,
                terminal_proofs: list | None = None, state_timeline: list | None = None) -> dict:
    """Replay one candidate and verify every completion challenge marker.

    When ``terminal_proofs`` is given, every fully replayed terminal
    projection is appended as ``(rev, state, digest, seq)`` in replay order.
    When ``state_timeline`` is given, every fully replayed state is appended
    as ``(rev, state, digest, seq)`` in replay order. Both summaries stay
    bounded by the candidate's own events (at most its revisions) and let
    callers validate exact terminal-at-resolution evidence without rescanning
    history per claim.
    """
    current = None
    reopen_markers = {} if reopen_markers is None else reopen_markers
    used_reopens = set()
    legacy_done_scope_pending = False
    blocked_wait_pending = False
    closing_receipt_pending = False
    wait_event = None
    for index, (row, body) in enumerate(events):
        kind, rev = body["kind"], body["rev"]
        if closing_receipt_pending and kind != "completion":
            raise ConversionError("terminal transition is missing its immediate completion")
        if legacy_done_scope_pending and kind != "completion":
            raise ConversionError("legacy done scope introduction requires completion metadata")
        if blocked_wait_pending and kind != "wait":
            raise ConversionError("blocked work state is missing its same-revision wait")
        if row["id"] in inventory_ids:
            if current is not None:
                raise ConversionError("inventory projection conflicts with replayed events")
            current = dict(body)
            # Inventory projections do not carry lifecycle events such as waits.
            blocked_wait_pending = False
            wait_event = None
            digest = (record_terminal(terminal_proofs, current["rev"], current["status"],
                                      current, row["seq"])
                      if current["status"] in TERMINAL else None)
            record_state(state_timeline, current["rev"], current["status"],
                         digest, row["seq"])
        elif kind == "item":
            if current is not None:
                raise ConversionError("duplicate work item seed")
            if rev != 1:
                raise ConversionError("work item seed is not at revision 1")
            check_live_seed(row, body)
            current = dict(body)
            if row.get("author") == "role:worker" and (created_at := row.get("at")) is not None:
                checked_instant(created_at, "work seed created_at")
                current["created_at"] = created_at
            record_state(state_timeline, current["rev"], current["status"],
                         None, row["seq"])
            blocked_wait_pending = current["status"] == "blocked"
            wait_event = None
        elif kind == "transition":
            if current is None:
                raise ConversionError("work transition has no seed")
            if current["status"] == CONTINUED:
                raise ConversionError("continued work cannot transition again")
            if rev != current["rev"] + 1:
                raise ConversionError("work transition revision gap")
            allow_content_revision = (
                row.get("author") == "role:worker"
                and current["status"] not in CLOSED
                and body["status"] not in CLOSED
            )
            check_immutable_fields(current, body, has_description=True,
                                   allow_content_revision=allow_content_revision)
            check_transition_scope(current, body, row.get("author"))
            if work_open_requests.is_request_transition(row, body):
                if not index:
                    raise ConversionError("open request transition has no preceding work event")
                check_open_request(current, row, body, events[index - 1][0]["id"], message_lookup)
                resolution = None  # The operator's verbatim reason is not a proof marker.
            else:
                resolution = checked_wait_resolution(current, row, body, verify_resolution,
                                                     wait_event=wait_event)
            has_proof = "proof" in body or "proof_bundle" in body
            # A live worker drop carries its whole retirement in one event:
            # the archive completion only repeats the dropped state and reason.
            inline_drop = (resolution is None and body["status"] == "dropped"
                           and row.get("author") == "role:worker")
            inline_completion = (resolution is None and body["status"] in TERMINAL
                                 and (has_proof or inline_drop))
            if has_proof and resolution is None and not inline_completion:
                raise ConversionError("work transition carries completion proof fields")
            previous_status = current["status"]
            reopening = previous_status == "done" and body["status"] == "open"
            if previous_status == "dropped" and body["status"] != "done":
                raise ConversionError("dropped work can only be corrected to done")
            if previous_status == "done" and not reopening:
                raise ConversionError("completed work requires an audited reopen transition")
            marker = reopen_markers.get(row["id"])
            if reopening:
                if body.get("holder") is not None or body.get("snapshot") is not None:
                    raise ConversionError("completion reopen retains holder or snapshot state")
                if current["rev"] > MAX_REOPEN_REV:
                    raise ConversionError("completion reopen exceeds revision headroom")
                if (current.get("kind") != "completion"
                        or not isinstance(current.get("proof"), str)
                        or not isinstance(current.get("proof_bundle"), str)):
                    raise ConversionError("completion reopen has no proved prior completion")
                reason = body.get("reason")
                if (not isinstance(reason, str) or not 1 <= len(reason) <= MAX_TEXT
                        or not reason.strip() or "\x00" in reason):
                    raise ConversionError("completion reopen reason is invalid")
                try:
                    reason_digest = hashlib.sha256(canonical(reason)).hexdigest()
                except (ValueError, TypeError, RecursionError, UnicodeError) as exc:
                    raise ConversionError("completion reopen reason cannot be encoded: "
                                          + bounded(exc)) from exc
                if marker is None:
                    author = row.get("author")
                    if author != "role:worker":
                        raise ConversionError(
                            "completion reopen lacks a marker or live worker author")
                    marker = {"challenged_rev": current["rev"],
                              "challenger": "worker", "reason_digest": reason_digest}
                elif row.get("author") not in (None, "host"):
                    raise ConversionError("archived completion reopen has a non-host author")
                if (not isinstance(marker, dict)
                        or set(marker) != {"challenged_rev", "challenger", "reason_digest"}
                        or type(marker["challenged_rev"]) is not int
                        or marker["challenged_rev"] != current["rev"]
                        or not isinstance(marker["challenger"], str)
                        or not IDENTIFIER.fullmatch(marker["challenger"])
                        or marker["reason_digest"] != reason_digest):
                    raise ConversionError("completion reopen marker does not match its event")
                if row["id"] in reopen_markers:
                    used_reopens.add(row["id"])
            elif marker is not None:
                raise ConversionError("chain-seal reopen marker does not name a challenge")
            checked_delivery_binding(current, body, snapshot_lookup=snapshot_lookup,
                                       is_reopening=reopening, author=row.get("author"))
            check_live_transition(current, row, body, resolution)
            replacement = dict(body)
            if (row.get("author") == "role:worker"
                    and ("delivery_schema" in current or "delivery" in current)
                    and "delivery_schema" not in body and "delivery" not in body):
                # Before runtime wiring, live tails omit these fields. Preserve
                # the exact prior state rather than silently erasing the binding.
                replacement["delivery_schema"] = current["delivery_schema"]
                replacement["delivery"] = current["delivery"]
            for name in ("origin", "created_at"):
                if name in current:
                    replacement[name] = current[name]
            if reopening:
                replacement["reopen"] = marker
            if resolution is not None:
                for name in ("reason", "proof", "proof_bundle"):
                    replacement.pop(name, None)
                if "source_digest" in resolution["evidence"]:
                    # Retention pins belong to the event, not the reopened work.
                    replacement.pop("snapshot", None)
                    replacement.pop("publication_id", None)
                replacement["wait_resolution"] = resolution
            inline_wait = (parsed_wait(body.get("wait"), schema)
                           if "wait" in body else None)
            next_body = events[index + 1][1] if index + 1 < len(events) else None
            replacement_wait = (inline_wait is not None
                                and inline_wait != current.get("wait"))
            if (not replacement_wait and body["status"] == "blocked"
                    and isinstance(next_body, dict)
                    and next_body.get("kind") == "wait"
                    and next_body.get("item") == body["item"]
                    and next_body.get("rev") == body["rev"]
                    and next_body.get("status") == "blocked"):
                next_wait = parsed_wait(next_body.get("body"), schema)
                replacement_wait = next_wait != current.get("wait")
            check_transition_effect(current, replacement, replacement_wait=replacement_wait)
            legacy_done_scope_pending = (
                body["status"] == "done"
                and current.get("scope") is None
                and body.get("scope") is not None
            )
            if legacy_done_scope_pending and row.get("author") != "host":
                raise ConversionError("first scope at done requires an authenticated host transition")
            current = replacement
            if inline_completion:
                current, legacy_done_scope_pending = apply_completion(
                    current, row, body, legacy_done_scope_pending)
                digest = (record_terminal(terminal_proofs, current["rev"],
                                          current["status"], current, row["seq"])
                          if current["status"] in TERMINAL else None)
                record_state(state_timeline, current["rev"], current["status"],
                             digest, row["seq"])
                blocked_wait_pending = False
                closing_receipt_pending = False
                wait_event = None
            else:
                if inline_wait is not None:
                    check_live_wait_holder(current, row, body)
                    current = {**current, "wait": inline_wait}
                    wait_event = row
                else:
                    wait_event = None
                if current["status"] != CONTINUED:  # Record closure only after the receipt.
                    record_state(state_timeline, current["rev"], current["status"],
                                 None, row["seq"])
                blocked_wait_pending = current["status"] == "blocked" and inline_wait is None
                closing_receipt_pending = current["status"] in CLOSED
        elif kind == "wait":
            if current is None:
                raise ConversionError("work wait has no state")
            if current["status"] not in {"blocked", "doing"}:
                raise ConversionError("work wait state is neither blocked nor doing")
            if wait_event is not None:
                raise ConversionError("duplicate work wait for revision")
            check_immutable_fields(current, body, has_description=False)
            check_event_scope(current, body, "wait")
            check_live_wait_holder(current, row, body)
            if rev != current["rev"]:
                raise ConversionError("work wait revision mismatch")
            if body["status"] != current["status"]:
                raise ConversionError("work wait disagrees with the current status")
            current = {**current, "wait": parsed_wait(body.get("body"), schema)}
            record_state(state_timeline, current["rev"], current["status"],
                         None, row["seq"])
            blocked_wait_pending = False
            wait_event = row
        else:
            current, legacy_done_scope_pending = apply_completion(
                current, row, body, legacy_done_scope_pending)
            digest = (record_terminal(terminal_proofs, current["rev"], current["status"],
                                      current, row["seq"])
                      if current["status"] in TERMINAL else None)
            record_state(state_timeline, current["rev"], current["status"],
                         digest, row["seq"])
            closing_receipt_pending = False

    if legacy_done_scope_pending:
        raise ConversionError("legacy done scope introduction requires completion metadata")
    if blocked_wait_pending:
        raise ConversionError("blocked work state is missing its same-revision wait")
    if closing_receipt_pending:
        raise ConversionError("terminal transition is missing its immediate completion")
    if set(reopen_markers) != used_reopens:
        raise ConversionError("chain-seal contains an unmatched completion reopen marker")
    if current is None:
        raise ConversionError("work candidate has no state")
    return current


def prior_complete_view(legacy: list[tuple[dict, dict]],
                        inventories: list[tuple[dict, dict]],
                        schema: dict, inventory_ids: set[str],
                        sealed: list[tuple[dict, dict]] | None = None,
                        reopen_markers: dict[str, dict] | None = None, *,
                        sealed_at: int = 0, verify_resolution=None,
                        message_lookup: FactLookup | None = None,
                        snapshot_lookup: FactLookup | None = None, state_events: StateEvents) -> tuple[dict, dict, list, list] | None:
    """Rank fully replayed candidates and retain their bounded evidence indexes.

    The terminal summary maps exact ``(rev, state, digest)`` to the sequence
    that proves completion (at least the seal when a sealed chain is required).
    The state timeline records only the winning candidate at each point, using
    the same revision/source/sequence ranking as the current view. It stores
    ``(proven, seq, rev, state, digest)`` so object evidence can validate its
    target's exact state without rescanning history per claim.
    """
    candidates = []
    archival_error = None
    terminal_union: dict[tuple, int] = {}
    timeline_events: list = []

    def merge(proofs: list, effective: str | None = None) -> None:
        for rev, state, digest, seq in proofs:
            proven = max(seq, sealed_at) if effective == "sealed" else seq
            key = (rev, state, digest)
            previous = terminal_union.get(key)
            terminal_union[key] = proven if previous is None else min(previous, proven)

    def merge_timeline(timeline: list, source: str, rank: int,
                       effective: str | None = None) -> None:
        for rev, state, digest, seq in timeline:
            proven = max(seq, sealed_at) if effective == "sealed" else seq
            timeline_events.append((proven, seq, source, rank, rev, state, digest))

    chain = legacy if any(body["kind"] == "item" for _, body in legacy) else []
    if chain:
        proofs: list = []
        timeline: list = []
        try:
            view = replay_item(chain, schema, inventory_ids, terminal_proofs=proofs,
                               state_timeline=timeline, snapshot_lookup=snapshot_lookup)
        except ConversionError as exc:
            archival_error = exc
        else:
            index_state_events(state_events, chain)
            merge(proofs)
            merge_timeline(timeline, "legacy", 1)
            candidates.append((view["rev"], 1, chain[-1][0]["seq"], view, chain))
    # Each already-validated inventory row is an immutable rank-0 candidate.
    index_state_events(state_events, inventories)
    for inv_row, inv_body in inventories:
        state = inv_body["status"]
        digest = terminal_digest_of(inv_body) if state in TERMINAL else None
        if digest is not None:
            merge([(inv_body["rev"], state, digest, inv_row["seq"])])
        timeline_events.append((inv_row["seq"], inv_row["seq"], inv_row["id"], 0,
                                inv_body["rev"], state, digest))
    snapshot = max(inventories,
                   key=lambda value: (value[1]["rev"], value[0]["seq"]),
                   default=None)
    if snapshot is not None:
        view = replay_item([snapshot], schema, inventory_ids, snapshot_lookup=snapshot_lookup)
        candidates.append((view["rev"], 0, snapshot[0]["seq"], view, [snapshot]))
    if sealed:
        proofs = []
        sealed_timeline: list = []
        view = replay_item(sealed, schema, inventory_ids, reopen_markers,
                           verify_resolution=verify_resolution, message_lookup=message_lookup,
                           snapshot_lookup=snapshot_lookup,
                           terminal_proofs=proofs, state_timeline=sealed_timeline)
        index_state_events(state_events, sealed)
        merge(proofs, "sealed")
        merge_timeline(sealed_timeline, "sealed", 2, "sealed")
        candidates.append((view["rev"], 2, sealed[-1][0]["seq"], view, sealed))
    if candidates:
        _, _, _, view, events = max(candidates, key=lambda candidate: candidate[:3])
        winner = None
        winning_timeline = []
        for proven, seq, source, rank, rev, state, digest in sorted(
                timeline_events, key=lambda value: (value[0], value[1])):
            # A terminal transition is provisional until its immediate
            # completion receipt; it cannot become the selected state yet.
            if state in TERMINAL and digest is None:
                continue
            candidate = (rev, rank, seq, state, digest)
            # A validated candidate only advances revisions/sequences, so its
            # ranking key is monotone and the winner never needs a full rescan.
            if winner is None or candidate[:3] > winner[:3]:
                winner = candidate
            selected_state = (winner[0], winner[3], winner[4])
            if not winning_timeline or winning_timeline[-1][2:] != selected_state:
                winning_timeline.append((proven, seq, *selected_state))
        return view, dict(terminal_union), winning_timeline, events
    if archival_error is not None:
        raise archival_error
    return None


def non_live_message_ids(sealed_versions: dict[str, int], other_archives: set[str],
                         inventory_ids: set[str]) -> set[str]:
    """Combine archive ids once before native-row filtering."""
    return other_archives.union(sealed_versions, inventory_ids)


def index_state_events(index: StateEvents, events: Iterable[tuple[dict, dict]]) -> None:
    """Index exact states from fully replayed candidates, not waits or seals."""
    index.update((row["id"], (row, body)) for row, body in events if body["kind"] != "wait")


def project(messages, schema=None, *, snapshot_lookup: FactLookup | None = None,
            message_lookup: FactLookup | None = None,
            queue_query: QueueQuery | None = None) -> list[dict]:
    """Replay work history with optional trusted exact-id lookups.

    The snapshot lookup returns a retained binding (``id``, ``code_digest``);
    the message lookup returns an authenticated, readable queue message envelope
    including its kernel ``at`` and optional ``deliver_at`` timestamps. For a
    live outside fact or open request, an authenticated work event ref proves
    prior existence; an explicit ``deliver_at`` is checked against the work
    event's ``at``. Request timestamps do not prove commit order. Both lookups
    return None or raise when they cannot establish the fact. These inputs
    must come from trusted storage or results, not from the worker's proof.
    Object evidence requires the target's complete work thread in ``messages``:
    the exact ``rev``/``state``/``digest`` terminal projection that is the
    target's last validated state before the resolution sequence, proven
    complete before that sequence by a fully replayed target history. A prior
    terminal later reopened before the resolution does not prove it; an
    immutable terminal proof stays valid when the target reopens only after
    the resolution. A valid terminal v2 inventory projection also proves
    a resolution. Incomplete, unsealed, active or missing targets do not.
    Validation uses bounded per-item summaries (terminal revisions plus a
    state timeline) and never rescans history per claim. Continued transitions
    additionally need indexed outgoing evidence from ``queue_query`` with both
    endpoints in ``messages``.
    """
    views, events, _, _ = _replay(messages, declaration() if schema is None else schema,
                                  snapshot_lookup=snapshot_lookup, message_lookup=message_lookup)
    _require_continuations(events, queue_query, lambda _, event: events.get(event))
    return views


def terminal_rows(messages, schema=None, *, snapshot_lookup: FactLookup | None = None,
                  message_lookup: FactLookup | None = None,
                  queue_query: QueueQuery | None = None) -> list[dict]:
    """Return exact terminal payloads and seed creators for receipt matching.

    Only a selected lifecycle chain yields a row: an inventory-only closed
    projection has no exact terminal transition or retirement completion and
    is omitted. A terminal transition is preferred over its same-revision
    completion proof; a retirement completion is the terminal event when the
    last stored revision is not itself terminal. Reopened items are open and
    contribute no row. The seed ``creator`` is carried unchanged, or null when
    the chain predates that field. Continued transitions must first prove
    their exact indexed outgoing edge through ``queue_query``, as in
    ``project``; without it, continued work refuses.
    """
    views, state_events, selected_events, _ = _replay(
        messages, declaration() if schema is None else schema,
        snapshot_lookup=snapshot_lookup, message_lookup=message_lookup,
        include_selected_events=True)
    _require_continuations(state_events, queue_query,
                           lambda _, event: state_events.get(event))
    rows = []
    for view in views:
        if view.get("status") not in TERMINAL:
            continue
        chain = selected_events.get(view.get("item"))
        if not chain:
            continue
        seed = chain[0][1] if chain[0][1].get("kind") == "item" else {}
        candidates = [
            body for _, body in chain
            if body.get("rev") == view["rev"]
            and body.get("kind") in ("transition", "completion")
            and body.get("status") == view["status"]]
        if not candidates:
            continue
        body = next((candidate for candidate in candidates
                     if candidate.get("kind") == "transition"), candidates[-1])
        rows.append({"payload": dict(body), "creator": seed.get("creator")})
    return rows


def _replay(messages, schema: dict, *, snapshot_lookup: FactLookup | None,
            message_lookup: FactLookup | None,
            include_selected_events: bool = False) -> tuple[list[dict], StateEvents, dict, dict[str, str]]:
    """Validate the lifecycle first, then let the reader prove continuation edges."""
    seen: set[str] = set()
    sealed_events: dict[str, dict[int, list[tuple[dict, dict]]]] = {}
    seals: dict[str, list[tuple[dict, dict, dict]]] = {}
    legacy_events: dict[str, list[tuple[dict, dict]]] = {}
    inventories: dict[str, list[tuple[dict, dict]]] = {}
    sealed_versions: dict[str, int] = {}
    other_archives: set[str] = set()
    inventory_ids: set[str] = set()
    all_items: dict[str, list[tuple[dict, dict]]] = {}
    for index, raw in enumerate(messages):
        row = check_row(raw, index)
        message_id = row["id"]
        if message_id in seen:
            raise ConversionError("duplicate work message id")
        seen.add(message_id)
        body = checked_body(row, schema)
        item, rev, kind = body["item"], body["rev"], body["kind"]
        all_items.setdefault(item, []).append((row, body))
        version = chain_event_version(item, rev, kind, message_id)
        if version >= 2:
            sealed_events.setdefault(item, {}).setdefault(version, []).append((row, body))
            sealed_versions[message_id] = version
        elif version == 1:
            legacy_events.setdefault(item, []).append((row, body))
            other_archives.add(message_id)
        elif (kind == "transition" and body.get("reason") == CHAIN_SEAL_REASON
              and not work_open_requests.is_request_transition(row, body)):
            seals.setdefault(item, []).append((row, body, checked_seal(row, body)))
            other_archives.add(message_id)
        else:
            version = inventory_version(body, message_id, row.get("refs"))
            if not version:
                continue
            inventory_ids.add(message_id)
            # A removed standalone v1 successor could expire while an
            # older v1 projection survives, so v1 is never a fallback.
            if version == 2:
                inventories.setdefault(item, []).append((row, body))

    non_live_ids = non_live_message_ids(sealed_versions, other_archives, inventory_ids)

    for item_rows in all_items.values():
        for row, _body in item_rows:
            author = row.get("author")
            if author is None:
                # Pure replay callers may supply already-validated bodies;
                # both queue-backed readers require this fact before replay.
                continue
            expected_author = "host" if row["id"] in non_live_ids else "role:worker"
            if author != expected_author:
                raise ConversionError(
                    "work message author does not match its archival/live writer policy")
    # Bounded per-item terminal summaries. Each object claim records its
    # resolution sequence and terminal reference for validation below.
    object_claims: list[tuple[int, dict]] = []

    def verify_resolution(current, bundle, resolution_row, wait_event):
        wait = current["wait"]
        evidence = bundle["evidence"]
        kind = wait.get("kind")
        refs = resolution_row.get("refs", [])
        if kind == "publication_ci" and "source_digest" in evidence:
            # A split overlay pins the wait; the replayed transition owns delivery.
            blocked = current if wait_event["body"]["kind"] == "wait" else wait_event["body"]
            if evidence != supersession_evidence(snapshot_lookup, blocked, wait, wait_event["id"]):
                raise ConversionError("publication supersession proof mismatch")
            return
        if kind in ("ci", "publication_ci", "proposal_merged"):
            check_wait_result_resolution(wait, bundle, wait_event, resolution_row,
                                         message_lookup=message_lookup)
            return
        if kind != "outside_fact" and len(refs) != 1:
            raise ConversionError("only an outside-fact resolution or a wait-result resolution may carry a second ref")
        if kind == "code_change":
            baseline = wait.get("digest")
            if (set(evidence) != {"snapshot_id", "code_digest"}
                    or not all(is_digest(value) for value in evidence.values())
                    or not is_digest(baseline) or evidence["code_digest"] == baseline):
                raise ConversionError("code-change resolution does not identify changed code")
            snapshot_id = evidence["snapshot_id"]
            binding = lookup_fact(snapshot_lookup, snapshot_id, "code-change")
            if binding.get("id") != snapshot_id or binding.get("code_digest") != evidence["code_digest"]:
                raise ConversionError("code-change resolution snapshot binding mismatch")
        elif kind == "outside_fact":
            check_outside_fact_resolution(wait, bundle, wait_event, resolution_row,
                                          message_lookup=message_lookup)
        elif kind == "object_resolved":
            target = evidence.get("event")
            if (set(evidence) != {"event", "digest", "rev", "state"}
                    or not isinstance(target, str) or not ITEM_ID.fullmatch(target)
                    or wait.get("subject") != {"type": "work_item", "id": target}
                    or not is_digest(evidence["digest"])
                    or type(evidence["rev"]) is not int
                    or not 1 <= evidence["rev"] <= MAX_REVISIONS
                    or evidence["state"] not in ("done", "dropped")):
                raise ConversionError("object resolution lacks its matching terminal reference")
            object_claims.append((resolution_row["seq"], evidence))
        else:
            raise ConversionError("unsupported live wait resolution kind")

    states: dict[str, dict] = {}
    state_events: StateEvents = {}
    selected_events = {}
    selected_seals: dict[str, str] = {}
    # Exact terminal evidence per item: (rev, state, digest) -> proven-complete seq.
    # Bounded per-item state timelines: sorted (proven, seq, rev, state, digest).
    # Both are built once per item during its own replay; validation below only
    # looks up the claimed revisions and their timeline predecessor, never
    # rescanning history per claim.
    terminal_index: dict[str, dict[tuple, int]] = {}
    timeline_index: dict[str, list] = {}
    items = set(all_items) | set(seals)
    for item in sorted(items):
        versions = sealed_events.get(item, {})
        complete = []
        for seal in seals.get(item, []):
            last_id = seal[2]["last"]
            version = sealed_versions.get(last_id, 0)
            events = versions.get(version, [])
            before = [(row, body) for row, body in events if row["seq"] < seal[0]["seq"]]
            markers = validate_sealed_events(seal, before)
            complete.append((seal, markers, events, version))
        item_rows = all_items.get(item, [])
        live_rows = [(row, body) for row, body in item_rows
                     if body["kind"] in EVENT_KINDS
                     and row["id"] not in non_live_ids]
        legacy = legacy_events.get(item, [])
        inventory = inventories.get(item, [])
        if complete:
            latest, markers, events, version = max(
                complete, key=lambda value: value[0][0]["seq"])
            seal_row = latest[0]
            chain = [(row, body) for row, body in events if row["seq"] < seal_row["seq"]]
            unsealed = [row for row, _ in events if row["seq"] > seal_row["seq"]]
            if live_rows and unsealed:
                raise ConversionError(
                    f"live work events intersect an incomplete v{version} generation")
            if any(row["seq"] <= seal_row["seq"] for row, _ in live_rows):
                raise ConversionError("live work event precedes the sealed boundary")
            tail = chain[-1][0]["id"]
            for live_row, live_body in sorted(live_rows, key=lambda value: value[0]["seq"]):
                if live_body["kind"] == "item":
                    raise ConversionError("live work event cannot reseed a sealed converted item")
                if not follows_live_predecessor(live_row, live_body, tail):
                    raise ConversionError(
                        "live work event refs do not extend the sealed converted chain "
                        f"(id {live_row['id']} at seq {live_row['seq']})")
                tail = live_row["id"]
            candidate_ids = {row["id"] for row, _ in chain}
            candidate_ids.update(row["id"] for row, _ in live_rows)
            candidate = [(row, body) for row, body in item_rows
                         if row["id"] in candidate_ids]
            selected = prior_complete_view(legacy, inventory, schema, inventory_ids,
                                           candidate, markers, sealed_at=seal_row["seq"],
                                           verify_resolution=verify_resolution,
                                           message_lookup=message_lookup,
                                           snapshot_lookup=snapshot_lookup, state_events=state_events)
            # prior_complete_view raises when no complete candidate exists.
            assert selected is not None
            if (not live_rows and selected[3]
                    and selected[3][-1][0]["id"] == latest[2]["last"]):
                selected_seals[item] = seal_row["id"]
        elif versions:
            if live_rows:
                raise ConversionError("live work events require a complete sealed converted chain")
            selected = prior_complete_view(legacy, inventory, schema, inventory_ids,
                                           snapshot_lookup=snapshot_lookup,
                                           state_events=state_events)
            if selected is None:
                raise ConversionError("converted work chain has no complete seal or legacy view")
        elif legacy or inventory:
            if live_rows:
                raise ConversionError("live work events require a sealed converted chain")
            selected = prior_complete_view(legacy, inventory, schema, inventory_ids,
                                           snapshot_lookup=snapshot_lookup,
                                           state_events=state_events)
            if selected is None:
                raise ConversionError("work history has no complete v1 or inventory view")
        elif live_rows:
            if any(row["id"] in inventory_ids for row, _ in item_rows):
                raise ConversionError("live work events require a sealed converted chain")
            validate_native_events(live_rows)
            proofs: list = []
            timeline: list = []
            replayed = replay_item(live_rows, schema, inventory_ids,
                                   verify_resolution=verify_resolution, message_lookup=message_lookup,
                                   snapshot_lookup=snapshot_lookup,
                                   terminal_proofs=proofs,
                                   state_timeline=timeline)
            index_state_events(state_events, live_rows)
            selected = (replayed,
                        {(rev, state, digest): seq for rev, state, digest, seq in proofs},
                        sorted((seq, seq, rev, state, digest)
                               for rev, state, digest, seq in timeline), live_rows)
        else:
            continue
        states[item], terminal_index[item], timeline_index[item] = selected[:3]
        if include_selected_events:
            selected_events[item] = selected[3]

    # Every object claim must name the exact terminal projection that is the
    # target's last validated state before the resolution sequence. A prior
    # terminal later reopened before the resolution does not prove it; an
    # immutable terminal proof stays valid when the target reopens only after
    # the resolution. Valid terminal v2 inventory projections also prove a
    # resolution; incomplete, unsealed, active or missing targets do not. The
    # bounded per-item summaries above make each claim one terminal lookup
    # plus one timeline predecessor lookup. Sequential non-overlapping waits
    # are allowed: overlapping active waits cannot both prove terminal
    # evidence, so no separate global cycle check is needed.
    for seq, evidence in object_claims:
        target = evidence["event"]
        key = (evidence["rev"], evidence["state"], evidence["digest"])
        proven = terminal_index.get(target, {}).get(key)
        if proven is None or proven >= seq:
            raise ConversionError("object resolution lacks matching earlier terminal work evidence")
        timeline = timeline_index.get(target, [])
        previous = bisect_left(timeline, (seq,)) - 1
        if previous < 0 or timeline[previous][2:] != key:
            raise ConversionError("object resolution lacks matching earlier terminal work evidence")
    return ([states[item] for item in sorted(states)], state_events, selected_events,
            selected_seals)


def project_query_pages(pages: Iterable[tuple[str | None, dict]], item: str,
                        schema: dict, *, snapshot_lookup: FactLookup | None = None,
                        message_lookup: FactLookup | None = None) -> list[dict]:
    """Replay one complete query thread using the same trusted external lookups."""
    return project(_query_rows(pages, item, schema), schema,
                   snapshot_lookup=snapshot_lookup, message_lookup=message_lookup)


def _query_pages(queue_query: QueueQuery, args: dict, page_limit: int = MAX_PAGES, *,
                 limit_message: str | None = None) -> Iterable[tuple[str | None, dict]]:
    if type(page_limit) is not int or not 1 <= page_limit <= sys.maxsize:
        raise ConversionError("invalid work query page limit")
    cursor = None
    for _ in range(page_limit):
        page = queue_query(args if cursor is None else {**args, "cursor": cursor})
        yield cursor, page
        cursor = page["next"]  # The consumer validates the page before advancing.
        if cursor is None:
            return
    raise ConversionError(limit_message or f"work query exceeds {page_limit} pages")


def _query_result_rows(pages: Iterable[tuple[str | None, dict]],
                       page_limit: int = MAX_PAGES, *,
                       limit_message: str | None = None) -> Iterable[object]:
    """Yield rows only through a bounded, coherent cursor chain."""
    if type(page_limit) is not int or not 1 <= page_limit <= sys.maxsize:
        raise ConversionError("invalid work query page limit")
    expected = view_at = None
    used_cursors = set()
    for page_number, (cursor, page) in enumerate(pages, 1):
        if page_number > page_limit:
            raise ConversionError(limit_message or f"work query exceeds {page_limit} pages")
        if cursor != expected or cursor in used_cursors:
            raise ConversionError("broken work query cursor chain")
        used_cursors.add(cursor)
        if (not isinstance(page, dict) or not isinstance(page.get("rows"), list)
                or len(page["rows"]) > MAX_ROWS or "next" not in page or "more" not in page):
            raise ConversionError("malformed work query page")
        stamp = page.get("view_at")
        timestamp(stamp, "work query view_at")
        if view_at is not None and stamp != view_at:
            raise ConversionError("inconsistent work query view_at")
        view_at = stamp
        expected = page["next"]
        if expected is None:
            if page.get("pending") is not False or page["more"] is not False:
                raise ConversionError("work query page is not exhausted")
        elif (not isinstance(expected, str) or not 1 <= len(expected) <= MAX_CURSOR_CHARS
              or not expected.strip() or expected in used_cursors
              or page.get("pending") is not True or page["more"] is not None):
            raise ConversionError("invalid work query continuation")

        yield from page["rows"]

    if view_at is None or expected is not None:
        raise ConversionError("work query history is incomplete")


def _query_rows(pages: Iterable[tuple[str | None, dict]], item: str, schema: dict, *,
                require_queue: bool = False) -> list[dict]:
    if not isinstance(item, str) or not ITEM_ID.fullmatch(item):
        raise ConversionError("malformed work item id")
    if not isinstance(schema, dict):
        raise ConversionError("work query replay requires a declared schema")

    rows: dict[int, dict] = {}
    tombstones: dict[int, str] = {}
    for raw in _query_result_rows(pages, MAX_THREAD_PAGES):
        if not isinstance(raw, dict):
            raise ConversionError("work query row is not an object")
        message = raw.get("message")
        removed = raw.get("removed")
        if removed is True and message is None:
            seq = raw.get("seq")
            identifier = raw.get("id")
            if (type(seq) is not int or seq < 1
                    or not isinstance(identifier, str)
                    or not MESSAGE_ID.fullmatch(identifier)):
                raise ConversionError("malformed work query row")
            if seq in rows or seq in tombstones:
                raise ConversionError("duplicate work query sequence")
            tombstones[seq] = identifier
            continue
        if removed is not False or message is None:
            raise ConversionError("work query row is removed, null or missing its removal flag")
        if not isinstance(message, dict) or set(message) != {"body", "refs"}:
            raise ConversionError("malformed work query message")
        refs = message["refs"]
        if not isinstance(refs, list) or any(
            not isinstance(ref, str) or not MESSAGE_ID.fullmatch(ref) for ref in refs
        ):
            raise ConversionError("malformed work query message refs")
        row = check_row({"seq": raw.get("seq"), "id": raw.get("id"),
                         "author": raw.get("author"), "at": raw.get("at"),
                         "queue": raw.get("queue") if require_queue else raw.get("queue", QUEUE),
                         "removed": removed, **message}, len(rows), require_author=True)
        candidate = row["body"].get("item")
        if not isinstance(candidate, str) or not ITEM_ID.fullmatch(candidate):
            raise ConversionError("malformed work query item id")
        if candidate != item:
            continue  # Other visible scheduled messages are not this thread.
        if row["seq"] in rows or row["seq"] in tombstones:
            raise ConversionError("duplicate work query sequence")
        rows[row["seq"]] = row

    for tomb_seq, tomb_id in tombstones.items():
        superseded = False
        for seq, live in rows.items():
            if seq <= tomb_seq or live.get("author") != "host":
                continue
            refs = live.get("refs")
            if not isinstance(refs, list) or tomb_id not in refs:
                continue
            if inventory_version(live["body"], live["id"], refs) == 2:
                superseded = True
                break
        if not superseded:
            raise ConversionError("work query row is removed, null or missing its removal flag")
    return [rows[seq] for seq in sorted(rows)]


def _validate_lineage_edges(edges, lookup_event, *, source_item=None, source_event=None):
    for edge in edges:
        if source_item is not None and edge["source_item"] != source_item:
            raise ConversionError("lineage source item does not match the continued item")
        if source_event is not None and edge["source_event"] != source_event:
            raise ConversionError("lineage source event does not match the continued event")
        for end in ("source", "target"):
            endpoint, event, rev = (edge[f"{end}_{field}"] for field in ("item", "event", "rev"))
            match = lookup_event(endpoint, event)
            if match is None:
                raise ConversionError(f"lineage {end} event has no validated work state")
            row, body = match
            if (row["id"] != event or body["item"] != endpoint or body["rev"] != rev
                    or row.get("author") not in ("role:worker", "host")):
                raise ConversionError(f"lineage {end} event does not match its authenticated work state")
            if end == "source" and (row["author"], body["kind"], body["status"]) != (
                    "role:worker", "transition", CONTINUED):
                raise ConversionError("lineage source event is not a worker continued transition")


def _lineage_page(queue_query, lookup_event, item, direction, **options) -> dict:
    """Check a direct page against exact events from validated work threads."""
    try:
        page = work_lineage.project_page(queue_query, item, direction, **options)
    except ValueError as exc:
        raise ConversionError(str(exc)) from exc
    _validate_lineage_edges(page["edges"], lookup_event)
    return page


def _lineage_source_event(queue_query, lookup_event, item, event) -> dict:
    """Prove a continuation using the source-event index, not sibling scans."""
    try:
        page = work_lineage.project_source_event(queue_query, event)
    except ValueError as exc:
        raise ConversionError(str(exc)) from exc
    _validate_lineage_edges(page["edges"], lookup_event,
                            source_item=item, source_event=event)
    return page


def _require_continuations(events: StateEvents, queue_query: QueueQuery | None, lookup_event,
                          *, witnessed=()) -> None:
    """Prove each exact continuation through its indexed source-event edge."""
    for event, (_, body) in events.items():
        if body["status"] != CONTINUED or body["kind"] != "transition" or event in witnessed:
            continue
        if queue_query is None:
            raise ConversionError("continued work requires a lineage query")
        page = _lineage_source_event(queue_query, lookup_event, body["item"], event)
        if not page["edges"]:
            raise ConversionError("continued work has no outgoing edge for its transition")


def _indexed_threads(queue_query, schema, *, snapshot_lookup, message_lookup,
                     dependency_page_limit, include_selected_events=False):
    """Reuse the same indexed work reads for dependencies and lineage endpoints."""
    raw_threads = {}
    normal = dependency_page_limit is None
    remaining_pages = MAX_THREAD_PAGES + MAX_DEPENDENCY_THREADS if normal else dependency_page_limit
    remaining_threads = MAX_DEPENDENCY_THREADS

    def charge_page():
        nonlocal remaining_pages
        if not remaining_pages:
            raise ConversionError("object-resolution dependency page limit exceeded")
        remaining_pages -= 1

    def thread_rows(endpoint, *, dependency):
        args = {"queue": QUEUE, "query": {
            "scope": {"field": "body.item", "value": endpoint},
            "select": ["seq", "queue", "id", "author", "at", "removed", "message"],
            "limit": MAX_ROWS,
        }}

        def read_page(request):
            if dependency:
                charge_page()
            return queue_query(request)

        return _query_rows(_query_pages(read_page, args, MAX_THREAD_PAGES), endpoint, schema,
                           require_queue=True)

    @cache
    def thread(endpoint, prospective=None):
        nonlocal remaining_threads
        new_dependencies = set()
        pending, scheduled, histories = [endpoint], {endpoint}, {}
        if prospective is not None and prospective != endpoint:
            pending.append(prospective)
            scheduled.add(prospective)
        while pending:
            current = pending.pop()
            if current not in raw_threads:
                dependency = current != endpoint
                if normal and dependency:
                    if not remaining_threads:
                        raise ConversionError("object-resolution dependency thread limit exceeded")
                    remaining_threads -= 1
                    new_dependencies.add(current)
                raw_threads[current] = thread_rows(current, dependency=dependency)
            rows = raw_threads[current]
            histories[current] = rows
            for row in rows:
                body = row["body"]
                if body.get("reason") != WAIT_RESOLUTION_REASON:
                    continue
                bundle = checked_proof_bundle(body)
                evidence = bundle.get("evidence") if isinstance(bundle, dict) else None
                target = evidence.get("event") if isinstance(evidence, dict) else None
                if isinstance(target, str) and ITEM_ID.fullmatch(target) and target not in scheduled:
                    pending.append(target)
                    scheduled.add(target)
        messages = sorted((row for rows in histories.values() for row in rows),
                          key=lambda row: row["seq"])
        replay = _replay(messages, schema, snapshot_lookup=snapshot_lookup,
                         message_lookup=message_lookup,
                         include_selected_events=include_selected_events)
        # A prepended correction can add one page. Reserve it once per
        # newly fetched dependency, using the validated current state.
        for view in replay[0]:
            if (view["item"] in new_dependencies and view["status"] == "dropped"
                    and view["rev"] < MAX_REVISIONS):
                charge_page()
        return replay

    def lookup_event(endpoint, event):
        return thread(endpoint)[1].get(event)

    return thread, lookup_event


def project_thread(queue_query: QueueQuery, item: str, schema: dict, *,
                   snapshot_lookup: FactLookup | None = None,
                   message_lookup: FactLookup | None = None) -> dict | None:
    """Return a validated view, selected events and its direct current seal if any.

    ``seal_event`` is the exact seal ID only when it directly seals the selected
    event tail; a live descendant or an unsealed view returns None.
    """
    return project_with_dependency(queue_query, item, schema, snapshot_lookup=snapshot_lookup,
                                   message_lookup=message_lookup)[0]


def project_with_dependency(queue_query, item, schema, *, snapshot_lookup, message_lookup,
                            prospective_target: Callable[[dict | None], str] | None = None):
    """Replay a thread and optionally its proposed resolution dependency together."""
    thread, lookup_event = _indexed_threads(
        queue_query, schema, snapshot_lookup=snapshot_lookup, message_lookup=message_lookup,
        dependency_page_limit=None, include_selected_events=True)

    def selected_thread(replay):
        views, _, selected, seal_events = replay
        for view in views:
            if view["item"] == item:
                return {"item": view, "events": selected[item],
                        "seal_event": seal_events.get(item)}
        return None

    replay = thread(item)
    target_view = None
    if prospective_target is not None:
        # Discover the proposed edge before lineage reads can cache its endpoint
        # outside the dependency budget. Reuse the indexed rows for both passes.
        target = prospective_target(selected_thread(replay))
        replay = thread(item, target)
        target_view = next((v for v in replay[0] if v["item"] == target), None)
    _require_continuations(replay[1], queue_query, lookup_event)
    return selected_thread(replay), target_view


def thread_audit_report(thread: dict | None, item: str) -> dict:
    """Summarize one validated indexed thread without exposing event bodies."""
    result = {"item": item, "coverage": "selected_thread_only",
              "source_coverage_proved": False, "thread_found": thread is not None,
              "current": None, "event_count": 0, "events": [], "seal_event": None}
    if thread is None:
        return result
    if (not isinstance(thread, dict) or not isinstance(thread.get("item"), dict)
            or not isinstance(thread.get("events"), list)):
        raise ConversionError("malformed validated work thread")
    current, entries = thread["item"], thread["events"]
    audited = []
    for entry in entries:
        if not isinstance(entry, (tuple, list)) or len(entry) != 2:
            raise ConversionError("malformed validated work thread event")
        row, body = entry
        if not isinstance(row, dict) or not isinstance(body, dict):
            raise ConversionError("malformed validated work thread event")
        audited.append({"id": row["id"], "seq": row["seq"], "refs": row["refs"],
                        "kind": body["kind"], "rev": body["rev"],
                        "status": body["status"]})
    result.update(current={"rev": current["rev"], "status": current["status"]},
                  event_count=len(audited), events=audited,
                  seal_event=thread["seal_event"])
    return result



CHANGES_VERSION = 1
CHANGES_DEFAULT_LIMIT = 25
CHANGES_LIMIT_MIN = 1
CHANGES_LIMIT_MAX = 64
CHANGES_OUTER_CURSOR_MAX_CHARS = 2048
_CHANGES_SELECT = ["seq", "queue", "id", "author", "at", "deliver_at", "removed", "message"]
_HEX32 = re.compile(r"[0-9a-f]{32}\Z")


def _changes_check_generation(token) -> str:
    if not isinstance(token, str) or ":" not in token:
        raise ConversionError("invalid change cursor generation")
    incarnation, _, counter_text = token.partition(":")
    if _HEX32.fullmatch(incarnation) is None:
        raise ConversionError("invalid change cursor generation")
    try:
        counter = int(counter_text)
    except ValueError:
        raise ConversionError("invalid change cursor generation") from None
    if not 0 <= counter <= INTEGER_LIMIT or f"{incarnation}:{counter}" != token:
        raise ConversionError("invalid change cursor generation")
    return token


def _changes_cursor_encode(*, after, fence, generation, view_at, last, inner, limit, targets_digest=None) -> str:
    payload = {"v": CHANGES_VERSION, "after": after, "fence": fence,
               "generation": generation, "view_at": view_at,
               "last": last, "inner": inner, "limit": limit}
    if targets_digest is not None:
        payload["targets_digest"] = targets_digest
    try:
        raw = canonical(payload)
    except (ValueError, TypeError, RecursionError) as exc:
        raise ConversionError("change cursor cannot be encoded: " + bounded(exc)) from exc
    token = base64.urlsafe_b64encode(raw).decode("ascii")
    if len(token) > CHANGES_OUTER_CURSOR_MAX_CHARS:
        raise ConversionError("change cursor exceeds its bound")
    return token


def _changes_cursor_decode(token, *, targets_digest=None) -> dict:
    if not isinstance(token, str) or not token.strip() or len(token) > CHANGES_OUTER_CURSOR_MAX_CHARS:
        raise ConversionError("invalid change cursor; full resync required")
    try:
        raw = base64.b64decode(token, altchars=b"-_", validate=True)
        if base64.urlsafe_b64encode(raw).decode("ascii") != token:
            raise ValueError("non-canonical cursor encoding")
        payload = json.loads(raw.decode("utf-8"), parse_constant=reject_constant)
        if not isinstance(payload, dict) or canonical(payload) != raw:
            raise ValueError("non-canonical cursor payload")
    except (ValueError, TypeError, RecursionError) as exc:
        raise ConversionError("invalid change cursor; full resync required") from exc
    if targets_digest is not None and payload.pop("targets_digest", None) != targets_digest:
        raise ConversionError("audit cursor target configuration changed; full resync required")
    if set(payload) != {"v", "after", "fence", "generation", "view_at", "last", "inner", "limit"}:
        raise ConversionError("invalid change cursor; full resync required")
    if type(payload["v"]) is not int or payload["v"] != CHANGES_VERSION:
        raise ConversionError("unsupported change cursor version; full resync required")
    after, fence = payload["after"], payload["fence"]
    last, inner, limit = payload["last"], payload["inner"], payload["limit"]
    if (type(after) is not int or type(fence) is not int
            or not 0 <= after <= INTEGER_LIMIT or not 0 <= fence <= INTEGER_LIMIT):
        raise ConversionError("invalid change cursor; full resync required")
    if type(limit) is not int or not CHANGES_LIMIT_MIN <= limit <= CHANGES_LIMIT_MAX:
        raise ConversionError("invalid change cursor; full resync required")
    if type(last) is not int or not 0 <= last <= INTEGER_LIMIT:
        raise ConversionError("invalid change cursor; full resync required")
    if fence == 0:
        if inner is not None or payload["view_at"] is not None or last != after:
            raise ConversionError("invalid change cursor; full resync required")
    else:
        if not after < fence or not after < last <= fence:
            raise ConversionError("invalid change cursor; full resync required")
        if (not isinstance(inner, str) or not 1 <= len(inner) <= MAX_CURSOR_CHARS
                or not inner.strip()):
            raise ConversionError("invalid change cursor; full resync required")
        timestamp(payload["view_at"], "change cursor view_at")
    _changes_check_generation(payload["generation"])
    return payload


def _changes_replacement_guard(queue_query):
    """Refuse work rows whose queue-level replacement meaning is unprojected."""
    def guarded(request):
        if not isinstance(request, dict) or request.get("queue") != QUEUE:
            return queue_query(request)
        query = request.get("query")
        selected = query.get("select") if isinstance(query, dict) else None
        if not isinstance(selected, list) or any(not isinstance(field, str) for field in selected):
            raise ConversionError("malformed work change query selection")
        selected = list(selected)
        for field in ("replaces", "replaced_by"):
            if field not in selected:
                selected.append(field)
        return queue_query({**request, "query": {**query, "select": selected}})
    return guarded


def _changes_validate_global_page(page, *, bound) -> None:
    if (not isinstance(page, dict) or not isinstance(page.get("rows"), list)
            or len(page["rows"]) > bound or "next" not in page or "more" not in page
            or "pending" not in page):
        raise ConversionError("malformed work change query page")
    stamp = page.get("view_at")
    timestamp(stamp, "work change query view_at")
    gen = page.get("generation")
    _changes_check_generation(gen)
    hw = page.get("high_water")
    if type(hw) is not int or not 0 <= hw <= INTEGER_LIMIT:
        raise ConversionError("malformed work change query window")
    nxt = page["next"]
    if nxt is None:
        if page.get("pending") is not False or page.get("more") is not False:
            raise ConversionError("work change query page is not exhausted")
    else:
        if (not isinstance(nxt, str) or not 1 <= len(nxt) <= MAX_CURSOR_CHARS
                or not nxt.strip() or page.get("pending") is not True or page.get("more") is not None):
            raise ConversionError("invalid work change query continuation")


def _changes_validate_row(raw, *, view_at, after, fence, schema) -> tuple[int, str]:
    if not isinstance(raw, dict):
        raise ConversionError("work change row is not an object")
    seq, identifier = raw.get("seq"), raw.get("id")
    if type(seq) is not int or not 1 <= seq <= INTEGER_LIMIT:
        raise ConversionError("malformed work change sequence")
    if not isinstance(identifier, str) or not MESSAGE_ID.fullmatch(identifier):
        raise ConversionError("malformed work change message id")
    if not after < seq <= fence:
        raise ConversionError("work change row is outside its window")
    if raw.get("replaces") is not None or raw.get("replaced_by") is not None:
        raise ConversionError("work change view cannot project queue-replaced messages")
    removed, message = raw.get("removed"), raw.get("message")
    if removed is not False or message is None:
        raise ConversionError("work change window has a removal or pending row")
    created_at = timestamp(raw.get("at"), "work change event at")
    if created_at > timestamp(view_at, "work change query view_at"):
        raise ConversionError("work change event is after its pinned view")
    deliver_at = raw.get("deliver_at")
    if deliver_at is not None:
        due = timestamp(deliver_at, "work change deliver_at")
        if due > timestamp(view_at, "work change query view_at"):
            raise ConversionError("work change window has a pending delayed row")
    if not isinstance(message, dict) or set(message) != {"body", "refs"}:
        raise ConversionError("malformed work change message")
    refs = message["refs"]
    if (not isinstance(refs, list) or any(
            not isinstance(ref, str) or not MESSAGE_ID.fullmatch(ref) for ref in refs)):
        raise ConversionError("malformed work change message refs")
    row = check_row({"seq": seq, "id": identifier, "author": raw.get("author"),
                     "at": raw.get("at"), "queue": raw.get("queue"),
                     "removed": removed, **message}, 0,
                    require_author=True)
    try:
        body = checked_body(row, schema)
    except ConversionError as exc:
        raise ConversionError("malformed work change event: " + bounded(exc)) from exc
    candidate = body.get("item")
    if not isinstance(candidate, str) or not ITEM_ID.fullmatch(candidate):
        raise ConversionError("work change event has an unknown item")
    return seq, candidate


def _changes_scope_latest_seq(queue_query, item, *, after, fence, pinned_generation,
                              pinned_view_at, schema) -> int:
    if not isinstance(item, str) or not ITEM_ID.fullmatch(item):
        raise ConversionError("malformed work item id")
    request = {"queue": QUEUE, "query": {
        "scope": {"field": "body.item", "value": item},
        "where": {"op": "and", "args": [
            {"op": "gt", "field": "seq", "value": after},
            {"op": "le", "field": "seq", "value": fence}]},
        "select": list(_CHANGES_SELECT), "limit": 1}}
    try:
        page = queue_query(request)
    except Denied as exc:
        raise ConversionError("work change scope query unavailable: " + bounded(exc)) from exc
    if (not isinstance(page, dict) or not isinstance(page.get("rows"), list)
            or len(page["rows"]) > 1 or "next" not in page or "more" not in page
            or "pending" not in page):
        raise ConversionError("malformed work change scope query page")
    stamp = page.get("view_at")
    timestamp(stamp, "work change scope query view_at")
    gen, hw = page.get("generation"), page.get("high_water")
    _changes_check_generation(gen)
    if type(hw) is not int or hw != fence:
        raise ConversionError("work change window moved during its scan")
    if gen != pinned_generation:
        raise ConversionError("work content generation changed; full resync required")
    nxt = page.get("next")
    if nxt is None:
        if page.get("pending") is not False or page.get("more") is not False:
            raise ConversionError("work change scope query page is not exhausted")
    else:
        if (not isinstance(nxt, str) or not 1 <= len(nxt) <= MAX_CURSOR_CHARS
                or not nxt.strip() or page.get("pending") is not True or page.get("more") is not None):
            raise ConversionError("invalid work change scope query continuation")
    rows = page["rows"]
    if not rows:
        raise ConversionError("work change window has a gap, tombstone or removal")
    seq, scope_item = _changes_validate_row(
        rows[0], view_at=pinned_view_at, after=after, fence=fence, schema=schema)
    if scope_item != item:
        raise ConversionError("work change scope query does not match its item")
    return seq


class _ChangesFenceError(ConversionError):
    """Typed fence/coherence failure inside a fenced per-item replay.

    Raised only for global page/cursor/generation/fence/query-coherence
    failures observed through the pinned fence (generation or window moved,
    view moved, a denied continuation, or pinned-lookup fence violations).
    The integrity audit lets this abort the whole report; per-item query
    denials without continuation evidence and thread validation failures are
    collected instead.
    """


class _ChangesItemQueryError(ConversionError):
    """A per-item replay query was denied without evidence of a stale fence."""


def _changes_raise_query_denial(request, label, exc):
    detail = bounded(exc)
    if isinstance(request, dict) and request.get("cursor") is not None:
        raise _ChangesFenceError(label + " continuation unavailable: " + detail) from exc
    raise _ChangesItemQueryError(label + " unavailable: " + detail) from exc


def _changes_fenced_query(queue_query, fence, pinned_generation, pinned_view_at, *, pending=None):
    try:
        pinned_time = timestamp(pinned_view_at, "pinned work change view_at")
    except ConversionError as exc:
        raise _ChangesFenceError(str(exc)) from exc

    def fenced(request):
        if not isinstance(request, dict) or request.get("queue") != QUEUE:
            try:
                return queue_query(request)
            except Denied as exc:
                _changes_raise_query_denial(request, "work dependency query", exc)
        query = request.get("query")
        if not isinstance(query, dict):
            raise _ChangesFenceError("malformed fenced work query")
        where = query.get("where")
        selected = query.get("select")
        if not isinstance(selected, list) or any(not isinstance(field, str) for field in selected):
            raise _ChangesFenceError("malformed fenced work query selection")
        if "deliver_at" not in selected:
            selected = [*selected, "deliver_at"]
        fence_bound = {"op": "le", "field": "seq", "value": fence}
        if where is None:
            new_where = fence_bound
        elif (isinstance(where, dict) and where.get("op") == "and"
                and isinstance(where.get("args"), list)):
            new_where = {"op": "and", "args": [*where["args"], fence_bound]}
        else:
            new_where = {"op": "and", "args": [where, fence_bound]}
        fenced_request = {**request, "query": {**query, "where": new_where,
                                                   "select": selected}}
        try:
            page = queue_query(fenced_request)
        except Denied as exc:
            _changes_raise_query_denial(fenced_request, "work per-item query", exc)
        try:
            _changes_validate_global_page(page, bound=MAX_ROWS)
            if page.get("generation") != pinned_generation or page.get("high_water") != fence:
                raise _ChangesFenceError("work content generation changed; full resync required")
            if any(row.get("replaces") is not None or row.get("replaced_by") is not None
                   for row in page["rows"] if isinstance(row, dict)):
                raise _ChangesFenceError("work change view cannot project queue-replaced messages")
            for row in page["rows"]:
                if (not isinstance(row, dict) or type(row.get("seq")) is not int
                        or not 1 <= row["seq"] <= fence
                        or row.get("removed") is not False or row.get("message") is None):
                    raise _ChangesFenceError("work fenced replay has an invalid, removed or pending row")
                if pending and pending.pop(row["seq"], row) != row:
                    raise _ChangesFenceError("scanned work event differs from its indexed thread")
                if timestamp(row.get("at"), "work fenced event at") > pinned_time:
                    raise _ChangesFenceError("work fenced replay has an event after the pinned view")
                deliver_at = row.get("deliver_at")
                if deliver_at is not None and timestamp(deliver_at, "work fenced deliver_at") > pinned_time:
                    raise _ChangesFenceError("work fenced replay has a row not due at the pinned view")
        except _ChangesFenceError:
            raise
        except ConversionError as exc:
            raise _ChangesFenceError(str(exc)) from exc
        return page
    return fenced


def _changes_pinned_message_lookup(message_lookup, pinned_view_at):
    if message_lookup is None:
        return None
    try:
        pinned_time = timestamp(pinned_view_at, "pinned work change view_at")
    except ConversionError as exc:
        raise _ChangesFenceError(str(exc)) from exc

    def lookup(message_id):
        try:
            message = message_lookup(message_id)
            if message is None:
                return None
            if not isinstance(message, dict) or (
                    "removed" in message and message["removed"] is not False):
                raise _ChangesFenceError("work dependency message is malformed or removed")
            if timestamp(message.get("at"), "work dependency message at") > pinned_time:
                raise _ChangesFenceError("work dependency message is after the pinned view")
            deliver_at = message.get("deliver_at")
            if deliver_at is not None and timestamp(deliver_at, "work dependency deliver_at") > pinned_time:
                raise _ChangesFenceError("work dependency message is not due at the pinned view")
        except _ChangesFenceError:
            raise
        except ConversionError as exc:
            raise _ChangesFenceError(str(exc)) from exc
        return message

    return lookup


def _changes_replay_one(item, fence, pinned_generation, pinned_view_at, queue_query, schema, *,
                        snapshot_lookup=None, message_lookup=None, expected_rows=None):
    pending = expected_rows.copy() if expected_rows else None
    fenced = _changes_fenced_query(queue_query, fence, pinned_generation, pinned_view_at, pending=pending)
    pinned_message_lookup = _changes_pinned_message_lookup(message_lookup, pinned_view_at)
    try:
        thread = project_thread(fenced, item, schema,
                                snapshot_lookup=snapshot_lookup,
                                message_lookup=pinned_message_lookup)
    except Denied as exc:
        raise _ChangesItemQueryError("work thread dependency unavailable: " + bounded(exc)) from exc
    if pending:
        raise _ChangesFenceError("work thread omitted a scanned event")
    if thread is None:
        raise ConversionError("work change item has no validated thread as of its fence")
    return thread


def _fixed_fence_page(queue_query, schema, *, cursor, limit, targets_digest=None):
    """Read one contiguous descending raw page and advance its advisory checkpoint."""
    bound = integer(limit, CHANGES_LIMIT_MIN, CHANGES_LIMIT_MAX, "window limit")
    prior = (_changes_cursor_decode(cursor, targets_digest=targets_digest)
             if cursor is not None else None)
    if prior and prior["limit"] != bound:
        raise ConversionError("cursor limit does not match requested limit; full resync required")
    after = prior["after"] if prior else 0
    inner = prior["inner"] if prior else None
    where = {"op": "and", "args": [
        {"op": "gt", "field": "seq", "value": after},
        {"op": "le", "field": "seq", "value": INTEGER_LIMIT}]}
    request = {"queue": QUEUE, "query": {
        "where": where, "select": list(_CHANGES_SELECT), "limit": bound}}
    if inner is not None:
        request["cursor"] = inner
    try:
        page = queue_query(request)
    except Denied as exc:
        if inner is not None:
            raise ConversionError(
                "work generation or continuation stale; full resync required: " + bounded(exc)) from exc
        raise ConversionError("work change query unavailable: " + bounded(exc)) from exc
    _changes_validate_global_page(page, bound=bound)
    fence, generation, view_at = page["high_water"], page["generation"], page["view_at"]
    if prior and generation != prior["generation"]:
        raise ConversionError("work content generation changed; full resync required")
    if after > fence:
        raise ConversionError("invalid change cursor; full resync required")
    expected = fence
    if inner is not None:
        if view_at != prior["view_at"] or fence != prior["fence"]:
            raise ConversionError("work change window moved during its scan")
        expected = prior["last"] - 1
    validated = []
    for raw in page["rows"]:
        seq, item = _changes_validate_row(
            raw, view_at=view_at, after=after, fence=fence, schema=schema)
        if seq != expected:
            raise ConversionError("work change window has a gap, tombstone or removal")
        validated.append((item, raw))
        expected -= 1
    complete = page["next"] is None
    if (not validated and after != fence) or complete != (expected == after):
        raise ConversionError("work change window has a gap, tombstone or removal")
    next_cursor = _changes_cursor_encode(
        after=fence if complete else after, fence=0 if complete else fence,
        generation=generation, view_at=None if complete else view_at,
        last=fence if complete else expected + 1, inner=page["next"], limit=bound,
        targets_digest=targets_digest)
    return {"after": after, "fence": fence, "high_water": fence,
            "generation": generation, "view_at": view_at, "limit": bound,
            "has_more": not complete, "window_complete": complete,
            "cursor": cursor, "next_cursor": next_cursor}, validated


def _changes_page_impl(queue_query, schema, *, cursor=None, limit=None,
                       snapshot_lookup=None, message_lookup=None, audit: bool) -> dict:
    """Project latest events; only integrity audit collects local replay failures."""
    queue_query = _changes_replacement_guard(queue_query)
    page, rows = _fixed_fence_page(queue_query, schema, cursor=cursor,
                                   limit=CHANGES_DEFAULT_LIMIT if limit is None else limit)
    fence, generation, view_at = page["fence"], page["generation"], page["view_at"]
    scope_cache = {}
    items, checked, validated_ids, failed = [], [], [], []
    for item, raw in rows:
        seq = raw["seq"]
        if item not in scope_cache:
            scope_cache[item] = _changes_scope_latest_seq(
                queue_query, item, after=page["after"], fence=fence,
                pinned_generation=generation, pinned_view_at=view_at, schema=schema)
        if scope_cache[item] < seq:
            raise ConversionError("work change scope index omitted a scanned event")
        if scope_cache[item] != seq:
            continue
        if audit:
            checked.append(item)
        try:
            thread = _changes_replay_one(item, fence, generation, view_at, queue_query, schema,
                                         snapshot_lookup=snapshot_lookup, message_lookup=message_lookup)
        except _ChangesFenceError:
            raise
        except ConversionError as exc:
            if not audit:
                raise
            failed.append({"item": item, "error": "thread validation failure: " + bounded(exc)})
            continue
        if audit:
            validated_ids.append(item)
        else:
            entry = {"item": item, "current": thread["item"], "latest_seq": seq}
            if thread.get("seal_event") is not None:
                entry["seal_event"] = thread["seal_event"]
            items.append(entry)
    result = {"checked": checked, "validated": validated_ids, "failed": failed} if audit else {"items": items}
    return {**page, "coverage": "bounded_window_page_only", "source_coverage_proved": False,
            "advisory": True, "pre_cutover": True, "store_authoritative": True, **result}


def changes_page(queue_query, schema, *, cursor=None, limit=None,
                 snapshot_lookup=None, message_lookup=None) -> dict:
    """Return one bounded page-local current-item page as of a pinned fence.

    Queue-level replacements are not yet projected: any ``replaces`` or
    ``replaced_by`` fact in a queried work row refuses the whole page.
    Each response scans exactly one bounded global ``work`` queue page
    (``seq > after`` and ``seq <= INTEGER_LIMIT``, ``limit`` rows) plus at most
    one bounded exact ``body.item`` scope probe per scanned row and one fenced
    thread replay per emitted latest. The outer cursor is advisory and
    unauthenticated (kernel continuations stay authenticated; userland holds no
    fence key). Malformed, out-of-range, limit-mismatched or
    generation-mismatched cursors fail closed. Because completed outer
    checkpoints are unauthenticated, a manually altered token may select a
    different watermark; reuse emitted tokens verbatim and never treat them as
    proof of source coverage. The store-backed ``mizu work-items --changes`` scan remains
    authoritative; this view is pre-cutover and advisory and establishes no
    parity or cutover. Coverage is page-local only; ``source_coverage_proved``
    stays false and no total is reported before the pinned scan ends.
    """
    return _changes_page_impl(
        queue_query, schema, cursor=cursor, limit=limit,
        snapshot_lookup=snapshot_lookup, message_lookup=message_lookup, audit=False)


def changes_integrity_audit(queue_query, schema, *, cursor=None, limit=None,
                            snapshot_lookup=None, message_lookup=None) -> dict:
    """Validate each latest item thread in one bounded change page independently.

    This shares the fixed-fence ``changes_page`` scan through one bounded
    page/cursor implementation with an explicit audit mode but replaces the
    fail-fast thread replay with per-item collection: only a per-thread replay
    validation failure for one latest item is recorded as a thread validation
    failure (never labeled proven corruption) and the scan continues with the
    remaining latest items in the same page. Malformed or incomplete global
    pages, cursor or generation changes, scope/window evidence failures, typed
    fence failures inside a per-item replay, and other page-level failures
    still refuse the whole report without partial output.

    The report carries only page-local ``checked``/``validated``/``failed``
    item ids with bounded error diagnostics, ``source_coverage_proved`` false,
    no consistency claim, and the existing ``next_cursor``/``window_complete``
    for resumption with the same ``--limit``. Read-only and non-consuming: no
    delivery facts are recorded and no work state changes.
    """
    return _changes_page_impl(
        queue_query, schema, cursor=cursor, limit=limit,
        snapshot_lookup=snapshot_lookup, message_lookup=message_lookup, audit=True)


_OPEN_REQUEST_QUERY_FIELDS = frozenset({
    "seq", "queue", "id", "author", "at", "deliver_at", "removed", "message",
})


def optional_message(message_lookup: FactLookup, message_id: str) -> dict | None:
    try:
        return message_lookup(message_id)
    except Denied as exc:
        if exc.args == (f"No message {message_id}",):
            return None
        raise


def _summarize_open_request_result(request: dict, thread: dict | None,
                                   result: dict | None) -> tuple[str, dict | None]:
    """Validate one live result against exact request and replay, or keep absence inconclusive."""
    if result is None:
        return "not_present_at_read", None
    transition, candidate = work_open_requests.plan_open_request(request, thread, result=result)
    if transition is not None or candidate is not None:
        raise ConversionError("open request result did not validate as a handled outcome")
    body = result["body"]
    return "live", {"id": result["id"], "outcome": body["outcome"],
                     "observed_rev": body.get("observed_rev"),
                     "transition": body.get("transition")}


def _open_request_result(request: dict, thread: dict | None,
                         message_lookup: FactLookup) -> tuple[str, str, dict | None]:
    """Read and validate the deterministic result for one exact request."""
    result_id = work_open_requests.result_id(request["id"])
    result = optional_message(message_lookup, result_id)
    result_state, summary = _summarize_open_request_result(request, thread, result)
    return result_id, result_state, summary


def open_request_result_report(request_id: str, queue_query: QueueQuery, schema: dict,
                               message_lookup: FactLookup | None,
                               snapshot_lookup: FactLookup | None = None) -> dict:
    """Inspect one exact live request and its deterministic result without consumption."""
    if message_lookup is None:
        raise ConversionError("open request message lookup is unavailable")
    request = optional_message(message_lookup, request_id)
    if not isinstance(request, dict) or request.get("id") != request_id:
        raise ConversionError("open request is missing or unavailable")
    body = work_open_requests.check_request(request)
    thread = project_thread(queue_query, body["item"], schema,
                           snapshot_lookup=snapshot_lookup, message_lookup=message_lookup)
    result_id, result_state, result_summary = _open_request_result(
        request, thread, message_lookup)
    current = thread["item"] if thread is not None else None
    return {"request_id": request_id,
            "request": {"item": body["item"], "expected_rev": body["expected_rev"]},
            "result_id": result_id, "result_state": result_state,
            "result": result_summary,
            "thread_found": thread is not None,
            "current": ({"rev": current["rev"], "status": current["status"]}
                        if current is not None else None),
            "coverage": "exact_request_and_result_ids_selected_thread_only",
            "source_coverage_proved": False}


def _open_request_index_rows(item: str, queue_query: QueueQuery,
                             page_limit: int) -> tuple[list[dict], str]:
    """Exhaust one exact request-item index with a stable view and bounded pages."""
    query = {"scope": {"field": "body.item", "value": item},
             "select": sorted(_OPEN_REQUEST_QUERY_FIELDS), "limit": MAX_ROWS, "count": True}
    args = {"queue": work_open_requests.REQUESTS, "query": query}
    cursor = view_at = None
    cursors: set[str] = set()
    identifiers: set[str] = set()
    rows: list[dict] = []
    previous_seq = None
    for _ in range(page_limit):
        try:
            page = queue_query(args if cursor is None else {**args, "cursor": cursor})
        except ConversionError:
            raise
        except Exception:
            raise ConversionError("open request index query unavailable") from None
        if (not isinstance(page, dict)
                or not {"view_at", "next", "pending", "more", "count", "rows"} <= page.keys()
                or not isinstance(page.get("rows"), list) or len(page["rows"]) > MAX_ROWS):
            raise ConversionError("malformed open request index query page")
        stamp = page["view_at"]
        timestamp(stamp, "open request query view_at")
        if view_at is not None and stamp != view_at:
            raise ConversionError("inconsistent open request query view_at")
        view_at = stamp
        next_cursor = page["next"]
        if next_cursor is None:
            if page["pending"] is not False or page["more"] is not False:
                raise ConversionError("open request query is not exhausted")
        elif (not isinstance(next_cursor, str) or not next_cursor.strip()
              or len(next_cursor) > MAX_CURSOR_CHARS or next_cursor in cursors
              or page["pending"] is not True or page["more"] is not None
              or page["count"] is not None):
            raise ConversionError("invalid open request query continuation")
        for raw in page["rows"]:
            if (not isinstance(raw, dict) or raw.keys() != _OPEN_REQUEST_QUERY_FIELDS
                    or raw.get("queue") != work_open_requests.REQUESTS):
                raise ConversionError("malformed open request index row")
            seq, identifier = raw.get("seq"), raw.get("id")
            if (type(seq) is not int or seq < 1
                    or (previous_seq is not None and seq >= previous_seq)
                    or not isinstance(identifier, str) or not MESSAGE_ID.fullmatch(identifier)
                    or identifier in identifiers):
                raise ConversionError("invalid open request query order or identity")
            previous_seq = seq
            identifiers.add(identifier)
            rows.append(raw)
        if next_cursor is None:
            if type(page["count"]) is not int or page["count"] != len(identifiers):
                raise ConversionError("open request query count does not match its history")
            return rows, view_at
        cursors.add(next_cursor)
        cursor = next_cursor
    raise ConversionError(f"open request query exceeds {page_limit} pages")


def open_requests_report(item: str, queue_query: QueueQuery, schema: dict,
                         message_lookup: FactLookup | None, *, page_limit: int = MAX_PAGES,
                         snapshot_lookup: FactLookup | None = None) -> dict:
    """List exact requests/results beside the current validated thread summary."""
    if not isinstance(item, str) or not ITEM_ID.fullmatch(item):
        raise ConversionError("malformed work item id")
    if type(page_limit) is not int or not 1 <= page_limit <= MAX_PAGES:
        raise ConversionError("open request page limit must be 1-64")
    if message_lookup is None:
        raise ConversionError("open request message lookup is unavailable")
    rows, view_at = _open_request_index_rows(item, queue_query, page_limit)
    view_time = timestamp(view_at, "open request query view_at")
    requests = []
    for row in rows:
        if row["removed"] is not False:
            raise ConversionError("removed open request query row")
        if row["deliver_at"] is not None and timestamp(
                row["deliver_at"], "open request delivery") > view_time:
            raise ConversionError("delayed open request query row is not due")
        timestamp(row["at"], "open request timestamp")
        if (row["author"] != "operator" or not isinstance(row["message"], dict)
                or set(row["message"]) != {"body", "refs"}
                or not isinstance(row["message"]["refs"], list)):
            raise ConversionError("malformed live operator open request query row")
        request = {"queue": row["queue"], "seq": row["seq"], "id": row["id"],
                   "author": row["author"], "removed": row["removed"],
                   "body": row["message"]["body"], "refs": row["message"]["refs"]}
        body = work_open_requests.check_request(request)
        if body["item"] != item:
            raise ConversionError("open request query row is outside the exact item scope")
        result_id = work_open_requests.result_id(request["id"])
        result = optional_message(message_lookup, result_id)
        requests.append((request, body, row, result_id, result))

    thread = project_thread(queue_query, item, schema,
                            snapshot_lookup=snapshot_lookup, message_lookup=message_lookup)
    current = thread["item"] if thread is not None else None
    entries = []
    for request, body, row, result_id, result in requests:
        result_state, summary = _summarize_open_request_result(request, thread, result)
        entries.append({"id": request["id"], "seq": row["seq"], "created_at": row["at"],
                        "expected_rev": body["expected_rev"], "reason": body["reason"],
                        "result_id": result_id, "result_state": result_state, "result": summary})
    return {"item": item, "coverage": "exact_item_request_index_only",
            "source_coverage_proved": False, "request_view_at": view_at,
            "thread_found": thread is not None,
            "current": ({"rev": current["rev"], "status": current["status"]}
                        if current is not None else None),
            "request_count": len(entries), "requests": entries}


def appendable_tail(thread: object) -> dict:
    """Return the replayed tail only when a worker append remains replayable.

    A native live tail is appendable when its latest row is worker-authored. An
    archival converted tail is structurally appendable only when its complete
    chain is directly sealed; resolution planners separately require holder
    ``role:worker``. The projector sets ``seal_event`` only for that exact tail.
    """
    if not isinstance(thread, dict):
        raise ConversionError("work append requires a complete projected thread")
    current, events = thread.get("item"), thread.get("events")
    if not isinstance(current, dict) or not isinstance(events, list) or not events:
        raise ConversionError("work append requires a complete projected thread")
    entry = events[-1]
    if (not isinstance(entry, tuple) or len(entry) != 2
            or not isinstance(entry[0], dict) or not isinstance(entry[1], dict)):
        raise ConversionError("projected work thread has a malformed event tail")
    row, body = entry
    seal_event = thread.get("seal_event")
    if (not isinstance(row.get("id"), str) or not MESSAGE_ID.fullmatch(row["id"])
            or row.get("queue", "work") != "work"
            or type(row.get("seq")) is not int or row["seq"] < 1
            or body.get("item") != current.get("item")
            or body.get("rev") != current.get("rev")
            or body.get("status") != current.get("status")):
        raise ConversionError("projected work thread tail does not match its current state")
    if seal_event is not None and (not isinstance(seal_event, str)
                                   or not MESSAGE_ID.fullmatch(seal_event)):
        raise ConversionError("projected work thread has a malformed direct seal")
    if row.get("author") != "role:worker" and seal_event is None:
        raise ConversionError("cannot append to an unsealed archival work view")
    return row


def _delivery_audit_targets(store, actor: str):
    """Return the exact configured delivery-audit targets after read preflight."""
    from mizu.kernel.queues import PRINCIPAL, allows

    try:
        work_declaration = store.queues[QUEUE]
        targets = work_declaration.delivery_audit.get(actor, ())
    except Exception as exc:
        raise ConversionError("delivery audit is unavailable: " + bounded(exc)) from exc
    if not allows(work_declaration.read, actor):
        raise ConversionError("delivery audit read grant is unavailable")
    if not isinstance(targets, tuple):
        raise ConversionError("delivery audit target configuration is malformed")
    seen = set()
    for target in targets:
        if (not isinstance(target, str) or PRINCIPAL.fullmatch(target) is None
                or target == "role:*" or target == actor or target in seen):
            raise ConversionError("delivery audit target configuration is malformed")
        if not allows(work_declaration.read, target):
            raise ConversionError("delivery audit read grant is unavailable")
        seen.add(target)
    return targets


def _checked_thread_event_map(item: str, thread: dict | None) -> dict[int, tuple[str, str]]:
    """Validate one replayed thread and map each exact event seq to (id, author)."""
    if not isinstance(item, str) or not ITEM_ID.fullmatch(item):
        raise ConversionError("malformed work item id")
    events: dict[int, tuple[str, str]] = {}
    identifiers: set[str] = set()
    if thread is None:
        return events
    if not isinstance(thread, dict) or not isinstance(thread.get("events"), list):
        raise ConversionError("malformed validated work thread")
    for entry in thread["events"]:
        if not isinstance(entry, (list, tuple)) or len(entry) != 2:
            raise ConversionError("malformed validated work thread event")
        row, body = entry
        if not isinstance(row, dict) or not isinstance(body, dict):
            raise ConversionError("malformed validated work thread event")
        seq, identifier = row.get("seq"), row.get("id")
        author = row.get("author")
        if (type(seq) is not int or seq < 1 or not isinstance(identifier, str)
                or not MESSAGE_ID.fullmatch(identifier) or row.get("queue") != QUEUE
                or row.get("removed") is not False or not isinstance(author, str)
                or body.get("item") != item or not isinstance(body.get("kind"), str)):
            raise ConversionError("malformed validated work thread event")
        if seq in events or identifier in identifiers:
            raise ConversionError("duplicate validated work thread event")
        events[seq] = (identifier, author)
        identifiers.add(identifier)
    return events


def _checked_global_event_map(
        selected_events: dict[str, list[tuple[dict, dict]]]) -> dict[int, tuple[str, str, str]]:
    """Validate replayed history across items and map each seq to (item, id, author)."""
    if not isinstance(selected_events, dict):
        raise ConversionError("malformed validated work history events")
    replay: dict[int, tuple[str, str, str]] = {}
    identifiers: set[str] = set()
    for item in sorted(selected_events):
        event_list = selected_events[item]
        # Reuse the selected-thread validator for shape, duplicates and item binding.
        event_map = _checked_thread_event_map(item, {"events": event_list})
        for seq, (identifier, author) in event_map.items():
            if seq in replay or identifier in identifiers:
                raise ConversionError("duplicate validated work history event")
            replay[seq] = (item, identifier, author)
            identifiers.add(identifier)
    return replay


def _checked_history_map(messages: list[dict]) -> dict[int, tuple[str, str, str]]:
    """Validate the complete raw history and map each seq to (item, id, author)."""
    if not isinstance(messages, list):
        raise ConversionError("malformed validated work history events")
    history: dict[int, tuple[str, str, str]] = {}
    identifiers: set[str] = set()
    for row in messages:
        if not isinstance(row, dict):
            raise ConversionError("malformed validated work history event")
        seq, identifier, author = row.get("seq"), row.get("id"), row.get("author")
        body = row.get("body")
        if (type(seq) is not int or seq < 1
                or not isinstance(identifier, str) or not MESSAGE_ID.fullmatch(identifier)
                or not isinstance(author, str) or not author
                or row.get("queue") != QUEUE or row.get("removed") is not False
                or not isinstance(body, dict)
                or not isinstance(body.get("item"), str)
                or ITEM_ID.fullmatch(body.get("item")) is None
                or not isinstance(body.get("kind"), str)):
            raise ConversionError("malformed validated work history event")
        item = body.get("item")
        if seq in history or identifier in identifiers:
            raise ConversionError("duplicate validated work history event")
        history[seq] = (item, identifier, author)
        identifiers.add(identifier)
    return history


def _validate_replay_map(replay: dict[int, tuple[str, str, str]], scope_item: str | None = None) -> None:
    """Validate one exact ``seq`` to ``(item, id, author)`` map."""
    if not isinstance(replay, dict):
        raise ConversionError("malformed validated work history events")
    for seq, value in replay.items():
        if type(seq) is not int or seq < 1:
            raise ConversionError("malformed validated work history event")
        if (not isinstance(value, tuple) or len(value) != 3
                or not isinstance(value[0], str) or ITEM_ID.fullmatch(value[0]) is None
                or not isinstance(value[1], str) or not MESSAGE_ID.fullmatch(value[1])
                or not isinstance(value[2], str)):
            raise ConversionError("malformed validated work history event")
        if scope_item is not None and value[0] != scope_item:
            raise ConversionError("malformed validated work history event")


def _classified_deliveries(queue_query: QueueQuery,
                           replay: dict[int, tuple[str, str, str]], *,
                           principal: str, checker: Callable[[int], bool],
                           scope_item: str | None = None,
                           history: dict[int, tuple[str, str, str]] | None = None) -> dict[int, bool]:
    """Classify exact replay events for one principal with bounded queries.

    ``replay`` maps each exact selected event ``seq`` to ``(item, id, author)``
    as built by ``_checked_thread_event_map`` (single item) or
    ``_checked_global_event_map`` (whole history). The selected-thread path
    passes ``scope_item`` and chunks the exact ``seq`` set to at most
    ``MAX_IN_VALUES`` values, issuing the complete ``exists``/``not_exists``
    ``deliveries``-relation partition per chunk with the exact ``body.item``
    index plus the same bounded, non-consuming indexed plus read-only
    point-lookup cross-check. The global path passes ``scope_item=None`` with
    the complete raw-history map in ``history`` (as built by
    ``_checked_history_map`` from the same ``read_global_messages`` rows that
    produced ``replay``, including validated seal rows): it runs one complete
    bounded ``exists``/``not_exists`` scan per partition and principal with no
    per-chunk ``seq`` predicate, derives each scan's page bound as
    ``ceil(2*len(history)/64)`` from the exact history row count and the 64-row
    metadata page bound (the metadata-only response stays below the byte cap;
    the global history holds at most 512 rows per ``--pages`` budget
    page), validates every scan row's ``seq``/``id``/``author``/``item``/
    ``queue``/``removal`` against ``history``, then projects facts only for
    ``replay``. Incomplete, ambiguous, mismatched or unavailable evidence
    refuses the whole report and unavailable facts are never inferred.
    """
    _validate_replay_map(replay, scope_item)
    if scope_item is not None and (
            not isinstance(scope_item, str) or ITEM_ID.fullmatch(scope_item) is None):
        raise ConversionError("malformed work item id")
    if not isinstance(principal, str) or not principal.strip():
        raise ConversionError("malformed work delivery actor")
    if not callable(checker):
        raise ConversionError("work delivery evidence is unavailable")
    if scope_item is not None:
        if history is not None:
            raise ConversionError("malformed work delivery evidence")
        delivered: dict[int, bool] = {}
        if replay:
            # Chunk exact sequences to stay within the query's bounded IN-list
            # size even for the longest thread accepted by replay. The exact
            # body.item index keeps each chunk bounded.
            seqs = sorted(replay)
            select = ["seq", "id", "queue", "author", "removed", "body.item"]
            for start in range(0, len(seqs), MAX_IN_VALUES):
                sequence_filter = {"op": "in", "field": "seq",
                                   "values": seqs[start:start + MAX_IN_VALUES]}
                for op in ("exists", "not_exists"):
                    query = {
                        "select": select,
                        "limit": MAX_ROWS,
                        "where": {"op": "and", "args": [
                            sequence_filter,
                            {"op": op, "relation": "deliveries", "on": {"id": "msg_id"},
                             "where": {"op": "eq", "field": "principal", "value": principal}},
                        ]},
                    }
                    query = {"scope": {"field": "body.item", "value": scope_item}, **query}
                    args = {"queue": QUEUE, "query": query}
                    previous = None
                    for raw in _query_result_rows(_query_pages(queue_query, args)):
                        if not isinstance(raw, dict) or raw.keys() != set(select):
                            raise ConversionError("malformed work delivery query row")
                        seq = raw["seq"]
                        if (type(seq) is not int or seq not in replay
                                or raw["id"] != replay[seq][1]
                                or raw["author"] != replay[seq][2]
                                or raw["queue"] != QUEUE or raw["body.item"] != replay[seq][0]
                                or raw["removed"] is not False):
                            raise ConversionError(
                                "work delivery row does not match an exact live thread event")
                        if raw["body.item"] != scope_item:
                            raise ConversionError(
                                "work delivery row does not match an exact live thread event")
                        if seq in delivered or (previous is not None and seq >= previous):
                            raise ConversionError("conflicting or unordered work delivery evidence")
                        previous = seq
                        delivered[seq] = op == "exists"
            if delivered.keys() != replay.keys():
                raise ConversionError("incomplete work delivery evidence")
            # The direct read is read-only and principal-scoped. It detects a stored
            # fact hidden by a broken ID pointer and cross-checks both partitions.
            if any(checker(seq) is not present for seq, present in delivered.items()):
                raise ConversionError("conflicting work delivery evidence")
        return delivered
    # Global path: one complete bounded scan per partition with no seq filter.
    if history is None:
        raise ConversionError("malformed validated work history events")
    _validate_replay_map(history)
    for seq, value in replay.items():
        if seq not in history or history[seq] != value:
            raise ConversionError(
                "work delivery row does not match an exact live thread event")
    if not history:
        if replay:
            raise ConversionError("incomplete work delivery evidence")
        return {}
    # Each history row costs one outer plus at most one delivery lookup row
    # against the 64-examined-row bound, so bound pages by 2*N.
    page_limit = (2 * len(history) + MAX_ROWS - 1) // MAX_ROWS
    if type(page_limit) is not int or not 1 <= page_limit <= MAX_PAGES * MAX_QUERY_PAGES_PER_BUDGET:
        raise ConversionError("malformed work delivery query bound")
    select = ["seq", "id", "queue", "author", "removed", "body.item"]
    delivered_history: dict[int, bool] = {}
    for op in ("exists", "not_exists"):
        query = {
            "select": select,
            "limit": MAX_ROWS,
            "where": {"op": op, "relation": "deliveries", "on": {"id": "msg_id"},
                      "where": {"op": "eq", "field": "principal", "value": principal}},
        }
        args = {"queue": QUEUE, "query": query}
        limit_message = f"work delivery query exceeds {page_limit} pages"
        previous = None
        for raw in _query_result_rows(
                _query_pages(queue_query, args, page_limit, limit_message=limit_message),
                page_limit, limit_message=limit_message):
            if not isinstance(raw, dict) or raw.keys() != set(select):
                raise ConversionError("malformed work delivery query row")
            seq = raw["seq"]
            if (type(seq) is not int or seq not in history
                    or raw["id"] != history[seq][1]
                    or raw["author"] != history[seq][2]
                    or raw["queue"] != QUEUE or raw["body.item"] != history[seq][0]
                    or raw["removed"] is not False):
                raise ConversionError(
                    "work delivery row does not match an exact live thread event")
            if seq in delivered_history or (previous is not None and seq >= previous):
                raise ConversionError("conflicting or unordered work delivery evidence")
            previous = seq
            delivered_history[seq] = op == "exists"
    if delivered_history.keys() != history.keys():
        raise ConversionError("incomplete work delivery evidence")
    # The direct read is read-only and principal-scoped. It detects a stored
    # fact hidden by a broken ID pointer and cross-checks both partitions.
    if any(checker(seq) is not present for seq, present in delivered_history.items()):
        raise ConversionError("conflicting work delivery evidence")
    # Project facts only for the selected replay events.
    return {seq: delivered_history[seq] for seq in replay}


def _thread_deliveries(queue_query: QueueQuery, item: str, thread: dict | None, *,
                       actor: str, own_delivery: Callable[[int], bool],
                       target: str | None = None,
                       audit_delivery: Callable[[int], bool] | None = None,
                       authorized_targets: tuple[str, ...] = ()) -> dict:
    """Classify exact replay events for the requester or one audit target.

    Without ``target`` only the requesting ``actor``'s own delivery facts are
    reported. With ``target`` that named principal's facts are reported for the
    same exact selected thread events; the target must already appear in
    ``authorized_targets`` (the exact queue's configured ``delivery_audit``
    entry for ``actor``) and differ from ``actor``. Unauthorized, malformed, or
    unavailable targets refuse the entire output and are never inferred as
    undelivered.
    """
    if not isinstance(item, str) or not ITEM_ID.fullmatch(item):
        raise ConversionError("malformed work item id")
    if not isinstance(actor, str) or not actor.strip():
        raise ConversionError("malformed work delivery actor")
    from mizu.kernel.queues import PRINCIPAL as _PRINCIPAL
    if target is not None:
        if (not isinstance(target, str) or _PRINCIPAL.fullmatch(target) is None
                or target == "role:*"):
            raise ConversionError("malformed work delivery audit target")
        if target == actor:
            raise ConversionError("work delivery audit target must differ from the requester")
        if not isinstance(authorized_targets, tuple) or target not in authorized_targets:
            raise ConversionError(
                "delivery audit for principal " + bounded(target) + " is not authorized")
        if audit_delivery is None:
            raise ConversionError("delivery audit for principal " + bounded(target) + " is unavailable")
    elif audit_delivery is not None or authorized_targets:
        raise ConversionError("malformed work delivery audit request")
    principal = target if target is not None else actor
    checker = audit_delivery if target is not None else own_delivery
    events = _checked_thread_event_map(item, thread)
    replay = {seq: (item, identifier, author) for seq, (identifier, author) in events.items()}
    delivered = _classified_deliveries(
        queue_query, replay, principal=principal, checker=checker, scope_item=item)
    if target is None:
        return {"actor": actor, "coverage": "selected_thread_events_only", "events": [
            {"id": identifier, "delivered": delivered[seq]}
            for seq, (identifier, _) in sorted(events.items())
        ]}
    return {"actor": actor, "target": target, "authorization": "delivery_audit",
            "coverage": "selected_thread_events_only", "events": [
        {"id": identifier, "delivered": delivered[seq]}
        for seq, (identifier, _) in sorted(events.items())
    ]}


def _global_deliveries(queue_query: QueueQuery,
                       messages: list[dict],
                       selected_events: dict[str, list[tuple[dict, dict]]], *,
                       actor: str, own_delivery: Callable[[int], bool],
                       authorized_targets: tuple[str, ...] = (),
                       audit_deliveries: dict[str, Callable[[int], bool]] | None = None,
                       summary_only: bool = False) -> dict:
    """Classify every replayed history event for the requester and audit targets.

    ``messages`` is the complete raw ``read_global_messages`` history that
    produced ``selected_events`` (including validated seal rows);
    ``selected_events`` maps each replayed item to its exact validated event
    list as produced by ``_replay(..., include_selected_events=True)``. The
    full history is validated once via ``_checked_history_map`` and the exact
    selected ``seq`` set once via ``_checked_global_event_map`` (which reuses
    the selected-thread validator for shape, duplicates and item binding).
    Each principal gets one complete bounded ``exists``/``not_exists``
    ``deliveries``-relation scan with no per-chunk ``seq`` predicate through
    the shared ``_classified_deliveries`` validator: the same bounded,
    non-consuming plus read-only point-lookup cross-check as the selected
    thread, so global facts share its guarantees. Each scan's page bound is
    ``ceil(2*len(history)/64)`` from the exact history row count and the 64-row
    metadata page bound. Incomplete, ambiguous, mismatched or unavailable
    evidence refuses the whole report and unauthorized targets are never
    inferred as undelivered.
    ``authorized_targets`` must be the exact configured ``delivery_audit``
    tuple for ``actor`` and ``audit_deliveries`` must hold a read-only checker
    per target. The returned ``events`` hold the requester's facts and each
    ``targets`` entry holds the same replayed events for one target, all in
    global ``seq`` order as ``{item, id, delivered}``. With ``summary_only``,
    return only per-principal delivered/not-delivered counts and target names.
    Coverage is only those replayed history events; ``source_coverage_proved``
    stays false and no acknowledgement is claimed.
    """
    if not isinstance(actor, str) or not actor.strip():
        raise ConversionError("malformed work delivery actor")
    if not isinstance(selected_events, dict):
        raise ConversionError("malformed validated work history events")
    if not isinstance(authorized_targets, tuple):
        raise ConversionError("malformed work delivery audit configuration")
    if audit_deliveries is None:
        audit_deliveries = {}
    if not isinstance(audit_deliveries, dict):
        raise ConversionError("malformed work delivery audit configuration")
    if set(audit_deliveries) != set(authorized_targets):
        raise ConversionError("malformed work delivery audit configuration")
    history = _checked_history_map(messages)
    replay = _checked_global_event_map(selected_events)
    own = _classified_deliveries(
        queue_query, replay, principal=actor, checker=own_delivery,
        scope_item=None, history=history)
    per_target: dict[str, dict[int, bool]] = {}
    for target in authorized_targets:
        checker = audit_deliveries[target]
        if checker is None:
            raise ConversionError(
                "delivery audit for principal " + bounded(target) + " is unavailable")
        per_target[target] = _classified_deliveries(
            queue_query, replay, principal=target, checker=checker,
            scope_item=None, history=history)
    if summary_only:
        def counts(facts):
            delivered = sum(facts.values())
            return {"delivered_count": delivered,
                    "not_delivered_count": len(facts) - delivered}

        return {"actor": actor, "authorization": "delivery_audit",
                "coverage": "replayed_history_events_only",
                "source_coverage_proved": False,
                "replay_event_count": len(replay), **counts(own),
                "targets": [{"target": target, **counts(per_target[target])}
                            for target in authorized_targets]}
    return _delivery_details(actor, replay, own, per_target, "replayed_history_events_only")


def _delivery_details(actor, replay, own, per_target, coverage):
    ordered = sorted(replay)

    def events(facts):
        return [{"item": replay[seq][0], "id": replay[seq][1], "delivered": facts[seq]}
                for seq in ordered]

    return {"actor": actor, "authorization": "delivery_audit", "coverage": coverage,
            "source_coverage_proved": False, "replay_event_count": len(replay),
            "events": events(own), "targets": [{"target": target, "events": events(facts)}
                                             for target, facts in per_target.items()]}


def _operator_query(store, request):
    return query_queue(store, request["queue"], "operator",
                       query=request["query"], cursor=request.get("cursor"))


def global_delivery_audit_window_page(store, schema, *, limit, cursor=None,
                                      snapshot_lookup=None, message_lookup=None) -> dict:
    """Read live point facts only for page rows selected by their fenced threads."""
    actor = "operator"
    targets = _delivery_audit_targets(store, actor)
    queue_query = _changes_replacement_guard(lambda request: _operator_query(store, request))
    page, rows = _fixed_fence_page(
        queue_query, schema, cursor=cursor, limit=limit,
        targets_digest=hashlib.sha256(canonical(targets)).hexdigest())
    # Verify even seal and superseded rows against the indexed replay, but
    # retain only selected events on this page, not every replayed thread.
    by_item = {}
    for item, raw in rows:
        by_item.setdefault(item, {})[raw["seq"]] = raw
    selected = {}
    for item, scanned in by_item.items():
        thread = _changes_replay_one(
            item, page["fence"], page["generation"], page["view_at"], queue_query, schema,
            snapshot_lookup=snapshot_lookup, message_lookup=message_lookup, expected_rows=scanned)
        selected[item] = [(row, body) for row, body in thread["events"] if row["seq"] in scanned]
    replay = _checked_global_event_map(selected)

    def facts(principal):
        # QueueStore exposes no delivery generation. Its content fence does
        # not freeze these create-only facts, including on same-cursor retry.
        values = {seq: store.delivered(QUEUE, seq, principal) for seq in replay}
        if any(type(value) is not bool for value in values.values()):
            raise ConversionError("malformed work delivery evidence")
        return values

    details = _delivery_details(actor, replay, facts(actor), {t: facts(t) for t in targets},
                                "validated_window_history_events_only")
    return {**page, **details}


def project_by_id(queue_query: QueueQuery, item: str, schema: dict, *,
                  direction: str = "outgoing", limit: int = work_lineage.MAX_PAGE,
                  cursor: str | None = None, snapshot_lookup: FactLookup | None = None,
                  message_lookup: FactLookup | None = None,
                  dependency_page_limit: int = MAX_PAGES) -> dict | None:
    """Read one item and one validated direct lineage page, or return no view.

    The authorized reader supplies queue_query(args). Indexed object-resolution
    target histories are replayed together with their dependent item; all
    dependency reads share a bounded page budget. The returned lineage page's
    cursor continues the same direction and limit; callers reach inherited
    origins by following incoming pages per predecessor.
    """
    if type(dependency_page_limit) is not int or not 0 <= dependency_page_limit <= MAX_PAGES:
        raise ConversionError(f"dependency page limit must be 0-{MAX_PAGES}")
    thread, lookup_event = _indexed_threads(
        queue_query, schema, snapshot_lookup=snapshot_lookup, message_lookup=message_lookup,
        dependency_page_limit=dependency_page_limit)
    page = _lineage_page(queue_query, lookup_event, item, direction, limit=limit, cursor=cursor)
    views, events, _, _ = thread(item)
    view = next((candidate for candidate in views if candidate["item"] == item), None)
    if view is None:
        return None
    witnessed = {edge["source_event"] for edge in page["edges"]} if direction == "outgoing" else ()
    _require_continuations(events, queue_query, lookup_event, witnessed=witnessed)
    return {"item": view, "lineage": page}


def catalog_summary_report(catalog: dict, scope: str, page_limit: int) -> dict:
    """Summarize validated catalog evidence without per-candidate facts.

    ``catalog`` is the exact ``work_catalog.project_catalog`` result for the
    same bounded indexed reads; ``scope`` mirrors the ``--catalog`` scope
    label and ``page_limit`` is the requested per-query ``--pages`` bound,
    not pages consumed. Counts are catalog candidate records and agree exactly
    with the detailed report. Each indexed query is consistently paged/bounded,
    but the separate catalog, activation, and exact work-thread observations
    are not one atomic snapshot and can span concurrent changes; counts can
    become stale or omit a newly completed candidate, so rerun before acting.
    The summary covers only indexed candidate evidence and never proves
    source-queue completeness.
    """
    if not isinstance(catalog, dict):
        raise ConversionError("catalog evidence is malformed")
    active = catalog.get("active")
    stale = catalog.get("stale")
    incomplete = catalog.get("incomplete")
    if not isinstance(active, list) or not isinstance(stale, list) or not isinstance(incomplete, list):
        raise ConversionError("catalog evidence is malformed")
    reasons: dict[str, int] = {}
    for entry in incomplete:
        if not isinstance(entry, dict) or not isinstance(entry.get("reason"), str):
            raise ConversionError("catalog incomplete evidence is malformed")
        reason = entry["reason"]
        reasons[reason] = reasons.get(reason, 0) + 1
    return {
        "catalog_scope": scope,
        "item_filter": catalog.get("item_filter"),
        "source_coverage_proved": False,
        "page_limit": page_limit,
        "active_count": len(active),
        "stale_count": len(stale),
        "incomplete_count": len(incomplete),
        "incomplete_reasons": {reason: reasons[reason] for reason in sorted(reasons)},
        "coverage_incomplete": bool(incomplete),
    }


def main(argv: list[str] | None = None) -> int:
    try:
        repeated_value_selector = _repeated_value_selector(argv)
        if repeated_value_selector is not None:
            raise ConversionError(f"{repeated_value_selector} may only be specified once")
        repeated_item_view = _repeated_item_view(argv)
        if repeated_item_view is not None:
            raise ConversionError(f"{repeated_item_view} accepts only one --item")
        arguments = sys.argv[1:] if argv is None else argv
        # Mode conflicts must win before status schema lookup; help keeps choices.
        validate_status = any(_help_option(token) for token in arguments)
        cli_parser = parser(validate_status=validate_status)
        args = cli_parser.parse_args(argv)
        repeated_item_view = _selected_repeated_item_view(args)
        if repeated_item_view is not None:
            raise ConversionError(f"{repeated_item_view} accepts only one --item")
        if not IDENTIFIER.fullmatch(args.project):
            raise ConversionError("invalid project name")
        if args.terminal_rows:
            if (args.item is not None or args.catalog or args.catalog_summary
                    or args.status is not None or args.deliveries
                    or args.deliveries_for is not None or args.delivery_audit
                    or args.global_delivery_audit or args.summary_only
                    or args.inventory_summary or args.thread_audit
                    or args.object_wait_liveness or args.object_wait_resolution_plan
                    or args.outside_fact_liveness or args.outside_fact_resolution_plan
                    or args.code_change_resolution_plan or args.current_snapshot is not None
                    or args.wait_results or args.open_requests
                    or args.open_request_result is not None or args.changes
                    or args.change_cursor is not None or args.limit is not None):
                raise ConversionError(
                    "--terminal-rows cannot be combined with another view mode")
        if args.open_requests:
            if args.item is None:
                raise ConversionError("--open-requests requires --item")
            if (args.catalog or args.catalog_summary or args.status is not None or args.deliveries
                    or args.deliveries_for is not None or args.delivery_audit
                    or args.global_delivery_audit or args.summary_only or args.inventory_summary
                    or args.thread_audit or args.object_wait_liveness
                    or args.object_wait_resolution_plan or args.outside_fact_liveness
                    or args.outside_fact_resolution_plan or args.code_change_resolution_plan
                    or args.current_snapshot is not None or args.wait_results
                    or args.open_request_result is not None):
                raise ConversionError("--open-requests cannot be combined with another view mode")
        if getattr(args, "summary_only", False) and not args.global_delivery_audit:
            raise ConversionError("--summary-only requires --global-delivery-audit")
        if args.audit_cursor is not None and args.audit_limit is None:
            raise ConversionError("--audit-cursor requires --audit-limit")
        if args.audit_limit is not None:
            if not args.global_delivery_audit:
                raise ConversionError("--audit-limit requires --global-delivery-audit")
            if args.summary_only or args.pages is not None:
                raise ConversionError("--audit-limit cannot be combined with --summary-only or --pages")
            integer(args.audit_limit, CHANGES_LIMIT_MIN, CHANGES_LIMIT_MAX, "--audit-limit")
        if getattr(args, "inventory_summary", False):
            if (args.item is not None or args.catalog or args.catalog_summary or args.status is not None
                    or args.deliveries or args.deliveries_for is not None
                    or args.delivery_audit or args.global_delivery_audit
                    or getattr(args, "summary_only", False) or args.thread_audit
                    or args.object_wait_liveness or args.object_wait_resolution_plan
                    or args.outside_fact_liveness or args.outside_fact_resolution_plan
                    or args.code_change_resolution_plan or args.current_snapshot is not None
                    or args.wait_results or args.open_request_result is not None):
                raise ConversionError(
                    "--inventory-summary cannot be combined with --item, --catalog, --catalog-summary, "
                    "--status, --deliveries, --deliveries-for, --delivery-audit, "
                    "--global-delivery-audit, --summary-only, --audit-cursor, --audit-limit, --thread-audit, "
                    "--object-wait-liveness, --object-wait-resolution-plan, "
                    "--outside-fact-liveness, --outside-fact-resolution-plan, "
                    "--code-change-resolution-plan, --current-snapshot, "
                    "--wait-results or --open-request-result")
        if args.global_delivery_audit:
            if (args.item is not None or args.catalog or args.catalog_summary or args.status is not None
                    or args.deliveries or args.deliveries_for is not None
                    or args.delivery_audit or args.thread_audit
                    or args.object_wait_liveness or args.object_wait_resolution_plan
                    or args.outside_fact_liveness or args.outside_fact_resolution_plan
                    or args.code_change_resolution_plan or args.current_snapshot is not None
                    or args.wait_results or args.open_request_result is not None):
                raise ConversionError(
                    "--global-delivery-audit cannot be combined with --item, --catalog, --catalog-summary, "
                    "--status, --deliveries, --deliveries-for, --delivery-audit, "
                    "--thread-audit, --object-wait-liveness, "
                    "--object-wait-resolution-plan, --outside-fact-liveness, "
                    "--outside-fact-resolution-plan, --code-change-resolution-plan, "
                    "--current-snapshot, --wait-results or --open-request-result")
        if args.thread_audit:
            if args.item is None:
                raise ConversionError("--thread-audit requires --item")
            if (args.catalog or args.catalog_summary or args.status is not None or args.deliveries
                    or args.deliveries_for is not None or args.pages is not None
                    or args.object_wait_liveness or args.object_wait_resolution_plan
                    or args.outside_fact_liveness or args.outside_fact_resolution_plan
                    or args.code_change_resolution_plan or args.current_snapshot is not None
                    or args.wait_results):
                raise ConversionError(
                    "--thread-audit cannot be combined with another view mode")
        if args.open_request_result is not None:
            if (not isinstance(args.open_request_result, str)
                    or not MESSAGE_ID.fullmatch(args.open_request_result)):
                raise ConversionError("invalid open request message id")
            if (args.item is not None or args.catalog or args.catalog_summary or args.status is not None
                    or args.deliveries or args.deliveries_for is not None or args.pages is not None
                    or args.object_wait_liveness or args.object_wait_resolution_plan
                    or args.outside_fact_liveness or args.outside_fact_resolution_plan
                    or args.code_change_resolution_plan or args.current_snapshot is not None
                    or args.wait_results or args.thread_audit):
                raise ConversionError(
                    "--open-request-result cannot be combined with another view mode")
        if args.object_wait_resolution_plan:
            if args.item is None:
                raise ConversionError("--object-wait-resolution-plan requires --item")
            if (args.catalog or args.catalog_summary or args.status is not None or args.deliveries
                    or args.deliveries_for is not None
                    or args.pages is not None or args.object_wait_liveness
                    or args.outside_fact_liveness or args.outside_fact_resolution_plan
                    or args.code_change_resolution_plan or args.current_snapshot is not None
                    or args.wait_results):
                raise ConversionError(
                    "--object-wait-resolution-plan cannot be combined with --catalog, --catalog-summary, --status, "
                    "--deliveries, --deliveries-for, --delivery-audit, --pages, --object-wait-liveness, "
                    "--outside-fact-liveness, --outside-fact-resolution-plan, "
                    "--code-change-resolution-plan, --current-snapshot or --wait-results")
        if args.object_wait_liveness:
            if args.item is None:
                raise ConversionError("--object-wait-liveness requires --item")
            if (args.catalog or args.catalog_summary or args.status is not None or args.deliveries
                    or args.deliveries_for is not None
                    or args.object_wait_resolution_plan or args.outside_fact_liveness
                    or args.outside_fact_resolution_plan or args.code_change_resolution_plan
                    or args.current_snapshot is not None or args.wait_results):
                raise ConversionError(
                    "--object-wait-liveness cannot be combined with --catalog, --catalog-summary, --status, "
                    "--deliveries, --deliveries-for, --delivery-audit, --object-wait-resolution-plan, "
                    "--outside-fact-liveness, --outside-fact-resolution-plan, "
                    "--code-change-resolution-plan, --current-snapshot or --wait-results")
        if args.outside_fact_liveness:
            if args.item is None:
                raise ConversionError("--outside-fact-liveness requires --item")
            if (args.catalog or args.catalog_summary or args.status is not None or args.deliveries
                    or args.deliveries_for is not None
                    or args.pages is not None or args.object_wait_liveness
                    or args.object_wait_resolution_plan or args.outside_fact_resolution_plan
                    or args.code_change_resolution_plan or args.current_snapshot is not None
                    or args.wait_results):
                raise ConversionError(
                    "--outside-fact-liveness cannot be combined with --catalog, --catalog-summary, --status, "
                    "--deliveries, --deliveries-for, --delivery-audit, --pages, --object-wait-liveness, "
                    "--object-wait-resolution-plan, --outside-fact-resolution-plan, "
                    "--code-change-resolution-plan, --current-snapshot or --wait-results")
        if args.outside_fact_resolution_plan:
            if args.item is None:
                raise ConversionError("--outside-fact-resolution-plan requires --item")
            if (args.catalog or args.catalog_summary or args.status is not None or args.deliveries
                    or args.deliveries_for is not None
                    or args.pages is not None or args.object_wait_liveness
                    or args.object_wait_resolution_plan or args.outside_fact_liveness
                    or args.code_change_resolution_plan or args.current_snapshot is not None
                    or args.wait_results):
                raise ConversionError(
                    "--outside-fact-resolution-plan cannot be combined with --catalog, --catalog-summary, --status, "
                    "--deliveries, --deliveries-for, --delivery-audit, --pages, --object-wait-liveness, "
                    "--object-wait-resolution-plan, --outside-fact-liveness, "
                    "--code-change-resolution-plan, --current-snapshot or --wait-results")
        if args.code_change_resolution_plan:
            if args.item is None:
                raise ConversionError("--code-change-resolution-plan requires --item")
            if args.current_snapshot is None:
                raise ConversionError("--code-change-resolution-plan requires --current-snapshot")
            if (args.catalog or args.catalog_summary or args.status is not None or args.deliveries
                    or args.deliveries_for is not None
                    or args.pages is not None or args.object_wait_liveness
                    or args.object_wait_resolution_plan or args.outside_fact_liveness
                    or args.outside_fact_resolution_plan or args.wait_results):
                raise ConversionError(
                    "--code-change-resolution-plan cannot be combined with --catalog, --catalog-summary, --status, "
                    "--deliveries, --deliveries-for, --delivery-audit, --pages, --object-wait-liveness, "
                    "--object-wait-resolution-plan, --outside-fact-liveness, "
                    "--outside-fact-resolution-plan or --wait-results")
        if args.current_snapshot is not None and not args.code_change_resolution_plan:
            raise ConversionError("--current-snapshot requires --code-change-resolution-plan")
        if args.wait_results:
            if args.item is None:
                raise ConversionError("--wait-results requires --item")
            if (args.catalog or args.catalog_summary or args.status is not None or args.deliveries
                    or args.deliveries_for is not None
                    or args.pages is not None or args.object_wait_liveness
                    or args.object_wait_resolution_plan or args.outside_fact_liveness
                    or args.outside_fact_resolution_plan or args.code_change_resolution_plan
                    or args.current_snapshot is not None):
                raise ConversionError(
                    "--wait-results cannot be combined with --catalog, --catalog-summary, --status, "
                    "--deliveries, --deliveries-for, --delivery-audit, --pages, --object-wait-liveness, "
                    "--object-wait-resolution-plan, --outside-fact-liveness, "
                    "--outside-fact-resolution-plan, --code-change-resolution-plan "
                    "or --current-snapshot")
        if args.deliveries and args.item is None:
            raise ConversionError("--deliveries requires --item")
        if args.deliveries_for is not None and not args.deliveries:
            raise ConversionError("--deliveries-for requires --deliveries")
        if args.deliveries_for is not None and args.item is None:
            raise ConversionError("--deliveries-for requires --item")
        if args.delivery_audit and not args.deliveries:
            raise ConversionError("--delivery-audit requires --deliveries")
        if args.delivery_audit and args.deliveries_for is not None:
            raise ConversionError("--delivery-audit cannot be combined with --deliveries-for")
        if args.deliveries_for is not None:
            from mizu.kernel.queues import PRINCIPAL as _CLI_PRINCIPAL
            if (not isinstance(args.deliveries_for, str)
                    or _CLI_PRINCIPAL.fullmatch(args.deliveries_for) is None
                    or args.deliveries_for == "role:*"):
                raise ConversionError("invalid delivery audit principal")
            if args.deliveries_for == "operator":
                raise ConversionError(
                    "work delivery audit target must differ from the requester")
        if args.item is not None and not ITEM_ID.fullmatch(args.item):
            raise ConversionError("invalid work item id")
        if args.item is not None and args.status is not None:
            raise ConversionError("--status cannot be combined with --item")
        if args.catalog_summary:
            if (args.catalog or args.status is not None or args.deliveries
                    or args.deliveries_for is not None or args.delivery_audit
                    or args.global_delivery_audit or getattr(args, "summary_only", False)
                    or args.inventory_summary or args.thread_audit
                    or args.object_wait_liveness or args.object_wait_resolution_plan
                    or args.outside_fact_liveness or args.outside_fact_resolution_plan
                    or args.code_change_resolution_plan or args.current_snapshot is not None
                    or args.wait_results or args.open_requests
                    or args.open_request_result is not None):
                raise ConversionError(
                    "--catalog-summary cannot be combined with --catalog, --status, "
                    "--deliveries, --deliveries-for, --delivery-audit, "
                    "--global-delivery-audit, --summary-only, --inventory-summary, "
                    "--thread-audit, --object-wait-liveness, --object-wait-resolution-plan, "
                    "--outside-fact-liveness, --outside-fact-resolution-plan, "
                    "--code-change-resolution-plan, --current-snapshot, --wait-results, "
                    "--open-requests or --open-request-result")
        if args.catalog and (args.status is not None or args.deliveries
                             or args.deliveries_for is not None or args.delivery_audit
                             or args.catalog_summary):
            raise ConversionError(
                "--catalog cannot be combined with --status, --deliveries, --deliveries-for, "
                "--delivery-audit or --catalog-summary")
        if (args.item is not None and args.pages is not None
                and not args.catalog and not args.catalog_summary and not args.open_requests):
            raise ConversionError(
                "--item cannot be combined with --pages outside catalog, catalog-summary or open-requests mode")
        changes_mode = bool(getattr(args, "changes", False) or getattr(args, "change_cursor", None) is not None)
        if getattr(args, "change_cursor", None) is not None and not getattr(args, "changes", False):
            raise ConversionError("--change-cursor requires --changes")
        if getattr(args, "limit", None) is not None and not changes_mode:
            raise ConversionError("--limit requires --changes")
        if getattr(args, "integrity_audit", False) and not getattr(args, "changes", False):
            raise ConversionError("--integrity-audit requires --changes")
        if changes_mode:
            if (args.item is not None or args.catalog or args.catalog_summary or args.status is not None
                    or args.deliveries or args.deliveries_for is not None or args.delivery_audit
                    or args.global_delivery_audit or getattr(args, "summary_only", False)
                    or args.inventory_summary or args.thread_audit
                    or args.object_wait_liveness or args.object_wait_resolution_plan
                    or args.outside_fact_liveness or args.outside_fact_resolution_plan
                    or args.code_change_resolution_plan or args.current_snapshot is not None
                    or args.wait_results or args.open_requests
                    or args.open_request_result is not None or args.pages is not None):
                raise ConversionError(
                    "--changes cannot be combined with --item, --catalog, --catalog-summary, "
                    "--status, --deliveries, --deliveries-for, --delivery-audit, "
                    "--global-delivery-audit, --summary-only, --audit-cursor, --audit-limit, --inventory-summary, "
                    "--thread-audit, --object-wait-liveness, --object-wait-resolution-plan, "
                    "--outside-fact-liveness, --outside-fact-resolution-plan, "
                    "--code-change-resolution-plan, --current-snapshot, --wait-results, "
                    "--open-requests, --open-request-result or --pages")
            if args.limit is not None and (
                    type(args.limit) is not int or not CHANGES_LIMIT_MIN <= args.limit <= CHANGES_LIMIT_MAX):
                raise ConversionError(
                    f"--limit must be an integer in [{CHANGES_LIMIT_MIN}, {CHANGES_LIMIT_MAX}]")
        max_history_pages = sys.maxsize // MAX_QUERY_PAGES_PER_BUDGET
        pages = integer(args.pages if args.pages is not None else MAX_PAGES,
                        1, max_history_pages, "--pages")
        if (pages > MAX_PAGES and (args.catalog or args.catalog_summary or args.global_delivery_audit or args.open_requests)):
            raise ConversionError(
                f"--pages must be at most {MAX_PAGES} with --catalog, --catalog-summary, --global-delivery-audit "
                "or --open-requests")
        schema = declaration()
        if args.status is not None:
            choices = status_choices(schema)
            if args.status not in choices:
                choices_text = ", ".join(repr(choice) for choice in choices)
                cli_parser.error(
                    f"argument --status: invalid choice: {args.status!r} "
                    f"(choose from {choices_text})")

        @cache
        def fact_project():
            from mizu import platform
            from mizu.config import load
            from mizu.project import Project

            config_path = os.environ.get("MIZU_CONFIG")
            config = load(Path(config_path) if config_path else platform.default_config_file())
            return Project(config, args.project, read_only=True)

        actor = "operator"

        def snapshot_lookup(key):
            return fact_project().snapshots.binding(key)

        @cache
        def publication_facts():
            from work_action import SnapshotFacts

            project = fact_project()
            return SnapshotFacts(project.kernel_queues, project.snapshots, project.config)

        def supersession(blocked, wait, event):
            from work_action import CI_REFS

            project = fact_project()
            project.kernel_queues._grant(CI_REFS, actor, write=False)
            return publication_facts().supersession(blocked, wait, event)

        snapshot_lookup.supersession = supersession

        message_lookup = lambda key: fact_project().kernel_queues.message(key, actor, no_recovery=True)
        queue_query = lambda request: _operator_query(fact_project().kernel_queues, request)

        def require_open_request_reads():
            from mizu.kernel.queues import allows

            queue_store = fact_project().kernel_queues
            for queue_name in (work_open_requests.REQUESTS, work_open_requests.RESULTS):
                queue_declaration = queue_store.queues.get(queue_name)
                if queue_declaration is None or not allows(queue_declaration.read, actor):
                    raise ConversionError("open request/result queue read access is unavailable")

        if args.terminal_rows:
            for row in terminal_rows(read_global_messages(queue_query, pages), schema,
                                     snapshot_lookup=snapshot_lookup,
                                     message_lookup=message_lookup,
                                     queue_query=queue_query):
                print(json.dumps(row, ensure_ascii=True, sort_keys=True, allow_nan=False))
            return 0
        if changes_mode:
            if getattr(args, "integrity_audit", False):
                report = changes_integrity_audit(
                    queue_query, schema, cursor=args.change_cursor,
                    limit=args.limit, snapshot_lookup=snapshot_lookup,
                    message_lookup=message_lookup)
                output = {"project": args.project, "changes_integrity_audit": report}
            else:
                report = changes_page(
                    queue_query, schema, cursor=args.change_cursor,
                    limit=args.limit, snapshot_lookup=snapshot_lookup,
                    message_lookup=message_lookup)
                output = {"project": args.project, "changes": report}
        elif args.open_request_result is not None:
            require_open_request_reads()
            output = {"project": args.project,
                      "open_request_result": open_request_result_report(
                          args.open_request_result, queue_query, schema,
                          message_lookup=message_lookup, snapshot_lookup=snapshot_lookup)}
        elif args.open_requests:
            require_open_request_reads()
            output = {"project": args.project,
                      "open_requests": open_requests_report(
                          args.item, queue_query, schema, message_lookup,
                          page_limit=pages, snapshot_lookup=snapshot_lookup)}
        elif args.catalog or args.catalog_summary:
            from work_catalog import project_catalog

            def catalog_message_lookup(key):
                return optional_message(message_lookup, key)

            catalog = project_catalog(
                queue_query, schema, item=args.item, page_limit=pages,
                snapshot_lookup=snapshot_lookup, message_lookup=catalog_message_lookup)
            catalog_scope = ("indexed_item_candidate_evidence_only" if args.item is not None
                             else "indexed_candidate_evidence_only")
            if args.catalog_summary:
                output = {"project": args.project,
                          "catalog_summary": catalog_summary_report(catalog, catalog_scope, pages)}
            else:
                output = {"project": args.project, "catalog": catalog,
                          "catalog_scope": catalog_scope, "source_coverage_proved": False}
        elif args.object_wait_liveness:
            from work_object_liveness import observe_object_wait

            output = {"project": args.project,
                      "object_wait_liveness": observe_object_wait(
                          queue_query, args.item, schema,
                          snapshot_lookup=snapshot_lookup,
                          message_lookup=message_lookup)}
        elif args.outside_fact_liveness:
            from work_outside_fact_liveness import observe_outside_fact

            output = {"project": args.project,
                      "outside_fact_liveness": observe_outside_fact(
                          queue_query, args.item, schema, fact_project().config.queues,
                          snapshot_lookup=snapshot_lookup,
                          message_lookup=message_lookup)}
        elif args.object_wait_resolution_plan:
            from work_wait_resolutions import build_object_wait_resolution

            output = {"project": args.project,
                      "work_item_wait_resolution":
                      fact_project().settings.get("work_item_wait_resolution", "reopen"),
                      "object_wait_resolution_plan":
                      build_object_wait_resolution(
                          queue_query, args.item, schema,
                          snapshot_lookup=snapshot_lookup,
                          message_lookup=message_lookup)}
        elif args.outside_fact_resolution_plan:
            from work_outside_fact_resolutions import build_outside_fact_resolution

            output = {"project": args.project,
                      "work_item_wait_resolution":
                      fact_project().settings.get("work_item_wait_resolution", "reopen"),
                      "outside_fact_resolution_plan":
                      build_outside_fact_resolution(
                          queue_query, args.item, schema, fact_project().config.queues,
                          snapshot_lookup=snapshot_lookup,
                          message_lookup=message_lookup)}
        elif args.code_change_resolution_plan:
            from work_code_change_resolutions import build_code_change_resolution

            current_snapshot = fact_project().snapshots.get()
            if (not isinstance(current_snapshot, dict)
                    or current_snapshot.get("id") != args.current_snapshot):
                raise ConversionError("--current-snapshot is not the current published snapshot")
            output = {"project": args.project,
                      "work_item_wait_resolution":
                      fact_project().settings.get("work_item_wait_resolution", "reopen"),
                      "code_change_resolution_plan":
                      build_code_change_resolution(
                          queue_query, args.item, schema, args.current_snapshot,
                          snapshot_lookup=snapshot_lookup,
                          message_lookup=message_lookup)}
        elif args.wait_results:
            from work_wait_result_views import observe_wait_results

            output = {"project": args.project,
                      "wait_results": observe_wait_results(
                          queue_query, args.item, schema,
                          snapshot_lookup=snapshot_lookup,
                          message_lookup=message_lookup)}
        elif args.global_delivery_audit and args.audit_limit is not None:
            window = global_delivery_audit_window_page(
                fact_project().kernel_queues, schema, cursor=args.audit_cursor, limit=args.audit_limit,
                snapshot_lookup=snapshot_lookup, message_lookup=message_lookup)
            output = {"project": args.project, "global_delivery_window": window}
        elif args.global_delivery_audit:
            store = fact_project().kernel_queues
            authorized = _delivery_audit_targets(store, actor)
            messages = read_global_messages(queue_query, pages)
            views, state_events, selected_events, _selected_seals = _replay(
                messages, schema, snapshot_lookup=snapshot_lookup,
                message_lookup=message_lookup, include_selected_events=True)
            _require_continuations(
                state_events, queue_query, lambda _, event: state_events.get(event))

            def own_delivery(seq):
                return store.delivered(QUEUE, seq, actor)

            audit_deliveries: dict = {}
            for audit_target in authorized:
                def make_checker(principal):
                    return lambda seq: store.delivered(QUEUE, seq, principal)
                audit_deliveries[audit_target] = make_checker(audit_target)
            summary_only = getattr(args, "summary_only", False)
            global_deliveries = _global_deliveries(
                queue_query, messages, selected_events, actor=actor,
                own_delivery=own_delivery, authorized_targets=authorized,
                audit_deliveries=audit_deliveries, summary_only=summary_only)
            global_deliveries = dict(global_deliveries)
            global_deliveries["replay_page_budget"] = pages
            if summary_only:
                output = {"project": args.project,
                          "global_delivery_summary": global_deliveries}
            else:
                output = {"project": args.project, "items": views,
                          "global_deliveries": global_deliveries}
        elif args.item is not None:
            thread = project_thread(
                queue_query, args.item, schema, snapshot_lookup=snapshot_lookup,
                message_lookup=message_lookup)
            if args.thread_audit:
                output = {"project": args.project,
                          "thread_audit": thread_audit_report(thread, args.item)}
            elif (args.deliveries_for is not None or args.delivery_audit) and thread is None:
                raise ConversionError("work thread evidence unavailable for delivery audit")
            elif args.deliveries:
                def own_delivery(seq):
                    return fact_project().kernel_queues.delivered(QUEUE, seq, actor)

                if args.delivery_audit:
                    store = fact_project().kernel_queues
                    authorized = _delivery_audit_targets(store, actor)
                    own = _thread_deliveries(queue_query, args.item, thread, actor=actor,
                                             own_delivery=own_delivery)
                    targets = []
                    for audit_target in authorized:
                        def audit_delivery(seq, principal=audit_target):
                            return store.delivered(QUEUE, seq, principal)

                        report = _thread_deliveries(
                            queue_query, args.item, thread, actor=actor, target=audit_target,
                            own_delivery=own_delivery, audit_delivery=audit_delivery,
                            authorized_targets=authorized)
                        targets.append({"target": audit_target, "events": report["events"]})
                    output = {"project": args.project, "thread": thread, "deliveries": {
                        "actor": actor, "authorization": "delivery_audit",
                        "coverage": "selected_thread_events_and_configured_targets_only",
                        "source_coverage_proved": False, "events": own["events"],
                        "targets": targets}}
                elif args.deliveries_for is None:
                    output = {"project": args.project, "thread": thread, "deliveries":
                              _thread_deliveries(queue_query, args.item, thread, actor=actor,
                                                 own_delivery=own_delivery)}
                else:
                    from mizu.kernel.queues import PRINCIPAL as _AUDIT_PRINCIPAL
                    audit_target = args.deliveries_for
                    if (not isinstance(audit_target, str)
                            or _AUDIT_PRINCIPAL.fullmatch(audit_target) is None
                            or audit_target == "role:*"):
                        raise ConversionError("invalid delivery audit principal")
                    if audit_target == actor:
                        raise ConversionError(
                            "work delivery audit target must differ from the requester")
                    store = fact_project().kernel_queues
                    authorized = _delivery_audit_targets(store, actor)
                    if audit_target not in authorized:
                        raise ConversionError(
                            "delivery audit for principal " + bounded(audit_target)
                            + " is not authorized")

                    def audit_delivery(seq):
                        return store.delivered(QUEUE, seq, audit_target)

                    output = {"project": args.project, "thread": thread, "deliveries":
                              _thread_deliveries(queue_query, args.item, thread, actor=actor,
                                                 target=audit_target,
                                                 own_delivery=own_delivery,
                                                 audit_delivery=audit_delivery,
                                                 authorized_targets=authorized)}
            else:
                output = {"project": args.project, "thread": thread}
        else:
            items = project(read_global_messages(queue_query, pages), schema,
                            snapshot_lookup=snapshot_lookup,
                            message_lookup=message_lookup, queue_query=queue_query)
            if getattr(args, "inventory_summary", False):
                counts = {status: 0 for status in status_choices()}
                for item in items:
                    status = item.get("status")
                    if not isinstance(status, str) or status not in counts:
                        raise ConversionError("replayed work status is not a declared status")
                    counts[status] += 1
                output = {"project": args.project,
                          "inventory_summary": {"coverage": "replayed_work_items_only",
                                                "source_coverage_proved": False,
                                                "replay_page_budget": pages,
                                                "item_count": len(items),
                                                "status_counts": counts}}
            else:
                if args.status is not None:
                    items = [item for item in items if item["status"] == args.status]
                output = {"project": args.project, "items": items,
                          "coverage": "replayed_work_items_only",
                          "source_coverage_proved": False,
                          "replay_page_budget": pages}
        print(json.dumps(output, ensure_ascii=True, sort_keys=True, allow_nan=False))
        return 0
    except (ConversionError, MizuError) as exc:
        print("work_view: " + bounded(str(exc)), file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
