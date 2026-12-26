# Messages

Roles, the operator and host tooling communicate through the queues declared
in `queues.toml`. A unit opening states, for each queue you may read, how many
due messages not yet delivered to you and the oldest of them. The kernel
records delivery when it hands content to a dispatched opening or when you
call `queue_read`, `message_read` or receive a due body through `message_refs`.
A `cursor` passed to `queue_read` pages stored history. Reading says only that
you received a message. It answers, accepts or rejects nothing.

## proposals

A proposal is knowledge about the product: a finding, a measurement, an
outside fact such as a new upstream release, or the operator's view. It is
input to your own plan, not a request to you. Your plan is decided by what
makes the product better; a proposal you do not act on now still informs it.
When you create work because of a proposal, name the message id as the work
item's `origin`. A proposal needs no reply and has no state.

Write a proposal when you learned something about the product that the
worker does not know yet. Say what you observed and why it matters, with
enough detail to act on without asking you.

## questions and answers

Ask a question only when the operator alone can settle it. State the
question, the default you will follow until an answer arrives, and the
context needed to answer. Then act on your default; do not wait.

An answer is the operator's message in `questions` that refers to your
question; it arrives with the question it answers. When one arrives, it
replaces your default for that question from then on.

## notices

A notice is a fact from the operator or host tooling, for example that an
external service is down or that a release was installed. Take it into
account; it needs no reply.

## worker_reminders

For a clock reminder use `queue_write` on your `<holder>_reminders` queue
with `body.text` naming the item and `deliver_at` set to the desired instant.
In the example `role:worker` and `host` may write `worker_reminders`; only
`role:worker` reads and wakes. The queue requires `text` (string, at most
2048 characters), allows generic writes and sets `independent_delivery = true`
so earlier future messages cannot delay a due reminder.

Only current wait kinds are accepted; retired stored waits are converted or
reopened offline. A blocked item without a wait stays visible. A reminder asks
you to re-read it, not to infer resolution.

## Wait-resolution policy

The project-level [`work_item_wait_resolution`](../../../docs/configuration.md#work-item-wait-resolution) setting
selects `reopen` (default), `manual`, or a list of unique assigned roles
(`reopen` for those holders, `manual` for all others). In `reopen` mode, writable projects
bind `wait_resolutions.prepare` only for eligible writers whose holder queue
has a `[queue_consumers.<queue>]` declaration. Only its selected `work_history`
evaluators check subscribed waits before queue sampling. The host
rechecks proof under lock and recovers interrupted notices on restart.
Under `reopen` this covers proven `code_change` (with
`published_content_change.reopen`, omitted defaults to `true`),
opt-in `snapshot_identity`, `object_resolved` and superseded `publication_ci` waits.

A delayed self-message, if a deployment chooses to use one, is only a
reminder to re-read; it is never the outside fact or a reason to hide existing
work. This example defines no reminder requirement. Receipt-backed CI, publication
and proposal-merge outcomes arrive through the [worker result queue](#work_wait_results).
The result reader delivers exact current-wait results without resolving them.
A worker resolves one only through a separate proof-bearing work transition;
replay validates its exact host result message without delivering or
acknowledging it.

## work_wait_results

This declared queue is the worker route for receipt-backed CI, publication and
proposal wait results. The host builds results directly from validated CI
wait evidence, an exact publication receipt or publisher outcome, and a complete
pinned proposal observation. Every result is bound to one exact native
`work_history` wait revision, its `role:worker` holder and canonical wait digest.
Its sole ref is that wait-event message ID, never just the work-item ID.
SharedRecords remains available to configured non-worker holder routes. For a
proposal merge, the host also retains exact per-wait source evidence there; the
producer reads it internally, but the worker receives and acknowledges only the
queue result.

The host retries production on VCS poll ticks. The current wait index only
locates candidates: before append, the producer replays the exact native
history event and confirms the same revision, holder and wait digest are still
current. CI evidence is validated against the exact requested checks, complete
run inventory where needed, and pinned publication receipt; publisher outcomes
are revalidated from their exact host record; proposal results require the
complete host observation with exact pinned endpoints. Invalid or incomplete
evidence produces no result, and a stale wait is never retargeted. Deterministic
result IDs make retries exact without a second source acknowledgement. This
path does not assign work or mutate item state.

A result body binds `work_item`, `wait_event`, `wait_rev`, `holder`,
`wait_digest`, `source_digest`, `observed_at` and bounded canonical `detail`.
The message ID is stable for its exact kind, wait-event ID and source digest.
Kinds are:

- `publication_recorded`: a nonterminal notice that the exact publication was
  recorded. It is not a CI conclusion.
- `publication_outcome`: the exact declared publisher refusal or supersession
  for a `publication_ci` wait.
- `ci_cancelled`: one cancelled check while the `ci` wait is still incomplete.
  This notice never settles the wait or authorizes a retry.
- `ci`: a terminal observation for a `ci` or `publication_ci` wait.
- `proposal_merged`: the exact merge observation for a pinned `proposal_merged`
  wait.

There is no conclusion from silence, elapsed time, another snapshot or branch
head. Result details remain source evidence to assess, not proof that a current
wait can be resolved. Before acting, confirm the result's exact wait event,
revision, holder and digest against native work history, then re-read the work
item and require that exact wait and holder are still current. Resolve a wait
only through its separate proof-bearing work transition. Acknowledgement or
queue visibility alone never changes status or proves completion.

The queue is host-written, worker-readable, `until_ack`, immutable and has no
age expiry. Reading delivers the message but does not acknowledge it. Include a
handled message's exact ack token in a successful `finish.ack_events`; otherwise
it remains pending for redelivery. Host settlement validates the frozen body
and refs binding plus the historical wait, writes the bound acknowledgement
receipt, then removes the result and receipt. Retries verify the exact retained
body or its bound tombstone. The work transition and result acknowledgement are
separate: acknowledge only after handling, and never use an ack as a substitute
for resolving a wait.

## work_wait_result_acks

When handling a result by resolving a wait, the worker must write the
resolution transition referencing that exact result before selecting the
result's `ack_handle` or full `ack_token` in `mizu_finish.ack_events`. A result handled
without a resolution (for example, a publication notice) needs no transition.
Seeing or querying a result, hitting a harness bound, or waiting for a
check is not an acknowledgement; a successful `blocked` finish acknowledges its
explicitly selected tokens. Delivery alone is never an acknowledgement. For a
previously delivered result that still needs handling, explicitly read it
again in a later unit. The generic handoff and selection limit is 512 distinct
message bindings/tokens per unit; selection shares the 512-token finish limit
with the other acknowledgement families.

Each acknowledgement is authored by `host` after the validated finish, with
the handling principal in the body. The stable 32-hex ID is the first half of
the [message acknowledgement token](../../../docs/kernel.md#explicit-message-acknowledgements),
with no run ID or timestamp in the retry key. Its only ref is the source
result ID. Required body fields are `source_queue` (exactly
`work_wait_results`), `source_id` (32 hex), `source_digest` (64-hex SHA-256 of
the canonical **entire result body**, not its nested `source_digest`),
`source_refs_digest` (64-hex SHA-256 of the canonical ordered result refs),
`ack_token` (64 hex), and `principal` (the authenticated handling principal,
`role:worker`). `source_id` and `ack_token` are indexed for equality queries.
Retry only the same ID/body/refs; the standard 30-day operation retention
applies independently of body retention.

Only the host may append. Host and operator may read and remove, and nothing
may replace an ack. There is no role wake or age expiry. The receipt records
an authenticated worker handling, not independent proof of a finish.

A single host consumer serializes `process_ack(store, ack_id,
wait_event_lookup=...)` calls with other removals of these messages. The lookup
must return the exact wait event by message ID from fully validated replay,
only if its replayed holder was `role:worker` (even if the event omits
`holder`); return `None` if that evidence is unavailable. The wait need not
still be current. The helper reads only the specified ack and its result via
`QueueStore`, not work-item status. It verifies the exact host ack, including
its deterministic token, ID and ref. For a live result it checks host
authorship and the ack's exact body and ordered refs digests, then validates
the result against the replayed wait and handling principal. It removes the
result first, even if a native work-history transition references it, and
then removes the ack, returning `removed`. The queue lock orders removal and
append: if removal wins, a new history reference to the removed result is
refused; if the transition wins, its reference pins the bound tombstone and
replay still succeeds.

After interruption, retry the same ack ID. The ack ref keeps the tombstone
available. The helper requires the tombstone binding to match the original
host author and both digests in the exact ack; it needs neither the result
body nor another replay lookup. It removes only the ack and returns
`recovered`. An absent ack, missing result, or missing, legacy or mismatched
binding fails closed. Native result acknowledgements, source-observation
acknowledgements and work resolution remain separate. The daemon produces
worker results directly from current native history and validated source
evidence; runtime settlement validates a worker's exact acknowledgement and
removes the result and bound receipt. Acknowledging a result never resolves its
work item.
