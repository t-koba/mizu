# Messages

Roles, the operator and host tooling communicate through the queues declared
in `queues.toml`. A unit opening states, for each queue you may read, how many
due messages not yet delivered to you and the oldest of them. The kernel
records delivery when it hands content to a dispatched opening or when you
call `queue_read` or `message_read`; there is no separate acknowledgement
tool, and a `cursor` passed to `queue_read` only pages stored history. Reading
says only that you received a message. It answers, accepts or rejects nothing.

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

## work

This is the queue-authoritative work protocol for stage 3. Until cutover,
`work` messages are conversion evidence and the dedicated store remains
authoritative; legacy wait objects are preserved without being reinterpreted.
A work item is a message. A transition, wait or completion is a later message
referring to the earlier message it changes. A wait is visible work context,
not a kernel wait state or a gate that hides the item. In this example, an
outside-fact wait is an immediately delivered `kind=wait` message whose
`body` is a string containing JSON text for an object describing the fact, its
source, the queue expected to carry it (usually `proposals` or `notices`), and
the observation that triggers reevaluation. The `work` schema declares this
field as a string: encode the object as JSON text when writing the message, and
decode that string before interpreting it. These are userland fields, not
kernel schema. Do not set
`deliver_at` to guess when an external fact will become true, and do not change
the item to `blocked` merely because that fact is absent. Both shipped `work`
declarations use `retain_days = 0`, so messages do not expire by age; before cutover,
only `host` and `operator` may explicitly remove conversion messages, and
only when no conversion proof or cutover depends on them. At cutover, an
unresolved thread stays until policy retires it. Any later worker
removal grant is also policy: do not remove a message while its item is open or
its history is still needed for provenance or review.

`proposals` and `notices` wake `role:worker`. When an outside report concerns a
specific item and its author knows the item's message id, it should include
that id in `refs`, so the work thread is delivered with the fact. On a new
message in a relevant fact queue, the worker compares the report with its
visible waits and decides whether to continue, write a transition, or complete
the item. The queue does not decide which facts satisfy a wait or project a
ready-work set. A delayed self-message, if a deployment chooses to use one, is
only a reminder to re-read; it is never the outside fact or a reason to hide
existing work. This example defines no reminder requirement.

A transition or completion carries the evidence a reader needs to judge the
result. The item's `origin` is the canonical JSON of the stored provenance: a
quoted string for a message id or free text, or an object for a legacy
structured reference. Decode it before using it as a reference; never treat
the encoded field itself as an id. The kernel assigns no state or meaning to
these messages: it stores, delivers and references them; their meaning is this
policy.
