"""Shipped version control tool manuals, wire schemas and paging contract."""
from mizu import host_drivers
from mizu.errors import Denied
from .vcs_settings import MAX_ARTIFACT_PAGE_BYTES
from mizu.tool_schema import array, obj, text
from .ci_dispatch import MAX_CI_REQUEST_ATTEMPT, MAX_CI_WORKFLOWS
from .ci_requests import MAX_COVERED_ITEMS
from .vcs_reads import MAX_ARTIFACT_BYTES, MAX_ARTIFACT_CURSOR, MAX_ARTIFACT_NAME
from .work_protocol import ITEM_ID

COVERED = array(obj({"id": ITEM_ID,
                     "rev": {"type": "integer", "minimum": 1},
                     "checks": array(text(256), 64)}, ("id", "rev", "checks")), MAX_COVERED_ITEMS)

# Only these suboperations have been admitted without live workspace access.
RESERVATION_READS = frozenset({"status", "publications", "ci_requests", "ci_costs"})


def definition(name, config=None, role=None):
    if name == "vcs_read":
        return _read_definition(config, role)
    return TOOLS[name]


def remote_reads(config, role):
    """The adapter path needs a visible workspace as well as a command."""
    return ((role is None or role.workspace != "none")
            and (config is None or bool(config.vcs.get("command"))))


def _read_definition(config=None, role=None):
    """Compose local, adapter and observation reads independently."""
    remote = remote_reads(config, role)
    costs = role is None or role.workspace != "none"
    if costs and config is not None:
        try:
            host_drivers.resolve(config, "ci_costs")
        except Denied:
            costs = False
    ops = ["publications", "ci_requests"]
    fields = {
        "branch": text(256), "cursor": text(MAX_ARTIFACT_CURSOR),
        "code_digest": {"type": "string", "maxLength": 64, "pattern": "^[0-9a-f]{64}$"},
        "published_sha": {"type": "string", "maxLength": 64, "pattern": "^(?:[0-9a-f]{40}|[0-9a-f]{64})$"},
    }
    manual = ("Use publications to list local receipts, newest first, optionally filtered by "
              "exact code_digest, branch or published_sha. Follow next_cursor with the cursor "
              "argument to reach the remaining pages. Check match count, truncation and whether "
              "the scan bound stopped the search; total counts all matches, truncated says "
              "whether more follow this page and scan_stopped makes total a lower bound. "
              "ci_requests groups recorded requests by UTC day, with covered work and resolved, "
              "not_dispatched or unresolved attempts.")
    if remote:
        ops[:0] = ["status", "log", "comments", "proposals", "acquire", "artifacts", "artifact"]
        fields.update(sha=text(64), id=text(128), check={**text(256), "minLength": 1},
                      publication_id={"type": "string", "maxLength": 64, "pattern": "[0-9a-f]{64}"},
                      scope={"type": "string", "enum": ["head", "full"]},
                      base_sha=text(64), artifact=text(MAX_ARTIFACT_NAME))
        manual = ("Inspect CI status, logs, artifacts, PR comments, proposals and publication "
                  "evidence without publishing or dispatching CI. Remote reads go through the "
                  "trusted VCS adapter; publications and ci_requests use only durable project records.\n\n"
                  "For log, give branch and optionally sha for the full log, or add an exact check "
                  "name without terminal controls and an exact sha for one job. The response is "
                  "checked against both pins. For receipt-pinned status, pass publication_id in place of "
                  "branch/sha. Use acquire for exact-revision proposal content.\n\n"
                  "Use artifacts with an exact branch and optional exact sha. Pass limit (default "
                  "256) and an opaque cursor to page, not offset. Pages with mismatched branch or "
                  "sha are refused. Follow next_cursor to null; row count does not establish "
                  "completeness. A stale cursor or changed inventory fails without retry.\n\n"
                  "Use artifact without offset and limit for a whole file capped by "
                  "vcs.artifact_full_read_chars (default 524288 characters), or provide both for "
                  "paging in UTF-8 bytes. Page limit is configured by vcs.artifact_page_bytes; each "
                  "call is also bounded by vcs.max_bytes. Use offsets at code point boundaries. "
                  "Follow next_offset to null. Each page has a verified SHA-256 page_digest, but the "
                  "whole-file digest in a partial read is an adapter assertion. Check size and "
                  "digest across pages and verify the assembled bytes.\n\n" + manual)
    if costs:
        ops.append("ci_costs")
        manual += (" ci_costs uses up to eight requests and available receipt-pinned status reads for "
                   "a partial UTC dispatch-day runner-wall-seconds subtotal with evidence references. "
                   "Null means no coverage; the subtotal is neither billing nor a complete total.")
    if remote or costs:
        fields.update(limit={"type": "integer", "minimum": 1, "maximum": MAX_ARTIFACT_PAGE_BYTES if remote else 8},
                      offset={"type": "integer", "minimum": 0, "maximum": MAX_ARTIFACT_BYTES})
    return manual, obj({"op": {"type": "string", "enum": ops}, **fields}, ("op",))


TOOLS = {
    "sync": ("Refresh the upstream refs you can read at refs/remotes/upstream/ without editing your "
             "worktree. Requires a writable workspace and the trusted VCS adapter. Apply any merge "
             "as workspace edits and verify them.",
             obj()),
    "vcs_read": _read_definition(),
    "vcs_request": ("Request CI at a published commit and record the dispatch outcome. "
                    "Use branch (current published head, re-resolved once if it moves before dispatch), "
                    "publication_id or unique snapshot_id. Runs are checked against the published SHA. "
                    "Covered work (2048 canonical JSON UTF-8 bytes) waits only after successful dispatch; "
                    "registration requires a blocked ci transition grant, even on replay. "
                    "Retry the same request and attempt (default 1): resolved requests replay; "
                    "unresolved requests query reconcile_runs without dispatching. Increment attempt "
                    "only after typed not_dispatched proof unless vcs.ci_retry_unresolved is true, "
                    "which permits an explicit attempt after unresolved history at duplicate-run risk. "
                    "Known runs, missing or invalid history still block; late runs remain with their "
                    "original attempt. Exact unresolved predecessor IDs are recorded under the reservation "
                    "lock and returned in retry_after_unresolved; later reconciliation or wall-clock changes "
                    "cannot alter that audit fact. Nothing retries automatically. "
                    "Missing, malformed, timed-out or uncertain results stay unresolved. "
                    "The adapter echoes request ID and attempt for reconciliation.",
               obj({"publication_id": {"type": "string", "maxLength": 64, "pattern": "^[0-9a-f]{64}$"},
                    "snapshot_id": {"type": "string", "maxLength": 64, "pattern": "^[0-9a-f]{64}$"},
                    "branch": text(256),
                    "workflows": array(text(128), MAX_CI_WORKFLOWS),
                    "attempt": {"type": "integer", "minimum": 1, "maximum": MAX_CI_REQUEST_ATTEMPT},
                    "covered": COVERED},
                   ("workflows",))),
    "vcs_publish": ("Push a branch or open a PR through the trusted VCS adapter to publish your "
                    "code. Requires recorded human GO for the branch and code digest and an "
                    "authorized typed approval of the exact input snapshot; the workspace code needs to "
                    "match that snapshot.",
               obj({"op": {"type": "string", "enum": ["push", "pr"]},
                    "branch": text(256)}, ("op", "branch"))),
    "vcs_retire": ("Retire an owned temporary integration branch through the trusted VCS adapter, "
                   "without affecting other branches. Requires the configured retire grant and the "
                   "branch's exact expected_sha.",
               obj({"branch": text(256), "expected_sha": text(64)}, ("branch", "expected_sha"))),
    "vcs_dispose": ("Close or merge an external proposal at the assessed endpoints through the "
                    "trusted VCS adapter. Each action requires its grant; merge also requires "
                    "recorded human GO for the exact tree and endpoints. "
                    "Use close_if_adopted with close_grant and exact "
                    "id/head_sha/base_sha/target_repo/target_ref/target_sha. It returns a receipt "
                    "even for a valid refusal and does not retry or merge.",
               obj({"op": {"type": "string", "enum": ["close", "merge", "close_if_adopted"]},
                    "id": text(128), "sha": text(64), "base": text(64),
                    "target": text(256), "branch": text(256),
                    "head_sha": text(64), "base_sha": text(64),
                    "target_repo": text(256), "target_ref": text(256),
                    "target_sha": text(64)}, ("op",))),
}
