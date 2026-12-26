"""Approved branch publication and guarded retirement through the VCS adapter."""
import datetime as dt

from mizu_development import lineage
from mizu_development import vcs
from mizu.errors import Denied
from mizu.fs import DIGEST
from mizu_development.vcs import SHA, _check_ref_name, _short_branch_name, check_branch
from .vcs_proposals import check_id

PUBLISH_OPS = frozenset({"push", "pr"})


def publish_via(settings: dict, op: str, params: dict, *, cancel=lambda: False,
                before_invoke=None) -> dict:
    """Invoke a mutating adapter operation (``push``/``pr``) after approval.

    Schema: ``params`` includes ``branch``, ``code_digest`` (64 lowercase
    hex, always the whole capture), the versioned public-source projection
    (``projection_schema`` int, ``projection_algorithm`` label,
    ``projection_digest`` 64 hex), ``publication_id`` (64 lowercase hex),
    and ``source_commit`` (full 40/64 lowercase hex). The request carries the
    approved whole-capture digest as ``digest`` plus the explicit projection
    identity; neither side calls the projection an exact whole-snapshot
    match. Before any external mutation the adapter must establish the
    whole-capture identity against approved capture/export material, not by
    hashing the filtered Git tree as if it were the capture. Independently it
    recomputes the public-source manifest from the Git publication tree (same
    curated inventory, private-name policy and algorithm as
    ``mizu.distribution``) and compares its digest to ``projection_digest``.
    Missing capture material or a mismatch must refuse publication, not mint
    an exact-match claim. It echoes ``digest``, the projection identity, and
    ``publication_id`` plus the exact ``published_sha`` (40/64 lowercase hex).
    These echo checks acknowledge the requested identities; they are not
    independent proof of the adapter's verification. The product cannot
    attest to whole-capture validation by an integration that cannot do it.
    Bounds: same as ``invoke``. Trust: operator-owned adapter only; caller
    must pass ``require_go_approval`` and durably record publication intent
    first. Failure: ``Denied`` for invalid pins, operations or response;
    dispatched failures remain unresolved in the caller's durable store.
    Optional ``before_invoke`` has the validation/dispatch contract of ``invoke``.
    """
    from mizu_development.publication import _check_projection
    if op not in PUBLISH_OPS:
        raise Denied("vcs_publish cannot publish this operation")
    if not isinstance(params, dict):
        raise Denied("Invalid VCS publish parameters")
    branch = params.get("branch")
    check_branch(branch)
    code_digest = params.get("code_digest")
    if not isinstance(code_digest, str) or not DIGEST.fullmatch(code_digest):
        raise Denied("Invalid code digest for publication")
    _check_projection(params.get("projection_schema"), params.get("projection_algorithm"),
                      params.get("projection_digest"))
    projection_schema = params["projection_schema"]
    projection_algorithm = params["projection_algorithm"]
    projection_digest = params["projection_digest"]
    publication_id = params.get("publication_id")
    if not isinstance(publication_id, str) or not DIGEST.fullmatch(publication_id):
        raise Denied("Invalid publication ID")
    source_commit = params.get("source_commit")
    if not isinstance(source_commit, str) or not SHA.fullmatch(source_commit):
        raise Denied("Invalid source commit for publication")
    expected = lineage.check_target(settings.get("lineage_target"))
    lineage_request = {"op": op, "branch": branch, "digest": code_digest,
                       "projection_schema": projection_schema,
                       "projection_algorithm": projection_algorithm,
                       "projection_digest": projection_digest,
                       "publication_id": publication_id,
                       "source_commit": source_commit}
    if expected is not None:
        lineage_request["lineage_target"] = expected
    started = dt.datetime.now(dt.timezone.utc)
    data = vcs.invoke(settings, lineage_request,
                     cancel=cancel, before_invoke=before_invoke)
    if not isinstance(data, dict):
        raise Denied("VCS adapter must return a JSON object")
    if data.get("digest") != code_digest:
        raise Denied("VCS adapter must acknowledge the whole-capture digest")
    if (type(data.get("projection_schema")) is not int
            or data.get("projection_schema") != projection_schema
            or data.get("projection_algorithm") != projection_algorithm
            or data.get("projection_digest") != projection_digest):
        raise Denied("VCS adapter must confirm the pushed projection identity")
    if data.get("publication_id") != publication_id:
        raise Denied("VCS adapter must confirm the publication ID")
    published_sha = data.get("published_sha")
    if not isinstance(published_sha, str) or not SHA.fullmatch(published_sha):
        raise Denied("VCS adapter must return an exact published_sha")
    observed = lineage.observe(data.get("lineage"), published_sha, started,
                               dt.datetime.now(dt.timezone.utc), expected)
    return {**data, "lineage": observed, "trust": "external-untrusted"}


def check_namespace(owned_prefixes, protected_refs) -> None:
    """Validate the entire retirement policy before classifying any ref."""
    for entries, prefix in ((owned_prefixes, True), (protected_refs, False)):
        if not isinstance(entries, (list, tuple)):
            raise Denied("Invalid VCS branch namespace policy")
        for entry in entries:
            if (not isinstance(entry, str) or len(entry) > 256
                    or any(char.isspace() for char in entry)):
                raise Denied("Invalid VCS branch namespace entry")
            check_branch(entry.removesuffix("/") if prefix else entry)


def _prefix_match(short: str, prefix: str) -> bool:
    if prefix.endswith("/"):
        return short.startswith(prefix)
    return short == prefix or short.startswith(prefix + "/")


def classify_branch(ref, *, owned_prefixes=(), protected_refs=()) -> str:
    """Classify a branch/ref into its lifecycle class (pure, no I/O).

    Schema: ``ref`` is a short branch name or a full ref path
    (``refs/heads/<name>``); ``owned_prefixes`` is a list of literal
    namespace prefixes (``"mizu/"``), ``protected_refs`` a list of exact
    protected names in either short or ``refs/heads/`` form. Order:
    ``refs/remotes/*`` reads as ``tracking``, other non-heads ``refs/``
    namespaces (pull/fork) read as ``external``, then exact ``protected``
    wins over ``owned`` prefix match, and anything else is ``other``
    active work. Bounds: names per ``_check_ref_name``. Trust: pure local
    syntax plus operator namespaces; never consults the network. Failure:
    ``Denied`` on bad refs or malformed namespace policy.
    """
    _check_ref_name(ref)
    check_namespace(owned_prefixes, protected_refs)
    if ref.startswith("refs/remotes/"):
        return "tracking"
    if ref.startswith("refs/") and not ref.startswith("refs/heads/"):
        return "external"
    short = _short_branch_name(ref)
    # Protected entries match in either spelling: a full ``refs/heads/``
    # entry protects the short branch and vice versa, so an owned-prefix
    # match can never retire a branch the operator meant to protect.
    protected = {_short_branch_name(entry) for entry in protected_refs}
    if short in protected:
        return "protected"
    if any(_prefix_match(short, prefix) for prefix in owned_prefixes):
        return "owned"
    return "other"


def retire_via(settings: dict, branch, expected_sha, *, cancel=lambda: False,
               before_invoke=None) -> dict:
    """Delete an owned temporary integration branch with expected-SHA protection.

    Schema: ``settings`` carries the operator grant (``retire_grant``
    true), the namespace policy (``owned_prefixes``/``protected_refs``),
    and the adapter contract. ``branch`` per ``check_branch`` must
    classify ``owned``; ``expected_sha`` is the 40/64 hex head the caller
    observed. The adapter request sends ``{"op": "retire", "branch",
    "expected_sha"}; the adapter must delete only when its current head
    still equals ``expected_sha`` AND no live (non-terminal) proposal
    still references the branch (revalidation immediately before
    action, compare-and-delete with no live refs, one atomic provider
    step, never a separate observe-then-delete round trip) and echo
    ``branch``/``sha`` with ``deleted`` true plus ``live_refs`` naming
    the blocking proposal ids the provider checked (empty on success).
    The caller's own recorded observations are only an early refusal
    before dispatch and may be stale; the provider affirmation is the
    fresh authoritative check. A provider that cannot enforce the atomic
    check must answer ``deleted`` false instead of pretending: the
    limitation surfaces as a refusal, never as an unchecked delete.
    Bounds: same contract as ``invoke``. Trust: operator-owned adapter
    only; results stay external-untrusted. Evidence: returned receipt
    names branch, sha, classification, and the empty live_refs
    affirmation. Failure: ``Denied`` without the configured grant, on
    non-owned branches (protected/external/tracking/other are
    preserved), on bad shas, on a missing/mismatched confirmation echo,
    on a missing or malformed ``live_refs`` affirmation, or naming the
    blockers when the provider reports any. A failed call implies
    nothing about the remote ref; reconcile by re-observing.
    Optional ``before_invoke`` has the validation/dispatch contract of ``invoke``.
    """
    if not isinstance(settings, dict) or settings.get("retire_grant") is not True:
        raise Denied("Branch retirement is not granted in VCS configuration")
    check_branch(branch)
    if not isinstance(expected_sha, str) or not SHA.fullmatch(expected_sha):
        raise Denied("Invalid expected branch sha")
    classification = classify_branch(
        branch, owned_prefixes=settings.get("owned_prefixes", ()),
        protected_refs=settings.get("protected_refs", ()))
    if classification != "owned":
        raise Denied(f"Only owned integration branches retire; '{branch}' is {classification}")
    data = vcs.invoke(settings, {"op": "retire", "branch": branch,
                             "expected_sha": expected_sha},
                    cancel=cancel, before_invoke=before_invoke)
    if not isinstance(data, dict):
        raise Denied("VCS adapter must return a JSON object")
    if (data.get("branch") != branch or data.get("sha") != expected_sha
            or data.get("deleted") is not True):
        raise Denied("VCS adapter must confirm the retired branch at the expected sha")
    refs = data.get("live_refs")
    if not isinstance(refs, list):
        raise Denied("VCS adapter must confirm live proposal references")
    for ref in refs:
        check_id(ref)
    if refs:
        raise Denied("Branch retirement is blocked by live proposal "
                     f"reference(s) {', '.join(sorted(refs))}; dispose the "
                     "proposal to a terminal state and re-observe before "
                     "retiring")
    return {"branch": branch, "sha": expected_sha, "deleted": True,
            "live_refs": [], "classification": classification,
            "trust": "external-untrusted"}
