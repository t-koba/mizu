"""Pinned external proposal content and disposition through the host VCS transport."""
from mizu_development import vcs
from mizu.errors import Denied
from mizu.fs import canonical, digest
from mizu_development.vcs import SHA, _reject_terminal_controls, check_branch

MAX_ACQUIRE_CONTENT = 524288


def check_repo(repo) -> str:
    if (not isinstance(repo, str) or not repo or len(repo) > 256
            or not repo.strip()):
        raise Denied("Invalid VCS proposal repo")
    _reject_terminal_controls(repo, "Invalid VCS proposal repo")
    return repo


def check_id(identity: str) -> str:
    if not isinstance(identity, str) or not identity or len(identity) > 128:
        raise Denied("Invalid VCS proposal id")
    _reject_terminal_controls(identity, "Invalid VCS proposal id")
    return identity


def acquire_digest(content: str) -> str:
    return digest(canonical(content))


def acquire(settings: dict, params: dict, *, cancel=lambda: False) -> dict:
    """Bind head-only or full proposal content to exact revisions and a local digest.

    Full scope always records the served base, even if the caller did not pin it.
    A moved endpoint requires re-observation rather than an automatic retry.
    """
    if not isinstance(params, dict) or "check" in params:
        raise Denied("Invalid VCS acquisition parameters")
    proposal_id = check_id(params.get("id"))
    acquire_sha = params.get("sha")
    if not isinstance(acquire_sha, str) or not SHA.fullmatch(acquire_sha):
        raise Denied("Invalid VCS sha for acquisition")
    scope = params.get("scope")
    if scope not in ("head", "full"):
        raise Denied("Acquisition needs an explicit content scope")
    base_sha = params.get("base_sha")
    if scope == "head":
        if base_sha is not None:
            raise Denied("Head acquisition binds no base revision")
    elif base_sha is not None and (not isinstance(base_sha, str) or not SHA.fullmatch(base_sha)):
        raise Denied("Invalid VCS base sha for acquisition")
    request = {"op": "acquire", "id": proposal_id, "sha": acquire_sha, "scope": scope}
    if base_sha is not None:
        request["base_sha"] = base_sha
    data = vcs.invoke(settings, request, cancel=cancel)
    keys = {"id", "sha", "scope", "digest", "content"}
    if scope == "full":
        keys.add("base_sha")
    if not isinstance(data, dict) or set(data) != keys:
        raise Denied("Invalid VCS acquired content entry")
    if any(data[key] != request[key] for key in keys & request.keys()):
        raise Denied("Acquired content must match the requested proposal revision and scope")
    bound = data.get("base_sha")
    if scope == "full" and (not isinstance(bound, str) or not SHA.fullmatch(bound)):
        raise Denied("Invalid VCS base sha for acquisition")
    content = data["content"]
    if not isinstance(content, str) or len(content) > MAX_ACQUIRE_CONTENT:
        raise Denied("Invalid VCS acquired content")
    if data["digest"] != acquire_digest(content):
        raise Denied("Acquired content digest mismatch")
    return {"op": "acquire", **data, "base_sha": bound, "trust": "external-untrusted"}


#: Predicate named by the operator-reported conditional-close adapter path.
CLOSE_IF_ADOPTED_PREDICATE = "changed-path-tree-entries/v1"
#: Exact observed proposal and target pins required for conditional close.
CLOSE_IF_ADOPTED_PINS = ("id", "head_sha", "base_sha", "target_repo",
                          "target_ref", "target_sha")
MAX_CLOSE_IF_ADOPTED_REASON = 4096
MAX_CLOSE_IF_ADOPTED_MISMATCHES = 50
MAX_CLOSE_IF_ADOPTED_PATH = 4096
MAX_CLOSE_IF_ADOPTED_CHANGED_PATHS = 2000


def close_if_adopted_via(settings: dict, pins: dict, *, cancel=lambda: False,
                           before_invoke=None) -> dict:
    """Ask the trusted adapter to close only when its adoption predicate holds.

    Schema: requires ``settings.close_grant is True`` and exactly the pins
    ``{id, head_sha, base_sha, target_repo, target_ref, target_sha}``; the
    adapter receives those values unchanged with ``op=close_if_adopted``.
    Its response must echo every pin exactly, name predicate
    ``changed-path-tree-entries/v1``, provide a strict boolean ``closed``,
    and a nonblank ``reason`` of at most 4096 characters. Only the optional
    paired ``mismatched_paths``/``mismatched_count`` fields are accepted:
    count is an integer in 0..2000, with 0..min(count, 50) distinct,
    nonempty paths of at most 4096 characters each. A closed receipt cannot
    report mismatches. Reason and paths reject terminal controls.
    Bounds: these field limits plus the single ``invoke`` timeout and byte
    limits. Trust:
    operator-owned adapter only; its receipt remains external-untrusted and
    is preserved verbatim. Retry/cancellation: one invocation, no refetch,
    retry, or merge; a valid ``closed: false`` is a retained refusal, not an
    error. Evidence: returned ``adapter_receipt`` contains the complete
    response. Failure: ``Denied`` without the grant, on malformed pins,
    missing/mismatched echoes, a different predicate, or malformed response.
    If supplied, ``before_invoke`` runs after local validation and immediately
    before the one adapter dispatch; it can reserve this run's one-shot action.

    The host adapter's own ``[vcs] close_adopted`` gate is separate; this
    function neither configures nor independently verifies that policy or
    the adapter's adoption calculation.
    """
    if not isinstance(settings, dict) or settings.get("close_grant") is not True:
        raise Denied("Proposal close is not granted in VCS configuration")
    if not isinstance(pins, dict) or set(pins) != set(CLOSE_IF_ADOPTED_PINS):
        raise Denied("Conditional close requires the exact proposal and target pins")
    check_id(pins["id"])
    for key in ("head_sha", "base_sha", "target_sha"):
        if not isinstance(pins.get(key), str) or not SHA.fullmatch(pins[key]):
            raise Denied(f"Invalid {key} for conditional close")
    check_repo(pins.get("target_repo"))
    check_branch(pins.get("target_ref"))

    request = {"op": "close_if_adopted", **pins}
    data = vcs.invoke(settings, request, cancel=cancel, before_invoke=before_invoke)
    if not isinstance(data, dict):
        raise Denied("VCS adapter must return a conditional-close receipt")
    required = set(CLOSE_IF_ADOPTED_PINS) | {"predicate", "closed", "reason"}
    optional = {"mismatched_paths", "mismatched_count"}
    if not required <= set(data) or set(data) - required - optional:
        raise Denied("VCS adapter returned an invalid conditional-close receipt shape")
    for key in CLOSE_IF_ADOPTED_PINS:
        if data[key] != pins[key]:
            raise Denied(f"VCS adapter must confirm conditional-close pin '{key}'")
    if data["predicate"] != CLOSE_IF_ADOPTED_PREDICATE:
        raise Denied("VCS adapter must confirm the changed-path-tree-entries/v1 predicate")
    if type(data["closed"]) is not bool:
        raise Denied("VCS adapter must return a boolean conditional-close result")
    reason = data["reason"]
    if (not isinstance(reason, str) or not reason.strip()
            or len(reason) > MAX_CLOSE_IF_ADOPTED_REASON):
        raise Denied("VCS adapter must return a bounded conditional-close reason")
    _reject_terminal_controls(reason, "Invalid conditional-close reason")
    has_paths = "mismatched_paths" in data
    has_count = "mismatched_count" in data
    if has_paths != has_count:
        raise Denied("VCS adapter mismatch evidence must include paths and count together")
    if has_paths:
        paths, count = data["mismatched_paths"], data["mismatched_count"]
        if (not isinstance(paths, list) or type(count) is not int or not 0 <= count <= MAX_CLOSE_IF_ADOPTED_CHANGED_PATHS
                or len(paths) > min(count, MAX_CLOSE_IF_ADOPTED_MISMATCHES)):
            raise Denied("VCS adapter returned invalid conditional-close mismatch evidence")
        for path in paths:
            if (not isinstance(path, str) or not path
                    or len(path) > MAX_CLOSE_IF_ADOPTED_PATH):
                raise Denied("VCS adapter returned an invalid conditional-close mismatch path")
            _reject_terminal_controls(path, "Invalid conditional-close mismatch path")
        if len(set(paths)) != len(paths):
            raise Denied("VCS adapter returned duplicate conditional-close mismatch paths")
        if data["closed"] and count:
            raise Denied("A closed conditional-close receipt cannot report mismatched paths")
    return {"op": "close_if_adopted", **pins,
            "predicate": CLOSE_IF_ADOPTED_PREDICATE,
            "closed": data["closed"], "adapter_receipt": data,
            "trust": "external-untrusted"}


def dispose_via(settings: dict, op: str, proposal_id: str, expected_sha,
                  base_sha, target, *, cancel=lambda: False,
                  before_invoke=None) -> dict:
    """Resolve an external proposal to its terminal state at exact endpoints.

    Schema: ``settings`` carries the per-action operator grant
    (``close_grant`` for ``close``, ``merge_grant`` for ``merge``; each
    true independently); ``op`` is ``close`` or ``merge``; ``proposal_id``
    names the proposal; ``expected_sha`` is the 40/64 hex head the caller
    assessed; ``base_sha`` is the 40/64 hex base it was assessed against;
    ``target`` is the target branch name the caller assessed. The adapter
    request sends ``{"op": op, "id", "sha", "base", "target"}``; the
    adapter must act only while the proposal is still open at all three
    assessed endpoints (compare-and-dispose immediately before action: a
    moved head, a moved base, a retargeted proposal, or an externally
    superseded proposal refuses) and echo ``id``/``sha``/``base``/
    ``target`` with the terminal ``state`` (``close`` ends ``closed``,
    ``merge`` ends ``merged``). Tree-content approval is enforced by the
    caller before dispatch (a ``GO <branch>`` approval for merges, bound
    to the assessed target and proposal endpoints), never
    by the adapter: the forge cannot interpret workspace code digests, so
    the adapter contract binds endpoint identity only, and this
    limitation is explicit rather than a pretended atomic content check.
    Bounds: same contract as ``invoke``. Trust: operator-owned adapter
    only; results stay external-untrusted. Evidence: returned receipt
    names op, id, sha, base, target, and terminal state. Failure:
    ``Denied`` without the matching per-action grant, on unknown ops, bad
    ids/shas/branches, or a missing/mismatched confirmation echo. A
    failed call implies nothing about the remote proposal; reconcile by
    re-observing, never by assuming disposition.
    Optional ``before_invoke`` has the validation/dispatch contract of ``invoke``.
    """
    if op not in ("close", "merge"):
        raise Denied("vcs_dispose cannot dispose with this operation")
    grant = "close_grant" if op == "close" else "merge_grant"
    if not isinstance(settings, dict) or settings.get(grant) is not True:
        raise Denied(f"Proposal {op} is not granted in VCS configuration")
    check_id(proposal_id)
    if not isinstance(expected_sha, str) or not SHA.fullmatch(expected_sha):
        raise Denied("Invalid expected proposal sha")
    if not isinstance(base_sha, str) or not SHA.fullmatch(base_sha):
        raise Denied("Invalid expected proposal base")
    check_branch(target)
    data = vcs.invoke(settings, {"op": op, "id": proposal_id, "sha": expected_sha,
                             "base": base_sha, "target": target},
                    cancel=cancel, before_invoke=before_invoke)
    if not isinstance(data, dict) or set(data) != {"id", "sha", "base", "target", "state"}:
        raise Denied("VCS adapter must confirm the disposed proposal")
    if data.get("id") != proposal_id or data.get("sha") != expected_sha:
        raise Denied("VCS adapter must confirm the disposed proposal at the expected sha")
    if data.get("base") != base_sha or data.get("target") != target:
        raise Denied("VCS adapter must confirm the disposed proposal at the expected base and target")
    state = data.get("state")
    want = "merged" if op == "merge" else "closed"
    if state != want:
        raise Denied("VCS adapter must confirm the terminal proposal state")
    return {"op": op, "id": proposal_id, "sha": expected_sha, "base": base_sha,
            "target": target, "state": state, "trust": "external-untrusted"}
