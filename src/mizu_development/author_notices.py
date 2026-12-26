"""Private queue notices for the author of an exact snapshot, never authority."""
from mizu.errors import ConfigError, Denied, MizuError
from mizu.fs import canonical, digest, identifier, is_digest
from mizu_development import review_policy

CI_CONCLUSIONS = frozenset({"ci_succeeded", "ci_failed"})
FACT_KINDS = frozenset({"published", "ci_passed", *CI_CONCLUSIONS})


def validate(routes, queues, roles, drivers):
    from mizu.prompt_sections import included

    if not isinstance(routes, dict):
        raise ConfigError("vcs.author_queues must map roles to dedicated queues")
    for author, name in routes.items():
        role = roles.get(author)
        queue = queues.get(name) if isinstance(name, str) else None
        reader = f"role:{author}"
        if (not role or not queue or queue.write != ("host",) or queue.read != (reader,)
                or queue.wake != (reader,) or queue.remove or queue.until_ack
                or not queue.expire_unread or not queue.operation_retain_days
                or "queues" not in included(role) or (not role.daemon and "queue" not in role.event_wakes)
                or any(driver.observation_queue == name for driver in drivers.values())):
            raise ConfigError(f"vcs.author_queues.{author} requires a private host-written wake queue with expiry")
        try:
            sample = "f" * 64
            for kind in FACT_KINDS:
                publication = sample if kind in CI_CONCLUSIONS else None
                detail = fact_detail(kind, sample, sample, publication_id=publication)
                queue.validate_body({"kind": kind, "detail": detail})
            for verdict in review_policy.VERDICTS:
                queue.validate_body({"kind": "review", "reviewer": "x" * 63, "verdict": verdict,
                                     "reviewed_snapshot": "0" * 64, "receipt": "0" * 64})
            if any(queue.fields[key].values for key in ("detail", "reviewer", "reviewed_snapshot", "receipt")):
                raise Denied("Restricted notice fields")
        except (Denied, KeyError) as exc:
            raise ConfigError(f"vcs.author_queues.{author} cannot carry all author notices") from exc


def _route(project, author):
    return project.config.vcs.get("author_queues", {}).get(identifier(author))


def pending_count(project, author):
    try:
        name = _route(project, author)
        if not name:
            return 0
        return project.kernel_queues.pending(name, f"role:{author}", newest=0)["count"]
    except (MizuError, OSError, ValueError, TypeError, AttributeError, RecursionError):
        return None


def _append(project, author, body):
    name = _route(project, author)
    if name:
        # No clock in the request: interrupted CI polling retries the same
        # operation even after the queue has retired the delivered body.
        key = digest(canonical([name, author, body]))[:32]
        project.kernel_queues.append(name, body, "host", id=key)


def emit(project, source, receipt):
    try:
        if not isinstance(source, dict) or not isinstance(receipt, dict):
            return
        author = source.get("author")
        review = review_policy.check(receipt.get("review"))
        if (author and author != review["role"] and review["reviewed_snapshot"] == source.get("id")
                and is_digest(receipt.get("id"))):
            _append(project, author, {"kind": "review", "reviewer": review["role"],
                                      "reviewed_snapshot": source["id"], "verdict": review["verdict"],
                                      "receipt": receipt["id"]})
    except (MizuError, OSError, ValueError, TypeError, RecursionError):
        pass  # A courtesy notice cannot invalidate a durable verdict.


def fact_detail(kind, snapshot_id, evidence_id, *, publication_id=None):
    if kind not in FACT_KINDS or not is_digest(snapshot_id) or not is_digest(evidence_id):
        raise Denied("Invalid snapshot notice")
    if kind in CI_CONCLUSIONS:
        if not is_digest(publication_id):
            raise Denied("Terminal CI fact requires a publication receipt")
        return f"{kind}:{snapshot_id}:{publication_id}:{evidence_id}"
    if publication_id is not None:
        raise Denied("Only terminal CI facts carry a publication receipt")
    return f"{kind}:{snapshot_id}:{evidence_id}"


def emit_snapshot_fact(project, snapshot, kind, evidence_id, *, publication_id=None):
    try:
        if not isinstance(snapshot, dict) or not snapshot.get("author"):
            return
        detail = fact_detail(kind, snapshot.get("id"), evidence_id, publication_id=publication_id)
        _append(project, snapshot["author"], {"kind": kind, "detail": detail})
    except (MizuError, OSError, ValueError, TypeError, RecursionError) as exc:
        if isinstance(kind, str) and kind in CI_CONCLUSIONS:
            raise OSError("CI author notice not durably stored") from exc
