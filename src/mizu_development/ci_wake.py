"""Publish bounded cached-CI changes as ordinary declared queue events."""
from __future__ import annotations

import datetime as dt
from collections.abc import Mapping
import hashlib
import json
import time

from mizu_development.ci_observation import (
    MAX_CI_WAKE_BRANCHES, _valid_ci_summary_fact, effective_ci_wake_branches,
    wake_ci_observation,
)
from mizu.errors import ConfigError, Denied
from mizu.kernel.queue_query import query_queue


#: An unchanged red is re-emitted after this interval once current recipients
#: have received the prior queue event. Configuration may choose 60–86400 s.
DEFAULT_CI_REWAKE_SECONDS = 1800
CI_WAKE_SUMMARY = "Selected CI failure facts changed or are due for re-wake"
CI_WAKE_FIELD_TYPES = {"driver": "string", "kind": "string", "summary": "string",
                       "observed_at": "instant", "digest": "digest", "snapshot": "string"}


def _ci_wake_event_body(fact_digest, snapshot_id, observed_at) -> dict:
    """The one bounded queue body emitted for selected red CI facts."""
    return {"driver": "ci_wake", "kind": "failure", "summary": CI_WAKE_SUMMARY,
            "observed_at": observed_at, "digest": fact_digest, "snapshot": snapshot_id}


def validate_queue_schema(queue) -> None:
    """Require the configured queue to represent the producer's bounded event."""
    fields = getattr(queue, "fields", None)
    if not isinstance(fields, Mapping) or not fields:
        raise ConfigError("vcs.ci_wake_queue schema must declare the producer event fields")
    expected_values = {"driver": "ci_wake", "kind": "failure"}
    for name, type_name in CI_WAKE_FIELD_TYPES.items():
        spec = fields.get(name)
        if spec is None or spec.type != type_name:
            raise ConfigError("vcs.ci_wake_queue schema must declare the producer event fields")
        expected = expected_values.get(name)
        if expected is not None and spec.values and expected not in spec.values:
            raise ConfigError("vcs.ci_wake_queue schema cannot accept the producer's event values")
    try:
        queue.validate_body(_ci_wake_event_body(
            "0" * 64, "0" * 64, "1970-01-01T00:00:00+00:00"))
    except Denied as exc:
        raise ConfigError("vcs.ci_wake_queue schema cannot accept the producer's bounded event") from exc


def _ci_rewake_seconds(project_config) -> float:
    """Read the configured unchanged-red interval, failing back to its default."""
    try:
        settings = getattr(project_config, "vcs", None)
        if settings is None and isinstance(project_config, dict):
            settings = project_config
        raw = (settings.get("ci_rewake_seconds", DEFAULT_CI_REWAKE_SECONDS)
               if isinstance(settings, dict) else DEFAULT_CI_REWAKE_SECONDS)
        if type(raw) is bool or not isinstance(raw, (int, float)):
            return float(DEFAULT_CI_REWAKE_SECONDS)
        value = float(raw)
        import math
        if not math.isfinite(value) or not 60 <= value <= 86400:
            return float(DEFAULT_CI_REWAKE_SECONDS)
        return value
    except Exception:
        return float(DEFAULT_CI_REWAKE_SECONDS)


def _normalize_ci_wake_branches(branches) -> tuple[str, ...]:
    """Validate and sort the bounded configured wake-branch set."""
    try:
        if (not isinstance(branches, (tuple, list)) or not branches
                or len(branches) > MAX_CI_WAKE_BRANCHES):
            return ()
        from mizu_development.vcs import check_branch
        result = set()
        for value in branches:
            branch = check_branch(value)
            if any(character.isspace() for character in branch):
                return ()
            result.add(branch)
        return tuple(sorted(result))
    except Exception:
        return ()


def _ci_wake_fact_digest(present, branches) -> str | None:
    """Hash validated branch/SHA/check/run evidence without storing all rows."""
    try:
        selected = _normalize_ci_wake_branches(branches)
        if not selected or not isinstance(present, list):
            return None
        allowed = set(selected)
        facts = []
        for entry in present:
            if not isinstance(entry, dict) or entry.get("branch") not in allowed:
                continue
            sha, check = entry.get("sha"), entry.get("check")
            if not isinstance(sha, str) or not isinstance(check, str):
                return None
            run = entry.get("run", "")
            if not isinstance(run, str):
                return None
            facts.append([entry["branch"], sha, check, run])
        facts.sort()
        payload = json.dumps([list(selected), facts], ensure_ascii=False,
                             separators=(",", ":")).encode("utf-8")
        return hashlib.sha256(payload).hexdigest()
    except Exception:
        return None


def event_facts(project, project_config, messages) -> list:
    """Return current summary facts only when a declared event binds the cache.

    Queue messages are the admission and delivery fact. This projection is
    prompt enrichment only: it reads the validated CI cache once and exposes
    facts only when their selected failure rows still match the event digest.
    A race with a newer cache observation therefore fails closed until its
    replacement queue event is delivered.
    """
    if not isinstance(messages, list):
        return []
    digests = set()
    for message in messages:
        if not isinstance(message, dict) or message.get("author") != "host":
            continue
        body = message.get("body")
        if (isinstance(body, dict) and body.get("driver") == "ci_wake"
                and body.get("kind") == "failure" and isinstance(body.get("digest"), str)):
            digests.add(body["digest"])
    if not digests:
        return []
    try:
        branches = effective_ci_wake_branches(project_config)
        if not branches:
            return []
        present, facts = wake_ci_observation(project, project_config)
        if not present or _ci_wake_fact_digest(present, branches) not in digests:
            return []
        return [dict(fact) for fact in facts if _valid_ci_summary_fact(fact)]
    except Exception:
        return []


def publish_ci_wake_observation(project, project_config, snapshot_id, now=None):
    """Publish one compact host-authored queue event for changed or due red CI.

    The declared queue owns readers, delivery, and event wakes. A changed
    selected failure identity (including a changed CI branch head) replaces
    its prior event immediately; project-snapshot metadata alone does not
    re-wake. An unchanged red is re-emitted only after the configured interval
    and after every declared role reader has received the prior event.
    """
    try:
        settings = getattr(project_config, "vcs", None) or {}
        queue_name = settings.get("ci_wake_queue", "") if isinstance(settings, dict) else ""
        if (not isinstance(queue_name, str) or not queue_name
                or not isinstance(snapshot_id, str) or not snapshot_id):
            return None
        branches = effective_ci_wake_branches(project_config)
        if not branches:
            return None
        try:
            stamp_value = time.time() if now is None else float(now)
            import math
            if not math.isfinite(stamp_value):
                return None
            stamp = dt.datetime.fromtimestamp(stamp_value, dt.timezone.utc).isoformat(timespec="seconds")
        except (OverflowError, OSError, TypeError, ValueError):
            return None
        present, _facts = wake_ci_observation(project, project_config)
        if not present:
            return None
        fact_digest = _ci_wake_fact_digest(present, branches)
        if fact_digest is None:
            return None
        rewake = _ci_rewake_seconds(project_config)
        store = project.kernel_queues
        declaration = project_config.queues.get(queue_name)
        if declaration is None:
            return None
        readers = [principal for principal in declaration.wake
                   if isinstance(principal, str) and principal.startswith("role:")]
        if not readers:
            return None
        page = query_queue(store, queue_name, "host",
                           query={"select": ["id", "at", "message"], "limit": 1})
        rows = page.get("rows") if isinstance(page, dict) else None
        if not isinstance(rows, list):
            return None
        latest = rows[0] if rows else None
        latest_id = latest.get("id") if isinstance(latest, dict) else None
        latest_at = latest.get("at") if isinstance(latest, dict) else None
        latest_message = latest.get("message") if isinstance(latest, dict) else None
        latest_body = latest_message.get("body") if isinstance(latest_message, dict) else None
        same = (isinstance(latest_body, dict)
                and latest_body.get("driver") == "ci_wake"
                and latest_body.get("kind") == "failure"
                and latest_body.get("digest") == fact_digest)
        if same:
            try:
                prior = dt.datetime.fromisoformat(latest_at).timestamp()
                age = stamp_value - prior
            except (TypeError, ValueError, OverflowError):
                age = float("inf")
            if age >= 0 and age < rewake:
                return None
            if any(store.due(queue_name, principal) for principal in readers):
                return None
        # Snapshot identity is audit metadata, not failure identity: a writer's
        # own publication must not replay unchanged CI facts to itself.
        body = _ci_wake_event_body(fact_digest, snapshot_id, stamp)
        identity = hashlib.sha256(json.dumps(
            [latest_id or "", body, stamp], ensure_ascii=False,
            separators=(",", ":")).encode("utf-8")).hexdigest()[:32]
        replaces = (latest_id if isinstance(latest_id, str) and isinstance(latest_body, dict)
                    and latest_body.get("driver") == "ci_wake" else None)
        return store.append(queue_name, body, "host", id=identity,
                            replaces=replaces, now=stamp)
    except Exception:
        # An undeclared or unreadable route has no direct admission fallback.
        # Queue validation and the next bounded poll can retry publication.
        return None
