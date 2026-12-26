"""Development-owned policy for exact CI request and reconciliation calls.

The kernel provides bounded generic driver transport. This module owns the
provider-facing workflow shapes and outcome semantics, including exact
publication, SHA, attempt and per-workflow binding; durable request records
remain in ``mizu_development.ci_requests``.
"""
from __future__ import annotations

import re

from mizu import host_drivers
from mizu_development import vcs_responses
from mizu.errors import Denied
from mizu.process import ADAPTER_DIAGNOSTIC_BYTES_DEFAULT, adapter_text_diagnostic

DRIVER = "ci_dispatch"
_SHA = re.compile(r"[0-9a-f]{40}([0-9a-f]{24})?\Z")

#: At most eight workflows per CI request.
MAX_CI_WORKFLOWS = 8
#: Signed-64-bit representation bound for explicit request attempts.
MAX_CI_REQUEST_ATTEMPT = (1 << 63) - 1
#: Typed positive evidence that a workflow attempt did not create a run.
CI_NO_DISPATCH_REASONS = ("pre_dispatch_refusal", "provider_rejected")


def dispatch_driver(config):
    """Require the host-only outcome route before any workflow can be spent."""
    return host_drivers.resolve(config, DRIVER, host_only=True)


def requester_roles(config, names) -> frozenset[str]:
    """Independently dispatched project roles able to release a CI wait."""
    from mizu.config import independent_wait_roles

    try:
        dispatch_driver(config)
    except Denied:
        return frozenset()
    return frozenset(name for name, role in independent_wait_roles(config, names)
                     if "vcs_request" in role.capabilities)


def request_runs_via(driver, publication_id: str, sha: str, requests: list[dict], *,
                     invoke, cancel=lambda: False, before_invoke=None) -> list[dict]:
    """Dispatch exact workflow attempts after the caller durably marks them."""
    return _ci_runs_via(driver, "request_runs", publication_id, sha, requests,
                        invoke=invoke, cancel=cancel, before_invoke=before_invoke)


def reconcile_runs_via(driver, publication_id: str, sha: str, requests: list[dict], *,
                       invoke, cancel=lambda: False) -> list[dict]:
    """Observe exact singleton workflow attempts without dispatching.

    Singleton request IDs are distinct; every response must also echo
    its exact workflow and attempt.
    """
    return _ci_runs_via(driver, "reconcile_runs", publication_id, sha, requests,
                        invoke=invoke, cancel=cancel)


def _typed_ci_diagnostic(data: dict, driver) -> str | None:
    """Return an optional bounded informational diagnostic from a typed result."""
    if "diagnostic" not in data:
        return None
    value = data["diagnostic"]
    if not isinstance(value, str):
        raise Denied("Invalid CI adapter diagnostic")
    maximum = getattr(driver, "diagnostic_bytes", ADAPTER_DIAGNOSTIC_BYTES_DEFAULT)
    if type(maximum) is not int or maximum < 0:
        raise Denied("Invalid CI driver diagnostic byte limit")
    try:
        value.encode("utf-8")
    except UnicodeEncodeError as exc:
        raise Denied("Invalid CI adapter diagnostic") from exc
    formatted = adapter_text_diagnostic(value, source="CI driver", maximum_bytes=maximum)
    return formatted or None


def _ci_runs_via(driver, op, publication_id, sha, requests, *, invoke, cancel,
                 before_invoke=None):
    if not callable(invoke):
        raise Denied("CI driver invocation is not configured")
    if not isinstance(publication_id, str) or not re.fullmatch(r"[0-9a-f]{64}", publication_id):
        raise Denied("Invalid CI request publication identity")
    fields = {"workflow", "request_id", "attempt"}
    if (not isinstance(requests, list) or not 1 <= len(requests) <= MAX_CI_WORKFLOWS
            or any(not isinstance(row, dict) or set(row) != fields
                   or not isinstance(row["request_id"], str)
                   or not re.fullmatch(r"[0-9a-f]{64}", row["request_id"])
                   or type(row["attempt"]) is not int or not 1 <= row["attempt"] <= MAX_CI_REQUEST_ATTEMPT
                   for row in requests)
            or len({row["request_id"] for row in requests}) != len(requests)):
        raise Denied("Invalid CI workflow attempt identity")
    validate_ci_request(sha, [row["workflow"] for row in requests])
    data = invoke({"op": op, "publication_id": publication_id,
                   "sha": sha, "workflows": requests},
                  cancel=cancel, before_invoke=before_invoke)
    if not isinstance(data, dict):
        raise Denied("CI driver must return a JSON object")
    outcomes = data.get("outcomes")
    if (set(data) != {"publication_id", "sha", "outcomes"}
            or data["publication_id"] != publication_id or data["sha"] != sha
            or not isinstance(outcomes, list) or len(outcomes) > len(requests)):
        raise Denied("Invalid CI workflow response")
    pending = {row["request_id"]: row for row in requests}
    results = {}
    for row in outcomes:
        if not isinstance(row, dict) or not isinstance(row.get("request_id"), str):
            raise Denied("Invalid CI workflow outcome")
        key = row["request_id"]
        expected = pending.pop(key, None)
        if (expected is None or type(row.get("attempt")) is not int
                or any(row.get(field) != expected[field] for field in fields)):
            raise Denied("Invalid or repeated CI workflow outcome identity")
        kind = row.get("outcome")
        common = fields | {"outcome"}
        result = {**expected, "outcome": kind}
        if kind == "run" and set(row) == common | {"run"}:
            result["run"], = validate_ci_runs([row["run"]], sha, [expected["workflow"]])
        elif (kind == "not_dispatched" and common | {"reason_code"} <= set(row)
              and set(row) <= common | {"reason_code", "diagnostic"}
              and isinstance(row["reason_code"], str)
              and row["reason_code"] in CI_NO_DISPATCH_REASONS):
            result["reason_code"] = row["reason_code"]
        elif not (kind == "unknown" and set(row) <= common | {"diagnostic"}):
            raise Denied("Invalid CI workflow outcome")
        diagnostic = _typed_ci_diagnostic(row, driver)
        if diagnostic is not None:
            result["diagnostic"] = diagnostic
        results[key] = result
    # A short but otherwise valid response retains its known outcomes. Missing
    # rows have exactly the same spend semantics as an explicit unknown.
    return [results.get(row["request_id"], {**row, "outcome": "unknown"}) for row in requests]


def validate_ci_request(sha, workflows) -> None:
    """Validate the exact commit and workflow set for a CI request."""
    if not isinstance(sha, str) or not _SHA.fullmatch(sha):
        raise Denied("Invalid published sha for a CI request")
    if (not isinstance(workflows, list) or not workflows
            or len(workflows) > MAX_CI_WORKFLOWS
            or any(not isinstance(name, str) or not name or len(name) > 128
                   or "\n" in name or "\x00" in name for name in workflows)
            or len(set(workflows)) != len(workflows)):
        raise Denied("Invalid CI workflow list")
    vcs_responses.validate_ci_utf8(*workflows)


def validate_ci_runs(runs, sha, workflows) -> list[dict]:
    """Validate and normalize the bounded provider run response."""
    if not isinstance(runs, list) or not runs or len(runs) > MAX_CI_WORKFLOWS:
        raise Denied("VCS adapter must return the requested runs")
    out = []
    for entry in runs:
        if (not isinstance(entry, dict)
                or set(entry) - {"workflow", "run_id", "head_sha", "url"}):
            raise Denied("Invalid CI run entry")
        workflow = entry.get("workflow")
        run = entry.get("run_id")
        head_sha = entry.get("head_sha")
        url = entry.get("url", "")
        if (not isinstance(workflow, str) or not workflow or len(workflow) > 128
                or "\n" in workflow or "\x00" in workflow):
            raise Denied("Invalid CI run workflow")
        if (not isinstance(run, str) or not run or len(run) > 128
                or "\n" in run or "\x00" in run):
            raise Denied("Invalid CI run identity")
        if not isinstance(head_sha, str) or not _SHA.fullmatch(head_sha):
            raise Denied("Invalid CI run head sha")
        if head_sha != sha:
            # The exact published commit is the whole point of the request.
            raise Denied("CI run is not bound to the requested published commit")
        if not isinstance(url, str) or len(url) > 4096:
            raise Denied("Invalid CI run URL")
        vcs_responses.validate_ci_utf8(workflow, run, url)
        out.append({"workflow": workflow, "run_id": run, "head_sha": head_sha, "url": url})
    reported = {entry["workflow"] for entry in out}
    if reported != set(workflows) or len(out) != len(workflows):
        # A request that came back short is not a fulfilled request: the
        # missing workflow would look like a run that never started.
        raise Denied("CI request response does not cover every requested workflow")
    return out
