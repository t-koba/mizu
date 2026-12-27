"""Receipt-bound adapter reads, local listings and CI cost evidence."""
from __future__ import annotations

from mizu_development import ci_waits, vcs_reads, vcs_settings
from mizu import host_drivers
from mizu.tool_results import NativePage
from mizu_development import lineage
from mizu.errors import Denied, LimitExceeded
from mizu.fs import loads_finite, write_json
from mizu_development.publication import Publication
from mizu_development.ci_requests import CiRequests


# Keys the kernel owns in a vcs_read record. An external-untrusted driver
# observation must never set its own trust label, evidence pointer or result.
_RECORD_ENVELOPE_KEYS = frozenset({"op", "trust", "evidence_id", "evidence", "result"})


def read(context, args: dict) -> dict:
    if "check" in args and args["op"] != "log":
        raise Denied("check is only valid for log reads")
    if args["op"] == "publications":
        # Local evidence listing: no adapter, no network, no workspace.
        return _publications(context, args)
    if args["op"] == "ci_requests":
        # Local evidence listing: no adapter, no network, no workspace.
        return _ci_requests(context, args)
    if context.role.workspace == "none":
        raise Denied("This role has no workspace")
    if args["op"] == "ci_costs":
        return _ci_costs(context, args)
    if "offset" in args and args["op"] != "artifact":
        raise Denied("offset is only valid for CI costs or artifact byte pages")
    if "limit" in args and args["op"] not in {"artifact", "artifacts"}:
        raise Denied("limit is only valid for CI costs or artifact reads/listings")
    if "code_digest" in args:
        # The digest filter belongs to the local publications listing
        # only; an addressed read never accepts it.
        raise Denied("code_digest is only valid for the publications listing")
    params = {}
    publication = None
    if "publication_id" in args:
        if args["op"] != "status" or set(args) != {"op", "publication_id"}:
            raise Denied("publication_id status reads take no branch, sha, or other filters")
        publication = Publication.read_receipt(context.project.root, args["publication_id"])
        params["branch"] = publication["branch"]
        params["sha"] = publication["published_sha"]
        params["publication_id"] = publication["publication_id"]
    else:
        if "branch" in args:
            params["branch"] = args["branch"]
        if "sha" in args:
            params["sha"] = args["sha"]
    if "id" in args:
        params["id"] = args["id"]
    if "cursor" in args:
        params["cursor"] = args["cursor"]
    if "scope" in args:
        params["scope"] = args["scope"]
    if "base_sha" in args:
        params["base_sha"] = args["base_sha"]
    if "check" in args:
        params["check"] = args["check"]
    if "artifact" in args:
        params["artifact"] = args["artifact"]
    if args["op"] in {"artifact", "artifacts"}:
        params.update({key: args[key] for key in ("offset", "limit") if key in args})
    diagnose_waits = (publication is not None
                      and {"vcs_read", "work_items_read"} <= set(context.role.capabilities))
    try:
        # Keep the one adapter response for diagnostics, then restore the
        # ordinary exact-SHA checks view. No extra network observation.
        settings = vcs_settings.for_tool(context)
        data = vcs_reads.read_via(settings, args["op"], params, cancel=context.tools_cancelled,
                                  preserve_status_rows=diagnose_waits)
    except OSError as exc:
        raise Denied(f"VCS read is unavailable: {exc}") from exc
    if diagnose_waits:
        diagnostics = ci_waits.status_diagnostics(
            context.project.work_items, context.role.name, publication, data,
            policy=context.config.ci_requests)
        data = {**data, "checks": [row for row in data["checks"]
                                   if row["sha"] == publication["published_sha"]]}
        if diagnostics is not None:
            data["ci_waits"] = diagnostics
    if publication is not None:
        current = data.pop("lineage_observation")
        expected = settings["lineage_target"]
        data["lineage"] = lineage.status(publication, current, data.pop("lineage_reason"), expected)
        data["lineage"]["receipt"] = lineage.validate(publication.get("lineage"),
                                                      publication["published_sha"])
        data["lineage"]["observation"] = current
        observed = {
            "publication_id": publication["publication_id"],
            "source_commit": publication["source_commit"],
            "code_digest": publication["code_digest"],
            "branch": publication["branch"],
            "published_sha": publication["published_sha"],
            "approval": publication["approval"],
            "run": publication["run"],
        }
        if any(key in publication for key in ("projection_schema", "projection_algorithm",
                                              "projection_digest")):
            observed = {**observed,
                        "projection_schema": publication["projection_schema"],
                        "projection_algorithm": publication["projection_algorithm"],
                        "projection_digest": publication["projection_digest"]}
        data = {**data, "publication": observed}
    record = _record(context, args["op"], data, "external-untrusted", branch=params.get("branch"))
    if args["op"] == "artifact" and "offset" in params and "limit" in params:
        return NativePage(record)
    return record


def _record(context, op, result, trust, **scope):
    """Persist the host envelope before exposing any listing fields."""
    evidence_id, evidence = context._new_invocation_evidence("vcs-read")
    record = {"op": op, **scope, "trust": trust, "evidence_id": evidence_id,
              "evidence": evidence, "result": result}
    write_json(context.run_dir / evidence, record)
    if op in {"publications", "ci_requests", "ci_costs"}:
        return {**result, **record}
    return record


def _publications(context, args: dict) -> dict:
    # Local listing of the project's recorded publication receipts.
    # No provider is contacted: this reads the project's own durable
    # evidence, so no adapter call is made. Only the op, the exact
    # code_digest/branch/published_sha filters and a page cursor are accepted.
    allowed = {"op", "code_digest", "branch", "published_sha", "cursor"}
    if set(args) - allowed:
        raise Denied("publication listing takes only code_digest, branch, published_sha and cursor filters")
    # The page reports the match count, whether more matches follow it and
    # whether a scan bound stopped the search, so an absent receipt is
    # never confused with an omitted one. Follow next_cursor to page.
    listing = Publication.list_receipts(
        context.project.root, code_digest=args.get("code_digest"),
        branch=args.get("branch"), published_sha=args.get("published_sha"), limit=100,
        cursor=args.get("cursor"), policy=context.config.publication_evidence)
    return _record(context, "publications", listing, "recorded-local-untrusted",
                   branch=args.get("branch"))


def _ci_requests(context, args: dict) -> dict:
    # Local listing of the project's recorded CI requests, grouped by day.
    # No provider is contacted: this reads the project's own durable
    # evidence, so no adapter call is made. Only the op is accepted.
    if set(args) - {"op"}:
        raise Denied("CI request listing takes no filters")
    listing = CiRequests(context.project.root, context.config.ci_requests).daily(limit=100)
    return _record(context, "ci_requests", listing, "recorded-local-untrusted")


def _ci_costs(context, args: dict) -> dict:
    if set(args) - {"op", "limit", "offset"}:
        raise Denied("CI costs take only limit and offset")
    # Refuse before spending any provider calls for an unavailable report.
    host_drivers.resolve(context.config, "ci_costs")
    page = CiRequests(context.project.root, context.config.ci_requests).page(
        limit=args.get("limit", 8), offset=args.get("offset", 0))
    # The trusted caller resolves each status receipt; the driver receives
    # only those exact results, with a refused read marked unavailable.
    statuses = {}
    for request in page["items"]:
        publication = request["publication_id"]
        if request["state"] == "not_dispatched" or publication in statuses:
            continue
        try:
            statuses[publication] = read(context, {"op": "status", "publication_id": publication})
        except (Denied, LimitExceeded, OSError):
            statuses[publication] = None
    response = host_drivers.observe(context.config, context.project, "ci_costs",
                                    {"page": page, "statuses": statuses})
    observations = response.get("observations") if isinstance(response, dict) else None
    if (not isinstance(observations, list) or len(observations) != 1
            or type(observations[0]) is not dict
            or not isinstance(observations[0].get("detail"), str)):
        raise Denied("CI costs need one driver observation with a JSON detail")
    try:
        listing = loads_finite(observations[0]["detail"].encode("utf-8"))
    except (ValueError, TypeError, UnicodeError, RecursionError) as exc:
        raise Denied("CI cost observation detail is not valid JSON") from exc
    if not isinstance(listing, dict):
        raise Denied("CI cost observation detail must be an object")
    if _RECORD_ENVELOPE_KEYS.intersection(listing):
        raise Denied("CI cost observation detail carries a reserved envelope key")
    return _record(context, "ci_costs", listing, "external-untrusted")
