"""Development publication configuration and typed review contract."""
import dataclasses
import re
from typing import NamedTuple

from mizu.errors import ConfigError, Denied
from mizu.fs import ID, is_digest, loads_finite, safe_read
from mizu.wake_evidence import is_current_observed_cursor

#: Maximum bytes in the immutable run receipt.
RECORD_BYTES = 4096
RUN = re.compile(r"[0-9a-f]{32}\Z")
VERDICTS = ("approve", "changes_requested")


def check_verdict(verdict, reviewer, snapshot):
    if (not isinstance(verdict, str) or verdict not in VERDICTS or not is_digest(snapshot)
            or not isinstance(reviewer, str) or not ID.fullmatch(reviewer)):
        raise Denied("Invalid typed review verdict")


def check(review) -> dict:
    if (not isinstance(review, dict)
            or set(review) != {"verdict", "reviewed_snapshot", "role", "run"}
            or not isinstance(review["run"], str) or not RUN.fullmatch(review["run"])):
        raise Denied("Invalid typed review receipt")
    check_verdict(review["verdict"], review["role"], review["reviewed_snapshot"])
    return review


class CursorEvidence(NamedTuple):
    review: dict
    receipt: str

    @property
    def snapshots(self):
        return self.review["reviewed_snapshot"], self.receipt

    @property
    def run(self):
        return self.review["run"]

    def verify(self, project, code_digest):
        review, receipt_id = self
        receipt = project.snapshots.get(receipt_id)
        if (receipt.get("id") != receipt_id or receipt.get("review") != review
                or receipt.get("author") != review["role"] or receipt.get("parent") != review["reviewed_snapshot"]
                or receipt.get("run") != review["run"]
                or receipt.get("code_digest") != code_digest):
            raise Denied("Review does not bind this code digest")
        saved = loads_finite(safe_read(
            project.root, f"runs/{review['run']}/review.json", RECORD_BYTES))
        if saved != {"snapshot": receipt_id, "review": review}:
            raise Denied("Review run binding differs")
        return receipt, review, saved


def cursor_evidence(cursor: dict, holder: str) -> CursorEvidence | None:
    """Local retention roots only; authorization also needs the sealed records."""
    if "review" not in cursor and "review_receipt" not in cursor:
        return None
    review = check(cursor.get("review"))
    receipt = cursor.get("review_receipt")
    if (not is_current_observed_cursor(cursor) or not is_digest(receipt)
            or not is_digest(cursor.get("code_digest")) or review["role"] != holder
            or cursor.get("snapshot") != review["reviewed_snapshot"]
            or receipt == review["reviewed_snapshot"]):
        raise Denied("Invalid review cursor references")
    return CursorEvidence(review, receipt)


def eligible(workspace, capabilities) -> bool:
    return (workspace == "read" and "finish" in capabilities
            and "delegate" not in capabilities and "vcs_publish" not in capabilities)


def validate_capabilities(name, workspace, capabilities):
    if "review_verdict" not in capabilities:
        return
    if not eligible(workspace, capabilities):
        raise ConfigError(
            f"Role {name}: review_verdict requires an independent read-only role "
            "with finish and without delegate or vcs_publish")


@dataclasses.dataclass(frozen=True)
class PublicationPolicy:
    source_commit_timeout_seconds: int = 5
    reviewers: tuple[str, ...] = ()
    required_approvals: int = 0


def parse(raw: dict, roles: dict) -> PublicationPolicy:
    from mizu.config import TOML_INTEGER_MAX, keys, number, strings

    keys(raw, {"source_commit_timeout_seconds", "reviewers",
               "required_approvals"}, "publication")
    reviewers = strings(raw.get("reviewers", []), "publication.reviewers")
    if any(not name for name in reviewers) or len(set(reviewers)) != len(reviewers):
        raise ConfigError("publication.reviewers must contain nonempty, distinct role names")
    required = raw.get("required_approvals", 0)
    if type(required) is not int:
        raise ConfigError("publication.required_approvals must be an integer")
    if not reviewers and required != 0:
        raise ConfigError("publication.required_approvals requires publication.reviewers")
    if reviewers and not 1 <= required <= len(reviewers):
        raise ConfigError("publication.required_approvals must be between 1 and the number of reviewers")
    for name in reviewers:
        role = roles.get(name)
        if role is None or "review_verdict" not in role.capabilities:
            raise ConfigError("publication.reviewers must name existing roles granted review_verdict")
    return PublicationPolicy(source_commit_timeout_seconds=number(
        raw.get("source_commit_timeout_seconds", PublicationPolicy.source_commit_timeout_seconds),
        "publication.source_commit_timeout_seconds", 1, TOML_INTEGER_MAX),
        reviewers=reviewers, required_approvals=required)
