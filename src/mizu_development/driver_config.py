"""Development driver sections and grants composed into the host configuration."""
import dataclasses

from mizu.errors import ConfigError
from . import completion, review_policy

_WRITABLE = ("sync", "vcs_publish")
_VISIBLE = ("vcs_retire", "vcs_dispose")
WORK_CAPABILITIES = frozenset({"work_items_read", "work_items_create", "work_items_transition",
                               "work_items_reopen", "work_order"})
PROMPT_SECTIONS = {"open_work_items": WORK_CAPABILITIES, "ready_work": WORK_CAPABILITIES,
                   "work_order": None, "ci": frozenset()}
CAPABILITIES = WORK_CAPABILITIES.union(_WRITABLE, _VISIBLE, {"review_verdict", "vcs_read", "vcs_request"})

# New development grants stay with the caller until classified for children.
CHILD_READS = frozenset({"work_items_read", "vcs_read"})
CHILD_ACTIONS = frozenset({"sync"})


def validate_capabilities(name, workspace, capabilities):
    review_policy.validate_capabilities(name, workspace, capabilities)
    for operation in _WRITABLE:
        if operation in capabilities and workspace != "write":
            raise ConfigError(f"{operation} requires a writable workspace")
    for operation in _VISIBLE:
        if operation in capabilities and workspace == "none":
            raise ConfigError(f"{operation} requires a visible workspace")


@dataclasses.dataclass(frozen=True, kw_only=True)
class RoleSettings:
    #: Policy for a bare wait with known role-actionable work.
    ready_work_bare_wait: str = "refuse"
    #: Allowed work-item wait kinds this role may register on
    #: ``work_items_transition`` (subset of the supported wait kinds).
    #: None (absent) allows every supported kind; an explicit list narrows
    #: both the listed tool schema and invocation admission. Unknown or
    #: empty lists fail at load.
    allowed_wait_kinds: tuple[str, ...] | None = None


ROLE_KEYS = frozenset(field.name for field in dataclasses.fields(RoleSettings))


def role_settings(name, role):
    from mizu.config import string, strings
    bare = string(role.get("ready_work_bare_wait", RoleSettings.ready_work_bare_wait),
                  f"roles.{name}.ready_work_bare_wait")
    if bare not in ("refuse", "allow"):
        raise ConfigError(f"roles.{name}.ready_work_bare_wait must be refuse or allow")
    kinds = None
    if "allowed_wait_kinds" in role:
        from .waits import KINDS
        path = f"roles.{name}.allowed_wait_kinds"
        kinds = strings(role["allowed_wait_kinds"], path)
        if not kinds or len(set(kinds)) != len(kinds) or any(kind not in KINDS for kind in kinds):
            raise ConfigError(f"{path} must contain one or more unique supported wait kinds")
    return RoleSettings(ready_work_bare_wait=bare, allowed_wait_kinds=kinds)


@dataclasses.dataclass(frozen=True)
class EvidenceBounds:
    name_processing_limit: int = 10000
    record_limit: int = 1000


def _bounds(data: dict, section: str) -> EvidenceBounds:
    from mizu.config import MAX_USAGE_POLICY_COUNT, keys, number
    raw = data.get(section, {})
    fields = dataclasses.fields(EvidenceBounds)
    keys(raw, {field.name for field in fields}, section)
    return EvidenceBounds(**{
        field.name: number(
            raw.get(field.name, field.default), f"{section}.{field.name}",
            1, MAX_USAGE_POLICY_COUNT)
        for field in fields
    })


@dataclasses.dataclass(frozen=True, kw_only=True)
class DriverSettings:
    vcs: dict
    vcs_declared: bool
    publication: review_policy.PublicationPolicy
    ci_requests: EvidenceBounds
    publication_evidence: EvidenceBounds
    completion_evidence: completion.CompletionEvidence = dataclasses.field(default_factory=completion.CompletionEvidence)
    work_tools: tuple[tuple[str, str, str], ...] = ()

    @property
    def poll_source(self):
        from .vcs_poll_policy import vcs_poll_enabled
        if vcs_poll_enabled(self):
            from . import vcs_poll
            return vcs_poll
        return None

    @property
    def workspace_projection(self):
        if self.vcs_declared:
            from . import vcs
            return vcs
        return None

    # Historical claims must remain verifiable even after a grant is removed.
    cursor_evidence = staticmethod(review_policy.cursor_evidence)

    def observation_queues(self):
        return (self.vcs["observation_queue"], self.vcs["ci_wake_queue"])


ROOT_KEYS = frozenset(field.name for field in dataclasses.fields(DriverSettings)) - {"vcs_declared"}


def wait_source(queues):
    # work_tools describes customizations, not whether the source exists.
    from .work_history import HISTORY_QUEUE
    if HISTORY_QUEUE in queues:
        from . import work_wait_results
        return work_wait_results
    return None


def parse(data, queues, roles, drivers):
    from . import vcs_settings, work_protocol
    return DriverSettings(
        vcs_declared="vcs" in data,
        vcs=vcs_settings.parse(data.get("vcs", {}), queues, roles, drivers),
        publication=review_policy.parse(data.get("publication", {}), roles),
        completion_evidence=(completion.parse(data["completion_evidence"], roles)
                             if "completion_evidence" in data else completion.CompletionEvidence()),
        work_tools=work_protocol.contracts(data, queues, roles),
        ci_requests=_bounds(data, "ci_requests"),
        publication_evidence=_bounds(data, "publication_evidence"))
