"""Published wait formats. Only subscriptions depend on live project settings."""
from types import MappingProxyType
from typing import NamedTuple

from mizu.errors import ConfigError, Denied
from mizu.fs import DIGEST


class Format(NamedTuple):
    setting: str
    default_enabled: bool
    baseline: str
    field: str


TABLE = MappingProxyType({
    "code_change": Format("published_content_change", True, "digest", "code_digest"),
    "snapshot_identity": Format("published_snapshot_identity_change", False, "snapshot_id", "id"),
})
ACTIONS = frozenset({"register", "reopen", "sole_writer_actionable"})
PROJECT_KEYS = frozenset(spec.setting for spec in TABLE.values())
TOOL_HELP = ", ".join(f"{kind} for {spec.field}"
                      for kind, spec in TABLE.items())


def validate(settings):
    for key in PROJECT_KEYS.intersection(settings):
        flags = settings[key]
        if (not isinstance(flags, dict) or flags.keys() != ACTIONS
                or not all(type(flag) is bool for flag in flags.values())):
            raise ConfigError(f"project.{key} requires exactly the booleans "
                              "register, reopen and sole_writer_actionable")


def apply_defaults(settings):
    for spec in TABLE.values():
        settings.setdefault(spec.setting, dict.fromkeys(ACTIONS, spec.default_enabled))


def subscribed(settings, kind, action):
    return settings.get(TABLE[kind].setting, {}).get(action) is True


def stored(wait):
    kind = wait["kind"]
    key = TABLE[kind].baseline
    baseline = wait.get(key)
    if (wait.keys() != {"kind", key} or not isinstance(baseline, str)
            or not DIGEST.fullmatch(baseline)):
        raise Denied(f"Invalid stored {kind.replace('_', '-')} wait")
    return wait


def snapshot_field(snapshot, key):
    value = snapshot.get(key) if isinstance(snapshot, dict) else None
    if not isinstance(value, str) or not DIGEST.fullmatch(value):
        raise ValueError(f"No published snapshot {key}")
    return value


def register(wait, *, settings, snapshots):
    """Capture the trusted head under the caller's lock only after acceptance."""
    kind = wait["kind"]
    spec = TABLE[kind]
    if wait.keys() != {"kind"}:
        raise Denied(f"A {kind} wait takes no fields")
    if not subscribed(settings, kind, "register"):
        label = spec.setting.replace('_', '-', 1).replace('_', ' ').capitalize()
        raise Denied(f"{label} registration is not subscribed")
    try:
        baseline = snapshot_field(snapshots.get(), spec.field)
    except (OSError, ValueError, TypeError, AttributeError):
        raise Denied(f"A {kind} wait needs a published snapshot baseline") from None
    return {"kind": kind, spec.baseline: baseline}


def proof(wait, snapshot):
    """Exact evidence for a validated wait, or None while pending."""
    kind = wait["kind"]
    return _proof(kind, wait[TABLE[kind].baseline], snapshot)


def _proof(kind, baseline, snapshot):
    if baseline == snapshot_field(snapshot, TABLE[kind].field):
        return None
    return {"kind": "due", "evidence": {"snapshot_id": snapshot_field(snapshot, "id"),
                                       "code_digest": snapshot_field(snapshot, "code_digest")}}


def replay(wait, snapshot, outcome, evidence):
    if proof(wait, snapshot) != {"kind": outcome, "evidence": evidence}:
        raise Denied(f"Wait resolution does not prove {wait['kind'].replace('_', ' ')}")


def witness(kind, baseline, snapshot, *, holder, writer_roles, settings):
    """None represents all nonmatching baselines for aggregate admission."""
    try:
        if _proof(kind, baseline, snapshot):
            return "due", "condition_met", None
    except ValueError:
        return "unknown", "snapshot_unavailable", None
    sole = (holder is not None and writer_roles == {holder}
            and subscribed(settings, kind, "sole_writer_actionable"))
    return "pending", "condition_pending", f"sole_writer_{kind}" if sole else None
