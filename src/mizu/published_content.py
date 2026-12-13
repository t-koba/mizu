"""Published-content subscription. Callers select and authenticate snapshots."""
from .errors import ConfigError, Denied
from .fs import DIGEST

SETTING = "published_content_change"
DEFAULT = {"register": True, "reopen": True, "sole_writer_actionable": True}
KIND = "code_change"


def validate(settings):
    flags = settings.get(SETTING, DEFAULT)
    if (not isinstance(flags, dict) or flags.keys() != DEFAULT.keys()
            or not all(type(flag) is bool for flag in flags.values())):
        raise ConfigError(f"project.{SETTING} requires exactly the booleans "
                          "register, reopen and sole_writer_actionable")


def subscribed(settings, action):
    return settings.get(SETTING, {}).get(action) is True


def stored(wait):
    """Validate the immutable request without rebasing or consulting policy."""
    baseline = wait.get("digest")
    if (wait.keys() != {"kind", "digest"} or wait["kind"] != KIND
            or not isinstance(baseline, str) or not DIGEST.fullmatch(baseline)):
        raise Denied("Invalid stored code-change wait")
    return wait


def snapshot_field(snapshot, key="code_digest"):
    value = snapshot.get(key) if isinstance(snapshot, dict) else None
    if not isinstance(value, str) or not DIGEST.fullmatch(value):
        raise ValueError(f"No published snapshot {key}")
    return value


def proof(wait, snapshot):
    """For a validated request, return exact proof or None if still pending."""
    code = snapshot_field(snapshot)
    if wait["digest"] == code:
        return None
    return {"kind": "due", "evidence": {"snapshot_id": snapshot_field(snapshot, "id"),
                                       "code_digest": code}}
