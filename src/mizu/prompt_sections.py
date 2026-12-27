"""Select optional opening projections, never tool authority or fixed deliveries.

Each default is a set of alternative grants, empty for explicit opt-in.
None includes the section by default even when its projection is empty.
"""
_HOST_SECTIONS = {
    "queues": frozenset({"queues"}),
    "check_jobs": None,
    "research": None,
    "acceptance": None,
    "report": None,
    "previous_state": None,
}


def sections(deployment=None):
    """Section vocabulary: deployment sections plus the host-owned ones."""
    declared = deployment.prompt_sections() if deployment is not None else {}
    return {**declared, **_HOST_SECTIONS}


def validate(name: str, value, deployment=None) -> tuple[tuple[str, ...], tuple[str, ...]]:
    """Return (include, exclude) for one role's ``context_sections`` table."""
    from .errors import ConfigError
    vocabulary = sections(deployment)
    if not isinstance(value, dict) or set(value) - {"include", "exclude"}:
        raise ConfigError(f"roles.{name}.context_sections must be a table with include/exclude lists")
    lists = {}
    for key in ("include", "exclude"):
        items = value.get(key, [])
        if (not isinstance(items, list) or len(items) > len(vocabulary)
                or any(not isinstance(item, str) for item in items) or len(set(items)) != len(items)):
            raise ConfigError(f"roles.{name}.context_sections.{key} must be a list of unique section names")
        for item in items:
            if item not in vocabulary:
                raise ConfigError(f"roles.{name}.context_sections.{key}: unknown or fixed section '{item}'; "
                                  f"optional sections are {', '.join(sorted(vocabulary))}")
        lists[key] = tuple(items)
    if set(lists["include"]) & set(lists["exclude"]):
        raise ConfigError(f"roles.{name}.context_sections lists a section in both include and exclude")
    return lists["include"], lists["exclude"]


def included(role, deployment=None) -> frozenset:
    """Optional sections this role's unit prompt carries.

    Without a deployment only the host-owned sections are known; callers
    that test deployment sections must pass the loaded deployment."""
    caps = set(role.capabilities)
    names = {name for name, grants in sections(deployment).items() if grants is None or grants & caps}
    return frozenset(names.union(role.context_include).difference(role.context_exclude))
