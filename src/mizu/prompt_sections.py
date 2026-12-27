"""Select optional opening projections, never tool authority or fixed deliveries.

Each default is a set of alternative grants, empty for explicit opt-in.
None includes the section by default even when its projection is empty.
"""
_SECTIONS = None


def _sections():
    """Section vocabulary, built lazily through deployment project configuration."""
    global _SECTIONS
    if _SECTIONS is None:
        from mizu_development import project_config

        _SECTIONS = {
            **project_config.prompt_sections(),
            "queues": frozenset({"queues"}),
            "check_jobs": None,
            "research": None,
            "acceptance": None,
            "report": None,
            "previous_state": None,
        }
    return _SECTIONS


def __getattr__(name):
    if name == "SECTIONS":
        return _sections()
    raise AttributeError(name)


def validate(name: str, value) -> tuple[tuple[str, ...], tuple[str, ...]]:
    """Return (include, exclude) for one role's ``context_sections`` table."""
    from .errors import ConfigError
    if not isinstance(value, dict) or set(value) - {"include", "exclude"}:
        raise ConfigError(f"roles.{name}.context_sections must be a table with include/exclude lists")
    lists = {}
    for key in ("include", "exclude"):
        items = value.get(key, [])
        if (not isinstance(items, list) or len(items) > len(_sections())
                or any(not isinstance(item, str) for item in items) or len(set(items)) != len(items)):
            raise ConfigError(f"roles.{name}.context_sections.{key} must be a list of unique section names")
        for item in items:
            if item not in _sections():
                raise ConfigError(f"roles.{name}.context_sections.{key}: unknown or fixed section '{item}'; "
                                  f"optional sections are {', '.join(sorted(_sections()))}")
        lists[key] = tuple(items)
    if set(lists["include"]) & set(lists["exclude"]):
        raise ConfigError(f"roles.{name}.context_sections lists a section in both include and exclude")
    return lists["include"], lists["exclude"]


def included(role) -> frozenset:
    """Optional sections this role's unit prompt carries."""
    caps = set(role.capabilities)
    names = {name for name, grants in _sections().items() if grants is None or grants & caps}
    return frozenset(names.union(role.context_include).difference(role.context_exclude))
