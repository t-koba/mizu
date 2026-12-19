"""Queries over declared typed relations, evaluated within explicit bounds.

A schema names each relation and its typed fields. A query is plain data in a
fixed grammar: field comparisons, boolean combinations and nested existence
checks that join rows on equal field values. Evaluation is pure over the rows
supplied by the caller. For plain sequences, a caller-supplied visibility
function selects rows and fields before comparisons and ordering. A keyset
source is instead a trusted, immutable authorized view indexed by the query's
complete order, ending in its visible unique key; the evaluator verifies every
order field before applying predicates or shaping output. Caller-named
ordering requires visible fields; automatic tiebreakers use only fields present
in a row's visible view and skip the rest.

``max_rows`` is an internal mechanism limit on authorized rows examined per
call, including rows examined by nested checks; a row denied by ``visible``
consumes none of it. The bound limits work, not caller-visible data. Plain
relation sequences are bounded candidates supplied by the caller and must fit
the row bound for a complete sort. Keyset evaluation resumes by key without
rescanning the prefix and returns ``pending`` when the work bound leaves root
candidates unexamined. Joined relations on that path require trusted lookup
indexes. With ``count=True``, keyset cursors carry the running number of
matching roots and expose the exact total only when the source is exhausted.
Each call emits at most ``max_bytes`` of serialized rows. Keyset results use
``next=None`` when done;
while ``pending`` is true they carry a JSON-safe cursor and ``more=None`` (an
empty page may still be pending). The cursor binds the normalized query and
schema, visibility identity, all used source revisions and both call limits.
Replaying it on the same immutable views returns the same page; a changed
binding is refused.

A regex pattern is compiled to a linear-time grammar: at most one repetition,
anchored at the start and unconditional. Python's backtracking engine can
otherwise spend unbounded CPU on a single field independently of these bounds,
so field length is never refused; the pattern grammar carries the cost bound.
"""
from __future__ import annotations

import dataclasses
import datetime as dt
import hashlib
import json
import re
from types import MappingProxyType
from typing import Any, Callable, Iterator, Mapping, Protocol, Sequence, runtime_checkable

from ..errors import Denied, LimitExceeded
from ..strings import CONTROL

#: Mechanism bounds; none is an operator setting.
MAX_NAME_CHARS = 64
MAX_RELATIONS = 64
MAX_FIELDS = 128
MAX_VALUE_CHARS = 65536
MAX_ROW_BYTES = 256 * 1024
MAX_IN_VALUES = 64
MAX_ARGS = 32
MAX_ON = 32
MAX_DEPTH = 8
MAX_PATTERN_CHARS = 128
MAX_QUANTIFIERS = 1
MAX_ORDER = 8
# A keyed source may add its unique key as one automatic tie slot.
MAX_KEYSET_ORDER = MAX_ORDER + 1
# Deterministic prefix when a keyless relation has neither seq nor id.
MAX_FALLBACK_TIE = 4
MAX_SELECT = 64
MAX_LIMIT = 4096
MAX_CALL_BYTES = 64 * 1024 * 1024
DEFAULT_LIMIT = 256
INTEGER_LIMIT = (1 << 63) - 1

_TYPES = frozenset({"str", "text", "int", "bool", "datetime"})
_COMPARISONS = frozenset({"eq", "lt", "le", "gt", "ge"})
_BOOLEANS = frozenset({"and", "or"})
_JOINS = frozenset({"exists", "not_exists"})
_QUERY_KEYS = frozenset({"relation", "where", "select", "order", "limit", "count"})
_IDENT = re.compile(r"[A-Za-z_][A-Za-z0-9_]*\Z")
_QUALIFIED_FIELD = re.compile(r"[A-Za-z_][A-Za-z0-9_]*\.[a-z][a-z0-9_-]*\Z")
_BACKREF = re.compile(r"\\[1-9]")


def _identifier(value: Any, where: str) -> str:
    if (not isinstance(value, str) or not value or len(value) > MAX_NAME_CHARS
            or _IDENT.fullmatch(value) is None):
        raise Denied(f"{where} must be a bounded identifier")
    return value


def _field_name(value: Any, where: str) -> str:
    if (isinstance(value, str) and len(value) <= MAX_NAME_CHARS + 4
            and _QUALIFIED_FIELD.fullmatch(value)):
        return value
    return _identifier(value, where)


def _text(value: Any, where: str, maximum: int = MAX_VALUE_CHARS) -> str:
    if (not isinstance(value, str) or len(value) > maximum
            or CONTROL.search(value)):
        raise Denied(f"{where} must be a single-line string of at most {maximum} characters")
    return value


def _check_value(value: Any, type_name: str, where: str,
                 *, max_chars: int = MAX_VALUE_CHARS) -> None:
    if type_name == "str":
        _text(value, where)
    elif type_name == "text":
        if not isinstance(value, str) or len(value) > max_chars:
            raise Denied(f"{where} must be a string of at most {max_chars} characters")
    elif type_name == "int":
        if type(value) is not int or not -INTEGER_LIMIT <= value <= INTEGER_LIMIT:
            raise Denied(f"{where} must be a bounded integer")
    elif type_name == "bool":
        if type(value) is not bool:
            raise Denied(f"{where} must be a boolean")
    else:
        if not isinstance(value, dt.datetime):
            raise Denied(f"{where} must be a datetime")
        try:
            aware = value.utcoffset() is not None
        except Exception:
            aware = False
        if not aware:
            raise Denied(f"{where} must be a timezone-aware datetime")


def _literal(value: Any, type_name: str, where: str) -> Any:
    """Coerce a JSON-like scalar to the declared field type, or refuse it."""
    if type_name == "datetime" and isinstance(value, str):
        raw = _text(value, where)
        try:
            value = dt.datetime.fromisoformat(raw)
        except ValueError as exc:
            raise Denied(f"{where} is not a datetime literal") from exc
    _check_value(value, type_name, where)
    return value


def _dump(value: Any) -> str:
    if isinstance(value, dt.datetime):
        return value.astimezone(dt.timezone.utc).isoformat()
    raise Denied("Value has no bounded serialization")


def _serialize(row: Mapping[str, Any]) -> bytes:
    try:
        return json.dumps(row, ensure_ascii=False, sort_keys=True,
                          separators=(",", ":"), allow_nan=False,
                          default=_dump).encode("utf-8")
    except (TypeError, ValueError, UnicodeError, RecursionError) as exc:
        raise Denied("Row cannot be serialized") from exc


@dataclasses.dataclass(frozen=True)
class Relation:
    """Typed fields, an optional non-null unique key, and a stored row byte bound.

    A nullable value matches an explicit ``eq``/``in`` null literal; ranges,
    regex and join equality do not match null. Null sorts first ascending.
    ``text`` accepts multiline stored strings within the row byte bound.
    ``select_only`` declares opaque objects (or null) omitted from the default
    projection and unavailable to predicates, ordering and joins.
    """
    name: str
    fields: Mapping[str, str]
    key: str | None = None
    nullable: frozenset[str] = frozenset()
    row_bytes: int = MAX_ROW_BYTES
    select_only: frozenset[str] = frozenset()

    def __post_init__(self) -> None:
        _identifier(self.name, "relation name")
        if not isinstance(self.fields, Mapping) or not 0 < len(self.fields) <= MAX_FIELDS:
            raise Denied("Relation fields must be a bounded table")
        for field, type_name in self.fields.items():
            _field_name(field, "field name")
            if not isinstance(type_name, str) or type_name not in _TYPES:
                raise Denied(f"Field {field!r} has an unknown type")
        select_only = frozenset(self.select_only)
        if len(select_only) > MAX_SELECT or select_only & self.fields.keys():
            raise Denied("Selection-only fields must be bounded and distinct from scalar fields")
        for field in select_only:
            _field_name(field, "selection-only field")
        nullable = frozenset(self.nullable)
        if nullable - self.fields.keys() or self.key in nullable:
            raise Denied("Nullable fields must be declared non-key fields")
        if type(self.row_bytes) is not int or not 1 <= self.row_bytes <= MAX_CALL_BYTES:
            raise Denied("Relation row byte bound is invalid")
        if self.key is not None:
            _field_name(self.key, "key field")
            if self.key not in self.fields:
                raise Denied("Key field is not declared")
        object.__setattr__(self, "nullable", nullable)
        object.__setattr__(self, "fields", MappingProxyType(dict(self.fields)))
        object.__setattr__(self, "select_only", select_only)


def _schemas(schemas: Any) -> Mapping[str, Relation]:
    if not isinstance(schemas, Mapping) or not 0 < len(schemas) <= MAX_RELATIONS:
        raise Denied("Schemas must be a bounded table")
    for name, relation in schemas.items():
        _identifier(name, "schema name")
        if not isinstance(relation, Relation) or relation.name != name:
            raise Denied(f"Schema {name!r} is not a matching declaration")
    return schemas


def _row(raw: Any, relation: Relation, where: str, *, subset: bool = False) -> dict:
    if not isinstance(raw, dict):
        raise Denied(f"{where} must be a table")
    declared = relation.fields.keys() | relation.select_only
    keys = set(raw)
    valid = keys <= declared if subset else keys == declared
    if not valid:
        raise Denied(f"{where} fields do not match the declaration")
    for field, value in raw.items():
        if field in relation.select_only:
            if value is not None and not isinstance(value, dict):
                raise Denied(f"{where}.{field} must be an object or null")
        elif value is not None or field not in relation.nullable:
            _check_value(value, relation.fields[field], f"{where}.{field}",
                         max_chars=relation.row_bytes)
    if len(_serialize(raw)) > relation.row_bytes:
        raise Denied(f"{where} exceeds its byte bound")
    return raw


def _visible_field(row: Mapping[str, Any], field: str) -> Any:
    if field not in row:
        raise Denied(f"Field {field!r} is not visible")
    return row[field]


def _project(row: dict, select: tuple[str, ...], relation: Relation) -> dict:
    if select:
        return {field: _visible_field(row, field) for field in select}
    if relation.select_only:
        return {field: value for field, value in row.items() if field not in relation.select_only}
    return dict(row)


@runtime_checkable
class KeysetSource(Protocol):
    """Trusted immutable authorized view with an index on its complete order.

    ``relation`` and ``key`` identify the declared relation and its unique key;
    ``order`` is the full ascending/descending index key, including that unique
    key as a tie-breaker. It may have one slot beyond the caller's explicit
    order bound. ``revision`` identifies an immutable data/authorization
    view and changes if either changes; ``visibility_id`` identifies the caller's
    granted view. ``iter_after(key)`` lazily seeks strictly after a tuple of
    typed order values and yields authorized rows in that order; ``has_after``
    checks whether any remain without scanning them. Both methods are repeatable
    and read-only for one revision. The source owns index creation, persistence
    and record lifetime; the evaluator checks each row and each visible key.
    Dropping the cursor cancels paging; resuming against another revision or
    view is refused.
    """

    relation: str
    key: str
    order: tuple[tuple[str, bool], ...]
    revision: str
    visibility_id: str

    def iter_after(self, key: Any | None) -> Iterator[dict]: ...

    def has_after(self, key: Any | None) -> bool: ...


_JoinPairs = tuple[tuple[str, str], ...]


@runtime_checkable
class LookupSource(Protocol):
    """Trusted index for a non-root relation in the same authorized view.

    ``revision`` and ``visibility_id`` are nonempty single-line strings of at
    most 256 characters. As with a keyset source, the revision must change
    when data or authorization changes. ``lookup`` is read-only and repeatable
    for one revision. It seeks by ``pairs`` (outer field, peer field) and the
    visible, read-only outer row and yields declared rows lazily, without
    scanning the relation. ``predicate`` is a compiled scalar expression, or
    None if absent or if it contains a join. The index may omit rows only when
    it can prove from visible values that they cannot match. The evaluator
    rechecks schema, visibility and matches and refuses unauthorized results.
    A probe that cannot finish within the shared row budget fails rather than
    returning a partial existence result.
    """

    relation: str
    revision: str
    visibility_id: str

    def lookup(self, pairs: _JoinPairs, outer: Mapping[str, Any],
               predicate: tuple | None) -> Iterator[dict]: ...


_RelationInput = Sequence[dict] | KeysetSource | LookupSource
_PeerReader = Callable[[str, _JoinPairs, dict, tuple | None], Iterator[dict]]


class _RowBudgetExceeded(LimitExceeded):
    """Internal signal separating shared row exhaustion from source failures."""


class _Budget:
    """Per-call count of authorized rows examined, including nested relations."""
    __slots__ = ("max_rows", "examined")

    def __init__(self, max_rows: int):
        self.max_rows = max_rows
        self.examined = 0

    def take(self) -> None:
        if self.examined >= self.max_rows:
            raise _RowBudgetExceeded(
                f"Query exceeded the bound of {self.max_rows} examined rows")
        self.examined += 1


def _authorized(raw: Any, name: str, relation: Relation,
                visible: Callable[[str, dict], dict | None], budget: _Budget) -> dict | None:
    _row(raw, relation, "declared row")
    try:
        view = visible(name, raw)
    except Exception as exc:
        raise Denied("Visibility check failed") from exc
    if view is None:
        return None
    # A visibility callable that returns the row unchanged (the queue path
    # does) has nothing left to validate: the full check above already
    # enforced exactly the declared fields.
    checked = raw if view is raw else _row(view, relation, "visible row", subset=True)
    budget.take()
    return checked


def _pattern(raw: Any) -> re.Pattern[str]:
    """Compile a linear-time pattern: no groups, backrefs or nested repeats.

    Python's ``re`` is a backtracking engine, so the grammar alone must bound
    match cost independently of field length. A repetition must be the pattern's
    only one and it must be anchored and unconditional: a second quantifier
    partitions the same input (``x*x*y$`` is cubic), an unanchored quantifier
    retries at every start position (``x*y$`` is quadratic), and alternation
    could hide an unanchored quantified branch. Plain alternation and literal
    patterns remain allowed. Under these rules ``re.search`` is one linear scan.
    """
    pattern = _text(raw, "regex pattern", MAX_PATTERN_CHARS)
    if "(" in pattern or ")" in pattern or _BACKREF.search(pattern):
        raise Denied("Regex pattern uses a refused construct")
    # Count quantifier tokens: each of `*`, `+`, `?`, and each `{...}` repeat
    # is one. A bounded repeat stays linear because its count cannot grow with
    # the field, so it remains available under the same one-token budget.
    quantifiers = (sum(pattern.count(char) for char in "*+?")
                   + pattern.count("{"))
    if quantifiers > MAX_QUANTIFIERS:
        raise Denied("Regex pattern has too many repetitions")
    if quantifiers and (not pattern.startswith("^") or "|" in pattern):
        raise Denied("Regex repetition must be anchored and unconditional")
    try:
        return re.compile(pattern)
    except re.error as exc:
        raise Denied("Regex pattern is invalid") from exc


def _predicate_literal(value: Any, relation: Relation, field: str, where: str) -> Any:
    return (None if value is None and field in relation.nullable
            else _literal(value, relation.fields[field], where))


def _joined_relations(node: tuple | None) -> Iterator[str]:
    if node is None:
        return
    if node[0] in _JOINS:
        yield node[1]
        yield from _joined_relations(node[3])
    elif node[0] in _BOOLEANS:
        for child in node[1]:
            yield from _joined_relations(child)
    elif node[0] == "not":
        yield from _joined_relations(node[1])


def _compile(expr: Any, schemas: Mapping[str, Relation], name: str, depth: int) -> tuple:
    if depth >= MAX_DEPTH:
        raise Denied("Expression nesting exceeds the bound")
    if not isinstance(expr, dict):
        raise Denied("Expression must be a table")
    op = expr.get("op")
    if not isinstance(op, str):
        raise Denied("Expression has no operation")
    relation = schemas[name]
    if op in _COMPARISONS:
        if set(expr) != {"op", "field", "value"}:
            raise Denied(f"Operation {op!r} has unexpected keys")
        field = _field_name(expr["field"], "predicate field")
        if field not in relation.fields:
            raise Denied(f"Field {field!r} is not declared")
        value = (_predicate_literal(expr["value"], relation, field, "eq value") if op == "eq"
                 else _literal(expr["value"], relation.fields[field], f"{op} value"))
        return (op, field, value)
    if op == "between":
        if set(expr) != {"op", "field", "low", "high"}:
            raise Denied("between has unexpected keys")
        field = _field_name(expr["field"], "predicate field")
        if field not in relation.fields:
            raise Denied(f"Field {field!r} is not declared")
        kind = relation.fields[field]
        low = _literal(expr["low"], kind, "between low")
        high = _literal(expr["high"], kind, "between high")
        if high < low:
            raise Denied("between range is empty")
        return (op, field, low, high)
    if op == "in":
        if set(expr) != {"op", "field", "values"}:
            raise Denied("in has unexpected keys")
        field = _field_name(expr["field"], "predicate field")
        if field not in relation.fields:
            raise Denied(f"Field {field!r} is not declared")
        values = expr["values"]
        if not isinstance(values, list) or not 1 <= len(values) <= MAX_IN_VALUES:
            raise Denied(f"in values must be a list of at most {MAX_IN_VALUES} items")
        return (op, field, frozenset(_predicate_literal(item, relation, field, "in value")
                                     for item in values))
    if op == "regex":
        if set(expr) != {"op", "field", "pattern"}:
            raise Denied("regex has unexpected keys")
        field = _field_name(expr["field"], "predicate field")
        if relation.fields.get(field) not in ("str", "text"):
            raise Denied("regex requires a declared string field")
        return (op, field, _pattern(expr["pattern"]))
    if op in _BOOLEANS:
        if set(expr) != {"op", "args"}:
            raise Denied(f"Operation {op!r} has unexpected keys")
        args = expr["args"]
        if not isinstance(args, list) or not 1 <= len(args) <= MAX_ARGS:
            raise Denied(f"{op} args must be a list of at most {MAX_ARGS} items")
        return (op, tuple(_compile(item, schemas, name, depth + 1) for item in args))
    if op == "not":
        if set(expr) != {"op", "arg"}:
            raise Denied("not has unexpected keys")
        return (op, _compile(expr["arg"], schemas, name, depth + 1))
    if op in _JOINS:
        allowed = {"op", "relation", "on"} | ({"where"} if "where" in expr else set())
        if set(expr) != allowed:
            raise Denied(f"Operation {op!r} has unexpected keys")
        other = _identifier(expr["relation"], "joined relation")
        if other not in schemas:
            raise Denied(f"Relation {other!r} is not declared")
        on = expr["on"]
        if not isinstance(on, Mapping) or not 1 <= len(on) <= MAX_ON:
            raise Denied(f"{op} on must be a table of at most {MAX_ON} equalities")
        pairs = []
        for left, right in on.items():
            left = _field_name(left, "left join field")
            right = _field_name(right, "right join field")
            if left not in relation.fields or right not in schemas[other].fields:
                raise Denied("Join names an undeclared field")
            pairs.append((left, right))
        nested = (_compile(expr["where"], schemas, other, depth + 1)
                  if "where" in expr else None)
        scalar = nested if next(_joined_relations(nested), None) is None else None
        return (op, other, tuple(pairs), nested, scalar)
    raise Denied(f"Unknown operation {op!r}")


def _compile_query(query: Any, schemas: Mapping[str, Relation]) -> dict:
    if not isinstance(query, dict) or set(query) - _QUERY_KEYS or "relation" not in query:
        raise Denied("Query has unexpected or missing keys")
    name = _identifier(query["relation"], "query relation")
    if name not in schemas:
        raise Denied(f"Relation {name!r} is not declared")
    relation = schemas[name]
    where = _compile(query["where"], schemas, name, 1) if "where" in query else None
    select: list[str] = []
    if "select" in query:
        raw = query["select"]
        if not isinstance(raw, list) or not 1 <= len(raw) <= MAX_SELECT:
            raise Denied(f"select must be a list of at most {MAX_SELECT} fields")
        for item in raw:
            field = _field_name(item, "select field")
            if (field not in relation.fields and field not in relation.select_only) or field in select:
                raise Denied("select names an undeclared or repeated field")
            select.append(field)
    order: list[tuple[str, bool]] = []
    seen: set[str] = set()
    if "order" in query:
        raw = query["order"]
        if not isinstance(raw, list) or not 1 <= len(raw) <= MAX_ORDER:
            raise Denied(f"order must be a list of at most {MAX_ORDER} fields")
        for item in raw:
            if not isinstance(item, dict) or set(item) != {"field", "desc"}:
                raise Denied("order items name a field and a direction")
            field = _field_name(item["field"], "order field")
            if field not in relation.fields or field in seen or type(item["desc"]) is not bool:
                raise Denied("order names an undeclared or repeated field")
            seen.add(field)
            order.append((field, item["desc"]))
    limit = query.get("limit", DEFAULT_LIMIT)
    if type(limit) is not int or not 1 <= limit <= MAX_LIMIT:
        raise Denied("limit must be a positive bounded integer")
    count = query.get("count", False)
    if type(count) is not bool:
        raise Denied("count must be a boolean")
    tie: list[str] = []
    if relation.key is not None:
        # The caller's order limit does not consume the one key slot needed to
        # make every keyed relation's order total.
        if relation.key not in seen:
            tie.append(relation.key)
    else:
        candidates = [field for field in ("seq", "id") if field in relation.fields]
        if not candidates:
            candidates = sorted(relation.fields)[:MAX_FALLBACK_TIE]
        for field in candidates:
            if field in seen:
                continue
            # Keyless automatic fields and the stable position share the bound.
            if len(order) + len(tie) + 1 >= MAX_ORDER:
                break
            tie.append(field)
            seen.add(field)
    return {"relation": name, "where": where, "select": tuple(select),
            "order": tuple(order), "tie": tuple(tie),
            "limit": limit, "count": count}


def _sort_value(value: Any, field: str, relation: Relation) -> tuple:
    if value is None:
        return (False,)
    if relation.fields[field] == "datetime":
        value = value.astimezone(dt.timezone.utc).isoformat()
    return (True, value)


def _tie_slot(row: Mapping[str, Any], field: str, relation: Relation) -> tuple[int, Any]:
    """A comparable slot for an automatic tie field, using only visible values."""
    if field not in row:
        return (0, "")
    return (1, _sort_value(row[field], field, relation))


def _relation_input(relations: Mapping[str, _RelationInput], name: str) -> _RelationInput | None:
    try:
        return relations.get(name)
    except Exception as exc:
        raise Denied("Relation table is unreadable") from exc


def _rows(relations: Mapping[str, _RelationInput], name: str) -> Sequence[dict]:
    rows = _relation_input(relations, name)
    if not isinstance(rows, Sequence) or isinstance(rows, (str, bytes, bytearray)):
        raise Denied(f"Relation {name!r} has no row sequence")
    return rows


def _source_token(value: Any, where: str) -> str:
    token = _text(value, where, 256)
    if not token:
        raise Denied(f"{where} must not be empty")
    return token


def _lookup_sources(
    relations: Mapping[str, _RelationInput], plan: dict, visibility_id: str,
) -> tuple[dict[str, LookupSource], dict[str, tuple[str, str]]]:
    sources = {}
    views = {}
    for name in dict.fromkeys(_joined_relations(plan["where"])):
        source = _relation_input(relations, name)
        try:
            if (name == plan["relation"] or not isinstance(source, LookupSource)
                    or not callable(source.lookup)):
                raise Denied(f"Joined relation {name!r} requires a non-root lookup source")
            revision = _source_token(source.revision, "lookup source revision")
            visibility = _source_token(source.visibility_id, "lookup source visibility")
            relation = _identifier(source.relation, "lookup source relation")
            if relation != name or visibility != visibility_id:
                raise Denied(f"Lookup source for {name!r} does not match its relation or visibility view")
        except Denied:
            raise
        except Exception as exc:
            raise Denied(f"Lookup source metadata for {name!r} is unreadable") from exc
        sources[name] = source
        views[name] = (revision, visibility)
    return sources, views


def _peer_reader(relations: Mapping[str, _RelationInput], schemas: Mapping[str, Relation],
                 visible: Callable[[str, dict], dict | None], budget: _Budget,
                 lookups: Mapping[str, LookupSource] | None = None) -> _PeerReader:
    def peers(name: str, pairs: _JoinPairs, row: dict, scalar: tuple | None) -> Iterator[dict]:
        if any(_visible_field(row, left) is None for left, _ in pairs):
            return
        if lookups is None:
            candidates = _rows(relations, name)
        else:
            candidates = lookups[name].lookup(pairs, MappingProxyType(row), scalar)
        for raw in candidates:
            peer = _authorized(raw, name, schemas[name], visible, budget)
            if peer is not None:
                yield peer
            elif lookups is not None:
                raise Denied("Lookup source contains an unauthorized row")

    return peers


def _keyset_binding(query: dict, schemas: Mapping[str, Relation],
                    max_rows: int, max_bytes: int, visibility_id: str,
                    lookup_views: Mapping[str, tuple[str, str]]) -> str:
    declared = {name: {"fields": dict(schema.fields), "key": schema.key,
                       "nullable": sorted(schema.nullable), "row_bytes": schema.row_bytes,
                       **({"select_only": sorted(schema.select_only)} if schema.select_only else {})}
                for name, schema in schemas.items()}
    payload = {"query": query, "schemas": declared, "max_rows": max_rows,
               "max_bytes": max_bytes, "visibility_id": visibility_id}
    if lookup_views:
        payload["lookups"] = lookup_views
    try:
        raw = json.dumps(payload, ensure_ascii=False, sort_keys=True,
                         separators=(",", ":"), allow_nan=False, default=_dump).encode("utf-8")
    except (TypeError, ValueError, UnicodeError, RecursionError) as exc:
        raise Denied("Query continuation cannot be bound") from exc
    return hashlib.sha256(raw).hexdigest()


def _source_has_after(source: KeysetSource, key: Any | None) -> bool:
    try:
        pending = source.has_after(key)
    except Denied:
        raise
    except Exception as exc:
        raise Denied("Ordered query source continuation is unreadable") from exc
    if type(pending) is not bool:
        raise Denied("Ordered query source returned an invalid continuation state")
    return pending


def _cursor_scalar(value: Any) -> Any:
    if isinstance(value, dt.datetime):
        return value.astimezone(dt.timezone.utc).isoformat()
    return value


def _effective_order(plan: dict, relation: Relation) -> tuple[tuple[str, bool], ...]:
    order = list(plan["order"])
    if relation.key is not None and relation.key not in {field for field, _ in order}:
        order.append((relation.key, False))
    return tuple(order)


def _ordered_after(current: tuple, previous: tuple,
                   order: tuple[tuple[str, bool], ...], relation: Relation) -> bool:
    for (field, desc), value, before in zip(order, current, previous, strict=True):
        value = _sort_value(value, field, relation)
        before = _sort_value(before, field, relation)
        if value != before:
            return value < before if desc else value > before
    return False


def _evaluate_keyset(source: KeysetSource, relation: Relation, plan: dict,
                     schemas: Mapping[str, Relation], relations: Mapping[str, _RelationInput],
                     query: dict, *, visible: Callable[[str, dict], dict | None],
                     visibility_id: str | None, max_rows: int, max_bytes: int,
                     cursor: Any, track_source_count: bool) -> dict:
    """Evaluate predicates over a source-owned total-order index.

    This path deliberately does not claim exact ``more`` or ``count`` before
    exhausting its candidates: while work remains, ``pending`` is true and
    ``more`` is unknown. Empty pending pages are valid for sparse predicates.
    ``track_source_count`` carries the number of consumed root rows in the
    cursor, independent of filters, for incremental source integrity checks.
    """
    try:
        source_relation, source_key = source.relation, source.key
        source_order = tuple(source.order)
        revision = _source_token(source.revision, "ordered source revision")
        source_visibility = _source_token(source.visibility_id, "ordered source visibility")
    except Denied:
        raise
    except Exception as exc:
        raise Denied("Ordered query source metadata is unreadable") from exc
    if source_relation != relation.name or relation.key is None or source_key != relation.key:
        raise Denied("Ordered query source does not match its declared unique key")
    if (len(source_order) > MAX_KEYSET_ORDER
            or any(not isinstance(item, (tuple, list)) or len(item) != 2
                   for item in source_order)):
        raise Denied("Ordered query source has an invalid index order")
    source_order = tuple(tuple(item) for item in source_order)
    fields = tuple(field for field, _ in source_order)
    if (any(not isinstance(field, str) or field not in relation.fields for field in fields)
            or any(type(desc) is not bool for _, desc in source_order)
            or len(set(fields)) != len(fields)):
        raise Denied("Ordered query source has an invalid index order")
    order = _effective_order(plan, relation)
    if (not order or len(order) > MAX_KEYSET_ORDER or source_order != order
            or relation.key not in fields):
        raise Denied("Ordered query source does not match the query's total order")
    visibility_id = _source_token(visibility_id, "ordered query visibility")
    if source_visibility != visibility_id:
        raise Denied("Ordered query source is stale or belongs to another visibility view")
    lookups, lookup_views = _lookup_sources(relations, plan, visibility_id)
    binding = _keyset_binding(query, schemas, max_rows, max_bytes, visibility_id, lookup_views)
    cursor_fields = {"kind", "revision", "binding", "after"}
    if plan["count"]:
        cursor_fields.add("count")
    if track_source_count:
        cursor_fields.add("source_count")
    count_so_far = 0
    source_count_so_far = 0
    if cursor is None or (type(cursor) is int and cursor == 0):
        after = None
    elif (isinstance(cursor, dict) and set(cursor) == cursor_fields
          and cursor.get("kind") == "keyset-v1"
          and cursor.get("revision") == revision
          and cursor.get("binding") == binding):
        raw_after = cursor["after"]
        if not isinstance(raw_after, list) or len(raw_after) != len(order):
            raise Denied("Ordered query continuation key is invalid")
        after = tuple(_predicate_literal(value, relation, field, "continuation key")
                      for value, (field, _) in zip(raw_after, order, strict=True))
        if plan["count"]:
            count_so_far = cursor["count"]
            if type(count_so_far) is not int or not 0 <= count_so_far <= INTEGER_LIMIT:
                raise Denied("Ordered query continuation count is invalid")
        if track_source_count:
            source_count_so_far = cursor["source_count"]
            if type(source_count_so_far) is not int or not 0 <= source_count_so_far <= INTEGER_LIMIT:
                raise Denied("Ordered query source continuation count is invalid")
    else:
        raise Denied("Ordered query continuation is invalid or stale")
    last_key = after
    budget = _Budget(max_rows)
    peers = _peer_reader(relations, schemas, visible, budget, lookups)
    rows: list[dict] = []
    used = 0
    pending = False
    try:
        iterator = source.iter_after(after)
        for raw in iterator:
            try:
                row = _authorized(raw, relation.name, relation, visible, budget)
                if row is None:
                    # An ordered source is already an authorized view. Skipping a
                    # denied row here could make hidden data affect continuation.
                    raise Denied("Ordered query source contains an unauthorized row")
                raw_key = tuple(_visible_field(raw, field) for field, _ in order)
                view_key = tuple(_visible_field(row, field) for field, _ in order)
                if raw_key != view_key:
                    raise Denied("Ordered query source key is not visible")
                if after is not None and not _ordered_after(view_key, after, order, relation):
                    raise Denied("Ordered query source did not seek strictly after its cursor")
                if last_key is not None and not _ordered_after(view_key, last_key, order, relation):
                    raise Denied("Ordered query source returned a repeated or reversed key")
                matches = plan["where"] is None or _eval(plan["where"], row, peers)
            except _RowBudgetExceeded as exc:
                if last_key == after:
                    raise LimitExceeded(str(exc)) from None
                pending = _source_has_after(source, last_key)
                if not pending:
                    raise Denied("Ordered query source ended before its current row")
                break
            if matches:
                projected = _project(row, plan["select"], relation)
                size = len(_serialize(projected))
                if used + size > max_bytes:
                    if not rows:
                        raise LimitExceeded("Query byte bound cannot hold one row")
                    pending = _source_has_after(source, last_key)
                    if not pending:
                        raise Denied("Ordered query source ended before its current row")
                    break
                if plan["count"] and count_so_far == INTEGER_LIMIT:
                    raise LimitExceeded("Query count exceeds the bounded integer range")
                rows.append(projected)
                used += size
                if plan["count"]:
                    count_so_far += 1
            last_key = view_key
            if track_source_count:
                if source_count_so_far == INTEGER_LIMIT:
                    raise LimitExceeded("Ordered query source count exceeds the bounded integer range")
                source_count_so_far += 1
            if len(rows) >= plan["limit"] or budget.examined >= max_rows:
                pending = _source_has_after(source, last_key)
                break
        else:
            pending = _source_has_after(source, last_key)
            if pending:
                raise Denied("Ordered query source omitted indexed candidates")
    except (Denied, LimitExceeded):
        raise
    except Exception as exc:
        raise Denied("Ordered query source failed") from exc

    if pending and last_key == after:
        raise Denied("Ordered query source did not advance its continuation")
    next_cursor = None
    if pending:
        next_cursor = {"kind": "keyset-v1", "revision": revision,
                       "binding": binding,
                       "after": [_cursor_scalar(value) for value in last_key]}
        if plan["count"]:
            next_cursor["count"] = count_so_far
        if track_source_count:
            next_cursor["source_count"] = source_count_so_far
    result = {"rows": rows, "next": next_cursor, "more": None if pending else False,
              "pending": pending,
              "count": count_so_far if plan["count"] and not pending else None}
    if track_source_count:
        result["source_count"] = source_count_so_far
    return result


def _eval(node: tuple, row: dict, peers: _PeerReader) -> bool:
    op = node[0]
    if op == "eq":
        return _visible_field(row, node[1]) == node[2]
    if op in ("lt", "le", "gt", "ge"):
        left, right = _visible_field(row, node[1]), node[2]
        if left is None:
            return False
        if op == "lt":
            return left < right
        if op == "le":
            return left <= right
        if op == "gt":
            return left > right
        return left >= right
    if op == "between":
        value = _visible_field(row, node[1])
        return value is not None and node[2] <= value <= node[3]
    if op == "in":
        return _visible_field(row, node[1]) in node[2]
    if op == "regex":
        value = _visible_field(row, node[1])
        return value is not None and node[2].search(value) is not None
    if op == "and":
        return all(_eval(item, row, peers) for item in node[1])
    if op == "or":
        return any(_eval(item, row, peers) for item in node[1])
    if op == "not":
        return not _eval(node[1], row, peers)
    _, other, pairs, nested, scalar = node
    for peer in peers(other, pairs, row, scalar):
        if (all((value := _visible_field(row, left)) is not None
                and value == _visible_field(peer, right) for left, right in pairs)
                and (nested is None or _eval(nested, peer, peers))):
            return op == "exists"
    return op == "not_exists"


def lookup_predicate_matches(predicate: tuple | None, row: dict) -> bool:
    """Whether a declared lookup row matches its compiled scalar predicate.

    Trusted lookup sources may use this before yielding candidates so rows
    proven irrelevant by visible scalar values do not consume the shared
    result-row budget. Joined predicates are passed as ``None`` by the
    evaluator; refusing one here protects this optimization's contract.
    """
    if predicate is None:
        return True
    if next(_joined_relations(predicate), None) is not None:
        raise Denied("Lookup candidate filtering requires a scalar predicate")
    return _eval(predicate, row, lambda *_: iter(()))


def evaluate(relations: Mapping[str, _RelationInput], schemas: Mapping[str, Relation],
             query: dict, *, visible: Callable[[str, dict], dict | None],
             max_rows: int, max_bytes: int, cursor: Any = 0,
             visibility_id: str | None = None,
             track_source_count: bool = False) -> dict:
    """Evaluate one bounded page of a query over caller-supplied relations.

    ``visible`` is applied before comparisons and output shaping. Caller order
    is bounded by ``MAX_ORDER``; a keyed relation adds its unique key as one
    automatic tie-breaker. Plain sequences use an integer result offset and
    must fit the row bound for a complete sort. A trusted keyset source instead
    supplies an immutable authorized view indexed by the query's total order,
    ending in the visible unique key. Each joined relation in a keyset query
    must supply a lookup source with the same visibility identity. The cursor
    binds all used source revisions, query, visibility and page limits. With
    ``count=True``, keyset pages carry the cumulative match count in the cursor
    and return the exact count only when exhausted. Internal callers may also
    track consumed source rows across pages for incremental integrity checks.
    Pages return ``pending`` with ``more=None`` while candidates remain
    unexamined; empty pending pages are valid. Dropping the cursor cancels
    paging; replay on the same source views is read-only and deterministic.
    """
    checked = _schemas(schemas)
    plan = _compile_query(query, checked)
    if not isinstance(relations, Mapping):
        raise Denied("Relations must be a table")
    if not callable(visible):
        raise Denied("Visibility must be callable")
    if type(max_rows) is not int or not 1 <= max_rows <= INTEGER_LIMIT:
        raise Denied("max_rows must be a positive bounded integer")
    if type(max_bytes) is not int or not 1 <= max_bytes <= MAX_CALL_BYTES:
        raise Denied("max_bytes must be a positive bounded integer")
    if type(track_source_count) is not bool:
        raise Denied("track_source_count must be a boolean")
    name = plan["relation"]
    relation = checked[name]
    source = _relation_input(relations, name)
    if isinstance(source, KeysetSource):
        return _evaluate_keyset(source, relation, plan, checked, relations, query,
                                visible=visible, visibility_id=visibility_id,
                                max_rows=max_rows, max_bytes=max_bytes, cursor=cursor,
                                track_source_count=track_source_count)
    if track_source_count:
        raise Denied("Source counts require a trusted keyset source")
    if type(cursor) is not int or not 0 <= cursor <= INTEGER_LIMIT:
        raise Denied("cursor must be a nonnegative bounded integer")

    budget = _Budget(max_rows)
    peers = _peer_reader(relations, checked, visible, budget)
    matched: list[dict] = []
    for raw in _rows(relations, name):
        row = _authorized(raw, name, relation, visible, budget)
        if row is None:
            continue
        if plan["where"] is None or _eval(plan["where"], row, peers):
            matched.append(row)

    keyed = []
    has_unique_order = (relation.key is not None
                        and (relation.key in {field for field, _ in plan["order"]}
                             or relation.key in plan["tie"]))
    for position, row in enumerate(matched):
        slots = tuple(_sort_value(_visible_field(row, field), field, relation)
                      for field, _ in plan["order"])
        slots += tuple(_tie_slot(row, field, relation)
                       for field in plan["tie"])
        # Keyed relations already have a total order; otherwise keep one stable
        # position slot when the bounded tuple leaves room for it.
        if len(slots) < MAX_ORDER and not has_unique_order:
            slots += (position,)
        keyed.append(slots)
    ordered = sorted(zip(keyed, matched, strict=True), key=lambda item: item[0])
    for position in range(len(plan["order"]) - 1, -1, -1):
        order = plan["order"][position]
        ordered.sort(key=lambda item, i=position: item[0][i], reverse=order[1])
    if cursor > len(ordered):
        raise Denied("cursor is beyond the result set")

    chosen = [row for _, row in ordered[cursor:cursor + plan["limit"]]]
    rows: list[dict] = []
    used = 0
    for row in chosen:
        projected = _project(row, plan["select"], relation)
        size = len(_serialize(projected))
        if used + size > max_bytes:
            break
        rows.append(projected)
        used += size
    if not rows and chosen:
        raise LimitExceeded("Query byte bound cannot hold one row")
    next_cursor = cursor + len(rows)
    more = len(rows) < len(chosen) or next_cursor < len(ordered)
    return {"rows": rows, "next": next_cursor, "more": more,
            "count": len(ordered) if plan["count"] else None}
