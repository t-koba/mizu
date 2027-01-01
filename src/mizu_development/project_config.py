"""Development policy composed into operator-owned project settings."""
import dataclasses
import sys

from . import wait_delivery as delivery_pins, prompt_text

from mizu import config as host
from mizu.errors import Denied
from mizu.fs import path_present
from . import ci_acceptance, consumers, driver_config, lineage, published_waits, wait_resolutions

LIMIT_RANGES = host.LIMIT_RANGES | {"work_items_prompt": (1, 100)}
EVENT_WAKE_KINDS = (*host.EVENT_WAKE_KINDS, consumers.ReadySet.wake_label)
ROOT_KEYS = host.ROOT_KEYS | driver_config.ROOT_KEYS
CAPABILITIES = host.CAPABILITIES | driver_config.CAPABILITIES
KEYS = wait_resolutions.PROJECT_KEYS | {"vcs", "ci_acceptance"}

# Project-root paths this deployment writes whose changes must wake a settled
# daemon. The host fingerprints its own fixed set plus these declared extras.
DAEMON_WATCHED_FILES = ("ci-wait-absence-generation.json",)
DAEMON_WATCHED_DIRS = (
    "queues/work_history", "queues/work_order", "ci-wait-observations",
    "ci-wait-absence", "evidence/publications",
)


@dataclasses.dataclass(frozen=True)
class Limits(host.Limits):
    #: Maximum open work-item rows offered in each full or delta prompt.
    work_items_prompt: int = 20


@dataclasses.dataclass(frozen=True)
class Role(host.Role, driver_config.RoleSettings):
    """A configured development role, distinct from host-only probes."""
    event_wakes: tuple[str, ...] = (*host.DEFAULT_EVENT_WAKE_KINDS, consumers.ReadySet.wake_label)
    child_reads = driver_config.CHILD_READS
    child_actions = driver_config.CHILD_ACTIONS


@dataclasses.dataclass(frozen=True)
class Config(host.Config, driver_config.DriverSettings):
    """Host settings extended with the development drivers."""

    # Class binding, not part of serialized settings or their digest.
    deployment = sys.modules[__name__]

    @property
    def wait_source(self):
        # work_tools describes customizations, not whether the source exists.
        from .work_history import HISTORY_QUEUE
        if HISTORY_QUEUE in self.queues:
            from . import work_wait_results
            return work_wait_results
        return None


def validate(settings, roles, verify):
    wait_resolutions.validate(settings, roles)
    ci_acceptance.configured(settings, verify)
    lineage.project_target(settings)


def bind(config, settings, roles, *, read_only):
    published_waits.apply_defaults(settings)
    preparers, observers = {}, {}
    for consumer in config.queue_consumers.values():
        if isinstance(consumer, consumers.ReadySet):
            observers.update((name, consumer) for name in consumer.roles if name in roles)
        elif not read_only:
            binding = consumer.bind(config, settings, roles)
            if binding:
                holder, prepare = binding
                preparers[holder] = prepare
    return preparers, observers


_OWNERSHIP = "smoke-ownership.json"
_RETIRED = (_OWNERSHIP, "work-item-receipts", "work-item-receipts.backup")


def check_project_root(root):
    if path_present(root / _OWNERSHIP):
        raise Denied("Unresolved work ownership; complete offline conversion first")


def check_archive_root(name):
    if name in _RETIRED:
        raise Denied(f"Retired {name}; preserve separately and rewrite externally before proceeding")


def check_retired_paths(root):
    for name in _RETIRED:
        if path_present(root / name):
            check_archive_root(name)


def backup_preflight(project):
    check_retired_paths(project.root)
    project.work_items.check_source()


def backup_files():
    """Optional project-root recovery records and their maximum byte lengths."""
    from .work_notices import INTENT_MAX_BYTES, INTENT_NAME

    return {INTENT_NAME: INTENT_MAX_BYTES}


def attach_stores(project, *, read_only):
    """A removed declaration must not turn retained work into an empty workflow."""
    from . import work_notices
    from .work_history import HISTORY_QUEUE
    from .work_queue_store import QueueWorkStore

    store = QueueWorkStore(project)
    if not read_only:
        if HISTORY_QUEUE not in store.queues:
            store.check_source()
        work_notices.recover(store)
    project.work_items = store


def live_source_refs(project):
    """Yield all nonterminal pins under the host queue lock; propagate any scan failure."""
    for head in project.work_items.validated_live_heads():
        yield from head.get("source_refs", ())


def retention_roots(project, manifests, skipped_references):
    """Return named ancestry roots, direct-only pins and incomplete scan paths.

    Read-only; every unreadable source must appear in skipped_references or
    a named skip set. Either blocks both manual and automatic reclamation.
    """
    from .publication_retention import audit_roots

    return audit_roots(project, manifests, skipped_references)


def validate_restored_history(root, snapshots, config, max_members):
    """Deployment history validation for a restored checkpoint stage."""
    from .work_history import validate_restored_history as validate

    validate(root, snapshots, config, max_members)


def no_progress_recovery_due(record, config, role_name=None):
    """Recovery due alone, without the strict projection's raise."""
    from .progress import no_progress_recovery_due as due

    return due(record, config, role_name)


def prompt_sections():
    """Deployment prompt-section vocabulary for host prompt selection."""
    from .driver_config import PROMPT_SECTIONS

    return PROMPT_SECTIONS


def reservation_allows(operation, arguments):
    """Parent control-plane access during a live workspace loan; never a grant."""
    from . import installed_tools

    return installed_tools.reservation_allows(operation, arguments)


def tool_definitions():
    """Deployment tool definitions for host protocol composition."""
    from . import installed_tools

    return installed_tools.DEFINITIONS


def indirect_capabilities():
    from . import installed_tools

    return installed_tools.INDIRECT_CAPABILITIES


def granted_manuals():
    from . import installed_tools

    return installed_tools.GRANTED_MANUALS


def tool_definition(name, config, role):
    from . import installed_tools

    return installed_tools.definition(name, config, role)


def has_tool_definition(name):
    from . import installed_tools

    return name in installed_tools.DEFINITIONS


def finish_contract(config, role, can_wait):
    """Deployment finish wire contract for host protocol composition."""
    from .finish_protocol import contract

    return contract(config, role, can_wait)


def finish_effect_contract(outcomes, config, role):
    from .finish_protocol import effect_contract

    return effect_contract(outcomes, config, role)


def finish_deadline_fact(config, role, field=True):
    from .finish_protocol import deadline_fact

    return deadline_fact(config, role, field=field)


def finish_requires_state(role):
    """Development publishers pass a nonblank state note to the next unit."""
    return role is not None and role.workspace == "write"


def finish_carries_handoff(role, outcomes, effects):
    from .finish_protocol import carries_handoff

    return carries_handoff(role, outcomes, effects)


def is_observational_tool(operation, result):
    from . import installed_tools

    return installed_tools.is_observational(operation, result)


def new_run_activity():
    """Deployment run-activity tracker for host runtime bookkeeping."""
    from . import installed_tools

    return installed_tools.RunActivity()


def tool_handlers():
    """Deployment installed tool handlers for host dispatch."""
    from . import installed_tools

    return installed_tools.HANDLERS


def has_tool_handler(operation):
    from . import installed_tools

    return operation in installed_tools.HANDLERS


def shared_families():
    """Deployment shared-record families for host delivery settlement."""
    from .work_wait_results import SHARED

    return frozenset(SHARED)


def detail_pages(config):
    """Bounded opening inventories whose previews have an exact by-ID read."""
    from .work_rows import OPEN_PAGE, PREVIEW_KEYS

    return {OPEN_PAGE: (config.limits.work_items_prompt, PREVIEW_KEYS, "work_items_read")}


def opening_rows():
    """Deployment opening row views for host prompt projection."""
    from .work_rows import OPENING_ROWS

    return OPENING_ROWS


def message_origin_facts(context, origins):
    """Development-owned work-item facts for message opening annotations."""
    from .work_review import message_origin_facts as project

    return project(context, origins)


def message_opening_projection(context, queues, operator_messages):
    """Development-owned annotations for bounded queue-message prompt rows."""
    from .message_prompt import project

    return project(context, queues, operator_messages)


def opening_facts(context, *, requester=False):
    """Deployment opening capture for host prompt projection."""
    from .ci_opening import opening

    return opening(context, requester=requester)


def check_deliveries(project, role_name, fitted):
    """Deployment check deliveries for host prompt fitting."""
    from .ci_opening import deliveries

    return deliveries(project, role_name, fitted)


def rotation_allowed(project, role):
    """Deployment ready-work presence probe for host session policy."""
    from .open_pages import _has_ready_work

    return _has_ready_work(project, role)


def held_work_due(project, role) -> bool:
    """Admission signal for actionable work already held by this role."""
    from .open_pages import held_work_due as probe

    if role is None or "work_items_transition" not in role.capabilities:
        return False
    from mizu.run_health import read_health

    health = read_health(project, role.name)
    if (not isinstance(health, dict) or type(health.get("last_unit_finished")) is not bool
            or health["last_unit_finished"] or not isinstance(health.get("last_run"), str)
            or not health["last_run"]):
        return False
    try:
        return probe(project.work_items, role.name)
    except Exception:
        return False


def add_cli_commands(sub):
    """Deployment CLI subcommands for host parser construction."""
    from . import publication_cli, work_cli

    publication_cli.add_commands(sub)
    work_cli.add_commands(sub)


def deployment_observations(root, directory, template):
    """Deployment observation bindings for host configuration setup."""
    from .deployment import observations

    return observations(root, directory, template)


def receipt_schema():
    """Deployment receipt schema version for host acceptance checks."""
    return ci_acceptance.RECEIPT_SCHEMA


def validate_receipt(value, *, mint=False):
    """Deployment receipt validation for host acceptance checks."""
    ci_acceptance.validate(value, mint=mint)


def publication_matches(root, value):
    """Deployment publication binding for host acceptance reads."""
    ci_acceptance.publication_matches(root, value)


def bound_scope(project, snapshot, local):
    """Deployment receipt acceptance scope for host receipt selection."""
    return ci_acceptance.bound(project, snapshot, local)


def record_kinds(table):
    """Deployment publisher record kinds for host configuration loading."""
    from .publisher import configuration

    return configuration(table)


def parse_queue_consumers(table, queues, roles):
    """Deployment queue-consumer declarations for host configuration loading."""
    from . import consumers

    return consumers.parse(table, queues, roles)


def evaluate_daemon(read):
    """Deployment wake precedence for host daemon-readiness probes."""
    from .scheduling import evaluate_daemon as evaluate

    return evaluate(read)


def dispatch_facts(**kwargs):
    """Deployment dispatch facts built by host dispatch preparation."""
    from .scheduling import DispatchFacts

    return DispatchFacts(**kwargs)


def evaluate_dispatch(facts):
    """Deployment dispatch decision for host dispatch preparation."""
    from .scheduling import evaluate_dispatch as evaluate

    return evaluate(facts)


def validate_progress(value, *, writer=None):
    """Deployment progress codec validation for host seal checks."""
    from .progress import validate_progress as validate

    return validate(value, writer=writer)


def authorize_handoff(owner, record, finish):
    """Deployment handoff authorization for host seal checks."""
    from .progress import authorize_handoff as authorize

    authorize(owner, record, finish)


def validate_next_step(value):
    """Deployment finish shape validation for host prompt projection."""
    from .progress import validate_next_step as validate

    return validate(value)


def progress_disposition(record, config, role_name=None):
    """Disposition alone: a malformed stored record reports reevaluate.

    The projection in progress_status validates strictly and raises on a
    retired/malformed progress record; disposition consumers (explain)
    must not inherit that raise, since progress_disposition already
    fails closed to "reevaluate" on any invalid evidence.
    """
    from .progress import progress_disposition as disposition

    return disposition(record, config, role_name)


def progress_status(snapshot, config, role_name=None):
    """Deployment progress projection for operator status output."""
    from .progress import (no_progress_recovery_due, progress_disposition,
                           progress_projection)

    progress = snapshot.get("progress")
    role = progress.get("role") if role_name is None and isinstance(progress, dict) else role_name
    return {"record": progress_projection(progress),
            "disposition": progress_disposition(snapshot, config, role),
            "recovery_due": no_progress_recovery_due(snapshot, config, role)}


def status_fields(project, snapshot):
    """Keep the recorded idle diagnostic independent of live work and plan reads."""
    from mizu.config import wait_writer_roles
    from . import finish, open_pages, work_order

    return {"idle_with_open_work": finish.idle_with_open_work(snapshot),
            "blocked_work": open_pages.blocked_liveness(
                project.work_items, writer_roles=wait_writer_roles(project.config, project.roles)),
            "work_order": work_order.status_for_project(project)}

def wake_base(project, role, snapshot=None):
    """Deployment wake sample for host admission and dispatch facts."""
    from .finish import WakeBase

    return WakeBase(project, role, snapshot)


def committed_handoff(project, role):
    """Deployment committed-successor fact for host admission and run entry."""
    from .finish import committed_handoff as committed

    return committed(project, role)


def bind_handoff(project, role, expected):
    """Deployment handoff binding for host run entry."""
    from .finish import bind_handoff as bind

    return bind(project, role, expected)


def writer_progress(context, finished, captured):
    """Deployment writer finish progress for host run recording."""
    from .finish import writer_progress as progress

    return progress(context, finished, captured)


def resolve_parking(context, finished):
    """Deployment parking resolution for host finish sealing."""
    from .finish import resolve_parking as resolve

    return resolve(context, finished)


def validate_finish_declaration(context, args, effects):
    """Deployment finish declaration checks for host finish sealing."""
    from .finish_protocol import validate_declaration

    return validate_declaration(context, args, effects)
