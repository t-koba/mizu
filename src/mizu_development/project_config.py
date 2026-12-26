"""Development policy composed into operator-owned project settings."""
from . import ci_acceptance, consumers, lineage, published_waits, wait_resolutions

KEYS = wait_resolutions.PROJECT_KEYS | {"vcs", "ci_acceptance"}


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


def open_work_store(project, *, read_only):
    """A removed declaration must not turn retained work into an empty workflow."""
    from . import work_notices
    from .work_history import HISTORY_QUEUE
    from .work_queue_store import QueueWorkStore

    store = QueueWorkStore(project)
    if not read_only:
        if HISTORY_QUEUE not in store.queues:
            store.check_source()
        work_notices.recover(store)
    return store
