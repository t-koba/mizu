"""Installed work-history consumers and their project-local bindings."""
from dataclasses import dataclass

from mizu.errors import ConfigError, Denied, LimitExceeded
from mizu.fs import ID
from mizu.kernel.queues import Queue

from . import notices, open_pages, wait_resolutions


@dataclass(frozen=True)
class ReadySet:
    name: str
    history: Queue
    roles: tuple[str, ...]

    wake_label = "ready_work"

    def changed(self, project, effective, name, role, record) -> bool:
        # The index and bounded host-owned cursors need no history payload reads.
        if (name not in project.roles or role.name != name or role.workspace == 'write'
                or "work_items_transition" not in role.capabilities
                or project.work_items.queues.get(self.history.name) != self.history):
            return False
        for config in (project.config, effective):
            if (config.roles.get(name) != role or config.queue_consumers.get(self.name) != self
                    or config.queues.get(self.history.name) != self.history):
                return False
        return open_pages.ready_work_event_changed(
            project.work_items, record, name, self.history.name,
            max_dynamic=effective.limits.work_items_prompt)


def parse(raw, queues, roles):
    from mizu.work_items import HISTORY_QUEUE, _history_decl
    if not isinstance(raw, dict):
        raise ConfigError('queue_consumers must be a table')
    if not raw:
        return {}
    try:
        history = _history_decl(queues)
        routes = notices.resolution_queues(queues)
    except (Denied, LimitExceeded) as exc:
        raise ConfigError(f'queue_consumers: {exc}') from exc
    result = {}
    subscribed = set()
    for name, spec in raw.items():
        key = f'queue_consumers.{name}'
        if (not ID.fullmatch(name) or not isinstance(spec, dict)
                or spec.get('source') != HISTORY_QUEUE):
            raise ConfigError(f'Invalid {key} work-history source')
        names = spec.get('evaluators')
        if 'roles' in spec:
            observers = spec['roles']
            if (name in queues or spec.keys() != {'source', 'evaluators', 'roles'}
                    or names != ['ready_set'] or not isinstance(observers, list) or not observers
                    or any(not isinstance(r, str) or r not in roles for r in observers)
                    or len(set(observers)) != len(observers) or subscribed.intersection(observers)):
                raise ConfigError(f'{key} requires ready_set and unique configured roles')
            subscribed.update(observers)
            result[name] = ReadySet(name, history, tuple(observers))
            continue
        if name not in routes or spec.keys() != {'source', 'evaluators'}:
            raise ConfigError(f'Invalid {key} work-history resolution route')
        if (not isinstance(names, list) or not names
                or any(not isinstance(k, str) or k not in wait_resolutions.EVALUATORS for k in names)
                or len(set(names)) != len(names)):
            raise ConfigError(f'{key}.evaluators requires unique shipped evaluator names')
        route = routes[name]
        result[name] = wait_resolutions.Consumer(history, route, queues[route.ack_queue], tuple(names))
    return result


def bind(config, settings, roles, *, read_only):
    preparers, observers = {}, {}
    for consumer in config.queue_consumers.values():
        if isinstance(consumer, ReadySet):
            observers.update((name, consumer) for name in consumer.roles if name in roles)
        elif not read_only:
            binding = consumer.bind(config, settings, roles)
            if binding:
                holder, prepare = binding
                preparers[holder] = prepare
    return preparers, observers
