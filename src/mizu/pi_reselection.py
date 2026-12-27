"""Opt-in Pi family identity and host-only, two-phase model authorization."""
import dataclasses
import secrets
import threading
import time

from .errors import ConfigError, Denied, LimitExceeded, ProtocolError
from .fs import DIGEST, ID, canonical, digest, lock, managed_directory, path_present, read_managed_json, write_json


def policy(context):
    role = getattr(context, 'reselection_role', None)
    if role is None:
        role = context.config.roles.get(context.role.name)
    spec = context.config.selectors.get(role.selector, {}) if role else {}
    return role, spec


def compatible(context, role, spec):
    from .engine_config import conversation_identity, effective
    if context.ephemeral:
        raise ConfigError('Pi re-selection requires a non-ephemeral dispatch')
    identities, settings = {}, {}
    common = None
    for rule in spec['rules']:
        for candidate in rule['candidates']:
            profile = candidate['profile']
            value = effective(context.config, role, profile)
            if value['engine'] != 'pi' or value['session'] != 'persistent':
                raise ConfigError('Pi re-selection requires persistent Pi candidates')
            identity = conversation_identity(context, value)
            shared = {**identity, 'settings': {k: v for k, v in identity['settings'].items()
                                             if k not in ('provider', 'model')}}
            if common is not None and common != shared:
                raise ConfigError('Incompatible Pi re-selection conversations')
            common = shared
            identities[profile], settings[profile] = identity, value
    return common, identities, settings


def _family_definition(spec):
    """Session lineage is independent of polling/retry cadence policy."""
    return {key: value for key, value in spec.items()
            if key not in ('reselection_interval_seconds', 'retry_seconds',
                           'recommendation_validity')}


def _family_record(path, *, target_name=None):
    directory = path.parent
    try:
        if not managed_directory(directory.parent, directory.name) or not path_present(path):
            return None
        record = read_managed_json(directory.parent, f'{directory.name}/{path.name}', 4096)
    except (OSError, Denied, LimitExceeded, ValueError, RecursionError) as exc:
        raise ConfigError('Invalid Pi family ownership record') from exc
    if (not isinstance(record, dict)
            or set(record) != {'schema', 'binding', 'entry', 'target'}
            or type(record.get('schema')) is not int or record['schema'] != 1
            or not isinstance(record.get('binding'), str) or not DIGEST.fullmatch(record['binding'])
            or not isinstance(record.get('entry'), str) or not ID.fullmatch(record['entry'])
            or not isinstance(record.get('target'), str) or not DIGEST.fullmatch(record['target'])
            or target_name is not None and record['target'] != target_name):
        raise ConfigError('Invalid Pi family ownership record')
    return record


def _check_binding(record, binding, identities):
    if (record['binding'] != binding or record['entry'] not in identities
            or record['target'] != digest(canonical(identities[record['entry']]))):
        raise ConfigError('Invalid Pi family reference or ownership')


def family_directory(context, profile, settings, identity, ordinary):
    role, spec = policy(context)
    root = ordinary.parent
    reference = root / 'families-v2' / 'family.json'
    if not spec.get('reselection_interval_seconds', 0):
        if (settings.get('engine') != 'pi' or settings.get('session') != 'persistent'
                or context.ephemeral):
            return ordinary
        owner = _family_record(ordinary / 'family-owner.json', target_name=ordinary.name)
        pointer = _family_record(reference)
        if pointer is not None and pointer['target'] != ordinary.name:
            pointer = None
        if owner is not None and pointer is not None and owner != pointer:
            raise ConfigError('Conflicting Pi family ownership records')
        record = owner or pointer
        if record is None:
            return ordinary
        # Opting out never appends to history that may contain another
        # candidate. Start a stable isolated profile session; re-enabling the
        # same family still resolves its unchanged target reference.
        key = digest(canonical({'disabled_selector': role.selector if role else '',
                                'role': role.name if role else context.role.name,
                                'family_binding': record['binding'],
                                'identity': identity}))
        return root / key
    common, identities, _ = compatible(context, role, spec)
    decision = getattr(context, 'reselection_decision', None)
    # Ordinary Pi identity already excludes current grants/native tools, so a
    # finish-only continuation needs no identity rewrite. The dispatch selector,
    # model compatibility and family ownership checks below still apply; the
    # current registration and Bridge, never historical declarations, admit tools.
    if (not isinstance(decision, dict) or decision.get('selector') != role.selector
            or decision.get('definition_sha256') != digest(canonical(spec))
            or decision.get('profile') != profile or profile not in identities
            or identity != identities[profile]):
        raise ConfigError('Pi family requires the authoritative dispatch selection')
    binding = digest(canonical({'selector': role.selector,
                                'definition': _family_definition(spec),
                                'project': context.project.name, 'role': role.name,
                                'conversation': common}))
    refs = reference.parent
    managed_directory(root, refs.name, create=True)
    with lock(refs / 'lock'):
        record = _family_record(reference)
        if record is not None:
            _check_binding(record, binding, identities)
            target = root / record['target']
            if _family_record(target / 'family-owner.json', target_name=target.name) != record:
                raise ConfigError('Dangling or unowned Pi family reference')
            return target

        # A target directory owns one family lineage. Search only this
        # selector's bounded candidate set, so a crash after the ownership
        # claim but before the reference write recovers the same target even
        # if a different candidate is selected on restart. A conflicting
        # family never adopts or aliases that mutable history.
        for candidate in identities.values():
            key = digest(canonical(candidate))
            owner = _family_record(root / key / 'family-owner.json', target_name=key)
            if owner is None:
                continue
            _check_binding(owner, binding, identities)
            if record is not None and owner != record:
                raise ConfigError('Conflicting Pi family ownership records')
            record = owner

        if record is None:
            # Only adopt the authoritative entry's exact same-source directory.
            managed_directory(root, ordinary.name, create=True)
            record = {'schema': 1, 'binding': binding,
                      'entry': profile, 'target': ordinary.name}
            write_json(ordinary / 'family-owner.json', record, exclusive=True)
        write_json(reference, record, exclusive=True)
        return root / record['target']


class Reselection:
    """One driver connection; no model tools. Failed/uncertain exchanges poison admission.

    _pi_reselect prepares one exact candidate; _pi_reselect_applied commits only
    after the adapter verifies AgentSession and transcript projection. No retry.
    Existing _budget remains the sole request admission/spend path.
    """
    def __init__(self, context, *, clock=time.monotonic):
        self.context, self.clock = context, clock
        self.role, self.spec = policy(context)
        self.enabled = bool(self.spec.get('reselection_interval_seconds', 0))
        self.pending = None
        self.failed = False
        self.mutex = threading.Lock()
        self.checked = clock()
        self.session_path = self.session_file = self.saved_session = None
        if self.enabled:
            self.common, self.identities, self.settings = compatible(context, self.role, self.spec)
            self.decision = context.reselection_decision
            self.definition = digest(canonical(self.spec))
            if (not isinstance(self.decision, dict)
                    or self.decision.get('selector') != self.role.selector
                    or self.decision.get('definition_sha256') != self.definition):
                raise ConfigError('Pi re-selection definition changed')

    def bind_session(self, path, session_file, saved):
        if not self.enabled:
            return
        if not isinstance(session_file, str) or not session_file or len(session_file) > 4096:
            raise ProtocolError('Pi family session file is unavailable')
        self.session_path, self.session_file, self.saved_session = path, session_file, saved

    def checkpoint(self):
        if not self.enabled or self.session_file is None:
            return
        from .engine_config import save_session
        from .pi import _cumulative_tokens
        save_session(self.session_path, self.session_file,
                     {'tokens': _cumulative_tokens(self.saved_session, self.context)})

    def handle(self, operation, arguments):
        if not self.enabled or operation not in ('_pi_reselect', '_pi_reselect_applied', '_budget'):
            return self.context.handle(operation, arguments)
        with self.mutex:
            if operation == '_budget' and not self.failed and self.pending is None:
                # Preserve existing budget refusals and their exception identity.
                return self.context.handle(operation, arguments)
            try:
                if self.failed or self.pending is not None and operation != '_pi_reselect_applied':
                    raise ProtocolError('Pi model authorization is uncertain')
                if operation == '_pi_reselect_applied':
                    if self.pending is None or arguments != {**self.pending['model'], 'authorization': self.pending['authorization']}:
                        raise ProtocolError('Pi model application mismatch')
                    decision = self.pending['decision']
                    write_json(self.context.run_dir / 'selection.json', decision)
                    self.decision.clear()
                    self.decision.update(decision)
                    self.context.role = dataclasses.replace(self.context.role, profile=decision['profile'])
                    self.context.model_evidence.update(profile=decision['profile'], **self.pending['model'])
                    self.pending = None
                    return {'applied': True}
                if arguments != {}:
                    raise ProtocolError('Pi re-selection accepts no candidate input')
                # Persist the SDK's already-completed turn before this boundary
                # can authorize another model or fail. This binds the native
                # session file ID to the family for a later dispatch.
                self.checkpoint()
                if digest(canonical(self.spec)) != self.definition:
                    raise ProtocolError('Pi re-selection definition changed')
                if getattr(self.context, 'turn_continuation', False):
                    return {'switch': None}
                now = self.clock()
                if now - self.checked < self.spec['reselection_interval_seconds']:
                    return {'switch': None}
                self.checked = now
                common, identities, settings = compatible(self.context, self.role, self.spec)
                if (common != self.common or identities != self.identities or settings != self.settings):
                    raise ProtocolError('Pi candidate configuration changed during dispatch')
                from .selection import select
                candidate = select(self.context.config, self.role, self.decision['reselection_facts'],
                                   self.decision['attribute_sources'], classification=self.decision['classification'])
                current = self.decision['profile']
                def rank(decision):
                    rule = decision['rule']
                    return (rule, [c['profile'] for c in self.spec['rules'][rule]['candidates']].index(decision['profile']))
                if not candidate['profile'] or rank(candidate) >= rank(self.decision) or candidate['profile'] == current:
                    return {'switch': None}
                model = {k: settings[candidate['profile']][k] for k in ('provider', 'model')}
                authorization = secrets.token_hex(16)
                self.pending = {'decision': candidate, 'model': model, 'authorization': authorization}
                return {'switch': {**model, 'authorization': authorization,
                                   'options': settings[candidate['profile']]['options']}}
            except Exception:
                self.failed = True
                self.context.admission_error = 'Pi model authorization failed'
                raise
