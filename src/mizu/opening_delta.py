"""Display changes relative to the last proven, uncompacted opening.

Index the fitted projection (including budget stubs), never a pre-trim view or
just the sparse update. Delivery-bearing sections remain whole. The index is
replaced with the session cursor, not accumulated over the conversation.
"""
import json
import re

from . import queue_facts
from .fs import DIGEST, canonical, digest

# These are per-dispatch obligations, not reusable descriptions of state.
_DELIVERIES = {'queues', 'failure_events', 'wait_events', 'wait_delivery',
               'grant_transition', 'check_continuation'}


def _prior(context, driver, directory):
    saved = getattr(context, 'opening_baseline', None)
    if not isinstance(saved, dict) or set(saved) != {'identity', 'sections'}:
        return {}
    identity, sections = saved['identity'], saved['sections']
    if (not isinstance(identity, str) or not DIGEST.fullmatch(identity)
            or not isinstance(sections, dict)):
        return {}
    for name, page in sections.items():
        if (not re.fullmatch('[a-z_]+', name) or not isinstance(page, dict) or '' not in page
                or any(not re.fullmatch('[a-zA-Z0-9_./-]*', key)
                       or not isinstance(value, str) or not DIGEST.fullmatch(value)
                       for key, value in page.items())):
            return {}
    # A departed row may be named in the update. Never disclose identifiers
    # from a queue whose read grant the role no longer has.
    previews = sections.get('operator_messages', {})
    if len(previews) > 1:
        allowed = set(queue_facts.readable(context.config, context.role.name))
        if ('queues' not in context.role.capabilities or
                any(key and key.partition('/')[0] not in allowed for key in previews)):
            return {}
    return sections if driver.opening_history(context, directory) == identity else {}


def _encoded(value):
    return json.dumps(value, ensure_ascii=False).encode()


def _changes(value, page, old, bodies, view, details):
    """Keep page metadata; identify changed rows and departures, not deletions."""
    repeated = 0

    def rows(items, prefix='', author=None):
        nonlocal repeated
        changed = []
        for item in items:
            key = prefix + item['id']
            stable = view(item) if view else item
            if 'details_reference' in item and key in details:
                # Bind both the fitted request and the row it represents. A
                # comparison with the preceding unit is not itself row content.
                stable = [{k: v for k, v in stable.items() if k != 'details_unchanged'}, details[key]]
            page[key] = digest(canonical(stable))
            # A fitted full body already supplied every byte of its preview.
            # Queue, author, sequence and ID bind the immutable message.
            seen = ('body_preview' in item and key in bodies and
                    bodies[key] == digest(canonical([author, item.get('seq'),
                                                     item.get('handling')])))
            if seen or page[key] == old.get(key):
                repeated += len(_encoded(item))
            else:
                changed.append(item)
        return changed

    if isinstance(value, list) and value and all(isinstance(v, dict) and 'messages' in v
                                                and 'queue' in v for v in value):
        # A new opaque query continuation alone is not new content. Whenever
        # the page changes, supply the current query and continuation together.
        result = []
        for group in value:
            prefix = group['queue'] + '/'
            page[prefix] = digest(canonical({k: v for k, v in group.items() if k != 'next'}))
            messages = rows(group['messages'], prefix, group.get('author'))
            if page[prefix] != old.get(prefix):
                result.append({**group, 'messages': messages})
        page[''] = digest(canonical([page[g['queue'] + '/'] for g in value]))
    else:
        items = value.get('items') if isinstance(value, dict) else value
        if (not isinstance(items, list) or not items
                or not all(isinstance(row, dict) and isinstance(row.get('id'), str) for row in items)):
            return value, 0
        changed = rows(items)
        if view or details:
            # Compare ordered row identities and page metadata under the same
            # projection. Changed rows still carry the original fitted values.
            ordered = [page[row['id']] for row in items]
            page[''] = digest(canonical({**value, 'items': ordered} if isinstance(value, dict) else ordered))
        result = {**value, 'items': changed} if isinstance(value, dict) else changed
    return result, repeated


def project(context, driver, directory, decoded, prompt, *, pinned, row_views):
    """Return serialized display, next fingerprints and per-section byte facts."""
    supported = directory is not None and callable(getattr(driver, 'opening_history', None))
    prior = _prior(context, driver, directory) if supported else {}
    index, output, facts, partial = {}, {}, {}, {}
    details = getattr(context, 'prompt_row_fingerprints', {}) or {}
    for name, value in decoded.items():
        encoded = _encoded(value)
        size = len(encoded)
        facts[name] = {'bytes': size, 'repeated_bytes': 0, 'sent_bytes': size}
        if not supported:
            continue
        old = prior.get(name, {})
        page = index[name] = {}
        delivery = name in pinned or (name in _DELIVERIES and value)
        if name == 'queues':
            for group in value:
                for message in group.get('messages', []):
                    for row in (message, *message.get('refers', [])):
                        if 'body' in row:
                            key = row['queue'] + '/' + row['id']
                            page[key] = digest(canonical([row['author'], row['seq'],
                                                          row.get('handling')]))
        shown, repeated = ((value, 0) if delivery else
                           _changes(value, page, old, prior.get('queues', {}),
                                    row_views.get(name), details.get(name, {})))
        if '' not in page:
            page[''] = digest(encoded)
        same = page[''] == old.get('')
        facts[name]['repeated_bytes'] = size if same else repeated
        if same and not delivery:
            facts[name]['sent_bytes'] = 0
            continue
        departed = ([] if delivery or name in _DELIVERIES else
                    sorted(key for key in old.keys() - page.keys() if not key.endswith('/')))
        if repeated or departed:
            partial[name] = departed
        output[name] = shown
        if shown is not value:
            facts[name]['sent_bytes'] = len(_encoded(shown))
    if not prior:
        return prompt, index, facts
    if partial:
        output['changed_rows_only'] = {name: {'no_longer_on_page': ids} for name, ids in partial.items()}
    reduced = json.dumps(output, ensure_ascii=False)
    if len(reduced.encode()) > len(prompt.encode()):
        # Never invalidate the driver's preflight or displace a delivery.
        for fact in facts.values():
            fact['sent_bytes'] = fact['bytes']
        return prompt, index, facts
    if partial:
        facts['changed_rows_only'] = {'bytes': 0, 'repeated_bytes': 0,
                                      'sent_bytes': len(_encoded(output['changed_rows_only']))}
    # Handoff bookkeeping and projection counts must inspect the actual JSON.
    decoded.clear()
    decoded.update(output)
    return reduced, index, facts
