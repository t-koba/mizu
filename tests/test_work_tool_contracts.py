"""Deployment narrowing must survive both dispatch paths."""
import json
from dataclasses import replace
from unittest.mock import patch

from support import TOOL_DEFINITIONS, Fixture
from mizu.config import load
from mizu.errors import ConfigError, Denied
from mizu.project import Project
from mizu.protocol import grant_aware_definition, tool_definitions
from mizu_development import work_protocol


class WorkToolContracts(Fixture):
    def test_work_item_revision_inputs_have_no_ceiling(self):
        for op, field in (("work_items_read", "after_rev"),
                          ("work_items_reopen", "expected_rev"),
                          ("work_items_transition", "expected_rev")):
            schema = json.loads(work_protocol.TOOLS[op][1])
            with self.subTest(op=op):
                self.assertNotIn("maximum", schema["properties"][field])

    def test_source_and_narrowing(self):
        text = self.file.read_text()
        start = text.index('[work_tools]')
        end = text.index('\n\n', start)
        self.file.write_text(text[:start] + text[end:])
        installed = load(self.file)
        self.assertEqual(installed.work_tools, self.config.work_tools)
        for op in work_protocol.TOOLS:
            self.assertEqual(grant_aware_definition(op, TOOL_DEFINITIONS, installed), TOOL_DEFINITIONS[op])
        for bad in ('', 'source = "work"', 'source = "work_history"\nexec = {}',
                    'source = "work_history"\nwork_items_create.required = ["title"]',
                    'source = "work_history"\nwriter = "work_action"'):
            self.file.write_text(text[:start] + '[work_tools]\n' + bad + text[end:])
            with self.subTest(bad=bad), self.assertRaisesRegex(ConfigError, 'work_tools'):
                load(self.file)
        queue_start = text.index('[queues.work_wait_results]')
        queue_end = text.index('[queues.notices]', queue_start)
        for default in (False, True):
            missing = text[:queue_start] + text[queue_end:]
            if default:
                missing = missing.replace(text[start:end], '')
            self.file.write_text(missing)
            with self.subTest(default=default), self.assertRaisesRegex(ConfigError, 'work_wait_results'):
                load(self.file)
        route = text[queue_start:queue_end]
        for old, new in (('read = [', 'read = ["role:reviewer", '),
                         ('wait_rev = {type = "integer", min = 1, required = true}',
                          'wait_rev = {type = "integer", min = 1, max = 2, required = true}'),
                         ('kind = {', 'kind = {max = 2, '),
                         ('detail = {', 'extra = {type = "id", required = true}\ndetail = {')):
            self.file.write_text(text[:queue_start] + route.replace(old, new, 1) + text[queue_end:])
            with self.subTest(narrowing=new), self.assertRaisesRegex(ConfigError, 'work_wait_results'):
                load(self.file)
        for bad in ('help = " "', 'command = []', 'optional = ["actor"]',
                    'required = ["id", "id"]', 'optional = []\nrequired = ["limit"]',
                    'enums.status = []', 'enums.status = ["open"]', 'enums.limit = ["1"]'):
            self.file.write_text(text + '\n[work_tools.work_items_read]\n' + bad)
            with self.subTest(bad=bad), self.assertRaisesRegex(ConfigError, 'work_tools'):
                load(self.file)
        for bad in ('enums.wait.kind = []', 'enums.wait.kind = ["bogus"]',
                    'enums.wait.bogus = ["ci"]', 'enums.kind = ["ci"]',
                    'enums.wait.subject.type = ["bogus"]'):
            self.file.write_text(text + '\n[work_tools.work_items_transition]\n' + bad)
            with self.subTest(bad=bad), self.assertRaisesRegex(ConfigError, 'work_tools'):
                load(self.file)

    def test_take_requires_a_plain_claim_in_the_transition_contract(self):
        text = self.file.read_text() + '\n[work_tools.work_items_transition]\n'
        for restriction in ('enums.status = ["blocked"]', 'required = ["reason"]'):
            with self.subTest(restriction=restriction):
                self.file.write_text(text + restriction)
                self.config = load(self.file)
                self.project = Project(self.config, self.project.name)
                ctx = self.context()
                op = 'work_items_create'
                manual, schema = grant_aware_definition(op, ctx.role.capabilities, self.config, ctx.role)
                self.assertNotIn('take', schema['properties'])
                self.assertNotIn('take=true', manual)
                seed = dict(title='Open', idempotency_key=restriction)
                for call in (ctx.handle, ctx.dispatch):
                    with self.assertRaises(Denied):
                        call(op, dict(seed, take=True))
                self.assertTrue(ctx.dispatch(op, seed)['created'])

    def test_listing_and_calls(self):
        self.file.write_text(self.file.read_text() + '''
[work_tools.work_items_create]
help = "Create scoped work."
optional = ["scope"]
required = ["scope"]
[work_tools.work_items_read]
enums.status = ["done"]
[work_tools.work_items_transition]
enums.wait.kind = ["ci"]
''')
        self.config = load(self.file)
        self.project = Project(self.config, self.project.name)
        ctx = self.context()
        ctx.role = replace(ctx.role, allowed_wait_kinds=('ci', 'code_change'))
        tools = {t['operation']: t for t in tool_definitions(
            ctx.role.capabilities, role=ctx.role, config=self.config)}
        create = tools['work_items_create']
        self.assertEqual(create['description'], 'Create scoped work.')
        self.assertEqual(set(create['inputSchema']['required']), {'idempotency_key', 'title', 'scope'})
        self.assertNotIn('origin', create['inputSchema']['properties'])
        self.assertIn('origin', TOOL_DEFINITIONS['work_items_create'][1]['properties'])
        choices = tools['work_items_read']['inputSchema']['properties']['status']['enum']
        self.assertEqual(choices, ['done'])
        choices.append('dropped')  # A listing cannot mutate the loaded contract.
        seed = dict(idempotency_key='key', title='test')
        for call in (ctx.handle, ctx.dispatch):
            with self.assertRaisesRegex(Denied, 'status'):
                call('work_items_read', dict(closed=True, status='dropped'))
            for args in (seed, dict(seed, scope='test', origin='extra')):
                with self.assertRaisesRegex(Denied, 'Invalid fields'):
                    call('work_items_create', args)
        self.assertTrue(ctx.handle('work_items_create', dict(seed, scope='test'))['created'])
        kinds = (tools['work_items_transition']['inputSchema']['properties']['wait']
                 ['properties']['kind']['enum'])
        self.assertEqual(kinds, ['ci'])
        ctx.role = replace(ctx.role, allowed_wait_kinds=('code_change',))
        _, schema = grant_aware_definition('work_items_transition', ctx.role.capabilities, self.config, ctx.role)
        self.assertNotIn('wait', schema['properties'])
        for call in (ctx.handle, ctx.dispatch):
            with self.assertRaisesRegex(Denied, 'Invalid fields'):
                call('work_items_transition', dict(id='wi_' + '0' * 32, expected_rev=1,
                     status='blocked', wait={'kind': 'code_change'}))
        self.file.write_text(self.file.read_text() + 'required = ["wait"]\n')
        required = load(self.file)
        self.assertNotIn('work_items_transition', {t['operation'] for t in tool_definitions(
            ctx.role.capabilities, role=ctx.role, config=required)})
        kinds.append('object_resolved')  # A listing cannot mutate the loaded contract.
        self.assertEqual((TOOL_DEFINITIONS['work_items_transition'][1]['properties']['wait']
                          ['properties']['kind']['enum'])[:1], ['code_change'])

    def test_direct_calls_check_grants_contract_and_history(self):
        ctx = self.context()
        with patch.object(ctx, 'role', replace(ctx.role, capabilities=())):
            with self.assertRaisesRegex(Denied, 'capability'):
                ctx.dispatch('work_items_create', dict(idempotency_key='key', title='test'))
        self.file.write_text(self.file.read_text() + '\n[work_tools.ready_work_read]\noptional = []\n')
        changed = load(self.file)
        for op in ('ready_work_read', 'work_order_read', 'work_order', 'work_items_read'):
            with self.subTest(op=op):
                with patch.object(ctx, 'config', changed), self.assertRaisesRegex(Denied, 'contracts'):
                    ctx.dispatch(op, {})
                with patch.object(self.project.work_items, 'queues', {}), self.assertRaisesRegex(Denied, 'history'):
                    ctx.dispatch(op, {})

    def test_history_reader_can_narrow_tools_without_wait_queues(self):
        text = self.file.read_text()
        text = text[:text.index('[queues.work_wait_results]')] + text[text.index('[queues.notices]'):]
        text = text.replace('"work_items_create", "work_items_transition", "work_order", ', '')
        self.file.write_text(text + '\n[work_tools.work_items_read]\noptional = ["limit"]\n')
        self.config = load(self.file)
        self.project = Project(self.config, self.project.name)
        ctx = self.context()
        self.assertEqual(ctx.dispatch('work_items_read', {'limit': 1})['items'], [])
        with self.assertRaises(Denied):
            ctx.dispatch('work_items_read', {'closed': True})

    def test_work_order_read_without_history(self):
        from mizu.runtime import Engine
        from mizu.unit_prompts import prompt_for
        from mizu_development import proposal_waits, work_current_view, work_order
        history_decl = self.config.queues['work_history']
        text = self.file.read_text()
        # Keep the queue-backed work_order declaration: it no longer depends
        # on the work_history store this test removes.
        for start, end in (('[queues.work_history]', '[queues.work_order]'),
                           ('[work_tools]', '[queues.worker_resolutions]'),
                           ('[queue_consumers.worker_resolutions]', '[queues.resolution_acks]')):
            text = text[:text.index(start)] + text[text.index(end):]
        self.file.write_text(text)
        self.config = load(self.file)
        self.project = Project(self.config, self.project.name)
        self.assertEqual(self.config.work_tools, ())
        self.assertNotIn('work_history', self.config.queues)
        role = self.config.roles['reviewer']
        records = self.project.root / "locks" / "records.lock"
        records.unlink(missing_ok=True)
        records.mkdir()  # No receipt wait source may require this lock.
        state = Engine(self.config)._dispatch_state(self.project, role.name, role, event_trigger=False)
        self.assertEqual(state['wait_events'], [])
        self.assertEqual(state['wait_manifests'], {})
        ctx = self.context()
        view = self.project.root / work_current_view.NAME
        view.unlink(missing_ok=True)
        self.assertEqual(self.project.status()['blocked_work']['total'], 0)
        proposal_waits.observe(self.project, [])
        prompt_for(ctx)
        self.assertIsNotNone(ctx.ready_work_signature)
        listed = {t['operation'] for t in tool_definitions(
            ctx.role.capabilities, role=ctx.role, config=self.config)}
        self.assertEqual(listed.intersection(work_protocol.TOOLS), {'work_order_read'})
        self.assertFalse(view.exists())
        records.rmdir()
        expected = work_order.projection_for(ctx)
        self.assertEqual(expected['status'], 'absent')
        self.assertEqual(expected['rev'], 0)
        for call in (ctx.handle, ctx.dispatch):
            self.assertEqual(call('work_order_read', {}), expected)
        with patch.object(ctx, 'role', replace(ctx.role, capabilities=())):
            with self.assertRaisesRegex(Denied, 'work_order'):
                ctx.dispatch('work_order_read', {})
        with self.assertRaisesRegex(Denied, 'Invalid fields'):
            ctx.dispatch('work_order_read', {'extra': True})
        with self.assertRaisesRegex(Denied, 'history'):
            ctx.dispatch('work_order', {'items': ['wi_' + '0' * 32], 'rationale': 'r',
                                        'expected_rev': 0, 'expected_generation': '0' * 64})
        with self.assertRaisesRegex(Denied, 'history'):
            ctx.dispatch('ready_work_read', {})
        with patch.object(self.project.work_items, 'queues',
                           {**self.config.queues, 'work_history': history_decl}):
            with self.assertRaisesRegex(Denied, 'history'):
                ctx.dispatch('work_order_read', {})

    def test_creation_writes_the_seed(self):
        result = self.context().handle("work_items_create", {
            "idempotency_key": "native-create", "title": "Native"})
        self.assertTrue(result["created"])
        self.assertEqual(result["record"]["work_item"]["title"], "Native")
