"""Deployment narrowing must survive both dispatch paths."""
from dataclasses import replace
from unittest.mock import patch

from support import Fixture
from mizu.config import load
from mizu.errors import ConfigError, Denied
from mizu.project import Project
from mizu.protocol import DEFINITIONS, grant_aware_definition, tool_definitions
from mizu_development import work_protocol


class WorkToolContracts(Fixture):
    def test_source_and_narrowing(self):
        text = self.file.read_text()
        start = text.index('[work_tools]')
        end = text.index('\n\n', start)
        self.file.write_text(text[:start] + text[end:])
        installed = load(self.file)
        self.assertEqual(installed.work_tools, self.config.work_tools)
        for op in work_protocol.TOOLS:
            self.assertEqual(grant_aware_definition(op, DEFINITIONS, installed), DEFINITIONS[op])
        for bad in ('', 'source = "work"', 'source = "work_history"\nexec = {}',
                    'source = "work_history"\nwork_items_create.required = ["title"]'):
            self.file.write_text(text[:start] + '[work_tools]\n' + bad + text[end:])
            with self.subTest(bad=bad), self.assertRaisesRegex(ConfigError, 'work_tools'):
                load(self.file)
        for bad in ('help = " "', 'command = []', 'optional = ["actor"]',
                    'required = ["id", "id"]', 'optional = []\nrequired = ["limit"]',
                    'enums.status = []', 'enums.status = ["open"]', 'enums.limit = ["1"]'):
            self.file.write_text(text + '\n[work_tools.work_items_read]\n' + bad)
            with self.subTest(bad=bad), self.assertRaisesRegex(ConfigError, 'work_tools'):
                load(self.file)

    def test_listing_and_calls(self):
        self.file.write_text(self.file.read_text() + '''
[work_tools.work_items_create]
help = "Create scoped work."
optional = ["scope"]
required = ["scope"]
[work_tools.work_items_read]
enums.status = ["done"]
''')
        self.config = load(self.file)
        self.project = Project(self.config, self.project.name)
        ctx = self.context()
        tools = {t['operation']: t for t in tool_definitions(ctx.role.capabilities, config=self.config)}
        create = tools['work_items_create']
        self.assertEqual(create['description'], 'Create scoped work.')
        self.assertEqual(set(create['inputSchema']['required']), {'idempotency_key', 'title', 'scope'})
        self.assertNotIn('origin', create['inputSchema']['properties'])
        self.assertIn('origin', DEFINITIONS['work_items_create'][1]['properties'])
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
