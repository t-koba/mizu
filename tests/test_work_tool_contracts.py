"""Deployment narrowing must survive both dispatch paths."""
from dataclasses import replace
from unittest.mock import patch

from support import Fixture
from mizu.config import load
from mizu.errors import ConfigError, Denied
from mizu.project import Project
from mizu.protocol import DEFINITIONS, grant_aware_definition, tool_definitions
from mizu_development import creation, work_protocol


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
        self.assertIsNone(installed.work_writer)
        self.assertEqual(installed.blocked_work, "work_history")
        for bad in ('', 'source = "work"', 'source = "work_history"\nexec = {}',
                    'source = "work_history"\nblocked_work = "work_items"',
                    'source = "work_history"\nwork_items_create.required = ["title"]',
                    'source = "work_history"\nwriter = ""', 'source = "work_history"\nwriter = {}'):
            self.file.write_text(text[:start] + '[work_tools]\n' + bad + text[end:])
            with self.subTest(bad=bad), self.assertRaisesRegex(ConfigError, 'work_tools'):
                load(self.file)
        self.file.write_text(text[:start] + '[work_tools]\nsource = "work_history"\nwriter = "work_action"\n' + text[end:])
        self.assertEqual(load(self.file).work_writer, "work_action")
        self.file.write_text(text[:start] + '[work_tools]\nsource = "work_history"\nblocked_work = "work"\n' + text[end:])
        self.assertEqual(load(self.file).blocked_work, "work")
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
        kinds = (tools['work_items_transition']['inputSchema']['properties']['wait']
                 ['properties']['kind']['enum'])
        self.assertEqual(kinds, ['ci'])
        kinds.append('object_resolved')  # A listing cannot mutate the loaded contract.
        self.assertEqual((DEFINITIONS['work_items_transition'][1]['properties']['wait']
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

    def test_work_order_read_without_history(self):
        from mizu_development import work_order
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
        ctx = self.context()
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

    def writer_context(self):
        self.config = replace(self.config, work_writer="work_action")
        self.project = Project(self.config, self.project.name)
        return self.context()

    def writer_record(self, payload, actor="worker", **changes):
        request = payload["request"]
        record = creation.direct(
            request["item"], None, actor=actor,
            idempotency_key=request["idempotency_key"], title=request["title"],
            origin=request.get("origin"),
            description=request.get("description", creation.DESCRIPTION_UNSET),
            scope=request.get("scope", creation.SCOPE_UNSET),
            smoke_refs=request.get("smoke_refs"),
            source_refs=request.get("source_refs"))
        return {"record": {**record, **changes}}

    def test_configured_writer_produces_the_creation_seed(self):
        context = self.writer_context()
        seen = []

        def writer(_context, payload):
            seen.append(payload["request"])
            return self.writer_record(payload)

        with patch("mizu.driver_tools.op_driver_call", writer):
            result = context.handle("work_items_create", {
                "idempotency_key": "writer-create", "title": "Written",
                "origin": "insight:1", "description": "Body", "scope": "Scope"})
        self.assertTrue(result["created"])
        seed = result["record"]["work_item"]
        self.assertEqual((seen[0]["item"], seen[0]["idempotency_key"]),
                         (seed["id"], "writer-create"))
        self.assertNotIn("actor", seen[0])
        self.assertEqual((seen[0]["title"], seen[0]["origin"],
                          seen[0]["description"], seen[0]["scope"]),
                         ("Written", "insight:1", "Body", "Scope"))
        self.assertEqual(self.project.work_items.current(seed["id"]), seed)

    def test_configured_writer_foreign_or_forged_creation_record_is_refused(self):
        context = self.writer_context()
        args = {"idempotency_key": "writer-create", "title": "Written"}

        def changed(payload, **seed_changes):
            record = self.writer_record(payload)["record"]
            return {"record": {**record, "work_item": {**record["work_item"], **seed_changes}}}

        def bound(payload, **record_changes):
            record = self.writer_record(payload)["record"]
            return {"record": {**record, **record_changes}}

        cases = (
            lambda _c, p: changed(p, id="wi_" + "0" * 32),
            lambda _c, p: changed(p, rev=2),
            lambda _c, p: changed(p, title="Other"),
            lambda _c, p: changed(p, description="Unrequested"),
            lambda _c, p: bound(p, actor="reviewer"),
            lambda _c, p: bound(p, idempotency_key="other"),
            lambda *_: {},
            lambda *_: {"record": "not a record"},
        )
        for bad in cases:
            with self.subTest(bad=bad), patch("mizu.driver_tools.op_driver_call", bad), \
                    self.assertRaises(Denied):
                context.handle("work_items_create", args)
            with self.assertRaises(Denied):
                self.project.work_items.current(creation.create_id("worker", args["idempotency_key"]))

    def test_configured_writer_creation_replay_keeps_the_committed_seed(self):
        context = self.writer_context()
        args = {"idempotency_key": "writer-create", "title": "Written"}
        with patch("mizu.driver_tools.op_driver_call", lambda _c, p: self.writer_record(p)):
            first = context.handle("work_items_create", args)

        def other(_context, payload):
            record = self.writer_record(payload)["record"]
            return {"record": {**record, "work_item": {**record["work_item"], "title": "Replaced"}}}

        with patch("mizu.driver_tools.op_driver_call", other):
            second = context.handle("work_items_create", args)
        self.assertFalse(second["created"])
        self.assertEqual(second["record"], first["record"])

    def test_creation_stays_native_without_a_writer(self):
        context = self.context()
        with patch("mizu.driver_tools.op_driver_call", side_effect=AssertionError("native")):
            result = context.handle("work_items_create", {
                "idempotency_key": "native-create", "title": "Native"})
        self.assertTrue(result["created"])
        self.assertEqual(result["record"]["work_item"]["title"], "Native")
