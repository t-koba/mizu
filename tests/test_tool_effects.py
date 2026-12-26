from dataclasses import replace
import json

from mizu.config import load
from mizu.errors import ConfigError
from mizu.protocol import finish_definition, tool_definitions
from support import Fixture, HOLDER_ATTESTATION, completion_table


class ToolEffectTests(Fixture):
    def test_appends_verbatim_only_to_the_named_tool(self):
        statement = '  Warm the café cache for "offline" builds.  '
        with self.file.open('a', encoding='utf-8') as stream:
            stream.write(f'\n[tool_effects]\nmaterialize = {json.dumps(statement, ensure_ascii=False)}\n'
                         'unknown_tool = "This operation is not advertised."\n')
        config = load(self.file)
        capabilities = ("materialize", "read")
        defined = {t["operation"]: t for t in tool_definitions(capabilities, config=config)}
        base = {t["operation"]: t for t in tool_definitions(capabilities)}
        effect, other = defined["materialize"], defined["read"]
        base_effect, base_other = base["materialize"], base["read"]
        self.assertEqual(effect, {**base_effect, "description": base_effect["description"] + "\n\n" + statement})
        self.assertEqual(other, base_other)
        self.assertEqual([t for t in tool_definitions(("read",), config=config)
                          if t["operation"] != "snapshot_note_read"], [base_other])

    def test_effects_preserve_child_routing_and_completion_policy(self):
        self.assertEqual(self.config.tool_effects, {})
        role = self.config.roles["worker"]
        policy = completion_table()
        override = replace(self.config.completion_evidence, by_role={role.name: HOLDER_ATTESTATION})
        operations = ("consult", "delegate", "work_items_transition")

        def manuals(config):
            return {t["operation"]: t for t in tool_definitions(operations, role=role, config=config)}

        for config, selected in ((self.config, policy["default"]),
                                 (replace(self.config, completion_evidence=override), HOLDER_ATTESTATION)):
            base = manuals(config)
            self.assertIn("Default role: consult.", base["child"]["description"])
            self.assertNotIn("roles", base["child"]["inputSchema"]["required"])
            self.assertIn("Explicit roles required.", base["child"]["description"])
            manual = base["work_items_transition"]["description"]
            self.assertEqual(json.loads(manual.partition("\n\nYour done policy: ")[2]), {
                "id": selected, "maximum_evidence_bytes": policy["maximum_evidence_bytes"],
                **policy["policies"][selected]})
            effects = dict.fromkeys(("child", "work_items_transition"), "Record the result.")
            decorated = manuals(replace(config, tool_effects=effects))
            for name, statement in effects.items():
                self.assertEqual(decorated[name], {**base[name],
                    "description": base[name]["description"] + "\n\n" + statement})

    def test_appends_to_role_specific_finish_description(self):
        statement = "The operator uses this finish result."
        with self.file.open('a', encoding='utf-8') as stream:
            stream.write(f'\n[tool_effects]\nfinish = {json.dumps(statement)}\n')
        role = replace(self.config.roles["consult"], finish_outcomes=("done",))
        [finish] = [t for t in tool_definitions(("finish",), role=role, config=load(self.file))
                    if t["operation"] == "finish"]
        description, schema = finish_definition(role.finish_outcomes, config=load(self.file), role=role)
        self.assertEqual(finish["description"], description + "\n\n" + statement)
        self.assertEqual(finish["inputSchema"], schema)

    def test_invalid_tool_effects_are_rejected_on_load(self):
        original = self.file.read_text(encoding='utf-8')
        invalid = ['tool_effects = []\n', 'tool_effects = 1\n',
                   'tool_effects = [{ materialize = "text" }]\n',
                   '[tool_effects]\n"" = "text"\n']
        invalid += [f'[tool_effects]\nmaterialize = {json.dumps(value)}\n'
                    for value in (False, [], {}, '', 'x' * 1025, '\0', '\t', '\n', '\x1b', '\x7f', '\x9b')]
        for snippet in invalid:
            with self.subTest(setting=snippet[:80]):
                self.file.write_text(snippet + '\n' + original, encoding='utf-8')
                with self.assertRaisesRegex(ConfigError, 'tool_effects'):
                    load(self.file)
