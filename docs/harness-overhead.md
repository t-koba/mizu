# Role-unit prompt and tool overhead

This is a read-only baseline of the static bytes a role unit can carry before
any task or conversation content. It was measured at commit
`4e7e61b9` with the development fixture from `tests/support.py`: one `worker`,
`reviewer`, `reporter` or `consult` context, the full `unit_prompts.prompt_for`
payload, and the canonical JSON of each declared tool definition. Bytes are
UTF-8 bytes; no tokenizer was run. The measurement changes no prompt, tool,
policy, runtime or cutover state.

## Results

| Role | Unit prompt | Top-level keys | Declared tools | Tool schema |
| --- | ---: | ---: | ---: | ---: |
| worker | 4,219 bytes | 30 | 24 | 26,176 bytes |
| reviewer | 3,535 bytes | 30 | 16 | 15,312 bytes |
| reporter | 3,538 bytes | 30 | 16 | 14,477 bytes |
| consult | 3,354 bytes | 29 | 7 | 7,130 bytes |

The worker prompt's largest fields are `unit` (1,591 bytes), the opening tool
name list (736), `published_snapshot` (286), `recent_snapshots` (214),
`ready_work` (166) and `work_order` (133). The largest worker tool definitions
are `work_items_transition` (5,860 bytes), `finish` (3,440), `queue_query`
(1,949), `queue_write` (1,612) and `work_items_create` (1,509). Across all roles
the project declares 43 tool definitions totaling 41,530 schema bytes; a role
receives only the subset its opening grants.

The fixture has no recorded provider token spend, so this report does not
estimate request cost or cache behavior. The live run records usage separately
when a provider returns it.

## Comparison with HarnessTax

The paper's measured cost drivers are prefix size, tool definitions that are
never called, subagent fan-out, output caps and compaction. This baseline
answers only the static-prefix and tool-definition-size part. The worker's
tool schema is about 6.2 times its unit-prompt bytes, and the reviewer's is
about 4.3 times; tool definitions are therefore the larger static component
for every measured role. The worker declares 24 tools and the consult role 7.
No call-frequency sample is available here, so this report cannot label any
definition unused, and it makes no claim about success or provider cost.

Subagent fan-out, output handling and compaction are not exercised by this
static fixture and remain unmeasured. The paper's caution applies: a smaller
prefix is evidence of lower input, not evidence of equal task success.

## Reproduce

The measurement is a bounded read of the development fixture:

```sh
PYTHONPATH=src:tests:src python3 - <<'PY'
import json
from support import Fixture
import mizu.unit_prompts as unit_prompts
from mizu import protocol

fixture = Fixture(methodName="runTest")
fixture.setUp()
try:
    sizes = {
        name: len(json.dumps(definition, ensure_ascii=False, sort_keys=True,
                             separators=(",", ":")).encode())
        for name, definition in protocol.DEFINITIONS.items()
    }
    for role in ("worker", "reviewer", "reporter", "consult"):
        prompt = unit_prompts.prompt_for(fixture.context(role))
        data = json.loads(prompt)
        tools = [tool.removeprefix("mizu_")
                 for tool in data["unit_tool_surface"]["tools"]]
        print(role, len(prompt.encode()), len(tools),
              sum(sizes[tool] for tool in tools))
finally:
    fixture.tearDown()
PY
```
