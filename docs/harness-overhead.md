# Role-unit prompt and tool overhead

This is a read-only baseline of the static bytes a role unit can carry before
any task or conversation content. It was measured at commit
`0f66c615` with the development fixture from `tests/support.py`: one `worker`,
`reviewer`, `reporter` or `consult` context, the full `unit_prompts.prompt_for`
payload, and the canonical JSON of each declared tool definition. Bytes are
UTF-8 bytes; no tokenizer was run. The measurement changes no prompt, tool,
policy, runtime or cutover state.

## Results

| Role | Unit prompt | Top-level keys | Declared tools | Tool schema |
| --- | ---: | ---: | ---: | ---: |
| worker | 2,343 bytes | 32 | 24 | 26,691 bytes |
| reviewer | 2,008 bytes | 31 | 16 | 15,292 bytes |
| reporter | 2,011 bytes | 31 | 16 | 14,831 bytes |
| consult | 1,802 bytes | 29 | 7 | 7,588 bytes |

The worker prompt's largest fields are `unit_tool_surface` (448 bytes),
`published_snapshot` (286), `recent_snapshots` (214), `work_order` (133),
`ready_work` (127) and `open_work_items` (92). The largest worker tool
definitions are `work_items_transition` (5,799 bytes), `finish` (3,856),
`queue_query` (1,914), `queue_write` (1,447) and `work_items_create` (1,356).
Across all roles the project declares 46 tool definitions totaling 46,032
schema bytes; a role receives only the subset its opening grants.

The fixture has no recorded provider token spend, so this report does not
estimate request cost or cache behavior. The live run records usage separately
when a provider returns it.

## Comparison with HarnessTax

The paper's measured cost drivers are prefix size, tool definitions that are
never called, subagent fan-out, output caps and compaction. This baseline
answers only the static-prefix and tool-definition-size part. The worker's
tool schema is about 11.4 times its unit-prompt bytes, and the reviewer's is
about 7.6 times; tool definitions are therefore the larger static component
for every measured role. The worker declares 24 tools and the consult role 7.
No call-frequency sample is available here, so this report cannot label any
definition unused, and it makes no claim about success or provider cost.

Subagent fan-out, output handling and compaction are not exercised by this
static fixture and remain unmeasured. The paper's caution applies: a smaller
prefix is evidence of lower input, not evidence of equal task success.

## Pairing overhead with quality

The table measures static bytes only. To relate harness overhead to quality, a
deployment records cost and outcome independently and joins them by unit:

- Cost belongs to the harness: per-unit usage as the provider reports it
  (requests, input and output tokens, wall time), per role and admitted unit,
  plus the check and CI runner time the unit dispatches.
- Quality belongs to the outcome: whether an independent reviewer later
  approved the change, requested changes, reverted it, or a follow-up unit was
  needed, recorded when that fact happens and never derived from cost, cache
  hits or prompt size.
- Report the pairs - cost per admitted unit, per published change and per
  approved change - stratified by role and task, and keep the label source
  outside the harness so a cheap unit is not called good because it was cheap.

Provider cache behavior is visible in usage records when returned, but a
smaller cached prefix is evidence of lower input, not of equal task success.

Admission probes hold `records.lock` shared, so simultaneous read-only
observers do not serialize on it while writers stay excluded. In a bounded
8-thread replay of the reviewer probe at commit `b0543df1`, 160 probes took
0.114 s with the shared lock against 0.134 s with an exclusive one (one probe
alone: about 0.3 ms). Thread timings are GIL-bound, so they understate the
cross-process effect, and no probe cost is attributed to review quality here.

## Reproduce

The measurement is a bounded read of the development fixture:

```sh
PYTHONPATH=src:tests:src python3 - <<'PY'
import json
from support import Fixture, TOOL_DEFINITIONS
import mizu.unit_prompts as unit_prompts

fixture = Fixture(methodName="runTest")
fixture.setUp()
try:
    sizes = {
        name: len(json.dumps(definition, ensure_ascii=False, sort_keys=True,
                             separators=(",", ":")).encode())
        for name, definition in TOOL_DEFINITIONS.items()
    }
    for role in ("worker", "reviewer", "reporter", "consult"):
        prompt = unit_prompts.prompt_for(fixture.context(role))
        data = json.loads(prompt)
        tools = [tool.removeprefix("mizu_")
                 for tool in data["unit_tool_surface"]["tools"]]
        print(role, len(prompt.encode()), len(data), len(tools),
              sum(sizes[tool] for tool in tools))
finally:
    fixture.tearDown()
PY
```
