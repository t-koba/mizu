"""Isolated rehearsal only: report complete retained catalog smoke ownership."""
import json
from pathlib import Path
import sys
import tomllib

if __name__ == "__main__":
    if not (sys.flags.isolated and sys.flags.no_site):
        sys.exit("Use the isolated smoke ownership command")
    HERE = Path(__file__).resolve().parent
    sys.dont_write_bytecode = True
    sys.path.extend((str(HERE.parents[1] / "src"), str(HERE)))

from convert_work import SCHEMA_FILE, check_work_policy
from verify_work_conversion import Parser, add_page_arguments, smoke_owner_provider
from mizu.config import load
from mizu.fs import identifier
from mizu.kernel.drivers import _loads, MAX_BYTES_MAX
from mizu.kernel.queues import parse_queues
from mizu.smoke_retention import Metadata


def scan(request, *, pages, history_pages):
    context = request["context"]
    fields = {"config_file", "project", "project_root", "provider"}
    staged = "restore_stage" in context
    if staged:
        fields.add("restore_stage")
    if (set(request) != {"context"}
            or set(context) != fields
            or not Path(context["config_file"]).is_absolute()):
        raise ValueError
    config = load(Path(context["config_file"]))
    root = config.data / "projects" / identifier(context["project"])
    if (context["provider"] not in config.smoke_ownership
            or str(config.file) != context["config_file"] or str(root) != context["project_root"]):
        raise ValueError
    if staged:
        root = Path(context["restore_stage"])
    if root.resolve(strict=True) != root or not (root / "project.toml").is_file():
        raise ValueError
    expected = parse_queues(tomllib.loads(SCHEMA_FILE.read_text(encoding="utf-8"))["queues"])
    check_work_policy(root, config.queues.get("work"), expected["work"], ownership=True)
    for name in ("work_open_requests", "work_open_results", "work_wait_results",
                 "work_wait_result_acks", "work_catalog", "work_catalog_activations",
                 "work_catalog_activation_aborts", "work_catalog_retirements"):
        if config.queues.get(name) != expected[name]:
            raise ValueError
    provider = smoke_owner_provider(config, pages=pages, history_pages=history_pages, staged=staged)
    owners = provider(Metadata(config.data), root)
    return {"context": context, "complete": True,
            "owners": [{"item": item, "refs": refs, "wait_refs": wait}
                       for item, refs, wait in owners]}


if __name__ == "__main__":
    try:
        parser = Parser(allow_abbrev=False, add_help=False)
        add_page_arguments(parser)
        args = parser.parse_args()
        raw = sys.stdin.buffer.read(MAX_BYTES_MAX + 2)
        if len(raw) > MAX_BYTES_MAX + 1:
            raise ValueError
        print(json.dumps(scan(_loads(raw.decode("utf-8")), **vars(args)), separators=(",", ":")))
    except Exception:
        sys.exit("Cannot establish complete catalog smoke ownership")
