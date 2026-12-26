"""Provision the example observation routes for a fresh private config."""
import json
import sys
import tomllib
from pathlib import Path

from mizu.errors import ConfigError, MizuError
from mizu.fs import atomic_write, safe_read


def observations(root: Path, directory: Path, template: str) -> str:
    example = root / "examples/development"
    queues = (example / "observation_queues.toml").read_text(encoding="utf-8")
    drivers = (example / "observation_drivers.toml").read_text(encoding="utf-8")
    # Resolve only shipped observation programs. Provider-adapter examples
    # stay commented out; an operator must supply those commands explicitly.
    for name, driver in tomllib.loads(drivers)["drivers"].items():
        program = f"{name}_driver.py"
        command = ["python3", f"examples/development/drivers/{program}"]
        if driver.get("command") != command or drivers.count(json.dumps(command)) != 1:
            raise ConfigError(f"Unexpected example driver command for {name}")
        data = (example / "drivers" / program).read_bytes()
        target = directory / "drivers" / program
        if target.parent.is_symlink():
            raise ConfigError("Expected a private drivers directory, not a symlink")
        if target.exists():
            try:
                matches = safe_read(directory, f"drivers/{program}", len(data)) == data
            except (MizuError, OSError):
                matches = False
            if not matches:
                raise ConfigError(f"Cannot enable existing {program}: expected the reviewed driver copy")
        else:
            atomic_write(target, data, exclusive=True)
        drivers = drivers.replace(json.dumps(command), json.dumps([sys.executable, str(target)], ensure_ascii=False))
    template = template.replace('ci_wake_queue = ""', 'ci_wake_queue = "ci_wake_observations"', 1)
    return f"{template}\n{queues}\n{drivers}"
