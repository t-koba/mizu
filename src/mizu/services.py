"""Render service definitions from one schedule model; no in-process scheduler.

The schedule lives in configuration (`daemon` / `interval_seconds` /
`calendar` per role). This module only spells it for the platform's own
service manager: systemd user units on Linux, launchd plists on macOS, Task
Scheduler XML on Windows. Each emitter is pure text over the same inputs;
`system=` exists so tests cover all three spellings on any host. Nothing is
started or enabled here on any platform.

Due queue messages (``wake/<role>``), due waits, and
unobserved published-code changes for unscheduled ``on_change`` roles wake
roles before their next interval: systemd path units on Linux and WatchPaths
on macOS invoke `mizu run --event`, which admits only on something due for
that role and otherwise exits before any model use. Timers remain plain
`mizu run`. Task Scheduler
XML has no file trigger in this minimal schema, so
scheduled roles still dispatch events when their timer fires, while event-only
roles get a bounded poll task invoking `mizu run --event` at the role's
effective `event_poll_seconds` cadence (default 60 seconds). Linux/macOS
unscheduled event services retain fast file triggers and also reevaluate at
the effective `event_poll_seconds` cadence to recover missed notifications.
With opt-in `event_batch_seconds`, ordinary watched events stay on a periodic
`mizu run --event` trigger at exactly that cadence on all platforms, including
scheduled roles. A role that also declares wake rules gets a separate
rule-only trigger: supported file watches and the bounded `event_poll_seconds`
recovery cadence evaluate those rules without admitting ordinary events early.
This keeps the batch policy intact while a queue threshold can wake promptly.
Ordinary schedules remain unchanged. Persisted code state is rechecked;
routing and admission still govern whether a run starts.

Event triggers use systemd defaults with no trigger limit: admission is
state-based (`mizu run --event` exits before any model use when nothing is
due), so extra dispatches are cheap and a burst must not fail the trigger.
"""
from __future__ import annotations

import shutil
import subprocess
import sys
import tempfile
import plistlib
import xml.etree.ElementTree as ET
from pathlib import Path
from xml.sax.saxutils import escape as _escape

from . import platform as _platform, process
from .config import (
    Config,
    MEBIBYTE_BYTES,
    role_event_poll_seconds,
)
from .errors import Denied, LimitExceeded
from .fs import (atomic_write, digest, identifier, lock, mkdir, read_json, safe_read,
                 sync_dir, write_json)
from .project import Project

#: Mizu's per-file service-definition limit, not a platform-manager limit.
MAX_SERVICE_DEFINITION_BYTES = MEBIBYTE_BYTES

#: Definition file extensions each platform owns.
SERVICE_EXTENSIONS = {"linux": (".service", ".timer", ".path"), "macos": (".plist",), "windows": (".xml",)}


def read_service_definition(path: Path) -> bytes:
    """Read one definition under Mizu's size and no-follow safety contract."""
    return safe_read(path.parent, path.name, MAX_SERVICE_DEFINITION_BYTES)

#: Fixed systemd timer alignment settings; schedule cadence remains policy.
ACCURACY_SEC = "10s"
RANDOMIZED_DELAY_SEC = "15s"
#: The event service disables its own start limiter so an unsupported/edited
#: trigger can only cause sequential fast exits (admission exits before any
#: model use when nothing is due), never a start-limit-hit that stops
#: dispatching until reset by hand. The path trigger itself keeps systemd
#: defaults: a TriggerLimitBurst=1 floor fails the path unit on two writes
#: within the window and stops dispatching (observed 2026-10-09), so no
#: trigger limit is rendered here.
WINDOWS_RESTART_INTERVAL = "PT1M"
WINDOWS_RESTART_COUNT = 999
#: Bounded event reevaluation: Windows polls
#: unscheduled watched roles because it has no file trigger; Linux/macOS also
#: recover missed file notifications for unscheduled watched roles. All use
#: ``mizu run --event`` and skip cheaply when nothing is due. This cadence is
#: not a delivery deadline: a busy role or an admission gate can delay a run.

def quote(value: str) -> str:
    if any(c in value for c in ("\n", "\r", "\x00")):
        raise Denied("Newlines are not valid in service arguments")
    return '"' + value.replace("\\", "\\\\").replace('"', '\\"').replace("%", "%%").replace("$", "$$") + '"'


def _xml(value: str) -> str:
    if any(c in value for c in ("\n", "\r", "\x00")):
        raise Denied("Newlines are not valid in service arguments")
    return _escape(value)


def _command(config: Config, executable: Path) -> list[str]:
    """Service managers need not inherit the rendering process's environment."""
    return [str(executable), f"--deployment={config.deployment.__name__}",
            "--config", str(config.file)]


def _scheduled_roles(config: Config, project: Project, executable: Path):
    """Yield (name, role, base, args) for roles with a schedule.

    Schema/bounds: at most one of daemon/interval/calendar per role (enforced
    at load). Trust: config only. Retry: none. Evidence: unit names.
    Failure: none (unscheduled roles skipped).
    """
    for name in project.roles:
        role = config.roles[name]
        if not (role.daemon or role.interval_seconds or role.calendar):
            continue
        base = _role_base(project, name)
        args = [*_command(config, executable),
                "daemon" if role.daemon else "run", project.name, "--role", name]
        if not role.daemon:
            args.append("--service")
        yield name, role, base, args


def _role_base(project: Project, name: str) -> str:
    """Unit basename for one role (shared by scheduled and event-only units)."""
    return f"mizu-{len(project.name)}-{identifier(project.name)}-{identifier(name)}"


def check_runner_base(project_name: str) -> str:
    """Unit basename for a project's check-job runner (service/path/timer).

    Single source of truth for the generated check-runner unit names shared
    with the doctor diagnostic: the service, notification path and recovery
    timer are ``<base>.service``, ``<base>.path`` and ``<base>.timer``.
    """
    return f"mizu-{len(project_name)}-{project_name}-checks"


def check_runner_units(project_name: str) -> tuple[str, ...]:
    """Full generated check-runner unit set for one project on Linux."""
    base = check_runner_base(project_name)
    return (base + ".service", base + ".path", base + ".timer")


def event_watches(config: Config, project: Project) -> dict[str, list[str]]:
    """Event-trigger watch directories per watched role.

    Mechanism: a role that a declared queue wakes watches ``wake/``, where
    the kernel touches ``wake/<role>`` on a due append. Wait subscribers with
    check_job or direct source delivery watch the respective
    sources (``check-jobs``, ``waits``); file watches are only
    coarse wake hints and ``mizu run --event`` admits only on something due
    for that role. Unscheduled ``on_change`` roles additionally watch the
    published pointer (``current.json``). Roles subscribing to ``unit_failure``
    additionally watch other roles' exact failure-event files; their own
    failures never trigger self-routing. Daemon roles need no
    file trigger (their loop re-checks admission via should_run). Roles with
    none of these get no watch. Periodic discovery stays independent policy: timers and
    calendar entries keep their own schedules unchanged.
    """
    from .queue_facts import waking
    watches: dict[str, list[str]] = {}
    for name in project.roles:
        role = config.roles[name]
        if role.daemon or (not role.event_wakes and not role.wake_rules):
            continue  # Daemons recheck admission; unconfigured roles have no event route.
        scheduled = bool(role.interval_seconds or role.calendar)
        unscheduled_on_change = bool(role.on_change and not scheduled)
        paths = []
        if waking(config, name):
            paths.append(str(project.root / "wake"))
        paths.extend(str(project.root / "queues" / queue)
                     for queue in sorted({rule.queue for rule in role.wake_rules
                                          if rule.queue is not None}))
        if "wait" in role.event_wakes:
            source = config.wait_source
            if source and (path := source.watch_path(project.root, config.queues, role)):
                paths.append(str(path))
            if "check_job" in role.capabilities:
                paths.append(str(project.root / "check-jobs"))
        if "unit_failure" in role.event_wakes:
            # Watch only other sources. A failed unit's own event must not
            # become a self-trigger when its retained queue input is released.
            paths.extend(str(project.root / "health" / "events" / f"{source}.json")
                         for source in project.roles if source != name)
        if unscheduled_on_change or any(rule.event == "code" for rule in role.wake_rules):
            # Coarse published-code pointer: the persisted level state whose
            # change wakes ``mizu run --event``; admission still compares the
            # role's observed cursor against the published code digest.
            paths.append(str(project.root / "current.json"))
        if paths or role.wake_rules:
            watches[name] = paths
    return watches


def _wake_rule_paths(config: Config, project: Project, name: str,
                     event_paths: list[str]) -> list[str]:
    """Path hints for a rule-only trigger, limited to its declared sources."""
    role = config.roles[name]
    paths = {str(project.root / "queues" / rule.queue)
             for rule in role.wake_rules if rule.queue is not None}
    if any(rule.event is not None for rule in role.wake_rules):
        paths.update(event_paths)
    return sorted(paths)


def _render_systemd(config: Config, project: Project, executable: Path) -> dict[str, str]:
    result = {}
    watches = event_watches(config, project)
    for name, role, base, args in _scheduled_roles(config, project, executable):
        cleanup = [*_command(config, executable),
                   "cleanup", project.name, "--role", name]
        service = ["[Unit]", f"Description=Mizu {project.name} / {name}", "After=network-online.target",
                   "", "[Service]", "Type=exec", "UMask=0077", "KillMode=control-group", "Delegate=yes",
                   f"TimeoutStopSec={config.services.systemd_stop_timeout_seconds}", "ExecStart=" + " ".join(map(quote, args)),
                   "ExecStopPost=-" + " ".join(map(quote, cleanup)),
                   # These are expected operator/budget/lock outcomes, not service failures.
                   "SuccessExitStatus=69 75 76 77 78 130"]
        if role.daemon:
            service.extend(["Restart=on-failure", f"RestartSec={config.services.systemd_restart_delay_seconds}", "", "[Install]", "WantedBy=default.target"])
        result[base + ".service"] = "\n".join(service) + "\n"
        if role.daemon:
            continue
        timer = ["[Unit]", f"Description=Mizu schedule for {project.name} / {name}", "", "[Timer]",
                 f"Unit={base}.service", "Persistent=true", f"AccuracySec={ACCURACY_SEC}", f"RandomizedDelaySec={RANDOMIZED_DELAY_SEC}"]
        if role.interval_seconds:
            timer.extend(["OnBootSec=1min", f"OnUnitInactiveSec={role.interval_seconds}s"])
        else:
            timer.extend(f"OnCalendar=*-*-* {t}:00" + ("" if config.timezone == "local" else " " + config.timezone) for t in role.calendar)
        timer.extend(["", "[Install]", "WantedBy=timers.target"])
        result[base + ".timer"] = "\n".join(timer) + "\n"
    if any("check_job" in config.roles[name].capabilities for name in project.roles):
        base = check_runner_base(project.name)
        argv = [*_command(config, executable), "check-jobs", project.name]
        result[base + ".service"] = "\n".join([
            "[Unit]", f"Description=Mizu {project.name} sandbox checks", "StartLimitIntervalSec=0",
            "", "[Service]", "Type=oneshot", "UMask=0077", "Delegate=yes", "KillMode=control-group",
            "TimeoutStartSec=0", f"TimeoutStopSec={config.services.systemd_stop_timeout_seconds}",
            "ExecStart=" + " ".join(map(quote, argv)), ""])
        result[base + ".path"] = "\n".join([
            "[Unit]", f"Description=Mizu {project.name} check queue notification", "", "[Path]",
            f"PathChanged={project.root / 'check-jobs'}", f"Unit={base}.service", "",
            "[Install]", "WantedBy=default.target", ""])
        interval = config.services.check_recovery_interval_seconds
        result[base + ".timer"] = "\n".join([
            "[Unit]", f"Description=Mizu {project.name} unfinished check recovery", "", "[Timer]",
            f"OnBootSec={interval}s", f"OnUnitInactiveSec={interval}s", f"Unit={base}.service", "",
            "[Install]", "WantedBy=timers.target", ""])
    # One event-trigger path for every watched role (scheduled or event-only):
    # a trigger with nothing due exits cheaply via --event, so sharing the
    # rendering cannot miss a later fix in one copy.
    for name in sorted(watches):
        base = _role_base(project, name)
        cleanup = [*_command(config, executable),
                   "cleanup", project.name, "--role", name]
        event_base = base + "-event"
        event_args = [*_command(config, executable),
                      "run", project.name, "--role", name, "--event", "--service"]
        event_service = ["[Unit]", f"Description=Mizu event dispatch for {project.name} / {name}", "After=network-online.target",
                   "StartLimitIntervalSec=0",
                   "", "[Service]", "Type=oneshot", "UMask=0077", "KillMode=control-group", "Delegate=yes",
                   f"TimeoutStopSec={config.services.systemd_stop_timeout_seconds}", "ExecStart=" + " ".join(map(quote, event_args)),
                   "ExecStopPost=-" + " ".join(map(quote, cleanup)),
                   "SuccessExitStatus=69 75 76 77 78 130"]
        result[event_base + ".service"] = "\n".join(event_service) + "\n"
        role = config.roles[name]
        if role.event_batch_seconds is None and watches[name]:
            trigger = ["[Unit]", f"Description=Mizu event trigger for {project.name} / {name}", "",
                       "[Path]",
                       *(f"PathChanged={watch}" for watch in watches[name]),
                       f"Unit={event_base}.service", "", "[Install]", "WantedBy=default.target"]
            result[event_base + ".path"] = "\n".join(trigger) + "\n"
        if (role.event_batch_seconds is not None or role.wake_rules
                or not (role.interval_seconds or role.calendar or role.daemon)):
            # Rule evaluation needs a bounded timer for elapsed-age/interval
            # facts, plus path hints for queue and event changes.
            poll = role_event_poll_seconds(role)
            if role.event_batch_seconds is not None:
                poll = role.event_batch_seconds
            result[event_base + ".timer"] = "\n".join([
                "[Unit]", f"Description=Mizu event recovery for {project.name} / {name}",
                "", "[Timer]", f"OnBootSec={poll}s",
                f"OnUnitInactiveSec={poll}s", "AccuracySec=1s",
                f"Unit={event_base}.service", "", "[Install]", "WantedBy=timers.target", ""])
        if role.event_batch_seconds is not None and role.wake_rules:
            # Keep the configured event batch timer untouched. A second,
            # rule-only route lets queue thresholds bypass that cadence without
            # admitting ordinary queue/code/wait events on every path change.
            rule_base = base + "-wake-rule-event"
            rule_args = [*_command(config, executable),
                         "run", project.name, "--role", name, "--event",
                         "--wake-rule-only", "--service"]
            rule_service = ["[Unit]", f"Description=Mizu wake-rule dispatch for {project.name} / {name}",
                            "After=network-online.target", "StartLimitIntervalSec=0", "",
                            "[Service]", "Type=oneshot", "UMask=0077", "KillMode=control-group",
                            "Delegate=yes", f"TimeoutStopSec={config.services.systemd_stop_timeout_seconds}",
                            "ExecStart=" + " ".join(map(quote, rule_args)),
                            "ExecStopPost=-" + " ".join(map(quote, cleanup)),
                            "SuccessExitStatus=69 75 76 77 78 130"]
            result[rule_base + ".service"] = "\n".join(rule_service) + "\n"
            rule_paths = _wake_rule_paths(config, project, name, watches[name])
            if rule_paths:
                result[rule_base + ".path"] = "\n".join([
                    "[Unit]", f"Description=Mizu wake-rule queue trigger for {project.name} / {name}",
                    "", "[Path]", *(f"PathChanged={path}" for path in rule_paths),
                    f"Unit={rule_base}.service", "", "[Install]", "WantedBy=default.target", ""])
            rule_poll = role_event_poll_seconds(role)
            result[rule_base + ".timer"] = "\n".join([
                "[Unit]", f"Description=Mizu wake-rule recovery for {project.name} / {name}",
                "", "[Timer]", f"OnBootSec={rule_poll}s",
                f"OnUnitInactiveSec={rule_poll}s", "AccuracySec=1s",
                f"Unit={rule_base}.service", "", "[Install]", "WantedBy=timers.target", ""])
    return result


def _plist_args(args: list[str]) -> str:
    return "".join(f"    <string>{_xml(a)}</string>\n" for a in args)


def _render_launchd(config: Config, project: Project, executable: Path) -> dict[str, str]:
    result = {}
    watches = event_watches(config, project)
    for name, role, base, args in _scheduled_roles(config, project, executable):
        body = [f"  <key>Label</key><string>{base}</string>",
                "  <key>ProgramArguments</key>", "  <array>",
                _plist_args(args).rstrip("\n"), "  </array>"]
        if role.daemon:
            body.extend(["  <key>KeepAlive</key><true/>", "  <key>RunAtLoad</key><true/>"])
        elif role.interval_seconds:
            body.append(f"  <key>StartInterval</key><integer>{role.interval_seconds}</integer>")
        else:
            entries = "".join(
                f"    <dict><key>Hour</key><integer>{int(t[:2])}</integer>"
                f"<key>Minute</key><integer>{int(t[3:])}</integer></dict>\n" for t in role.calendar)
            body.extend(["  <key>StartCalendarInterval</key>", "  <array>",
                         entries.rstrip("\n"), "  </array>"])
        result[base + ".plist"] = ('<?xml version="1.0" encoding="UTF-8"?>\n'
                                   '<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" '
                                   '"http://www.apple.com/DTDs/PropertyList-1.0.dtd">\n'
                                   '<plist version="1.0">\n<dict>\n' + "\n".join(body) +
                                   '\n</dict>\n</plist>\n')
    # One event-trigger path for every watched role (scheduled or event-only).
    for name in sorted(watches):
        base = _role_base(project, name)
        event_base = base + "-event"
        event_args = [*_command(config, executable),
                      "run", project.name, "--role", name, "--event", "--service"]
        event_body = [f"  <key>Label</key><string>{event_base}</string>",
                      "  <key>ProgramArguments</key>", "  <array>",
                      _plist_args(event_args).rstrip("\n"), "  </array>"]
        role = config.roles[name]
        if role.event_batch_seconds is None and watches[name]:
            event_body.extend(["  <key>WatchPaths</key>", "  <array>",
                "".join(f"    <string>{_xml(watch)}</string>\n" for watch in watches[name]).rstrip("\n"),
                "  </array>"])
        if (role.event_batch_seconds is not None or role.wake_rules
                or not (role.interval_seconds or role.calendar or role.daemon)):
            # Rule evaluation needs bounded elapsed-fact checks, plus paths for queue/event changes.
            poll = role_event_poll_seconds(role)
            if role.event_batch_seconds is not None:
                poll = role.event_batch_seconds
            event_body.append(f"  <key>StartInterval</key><integer>{poll}</integer>")
        result[event_base + ".plist"] = ('<?xml version="1.0" encoding="UTF-8"?>\n'
                               '<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" '
                               '"http://www.apple.com/DTDs/PropertyList-1.0.dtd">\n'
                               '<plist version="1.0">\n<dict>\n' + "\n".join(event_body) +
                               '\n</dict>\n</plist>\n')
        if role.event_batch_seconds is not None and role.wake_rules:
            rule_base = base + "-wake-rule-event"
            rule_args = [*_command(config, executable), "run", project.name,
                         "--role", name, "--event", "--wake-rule-only", "--service"]
            rule_body = [f"  <key>Label</key><string>{rule_base}</string>",
                         "  <key>ProgramArguments</key>", "  <array>",
                         _plist_args(rule_args).rstrip("\n"), "  </array>",
                         f"  <key>StartInterval</key><integer>{role_event_poll_seconds(role)}</integer>"]
            rule_paths = _wake_rule_paths(config, project, name, watches[name])
            if rule_paths:
                rule_body.extend(["  <key>WatchPaths</key>", "  <array>",
                    "".join(f"    <string>{_xml(path)}</string>\n" for path in rule_paths).rstrip("\n"),
                    "  </array>"])
            result[rule_base + ".plist"] = ('<?xml version="1.0" encoding="UTF-8"?>\n'
                                   '<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" '
                                   '"http://www.apple.com/DTDs/PropertyList-1.0.dtd">\n'
                                   '<plist version="1.0">\n<dict>\n' + "\n".join(rule_body) +
                                   '\n</dict>\n</plist>\n')
    return result


def _windows_arguments(args: list[str]) -> str:
    for part in args:
        if any(c in part for c in ("\n", "\r", "\x00")):
            raise Denied("Newlines are not valid in service arguments")
    return _escape(subprocess.list2cmdline(args))


def _render_windows(config: Config, project: Project, executable: Path) -> dict[str, str]:
    # No file trigger in this minimal Task Scheduler schema: scheduled roles
    # still apply event admission when their timer fires (Engine.run checks
    # decisions and due waits on every dispatch); file-triggered wake before
    # the interval is provided where the platform supports it (systemd path,
    # launchd WatchPaths). Event-only roles (watched but unscheduled) get a
    # bounded poll task below invoking ``mizu run --event``; admission still
    # exits cheaply with no-event/unchanged when nothing is due.
    result = {}
    if executable.suffix.lower() in (".cmd", ".bat"):
        executable = executable.with_suffix("")
        if not executable.is_file():
            raise Denied("Windows service needs the Mizu Python entry point beside its command wrapper")
    zone_suffix = "+00:00" if config.timezone == "UTC" else ""
    for name, role, base, args in _scheduled_roles(config, project, executable):
        # Task Scheduler starts a real executable; mizu is a Python script.
        command, arguments = _xml(sys.executable), _windows_arguments(args)
        if role.daemon:
            trigger = "<LogonTrigger><Enabled>true</Enabled></LogonTrigger>"
            settings = ("<MultipleInstancesPolicy>IgnoreNew</MultipleInstancesPolicy>"
                        f"<RestartOnFailure><Interval>{WINDOWS_RESTART_INTERVAL}</Interval><Count>{WINDOWS_RESTART_COUNT}</Count></RestartOnFailure>")
        elif role.interval_seconds:
            trigger = (f"<TimeTrigger><StartBoundary>2026-01-01T00:00:00{zone_suffix}</StartBoundary>"
                       f"<Repetition><Interval>PT{role.interval_seconds}S</Interval>"
                       "<StopAtDurationEnd>false</StopAtDurationEnd></Repetition>"
                       "<Enabled>true</Enabled></TimeTrigger>")
            settings = "<MultipleInstancesPolicy>IgnoreNew</MultipleInstancesPolicy>"
        else:
            trigger = "".join(
                f"<CalendarTrigger><StartBoundary>2026-01-01T{t}:00{zone_suffix}</StartBoundary>"
                "<ScheduleByDay><DaysInterval>1</DaysInterval></ScheduleByDay>"
                "<Enabled>true</Enabled></CalendarTrigger>" for t in role.calendar)
            settings = "<MultipleInstancesPolicy>IgnoreNew</MultipleInstancesPolicy>"
        result[base + ".xml"] = (
            '<?xml version="1.0" encoding="UTF-8"?>\n'
            '<Task version="1.2" xmlns="http://schemas.microsoft.com/windows/2004/02/mit/task">\n'
            f"  <RegistrationInfo><Description>Mizu {project.name} / {name}</Description></RegistrationInfo>\n"
            f"  <Triggers>{trigger}</Triggers>\n"
            '  <Principals><Principal id="Author"><LogonType>InteractiveToken</LogonType>'
            "<RunLevel>LeastPrivilege</RunLevel></Principal></Principals>\n"
            f"  <Settings>{settings}<ExecutionTimeLimit>PT0S</ExecutionTimeLimit><DisallowStartIfOnBatteries>false</DisallowStartIfOnBatteries>"
            "<StopIfGoingOnBatteries>false</StopIfGoingOnBatteries></Settings>\n"
            f'  <Actions Context="Author"><Exec><Command>{command}</Command>'
            f"<Arguments>{arguments}</Arguments></Exec></Actions>\n"
            "</Task>\n")
    # Event-only fallback: no file trigger on Windows, so watched roles without
    # a schedule poll with ``mizu run --event`` at the role's effective
    # `event_poll_seconds` cadence (default 60 seconds).
    # Opt-in batching also gives scheduled roles an independent event task;
    # daemon roles need no poll (their loop rechecks admission).
    watches = event_watches(config, project)
    scheduled_names = {name for name, _, _, _ in _scheduled_roles(config, project, executable)}
    for name in sorted(watches):
        role = config.roles[name]
        if name in scheduled_names and role.event_batch_seconds is None and not role.wake_rules:
            continue
        if role.daemon:
            continue
        poll = role_event_poll_seconds(role)
        if role.event_batch_seconds is not None:
            poll = role.event_batch_seconds
        base = _role_base(project, name)
        event_base = base + "-event"
        event_args = [*_command(config, executable),
                      "run", project.name, "--role", name, "--event", "--service"]
        command, arguments = _xml(sys.executable), _windows_arguments(event_args)
        trigger = (f"<TimeTrigger><StartBoundary>2026-01-01T00:00:00{zone_suffix}</StartBoundary>"
                   f"<Repetition><Interval>PT{poll}S</Interval>"
                   "<StopAtDurationEnd>false</StopAtDurationEnd></Repetition>"
                   "<Enabled>true</Enabled></TimeTrigger>")
        settings = "<MultipleInstancesPolicy>IgnoreNew</MultipleInstancesPolicy>"
        result[event_base + ".xml"] = (
            '<?xml version="1.0" encoding="UTF-8"?>\n'
            '<Task version="1.2" xmlns="http://schemas.microsoft.com/windows/2004/02/mit/task">\n'
            f"  <RegistrationInfo><Description>Mizu event poll for {project.name} / {name}</Description></RegistrationInfo>\n"
            f"  <Triggers>{trigger}</Triggers>\n"
            '  <Principals><Principal id="Author"><LogonType>InteractiveToken</LogonType>'
            "<RunLevel>LeastPrivilege</RunLevel></Principal></Principals>\n"
            f"  <Settings>{settings}<ExecutionTimeLimit>PT0S</ExecutionTimeLimit><DisallowStartIfOnBatteries>false</DisallowStartIfOnBatteries>"
            "<StopIfGoingOnBatteries>false</StopIfGoingOnBatteries></Settings>\n"
            f'  <Actions Context="Author"><Exec><Command>{command}</Command>'
            f"<Arguments>{arguments}</Arguments></Exec></Actions>\n"
            "</Task>\n")
        if role.event_batch_seconds is not None and role.wake_rules:
            rule_poll = role_event_poll_seconds(role)
            rule_base = _role_base(project, name) + "-wake-rule-event"
            rule_args = [*_command(config, executable), "run", project.name,
                         "--role", name, "--event", "--wake-rule-only", "--service"]
            rule_command, rule_arguments = _xml(sys.executable), _windows_arguments(rule_args)
            rule_trigger = (f"<TimeTrigger><StartBoundary>2026-01-01T00:00:00{zone_suffix}</StartBoundary>"
                            f"<Repetition><Interval>PT{rule_poll}S</Interval>"
                            "<StopAtDurationEnd>false</StopAtDurationEnd>"
                            "<Enabled>true</Enabled></TimeTrigger>")
            result[rule_base + ".xml"] = (
                '<?xml version="1.0" encoding="UTF-8"?>\n'
                '<Task version="1.2" xmlns="http://schemas.microsoft.com/windows/2004/02/mit/task">\n'
                f"  <RegistrationInfo><Description>Mizu wake-rule poll for {project.name} / {name}</Description></RegistrationInfo>\n"
                f"  <Triggers>{rule_trigger}</Triggers>\n"
                '  <Principals><Principal id="Author"><LogonType>InteractiveToken</LogonType>'
                "<RunLevel>LeastPrivilege</RunLevel></Principal></Principals>\n"
                f"  <Settings>{settings}<ExecutionTimeLimit>PT0S</ExecutionTimeLimit><DisallowStartIfOnBatteries>false</DisallowStartIfOnBatteries>"
                "<StopIfGoingOnBatteries>false</StopIfGoingOnBatteries></Settings>\n"
                f'  <Actions Context="Author"><Exec><Command>{rule_command}</Command>'
                f"<Arguments>{rule_arguments}</Arguments></Exec></Actions>\n"
                "</Task>\n")
    return result


def render(config: Config, project: Project, executable: Path, *, system: str | None = None) -> dict[str, str]:
    """Render service definitions for one platform. `system=` selects the
    spelling explicitly so tests cover all three on any host."""
    executable = executable.resolve()
    name = system or _platform.SYSTEM
    if name in ("macos", "windows") and any(config.roles[r].calendar for r in project.roles):
        supported = ("local", "UTC") if name == "windows" else ("local",)
        if config.timezone not in supported:
            raise Denied(f"{name} calendar supports {supported}; IANA schedules require Linux")
    if name == "windows":
        for r in project.roles:
            interval = config.roles[r].interval_seconds
            if interval and not 60 <= interval <= 31 * 86400:
                raise Denied("Windows task repetition must be between 60 seconds and 31 days")
    if name == "macos":
        return _render_launchd(config, project, executable)
    if name == "windows":
        return _render_windows(config, project, executable)
    if name != "linux":
        raise Denied(f"Unsupported service platform: {name}")
    return _render_systemd(config, project, executable)


_ENABLE_NOTES = {
    "linux": "Nothing was started or enabled. Review units, then daemon-reload and enable explicitly.",
    "macos": ("Nothing was started or enabled. Review plists, then "
              "`launchctl bootstrap gui/$UID <file>.plist` explicitly."),
    "windows": ("Nothing was started or enabled. Review task files, then "
                "`schtasks /Create /TN <name> /XML <file>.xml` explicitly."),
}


def install(config: Config, project: Project, executable: Path, destination: Path | None = None,
            *, system: str | None = None) -> dict:
    name = system or _platform.SYSTEM
    if name not in SERVICE_EXTENSIONS:
        raise Denied(f"Unsupported service platform: {name}")
    directory = destination or _platform.service_dir(name)
    mkdir(directory)
    units = render(config, project, executable, system=name)
    if not units:
        raise Denied("No role has daemon/interval/calendar/event subscription/unscheduled on_change; nothing to install")
    owner_name = ".mizu-" + digest(project.name.encode())[:24]
    owner = directory / (owner_name + ".json")
    pending_path = directory / (owner_name + ".pending.json")
    encoded_units = {unit: content.encode() for unit, content in units.items()}
    if any(len(data) > MAX_SERVICE_DEFINITION_BYTES for data in encoded_units.values()):
        raise LimitExceeded("Generated service definition exceeds Mizu's 1 MiB per-file limit")
    expected_files = {unit: digest(data) for unit, data in encoded_units.items()}
    verification = "not_run: native validator unavailable"
    with lock(directory / ".mizu-services.lock"):
        previous = read_json(owner, {})
        if previous and (previous.get("project") != project.name or previous.get("system") != name):
            raise Denied("Service ownership record conflicts")
        owned = previous.get("files", {})
        if not isinstance(owned, dict) or any(Path(unit).name != unit or "\\" in unit or unit in (".", "..") for unit in owned):
            raise Denied("Invalid service ownership inventory")
        pending_active = pending_path.exists() or pending_path.is_symlink()
        if pending_path.is_symlink() or (pending_active and not pending_path.is_file()):
            raise Denied("Invalid pending service installation")
        pending_files = {}
        if pending_active:
            pending = read_json(pending_path, None)
            if (
                type(pending) is not dict
                or set(pending) != {"schema", "project", "system", "previous_files", "files"}
                or type(pending.get("schema")) is not int
                or pending["schema"] != 1
                or pending.get("project") != project.name
                or pending.get("system") != name
                or owned not in (pending.get("previous_files"), expected_files)
                or pending.get("files") != expected_files
            ):
                raise Denied("Interrupted service install must be retried with the same definitions")
            pending_files = pending["files"]
        # Only this durable pre-write record authorizes recovery of a definition
        # that was not in the previous ownership inventory.
        for unit, sha in owned.items():
            if Path(unit).name != unit or Path(unit).suffix not in SERVICE_EXTENSIONS[name]:
                raise Denied("Invalid owned service path")
            path = directory / unit
            if path.is_symlink() or (path.exists() and not path.is_file()):
                raise Denied("Owned service definition changed; review before replacing: " + unit)
            if path.exists():
                current = digest(read_service_definition(path))
                if current != sha and current != pending_files.get(unit):
                    raise Denied("Owned service definition changed; review before replacing: " + unit)
        for unit in units:
            path = directory / unit
            if path.is_symlink():
                raise Denied("Refusing to overwrite an unowned definition: " + unit)
            if path.exists() and unit not in owned and (
                not path.is_file() or not pending_active
                or digest(read_service_definition(path)) != pending_files.get(unit)
            ):
                raise Denied("Refusing to overwrite an unowned definition: " + unit)
        with tempfile.TemporaryDirectory(prefix=".mizu-services-", dir=directory) as tmp:
            stage = Path(tmp)
            for unit in units:
                atomic_write(stage / unit, encoded_units[unit])
            if name == "linux":
                analyzer = shutil.which("systemd-analyze")
                if analyzer:
                    try:
                        result = process.run(
                            [analyzer, "verify", *(str(stage / u) for u in sorted(units))],
                            timeout=config.services.systemd_verify_timeout_seconds,
                            maximum=config.limits.output_bytes)
                    except (OSError, subprocess.SubprocessError) as exc:
                        raise Denied(f"Unit verification could not run: {exc}") from exc
                    if (result.reason != "exited" or type(result.exit_code) is not int
                            or result.survivors):
                        raise Denied(f"Unit verification did not complete: {result.reason}")
                    if result.exit_code:
                        raise Denied("Generated units failed verification: " + result.stderr[-2000:])
                    verification = "pass"
            else:
                for content in units.values():
                    plistlib.loads(content.encode()) if name == "macos" else ET.fromstring(content)
                verification = "syntax-pass; native registration not_run"
            if not pending_active:
                write_json(pending_path, {
                    "schema": 1, "project": project.name, "system": name,
                    "previous_files": owned, "files": expected_files,
                })
            for unit, content in units.items():
                atomic_write(directory / unit, content.encode())
            for stale in owned.keys() - units.keys():
                (directory / stale).unlink(missing_ok=True)
            write_json(owner, {"project": project.name, "system": name,
                               "files": expected_files,
                               "timezone": config.timezone if name == "linux" or (name == "windows" and config.timezone == "UTC") else "OS local"})
            pending_path.unlink(missing_ok=True)
            sync_dir(directory)
    if name == "linux":
        triggered = ({unit[:-len(".timer")] for unit in units if unit.endswith(".timer")} |
                     {unit[:-len(".path")] for unit in units if unit.endswith(".path")})
        start = [unit for unit in units if unit.endswith((".timer", ".path")) or
                 (unit.endswith(".service") and unit[:-8] not in triggered)]
    else:
        start = sorted(units)
    return {"system": name, "directory": str(directory), "written": sorted(units), "enable_units": sorted(start),
            "verification": verification,
            "timezone": config.timezone if name == "linux" or (name == "windows" and config.timezone == "UTC") else "OS local",
            "note": _ENABLE_NOTES[name]}
