"""Context reads for the published snapshot note and report."""
from __future__ import annotations

from .errors import Denied
from .protocol import definitions, operation_allowed
from .report import previous as _previous_report


class ContextGrantReadToolsMixin:
    def _op_snapshot_note_read(self, args: dict) -> dict:
        try:
            record = self.project.snapshots.get()
        except Exception:
            record = None
        if not isinstance(record, dict):
            return {"snapshot": "", "state": ""}
        snapshot = record.get("id")
        note = record.get("state")
        maximum = definitions(self.config.deployment)["finish"][1]["properties"]["state"]["maxLength"]
        return {"snapshot": snapshot if isinstance(snapshot, str) else "",
                "state": note[:maximum] if isinstance(note, str) else ""}

    def _op_report_read(self, args: dict) -> dict:
        if not operation_allowed("report_read", self.role.capabilities, self.config.deployment):
            raise Denied("Report read requires the report grant")
        return {"previous_report": _previous_report(self.project)}
