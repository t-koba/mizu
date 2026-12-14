"""Context reads for the published snapshot note, work order and report."""
from __future__ import annotations

from .errors import Denied
from .protocol import DEFINITIONS, operation_allowed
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
        maximum = DEFINITIONS["finish"][1]["properties"]["state"]["maxLength"]
        return {"snapshot": snapshot if isinstance(snapshot, str) else "",
                "state": note[:maximum] if isinstance(note, str) else ""}

    def _op_work_order_read(self, args: dict) -> dict:
        if not operation_allowed("work_order_read", self.role.capabilities):
            raise Denied("Work-order read requires the work_order grant")
        from mizu_development.work_tools import check_request
        check_request(self, "work_order_read", args)
        from . import work_order
        return work_order.projection_for(self)

    def _op_report_read(self, args: dict) -> dict:
        if not operation_allowed("report_read", self.role.capabilities):
            raise Denied("Report read requires the report grant")
        return {"previous_report": _previous_report(self.project)}
