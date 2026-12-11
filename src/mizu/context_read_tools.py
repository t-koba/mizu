"""Context workspace/execution/history dispatch: thin wrappers over their owners.

These eight methods own the Context side of history/result/diff/files reads
and of exec and experiment tool calls, including the shared exec/experiment
helper. They are mixed back into ``Context`` and referenced by its dispatch
table. Each operation keeps its existing explicit grant; no unrelated default
changes.
"""
from __future__ import annotations

from . import sandbox_operations, tool_results, workspace_reads


class ContextReadToolsMixin:
    def _op_result_read(self, args: dict) -> dict:
        return tool_results.read(self, args)

    def _op_input_history_list(self, args: dict) -> dict:
        from . import input_history as _history
        return _history.op_list(self, args)

    def _op_input_history_read(self, args: dict) -> dict:
        from . import input_history as _history
        return _history.op_read(self, args)

    def _op_diff(self, args: dict) -> dict:
        return workspace_reads.op_diff(self, args)

    def _op_files(self, args: dict) -> dict:
        return workspace_reads.op_files(self, args)

    def _op_exec_experiment(self, op: str, args: dict) -> dict:
        return sandbox_operations.exec_experiment(self, op, args)

    def _op_exec(self, args: dict) -> dict:
        return self._op_exec_experiment("exec", args)

    def _op_experiment(self, args: dict) -> dict:
        return self._op_exec_experiment("experiment", args)
