"""Context dispatch for role research and input materialization."""
from __future__ import annotations

from . import materialize as _materialize
from . import role_state_ops


class ContextRoleToolsMixin:
    def _op_research_read(self, args: dict) -> dict:
        return role_state_ops.research_read(self, args)

    def _op_research(self, args: dict) -> dict:
        return role_state_ops.research(self, args)

    def _op_materialize(self, args: dict) -> dict:
        return _materialize.op_materialize(self, args)
