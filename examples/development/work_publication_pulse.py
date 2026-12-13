"""Trusted local snapshot publication callback for isolated rehearsals."""


def publication_pulse(context, prior_snapshot: dict) -> dict:
    """Use the digest change only as a hint; reconcile rechecks under lock."""
    current = context.project.snapshots.get()
    if current["code_digest"] == prior_snapshot["code_digest"]:
        return {"outcome": "same-code"}
    return context.handle("driver_call", {"driver": "work_action",
                                          "request": {"action": "reconcile"}})
