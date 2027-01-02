"""Errors with stable, shell-friendly exit codes."""


class MizuError(Exception):
    code = 1


class ConfigError(MizuError):
    code = 78


class Busy(MizuError):
    code = 75


class Denied(MizuError):
    code = 77


class PublicationUncertain(MizuError, OSError):
    """A Mizu and filesystem error for a visible, not durably confirmed destination."""


class MissingPublicationReceipt(Denied):
    """An exact publication proof is absent or incomplete, never valid authority."""


class MissingPublicationPrerequisite(MissingPublicationReceipt):
    """A product receipt exists but its required intent or dispatch is absent.

    ``partial_receipt`` is validated content for historical binding checks only;
    it is never a complete publication proof or authority.
    """

    def __init__(self, message, *, partial_receipt=None):
        super().__init__(message)
        self.partial_receipt = partial_receipt


class SnapshotConflict(MizuError):
    """Publication lost a parent compare-and-swap; recapture or merge before retry."""
    code = 75


class LimitExceeded(MizuError):
    code = 69


class CaptureLimitExceeded(LimitExceeded):
    """A workspace file or bound prevents the snapshot capture.

    The message names the path, the size or the count that tripped the
    bound, so the role that owns the workspace can act on the cause.
    """


class RunDeadlineExceeded(LimitExceeded):
    """Wall or deadline wrap-up ended without a seal; bounded, not a fault."""


class DeadlineWrapUp(LimitExceeded):
    """Enter the existing wrap-up allowance before the wall expires."""


class RequestYieldExceeded(LimitExceeded):
    """Local request wrap-up exhausted; preserve work without counting a fault."""


class ToolYieldExceeded(LimitExceeded):
    """Local tool wrap-up exhausted; preserve work without counting a fault."""


class DrainYieldExceeded(LimitExceeded):
    """Explicit drain wrap-up ended without a seal; bounded, not a fault."""


class AuthorityGrantMismatch(ConfigError):
    """Durable grant authority changed mid-run; bounded, not a fault."""


class DurableRecoveryRefused(ConfigError):
    """A recorded durable submission cannot be resumed under this request."""


class InfraExceeded(LimitExceeded):
    """Deferrable infrastructure limit: daily budget or disk reserve.

    A subclass of ``LimitExceeded`` so existing ``except LimitExceeded``
    admission handling still catches it, while the consecutive-failure
    brake can distinguish it from model/local bound faults by type alone
    (no message parsing). Only budget/disk guards raise this; engine
    event-stream bounds, RPC deadlines and file-count/snapshot bounds
    stay plain ``LimitExceeded`` and still count toward the brake.
    Expected local wrap-up exhaustion has its own typed bounded errors.
    """


class Cancelled(MizuError):
    code = 130


class ProtocolError(MizuError):
    code = 76


class MissingFinish(MizuError):
    """A normally settled managed turn exhausted its configured finish follow-ups."""
    def __init__(self, *, configured: int, used: int, counts_as_failure: bool):
        self.evidence = {"configured_followups": configured, "used_followups": used,
                         "exhausted": True, "counts_as_failure": counts_as_failure}
        super().__init__(f"Managed turn returned without mizu_finish after {used} follow-up(s)")


class ModelFailure(ProtocolError):
    """A reported engine/model execution failure, distinct from local invariants.

    Only fields supplied by the adapter are retained; message text is never
    parsed to invent status codes or recovery times. No credentials/headers.
    """
    def __init__(self, source, *, kind=None, code=None, message='', retry_at=None, details=None):
        import math
        self.evidence = {'source': str(source)[:64],
                         'kind': str(kind)[:128] if kind is not None else None,
                         'code': code if type(code) in (str, int) else None,
                         'message': str(message)[:4000], 'retry_at': None}
        if isinstance(self.evidence['code'], str):
            self.evidence['code'] = self.evidence['code'][:256]
        if type(retry_at) in (int, float) and 0 <= retry_at <= 253402300799 and math.isfinite(retry_at):
            self.evidence['retry_at'] = retry_at
        if isinstance(details, dict):
            from .fs import canonical
            try:
                if len(canonical(details)) <= 16384:
                    self.evidence['details'] = details
            except (TypeError, ValueError, RecursionError):
                pass
        super().__init__(self.evidence['message'])
