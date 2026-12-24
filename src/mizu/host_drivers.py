"""Host invocation seam for configured kernel observation drivers.

A driver without role grants is host-only. Trusted host policy can invoke an
operation-only driver without a queue, or use a host-writable observation queue
when the result is an observation. Neither form is exposed through the
model-facing generic driver tool.
"""
from __future__ import annotations

from .errors import Denied


def _resolve(config, driver_name, *, host_only=False, require_queue=True):
    if not isinstance(driver_name, str):
        raise Denied("Unknown observation driver")
    driver = config.drivers.get(driver_name)
    if (driver is None or host_only and getattr(driver, "roles", None) != ()
            or require_queue and getattr(driver, "observation_queue", None) is None):
        raise Denied(f"Unknown host observation driver: {driver_name}")
    return driver


def invoke(config, driver_name, request: dict, *, cancel=lambda: False,
           before_invoke=None) -> dict:
    """Invoke a declared host-only driver and return its untrusted object.

    The driver must grant no model roles; an observation queue is optional.
    Request/response bounds, cancellation and validation are the
    kernel's; ``before_invoke`` runs after local request validation immediately
    before subprocess dispatch. This function does not persist the response.
    """
    from .kernel import invoke as kernel_invoke
    driver = _resolve(config, driver_name, host_only=True, require_queue=False)
    if not isinstance(request, dict):
        raise Denied("Observation driver request must be a dict")
    return kernel_invoke(driver, request, cancel=cancel, before_invoke=before_invoke)


def report(config, project, driver_name, body: dict, *, id: str) -> dict:
    """Append one validated observation to a host-only driver's queue.

    The driver must declare a host-writable queue. The caller supplies a stable
    queue message ID so exact retries are
    idempotent; conflicting reuse is refused by the queue. Queue schema and
    lifecycle policy remain operator-owned.
    """
    driver = _resolve(config, driver_name, host_only=True)
    if not isinstance(body, dict):
        raise Denied("Observation body must be a dict")
    return project.kernel_queues.append(driver.observation_queue, body, "host", id=id)


def observe(config, project, driver_name, request: dict) -> dict:
    """Invoke one declared observation driver and append its observations.

    Schema: ``request`` is a plain JSON object; the result is
    ``{"appended": int, "observations": [plain dicts from the response]}``.
    Bounds and retry: entirely the kernel's, one call with no automatic replay.
    Trust: the response stays external-untrusted until the declared queue
    schema validates each body. Failure: ``Denied`` for an unknown driver, a
    non-dict request or any kernel refusal; no success receipt is returned.
    """
    from .kernel import invoke as kernel_invoke, record_observations
    driver = _resolve(config, driver_name)
    if not isinstance(request, dict):
        raise Denied("Observation driver request must be a dict")
    response = kernel_invoke(driver, request)
    receipt = record_observations(project.kernel_queues, driver, response)
    return {**receipt, "observations": [dict(body) for body in response["observations"]]}
