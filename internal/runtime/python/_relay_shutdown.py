"""One monotonic local shutdown deadline shared by ordered cleanup phases.

Embedded beside the bootstrap and written to ``/relay/_relay_shutdown.py`` in
the runtime image.

Relay allows an idle execution container a bounded grace after its authenticated
channel ends before it force-kills the process. A capable bootstrap receives
that effective window in Relay's authenticated shutdown frame and passes it
here; a legacy bootstrap that only observes channel EOF uses the conservative
local fallback below.

The bootstrap spends the opportunity on ordered cleanup: application container
dependencies close first while the managed tracer provider is still active,
then the provider flushes. Both phases draw from ONE monotonic deadline, so a
slow cleanup reduces the flush opportunity instead of each phase getting an
independent fixed timeout. Relay remains the authority and may kill the
container earlier than the deadline, so this is a best-effort opportunity,
never a promise.
"""

import time

# Conservative fallback for a legacy bootstrap that did not receive an
# authenticated grace. It stays comfortably below Relay's 30s default so a
# legacy image still has time to clean up and exit when the default applies.
DEFAULT_SHUTDOWN_BUDGET_SECONDS = 9.0

# Reserve this much of a communicated grace for interpreter exit before Relay's
# own force-kill. A grace too small to leave any cleanup budget yields zero.
PROCESS_EXIT_MARGIN_SECONDS = 1.0


class ShutdownDeadline:
    """A single monotonic deadline for the process's ordered shutdown work."""

    __slots__ = ("_expires_at",)

    def __init__(self, budget_seconds=None):
        if budget_seconds is None:
            budget_seconds = DEFAULT_SHUTDOWN_BUDGET_SECONDS
        self._expires_at = time.monotonic() + max(0.0, float(budget_seconds))

    def remaining(self):
        """Return the seconds left before the deadline, never negative."""
        remaining = self._expires_at - time.monotonic()
        return max(0.0, remaining)


def budget_from_grace_ms(grace_ms):
    """Return the local cleanup budget for an authenticated graceMs value.

    ``grace_ms`` is Relay's effective remaining process grace. The interpreter
    gets the reserved exit margin; a window that leaves none yields zero.
    """
    grace_seconds = max(0.0, float(grace_ms) / 1000.0)
    if grace_seconds <= PROCESS_EXIT_MARGIN_SECONDS:
        return 0.0
    return grace_seconds - PROCESS_EXIT_MARGIN_SECONDS
