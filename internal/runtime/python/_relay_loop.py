"""Per-invocation zuvloop slow-callback instrumentation.

Embedded beside the bootstrap and written to ``/relay/_relay_loop.py`` in the
runtime image.

Standard asyncio also exposes ``slow_callback_duration``; zuvloop's
distinguishing loop attribute is ``slow_callback_cpu_time_enabled``. Relay
treats the presence of that attribute as the supported-zuvloop marker and
applies both settings from the effective application environment after each
invocation frame is applied and before the handler module is imported. The
worker's baseline arrives in the execution container's environment; an app may
override either value per invocation with the same names. After the invocation,
``defer_restore`` puts the worker baseline back, so idle or background callbacks
cannot inherit the app's CPU-clock overhead; the wall threshold is restored one
loop turn later so the finished invocation is still judged against its own
value.

The settings are deliberately zuvloop-only. On a standard asyncio loop (a
service workload, a service-only app, or a disabled ``PYTHON_ZUVLOOP`` image)
they are ignored, including invalid values: those processes never install the
pinned package or select this loop, and treating an unrelated variable as a
fatal invocation error would be surprising. The worker-level defaults are
validated at Relay startup regardless.

Invalid values on a zuvloop loop raise ``ValueError``; the invocation runner
turns that into the ordinary ok:false invocation failure (the handler is not
imported) and restores the baseline, so a bad value never contaminates a later
invocation.

zuvloop samples ``slow_callback_cpu_time_enabled`` when a callback starts, not
when the property is assigned. ``configure`` therefore reports whether it
changed the flag so the runner can yield one loop turn before running the
handler; that makes the app's CPU-time override govern its own callback rather
than merely the next one. The duration threshold is read per callback and needs
no such hand-off.
"""

import asyncio
import math
import os

ENV_SLOW_CALLBACK_DURATION = "PYTHON_ZUVLOOP_SLOW_CALLBACK_DURATION"
ENV_SLOW_CALLBACK_CPU_TIME = "PYTHON_ZUVLOOP_SLOW_CALLBACK_CPU_TIME"

DEFAULT_SLOW_CALLBACK_DURATION = 0.1
DEFAULT_SLOW_CALLBACK_CPU_TIME = False

# Relay's ParseBool accepts exactly strconv.ParseBool's forms, after trimming.
_TRUE_VALUES = frozenset({"1", "t", "T", "TRUE", "true", "True"})
_FALSE_VALUES = frozenset({"0", "f", "F", "FALSE", "false", "False"})

# Captured once at bootstrap startup from the execution container's environment.
# Module-level defaults also make the helpers safe for direct/module use.
_baseline_duration = DEFAULT_SLOW_CALLBACK_DURATION
_baseline_cpu_time = DEFAULT_SLOW_CALLBACK_CPU_TIME


def capture_baseline():
    """Remember the execution container's worker-level settings.

    Called once by the bootstrap before the loop starts. An invalid direct-use
    value falls back to the zuvloop default rather than failing startup; the
    worker always validates its own values before the container exists.
    """
    global _baseline_duration, _baseline_cpu_time
    try:
        _baseline_duration = _duration_or(
            os.environ.get(ENV_SLOW_CALLBACK_DURATION),
            DEFAULT_SLOW_CALLBACK_DURATION,
        )
    except ValueError:
        _baseline_duration = DEFAULT_SLOW_CALLBACK_DURATION
    try:
        _baseline_cpu_time = _boolean_or(
            os.environ.get(ENV_SLOW_CALLBACK_CPU_TIME),
            DEFAULT_SLOW_CALLBACK_CPU_TIME,
        )
    except ValueError:
        _baseline_cpu_time = DEFAULT_SLOW_CALLBACK_CPU_TIME


def configure():
    """Apply the effective settings to the running loop.

    Returns True when the CPU-time flag changed, because zuvloop samples it at
    callback start; the caller should yield before running the handler in that
    case. A no-op on a loop without zuvloop's CPU-time attribute.
    """
    loop = asyncio.get_running_loop()
    if not hasattr(loop, "slow_callback_cpu_time_enabled"):
        return False

    duration = _duration_or(os.environ.get(ENV_SLOW_CALLBACK_DURATION), _baseline_duration)
    cpu_time = _boolean_or(os.environ.get(ENV_SLOW_CALLBACK_CPU_TIME), _baseline_cpu_time)
    cpu_changed = loop.slow_callback_cpu_time_enabled != cpu_time
    loop.slow_callback_duration = duration
    loop.slow_callback_cpu_time_enabled = cpu_time
    return cpu_changed


def defer_restore():
    """Put the worker baseline back after an invocation.

    The CPU-time flag is restored immediately: zuvloop reads it when the next
    callback starts, so no later callback can inherit the app's CPU-clock
    overhead. The duration threshold is restored on the NEXT loop turn:
    zuvloop checks the finished callback against the duration still in effect
    when it returns, so restoring it synchronously here would replace the
    invocation's own threshold before its slow-callback result is decided.

    No-op on a standard asyncio loop. It runs even when configuration failed, so
    a failed invocation leaves the process on the baseline rather than on an
    earlier invocation's override.
    """
    loop = asyncio.get_running_loop()
    if not hasattr(loop, "slow_callback_cpu_time_enabled"):
        return
    loop.slow_callback_cpu_time_enabled = _baseline_cpu_time
    try:
        loop.call_soon(_restore_duration)
    except RuntimeError:
        # The loop is already closing; no later callback can run.
        _restore_duration()


def _restore_duration():
    loop = asyncio.get_running_loop()
    if hasattr(loop, "slow_callback_duration"):
        loop.slow_callback_duration = _baseline_duration


def _duration_or(raw, fallback):
    if raw is None:
        return fallback
    return _duration(raw)


def _duration(raw):
    try:
        value = float(raw.strip())
    except (TypeError, ValueError):
        raise ValueError(
            f"invalid {ENV_SLOW_CALLBACK_DURATION}: must be a finite positive "
            "number of seconds"
        ) from None
    if not math.isfinite(value) or value <= 0:
        raise ValueError(
            f"invalid {ENV_SLOW_CALLBACK_DURATION}: must be a finite positive "
            "number of seconds"
        )
    return value


def _boolean_or(raw, fallback):
    if raw is None:
        return fallback
    return _boolean(raw)


def _boolean(raw):
    value = raw.strip()
    if value in _TRUE_VALUES:
        return True
    if value in _FALSE_VALUES:
        return False
    raise ValueError(
        f"invalid {ENV_SLOW_CALLBACK_CPU_TIME}: must be a boolean "
        "(1, t, true, 0, f, or false)"
    )
