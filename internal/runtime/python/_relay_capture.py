"""Validation of an invocation's optional JSON result capture.

Embedded beside the bootstrap and written to ``/relay/_relay_capture.py`` in the
runtime image.

When the request frame sets ``captureResult``, Relay expects a successful
handler's return value in the result frame. Only plain JSON-compatible values
are accepted: None, booleans, finite integers and floats, strings, lists,
tuples, and dictionaries with string keys. Classes, sets, bytes, NaN and
infinities, cyclic structures, and non-string dictionary keys are unsupported.
A value that is unsupported or does not fit the 1 MiB result frame fails that
invocation with ok:false; it never closes the channel or affects a later
invocation.
"""

import json
import math

import _relay_protocol as protocol

UNSUPPORTED = "unsupported captured result"
TOO_LARGE = "captured result exceeds response limit"

# stdlib JSON with the wire contract's compact form. allow_nan=False is defense
# in depth: the strict traversal below rejects non-finite floats before
# encoding, with a stable capture error instead of the encoder's message.
# ensure_ascii=False emits raw UTF-8 like the Node runtime, so escaped
# non-ASCII cannot shrink the payload that fits the frame cap.
_ENCODER = json.JSONEncoder(allow_nan=False, separators=(",", ":"), ensure_ascii=False)


class CaptureError(Exception):
    """A handler result Relay cannot represent in a result frame."""


def capture(value, result_id):
    """Validate one handler result and return its exact success-frame payload.

    The payload is accumulated incrementally and never exceeds the response
    frame cap, so an oversized value cannot allocate a full oversized frame.
    The caller writes these bytes as-is; they are not serialized again.
    """
    frame = {
        "type": "result",
        "id": result_id,
        "ok": True,
        "result": value,
    }
    try:
        _validate(value, set())
        return _encode(frame)
    except CaptureError:
        raise
    except (RuntimeError, TypeError, ValueError) as exc:
        raise CaptureError(UNSUPPORTED) from exc


def _encode(frame):
    """Encode the frame incrementally, stopping at the response frame cap.

    Chunks are copied into one bounded bytearray instead of being retained in a
    list, so temporary memory stays proportional to the frame cap rather than
    to the number of chunks. A chunk's character count never exceeds its UTF-8
    byte count, so a chunk that cannot fit by characters is rejected before it
    is encoded.
    """
    payload = bytearray()
    remaining = protocol.MAX_RESPONSE_BYTES
    for chunk in _ENCODER.iterencode(frame):
        if len(chunk) > remaining:
            raise CaptureError(TOO_LARGE)
        data = chunk.encode("utf-8")
        if len(data) > remaining:
            raise CaptureError(TOO_LARGE)
        payload.extend(data)
        remaining -= len(data)
    return bytes(payload)


def _validate(value, ancestors):
    """Reject values JSON cannot represent without invoking application code.

    The traversal stays alongside the encoder because stdlib JSON silently
    accepts dict subclasses and coerces non-string dict keys, while capture is
    a strict JSON-value contract. Tuples are accepted and encoded as arrays.
    """
    value_type = type(value)
    if value is None or value_type in (bool, int, str):
        return
    if value_type is float:
        if not math.isfinite(value):
            raise CaptureError(UNSUPPORTED)
        return

    if value_type in (list, tuple):
        _enter(value, ancestors)
        try:
            for item in value:
                _validate(item, ancestors)
        finally:
            ancestors.remove(id(value))
        return

    if value_type is dict:
        _enter(value, ancestors)
        try:
            for key, item in value.items():
                if type(key) is not str:
                    raise CaptureError(UNSUPPORTED)
                _validate(item, ancestors)
        finally:
            ancestors.remove(id(value))
        return

    raise CaptureError(UNSUPPORTED)


def _enter(value, ancestors):
    """Track the current path: reject cycles, allow shared values."""
    identity = id(value)
    if identity in ancestors:
        raise CaptureError(UNSUPPORTED)
    ancestors.add(identity)
