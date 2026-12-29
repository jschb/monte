from __future__ import annotations

from dataclasses import dataclass
import math
from typing import Any, Literal


@dataclass(frozen=True)
class RequestLimit:
    """How many requests a venue takes from an account in any ``window_s``
    seconds: ``RequestLimit(40, 60)`` is 40 in any minute.

    The venue refuses the rest as rate limited, and the strategy backs off as it
    does live. A refused request does not use up the limit.
    """

    max_requests: int
    window_s: float
    #: ``"send"`` counts everything a strategy cycle sends to the venue as one,
    #: as a venue that takes batches does. ``"order"`` counts each submit,
    #: modify and cancel.
    unit: Literal["send", "order"] = "send"

    def __post_init__(self) -> None:
        if (
            isinstance(self.max_requests, bool)
            or not isinstance(self.max_requests, int)
            or self.max_requests < 1
        ):
            raise ValueError(f"max_requests must be a positive integer; got {self.max_requests!r}")
        if (
            isinstance(self.window_s, bool)
            or not isinstance(self.window_s, (int, float))
            or not math.isfinite(self.window_s)
            or round(self.window_s * 1000) < 1
        ):
            raise ValueError(f"window_s must be at least a millisecond; got {self.window_s!r}")
        if self.unit not in ("send", "order"):
            raise ValueError(f'unit must be "send" or "order"; got {self.unit!r}')

    def to_dict(self) -> dict[str, Any]:
        return {
            "max_requests": self.max_requests,
            "window_ms": round(self.window_s * 1000),
            "unit": self.unit,
        }
