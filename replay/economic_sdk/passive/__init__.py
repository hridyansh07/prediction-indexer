"""Opt-in Replay Streams hooks. Feed validated record and events cuts from initial to terminal.

PassiveEngine serves a feedback strategy: one public side, many independent single-variant
paths. PassiveSimulator replays one frozen Place/Cancel tape under all three variants into a
synchronous row sink, with a PreparedInput and §8 policy. Results are provisional until
terminal; the caller owns the sink, pinned fee inputs and any publication.
"""

from .engine import PassiveEngine
from .path import Cancel, Event, Place
from .simulator import PassiveSimulator

__all__ = ["Cancel", "Event", "PassiveEngine", "PassiveSimulator", "Place"]
