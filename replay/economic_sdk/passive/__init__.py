"""Opt-in Replay Streams hook. Pass a PreparedInput, §8 policy, ordered Place/Cancel
iterator and a synchronous row sink to PassiveSimulator. Feed validated record
and events cuts including initial and terminal. Results are provisional until
terminal; the caller owns the sink, pinned fee inputs and any publication.
"""

from .market import Cancel, Place
from .simulator import PassiveSimulator

__all__ = ["Cancel", "PassiveSimulator", "Place"]
