"""A supported venue that this deployment does not capture."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Any, Mapping

from targeter.v2.continuity import TerminalProbe, TerminalState
from targeter.v2.models import CatalogSnapshot


@dataclass(frozen=True)
class UncapturedVenueAdapter:
    """Answers for a venue without asking it anything.

    Its catalogue is complete because nothing was requested, and says so, so an
    empty venue can be told from one that failed or had no games.
    """

    venue: str

    def discover(self, _client: Any, *, now: datetime) -> CatalogSnapshot:
        return CatalogSnapshot(self.venue, (), (), diagnostics=("venue_not_captured",))

    def probe_terminal(
        self, _client: Any, source_refs: Mapping[str, str]
    ) -> dict[str, TerminalProbe]:
        return {
            target_id: TerminalProbe(TerminalState.UNKNOWN, "venue_not_captured")
            for target_id in source_refs
        }
