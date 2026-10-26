"""The profile's written books and scopes, read for the research build.

The price series itself (overview and zoom tiles) is built in the browser by the
WASM module in ``targeter-ui/wasm/research-series`` from the committed transitions
stream (RESEARCH_EVENT_SHOWCASE_V1 §5); there is no Python writer.
"""

from __future__ import annotations

from replay.economic_sdk import bounds
from replay.research.files import Files
from replay.research.jsonio import require


def profile_tables(output):
    """The profile summary's written books and scopes, validated for this use."""
    summary = Files(output).document("summary.json", bounds.MAX_METADATA)
    books = summary.get("transition_books")
    scopes = summary.get("transition_scopes")
    require(type(books) is list and books, "profile summary has no transition_books (transitions group off?)")
    require(type(scopes) is list and scopes, "profile summary has no transition_scopes")
    return books, scopes
