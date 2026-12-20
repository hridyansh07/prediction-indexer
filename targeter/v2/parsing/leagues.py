"""Team-name corroboration and claim helpers for configured points leagues.

Nothing here reads a vendor field. Adapters hand in the names a venue itself
published for a team (a city, a nickname, a full name, an abbreviation), and
matching asks whether two venues' names can describe the same team.

The comparison is deliberately narrow. Names are split into word tokens and
two names agree when, over their shared length, every token of one is a prefix
of the aligned token of the other: ``Portland`` agrees with ``Portland Trail
Blazers``, ``Los Angeles L`` with ``Los Angeles Lakers`` and ``Ohio St.`` with
``Ohio State Buckeyes``, while ``Los Angeles L`` and ``Los Angeles Clippers``
do not. Agreement alone never identifies a team: matching also requires the
same league, the same start time, and a one-to-one pairing of both teams that
is stronger than every alternative, so a loose single-name agreement such as
``Kansas`` with ``Kansas State Wildcats`` cannot by itself join two fixtures.
A token-for-token agreement outranks a prefix-only one, which separates
``South Dakota`` from ``South Dakota St.``.
"""

from __future__ import annotations

import math
import re
import unicodedata
from collections.abc import Iterable, Sequence

_TOKEN = re.compile(r"[a-z0-9]+")


def name_tokens(value: str) -> tuple[str, ...]:
    text = unicodedata.normalize("NFKD", str(value or ""))
    text = "".join(char for char in text if not unicodedata.combining(char)).casefold()
    text = text.replace("&", " and ")
    return tuple(_TOKEN.findall(text))


def name_strength(left: str, right: str) -> int:
    """0 when two names disagree, 2 when they agree token for token, else 1.

    Agreement over the shared length with one name longer is the weaker
    form: ``Portland`` against ``Portland Trail Blazers``. Equal-length
    agreement is the stronger one: ``South Dakota St.`` against ``South
    Dakota State``.
    """
    a, b = name_tokens(left), name_tokens(right)
    if not a or not b or not all(x.startswith(y) or y.startswith(x) for x, y in zip(a, b)):
        return 0
    return 2 if len(a) == len(b) else 1


def names_agree(left: str, right: str) -> bool:
    return name_strength(left, right) > 0


def variants_strength(left: Iterable[str], right: Iterable[str]) -> int:
    right_values = tuple(right)
    return max((name_strength(a, b) for a in left for b in right_values), default=0)


def variants_agree(left: Iterable[str], right: Iterable[str]) -> bool:
    return variants_strength(left, right) > 0


def team_pairings(
    left: Sequence[Sequence[str]],
    right: Sequence[Sequence[str]],
) -> tuple[tuple[tuple[int, int], tuple[int, int]], ...]:
    """Every one-to-one pairing of two two-team fixtures the names support.

    Each result is ``(order, strengths)``: ``order`` gives the ``right``
    index for left participant 0 and 1, ``strengths`` each team's best
    ``name_strength`` under that order. Both teams must agree.
    """
    if len(left) != 2 or len(right) != 2:
        return ()
    result = []
    for order in ((0, 1), (1, 0)):
        strengths = (
            variants_strength(left[0], right[order[0]]),
            variants_strength(left[1], right[order[1]]),
        )
        if all(strengths):
            result.append((order, strengths))
    return tuple(result)


def dominant(candidates: Sequence[tuple[object, tuple[int, int]]]) -> int | None:
    """Index of the one candidate whose strengths dominate every other.

    Dominance is component-wise ``>=`` with at least one ``>``. With a single
    candidate it is that candidate; when none dominates all the rest, the
    evidence is ambiguous and the answer is ``None``.
    """
    for index, (_item, strengths) in enumerate(candidates):
        if all(
            other_index == index
            or (
                all(a >= b for a, b in zip(strengths, other))
                and any(a > b for a, b in zip(strengths, other))
            )
            for other_index, (_other_item, other) in enumerate(candidates)
        ):
            return index
    return None


def half_point_line(value: object) -> float | None:
    """A finite, non-integer half-point line; integer lines can push."""
    if isinstance(value, bool) or not isinstance(value, (int, float, str)):
        return None
    try:
        number = float(value)
    except ValueError:
        return None
    if not math.isfinite(number) or (number * 2) % 2 != 1:
        return None
    return number


def unique_names(*values: object) -> tuple[str, ...]:
    seen: list[str] = []
    for value in values:
        text = re.sub(r"\s+", " ", str(value or "")).strip()
        if text and all(name_tokens(text) != name_tokens(item) for item in seen):
            seen.append(text)
    return tuple(seen)
