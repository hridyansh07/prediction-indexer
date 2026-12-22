"""Declared version of shared Replay output semantics."""

# Bump for output changes in the economic SDK, streams, strategy SDK, adapter
# or supervisor. Rust publisher, Risk and wire output semantics also bump this.
# 2: snapshot v3 (#97) changed every output's embedded snapshot and assessment digests.
REPLAY_SEMANTICS_VERSION = 2
