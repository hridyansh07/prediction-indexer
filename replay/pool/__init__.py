"""Replay work shared between machines: workers ask a coordinator for jobs.

Contract: docs/REPLAY_POOL_V1.md. Event packages carry everything a strategy run
needs, so a worker needs only this code and one downloaded package per event.
"""
