"""Checks on the events table that must hold before anything is computed from it.

A failed check stops the pipeline: a wrong dashboard is worse than a late one.
A warning is reported and does not stop it.
"""
import duckdb

from . import EVENT_TYPES
from .compact import events_glob


def _check(name, status, value, detail):
    return {"check": name, "status": status, "value": value, "detail": detail}
