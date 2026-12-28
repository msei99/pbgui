"""Compatibility for older Coin Data controllers and independently copied starters."""

from backend.services import pbcoindata_controller as _implementation


def __getattr__(name):
    """Resolve public names on the same module as the API and daemon."""
    if name.startswith("_"):
        raise AttributeError(name)
    return getattr(_implementation, name)
