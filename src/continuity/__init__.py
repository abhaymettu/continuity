"""continuity: an append-only message tree with an age-fading view and zoom (port of uniichat's memory)."""
from .adapter import (
    WITHHOLD_ENV,
    WITHHOLD_MARKER,
    IngestReport,
    SharedLogAdapter,
    configured_withhold,
    withhold_pattern,
)
from .build import build
from .captures import capture_id, format_captures, list_captures, mark_reviewed
from .compactor import ClipCompactor, CommandCompactor, Item, Unavailable, summarize
from .read import search, zoom
from .tree import NODE, Busy, Tree
from .view import view

__all__ = [
    "NODE",
    "WITHHOLD_ENV",
    "WITHHOLD_MARKER",
    "Busy",
    "ClipCompactor",
    "CommandCompactor",
    "IngestReport",
    "Item",
    "SharedLogAdapter",
    "Tree",
    "Unavailable",
    "build",
    "capture_id",
    "configured_withhold",
    "format_captures",
    "list_captures",
    "mark_reviewed",
    "search",
    "summarize",
    "view",
    "withhold_pattern",
    "zoom",
]
