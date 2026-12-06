"""Secret redaction before anything is stored: `redact_secrets(text) -> (text, n)`.

Pure regex, stdlib only, no entropy guess (an entropy test flags git SHAs, UUIDs and thread ids). Each match keeps its
key name or prefix context and has the secret span replaced by `[REDACTED:secret]`; nothing else in the text changes,
except that HIDDEN characters (zero-width, BiDi, Unicode Tags) are dropped first, so a key split by an invisible
character is still caught. Patterns follow mem0's `SECRET_PATTERNS` (integrations/claude-code-plugin/core/
memory_core.py, mem0 cae3d8cd). `Tree.ingest` runs it on every message, so no ingest path stores a secret.

This file is the one source and imports nothing outside the standard library, so a tool outside the package can vendor
it; a vendored copy must stay byte-identical, which a test beside that copy checks.
"""
from __future__ import annotations

import re

MARK = "[REDACTED:secret]"
HIDDEN = re.compile("[\U000E0000-\U000E007F\u202A-\u202E\u2066-\u2069\u200B\u200E\u200F\u2060-\u2064\uFEFF]")

_B = r"(?<![A-Za-z0-9_])"  # not inside a longer word
_KEYS = (r"api[_-]?key|apikey|secret(?:[_-]?key)?|client[_-]?secret|password|passwd|"
         r"(?:access|refresh|session|auth|bearer|id)[_-]?token|token")
PATTERNS = [
    # Whole PEM private-key blocks.
    re.compile(r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----[\s\S]*?-----END [A-Z0-9 ]*PRIVATE KEY-----"),
    # Provider prefixes.
    re.compile(_B + r"(?:sk-ant-[A-Za-z0-9_-]{10,}|sk-(?:proj-|svcacct-)?[A-Za-z0-9_-]{20,}"
               r"|gh[pousr]_[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{20,}|xox[baprs]-[A-Za-z0-9-]{10,}"
               r"|(?:AKIA|ASIA)[A-Z0-9]{16}|(?:sk|rk)_(?:live|test)_[A-Za-z0-9]{16,}|AIza[0-9A-Za-z_-]{35}"
               r"|glpat-[A-Za-z0-9_-]{20,}|eyJ[A-Za-z0-9_-]{8,}\.eyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,})"),
    # `Bearer <token>`: the token must hold a digit or one of . _ - so prose ("bearer of") is left alone.
    re.compile(r"(?i)(\bbearer\s+)(?![\[$<{])(?=[A-Za-z0-9._~+/-]*[0-9._-])[A-Za-z0-9._~+/-]{8,}=*"),
    # `api_key = ...`, `"password": "..."`: the key name stays; the value needs 8+ characters and a digit.
    re.compile(r"(?i)(" + _B + r"(?:" + _KEYS + r")[\"']?\s*[:=]\s*[\"']?)(?![\[$<{])"
               r"(?=[^\s\"',;]*[0-9])[A-Za-z0-9_\-./+=~!@#%^&*]{8,}"),
]


def redact_secrets(text: str) -> tuple[str, int]:
    """`text` with every secret span replaced by MARK, and how many spans were replaced."""
    text, total = HIDDEN.sub("", text), 0
    for pat in PATTERNS:
        text, n = pat.subn(lambda m: (m.group(1) if m.re.groups else "") + MARK, text)
        total += n
    return text, total
