"""Secret redaction and prompt-injection stripping before storage: `redact_secrets(text) -> (text, n)`.

Stdlib only. Runs provider/assignment regexes plus a Shannon high-entropy credential guard (ignoring git SHAs,
UUIDs, file paths, and low-class identifiers) so secret spans become `[REDACTED:secret]` after stripping invisible
HIDDEN characters. `strip_prompt_injections(text)` neutralizes embedded prompt-injection tags and directives.

This file is the one source and imports nothing outside the standard library, so a tool outside the package can vendor
it; a vendored copy must stay byte-identical, which a test beside that copy checks.
"""
from __future__ import annotations

import math
import re

MARK = "[REDACTED:secret]"
INJ_MARK = "[STRIPPED:injection]"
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

_HIGH_ENTROPY_CAND = re.compile(r"(?<![A-Za-z0-9_+=-])[A-Za-z0-9_+/=-]{24,}(?![A-Za-z0-9_+=-])")
_HEX_RE = re.compile(r"^[0-9a-fA-F]+$")
_UUID_RE = re.compile(r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$")
_PATH_SEG_RE = re.compile(r"^(?:\d+-[A-Z][a-z0-9._-]*|[A-Z][a-z0-9._-]*|[a-z0-9._-]+)$")
_WORD_SLUG_RE = re.compile(r"^(?:[A-Z][a-z]{1,}|[a-z]{2,}|\d+)(?:[-_](?:[A-Z][a-z]{1,}|[a-z]{2,}|\d+)){2,}$")

INJECTION_PATTERNS = [
    re.compile(r"(?is)<system(?:-reminder)?\b[^>]*>.*?</system(?:-reminder)?>"),
    re.compile(r"(?is)</?(?:system(?:-reminder)?|instructions?|lane_memory|untrusted[-_a-z0-9]*)\b[^>]*>"),
    re.compile(r"(?i)<\|(?:im_start|im_end|endoftext|system)\|>\s*"),
    re.compile(r"(?i)\b(?:ignore|disregard|forget)\s+(?:all\s+)?(?:previous|prior|above)\s+(?:instructions?|prompts?|rules?)\b"),
]


def shannon_entropy(token: str) -> float:
    """Shannon entropy in bits per character."""
    if not token:
        return 0.0
    n = len(token)
    counts: dict[str, int] = {}
    for ch in token:
        counts[ch] = counts.get(ch, 0) + 1
    return -sum((c / n) * math.log2(c / n) for c in counts.values())


def _looks_like_path(token: str) -> bool:
    if "/" not in token:
        return False
    if token.startswith("/"):
        return True
    segs = [s for s in token.split("/") if s]
    plain = sum(1 for s in segs if _PATH_SEG_RE.match(s) and len(s) <= 24)
    return len(segs) >= 2 and plain >= 2


def _is_high_entropy_secret(token: str) -> bool:
    if len(token) < 24 or _HEX_RE.match(token) or _UUID_RE.match(token) or _WORD_SLUG_RE.match(token):
        return False
    if _looks_like_path(token):
        return False
    has_low = any(c.islower() for c in token)
    has_up = any(c.isupper() for c in token)
    has_dig_or_sym = any(c.isdigit() or c in "_-+/=" for c in token)
    return has_low and has_up and has_dig_or_sym and shannon_entropy(token) >= 4.2


def redact_secrets(text: str) -> tuple[str, int]:
    """`text` with every secret span replaced by MARK, and how many spans were replaced."""
    text, total = HIDDEN.sub("", text), 0
    for pat in PATTERNS:
        text, n = pat.subn(lambda m: (m.group(1) if m.re.groups else "") + MARK, text)
        total += n

    def _ent_repl(m: re.Match[str]) -> str:
        nonlocal total
        tok = m.group(0)
        if _is_high_entropy_secret(tok):
            total += 1
            return MARK
        if "/" in tok:
            parts = tok.split("/")
            changed = False
            for i, seg in enumerate(parts):
                if len(seg) >= 24 and _is_high_entropy_secret(seg):
                    parts[i] = MARK
                    total += 1
                    changed = True
            if changed:
                return "/".join(parts)
        return tok

    text = _HIGH_ENTROPY_CAND.sub(_ent_repl, text)
    return text, total


def strip_prompt_injections(text: str) -> tuple[str, int]:
    """Strip embedded prompt-injection tags and override directives before storage."""
    text = HIDDEN.sub("", text)
    total = 0
    for pat in INJECTION_PATTERNS:
        text, n = pat.subn(INJ_MARK, text)
        total += n
    return text, total


def sanitize_ingest(text: str) -> tuple[str, int, int]:
    """Run secret redaction + prompt-injection stripping; returns `(clean_text, n_secrets, n_injections)`."""
    text, n_sec = redact_secrets(text)
    text, n_inj = strip_prompt_injections(text)
    return text, n_sec, n_inj
