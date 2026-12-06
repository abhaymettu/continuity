"""Secret redaction on ingest (mem0 SECRET_PATTERNS, cae3d8cd). Fake secrets are built by concatenation so no secret
scanner, and no hygiene test, reads this file as holding one."""
from __future__ import annotations

import json

from continuity import Tree
from continuity.cli import main as cli
from continuity.redact import MARK, redact_secrets

SK = "sk-" + "ant-api03-FakeSecretToken1234567890"
GHP = "gh" + "p_FakeGitHubToken1234567890123456"
PEM = "-----BEGIN " + "RSA PRIVATE KEY-----\nMIIEfakefakefake\nabc123==\n-----END " + "RSA PRIVATE KEY-----"
SECRET_TEXT = f"use {SK} then {GHP}\nAuthorization: Bearer FakeJwtToken.Payload.Sig\n{PEM}\nand ship it"
PLAIN = ("commit cae3d8cda89437863e047a311688d7f44cceef60 in thread mcp:c1b037a2-8110-42b1-9439-cf2256abe325, "
         "uuid 123e4567-e89b-12d3-a456-426614174000, file src/continuity/adapter.py, the budget is 1500 tokens, "
         "max_tokens=1500, a bearer of news, task-runner-abcdefghijklmnopqrstuvwxyz, password: " + MARK
         + ", api_key=$OPENAI_API_KEY, token = os.environ[name], emoji \U0001F469\u200D\U0001F4BB stays")


def rec(i: int, text: str) -> dict:
    return {"id": f"s#{i}", "at": "2026-12-06T08:00:00Z", "who": "u", "text": text, "scope": "main"}


def test_every_ingest_stores_secrets_redacted_and_keeps_the_prose(tmp_path):
    with Tree(tmp_path, write=True) as t:
        assert t.ingest([rec(1, SECRET_TEXT), rec(2, PLAIN)]) == 2
        assert t.redacted == 4
    raw = (tmp_path / "main" / "messages.jsonl").read_text(encoding="utf-8")
    for s in (SK, GHP, "FakeJwtToken", "MIIEfake"):
        assert s not in raw
    stored = [json.loads(line)["text"] for line in raw.splitlines()]
    assert stored[0].count(MARK) == 4 and stored[0].startswith("use ") and stored[0].endswith("and ship it")
    assert "Authorization: Bearer " + MARK in stored[0]
    assert stored[1] == PLAIN  # negative control: SHAs, UUIDs, thread ids, paths, prose, joiners untouched


def test_cli_reports_redactions_on_ingest_and_dry_run(tmp_path, capsys):
    src = tmp_path / "in.jsonl"
    src.write_text(json.dumps(rec(1, SECRET_TEXT)) + "\n" + json.dumps(rec(2, PLAIN)) + "\n")
    store = str(tmp_path / "s")
    assert cli(["ingest", "--store", store, "--from", str(src), "--dry-run"]) == 0
    assert json.loads(capsys.readouterr().out)["redacted_secrets"] == 4
    assert cli(["ingest", "--store", store, "--from", str(src)]) == 0
    assert json.loads(capsys.readouterr().out)["redacted_secrets"] == 4
    assert cli(["ingest", "--store", store, "--from", str(src), "--scope", "main"]) == 0
    assert "redacted_secrets" not in json.loads(capsys.readouterr().out)  # already held: nothing new written


def test_redaction_catches_assignments_providers_and_hidden_splits():
    cases = {
        'api_key = "abcd1234efgh5678"': 'api_key = "' + MARK + '"',
        '{"refresh_token": "r1-abcdefghij"}': '{"refresh_token": "' + MARK + '"}',
        "PASSWORD=hunter2hunter2": "PASSWORD=" + MARK,
        "AWS " + "AKIA" + "ABCDEFGHIJKLMNOP": "AWS " + MARK,
        "slack " + "xo" + "xb-1234567890-abcdef": "slack " + MARK,
        "stripe " + "sk_" + "live_abcdefghijklmnop1234": "stripe " + MARK,
        "oai " + "sk-" + "proj-abcdefghijklmnopqrstuvwx": "oai " + MARK,
        "pat " + "github_" + "pat_11ABCDEFG0123456789_abcdef": "pat " + MARK,
        "jwt " + "eyJ" + "hbGciOiJIUzI1.eyJzdWIiOiIx.SflKxwRJSMeKKF2QT4": "jwt " + MARK,
        "split " + "sk-" + "ant-api03-Fake\u200bSecret1234567890": "split " + MARK,
    }
    for text, want in cases.items():
        assert redact_secrets(text) == (want, 1), text
    assert redact_secrets(PLAIN) == (PLAIN, 0)
