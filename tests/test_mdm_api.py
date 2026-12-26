import sqlite3, sys, types
import pytest
from contextlib import contextmanager
from fastapi import FastAPI
from fastapi.testclient import TestClient


@pytest.fixture
def client(tmp_path, monkeypatch):
    path = str(tmp_path / "t.db")

    @contextmanager
    def db():
        con = sqlite3.connect(path); con.row_factory = sqlite3.Row
        try:
            yield con
        except Exception:
            con.rollback(); raise
        else:
            con.commit()
        finally:
            con.close()

    with db() as con:
        con.execute("CREATE TABLE articles (id INTEGER PRIMARY KEY, article_key TEXT, source TEXT, title TEXT, body TEXT, observed_at TEXT)")
        con.executemany("INSERT INTO articles VALUES (?,?,?,?,?,?)",
            [(1, "a", "rss", "T1", "B1", "2026-01-01T00:00:00+00:00"),
             (2, "b", "rss", "T2", "B2", "2026-01-02T00:00:00+00:00")])
    stub = types.SimpleNamespace(
        db=db, parse_as_of=lambda v: v or "2026-02-01T00:00:00+00:00",
        now_utc=lambda: "2026-02-01T00:00:00+00:00", app=FastAPI(),
        point_in_time=lambda con, a, n: con.execute("SELECT * FROM articles WHERE observed_at <= ? ORDER BY id DESC LIMIT ?", (a, n)).fetchall())
    monkeypatch.setitem(sys.modules, "jarvis", stub)
    sys.modules.pop("jarvis_mdm_api", None)
    import jarvis_mdm_api as api
    fake = lambda **k: {"verdict": "misinformation", "confidence": 0.7, "rationale": "r",
        "signals": {"false_claims": True}, "parsed_ok": True, "model": "m",
        "model_digest": "neon:m", "prompt_version": "mdm-v1", "raw_output": "{}"}
    monkeypatch.setattr(api.mdm_neon, "classify", fake)
    monkeypatch.setattr(api.mdm_neon, "is_configured", lambda: True)
    stub.app.include_router(api.router)
    yield TestClient(stub.app)
    sys.modules.pop("jarvis_mdm_api", None)


def test_flow(client):
    r = client.post("/mdm/classify?limit=5").json()
    assert len(r["classified"]) == 2
    again = client.post("/mdm/classify?limit=5").json()
    assert again["classified"] == [] and len(again["skipped_article_ids"]) == 2
    assert client.get("/mdm/summary").json() == {"misinformation": 2}
    assert client.get("/mdm/assessments?verdict=misinformation").json()[0]["signals"]["false_claims"] is True
    assert client.post("/mdm/classify?article_id=99").status_code == 404
    assert client.post("/mdm/classify?article_id=1&force=true").json()["classified"]


def test_not_configured(client, monkeypatch):
    import jarvis_mdm_api as api
    monkeypatch.setattr(api.mdm_neon, "is_configured", lambda: False)
    assert client.post("/mdm/classify").status_code == 503
