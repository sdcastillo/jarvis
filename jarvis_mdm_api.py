"""MDM API router for JARVIS. Mounted without editing jarvis.py.

Run:  uvicorn jarvis_mdm_app:app --host 127.0.0.1 --port 8000
Results are stored in an append-only SQLite table, mdm_assessments.
"""

from __future__ import annotations

import json
from typing import Any, Optional

from fastapi import APIRouter, HTTPException, Query

import jarvis
import mdm_neon

router = APIRouter(prefix="/mdm", tags=["mdm"])

MDM_SCHEMA = """
CREATE TABLE IF NOT EXISTS mdm_assessments (
    id             INTEGER PRIMARY KEY AUTOINCREMENT,
    created_at     TEXT NOT NULL,
    as_of          TEXT NOT NULL,
    article_id     INTEGER NOT NULL,
    article_key    TEXT NOT NULL,
    model          TEXT NOT NULL,
    model_digest   TEXT,
    prompt_version TEXT NOT NULL,
    verdict        TEXT NOT NULL,
    confidence     REAL NOT NULL,
    rationale      TEXT NOT NULL,
    signals        TEXT NOT NULL,
    parsed_ok      INTEGER NOT NULL,
    output         TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_mdm_article ON mdm_assessments(article_id);
CREATE TRIGGER IF NOT EXISTS mdm_assessments_no_update
BEFORE UPDATE ON mdm_assessments
BEGIN SELECT RAISE(ABORT, 'mdm_assessments is append-only'); END;
CREATE TRIGGER IF NOT EXISTS mdm_assessments_no_delete
BEFORE DELETE ON mdm_assessments
BEGIN SELECT RAISE(ABORT, 'mdm_assessments is append-only'); END;
"""


def init_mdm() -> None:
    with jarvis.db() as con:
        con.executescript(MDM_SCHEMA)


def _require_gateway() -> None:
    if not mdm_neon.is_configured():
        raise HTTPException(503, "Neon AI Gateway is not configured")


def _row(r: Any) -> dict[str, Any]:
    d = dict(r)
    d["signals"] = json.loads(d["signals"])
    d["parsed_ok"] = bool(d["parsed_ok"])
    d.pop("output", None)
    return d


@router.post("/classify")
def classify(
    article_id: Optional[int] = Query(None),
    as_of: Optional[str] = Query(None),
    limit: int = Query(5, ge=1, le=25),
    force: bool = Query(False),
) -> dict[str, Any]:
    _require_gateway()
    init_mdm()
    when = jarvis.parse_as_of(as_of)

    with jarvis.db() as con:
        if article_id is not None:
            rows = con.execute(
                "SELECT id, article_key, source, title, body FROM articles "
                "WHERE id = ? AND observed_at <= ?",
                (article_id, when),
            ).fetchall()
            if not rows:
                raise HTTPException(404, "Article not found at that point in time")
        else:
            rows = jarvis.point_in_time(con, when, limit)

        done = {
            r["article_id"]
            for r in con.execute(
                "SELECT article_id FROM mdm_assessments WHERE prompt_version = ?",
                (mdm_neon.MDM_PROMPT_VERSION,),
            ).fetchall()
        }

    results, skipped = [], []
    for row in rows:
        if row["id"] in done and not force:
            skipped.append(row["id"])
            continue
        try:
            res = mdm_neon.classify(
                source=row["source"], title=row["title"], body=row["body"], as_of=when
            )
        except mdm_neon.GatewayError as exc:
            raise HTTPException(502, str(exc))
        with jarvis.db() as con:
            cur = con.execute(
                "INSERT INTO mdm_assessments (created_at, as_of, article_id, article_key, "
                "model, model_digest, prompt_version, verdict, confidence, rationale, "
                "signals, parsed_ok, output) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    jarvis.now_utc(), when, row["id"], row["article_key"], res["model"],
                    res["model_digest"], res["prompt_version"], res["verdict"],
                    res["confidence"], res["rationale"], json.dumps(res["signals"]),
                    int(res["parsed_ok"]), res["raw_output"],
                ),
            )
            results.append({"id": cur.lastrowid, "article_id": row["id"],
                            "verdict": res["verdict"], "confidence": res["confidence"]})
    return {"as_of": when, "classified": results, "skipped_article_ids": skipped}


@router.get("/assessments")
def assessments(
    limit: int = Query(50, ge=1, le=500),
    verdict: Optional[str] = Query(None),
) -> list[dict[str, Any]]:
    init_mdm()
    sql = "SELECT * FROM mdm_assessments"
    args: list[Any] = []
    if verdict:
        sql += " WHERE verdict = ?"
        args.append(verdict)
    sql += " ORDER BY id DESC LIMIT ?"
    args.append(limit)
    with jarvis.db() as con:
        return [_row(r) for r in con.execute(sql, args).fetchall()]


@router.get("/summary")
def summary() -> dict[str, Any]:
    init_mdm()
    with jarvis.db() as con:
        rows = con.execute(
            "SELECT verdict, COUNT(*) AS n FROM mdm_assessments GROUP BY verdict"
        ).fetchall()
    return {r["verdict"]: r["n"] for r in rows}
