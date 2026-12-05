"""Durable handoff queue. Each acquisition and acknowledgement is a single transaction.

撤回与补发语义：
- 撤回是终态。已撤回的投递不能通过重放原发起动作（POST /jobs 同编号）复活，
  也永远不会被 /claim 领取。
- 撤回时签发「投递撤回办理凭据」(withdraw_token)；合法补发必须使用独立业务号、
  携带该凭据并指向已撤回的原申请，且每个原申请至多有一笔补发。
- 外部平台的迟到成功回执登记为原尝试事实（含确认号），不改变撤回状态；
  值守人可据此核对修正版，或转交复核人比对新旧内容。
"""

from contextlib import contextmanager
import json
import os
from pathlib import Path
import sqlite3
import time
from uuid import uuid4

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field

router = APIRouter(prefix="/api/dispatch", tags=["投递"])


class Delivery(BaseModel):
    reference: str = Field(min_length=1, max_length=100, pattern=r"\S")
    message: str = Field(min_length=1, max_length=2000, pattern=r"\S")
    # 补发登记时指向原申请业务号，并凭撤回凭据证明其合法性。
    reissue_of: str | None = Field(default=None, max_length=100)
    withdraw_token: str | None = Field(default=None, max_length=100)


class Lease(BaseModel):
    worker: str = Field(min_length=1, max_length=100, pattern=r"\S")


class Withdraw(BaseModel):
    operator: str = Field(min_length=1, max_length=100, pattern=r"\S")


class Receipt(BaseModel):
    token: str = Field(min_length=1, max_length=100)
    # 评估平台给出的确认号；撤回后的迟到回执也要原样保留。
    confirmation: str | None = Field(default=None, max_length=200)
    note: str | None = Field(default=None, max_length=2000)


class Review(BaseModel):
    confirmation: str | None = Field(default=None, max_length=200)
    note: str | None = Field(default=None, max_length=2000)


# 迟到回执登记后，值守人可选择的两条处置路径。
LATE_RECEIPT_ACTIONS = [
    "凭迟到回执核对修正版内容后确认补发",
    "转交复核人核对新旧内容关联",
]


@contextmanager
def database():
    path = Path(os.environ.get("DISPATCH_DB", "runtime/dispatch.sqlite3"))
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, timeout=10)
    conn.row_factory = sqlite3.Row
    try:
        with conn:
            conn.execute(
                "CREATE TABLE IF NOT EXISTS deliveries ("
                "id INTEGER PRIMARY KEY, reference TEXT UNIQUE NOT NULL, message TEXT NOT NULL, "
                "worker TEXT, token TEXT, expires REAL, done INTEGER NOT NULL DEFAULT 0, "
                "withdrawn INTEGER NOT NULL DEFAULT 0, withdraw_token TEXT, reissue_of TEXT, "
                "attempts TEXT NOT NULL DEFAULT '[]')"
            )
            _ensure_columns(conn)
            conn.execute("BEGIN IMMEDIATE")
            yield conn
    finally:
        conn.close()


def _ensure_columns(conn):
    """老库增量补列，新库由建表语句直接具备全部列。"""
    existing = {row[1] for row in conn.execute("PRAGMA table_info(deliveries)")}
    for column, ddl in (
        ("withdrawn", "ALTER TABLE deliveries ADD COLUMN withdrawn INTEGER NOT NULL DEFAULT 0"),
        ("withdraw_token", "ALTER TABLE deliveries ADD COLUMN withdraw_token TEXT"),
        ("reissue_of", "ALTER TABLE deliveries ADD COLUMN reissue_of TEXT"),
        ("attempts", "ALTER TABLE deliveries ADD COLUMN attempts TEXT NOT NULL DEFAULT '[]'"),
    ):
        if column not in existing:
            conn.execute(ddl)


def _load_attempts(row):
    try:
        attempts = json.loads(row["attempts"] or "[]")
    except (TypeError, ValueError):
        return []
    return attempts if isinstance(attempts, list) else []


def _append_attempt(row, *, route, confirmation, note):
    """登记一条外部响应事实；同一路由的同一确认号幂等去重，确认号绝不丢失。

    不同路由（如迟到回执与复核转交）是各自独立的事实，即使确认号相同也分别留痕。
    """
    attempts = _load_attempts(row)
    confirmation = (confirmation or "").strip() or None
    if confirmation and any(
        item.get("route") == route and item.get("confirmation") == confirmation
        for item in attempts
    ):
        return attempts, False
    attempts.append(
        {
            "route": route,
            "confirmation": confirmation,
            "note": note,
            "at": time.time(),
        }
    )
    return attempts, True


def public(row):
    if row["withdrawn"]:
        state = "已撤回"
    elif row["done"]:
        state = "已完成"
    elif (row["expires"] or 0) > time.time():
        state = "执行中"
    else:
        state = "待领取"
    return dict(
        id=row["id"],
        reference=row["reference"],
        message=row["message"],
        state=state,
        worker=row["worker"],
        withdrawn=bool(row["withdrawn"]),
        reissue_of=row["reissue_of"],
        attempts=_load_attempts(row),
    )


@router.post("/jobs")
def enqueue(item: Delivery):
    with database() as conn:
        existing = conn.execute(
            "SELECT * FROM deliveries WHERE reference=?", (item.reference,)
        ).fetchone()
        if existing is not None:
            if existing["withdrawn"]:
                # 撤回为终态：重放原发起动作不得把旧记录确认为活动投递。
                raise HTTPException(
                    409,
                    "该投递已撤回，重放原发起动作不能恢复为活动投递；如需补发请使用独立业务号",
                )
            if existing["message"] != item.message:
                raise HTTPException(409, "该业务编号已用于另一条消息")
            return public(existing)

        reissue_of = (item.reissue_of or "").strip() or None
        if reissue_of is not None:
            origin = conn.execute(
                "SELECT * FROM deliveries WHERE reference=?", (reissue_of,)
            ).fetchone()
            if origin is None:
                raise HTTPException(404, "原投递不存在，无法办理补发")
            if not origin["withdrawn"]:
                raise HTTPException(409, "只能为已撤回的原投递办理补发")
            if reissue_of == item.reference:
                raise HTTPException(409, "补发必须使用独立业务号，不能复用原申请编号")
            if not item.withdraw_token or origin["withdraw_token"] != item.withdraw_token:
                raise HTTPException(409, "投递撤回办理凭据无效，不能登记补发")
            if conn.execute(
                "SELECT 1 FROM deliveries WHERE reissue_of=? LIMIT 1", (reissue_of,)
            ).fetchone():
                raise HTTPException(409, "该原投递已有补发，原申请只能找回唯一结果")
        elif item.withdraw_token:
            raise HTTPException(409, "撤回办理凭据只能用于已撤回原投递的补发登记")

        conn.execute(
            "INSERT INTO deliveries(reference,message,reissue_of) VALUES (?,?,?)",
            (item.reference, item.message, reissue_of),
        )
        row = conn.execute(
            "SELECT * FROM deliveries WHERE reference=?", (item.reference,)
        ).fetchone()
        return public(row)


@router.get("/jobs")
def jobs(origin: str | None = None):
    with database() as conn:
        if origin:
            rows = conn.execute(
                "SELECT * FROM deliveries WHERE reissue_of=? ORDER BY id DESC LIMIT 100",
                (origin,),
            )
        else:
            rows = conn.execute("SELECT * FROM deliveries ORDER BY id DESC LIMIT 100")
        return [public(row) for row in rows]


@router.get("/jobs/reference/{reference}")
def lookup_reference(reference: str):
    """按业务号找回唯一记录：原申请编号全局唯一，结果也唯一。"""
    with database() as conn:
        row = conn.execute(
            "SELECT * FROM deliveries WHERE reference=?", (reference,)
        ).fetchone()
        if row is None:
            raise HTTPException(404, "投递不存在")
        return public(row)


@router.post("/jobs/{job_id}/withdraw")
def withdraw(job_id: int, item: Withdraw):
    with database() as conn:
        row = conn.execute("SELECT * FROM deliveries WHERE id=?", (job_id,)).fetchone()
        if row is None:
            raise HTTPException(404, "投递不存在")
        if row["withdrawn"]:
            raise HTTPException(409, "投递已撤回，撤回为终态")
        if row["done"]:
            raise HTTPException(409, "已完成的投递不能撤回")
        token = uuid4().hex
        # 清理租约：旧动作的领取凭据随即失效，撤回记录不再进入领取队列。
        conn.execute(
            "UPDATE deliveries SET withdrawn=1, withdraw_token=?, worker=NULL, token=NULL, "
            "expires=NULL WHERE id=?",
            (token, job_id),
        )
        return dict(id=job_id, state="已撤回", withdraw_token=token, operator=item.operator)


@router.post("/claim")
def claim(item: Lease):
    with database() as conn:
        now = time.time()
        row = conn.execute(
            "SELECT id FROM deliveries WHERE done=0 AND withdrawn=0 "
            "AND COALESCE(expires,0)<=? ORDER BY id LIMIT 1",
            (now,),
        ).fetchone()
        if row is None:
            raise HTTPException(409, "暂时没有可领取的投递")
        token = uuid4().hex
        conn.execute(
            "UPDATE deliveries SET worker=?,token=?,expires=? WHERE id=?",
            (item.worker, token, now + 60, row["id"]),
        )
        return dict(id=row["id"], token=token, expires=now + 60)


@router.post("/jobs/{job_id}/ack")
def acknowledge(job_id: int, receipt: Receipt):
    with database() as conn:
        row = conn.execute("SELECT * FROM deliveries WHERE id=?", (job_id,)).fetchone()
        if row is None:
            raise HTTPException(404, "投递不存在")

        if row["withdrawn"]:
            # 迟到成功回执对应已撤回的旧内容：只登记为原尝试事实，
            # 保留评估平台确认号，绝不把撤回改成成功。
            attempts, _ = _append_attempt(
                row, route="迟到回执", confirmation=receipt.confirmation, note=receipt.note
            )
            conn.execute(
                "UPDATE deliveries SET attempts=? WHERE id=?",
                (json.dumps(attempts, ensure_ascii=False), job_id),
            )
            replacement = conn.execute(
                "SELECT reference FROM deliveries WHERE reissue_of=? LIMIT 1",
                (row["reference"],),
            ).fetchone()
            return dict(
                id=job_id,
                state="已撤回",
                registered=True,
                confirmation=receipt.confirmation,
                attempts=attempts,
                replacement=replacement["reference"] if replacement else None,
                next_actions=LATE_RECEIPT_ACTIONS,
            )

        if row["token"] != receipt.token or (
            not row["done"] and row["expires"] <= time.time()
        ):
            raise HTTPException(409, "租约已失效，重新领取后确认")
        attempts, _ = _append_attempt(
            row, route="完成回执", confirmation=receipt.confirmation, note=receipt.note
        )
        conn.execute(
            "UPDATE deliveries SET done=1, attempts=? WHERE id=?",
            (json.dumps(attempts, ensure_ascii=False), job_id),
        )
        return dict(id=job_id, state="已完成", confirmation=receipt.confirmation, attempts=attempts)


@router.post("/jobs/{job_id}/review")
def handoff_review(job_id: int, item: Review):
    """把撤回后的迟到回执转交复核人，留痕新旧内容关联核对。"""
    with database() as conn:
        row = conn.execute("SELECT * FROM deliveries WHERE id=?", (job_id,)).fetchone()
        if row is None:
            raise HTTPException(404, "投递不存在")
        if not row["withdrawn"]:
            raise HTTPException(409, "只有已撤回投递的迟到回执需要复核")
        attempts, _ = _append_attempt(
            row, route="复核", confirmation=item.confirmation, note=item.note
        )
        conn.execute(
            "UPDATE deliveries SET attempts=? WHERE id=?",
            (json.dumps(attempts, ensure_ascii=False), job_id),
        )
        return dict(id=job_id, state="已撤回", routed="复核", attempts=attempts)
