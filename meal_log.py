"""우리집 식사 기록 (/meal/) — 사진으로 식사를 남기면 영양을 어림잡고 내일 메뉴를 권한다.

웹 페이지(server/meal_web/)를 서버가 그대로 서빙하고, 앱은 지혜섬 탐험대처럼 웹뷰로 연다.
고도화는 이 파일과 meal_web/ 만 고쳐 배포하면 된다(앱 업데이트 불필요).

인증: 앱 웹뷰가 /meal/ 첫 요청에 X-Device 헤더를 싣는다 → 세션 토큰을 HttpOnly 쿠키
(path=/meal)로 준다. 이후 api 호출은 쿠키로. 헤더도 쿠키도 없으면(일반 브라우저) 401.

기록 단위는 '먹은 사람(user_id)'. 아이 대신 부모가 올릴 수 있게 가족 누구든 남의
식사를 올릴 수 있고, 고치기·지우기는 올린 기기·먹은 사람·부모만 할 수 있다.
"""
from __future__ import annotations

import asyncio
import base64
import binascii
import functools
import hashlib
import json
import logging
import os
import re
import uuid
from dataclasses import dataclass
from datetime import date as date_cls, datetime, timedelta, timezone
from typing import Any, Awaitable, Callable, Dict, List, Optional

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response

import meal_ai
from meal_nutrition import (
    AGE_GROUPS, MEAL_TYPES, age_group, fallback_recommendation, summarize_day,
)

log = logging.getLogger("meal_log")

SESSION_TABLE = "meal_sessions"
COOKIE = "toh_meal"
COOKIE_PATH = "/meal"

INIT_STMTS = [
    """CREATE TABLE IF NOT EXISTS meal_sessions (
        token       TEXT PRIMARY KEY,
        device_id   TEXT NOT NULL,
        user_id     TEXT NOT NULL,
        expires_at  BIGINT NOT NULL
    )""",
    # photo = 작은 사진(base64 JPEG). 분석용 큰 사진은 저장하지 않고 분석에만 쓴다.
    # status: analyzing → done | not_food | failed, 인공지능이 없으면 manual.
    """CREATE TABLE IF NOT EXISTS meal_logs (
        id          TEXT PRIMARY KEY,
        family_id   TEXT NOT NULL,
        user_id     TEXT NOT NULL,
        logged_by   TEXT NOT NULL,
        date        TEXT NOT NULL,
        meal_type   TEXT NOT NULL,
        eaten_time  TEXT,
        menu        TEXT NOT NULL DEFAULT '',
        photo       TEXT,
        status      TEXT NOT NULL,
        analysis    TEXT,
        error       TEXT,
        created_at  TEXT NOT NULL,
        updated_at  TEXT NOT NULL
    )""",
    "CREATE INDEX IF NOT EXISTS idx_meal_logs_day ON meal_logs (family_id, date)",
    """CREATE TABLE IF NOT EXISTS meal_profiles (
        user_id     TEXT PRIMARY KEY,
        age_group   TEXT NOT NULL,
        source      TEXT NOT NULL DEFAULT 'user',
        updated_at  TEXT NOT NULL
    )""",
    """CREATE TABLE IF NOT EXISTS meal_recos (
        user_id     TEXT NOT NULL,
        date        TEXT NOT NULL,
        signature   TEXT NOT NULL,
        reco        TEXT NOT NULL,
        created_at  TEXT NOT NULL,
        PRIMARY KEY (user_id, date)
    )""",
]
# 회원 탈퇴 때 user_id 로 지울 표들.
USER_TABLES = ("meal_logs", "meal_profiles", "meal_recos", "meal_sessions")

_WEB_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "meal_web")
_WEB_FILES = {
    "index.html": "text/html; charset=utf-8",
    "app.js": "text/javascript; charset=utf-8",
    "style.css": "text/css; charset=utf-8",
}
_MAX_BODY = 4 * 1024 * 1024
_MAX_PHOTO = 2_500_000      # 분석용 사진(디코딩 후 바이트)
_MAX_THUMB = 300_000        # 저장용 작은 사진
_DAILY_AI_LIMIT = int(os.environ.get("MEAL_AI_DAILY_LIMIT", "60"))  # 가족당 하루 분석 수
_STALE_ANALYSIS = timedelta(minutes=3)  # 서버가 재시작돼 멈춘 분석은 실패로 돌린다
_MENU_MAX = 60
_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_TIME_RE = re.compile(r"^([01]\d|2[0-3]):[0-5]\d$")
_DATA_URL_RE = re.compile(r"^data:(image/(?:jpeg|png|webp));base64,([A-Za-z0-9+/=\s]+)$")
_MAGIC = {"image/jpeg": b"\xff\xd8\xff", "image/png": b"\x89PNG", "image/webp": b"RIFF"}
_ADMIN_ROLES = {"leader", "parent"}
# 앱 가입 때 고른 '나는 누구'(자녀·부모님…) → 나이대. '나'는 알 수 없어 가족 안 역할로 정한다.
_ROLE_HINT_AGE = {"child": "child", "parent": "senior", "spouse": "adult", "guardian": "adult"}

_tasks: set = set()  # 백그라운드 분석이 끝나기 전에 가비지 수거되지 않게 붙잡아 둔다


@dataclass(frozen=True)
class Deps:
    """main.py 에서 넘겨받는 것들 — 이 모듈이 main 을 import 하지 않게(순환 방지)."""
    db: Any
    issue_session: Callable[[Request, str], Awaitable[Optional[str]]]
    session_user: Callable[[Request, str, str], Awaitable[Optional[dict]]]
    family_members: Callable[[str], Awaitable[Any]]
    broadcast_meal_plan: Callable[[str], Awaitable[None]]
    is_https: Callable[[Request], bool]


class ApiError(Exception):
    def __init__(self, status: int, detail: str):
        super().__init__(detail)
        self.status = status
        self.detail = detail


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _parse_ts(v: Any) -> Optional[datetime]:
    if isinstance(v, datetime):
        return v if v.tzinfo else v.replace(tzinfo=timezone.utc)
    try:
        d = datetime.fromisoformat(str(v))
        return d if d.tzinfo else d.replace(tzinfo=timezone.utc)
    except ValueError:
        return None


def _valid_date(v: Any) -> str:
    s = str(v or "")
    if not _DATE_RE.match(s):
        raise ApiError(400, "날짜 형식이 맞지 않아요")
    try:
        date_cls.fromisoformat(s)
    except ValueError as e:
        raise ApiError(400, "없는 날짜예요") from e
    return s


def _next_day(day: str) -> str:
    return (date_cls.fromisoformat(day) + timedelta(days=1)).isoformat()


def decode_image(data_url: Any, limit: int) -> tuple:
    """data:image/...;base64,... → (media_type, base64 문자열). 형식·크기·실제 이미지인지 확인."""
    m = _DATA_URL_RE.match(str(data_url or "").strip())
    if not m:
        raise ApiError(400, "사진 형식이 맞지 않아요 (JPEG·PNG·WEBP)")
    media_type, b64 = m.group(1), re.sub(r"\s", "", m.group(2))
    try:
        raw = base64.b64decode(b64, validate=True)
    except (binascii.Error, ValueError) as e:
        raise ApiError(400, "사진을 읽지 못했어요") from e
    if len(raw) > limit:
        raise ApiError(413, "사진이 너무 커요")
    if not raw.startswith(_MAGIC[media_type]):
        raise ApiError(400, "사진 파일이 아니에요")
    return media_type, b64


def _log_out(row: dict, names: Dict[str, str]) -> dict:
    analysis = None
    if row.get("analysis"):
        try:
            analysis = json.loads(row["analysis"])
        except json.JSONDecodeError:
            analysis = None
    return {
        "id": row["id"],
        "user_id": row["user_id"],
        "name": names.get(row["user_id"], ""),
        "logged_by": row["logged_by"],
        "date": row["date"],
        "meal_type": row["meal_type"],
        "eaten_time": row.get("eaten_time"),
        "menu": row.get("menu") or (analysis or {}).get("menu", ""),
        "has_photo": bool(row.get("photo")),
        "status": row["status"],
        "error": row.get("error"),
        "analysis": analysis,
        "created_at": str(row.get("created_at")),
    }


def register(app: FastAPI, deps: Deps) -> None:
    db = deps.db

    async def who(request: Request) -> dict:
        """쿠키 세션 → 나(기기·계정)와 가족 구성원. 가족이 없으면 400."""
        me = await deps.session_user(request, SESSION_TABLE, COOKIE)
        if not me:
            raise ApiError(401, "앱에서 다시 열어 주세요")
        device = await db.fetchrow("SELECT id, family_id, user_name FROM devices WHERE id = ?",
                                   me["device_id"])
        if not device or not device.get("family_id"):
            raise ApiError(400, "가족 그룹에 들어가면 쓸 수 있어요")
        _, members = await deps.family_members(device["family_id"])
        people: Dict[str, dict] = {}
        for m in members:
            uid = m.get("user_id")
            if uid and uid not in people:  # 한 사람이 기기를 여럿 쓰면 한 번만
                people[uid] = {"user_id": uid, "name": m.get("user_name") or "가족",
                               "role": m.get("family_role") or "member"}
        my_role = people.get(me["user_id"], {}).get("role", "member")
        return {"user_id": me["user_id"], "device_id": me["device_id"],
                "family_id": device["family_id"], "people": people,
                "is_admin": my_role in _ADMIN_ROLES}

    def endpoint(fn):
        """ApiError 를 JSON 응답으로. (wraps 로 원래 시그니처를 남겨야 FastAPI 가 경로 인자를 넘긴다.)"""
        @functools.wraps(fn)
        async def wrapper(request: Request, **kw):
            try:
                return await fn(request, **kw)
            except ApiError as e:
                return JSONResponse({"detail": e.detail}, status_code=e.status)
        return wrapper

    async def body_json(request: Request) -> dict:
        raw = await request.body()
        if len(raw) > _MAX_BODY:
            raise ApiError(413, "보낸 내용이 너무 커요")
        try:
            data = json.loads(raw or b"{}")
        except json.JSONDecodeError as e:
            raise ApiError(400, "요청 형식이 맞지 않아요") from e
        if not isinstance(data, dict):
            raise ApiError(400, "요청 형식이 맞지 않아요")
        return data

    async def ages(ctx: dict) -> Dict[str, dict]:
        """사람마다 나이대. 직접 고른 값 > 앱 가입 때 고른 역할 > 가족 안 역할(부모면 어른, 아니면 어린이).

        묻지 않아도 맞게 나오도록 가입 정보로 정하고, 틀리면 '바꾸기'로 고친다.
        """
        out: Dict[str, dict] = {}
        for uid, p in ctx["people"].items():
            row = await db.fetchrow("SELECT age_group, source FROM meal_profiles WHERE user_id = ?", uid)
            if row and row["age_group"] in AGE_GROUPS:
                out[uid] = {"key": row["age_group"], "auto": row["source"] != "user"}
            else:
                out[uid] = {"key": "adult" if p["role"] in _ADMIN_ROLES else "child", "auto": True}
        return out

    async def age_label(ctx: dict, uid: str) -> str:
        return age_group((await ages(ctx))[uid]["key"]).label

    async def save_role_hint(ctx: dict, hint: Optional[str]) -> None:
        """앱이 알려 준 가입 역할(자녀·부모님 등)을 나이대로 기억. 직접 고른 값은 덮지 않는다."""
        group = _ROLE_HINT_AGE.get(hint or "")
        if not group:
            return
        await db.execute(
            "INSERT INTO meal_profiles (user_id, age_group, source, updated_at) VALUES (?, ?, 'app', ?) "
            "ON CONFLICT (user_id) DO UPDATE SET age_group = excluded.age_group, "
            "updated_at = excluded.updated_at WHERE meal_profiles.source <> 'user'",
            ctx["user_id"], group, _now())

    async def owned_log(ctx: dict, log_id: str) -> dict:
        row = await db.fetchrow("SELECT * FROM meal_logs WHERE id = ?", log_id)
        if not row or row["family_id"] != ctx["family_id"]:
            raise ApiError(404, "기록을 찾을 수 없어요")
        return row

    def can_edit(ctx: dict, row: dict) -> bool:
        return (ctx["is_admin"] or row["logged_by"] == ctx["device_id"]
                or row["user_id"] == ctx["user_id"])

    async def ai_used_today(family_id: str) -> int:
        since = (datetime.now(timezone.utc) - timedelta(days=1)).isoformat()
        return int(await db.fetchval(
            "SELECT COUNT(*) FROM meal_logs WHERE family_id = ? AND created_at >= ? "
            "AND status != 'manual'", family_id, since) or 0)

    async def set_result(log_id: str, status: str, analysis: Optional[dict], error: Optional[str]):
        menu_sql = ", menu = CASE WHEN menu = '' THEN ? ELSE menu END" if analysis else ""
        args: List[Any] = [status, json.dumps(analysis, ensure_ascii=False) if analysis else None,
                           error, _now()]
        if analysis:
            args.append(analysis["menu"])
        await db.execute(
            f"UPDATE meal_logs SET status = ?, analysis = ?, error = ?, updated_at = ?{menu_sql} "
            "WHERE id = ?", *args, log_id)

    async def run_analysis(log_id: str, media_type: str, b64: str, menu: str, age_label: str):
        try:
            result = await meal_ai.analyze_photo(b64, media_type, menu, age_label)
        except meal_ai.MealAIError as e:
            await set_result(log_id, "failed", None, str(e))
            return
        except Exception as e:  # 백그라운드라 여기서 잡지 않으면 조용히 사라진다
            log.exception("meal analysis crashed: %s", e)
            await set_result(log_id, "failed", None, "분석 중 문제가 생겼어요")
            return
        if result is None:
            await set_result(log_id, "not_food", None, "음식 사진이 아닌 것 같아요")
        else:
            await set_result(log_id, "done", result, None)

    def start_analysis(log_id: str, media_type: str, b64: str, menu: str, age_label: str):
        task = asyncio.create_task(run_analysis(log_id, media_type, b64, menu, age_label))
        _tasks.add(task)
        task.add_done_callback(_tasks.discard)

    async def expire_stuck(rows: List[dict]) -> None:
        now = datetime.now(timezone.utc)
        for r in rows:
            ts = _parse_ts(r.get("updated_at"))
            if r["status"] == "analyzing" and ts and now - ts > _STALE_ANALYSIS:
                await set_result(r["id"], "failed", None, "분석이 멈췄어요. 다시 해 주세요")
                r["status"], r["error"] = "failed", "분석이 멈췄어요. 다시 해 주세요"

    # ── 페이지 ───────────────────────────────────────────────────────────────
    _cache: Dict[str, bytes] = {}

    def web_file(name: str) -> bytes:
        if name not in _cache:
            with open(os.path.join(_WEB_DIR, name), "rb") as f:
                _cache[name] = f.read()
        return _cache[name]

    @app.get("/meal", include_in_schema=False)
    async def meal_redirect():
        return Response(status_code=308, headers={"Location": "/meal/"})

    @app.get("/meal/", include_in_schema=False)
    async def meal_index(request: Request):
        resp = Response(content=web_file("index.html"), media_type=_WEB_FILES["index.html"],
                        headers={"Cache-Control": "no-cache"})
        token = await deps.issue_session(request, SESSION_TABLE)
        if token:
            resp.set_cookie(COOKIE, token, max_age=30 * 86400, path=COOKIE_PATH,
                            httponly=True, samesite="lax", secure=deps.is_https(request))
        return resp

    @app.get("/meal/{name}", include_in_schema=False)
    async def meal_static(name: str):
        if name not in _WEB_FILES:
            return JSONResponse({"detail": "없는 파일이에요"}, status_code=404)
        # 배포 때마다 바로 바뀌어야 하니 매번 확인(파일이 작아 부담 없음).
        return Response(content=web_file(name), media_type=_WEB_FILES[name],
                        headers={"Cache-Control": "no-cache"})

    # ── API ──────────────────────────────────────────────────────────────────
    @app.get("/meal/api/me", include_in_schema=False)
    @endpoint
    async def meal_me(request: Request):
        ctx = await who(request)
        await save_role_hint(ctx, request.query_params.get("role"))
        age_map = await ages(ctx)
        people = [{**p, "age_group": age_map[uid]["key"], "age_auto": age_map[uid]["auto"],
                   "is_me": uid == ctx["user_id"]}
                  for uid, p in ctx["people"].items()]
        people.sort(key=lambda p: (not p["is_me"], p["name"]))
        return {
            "me": ctx["user_id"],
            "is_admin": ctx["is_admin"],
            "people": people,
            "ai": meal_ai.available(),
            "age_groups": [{"key": g.key, "label": g.label} for g in AGE_GROUPS.values()],
        }

    @app.put("/meal/api/profile", include_in_schema=False)
    @endpoint
    async def meal_set_profile(request: Request):
        ctx = await who(request)
        data = await body_json(request)
        uid, group = data.get("user_id"), data.get("age_group")
        if uid not in ctx["people"]:
            raise ApiError(404, "가족 구성원이 아니에요")
        if group not in AGE_GROUPS:
            raise ApiError(400, "나이대를 골라 주세요")
        if uid != ctx["user_id"] and not ctx["is_admin"]:
            raise ApiError(403, "나이대는 본인이나 부모님만 바꿀 수 있어요")
        await db.execute(
            "INSERT INTO meal_profiles (user_id, age_group, source, updated_at) VALUES (?, ?, 'user', ?) "
            "ON CONFLICT (user_id) DO UPDATE SET age_group = excluded.age_group, "
            "source = 'user', updated_at = excluded.updated_at", uid, group, _now())
        return {"status": "ok"}

    @app.get("/meal/api/day", include_in_schema=False)
    @endpoint
    async def meal_day(request: Request):
        """그날 가족 모두의 식사와 사람별 요약."""
        ctx = await who(request)
        day = _valid_date(request.query_params.get("date"))
        rows = await db.fetch(
            "SELECT id, user_id, logged_by, date, meal_type, eaten_time, menu, "
            "CASE WHEN photo IS NULL THEN NULL ELSE '1' END AS photo, status, analysis, error, "
            "created_at, updated_at FROM meal_logs WHERE family_id = ? AND date = ? "
            "ORDER BY eaten_time, created_at", ctx["family_id"], day)
        rows = [r for r in rows if r["user_id"] in ctx["people"]]  # 가족을 떠난 사람은 뺀다
        await expire_stuck(rows)
        names = {uid: p["name"] for uid, p in ctx["people"].items()}
        logs = [_log_out(r, names) for r in rows]
        age_map = await ages(ctx)
        summaries = {}
        for uid in ctx["people"]:
            mine = [l["analysis"] for l in logs if l["user_id"] == uid and l["status"] == "done"]
            summaries[uid] = {**summarize_day(mine, age_map[uid]["key"]),
                              "logged": sum(1 for l in logs if l["user_id"] == uid)}
        return {"date": day, "logs": logs, "summaries": summaries,
                "editable": [l["id"] for l in logs
                             if can_edit(ctx, {"logged_by": l["logged_by"], "user_id": l["user_id"]})]}

    @app.post("/meal/api/logs", include_in_schema=False)
    @endpoint
    async def meal_create(request: Request):
        ctx = await who(request)
        data = await body_json(request)
        uid = data.get("user_id") or ctx["user_id"]
        if uid not in ctx["people"]:
            raise ApiError(404, "가족 구성원이 아니에요")
        day = _valid_date(data.get("date"))
        meal_type = data.get("meal_type")
        if meal_type not in MEAL_TYPES:
            raise ApiError(400, "아침·점심·저녁·간식 중에 골라 주세요")
        eaten_time = data.get("eaten_time")
        if eaten_time is not None and not _TIME_RE.match(str(eaten_time)):
            raise ApiError(400, "시간 형식이 맞지 않아요")
        menu = str(data.get("menu") or "").strip()[:_MENU_MAX]
        thumb = None
        photo = None
        if data.get("thumb"):
            _, thumb = decode_image(data["thumb"], _MAX_THUMB)
        if data.get("photo"):
            photo = decode_image(data["photo"], _MAX_PHOTO)
        if not photo and not menu:
            raise ApiError(400, "사진을 올리거나 메뉴 이름을 적어 주세요")

        use_ai = bool(photo) and meal_ai.available()
        if use_ai and await ai_used_today(ctx["family_id"]) >= _DAILY_AI_LIMIT:
            use_ai = False
        status = "analyzing" if use_ai else "manual"
        log_id = str(uuid.uuid4())
        now = _now()
        await db.execute(
            "INSERT INTO meal_logs (id, family_id, user_id, logged_by, date, meal_type, eaten_time, "
            "menu, photo, status, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            log_id, ctx["family_id"], uid, ctx["device_id"], day, meal_type, eaten_time,
            menu, thumb or (photo[1] if photo and len(photo[1]) * 3 // 4 <= _MAX_THUMB else None),
            status, now, now)
        if use_ai:
            start_analysis(log_id, photo[0], photo[1], menu, await age_label(ctx, uid))
        return {"id": log_id, "status": status,
                "notice": None if use_ai or not photo else
                ("오늘 분석 횟수를 다 썼어요. 사진과 메뉴만 저장했어요" if meal_ai.available()
                 else "사진과 메뉴를 저장했어요")}

    @app.patch("/meal/api/logs/{log_id}", include_in_schema=False)
    @endpoint
    async def meal_update(request: Request, log_id: str):
        """누가·끼니·메뉴 이름 고치기. reanalyze 면 고친 이름을 힌트로 다시 분석."""
        ctx = await who(request)
        row = await owned_log(ctx, log_id)
        if not can_edit(ctx, row):
            raise ApiError(403, "올린 사람이나 먹은 사람, 부모님만 고칠 수 있어요")
        data = await body_json(request)
        menu = str(data.get("menu", row["menu"]) or "").strip()[:_MENU_MAX]
        meal_type = data.get("meal_type", row["meal_type"])
        if meal_type not in MEAL_TYPES:
            raise ApiError(400, "아침·점심·저녁·간식 중에 골라 주세요")
        uid = data.get("user_id", row["user_id"])
        if uid not in ctx["people"]:
            raise ApiError(404, "가족 구성원이 아니에요")
        await db.execute("UPDATE meal_logs SET menu = ?, meal_type = ?, user_id = ?, updated_at = ? "
                         "WHERE id = ?", menu, meal_type, uid, _now(), log_id)
        if data.get("reanalyze"):
            return await reanalyze(ctx, row, menu)
        return {"status": "ok"}

    async def reanalyze(ctx: dict, row: dict, menu: str):
        if not row.get("photo"):
            raise ApiError(400, "사진이 없는 기록은 분석할 수 없어요")
        if not meal_ai.available():
            raise ApiError(400, "사진 분석이 아직 준비되지 않았어요")
        if await ai_used_today(ctx["family_id"]) >= _DAILY_AI_LIMIT:
            raise ApiError(429, "오늘 분석 횟수를 다 썼어요. 내일 다시 해 주세요")
        await db.execute("UPDATE meal_logs SET status = 'analyzing', error = NULL, updated_at = ? "
                         "WHERE id = ?", _now(), row["id"])
        start_analysis(row["id"], "image/jpeg", row["photo"], menu,
                       await age_label(ctx, row["user_id"]))
        return {"status": "analyzing"}

    @app.post("/meal/api/logs/{log_id}/analyze", include_in_schema=False)
    @endpoint
    async def meal_reanalyze(request: Request, log_id: str):
        ctx = await who(request)
        row = await owned_log(ctx, log_id)
        if not can_edit(ctx, row):
            raise ApiError(403, "올린 사람이나 먹은 사람, 부모님만 다시 분석할 수 있어요")
        return await reanalyze(ctx, row, row.get("menu") or "")

    @app.delete("/meal/api/logs/{log_id}", include_in_schema=False)
    @endpoint
    async def meal_delete(request: Request, log_id: str):
        ctx = await who(request)
        row = await owned_log(ctx, log_id)
        if not can_edit(ctx, row):
            raise ApiError(403, "올린 사람이나 먹은 사람, 부모님만 지울 수 있어요")
        await db.execute("DELETE FROM meal_logs WHERE id = ?", log_id)
        return {"status": "ok"}

    @app.get("/meal/api/photo/{log_id}", include_in_schema=False)
    @endpoint
    async def meal_photo(request: Request, log_id: str):
        ctx = await who(request)
        row = await owned_log(ctx, log_id)
        if not row.get("photo"):
            raise ApiError(404, "사진이 없어요")
        return Response(content=base64.b64decode(row["photo"]), media_type="image/jpeg",
                        headers={"Cache-Control": "private, max-age=86400"})

    @app.get("/meal/api/reco", include_in_schema=False)
    @endpoint
    async def meal_reco(request: Request):
        """day 에 먹은 것을 보고 다음 날 메뉴를 권한다. 식사가 바뀌지 않았으면 저장해 둔 답."""
        ctx = await who(request)
        uid = request.query_params.get("user_id") or ctx["user_id"]
        if uid not in ctx["people"]:
            raise ApiError(404, "가족 구성원이 아니에요")
        day = _valid_date(request.query_params.get("date"))
        refresh = request.query_params.get("refresh") == "1"
        rows = await db.fetch(
            "SELECT id, menu, status, analysis, updated_at FROM meal_logs "
            "WHERE family_id = ? AND user_id = ? AND date = ? ORDER BY created_at",
            ctx["family_id"], uid, day)
        analyses, menus = [], []
        for r in rows:
            a = json.loads(r["analysis"]) if r.get("analysis") else None
            if r["status"] == "done" and a:
                analyses.append(a)
            if r.get("menu") or a:
                menus.append(r.get("menu") or a.get("menu"))
        age_key = (await ages(ctx))[uid]["key"]
        summary = summarize_day(analyses, age_key)
        sig_src = json.dumps([[r["id"], r["status"], str(r["updated_at"])] for r in rows]
                             + [age_key, meal_ai.available()])
        signature = hashlib.sha256(sig_src.encode()).hexdigest()[:16]
        cached = await db.fetchrow("SELECT signature, reco FROM meal_recos WHERE user_id = ? AND date = ?",
                                   uid, day)
        if cached and cached["signature"] == signature and not refresh:
            return {"for_date": _next_day(day), **json.loads(cached["reco"])}

        reco = None
        notice = None
        if meal_ai.available() and (analyses or menus):
            try:
                reco = await meal_ai.recommend(summary, menus, age_group(age_key).label)
            except meal_ai.MealAIError as e:
                notice = f"{e} 기본 추천을 보여 드려요"
        if reco is None:
            # '다른 메뉴 보기'를 누르면 기본 추천도 다른 조합이 나오게 씨앗을 바꾼다.
            seed = f"{uid}:{day}" + (f":{uuid.uuid4().hex[:6]}" if refresh else "")
            reco = fallback_recommendation(summary, seed)
        else:
            await db.execute(
                "INSERT INTO meal_recos (user_id, date, signature, reco, created_at) VALUES (?, ?, ?, ?, ?) "
                "ON CONFLICT (user_id, date) DO UPDATE SET signature = excluded.signature, "
                "reco = excluded.reco, created_at = excluded.created_at",
                uid, day, signature, json.dumps(reco, ensure_ascii=False), _now())
        return {"for_date": _next_day(day), **reco, "notice": notice}

    @app.post("/meal/api/plan", include_in_schema=False)
    @endpoint
    async def meal_add_to_plan(request: Request):
        """추천 메뉴를 가족 식단표(meal_plans)에 넣는다 — 앱의 '오늘 식단'에 바로 보인다."""
        ctx = await who(request)
        data = await body_json(request)
        day = _valid_date(data.get("date"))
        meal_type = data.get("meal_type")
        title = str(data.get("title") or "").strip()[:_MENU_MAX]
        if meal_type not in MEAL_TYPES or not title:
            raise ApiError(400, "끼니와 메뉴가 필요해요")
        dup = await db.fetchrow(
            "SELECT id FROM meal_plans WHERE family_id = ? AND date = ? AND meal_type = ? AND title = ?",
            ctx["family_id"], day, meal_type, title)
        if dup:
            return {"status": "exists"}
        now = _now()
        memo = str(data.get("memo") or "").strip()[:120] or None
        await db.execute(
            "INSERT INTO meal_plans (id, family_id, date, meal_type, title, memo, created_by, "
            "created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            str(uuid.uuid4()), ctx["family_id"], day, meal_type, title, memo, ctx["device_id"], now, now)
        await deps.broadcast_meal_plan(ctx["family_id"])
        return {"status": "ok"}
