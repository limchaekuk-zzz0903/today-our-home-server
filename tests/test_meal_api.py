"""식사 기록 API 통합 테스트 — 서버 사본을 임시 폴더에서 SQLite 로 띄우고 인공지능은 흉내 낸다."""
import base64
import importlib
import os
import shutil
import sqlite3
import sys
import time

import pytest

SERVER_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
FAM, FAM2 = "fam-1", "fam-2"
MOM, KID, STRANGER = "dev-mom", "dev-kid", "dev-other"
JPEG = b"\xff\xd8\xff\xe0" + b"\x00" * 64
PHOTO = "data:image/jpeg;base64," + base64.b64encode(JPEG).decode()
DAY = "2026-12-12"


@pytest.fixture(scope="module")
def env(tmp_path_factory):
    tmp = tmp_path_factory.mktemp("srv")
    for name in ("main.py", "meal_log.py", "meal_ai.py", "meal_nutrition.py", "learn_tts.py"):
        shutil.copy(os.path.join(SERVER_DIR, name), tmp / name)
    for d in ("meal_web", "learn"):
        shutil.copytree(os.path.join(SERVER_DIR, d), tmp / d)
    for mod in ("main", "meal_log", "meal_ai", "meal_nutrition", "learn_tts"):
        sys.modules.pop(mod, None)
    sys.path.insert(0, str(tmp))
    os.environ.pop("DATABASE_URL", None)
    main = importlib.import_module("main")
    import meal_ai
    from fastapi.testclient import TestClient

    with TestClient(main.app) as client:
        _seed(str(tmp / "today_our_home_server.db"))
        yield {"client": client, "main": main, "ai": meal_ai, "db": str(tmp / "today_our_home_server.db")}
    sys.path.remove(str(tmp))
    for mod in ("main", "meal_log", "meal_ai", "meal_nutrition", "learn_tts"):
        sys.modules.pop(mod, None)


def _seed(db):
    con = sqlite3.connect(db)
    now = "2026-12-01T00:00:00"
    for did, name, fam, uid, role in [(MOM, "엄마", FAM, "u-mom", None), (KID, "민지", FAM, "u-kid", "child"),
                                       (STRANGER, "남", FAM2, "u-other", None)]:
        con.execute("INSERT OR REPLACE INTO devices (id, user_name, family_id, family_role, created_at) "
                    "VALUES (?,?,?,?,?)", (did, name, fam, role, now))
        con.execute("INSERT OR REPLACE INTO device_secrets (device_id, secret, user_id, created_at) "
                    "VALUES (?,?,?,?)", (did, "s-" + did, uid, now))
    con.execute("INSERT OR REPLACE INTO families (id, name, created_by, created_at) VALUES (?,?,?,?)",
                (FAM, "우리집", MOM, now))
    con.execute("INSERT OR REPLACE INTO families (id, name, created_by, created_at) VALUES (?,?,?,?)",
                (FAM2, "남의집", STRANGER, now))
    con.commit()
    con.close()


def login(client, device):
    client.cookies.clear()
    r = client.get("/meal/", headers={"X-Device-ID": device, "X-Device-Secret": "s-" + device})
    assert r.status_code == 200 and "toh_meal" in r.cookies or client.cookies.get("toh_meal")
    return client


def fake_ai(env, monkeypatch, result=None, fail=None):
    ai = env["ai"]
    monkeypatch.setattr(ai, "available", lambda: True)

    async def analyze(b64, media_type, hint, age_label):
        if fail:
            raise ai.MealAIError(fail)
        return result

    monkeypatch.setattr(ai, "analyze_photo", analyze)

    async def recommend(summary, menus, age_label):
        return {"meals": [{"meal_type": "breakfast", "menu": "AI죽", "why": "채소", "groups": ["vegetables"]}],
                "tip": "물", "source": "ai"}

    monkeypatch.setattr(ai, "recommend", recommend)


def wait_status(client, log_id, want, tries=50):
    for _ in range(tries):
        logs = client.get(f"/meal/api/day?date={DAY}").json()["logs"]
        row = next(l for l in logs if l["id"] == log_id)
        if row["status"] == want:
            return row
        time.sleep(0.05)
    raise AssertionError(f"{log_id} never reached {want}: {row['status']}")


ANALYSIS = {"menu": "비빔밥", "items": [{"name": "비빔밥", "amount": "1그릇"}], "kcal": 600,
            "carbs_g": 90, "protein_g": 20, "fat_g": 15, "sugar_g": 5, "fiber_g": 8, "sodium_mg": 900,
            "groups": {"grains": 1, "protein": 1, "vegetables": 3, "fruits": 0, "dairy": 0, "fats_sugars": 1},
            "comment": "채소를 잘 먹었어요"}


def test_api_requires_cookie_from_app(env):
    c = env["client"]
    c.cookies.clear()
    assert c.get("/meal/api/me").status_code == 401
    # 헤더 없이 페이지만 열면 쿠키를 주지 않는다
    r = c.get("/meal/")
    assert r.status_code == 200 and "toh_meal" not in r.cookies


def test_meal_session_does_not_kill_learn_session(env):
    c = env["client"]
    c.cookies.clear()
    h = {"X-Device-ID": MOM, "X-Device-Secret": "s-" + MOM}
    c.get("/learn/", headers=h)
    learn_cookie = c.cookies.get("toh_learn")
    c.get("/meal/", headers=h)
    con = sqlite3.connect(env["db"])
    assert con.execute("SELECT COUNT(*) FROM learn_sessions WHERE token = ?", (learn_cookie,)).fetchone()[0] == 1
    con.close()


def test_me_lists_family_only(env):
    c = login(env["client"], MOM)
    me = c.get("/meal/api/me").json()
    assert me["me"] == "u-mom" and me["is_admin"] is True
    assert {p["user_id"] for p in me["people"]} == {"u-mom", "u-kid"}


def test_photo_log_is_analyzed_in_background(env, monkeypatch):
    fake_ai(env, monkeypatch, result=ANALYSIS)
    c = login(env["client"], MOM)
    r = c.post("/meal/api/logs", json={"user_id": "u-kid", "date": DAY, "meal_type": "lunch",
                                       "eaten_time": "12:30", "photo": PHOTO, "thumb": PHOTO})
    assert r.status_code == 200 and r.json()["status"] == "analyzing"
    row = wait_status(c, r.json()["id"], "done")
    assert row["menu"] == "비빔밥" and row["analysis"]["kcal"] == 600 and row["has_photo"]
    day = c.get(f"/meal/api/day?date={DAY}").json()
    assert day["summaries"]["u-kid"]["meals"] == 1
    assert c.get(f"/meal/api/photo/{row['id']}").content == JPEG


def test_failed_analysis_shows_reason_and_can_retry(env, monkeypatch):
    fake_ai(env, monkeypatch, fail="분석 서비스가 잠시 응답하지 않아요")
    c = login(env["client"], KID)
    r = c.post("/meal/api/logs", json={"date": DAY, "meal_type": "snack", "photo": PHOTO})
    row = wait_status(c, r.json()["id"], "failed")
    assert row["error"] == "분석 서비스가 잠시 응답하지 않아요"
    fake_ai(env, monkeypatch, result=None)  # 다시 해 보니 음식이 아니었다
    assert c.post(f"/meal/api/logs/{row['id']}/analyze").json()["status"] == "analyzing"
    assert wait_status(c, row["id"], "not_food")["error"]


def test_without_ai_saves_manual_and_needs_photo_or_menu(env, monkeypatch):
    monkeypatch.setattr(env["ai"], "available", lambda: False)
    c = login(env["client"], KID)
    assert c.post("/meal/api/logs", json={"date": DAY, "meal_type": "dinner"}).status_code == 400
    r = c.post("/meal/api/logs", json={"date": DAY, "meal_type": "dinner", "menu": "라면"})
    assert r.json()["status"] == "manual"


@pytest.mark.parametrize("body,code", [
    ({"date": "2026-13-40", "meal_type": "lunch", "menu": "x"}, 400),
    ({"date": DAY, "meal_type": "brunch", "menu": "x"}, 400),
    ({"date": DAY, "meal_type": "lunch", "eaten_time": "25:00", "menu": "x"}, 400),
    ({"date": DAY, "meal_type": "lunch", "photo": "data:image/jpeg;base64,aGVsbG8="}, 400),  # JPEG 아님
    ({"date": DAY, "meal_type": "lunch", "photo": "data:text/html;base64,PGI+"}, 400),
    ({"user_id": "u-other", "date": DAY, "meal_type": "lunch", "menu": "x"}, 404),  # 남의 가족
])
def test_create_validates_input(env, body, code):
    c = login(env["client"], KID)
    assert c.post("/meal/api/logs", json=body).status_code == code


def test_other_family_cannot_see_or_touch(env, monkeypatch):
    monkeypatch.setattr(env["ai"], "available", lambda: False)
    c = login(env["client"], MOM)
    log_id = c.post("/meal/api/logs", json={"date": DAY, "meal_type": "lunch", "menu": "김밥"}).json()["id"]
    c = login(env["client"], STRANGER)
    assert all(l["id"] != log_id for l in c.get(f"/meal/api/day?date={DAY}").json()["logs"])
    assert c.delete(f"/meal/api/logs/{log_id}").status_code == 404
    assert c.get(f"/meal/api/photo/{log_id}").status_code == 404


def test_kid_cannot_delete_moms_own_meal_but_mom_can_delete_kids(env, monkeypatch):
    monkeypatch.setattr(env["ai"], "available", lambda: False)
    c = login(env["client"], MOM)
    moms = c.post("/meal/api/logs", json={"date": DAY, "meal_type": "dinner", "menu": "엄마 저녁"}).json()["id"]
    c = login(env["client"], KID)
    kids = c.post("/meal/api/logs", json={"date": DAY, "meal_type": "dinner", "menu": "민지 저녁"}).json()["id"]
    assert c.delete(f"/meal/api/logs/{moms}").status_code == 403
    assert c.patch(f"/meal/api/logs/{moms}", json={"menu": "장난"}).status_code == 403
    c = login(env["client"], MOM)
    assert c.delete(f"/meal/api/logs/{kids}").status_code == 200


def test_age_profile_self_or_parent_only(env):
    c = login(env["client"], KID)
    assert c.put("/meal/api/profile", json={"user_id": "u-mom", "age_group": "senior"}).status_code == 403
    assert c.put("/meal/api/profile", json={"user_id": "u-kid", "age_group": "nope"}).status_code == 400
    assert c.put("/meal/api/profile", json={"user_id": "u-kid", "age_group": "child"}).status_code == 200
    me = c.get("/meal/api/me").json()
    assert next(p for p in me["people"] if p["user_id"] == "u-kid")["age_group"] == "child"


def test_age_comes_from_signup_info_without_asking(env):
    c = login(env["client"], MOM)
    me = c.get("/meal/api/me").json()
    mom = next(p for p in me["people"] if p["user_id"] == "u-mom")
    assert mom["age_group"] == "adult" and mom["age_auto"] is True  # 가족 대표 → 어른

    # 앱 가입 때 '부모님(조부모)'를 골랐다면 65살 이상으로
    me = c.get("/meal/api/me?role=parent").json()
    assert next(p for p in me["people"] if p["user_id"] == "u-mom")["age_group"] == "senior"

    # 직접 고른 값은 앱 정보가 덮지 않는다
    assert c.put("/meal/api/profile", json={"user_id": "u-mom", "age_group": "adult"}).status_code == 200
    me = c.get("/meal/api/me?role=child").json()
    mom = next(p for p in me["people"] if p["user_id"] == "u-mom")
    assert mom["age_group"] == "adult" and mom["age_auto"] is False

    # 모르는 역할 값은 무시
    assert c.get("/meal/api/me?role=hacker").status_code == 200


def test_member_without_profile_is_treated_as_child(env):
    con = sqlite3.connect(env["db"])
    con.execute("DELETE FROM meal_profiles WHERE user_id = 'u-kid'")
    con.commit()
    con.close()
    c = login(env["client"], MOM)
    kid = next(p for p in c.get("/meal/api/me").json()["people"] if p["user_id"] == "u-kid")
    assert kid["age_group"] == "child" and kid["age_auto"] is True


def test_fix_who_ate_after_quick_upload(env, monkeypatch):
    monkeypatch.setattr(env["ai"], "available", lambda: False)
    c = login(env["client"], MOM)
    log_id = c.post("/meal/api/logs", json={"date": DAY, "meal_type": "snack", "photo": PHOTO}).json()["id"]
    assert c.patch(f"/meal/api/logs/{log_id}", json={"user_id": "u-other"}).status_code == 404
    assert c.patch(f"/meal/api/logs/{log_id}", json={"user_id": "u-kid", "meal_type": "dinner"}).status_code == 200
    row = next(l for l in c.get(f"/meal/api/day?date={DAY}").json()["logs"] if l["id"] == log_id)
    assert row["user_id"] == "u-kid" and row["meal_type"] == "dinner"


def test_reco_falls_back_without_ai_and_uses_ai_when_available(env, monkeypatch):
    monkeypatch.setattr(env["ai"], "available", lambda: False)
    c = login(env["client"], KID)
    r = c.get(f"/meal/api/reco?date={DAY}").json()
    assert r["source"] == "basic" and r["for_date"] == "2026-12-13" and len(r["meals"]) == 4
    fake_ai(env, monkeypatch, result=ANALYSIS)
    r = c.get(f"/meal/api/reco?date={DAY}").json()
    assert r["source"] == "ai" and r["meals"][0]["menu"] == "AI죽"


def test_add_reco_to_family_meal_plan_once(env):
    c = login(env["client"], KID)
    body = {"date": "2026-12-13", "meal_type": "breakfast", "title": "달걀 채소죽", "memo": "채소"}
    assert c.post("/meal/api/plan", json=body).json()["status"] == "ok"
    assert c.post("/meal/api/plan", json=body).json()["status"] == "exists"
    con = sqlite3.connect(env["db"])
    assert con.execute("SELECT COUNT(*) FROM meal_plans WHERE family_id = ? AND title = ?",
                       (FAM, "달걀 채소죽")).fetchone()[0] == 1
    con.close()


def test_stuck_analysis_turns_failed(env):
    con = sqlite3.connect(env["db"])
    con.execute("INSERT INTO meal_logs (id, family_id, user_id, logged_by, date, meal_type, menu, status, "
                "created_at, updated_at) VALUES ('stuck', ?, 'u-mom', ?, ?, 'lunch', '', 'analyzing', ?, ?)",
                (FAM, MOM, DAY, "2026-12-01T00:00:00+00:00", "2026-12-01T00:00:00+00:00"))
    con.commit()
    con.close()
    c = login(env["client"], MOM)
    row = next(l for l in c.get(f"/meal/api/day?date={DAY}").json()["logs"] if l["id"] == "stuck")
    assert row["status"] == "failed"


def test_account_delete_removes_meal_data(env, monkeypatch):
    monkeypatch.setattr(env["ai"], "available", lambda: False)
    c = login(env["client"], KID)
    c.post("/meal/api/logs", json={"date": DAY, "meal_type": "snack", "menu": "사과"})
    c.cookies.clear()
    r = c.delete("/api/auth/account", headers={"X-Device-ID": KID, "X-Device-Secret": "s-" + KID})
    assert r.status_code == 200
    con = sqlite3.connect(env["db"])
    for table in ("meal_logs", "meal_profiles", "meal_sessions"):
        assert con.execute(f"SELECT COUNT(*) FROM {table} WHERE user_id = 'u-kid'").fetchone()[0] == 0, table
    con.close()
