"""식사 기록의 영양 계산 — 서버·DB·인공지능과 무관한 순수 함수만 둔다.

기준은 '대략적인 하루 기준'이다. 한국인 영양소 섭취기준(2020)과 식품구성자전거의
권장 섭취 횟수를 나이대별로 단순화했다. 진단이나 처방이 아니라 "오늘 채소가
적었네" 정도를 알려 주는 용도라, 숫자는 둥글게 잡았다.
"""
from __future__ import annotations

import hashlib
from dataclasses import dataclass
from typing import Dict, Iterable, List, Optional

MEAL_TYPES = ("breakfast", "lunch", "dinner", "snack")
MEAL_TYPE_KO = {"breakfast": "아침", "lunch": "점심", "dinner": "저녁", "snack": "간식"}

# 식품구성자전거의 6가지 식품군. 유지·당류는 '덜 먹을수록 좋은' 쪽이라 목표에서 뺀다.
FOOD_GROUPS = ("grains", "protein", "vegetables", "fruits", "dairy", "fats_sugars")
TARGET_GROUPS = ("grains", "protein", "vegetables", "fruits", "dairy")
FOOD_GROUP_KO = {
    "grains": "밥·빵·면",
    "protein": "고기·생선·달걀·콩",
    "vegetables": "채소",
    "fruits": "과일",
    "dairy": "우유·치즈",
    "fats_sugars": "기름·단것",
}

# 기준 비율: 이만큼 채우면 '충분', 이보다 적지만 조금이라도 먹었으면 '조금 더'.
ENOUGH_RATIO = 0.8
SUGAR_HIGH_G = 50
SODIUM_WARN_RATIO = 1.0


@dataclass(frozen=True)
class AgeGroup:
    key: str
    label: str
    kcal: int
    protein_g: int
    fiber_g: int
    sodium_mg: int  # 이보다 많으면 '짜게 먹었어요'
    servings: Dict[str, float]


AGE_GROUPS: Dict[str, AgeGroup] = {
    g.key: g
    for g in (
        AgeGroup("toddler", "3~5살", 1400, 20, 15, 1200,
                 {"grains": 2, "protein": 2, "vegetables": 4, "fruits": 1, "dairy": 2}),
        AgeGroup("child", "6~11살", 1800, 35, 20, 1600,
                 {"grains": 3, "protein": 3, "vegetables": 5, "fruits": 1, "dairy": 2}),
        AgeGroup("teen", "12~18살", 2300, 55, 25, 2300,
                 {"grains": 3.5, "protein": 5, "vegetables": 7, "fruits": 2, "dairy": 2}),
        AgeGroup("adult", "어른", 2200, 55, 25, 2300,
                 {"grains": 3.5, "protein": 5, "vegetables": 8, "fruits": 2, "dairy": 1}),
        AgeGroup("senior", "65살 이상", 1800, 55, 25, 2300,
                 {"grains": 3, "protein": 4, "vegetables": 7, "fruits": 2, "dairy": 1}),
    )
}
DEFAULT_AGE_GROUP = "adult"

NUTRIENT_KEYS = ("kcal", "carbs_g", "protein_g", "fat_g", "sugar_g", "fiber_g", "sodium_mg")
_NUTRIENT_MAX = {"kcal": 5000, "carbs_g": 800, "protein_g": 400, "fat_g": 400,
                 "sugar_g": 400, "fiber_g": 150, "sodium_mg": 15000}
_SERVING_MAX = 10.0
_TEXT_MAX = 200
_ITEMS_MAX = 12


def age_group(key: Optional[str]) -> AgeGroup:
    return AGE_GROUPS.get(key or "", AGE_GROUPS[DEFAULT_AGE_GROUP])


def _num(v, hi: float) -> float:
    try:
        x = float(v)
    except (TypeError, ValueError):
        return 0.0
    if x != x or x < 0:  # NaN·음수는 0
        return 0.0
    return min(x, hi)


def _text(v, limit: int = _TEXT_MAX) -> str:
    return str(v).strip()[:limit] if isinstance(v, (str, int, float)) else ""


def clean_analysis(raw: object) -> Optional[dict]:
    """인공지능이 돌려준 분석을 믿지 않고 범위·형식을 다시 맞춘다. 음식이 아니면 None."""
    if not isinstance(raw, dict) or not raw.get("is_food"):
        return None
    groups_raw = raw.get("groups") if isinstance(raw.get("groups"), dict) else {}
    items = []
    for it in raw.get("items") or []:
        if isinstance(it, dict) and _text(it.get("name")):
            items.append({"name": _text(it.get("name"), 40), "amount": _text(it.get("amount"), 30)})
        if len(items) >= _ITEMS_MAX:
            break
    out = {
        "menu": _text(raw.get("menu"), 60) or (items[0]["name"] if items else "식사"),
        "items": items,
        "groups": {g: round(_num(groups_raw.get(g), _SERVING_MAX), 1) for g in FOOD_GROUPS},
        "comment": _text(raw.get("comment")),
    }
    for k in NUTRIENT_KEYS:
        out[k] = round(_num(raw.get(k), _NUTRIENT_MAX[k]))
    return out


def _group_status(have: float, target: float) -> str:
    if have >= target * ENOUGH_RATIO:
        return "good"
    return "low" if have > 0 else "none"


def summarize_day(analyses: Iterable[dict], age_key: Optional[str]) -> dict:
    """하루 동안 분석된 식사들 → 합계, 식품군별 상태, 쉬운 말 안내."""
    ag = age_group(age_key)
    totals = {k: 0.0 for k in NUTRIENT_KEYS}
    groups = {g: 0.0 for g in FOOD_GROUPS}
    count = 0
    for a in analyses:
        if not a:
            continue
        count += 1
        for k in NUTRIENT_KEYS:
            totals[k] += _num(a.get(k), _NUTRIENT_MAX[k])
        for g in FOOD_GROUPS:
            groups[g] += _num((a.get("groups") or {}).get(g), _SERVING_MAX)

    group_rows = [
        {"key": g, "label": FOOD_GROUP_KO[g], "have": round(groups[g], 1),
         "target": ag.servings[g], "status": _group_status(groups[g], ag.servings[g])}
        for g in TARGET_GROUPS
    ]
    hints: List[str] = []
    if count:
        if totals["protein_g"] < ag.protein_g * ENOUGH_RATIO:
            hints.append("단백질(고기·생선·달걀·콩)이 조금 부족해요")
        if totals["fiber_g"] < ag.fiber_g * ENOUGH_RATIO:
            hints.append("식이섬유(채소·과일·잡곡)를 더 먹으면 좋아요")
        if totals["sodium_mg"] > ag.sodium_mg * SODIUM_WARN_RATIO:
            hints.append("오늘은 조금 짜게 먹었어요. 물을 충분히 마셔요")
        if totals["sugar_g"] > SUGAR_HIGH_G:
            hints.append("단것을 많이 먹었어요")
    return {
        "age_group": ag.key,
        "age_label": ag.label,
        "meals": count,
        "totals": {k: round(v) for k, v in totals.items()},
        "kcal_target": ag.kcal,
        "groups": group_rows,
        "missing": [r["key"] for r in group_rows if r["status"] != "good"],
        "fats_sugars": round(groups["fats_sugars"], 1),
        "hints": hints,
    }


# ── 인공지능 없이도 내일 메뉴를 제안하는 기본 목록 ────────────────────────────
# 흔한 한국 가정식 위주. 각 메뉴가 채워 주는 식품군을 달아 두고,
# 오늘 부족했던 식품군을 가장 많이 채우는 메뉴를 끼니마다 고른다.
_FALLBACK_MENUS: Dict[str, List[tuple]] = {
    "breakfast": [
        ("달걀 채소죽", ("grains", "protein", "vegetables")),
        ("우유 한 잔과 바나나, 토스트", ("dairy", "fruits", "grains")),
        ("두부부침과 잡곡밥", ("protein", "grains")),
        ("요거트에 과일 얹기", ("dairy", "fruits")),
        ("달걀말이와 밥, 김", ("protein", "grains")),
    ],
    "lunch": [
        ("비빔밥", ("grains", "vegetables", "protein")),
        ("닭가슴살 샐러드와 고구마", ("protein", "vegetables", "grains")),
        ("생선구이와 밥, 나물", ("protein", "grains", "vegetables")),
        ("잔치국수와 삶은 달걀", ("grains", "protein")),
        ("치즈 채소 김밥", ("grains", "vegetables", "dairy")),
    ],
    "dinner": [
        ("된장찌개와 나물 반찬, 잡곡밥", ("vegetables", "protein", "grains")),
        ("불고기와 쌈채소", ("protein", "vegetables")),
        ("고등어조림과 시금치무침", ("protein", "vegetables")),
        ("미역국과 잡곡밥, 달걀찜", ("vegetables", "grains", "protein")),
        ("닭고기 채소볶음밥", ("grains", "protein", "vegetables")),
    ],
    "snack": [
        ("제철 과일 한 접시", ("fruits",)),
        ("우유 한 잔", ("dairy",)),
        ("방울토마토", ("vegetables", "fruits")),
        ("치즈 한 장과 사과", ("dairy", "fruits")),
        ("삶은 달걀", ("protein",)),
    ],
}


def _eul(word: str) -> str:
    """받침이 있으면 '을', 없으면 '를'."""
    ch = word[-1] if word else ""
    if "가" <= ch <= "힣":
        return "을" if (ord(ch) - 0xAC00) % 28 else "를"
    return "을(를)"


def _join_groups(keys: Iterable[str]) -> str:
    text = ", ".join(FOOD_GROUP_KO[g] for g in keys)
    return text + _eul(text)


def _rotation(seed: str, n: int) -> int:
    return int(hashlib.sha256(seed.encode()).hexdigest()[:8], 16) % n


def fallback_recommendation(summary: dict, seed: str) -> dict:
    """부족한 식품군을 많이 채우는 메뉴를 끼니마다 하나씩. 같은 날·사람은 같은 답."""
    missing = set(summary.get("missing") or TARGET_GROUPS)
    meals = []
    for mt, menus in _FALLBACK_MENUS.items():
        start = _rotation(f"{seed}:{mt}", len(menus))
        ordered = menus[start:] + menus[:start]  # 같은 점수면 날마다 다른 메뉴가 앞에 온다
        name, groups = max(ordered, key=lambda m: len(missing.intersection(m[1])))
        filled = [g for g in groups if g in missing]
        why = f"{_join_groups(filled)} 채워 줘요" if filled else "골고루 먹기 좋은 메뉴예요"
        meals.append({"meal_type": mt, "menu": name, "why": why, "groups": list(groups)})
    if summary.get("meals") and missing:
        tip = f"오늘 부족했던 {_join_groups(g for g in TARGET_GROUPS if g in missing)} 내일 챙겨 봐요"
    else:
        tip = "골고루 맛있게 먹어요"
    return {"meals": meals, "tip": tip, "source": "basic"}


def clean_recommendation(raw: object) -> Optional[dict]:
    """인공지능 추천도 형식을 다시 맞춘다. 끼니가 하나도 없으면 None."""
    if not isinstance(raw, dict):
        return None
    meals = []
    seen = set()
    for m in raw.get("meals") or []:
        if not isinstance(m, dict):
            continue
        mt = m.get("meal_type")
        menu = _text(m.get("menu"), 60)
        if mt not in MEAL_TYPES or mt in seen or not menu:
            continue
        seen.add(mt)
        groups = [g for g in (m.get("groups") or []) if g in FOOD_GROUPS]
        meals.append({"meal_type": mt, "menu": menu, "why": _text(m.get("why"), 120), "groups": groups})
    if not meals:
        return None
    meals.sort(key=lambda m: MEAL_TYPES.index(m["meal_type"]))
    return {"meals": meals, "tip": _text(raw.get("tip"), 120), "source": "ai"}
