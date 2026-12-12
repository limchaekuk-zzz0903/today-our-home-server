"""식사 영양 계산(순수 함수) 단위 테스트."""
import pytest

from meal_nutrition import (
    AGE_GROUPS, DEFAULT_AGE_GROUP, clean_analysis, clean_recommendation,
    fallback_recommendation, summarize_day,
)


def _analysis(**over):
    base = {
        "is_food": True, "menu": "김치찌개와 밥",
        "items": [{"name": "밥", "amount": "1공기"}, {"name": "김치찌개", "amount": "1그릇"}],
        "kcal": 650, "carbs_g": 90, "protein_g": 25, "fat_g": 18, "sugar_g": 6,
        "fiber_g": 6, "sodium_mg": 1800,
        "groups": {"grains": 1, "protein": 1, "vegetables": 2, "fruits": 0, "dairy": 0, "fats_sugars": 1},
        "comment": "잘 먹었어요!",
    }
    base.update(over)
    return base


def test_clean_analysis_returns_none_when_not_food():
    assert clean_analysis({"is_food": False, "menu": "고양이"}) is None
    assert clean_analysis("not a dict") is None


def test_clean_analysis_clamps_bad_numbers_and_text():
    raw = _analysis(kcal=-5, protein_g="NaN", sodium_mg=10**9, menu="x" * 500,
                    groups={"grains": 99, "protein": "2"}, items=[{"name": ""}, "bad"])
    a = clean_analysis(raw)
    assert a["kcal"] == 0
    assert a["protein_g"] == 0
    assert a["sodium_mg"] == 15000
    assert len(a["menu"]) == 60
    assert a["groups"]["grains"] == 10.0
    assert a["groups"]["protein"] == 2.0
    assert a["groups"]["dairy"] == 0
    assert a["items"] == []


def test_summarize_day_marks_groups_and_hints():
    a = clean_analysis(_analysis())
    s = summarize_day([a, a], "child")
    assert s["meals"] == 2
    assert s["totals"]["kcal"] == 1300
    assert s["kcal_target"] == AGE_GROUPS["child"].kcal
    status = {g["key"]: g["status"] for g in s["groups"]}
    assert status["vegetables"] == "good"   # 4 / 5 ≥ 0.8
    assert status["grains"] == "low"        # 2 / 3
    assert status["fruits"] == "none"
    assert "fruits" in s["missing"] and "vegetables" not in s["missing"]
    assert any("짜게" in h for h in s["hints"])  # 3600mg > 1600mg


def test_summarize_day_unknown_age_uses_adult_and_empty_day_has_no_hints():
    s = summarize_day([], "unknown")
    assert s["age_group"] == DEFAULT_AGE_GROUP
    assert s["meals"] == 0 and s["hints"] == []


def test_fallback_recommendation_fills_missing_groups_and_is_stable():
    s = summarize_day([clean_analysis(_analysis())], "adult")
    r1 = fallback_recommendation(s, "u1:2026-12-12")
    r2 = fallback_recommendation(s, "u1:2026-12-12")
    assert r1 == r2
    assert [m["meal_type"] for m in r1["meals"]] == ["breakfast", "lunch", "dinner", "snack"]
    assert r1["source"] == "basic"
    snack = r1["meals"][-1]
    assert set(snack["groups"]) & {"fruits", "dairy"}  # 과일·우유가 부족한 날 간식은 그쪽으로
    assert "을(를)" not in r1["tip"] and "을(를)" not in "".join(m["why"] for m in r1["meals"])


@pytest.mark.parametrize("raw", [None, {}, {"meals": []}, {"meals": [{"meal_type": "brunch", "menu": "x"}]}])
def test_clean_recommendation_rejects_empty(raw):
    assert clean_recommendation(raw) is None


def test_clean_recommendation_dedupes_and_sorts():
    r = clean_recommendation({"tip": "물 많이", "meals": [
        {"meal_type": "dinner", "menu": "된장찌개", "why": "채소", "groups": ["vegetables", "bogus"]},
        {"meal_type": "breakfast", "menu": "죽", "why": "", "groups": []},
        {"meal_type": "dinner", "menu": "중복", "why": "", "groups": []},
    ]})
    assert [m["meal_type"] for m in r["meals"]] == ["breakfast", "dinner"]
    assert r["meals"][1]["groups"] == ["vegetables"]
    assert r["source"] == "ai"
