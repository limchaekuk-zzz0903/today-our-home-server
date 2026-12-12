"""식사 사진 분석·내일 메뉴 추천 — Claude API 호출만 맡는다.

ANTHROPIC_API_KEY 가 없거나 MEAL_AI=off 면 available() 이 False 이고, 식사 기록은
사진과 메뉴 이름만 남는다(추천은 meal_nutrition 의 기본 목록으로).
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
from typing import Optional

import anthropic

from meal_nutrition import (
    FOOD_GROUPS, MEAL_TYPES, clean_analysis, clean_recommendation,
)

log = logging.getLogger("meal_ai")

MODEL = os.environ.get("MEAL_AI_MODEL", "claude-opus-5-5")
_EFFORT = os.environ.get("MEAL_AI_EFFORT", "low")
_MAX_TOKENS = 4000
_TIMEOUT_S = 90.0
_CONCURRENCY = 3
_FALLBACK_BETA = "server-side-fallback-2026-07-01"

_client: Optional[anthropic.AsyncAnthropic] = None
_gate = asyncio.Semaphore(_CONCURRENCY)  # 한꺼번에 몰려도 동시에 3건까지만


class MealAIError(Exception):
    """사용자에게 그대로 보여 줄 수 있는 쉬운 말 오류."""


def available() -> bool:
    if os.environ.get("MEAL_AI", "on").strip().lower() == "off":
        return False
    return bool(os.environ.get("ANTHROPIC_API_KEY"))


def _get_client() -> anthropic.AsyncAnthropic:
    global _client
    if _client is None:
        _client = anthropic.AsyncAnthropic(timeout=_TIMEOUT_S)
    return _client


_NUM = {"type": "number"}
_ANALYSIS_SCHEMA = {
    "type": "object",
    "additionalProperties": False,
    "required": ["is_food", "menu", "items", "kcal", "carbs_g", "protein_g", "fat_g",
                 "sugar_g", "fiber_g", "sodium_mg", "groups", "comment"],
    "properties": {
        "is_food": {"type": "boolean"},
        "menu": {"type": "string"},
        "items": {
            "type": "array",
            "items": {
                "type": "object",
                "additionalProperties": False,
                "required": ["name", "amount"],
                "properties": {"name": {"type": "string"}, "amount": {"type": "string"}},
            },
        },
        "kcal": _NUM, "carbs_g": _NUM, "protein_g": _NUM, "fat_g": _NUM,
        "sugar_g": _NUM, "fiber_g": _NUM, "sodium_mg": _NUM,
        "groups": {
            "type": "object",
            "additionalProperties": False,
            "required": list(FOOD_GROUPS),
            "properties": {g: _NUM for g in FOOD_GROUPS},
        },
        "comment": {"type": "string"},
    },
}

_RECO_SCHEMA = {
    "type": "object",
    "additionalProperties": False,
    "required": ["meals", "tip"],
    "properties": {
        "meals": {
            "type": "array",
            "items": {
                "type": "object",
                "additionalProperties": False,
                "required": ["meal_type", "menu", "why", "groups"],
                "properties": {
                    "meal_type": {"type": "string", "enum": list(MEAL_TYPES)},
                    "menu": {"type": "string"},
                    "why": {"type": "string"},
                    "groups": {"type": "array", "items": {"type": "string", "enum": list(FOOD_GROUPS)}},
                },
            },
        },
        "tip": {"type": "string"},
    },
}

_SERVING_GUIDE = """식품군 1회 분량(식품구성자전거 기준):
- grains(곡류): 밥 1공기 210g, 국수 1대접, 식빵 2쪽 = 1회 (약 300kcal)
- protein(고기·생선·달걀·콩): 고기 60g, 생선 1토막 70g, 달걀 1개, 두부 80g = 1회 (약 100kcal)
- vegetables(채소): 익힌 나물·생채소 70g, 김치 40g = 1회
- fruits(과일): 사과 반 개, 귤 1개, 바나나 반 개 = 1회
- dairy(우유·유제품): 우유 200ml, 요구르트 1개, 치즈 1장(0.5회) = 1회
- fats_sugars(유지·당류): 기름 1작은술, 설탕 1큰술 = 1회"""

_ANALYZE_SYSTEM = f"""당신은 한국 가정의 식사 사진을 보고 영양을 어림잡는 도우미입니다.
가족 앱에서 아이부터 어르신까지 자기가 먹은 식사를 기록합니다.

사진 속 음식과 먹은 양(사진에 보이는 1인분 기준)을 보고 영양을 어림잡으세요.
- 음식 사진이 아니면 is_food 를 false 로 하고 나머지는 0이나 빈 값으로 채우세요.
- menu 는 한국어로 짧게(예: "김치찌개와 잡곡밥"). 사용자가 적은 메뉴 이름이 있으면 그것을 우선 믿으세요.
- items 는 보이는 음식마다 이름과 양(예: "1공기", "반 접시").
- 숫자는 어림값이면 충분합니다. kcal 는 1인분 전체, 나트륨은 mg, 나머지는 g.
- groups 는 아래 1회 분량 기준으로 몇 회분인지 0.5 단위로 적으세요.
{_SERVING_GUIDE}
- comment 는 먹은 사람에게 건네는 한 문장(40자 안팎). 쉬운 말로, 칭찬을 먼저 하고
  더하면 좋을 음식을 하나 권하세요. 몸매·체중 이야기, 병이나 약 이야기는 하지 마세요."""

_RECO_SYSTEM = f"""당신은 한국 가정의 식단을 도와주는 영양 도우미입니다.
한 사람이 오늘 먹은 것과 부족했던 식품군을 보고, 다음 날 끼니별 메뉴를 하나씩 제안합니다.
- breakfast, lunch, dinner, snack 각 1개, 모두 4개.
- 집에서 쉽게 만들거나 사 먹을 수 있는 흔한 한국 음식으로. 오늘 먹은 메뉴는 되도록 피하세요.
- 부족했던 식품군을 우선 채우고, 짜고 단 음식은 줄이세요.
- 나이대에 맞추세요(어린아이는 맵지 않고 먹기 쉬운 음식, 어르신은 부드럽고 싱겁게).
- why 는 그 메뉴를 고른 이유를 아이도 알아듣는 말로 30자 안팎.
- groups 는 그 메뉴가 채워 주는 식품군 키.
- tip 은 내일을 위한 한 문장(40자 안팎). 병이나 약, 체중 이야기는 하지 마세요.
{_SERVING_GUIDE}"""


async def _ask_json(system: str, content: list, schema: dict) -> dict:
    """구조화 출력으로 한 번 묻고 JSON 을 돌려준다. 실패는 MealAIError 로."""
    try:
        async with _gate:
            resp = await _get_client().beta.messages.create(
                model=MODEL,
                max_tokens=_MAX_TOKENS,
                system=system,
                messages=[{"role": "user", "content": content}],
                output_config={"effort": _EFFORT, "format": {"type": "json_schema", "schema": schema}},
                # 안전 분류기가 거절하면 서버가 알맞은 다른 모델로 한 번 더 돌린다.
                betas=[_FALLBACK_BETA],
                fallbacks="default",
            )
    except anthropic.AuthenticationError as e:
        log.error("meal ai: 인증 실패 — ANTHROPIC_API_KEY 확인 (%s)", e)
        raise MealAIError("분석 서비스 설정에 문제가 있어요") from e
    except anthropic.RateLimitError as e:
        log.warning("meal ai: 요청 한도 초과 (%s)", e)
        raise MealAIError("요청이 많아요. 잠시 뒤 다시 해 주세요") from e
    except anthropic.APIStatusError as e:
        log.warning("meal ai: API 오류 %s %s", e.status_code, e.message)
        raise MealAIError("분석 서비스가 잠시 응답하지 않아요") from e
    except anthropic.APIConnectionError as e:
        log.warning("meal ai: 연결 실패 (%s)", e)
        raise MealAIError("분석 서비스에 연결하지 못했어요") from e

    if resp.stop_reason == "refusal":
        log.warning("meal ai: 거절됨 (%s)", getattr(resp, "stop_details", None))
        raise MealAIError("이 사진은 분석할 수 없어요")
    if resp.stop_reason == "max_tokens":
        raise MealAIError("분석 결과가 너무 길어 끊겼어요. 다시 해 주세요")
    text = next((b.text for b in resp.content if b.type == "text"), "")
    try:
        data = json.loads(text)
    except json.JSONDecodeError as e:
        log.warning("meal ai: JSON 해석 실패 (%r…)", text[:120])
        raise MealAIError("분석 결과를 읽지 못했어요") from e
    if not isinstance(data, dict):
        raise MealAIError("분석 결과를 읽지 못했어요")
    return data


async def analyze_photo(image_b64: str, media_type: str, menu_hint: str, age_label: str) -> Optional[dict]:
    """사진 한 장 → 정리된 분석(dict). 음식이 아니면 None. 실패는 MealAIError."""
    hint = f"사용자가 적은 메뉴 이름: {menu_hint}" if menu_hint else "사용자가 메뉴 이름을 적지 않았어요."
    content = [
        {"type": "image", "source": {"type": "base64", "media_type": media_type, "data": image_b64}},
        {"type": "text", "text": f"{hint}\n먹은 사람 나이대: {age_label}\n이 식사의 영양을 어림잡아 주세요."},
    ]
    return clean_analysis(await _ask_json(_ANALYZE_SYSTEM, content, _ANALYSIS_SCHEMA))


async def recommend(summary: dict, menus: list, age_label: str) -> dict:
    """오늘 요약 → 내일 끼니별 추천. 형식이 어긋나면 MealAIError."""
    brief = {
        "나이대": age_label,
        "오늘 먹은 메뉴": menus or ["(기록 없음)"],
        "오늘 합계": summary.get("totals"),
        "하루 기준 열량": summary.get("kcal_target"),
        "식품군": [{k: r[k] for k in ("key", "have", "target", "status")} for r in summary.get("groups", [])],
        "참고": summary.get("hints"),
    }
    content = [{"type": "text", "text": json.dumps(brief, ensure_ascii=False)}]
    reco = clean_recommendation(await _ask_json(_RECO_SYSTEM, content, _RECO_SCHEMA))
    if not reco:
        raise MealAIError("추천을 만들지 못했어요")
    return reco
