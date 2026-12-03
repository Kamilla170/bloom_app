"""
Блок «Уход» в карточке растения и правило «какой ответ чата можно сохранить
в советы». Только чистые функции, без БД.
"""
import json
import re
from typing import Optional

from services.ai_service import extract_care_cards

# Строки блока «Уход» в порядке показа: (ключ для приложения, подпись, поле анализа).
CARE_ROWS = (
    ("watering", "Полив", "ПОЛИВ_РЕКОМЕНДАЦИИ"),
    ("light", "Свет", "СВЕТ"),
    ("temperature", "Температура", "ТЕМПЕРАТУРА"),
    ("humidity", "Влажность", "ВЛАЖНОСТЬ"),
    ("feeding", "Подкормка", "ПОДКОРМКА_РЕКОМЕНДАЦИИ"),
    ("repotting", "Пересадка", "ПЕРЕСАДКА"),
)

# Модель иногда ставит заглушку вместо ответа — такую строку не показываем.
_PLACEHOLDERS = {"-", "—", "нет", "неизвестно", "unknown", "n/a", "нет данных"}

# «КЛЮЧ: значение», в том числе в обрамлении markdown и строкой списка:
# «**СВЕТ:** …», «**СВЕТ**: …», «- ВЛАЖНОСТЬ: …». Ключ — только заглавные буквы
# и «_», поэтому обычный текст с двоеточием («Важно: …») ключом не считается.
# Двоеточие обязательно: иначе «СВЕТ» совпал бы с «СВЕТ_КРАТКО».
_KEY_LINE = re.compile(r"^\s*(?:[-*•]\s+)?\**\s*([А-ЯЁA-Z][А-ЯЁA-Z_]*)\s*\**\s*:\s*(.*)$")

SAVEABLE_KINDS = ("qa", "photo")
PHOTO_TIP_TITLE = "Разбор фото"


def parse_analysis_fields(raw: Optional[str]) -> dict:
    """
    Поля анализа «КЛЮЧ: значение». Значение — одна строка, как у остальных
    парсеров анализа; если ключ встречается дважды, берём первое вхождение.
    """
    fields = {}
    for line in (raw or "").splitlines():
        m = _KEY_LINE.match(line)
        if not m:
            continue
        key = m.group(1)
        if key not in fields:
            fields[key] = m.group(2).replace("**", "").strip()
    return fields


def _meaningful(value: Optional[str]) -> Optional[str]:
    if not value:
        return None
    value = value.strip()
    if value.lower().rstrip(".") in _PLACEHOLDERS:
        return None
    return value or None


def parse_care_rows(raw: Optional[str]) -> list:
    """Строки блока «Уход»: [{key, title, short, full}]. Строк без данных нет."""
    fields = parse_analysis_fields(raw)
    # Короткие «Свет»/«Температура» — тем же разбором, что карточки на экране
    # результата, но по уже очищенным от markdown строкам.
    cards = extract_care_cards("\n".join(f"{k}: {v}" for k, v in fields.items()))
    short = {"light": cards["light_short"], "temperature": cards["temperature_short"]}

    rows = []
    for key, title, field in CARE_ROWS:
        full = _meaningful(fields.get(field))
        if full:
            rows.append({"key": key, "title": title, "short": short.get(key), "full": full})
    return rows


def parse_context_used(raw) -> dict:
    """context_used (JSONB) asyncpg отдаёт то словарём, то строкой."""
    if isinstance(raw, dict):
        return raw
    if isinstance(raw, str):
        try:
            parsed = json.loads(raw)
        except Exception:
            return {}
        return parsed if isinstance(parsed, dict) else {}
    return {}


def qa_kind(question_text: Optional[str], context_used) -> str:
    """
    Вид строки чата: 'qa' | 'photo' | 'photo_refusal' | 'analysis_no_photo'.

    Поле type есть не у всех строк: до 30.04.2026 вопросы писались без него
    ({"context_length": N} или NULL) — тогда вопрос узнаём по непустому тексту,
    как и _qa_row_to_message. Отказ «на фото не растение» пишется как
    user_photo без фото.
    """
    ctx = parse_context_used(context_used)
    msg_type = ctx.get("type")
    if msg_type in ("auto_analysis", "user_photo"):
        if str(ctx.get("photo_url") or "").strip():
            return "photo"
        return "photo_refusal" if msg_type == "user_photo" else "analysis_no_photo"
    if (question_text or "").strip():
        return "qa"
    return "analysis_no_photo"


def saveable_kind(plant_id, question_text: Optional[str], answer_text: Optional[str],
                  context_used) -> Optional[str]:
    """
    Вид ответа, если его можно сохранить в советы, иначе None. Одно правило для
    истории чата, ответа /chat-photo и самого сохранения: кнопка не должна
    появляться там, где сервер откажет.
    """
    if plant_id is None or not (answer_text or "").strip():
        return None
    kind = qa_kind(question_text, context_used)
    return kind if kind in SAVEABLE_KINDS else None


def tip_title(kind: str, question_text: Optional[str]) -> str:
    """Заголовок совета: вопрос человека, у разбора фото — «Разбор фото»."""
    if kind == "qa":
        return (question_text or "").strip()
    return PHOTO_TIP_TITLE
