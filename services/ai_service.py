import logging
import base64
import re
import time
import os
from openai import AsyncOpenAI

from config import (
    OPENAI_API_KEY, PLANT_IDENTIFICATION_PROMPT, LEGACY_STATE_MAPPING,
    VISION_MODEL_DEFAULT, AI_PREVIEW_USER_IDS, AI_PREVIEW_VISION_MODEL,
)
from utils.image_utils import optimize_image_for_analysis
from utils.formatters import format_plant_analysis
from utils.season_utils import get_current_season
from services.analytics_recorder import record_ai_request

logger = logging.getLogger(__name__)

# === OpenAI клиент ===
# OpenAI блокирует запросы с российских IP (403 unsupported_country_region_territory),
# а бэкенд теперь на российском хостинге. Поэтому ходим в OpenAI через релей на
# Railway (США). Управляется переменными окружения:
#   OPENAI_PROXY_URL     базовый URL релея, напр. https://bloom-relay.up.railway.app
#                        (без /v1 на конце, его добавит OpenAI-клиент сам)
#   OPENAI_PROXY_SECRET  секрет релея (тот же, что RELAY_SECRET на Railway)
#
# Если OPENAI_PROXY_URL не задан, клиент работает напрямую с OpenAI по
# OPENAI_API_KEY (как раньше). Это удобно для локальной отладки вне РФ.
_PROXY_URL = os.getenv("OPENAI_PROXY_URL")
_PROXY_SECRET = os.getenv("OPENAI_PROXY_SECRET")


def _build_openai_client():
    if _PROXY_URL:
        # Через релей: base_url указывает на релей, а в роли api_key уходит
        # секрет релея (релей проверит его и подставит настоящий ключ OpenAI).
        base = _PROXY_URL.rstrip("/")
        if not base.endswith("/v1"):
            base = base + "/v1"
        logger.info(f"🔌 OpenAI через релей: {base}")
        return AsyncOpenAI(api_key=_PROXY_SECRET or "relay", base_url=base)

    if OPENAI_API_KEY:
        logger.info("🔌 OpenAI напрямую (без релея)")
        return AsyncOpenAI(api_key=OPENAI_API_KEY)

    return None


openai_client = _build_openai_client()

GPT_5_5_MODEL = "gpt-5.5-2026-04-23"

# Допустимые статусы Этапа 3
ALLOWED_STATES = {'healthy', 'flowering', 'growing', 'needs_care', 'dormancy'}

# Фраза-отказ для off-topic вопросов в чате. Используется на роутере, чтобы
# не списывать лимит вопросов с пользователя если ИИ отказал отвечать.
OFFTOPIC_REFUSAL_PHRASE = "Я отвечаю только на вопросы о растениях"


def _recognize_state(state_text: str) -> str | None:
    """Статус из ответа ИИ с учётом старых значений и алиасов или None, если
    распознать не удалось («неизвестно», «-», непонятная формулировка).

    None отличает «ИИ не назвал состояние» от «здоровое»: у уже заведённого
    растения первое ничего не должно менять, а раньше оба давали 'healthy'.
    """
    if not state_text:
        return None

    state_text = state_text.strip().lower()

    # Прямое совпадение
    if state_text in ALLOWED_STATES:
        return state_text

    # Маппинг старых статусов
    if state_text in LEGACY_STATE_MAPPING:
        return LEGACY_STATE_MAPPING[state_text]

    # Эвристика по русским ключевым словам
    if 'цвет' in state_text:
        return 'flowering'
    if 'актив' in state_text or 'рост' in state_text or 'growing' in state_text:
        return 'growing'
    if 'покой' in state_text or 'dormanc' in state_text:
        return 'dormancy'
    if 'стресс' in state_text or 'болезн' in state_text or 'проблем' in state_text or 'адаптац' in state_text:
        return 'needs_care'

    # Ниже — только формулировки, которые правила выше пропускают. Порядок
    # важен: «нездоровое» содержит «здоров», а «здоровое, обычный уход» — «уход».
    bare = state_text.strip(' *_[]()«»"\'.,;:!?').replace('needs care', 'needs_care')
    first_word = re.match(r'[a-z_]+', bare)
    first_word = first_word.group(0) if first_word else ''
    # Статус с оформлением или пояснением: «**needs_care**», «flowering (бутоны)»
    if first_word in ALLOWED_STATES:
        return first_word
    if first_word in LEGACY_STATE_MAPPING:
        return LEGACY_STATE_MAPPING[first_word]
    if re.search(r'поко[яе]', state_text):
        return 'dormancy'
    if 'нездоров' in state_text:
        return 'needs_care'
    if 'здоров' in state_text:
        return 'healthy'
    if 'уход' in state_text or 'внимани' in state_text:
        return 'needs_care'

    return None


def extract_plant_state_from_analysis(raw_analysis: str) -> dict:
    """Извлечь информацию о состоянии и подкормке из анализа AI.

    state_stated — назвал ли ИИ состояние сам. Иначе current_state — значение
    по умолчанию, и у уже заведённого растения его менять нельзя.
    """
    state_info = {
        'current_state': 'healthy',
        'state_stated': False,
        'state_reason': '',
        'recommendations': '',
        'fertilizing_enabled': False,
        'fertilizing_interval': None,
    }

    if not raw_analysis:
        return state_info

    lines = raw_analysis.split('\n')

    for line in lines:
        line = line.strip()

        if line.startswith("ТЕКУЩЕЕ_СОСТОЯНИЕ:"):
            state_text = line.replace("ТЕКУЩЕЕ_СОСТОЯНИЕ:", "").strip()
            recognized = _recognize_state(state_text)
            state_info['current_state'] = recognized or 'healthy'
            state_info['state_stated'] = recognized is not None

        elif line.startswith("ПРИЧИНА_СОСТОЯНИЯ:"):
            state_info['state_reason'] = line.replace("ПРИЧИНА_СОСТОЯНИЯ:", "").strip()

        elif line.startswith("ПОДКОРМКА_НУЖНА:"):
            value = line.replace("ПОДКОРМКА_НУЖНА:", "").strip().lower()
            state_info['fertilizing_enabled'] = value.startswith('y') or 'да' in value or 'нужн' in value

        elif line.startswith("ПОДКОРМКА_ИНТЕРВАЛ:"):
            interval_text = line.replace("ПОДКОРМКА_ИНТЕРВАЛ:", "").strip()
            numbers = re.findall(r'\d+', interval_text)
            if numbers:
                try:
                    interval = int(numbers[0])
                    if 7 <= interval <= 90:
                        state_info['fertilizing_interval'] = interval
                except:
                    pass

    # Если подкормка нужна, но интервал не указан: ставим дефолт 21 день
    if state_info['fertilizing_enabled'] and not state_info['fertilizing_interval']:
        state_info['fertilizing_interval'] = 21

    # Если подкормка не нужна: обнуляем интервал
    if not state_info['fertilizing_enabled']:
        state_info['fertilizing_interval'] = None

    return state_info


def extract_species_meta(raw_analysis: str) -> dict:
    """
    Извлечь латинское название и описание вида из анализа AI.
    Возвращает: {'latin_name': str|None, 'species_description': str|None}
    """
    meta = {'latin_name': None, 'species_description': None}
    if not raw_analysis:
        return meta

    for line in raw_analysis.split('\n'):
        line = line.strip()

        if line.startswith("НАЗВАНИЕ_ЛАТ:"):
            value = line.replace("НАЗВАНИЕ_ЛАТ:", "").strip()
            value = value.strip(' "\'[]()')
            if value and value.lower() not in {'неизвестно', 'unknown', '-', 'нет', 'n/a'}:
                meta['latin_name'] = value

        elif line.startswith("ОПИСАНИЕ_ВИДА:"):
            value = line.replace("ОПИСАНИЕ_ВИДА:", "").strip()
            value = value.strip(' "\'')
            if value and value.lower() not in {'неизвестно', 'unknown', '-', 'нет', 'n/a'}:
                if len(value) > 320:
                    value = value[:317].rstrip() + '…'
                meta['species_description'] = value

    return meta


_CARD_PLACEHOLDERS = {'неизвестно', 'unknown', '-', '—', 'нет', 'n/a'}


def extract_care_cards(raw_analysis: str) -> dict:
    """
    Короткие «Свет» и «Температура» для карточек на экране результата.
    Возвращает {'light_short': str|None, 'temperature_short': str|None}.

    Значение, которое не влезет в карточку или не похоже на ответ, отбрасываем
    (None): приложение тогда карточку не покажет, а не покажет кривой текст.
    Подробные «Свет»/«Температура» остаются в рекомендациях.
    """
    cards = {'light_short': None, 'temperature_short': None}
    if not raw_analysis:
        return cards

    for line in raw_analysis.split('\n'):
        line = line.strip()
        if line.startswith("СВЕТ_КРАТКО:"):
            value = line.replace("СВЕТ_КРАТКО:", "").strip()
            # Пояснение в скобках («Полутень (восток)») отрезаем целиком —
            # иначе на карточке осталась бы непарная скобка.
            value = re.sub(r'\s*\(.*$', '', value).strip(' "\'«»[].')
            if value and value.lower() not in _CARD_PLACEHOLDERS and len(value) <= 24:
                cards['light_short'] = value[0].upper() + value[1:]
        elif line.startswith("ТЕМПЕРАТУРА_КРАТКО:"):
            # Типографский минус «−» → обычный, иначе «−5…+10» стало бы «5–10».
            value = line.replace("ТЕМПЕРАТУРА_КРАТКО:", "").strip().replace('−', '-')
            # «18-24°C», «18 °C – 24 °C», «+18…+24» → «18–24 °C». Числа только
            # целые и целиком: «18,5–24» не разбираем (карточки не будет), а не
            # превращаем в «5–24».
            m = re.search(
                r'(?<!\d)(?<!\d[.,])([+-]?\d{1,2})(?!\d|[.,]\d)\s*(?:°\s*[CС]?)?\s*'
                r'(?:[-–—]|\.\.\.|…|до)\s*([+-]?\d{1,2})(?!\d|[.,]\d)',
                value,
            )
            if m:
                low, high = int(m.group(1)), int(m.group(2))
                if -10 <= low < high <= 45:
                    cards['temperature_short'] = f"{low}–{high} °C"

    return cards


def extract_watering_info(analysis_text: str) -> dict:
    """Извлечь информацию о поливе.

    interval_stated — назвал ли ИИ интервал сам (число в допустимых пределах).
    Иначе interval_days — значение по умолчанию: новому растению оно годится,
    а интервал уже заведённого растения им перезаписывать нельзя.
    """
    watering_info = {
        "interval_days": 7,
        "interval_stated": False,
        "personal_recommendations": "",
        "current_state": "",
        "needs_adjustment": False
    }

    if not analysis_text:
        return watering_info

    for line in analysis_text.split('\n'):
        line = line.strip()

        if line.startswith("ПОЛИВ_ИНТЕРВАЛ:"):
            interval_text = line.replace("ПОЛИВ_ИНТЕРВАЛ:", "").strip()
            numbers = re.findall(r'\d+', interval_text)
            if numbers:
                try:
                    interval = int(numbers[0])
                    if 2 <= interval <= 28:
                        watering_info["interval_days"] = interval
                        watering_info["interval_stated"] = True
                except:
                    pass

        elif line.startswith("ПОЛИВ_АНАЛИЗ:"):
            current_state = line.replace("ПОЛИВ_АНАЛИЗ:", "").strip()
            watering_info["current_state"] = current_state

        elif line.startswith("ПОЛИВ_РЕКОМЕНДАЦИИ:"):
            watering_info["personal_recommendations"] = line.replace("ПОЛИВ_РЕКОМЕНДАЦИИ:", "").strip()

    return watering_info


def extract_and_remove_watering_interval(text: str, season_info: dict) -> tuple:
    """Извлечь интервал полива из текста и удалить эту строку."""
    default_interval = 10
    if season_info.get('season') == 'summer':
        default_interval = 7
    elif season_info.get('season') == 'winter':
        default_interval = 12

    interval = default_interval
    clean_text = text

    pattern = r'\n?ПОЛИВ_ИНТЕРВАЛ:\s*(\d+)\s*'
    match = re.search(pattern, text)

    if match:
        try:
            interval = int(match.group(1))
            interval = max(3, min(28, interval))
            logger.info(f"💧 Извлечён интервал полива: {interval} дней")
        except:
            interval = default_interval

        clean_text = re.sub(pattern, '', text).strip()
    else:
        logger.warning(f"⚠️ ПОЛИВ_ИНТЕРВАЛ не найден, default: {default_interval}")

    return interval, clean_text


def _extract_plant_name_rus(raw_analysis: str) -> str:
    """
    Извлечь русское название растения.
    Сначала ищем НАЗВАНИЕ_РУС: (новый формат), потом fallback на РАСТЕНИЕ:.
    """
    plant_name = "Неизвестное растение"

    # Сначала ищем новый формат
    for line in raw_analysis.split('\n'):
        line = line.strip()
        if line.startswith("НАЗВАНИЕ_РУС:"):
            value = line.replace("НАЗВАНИЕ_РУС:", "").strip().strip(' "\'[]()')
            if value and value.lower() not in {'неизвестно', 'unknown', '-', 'нет', 'n/a'}:
                return value

    # Fallback: старый формат "РАСТЕНИЕ:"
    for line in raw_analysis.split('\n'):
        line = line.strip()
        if line.startswith("РАСТЕНИЕ:"):
            raw_name = line.replace("РАСТЕНИЕ:", "").strip()
            if "неизвестное растение" in raw_name.lower() and "(" in raw_name:
                match = re.search(r'\((?:возможно,?\s*)?([^)]+)\)', raw_name, re.IGNORECASE)
                plant_name = match.group(1).strip() if match else raw_name
            else:
                # Из "Фикус каучуконосный (Ficus elastica)" оставим "Фикус каучуконосный"
                plant_name = re.split(r'[(\[]', raw_name)[0].strip()
            break

    return plant_name


def format_recommendations_text(raw_analysis: str) -> str:
    """
    Собрать читаемый markdown с рекомендациями для пользователя.
    Извлекает СОСТОЯНИЕ, ПОЛИВ_РЕКОМЕНДАЦИИ, СВЕТ, ТЕМПЕРАТУРА, ВЛАЖНОСТЬ, СОВЕТ
    из raw_analysis и собирает короткий markdown.
    """
    if not raw_analysis:
        return ""

    # Порядок важен: он сохраняется в выводе
    fields = [
        ("СОСТОЯНИЕ", "Состояние"),
        ("ПОЛИВ_РЕКОМЕНДАЦИИ", "Полив"),
        ("СВЕТ", "Свет"),
        ("ТЕМПЕРАТУРА", "Температура"),
        ("ВЛАЖНОСТЬ", "Влажность"),
        ("СОВЕТ", "Совет"),
    ]

    placeholders = {'-', 'нет', 'неизвестно', 'unknown', 'n/a', '—'}

    parts = []
    for key, label in fields:
        value = None
        for line in raw_analysis.split("\n"):
            stripped = line.strip()
            if stripped.startswith(f"{key}:"):
                value = stripped[len(key) + 1:].strip()
                break
        if value and value.lower() not in placeholders:
            parts.append(f"**{label}.** {value}")

    return "\n\n".join(parts)


# Показывается человеку как есть: в карточке — плашкой, в чате — ответом ИИ.
UNREADABLE_PHOTO_TEXT = (
    "Не получилось разобрать фото. Сфотографируйте растение целиком "
    "при дневном свете и попробуйте ещё раз."
)

# Поля, по которым сервер меняет растение: название, состояние, интервал полива.
_TEMPLATE_KEYS = ("НАЗВАНИЕ_РУС:", "РАСТЕНИЕ:", "ТЕКУЩЕЕ_СОСТОЯНИЕ:", "ПОЛИВ_ИНТЕРВАЛ:")


def _has_analysis_template(raw_analysis: str) -> bool:
    """Есть ли в ответе хоть одно поле разбора — по тем же правилам, по которым
    его читают extract_*: строка начинается с ключа."""
    return any(line.strip().startswith(_TEMPLATE_KEYS) for line in raw_analysis.split('\n'))


def _extract_not_a_plant_subject(raw_analysis: str) -> str | None:
    """
    Если ответ модели начинается с НЕ_РАСТЕНИЕ: - вернуть описание того,
    что на фото (например, "кот"). Иначе None.
    Проверяем только начало ответа: модель должна вернуть РОВНО эту строку.
    """
    if not raw_analysis:
        return None
    text = raw_analysis.strip()
    # Маркер должен быть в первой строке (модель проинструктирована
    # вернуть РОВНО эту строку и больше ничего).
    first_line = text.split('\n', 1)[0].strip()
    if first_line.upper().startswith("НЕ_РАСТЕНИЕ:"):
        subject = first_line.split(':', 1)[1].strip()
        subject = subject.strip(' "\'.,!?()[]')
        return subject or "не растение"
    return None


def _vision_params(model_name: str) -> dict:
    """Параметры запроса распознавания для модели. Семейство gpt-4o — как
    раньше. Новые модели (gpt-5.x, gpt-6.x) не принимают temperature, отличную
    от стандартной, и max_tokens — для них max_completion_tokens с запасом:
    в него входят и токены рассуждения."""
    if model_name.startswith("gpt-4"):
        return {"max_tokens": 1500, "temperature": 0.2}
    return {"max_completion_tokens": 4000}


async def analyze_with_openai_advanced(image_data: bytes, user_question: str = None,
                                        previous_state: str = None,
                                        user_id: int = None,
                                        plant_id: int = None) -> dict:
    """Анализ через OpenAI с единым промптом."""
    if not openai_client:
        return {"success": False, "error": "❌ OpenAI API недоступен"}

    try:
        optimized_image = await optimize_image_for_analysis(image_data)
        base64_image = base64.b64encode(optimized_image).decode('utf-8')

        season_data = get_current_season()

        feeding_recommendations = {
            'spring': 'Каждые 14 дней',
            'summer': 'Каждые 14 дней',
            'autumn': 'Каждые 21 день',
            'winter': 'Не подкармливать или раз в 30-45 дней'
        }

        water_adjustment_days = 0
        if season_data['season'] == 'winter':
            water_adjustment_days = 5
        elif season_data['season'] == 'summer':
            water_adjustment_days = -2
        elif season_data['season'] == 'autumn':
            water_adjustment_days = 2

        prompt = PLANT_IDENTIFICATION_PROMPT.format(
            season_name=season_data['season_ru'],
            season_description=season_data['growth_phase'],
            season_water_note=season_data['watering_adjustment'],
            season_light_note=season_data['light_hours'],
            season_temperature_note=season_data['temperature_note'],
            season_feeding_note=feeding_recommendations.get(season_data['season'], 'Стандартный режим'),
            season_water_adjustment=f"{water_adjustment_days:+d} дня к базовому интервалу"
        )

        if previous_state:
            prompt += (
                f"\n\nКОНТЕКСТ ДЛЯ СРАВНЕНИЯ: при предыдущем анализе состояние растения было «{previous_state}». "
                f"Сравни текущее фото с этим состоянием и отметь изменения в поле ПРИЧИНА_СОСТОЯНИЯ. "
                f"ВАЖНО: это лишь дополнительный контекст. Всё равно заполни ВЕСЬ шаблон ответа полностью "
                f"(НАЗВАНИЕ_РУС, НАЗВАНИЕ_ЛАТ, ТЕКУЩЕЕ_СОСТОЯНИЕ, УВЕРЕННОСТЬ, ПОЛИВ_ИНТЕРВАЛ и все остальные поля), "
                f"как если бы анализировал растение впервые. "
                f"Но если на фото НЕ растение - всё равно действует правило вернуть только строку 'НЕ_РАСТЕНИЕ: ...'."
            )
        if user_question:
            prompt += (
                f"\n\nДополнительный вопрос пользователя: {user_question}. "
                f"Ответь на него в поле СОВЕТ, но ВЕСЬ остальной шаблон всё равно заполни полностью."
            )

        messages = [
            {"role": "system", "content": "Вы - профессиональный ботаник-диагност с 30-летним опытом. Используйте только 5 статусов: healthy, flowering, growing, needs_care, dormancy."},
            {"role": "user", "content": [
                {"type": "text", "text": prompt},
                {"type": "image_url", "image_url": {
                    "url": f"data:image/jpeg;base64,{base64_image}",
                    "detail": "high"
                }}
            ]}
        ]

        model_name = VISION_MODEL_DEFAULT
        if user_id in AI_PREVIEW_USER_IDS and AI_PREVIEW_VISION_MODEL:
            model_name = AI_PREVIEW_VISION_MODEL

        t_start = time.monotonic()
        try:
            response = await openai_client.chat.completions.create(
                model=model_name, messages=messages, **_vision_params(model_name)
            )
        except Exception as model_error:
            if model_name == VISION_MODEL_DEFAULT:
                raise
            # Новая модель на проверке не ответила (имя, параметры, сбой) —
            # тестер получит распознавание прежней моделью, а не ошибку.
            logger.warning(f"⚠️ {model_name} не ответила, распознаём {VISION_MODEL_DEFAULT}: {model_error}")
            model_name = VISION_MODEL_DEFAULT
            t_start = time.monotonic()
            response = await openai_client.chat.completions.create(
                model=model_name, messages=messages, **_vision_params(model_name)
            )

        latency_ms = int((time.monotonic() - t_start) * 1000)

        # Аналитика: записываем независимо от того, успешный ли ответ.
        # Стоимость токенов нам нужна даже если модель вернула "не растение".
        await record_ai_request(
            user_id=user_id,
            request_type='photo_analysis',
            model=model_name,
            response=response,
            latency_ms=latency_ms,
            plant_id=plant_id,
            metadata={
                'has_previous_state': bool(previous_state),
                'has_user_question': bool(user_question),
                'season': season_data.get('season'),
            },
        )

        raw_analysis = response.choices[0].message.content

        # Сначала проверяем явный отказ "это не растение"
        not_a_plant_subject = _extract_not_a_plant_subject(raw_analysis)
        if not_a_plant_subject is not None:
            logger.info(f"🚫 На фото не растение: {not_a_plant_subject!r}")
            return {
                "success": False,
                "error_code": "not_a_plant",
                "subject": not_a_plant_subject,
                "error": (
                    f"На фото не растение, а {not_a_plant_subject}. "
                    f"Загрузите, пожалуйста, фото вашего растения."
                ),
            }

        # Текст без единого поля разбора: ИИ не смог разобрать снимок (обычно
        # просит переснять). Это неудачный разбор, а не успех: иначе извлечение
        # подставило бы значения по умолчанию — полив раз в 7 дней и «здоровое»
        # состояние — и они легли бы в карточку растения как совет ИИ.
        # Пустой ответ сюда не попадает: это сбой модели, а не плохой снимок.
        if raw_analysis and raw_analysis.strip() and not _has_analysis_template(raw_analysis):
            logger.warning(
                f"⚠️ Ответ без шаблона разбора (len={len(raw_analysis)}): {raw_analysis[:500]!r}"
            )
            return {
                "success": False,
                "error_code": "unreadable_photo",
                "error": UNREADABLE_PHOTO_TEXT,
            }

        if not raw_analysis or len(raw_analysis) < 100:
            logger.warning(
                f"⚠️ Короткий/пустой ответ OpenAI (len={len(raw_analysis or '')}, "
                f"previous_state={previous_state!r}): {(raw_analysis or '')[:500]!r}"
            )
            raise Exception("Некачественный ответ")

        confidence = 0
        for line in raw_analysis.split('\n'):
            if line.startswith("УВЕРЕННОСТЬ:"):
                try:
                    confidence = float(line.replace("УВЕРЕННОСТЬ:", "").strip().replace("%", ""))
                except:
                    confidence = 70
                break

        plant_name = _extract_plant_name_rus(raw_analysis)

        state_info = extract_plant_state_from_analysis(raw_analysis)
        watering_info = extract_watering_info(raw_analysis)
        species_meta = extract_species_meta(raw_analysis)
        care_cards = extract_care_cards(raw_analysis)
        recommendations = format_recommendations_text(raw_analysis)

        formatted_analysis = format_plant_analysis(raw_analysis, confidence, state_info)

        logger.info(
            f"✅ Анализ: {plant_name} [{species_meta.get('latin_name')}], "
            f"состояние={state_info['current_state']}, "
            f"подкормка={state_info['fertilizing_enabled']} ({state_info['fertilizing_interval']}д)"
        )

        return {
            "success": True,
            "analysis": formatted_analysis,
            "raw_analysis": raw_analysis,
            "plant_name": plant_name,
            "latin_name": species_meta.get('latin_name'),
            "species_description": species_meta.get('species_description'),
            "light_short": care_cards['light_short'],
            "temperature_short": care_cards['temperature_short'],
            "confidence": confidence,
            "source": "openai_advanced",
            "state_info": state_info,
            "watering_interval": watering_info["interval_days"],
            "watering_interval_stated": watering_info["interval_stated"],
            "recommendations": recommendations,
            "season_data": season_data
        }

    except Exception as e:
        logger.error(f"❌ OpenAI error: {e}", exc_info=True)
        return {"success": False, "error": str(e)}


async def analyze_plant_image(image_data: bytes, user_question: str = None,
                              previous_state: str = None, retry_count: int = 0,
                              plant_context: str = None,
                              user_id: int = None,
                              plant_id: int = None) -> dict:
    """
    Главная функция анализа.
    Этап 3: используем единый промпт через analyze_with_openai_advanced,
    он корректно парсит состояние, интервал полива и подкормку.
    """
    logger.info("🔍 Запуск анализа растения")

    result = await analyze_with_openai_advanced(
        image_data, user_question, previous_state,
        user_id=user_id, plant_id=plant_id,
    )

    # Отказ от самого фото («не растение», «не разобрать») прокидываем как есть:
    # по error_code роутер решает, что показать человеку.
    if not result.get("success") and result.get("error_code"):
        return result

    if result["success"]:
        if 'watering_interval' not in result:
            watering_info = extract_watering_info(result.get('raw_analysis', ''))
            result['watering_interval'] = watering_info['interval_days']

        # Гарантируем наличие recommendations
        if 'recommendations' not in result or not result['recommendations']:
            result['recommendations'] = format_recommendations_text(result.get('raw_analysis', ''))

        result['needs_retry'] = result.get('confidence', 50) < 50
        return result

    return {"success": False, "error": result.get("error", "Анализ не удался")}


async def answer_plant_question(question: str, plant_context: str = None,
                                user_id: int = None, plant_id: int = None) -> dict:
    """Ответить на вопрос о растении с контекстом"""
    if not openai_client:
        return {"error": "❌ OpenAI API недоступен"}

    try:
        season_info = get_current_season()

        seasonal_context = f"""
ТЕКУЩИЙ СЕЗОН: {season_info['season_ru']} ({season_info['month_name_ru']})
ФАЗА РОСТА: {season_info['growth_phase']}
КОРРЕКТИРОВКА ПОЛИВА: {season_info['watering_adjustment']}
"""

        # ЖЁСТКОЕ ОГРАНИЧЕНИЕ ТЕМАТИКИ.
        # Любой вопрос не про растения должен получать ровно одну фразу-отказ.
        system_prompt = f"""Вы - опытный ботаник-консультант приложения Bloom AI. Помогаете пользователям с уходом за комнатными и садовыми растениями.

ОГРАНИЧЕНИЕ ТЕМАТИКИ - КРИТИЧЕСКИ ВАЖНО:
Вы отвечаете ТОЛЬКО на вопросы о растениях, ботанике, садоводстве, уходе за комнатными и садовыми растениями, цветах, овощах, фруктах, грунтах, удобрениях, болезнях растений и вредителях.

Если вопрос НЕ относится к растениям (например: программирование, история, политика, отношения, спорт, рецепты блюд без упоминания растений, общие темы), отвечайте РОВНО одной фразой и больше НИЧЕГО:
"{OFFTOPIC_REFUSAL_PHRASE}. Что вас интересует про ваши зелёные питомцы?"

Не пытайтесь шутить, не извиняйтесь, не объясняйте почему отказываете. Только эта одна фраза.

Если вопрос двусмысленный (например про "уход" - но непонятно за чем), уточните что речь про растения - и попробуйте ответить как если бы это было о растении.

ПРАВИЛА ОТВЕТОВ ПО ТЕМЕ РАСТЕНИЙ:
- Отвечайте именно на тот вопрос, который задан
- Простой вопрос: короткий ответ (3-5 предложений)
- Сложный вопрос: можно структурировать
- Конкретные цифры где уместно
- Учитывайте текущий сезон
- Для выделения используйте ТОЛЬКО markdown: **жирный текст** и *курсив*
- НЕ используйте HTML-теги (<b>, <i>, <strong>, <em>, <p>, <br> и подобные)
- НЕ начинайте с шаблонных заголовков"""

        if plant_context:
            user_prompt = f"ИСТОРИЯ РАСТЕНИЯ:\n{plant_context}\n\n{seasonal_context}\n\nВОПРОС:\n{question}"
        else:
            user_prompt = f"{seasonal_context}\n\nВОПРОС:\n{question}"

        models_to_try = [GPT_5_5_MODEL, "gpt-4o"]

        for model_name in models_to_try:
            try:
                logger.info(f"🔄 Модель: {model_name}")

                api_params = {
                    "model": model_name,
                    "messages": [
                        {"role": "system", "content": system_prompt},
                        {"role": "user", "content": user_prompt}
                    ]
                }

                if model_name == GPT_5_5_MODEL:
                    api_params["max_completion_tokens"] = 4000
                    api_params["extra_body"] = {"reasoning_effort": "low"}
                else:
                    api_params["max_tokens"] = 1000
                    api_params["temperature"] = 0.4

                t_start = time.monotonic()
                response = await openai_client.chat.completions.create(**api_params)
                latency_ms = int((time.monotonic() - t_start) * 1000)

                answer = response.choices[0].message.content

                if answer and len(answer) > 10:
                    logger.info(f"✅ Ответ от {model_name}")

                    # Аналитика только при успехе. На retry между моделями
                    # запись не пишем (мы уже логируем warning в блоке except ниже).
                    await record_ai_request(
                        user_id=user_id,
                        request_type='qa',
                        model=model_name,
                        response=response,
                        latency_ms=latency_ms,
                        plant_id=plant_id,
                        metadata={
                            'has_plant_context': bool(plant_context),
                            'context_length': len(plant_context) if plant_context else 0,
                            'season': season_info.get('season'),
                            'is_offtopic_refusal': OFFTOPIC_REFUSAL_PHRASE.lower() in (answer or '').lower(),
                        },
                    )

                    return {"answer": answer, "model": model_name}

            except Exception as model_error:
                logger.warning(f"⚠️ {model_name}: {model_error}")
                if model_name == models_to_try[-1]:
                    raise
                continue

        raise Exception("Все модели вернули пустой ответ")

    except Exception as e:
        logger.error(f"❌ Ошибка ответа: {e}", exc_info=True)
        return {"error": "❌ Не могу дать ответ. Попробуйте переформулировать вопрос."}


def is_offtopic_refusal(answer_text: str) -> bool:
    """Проверка: содержит ли ответ ИИ отказную фразу для off-topic вопроса."""
    if not answer_text:
        return False
    return OFFTOPIC_REFUSAL_PHRASE.lower() in answer_text.lower()


async def generate_growing_plan(plant_name: str, user_id: int = None) -> tuple:
    """Генерация плана выращивания (без изменений Этапа 3)"""
    if not openai_client:
        return None, None

    try:
        season_info = get_current_season()

        prompt = f"""
Составьте профессиональный план выращивания для: {plant_name}
ТЕКУЩИЙ СЕЗОН: {season_info['season_ru']}

Формат:
🌱 ЭТАП 1: Название (X дней)
• Задача
🌿 ЭТАП 2: Название (X дней)
🌸 ЭТАП 3: Название (X дней)
🌳 ЭТАП 4: Название (X дней)
"""

        model_name = "gpt-4o"
        t_start = time.monotonic()

        response = await openai_client.chat.completions.create(
            model=model_name,
            messages=[
                {"role": "system", "content": f"Вы - агроном. Сейчас {season_info['season_ru']}."},
                {"role": "user", "content": prompt}
            ],
            max_tokens=1200,
            temperature=0.2
        )

        latency_ms = int((time.monotonic() - t_start) * 1000)

        await record_ai_request(
            user_id=user_id,
            request_type='growing_plan',
            model=model_name,
            response=response,
            latency_ms=latency_ms,
            metadata={
                'plant_name': plant_name,
                'season': season_info.get('season'),
            },
        )

        plan_text = response.choices[0].message.content

        task_calendar = {
            "stage_1": {"name": "Подготовка", "duration_days": 7, "tasks": []},
            "stage_2": {"name": "Прорастание", "duration_days": 14, "tasks": []},
            "stage_3": {"name": "Активный рост", "duration_days": 30, "tasks": []},
            "stage_4": {"name": "Взрослое растение", "duration_days": 30, "tasks": []}
        }

        return plan_text, task_calendar

    except Exception as e:
        logger.error(f"Ошибка генерации плана: {e}")
        return None, None
