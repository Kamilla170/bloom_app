"""
Проверка разбора фото, когда ИИ ответил не по шаблону, на временной Postgres.
Сеть, OpenAI и S3 не нужны: ответ модели и загрузка фото подменяются,
лимиты и подписка — настоящие.

Запуск из корня репозитория:
    pip install -r requirements.txt pgserver
    python scripts/checks/check_unreadable_photo.py
Код выхода 0 — всё прошло.
"""
import io
import os
import sys
import tempfile
from types import SimpleNamespace

# Консоль Windows (cp1251) не печатает часть символов — без этого скрипт падает.
sys.stdout.reconfigure(encoding="utf-8")
sys.stderr.reconfigure(encoding="utf-8")

BE = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, BE)
os.chdir(BE)
os.environ.setdefault("JWT_SECRET_KEY", "test-only")
os.environ.setdefault("OPENAI_API_KEY", "test-key")

import pgserver  # noqa: E402

_pgdir = tempfile.mkdtemp(prefix="bloompg_")
# delete — после прогона удалить и данные временной базы, не только остановить
_srv = pgserver.get_server(_pgdir, cleanup_mode="delete")
_srv.psql("CREATE DATABASE bloom;")
os.environ["DATABASE_URL"] = _srv.get_uri("bloom")

from fastapi.testclient import TestClient  # noqa: E402
from PIL import Image  # noqa: E402

import database as dbmod  # noqa: E402
import services.ai_service as ai  # noqa: E402
import api.plants.router as plants_router  # noqa: E402
from api.main import app  # noqa: E402
from api.auth.dependencies import get_current_user  # noqa: E402
from services.subscription_service import ensure_plan_columns  # noqa: E402

UNREADABLE = ("Не получилось разобрать фото. Сфотографируйте растение целиком "
              "при дневном свете и попробуйте ещё раз.")

# Ответ без шаблона: ИИ просит переснять вместо разбора.
PROSE = ("По этому фото сложно оценить растение: снимок получился размытым и тёмным. "
         "Сфотографируйте его при дневном свете, чтобы листья были в фокусе.")
PROSE_SHORT = "Фото размыто, переснимите."

FULL = """РАСТЕНИЕ: Фикус Бенджамина (Ficus benjamina)
НАЗВАНИЕ_РУС: Фикус Бенджамина
НАЗВАНИЕ_ЛАТ: Ficus benjamina
УВЕРЕННОСТЬ: 90%
ТЕКУЩЕЕ_СОСТОЯНИЕ: growing
ПРИЧИНА_СОСТОЯНИЯ: появились новые листья
СОСТОЯНИЕ: хорошее, растёт
ПОЛИВ_РЕКОМЕНДАЦИИ: когда подсохнет верхний слой грунта
ПОЛИВ_ИНТЕРВАЛ: 9
СВЕТ: яркий рассеянный
СОВЕТ: протирайте листья от пыли"""

# Шаблон есть, но без интервала полива и без состояния.
PARTIAL = """НАЗВАНИЕ_РУС: Фикус Бенджамина
СВЕТ: яркий рассеянный, без прямого солнца
СОВЕТ: протирайте листья, чтобы на них не копилась пыль"""

# Интервал вне допустимого диапазона: разбор его не принимает.
OUT_OF_RANGE = """НАЗВАНИЕ_РУС: Фикус Бенджамина
ТЕКУЩЕЕ_СОСТОЯНИЕ: dormancy
ПОЛИВ_ИНТЕРВАЛ: 45
СВЕТ: яркий рассеянный
СОВЕТ: зимой поливайте реже"""

# Шаблон есть, но вместо состояния и интервала — заглушки: ИИ не смог их
# определить по снимку.
PLACEHOLDERS = """РАСТЕНИЕ: Не удалось определить
НАЗВАНИЕ_РУС: неизвестно
ТЕКУЩЕЕ_СОСТОЯНИЕ: неизвестно
ПОЛИВ_ИНТЕРВАЛ: неизвестно
СВЕТ: -
СОВЕТ: сфотографируйте растение при дневном свете"""

# Значение ТЕКУЩЕЕ_СОСТОЯНИЕ -> (состояние, назвал ли его ИИ).
STATE_CASES = {
    "healthy": ("healthy", True),
    "needs_care": ("needs_care", True),
    "неизвестно": ("healthy", False),
    "-": ("healthy", False),
    "N/A": ("healthy", False),
    "не удалось определить по фото": ("healthy", False),
    "**needs_care**": ("needs_care", True),
    "healthy.": ("healthy", True),
    "flowering (бутоны)": ("flowering", True),
    "needs care": ("needs_care", True),
    "здоровое": ("healthy", True),
    "нездоровое": ("needs_care", True),
    "здоровое, обычный уход": ("healthy", True),
    "нуждается в уходе": ("needs_care", True),
    "стресс после пересадки": ("needs_care", True),
    "active_growth": ("growing", True),
    "период покоя": ("dormancy", True),
}

reply = {"text": PROSE}


class _Completions:
    async def create(self, **kw):
        return SimpleNamespace(
            choices=[SimpleNamespace(message=SimpleNamespace(content=reply["text"]))],
            usage=SimpleNamespace(prompt_tokens=1000, completion_tokens=100, total_tokens=1100),
        )


ai.openai_client = SimpleNamespace(chat=SimpleNamespace(completions=_Completions()))

uploads = []


async def fake_upload(image_bytes, user_id, plant_name="plant"):
    uploads.append(plant_name)
    return f"https://storage.test/{user_id}/{len(uploads)}.jpg"


plants_router.upload_plant_photo = fake_upload

PRO, FREE = 1, 2
current = {"uid": PRO}
app.dependency_overrides[get_current_user] = lambda: current["uid"]

fails = []


def check(name, cond, info=""):
    print(("OK   " if cond else "FAIL ") + name + (f" — {info}" if info else ""))
    if not cond:
        fails.append(name)


def photo():
    buf = io.BytesIO()
    Image.effect_noise((300, 300), 60).convert("RGB").save(buf, "JPEG")
    return {"photo": ("p.jpg", buf.getvalue(), "image/jpeg")}


print("— Состояние из разбора —")
for value, expected in STATE_CASES.items():
    info = ai.extract_plant_state_from_analysis(f"РАСТЕНИЕ: Фикус\nТЕКУЩЕЕ_СОСТОЯНИЕ: {value}")
    got = (info["current_state"], info.get("state_stated"))
    check(f"«{value}» -> {expected[0]}, {'назван' if expected[1] else 'не назван'}", got == expected, str(got))

with TestClient(app) as client:
    def q(method, sql, *a):
        async def go():
            db = await dbmod.get_db()
            async with db.pool.acquire() as conn:
                return await getattr(conn, method)(sql, *a)
        return client.portal.call(go)

    # Колонки подписки создаёт миграция бота, а не API.
    client.portal.call(ensure_plan_columns)
    for uid in (PRO, FREE):
        q("execute", "INSERT INTO users (user_id) VALUES ($1) ON CONFLICT DO NOTHING", uid)
    # Обновлять фото растения может только Premium: на бесплатном плане разбор
    # фото закрыт, как только добавлено растение.
    q("execute", """INSERT INTO subscriptions (user_id, plan, expires_at)
                    VALUES ($1, 'pro', LOCALTIMESTAMP + interval '30 days')""", PRO)

    def plant():
        """Растение «с историей»: интервал 12, нужен уход, полит 2 дня назад."""
        return q("fetchval", """
            INSERT INTO plants (user_id, analysis, photo_file_id, plant_name, plant_type, saved_date,
                                watering_interval, current_state, last_watered, next_watering_date)
            VALUES ($1, 'РАСТЕНИЕ: Фикус', 'https://storage.test/old.jpg', 'Фикус', 'regular',
                    LOCALTIMESTAMP - interval '30 days', 12, 'needs_care',
                    LOCALTIMESTAMP - interval '2 days', CURRENT_DATE + 10)
            RETURNING id""", PRO)

    def state(pid):
        r = q("fetchrow", """SELECT watering_interval, next_watering_date, current_state, photo_file_id
                             FROM plants WHERE id = $1""", pid)
        return dict(r) | {
            "history": q("fetchval", "SELECT count(*) FROM plant_state_history WHERE plant_id = $1", pid),
            "chat": q("fetchval", "SELECT count(*) FROM plant_qa_history WHERE plant_id = $1", pid),
        }

    def send(path, text, uid=PRO):
        reply["text"] = text
        current["uid"] = uid
        uploads.clear()
        return client.post(path, files=photo())

    def untouched(label, before, after):
        check(f"{label}: растение не изменилось", before == after,
              "" if before == after else f"{before} -> {after}")
        check(f"{label}: фото в хранилище не загружено", not uploads, str(uploads))

    print("— Ответ без шаблона —")
    p = plant()
    before = state(p)
    r = send(f"/plants/{p}/photo", PROSE)
    check("карточка: 400 с текстом для человека",
          r.status_code == 400 and r.json().get("detail") == UNREADABLE, f"{r.status_code} {r.text[:150]}")
    untouched("карточка", before, state(p))

    p = plant()
    q("execute", """INSERT INTO plant_qa_history (plant_id, user_id, question_text, answer_text, context_used)
                    VALUES ($1, $2, 'Почему желтеют листья?', 'Старый ответ', '{"type":"qa"}')""", p, PRO)
    before = state(p)
    r = send(f"/plants/{p}/chat-photo", PROSE)
    j = r.json() if r.status_code == 200 else {}
    check("чат: 200, ответ ИИ — текст для человека",
          r.status_code == 200 and j.get("answer") == UNREADABLE, f"{r.status_code} {r.text[:150]}")
    check("чат: в ответе нет чужого вопроса и фото",
          j.get("question") == "" and j.get("photo_url") is None, f"{j.get('question')!r} {j.get('photo_url')!r}")
    # can_save_tip появится вместе с сохранёнными советами; до них поля нет.
    check("чат: такое сообщение нельзя сохранить в советы",
          j.get("can_save_tip") in (None, False), repr(j.get("can_save_tip")))
    after = state(p)
    check("чат: записано одно сообщение ИИ с этим текстом",
          after["chat"] == before["chat"] + 1
          and q("fetchval", """SELECT answer_text FROM plant_qa_history WHERE plant_id = $1
                               ORDER BY id DESC LIMIT 1""", p) == UNREADABLE)
    untouched("чат", before | {"chat": 0}, after | {"chat": 0})

    p = plant()
    before = state(p)
    r = send(f"/plants/{p}/photo", PROSE_SHORT)
    check("короткий ответ без шаблона: 400 с тем же текстом",
          r.status_code == 400 and r.json().get("detail") == UNREADABLE, f"{r.status_code} {r.text[:150]}")
    untouched("короткий ответ", before, state(p))

    used = lambda: q("fetchval", "SELECT analyses_used FROM usage_limits WHERE user_id = $1", FREE)  # noqa: E731
    current["uid"] = FREE
    client.get("/me/usage")
    u0 = used()
    r = send("/plants/analyze", PROSE, uid=FREE)
    check("новое растение: 400 с текстом для человека",
          r.status_code == 400 and r.json().get("detail") == UNREADABLE, f"{r.status_code} {r.text[:150]}")
    check("новое растение: бесплатный анализ не списан", used() == u0, f"{u0} -> {used()}")
    check("новое растение: фото в хранилище не загружено", not uploads, str(uploads))

    print("— Шаблон без интервала и состояния —")
    p = plant()
    before = state(p)
    r = send(f"/plants/{p}/photo", PARTIAL)
    after = state(p)
    check("карточка: 200", r.status_code == 200, f"{r.status_code} {r.text[:150]}")
    check("интервал полива и дата полива прежние",
          (after["watering_interval"], after["next_watering_date"])
          == (before["watering_interval"], before["next_watering_date"]),
          f"{before['watering_interval']} {before['next_watering_date']} -> "
          f"{after['watering_interval']} {after['next_watering_date']}")
    check("состояние прежнее", after["current_state"] == "needs_care", after["current_state"])
    check("фото обновлено, разбор в истории, рекомендации в чате",
          after["photo_file_id"] != before["photo_file_id"] and after["history"] == 1 and after["chat"] == 1,
          str(after))

    p = plant()
    r = send(f"/plants/{p}/photo", OUT_OF_RANGE)
    after = state(p)
    check("интервал вне диапазона не применяется, состояние — от ИИ",
          r.status_code == 200 and after["watering_interval"] == 12 and after["current_state"] == "dormancy",
          f"{r.status_code} {after}")

    p = plant()
    before = state(p)
    r = send(f"/plants/{p}/photo", PLACEHOLDERS)
    after = state(p)
    check("заглушки вместо состояния и интервала: состояние и интервал прежние",
          r.status_code == 200 and after["current_state"] == "needs_care"
          and after["watering_interval"] == 12 and after["next_watering_date"] == before["next_watering_date"],
          f"{r.status_code} {after}")

    print("— Обычный разбор работает как раньше —")
    p = plant()
    before = state(p)
    r = send(f"/plants/{p}/photo", FULL)
    after = state(p)
    check("карточка: интервал и состояние от ИИ, дата полива пересчитана",
          r.status_code == 200 and after["watering_interval"] == 9 and after["current_state"] == "growing"
          and after["next_watering_date"] != before["next_watering_date"],
          f"{r.status_code} {after}")

    p = plant()
    r = send(f"/plants/{p}/chat-photo", FULL)
    check("чат: ответ — рекомендации из разбора",
          r.status_code == 200 and "протирайте листья" in (r.json().get("answer") or ""), r.text[:150])

    p = plant()
    before = state(p)
    r = send(f"/plants/{p}/photo", "НЕ_РАСТЕНИЕ: кот")
    check("«не растение»: 400 с прежним текстом",
          r.status_code == 400 and r.json().get("detail", "").startswith("На фото не растение, а кот"),
          r.text[:150])
    untouched("«не растение»", before, state(p))

    p = plant()
    before = state(p)
    r = send(f"/plants/{p}/photo", "")
    check("пустой ответ модели: сбой, как раньше", r.status_code == 500, f"{r.status_code} {r.text[:150]}")
    untouched("пустой ответ", before, state(p))

    u0 = used()
    r = send("/plants/analyze", FULL, uid=FREE)
    j = r.json()
    check("новое растение: разбор, интервал от ИИ, анализ списан",
          r.status_code == 200 and j.get("success") and j.get("watering_interval") == 9
          and j.get("plant_name") == "Фикус Бенджамина" and used() == u0 + 1,
          f"{r.status_code} {j.get('watering_interval')} {j.get('plant_name')} {u0}->{used()}")

print()
print("ИТОГ:", "всё прошло" if not fails else f"не прошло {len(fails)}: {fails}")
sys.exit(1 if fails else 0)
