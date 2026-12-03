"""
Проверка блока «Уход» и сохранённых советов (plant_saved_tips) на временной
Postgres. Сеть, OpenAI и S3 не нужны: ИИ, загрузка фото и лимиты подменяются.

Запуск из корня репозитория:
    pip install -r requirements.txt pgserver
    python scripts/checks/check_saved_tips.py          # все секции
    python scripts/checks/check_saved_tips.py 1 3      # только секции 1 и 3
Код выхода 0 — всё прошло. Секции не зависят друг от друга.
"""
import asyncio
import datetime as dt
import json
import os
import sys
import tempfile
import traceback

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
# delete — после прогона удалить и данные временной базы (~50 МБ), не только остановить
_srv = pgserver.get_server(_pgdir, cleanup_mode="delete")
_srv.psql("CREATE DATABASE bloom;")
os.environ["DATABASE_URL"] = _srv.get_uri("bloom")

from fastapi.testclient import TestClient  # noqa: E402

import database as dbmod  # noqa: E402
from api.main import app  # noqa: E402
from api.auth.dependencies import get_current_user  # noqa: E402

current = {"uid": 1}
app.dependency_overrides[get_current_user] = lambda: current["uid"]

fails = []


def check(name, cond, info=""):
    print(("OK   " if cond else "FAIL ") + name + (f" — {info}" if info else ""))
    if not cond:
        fails.append(name)


# Тексты ошибок, которые приложение показывает как есть.
NOT_FOUND = "Растение не найдено"
NO_MESSAGE = "Сообщение не найдено"
CANT_SAVE = "Этот ответ нельзя сохранить"
LIMIT_TEXT = "Можно сохранить до 20 советов. Удалите старые в карточке растения"
TOO_BIG = 3_000_000_000  # больше INTEGER Postgres

ANALYSIS_OLD = """РАСТЕНИЕ: Фикус
ПОЛИВ_РЕКОМЕНДАЦИИ: старый полив
СВЕТ: старый свет"""

ANALYSIS_NEW = """РАСТЕНИЕ: Фикус Бенджамина (Ficus benjamina)
ПОЛИВ_РЕКОМЕНДАЦИИ: Когда подсохнет 2–3 см грунта
**СВЕТ:** яркий рассеянный, зимой ближе к окну
ТЕМПЕРАТУРА: 18-24 °C, без сквозняков
СВЕТ_КРАТКО: Яркий рассеянный
ТЕМПЕРАТУРА_КРАТКО: 18–24 °C
- ВЛАЖНОСТЬ: опрыскивать зимой
ПОДКОРМКА_РЕКОМЕНДАЦИИ: с марта по сентябрь раз в 2 недели
ПЕРЕСАДКА: -
СОВЕТ: протирайте листья"""

ANALYSIS_REPOT = """РАСТЕНИЕ: Фикус
ПЕРЕСАДКА: весной раз в 2 года
ВЛАЖНОСТЬ: нет
ПОДКОРМКА_РЕКОМЕНДАЦИИ: Неизвестно."""

ANALYSIS_PHOTO = """РАСТЕНИЕ: Фикус
СОСТОЯНИЕ: хорошее
ПОЛИВ_РЕКОМЕНДАЦИИ: новый полив
СВЕТ: новый свет
ТЕМПЕРАТУРА: 16-22
СОВЕТ: всё хорошо"""

ANALYSIS_UPDATE = """РАСТЕНИЕ: Фикус
СОСТОЯНИЕ: хорошее
ПОЛИВ_РЕКОМЕНДАЦИИ: полив после обновления
СВЕТ: свет после обновления
СОВЕТ: так держать"""


# Ответ ИИ на фото без полей ухода. Такие остались в истории с тех пор, как
# сервер считал текст без шаблона успешным разбором; теперь он не сохраняется
# (см. check_unreadable_photo.py), но /care должен пропускать старые строки.
ANALYSIS_NO_CARE = ("По этому фото сложно оценить растение: снимок получился размытым и тёмным. "
                    "Сфотографируйте его при дневном свете, чтобы листья были в фокусе.")


class Helpers:
    """SQL в той же петле событий, что и приложение (через портал TestClient)."""

    def __init__(self, client):
        self.client = client
        self.ids = {}

    def _call(self, method, sql, *args):
        async def go():
            db = await dbmod.get_db()
            async with db.pool.acquire() as conn:
                return await getattr(conn, method)(sql, *args)
        return self.client.portal.call(go)

    def ex(self, sql, *args):
        return self._call("execute", sql, *args)

    def val(self, sql, *args):
        return self._call("fetchval", sql, *args)

    def row(self, sql, *args):
        r = self._call("fetchrow", sql, *args)
        return dict(r) if r else None

    def rows(self, sql, *args):
        return [dict(r) for r in self._call("fetch", sql, *args)]

    def day(self, days_ago=0):
        """Дата «N дней назад» по часам базы — с ней сравниваем даты в ответах."""
        return str(self.val("SELECT (LOCALTIMESTAMP - $1::interval)::date",
                            dt.timedelta(days=days_ago)))

    def plant(self, uid, analysis, name="Фикус"):
        return self.val("""
            INSERT INTO plants (user_id, analysis, photo_file_id, plant_name, plant_type, saved_date)
            VALUES ($1, $2, 'p', $3, 'regular', LOCALTIMESTAMP - interval '30 days')
            RETURNING id
        """, uid, analysis, name)

    def history(self, plant_id, uid, analysis, age):
        """Разбор в plant_state_history, сделанный age назад."""
        self.ex("""
            INSERT INTO plant_state_history (plant_id, user_id, new_state, ai_analysis, change_date)
            VALUES ($1, $2, 'healthy', $3, LOCALTIMESTAMP - $4::interval)
        """, plant_id, uid, analysis, age)

    def qa(self, plant_id, uid, question, answer, ctx, age=None):
        """Строка чата; age — насколько давно дан ответ (по умолчанию сейчас)."""
        return self.val("""
            INSERT INTO plant_qa_history
                (plant_id, user_id, question_text, answer_text, context_used, question_date)
            VALUES ($1, $2, $3, $4, $5::jsonb, LOCALTIMESTAMP - COALESCE($6::interval, interval '0'))
            RETURNING id
        """, plant_id, uid, question, answer, None if ctx is None else json.dumps(ctx), age)


def seed(h):
    from api.users.router import _USER_DATA_TABLES
    # Часть таблиц из списка удаления аккаунта в проде создана не в
    # create_tables — заглушки, чтобы DELETE /me работал и на временной базе.
    # plant_saved_tips не трогаем: её обязана создать миграция при старте.
    for t in _USER_DATA_TABLES:
        if t != "plant_saved_tips":
            h.ex(f"CREATE TABLE IF NOT EXISTS {t} (user_id BIGINT)")
    for uid in (1, 2, 3):
        h.ex("INSERT INTO users (user_id) VALUES ($1) ON CONFLICT DO NOTHING", uid)

    ids = h.ids
    ids["P1"] = h.plant(1, ANALYSIS_OLD, "Фикус")
    ids["P2"] = h.plant(1, ANALYSIS_OLD, "Монстера")
    ids["P3"] = h.plant(2, ANALYSIS_OLD, "Чужое")
    ids["P4"] = h.plant(1, "", "Без анализа")
    p1 = ids["P1"]

    hist = """
        INSERT INTO plant_state_history (plant_id, user_id, new_state, ai_analysis, change_date)
        VALUES ($1, 1, 'healthy', $2, LOCALTIMESTAMP - $3::interval)
    """
    h.ex(hist, p1, ANALYSIS_OLD, dt.timedelta(days=20))
    h.ex(hist, p1, ANALYSIS_NEW, dt.timedelta(days=1))
    h.ex(hist, p1, "", dt.timedelta(hours=1))  # пустой анализ свежее — пропускается

    ids["Q_QA"] = h.qa(p1, 1, "Почему желтеют листья?",
                       "Зимой это нормально: фикус сбрасывает старые листья.",
                       {"type": "qa", "context_length": 10})
    ids["Q_OLD"] = h.qa(p1, 1, "Как поливать?", "<b>Редко</b>, раз в неделю",
                        {"context_length": 5})
    ids["Q_NULLCTX"] = h.qa(p1, 1, "Нужна ли подкормка?", "Весной да", None)
    ids["Q_PHOTO"] = h.qa(p1, 1, "", "**Состояние.** Хорошее",
                          {"type": "user_photo", "photo_url": "plants/1/x"})
    ids["Q_AUTO"] = h.qa(p1, 1, "", "**Полив.** Раз в неделю",
                         {"type": "auto_analysis", "photo_url": "plants/1/y"})
    ids["Q_OLD_DATE"] = h.qa(p1, 1, "Как пересаживать?", "Весной, в горшок на 2 см шире",
                             {"type": "qa"}, age=dt.timedelta(days=10))
    ids["Q_REFUSAL"] = h.qa(p1, 1, "", "На фото не растение",
                            {"type": "user_photo", "photo_url": None})
    ids["Q_ANALYSIS_NO_PHOTO"] = h.qa(p1, 1, "", "Анализ без фото", {"type": "auto_analysis"})
    ids["Q_EMPTY_ANSWER"] = h.qa(p1, 1, "А ответ где?", "   ", {"type": "qa"})
    ids["Q_GENERAL"] = h.qa(None, 1, "Общий вопрос", "Общий ответ", {"type": "qa"})
    ids["Q_OTHER_PLANT"] = h.qa(ids["P2"], 1, "Про монстеру?", "Ответ", {"type": "qa"})
    ids["Q_FOREIGN"] = h.qa(ids["P3"], 2, "Чужой вопрос?", "Ответ", {"type": "qa"})


# ---------------------------------------------------------------- секции

def section_pure(client, h):
    from services.care_service import parse_care_rows, qa_kind, saveable_kind, tip_title

    rows = parse_care_rows(ANALYSIS_NEW)
    keys = [r["key"] for r in rows]
    check("уход: строки по порядку, пересадка-заглушка скрыта",
          keys == ["watering", "light", "temperature", "humidity", "feeding"], str(keys))
    by = {r["key"]: r for r in rows}
    check("уход: свет из «**СВЕТ:**» без markdown",
          by.get("light", {}).get("full") == "яркий рассеянный, зимой ближе к окну", str(by.get("light")))
    check("уход: СВЕТ_КРАТКО не путается со СВЕТ",
          by.get("light", {}).get("short") == "Яркий рассеянный", str(by.get("light")))
    check("уход: короткая температура",
          by.get("temperature", {}).get("short") == "18–24 °C", str(by.get("temperature")))
    check("уход: влажность из строки списка",
          by.get("humidity", {}).get("full") == "опрыскивать зимой", str(by.get("humidity")))
    check("уход: подпись строки", by.get("feeding", {}).get("title") == "Подкормка")

    repot = parse_care_rows(ANALYSIS_REPOT)
    check("уход: пересадка показывается, «нет» и «Неизвестно.» скрыты",
          repot == [{"key": "repotting", "title": "Пересадка", "short": None,
                     "full": "весной раз в 2 года"}], str(repot))

    old = {r["key"]: r for r in parse_care_rows(ANALYSIS_OLD)}
    check("уход: старый формат без *_КРАТКО",
          set(old) == {"watering", "light"} and old["light"]["short"] is None, str(old))
    check("уход: пустой анализ", parse_care_rows("") == [] and parse_care_rows(None) == [])
    check("уход: текст без ключей (старый бот)",
          parse_care_rows("🌿 Это фикус. Важно: поливайте раз в неделю.") == [])

    cases = [
        ("Почему?", {"type": "qa", "context_length": 10}, "qa"),
        ("Как поливать?", {"context_length": 5}, "qa"),
        ("Нужна подкормка?", None, "qa"),
        ("Нужна подкормка?", '{"context_length": 5}', "qa"),
        ("", {"type": "qa"}, "analysis_no_photo"),  # без вопроса нечем озаглавить совет
        ("", {"type": "user_photo", "photo_url": "plants/1/x"}, "photo"),
        ("", {"type": "auto_analysis", "photo_url": "plants/1/y"}, "photo"),
        ("", {"type": "user_photo", "photo_url": None}, "photo_refusal"),
        ("", {"type": "auto_analysis"}, "analysis_no_photo"),
        ("", {}, "analysis_no_photo"),
    ]
    for question, ctx, want in cases:
        got = qa_kind(question, ctx)
        check(f"вид строки чата {question!r} {ctx} → {want}", got == want, got)

    check("можно сохранить: вопрос о растении", saveable_kind(5, "Как?", "Так", {"type": "qa"}) == "qa")
    check("можно сохранить: разбор фото",
          saveable_kind(5, "", "Разбор", {"type": "user_photo", "photo_url": "k"}) == "photo")
    check("нельзя: общий чат", saveable_kind(None, "Как?", "Так", {"type": "qa"}) is None)
    check("нельзя: пустой ответ", saveable_kind(5, "Как?", "  ", {"type": "qa"}) is None)
    check("нельзя: отказ «не растение»",
          saveable_kind(5, "", "Не растение", {"type": "user_photo", "photo_url": None}) is None)

    check("заголовок совета: вопрос", tip_title("qa", "  Почему желтеют?  ") == "Почему желтеют?")
    check("заголовок совета: фото", tip_title("photo", "") == "Разбор фото")


def section_schema(client, h):
    exists = h.val("SELECT to_regclass('plant_saved_tips') IS NOT NULL")
    check("таблица plant_saved_tips создаётся при старте", exists)
    if not exists:
        return
    cols = {r["column_name"]: (r["data_type"], r["is_nullable"]) for r in h.rows("""
        SELECT column_name, data_type, is_nullable
        FROM information_schema.columns WHERE table_name = 'plant_saved_tips'
    """)}
    ts = "timestamp without time zone"
    want = {
        "id": ("integer", "NO"), "user_id": ("bigint", "NO"), "plant_id": ("integer", "NO"),
        "qa_id": ("integer", "NO"), "title": ("text", "NO"), "answer": ("text", "NO"),
        "kind": ("text", "NO"), "answered_at": (ts, "NO"), "created_at": (ts, "NO"),
    }
    check("колонки, типы и NOT NULL plant_saved_tips", cols == want, str(cols))

    fks = {(r["col"], r["ref"], r["ondel"]) for r in h.rows("""
        SELECT a.attname AS col, c.confrelid::regclass::text AS ref, c.confdeltype::text AS ondel
        FROM pg_constraint c
        JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = ANY (c.conkey)
        WHERE c.conrelid = 'plant_saved_tips'::regclass AND c.contype = 'f'
    """)}
    check("внешние ключи: user_id и plant_id с каскадом, у qa_id ключа нет",
          fks == {("user_id", "users", "c"), ("plant_id", "plants", "c")}, str(fks))
    uniq = [r["d"] for r in h.rows("""
        SELECT pg_get_constraintdef(oid) AS d FROM pg_constraint
        WHERE conrelid = 'plant_saved_tips'::regclass AND contype = 'u'
    """)]
    check("UNIQUE (plant_id, qa_id)", uniq == ["UNIQUE (plant_id, qa_id)"], str(uniq))
    idx = h.val("""
        SELECT indexdef FROM pg_indexes
        WHERE tablename = 'plant_saved_tips' AND indexname = 'idx_plant_saved_tips_plant_created'
    """) or ""
    check("индекс (plant_id, created_at DESC)", "(plant_id, created_at DESC)" in idx, idx)

    from api.users.router import _USER_DATA_TABLES
    check("plant_saved_tips в списке удаления аккаунта", "plant_saved_tips" in _USER_DATA_TABLES)

    def raw_tip(uid, plant_id, qa_id):
        h.ex("""
            INSERT INTO plant_saved_tips (user_id, plant_id, qa_id, title, answer, kind, answered_at)
            VALUES ($1, $2, $3, 'Вопрос', 'Ответ', 'qa', LOCALTIMESTAMP)
        """, uid, plant_id, qa_id)

    p = h.plant(1, ANALYSIS_OLD, "Удаляемое")
    raw_tip(1, p, h.qa(p, 1, "Вопрос?", "Ответ", {"type": "qa"}))
    current["uid"] = 1
    r = client.delete(f"/plants/{p}")
    left = h.val("SELECT COUNT(*) FROM plant_saved_tips WHERE plant_id = $1", p)
    check("удаление растения удаляет его советы", r.status_code == 200 and left == 0,
          f"{r.status_code} {left}")

    p3 = h.plant(3, ANALYSIS_OLD, "Растение 3")
    raw_tip(3, p3, h.qa(p3, 3, "Вопрос?", "Ответ", {"type": "qa"}))
    current["uid"] = 3
    r = client.delete("/me")
    left = h.val("SELECT COUNT(*) FROM plant_saved_tips WHERE user_id = 3")
    user_left = h.val("SELECT COUNT(*) FROM users WHERE user_id = 3")
    check("удаление аккаунта удаляет советы",
          r.status_code == 200 and left == 0 and user_left == 0,
          f"{r.status_code} {r.text[:200]} tips={left} users={user_left}")
    current["uid"] = 1


def section_care_tips(client, h):
    from services.saved_tips_service import save_tip, TipsLimitReached

    ids = h.ids
    p1, p2, p3, p4 = ids["P1"], ids["P2"], ids["P3"], ids["P4"]
    current["uid"] = 1

    r = client.get(f"/plants/{p1}/care")
    check("GET /care: 200", r.status_code == 200, f"{r.status_code} {r.text[:200]}")
    if r.status_code != 200:
        return
    body = r.json()
    keys = [x["key"] for x in body["rows"]]
    check("GET /care: строки из свежего анализа истории",
          keys == ["watering", "light", "temperature", "humidity", "feeding"], str(keys))
    light = next((x for x in body["rows"] if x["key"] == "light"), {})
    check("GET /care: текст не из исходного plants.analysis",
          light.get("full") == "яркий рассеянный, зимой ближе к окну", str(light))
    check("GET /care: дата — свежая непустая строка истории",
          (body["analyzed_at"] or "").startswith(h.day(1)), str(body["analyzed_at"]))
    check("GET /care: лимит 20, советов пока нет", body["tips_limit"] == 20 and body["tips"] == [])

    r = client.get(f"/plants/{p4}/care")
    check("GET /care: без анализа — строк и даты нет",
          r.status_code == 200 and r.json()["rows"] == [] and r.json()["analyzed_at"] is None, r.text[:200])
    r = client.get(f"/plants/{p2}/care")
    check("GET /care: без истории — исходный анализ и дата добавления растения",
          r.status_code == 200 and [x["key"] for x in r.json()["rows"]] == ["watering", "light"]
          and (r.json()["analyzed_at"] or "").startswith(h.day(30)), r.text[:200])
    # Один ответ ИИ без полей ухода не должен опустошать блок, пока в базе
    # есть нормальный анализ.
    p5 = h.plant(1, ANALYSIS_OLD, "После размытого фото")
    h.history(p5, 1, ANALYSIS_NEW, dt.timedelta(days=3))
    h.history(p5, 1, ANALYSIS_NO_CARE, dt.timedelta(hours=2))
    r = client.get(f"/plants/{p5}/care")
    check("GET /care: свежий ответ без полей ухода не прячет строки прошлого анализа",
          r.status_code == 200
          and [x["key"] for x in r.json()["rows"]] == ["watering", "light", "temperature", "humidity", "feeding"]
          and (r.json()["analyzed_at"] or "").startswith(h.day(3)), r.text[:300])
    p6 = h.plant(1, ANALYSIS_OLD, "Только ответы без полей")
    h.history(p6, 1, ANALYSIS_NO_CARE, dt.timedelta(hours=2))
    r = client.get(f"/plants/{p6}/care")
    check("GET /care: в истории нет полей ухода — исходный анализ и дата добавления",
          r.status_code == 200 and [x["key"] for x in r.json()["rows"]] == ["watering", "light"]
          and (r.json()["analyzed_at"] or "").startswith(h.day(30)), r.text[:300])

    r = client.get(f"/plants/{p3}/care")
    check("GET /care: чужое растение — 404 «Растение не найдено»",
          r.status_code == 404 and r.json().get("detail") == NOT_FOUND, r.text[:200])

    def save(plant_id, qa_id):
        return client.post(f"/plants/{plant_id}/tips", json={"qa_id": qa_id})

    qa_rows_before = h.val("SELECT COUNT(*) FROM plant_qa_history")
    usage_before = h.val("SELECT COALESCE(SUM(analyses_used + questions_used), 0) FROM usage_limits")

    r = save(p1, ids["Q_QA"])
    t = r.json() if r.status_code == 200 else {}
    check("сохранение вопроса",
          r.status_code == 200 and t.get("title") == "Почему желтеют листья?" and t.get("kind") == "qa"
          and t.get("answer", "").startswith("Зимой это нормально") and bool(t.get("answered_at")),
          r.text[:300])
    r2 = save(p1, ids["Q_QA"])
    check("повтор того же ответа — тот же совет",
          r2.status_code == 200 and r2.json().get("id") == t.get("id"), r2.text[:200])

    for key, title in (("Q_OLD", "Как поливать?"), ("Q_NULLCTX", "Нужна ли подкормка?")):
        r = save(p1, ids[key])
        check(f"старый ответ без type ({key})",
              r.status_code == 200 and r.json().get("title") == title, r.text[:200])
    for key in ("Q_PHOTO", "Q_AUTO"):
        r = save(p1, ids[key])
        check(f"разбор фото ({key})",
              r.status_code == 200 and r.json().get("title") == "Разбор фото"
              and r.json().get("kind") == "photo", r.text[:200])

    r = save(p1, ids["Q_OLD_DATE"])
    t = r.json() if r.status_code == 200 else {}
    check("дата совета — когда дан ответ, а не когда сохранён",
          r.status_code == 200 and (t.get("answered_at") or "").startswith(h.day(10))
          and (t.get("created_at") or "").startswith(h.day(0)), r.text[:300])

    for key, why, detail in (
        ("Q_REFUSAL", "отказ «не растение»", CANT_SAVE),
        ("Q_ANALYSIS_NO_PHOTO", "разбор без фото", CANT_SAVE),
        ("Q_EMPTY_ANSWER", "пустой ответ", CANT_SAVE),
        ("Q_GENERAL", "общий чат", NO_MESSAGE),
        ("Q_OTHER_PLANT", "ответ другого растения", NO_MESSAGE),
        ("Q_FOREIGN", "чужой ответ", NO_MESSAGE),
    ):
        r = save(p1, ids[key])
        check(f"нельзя: {why} — 400 «{detail}»",
              r.status_code == 400 and r.json().get("detail") == detail,
              f"{r.status_code} {r.text[:200]}")
    r = save(p3, ids["Q_FOREIGN"])
    check("нельзя: в чужое растение — 404 «Растение не найдено»",
          r.status_code == 404 and r.json().get("detail") == NOT_FOUND, r.text[:200])
    for bad in (0, TOO_BIG):
        r = client.post(f"/plants/{p1}/tips", json={"qa_id": bad})
        check(f"qa_id = {bad} — 422, не 500", r.status_code == 422, str(r.status_code))
    r = client.delete(f"/plants/{p1}/tips/{TOO_BIG}")
    check("номер совета больше INTEGER — 422, не 500", r.status_code == 422, str(r.status_code))
    r = client.get(f"/plants/{TOO_BIG}/care")
    check("номер растения больше INTEGER — 422, не 500", r.status_code == 422, str(r.status_code))

    tips = client.get(f"/plants/{p1}/care").json()["tips"]
    check("советы в /care — по времени сохранения, новые сверху",
          [x["qa_id"] for x in tips] == [ids["Q_OLD_DATE"], ids["Q_AUTO"], ids["Q_PHOTO"],
                                         ids["Q_NULLCTX"], ids["Q_OLD"], ids["Q_QA"]],
          str([x["qa_id"] for x in tips]))

    check("сохранение не пишет в чат",
          h.val("SELECT COUNT(*) FROM plant_qa_history") == qa_rows_before)
    check("сохранение не тратит лимиты ИИ",
          h.val("SELECT COALESCE(SUM(analyses_used + questions_used), 0) FROM usage_limits")
          == usage_before)

    qd = h.qa(p1, 1, "Гонка дублей?", "Ответ", {"type": "qa"})

    async def dup_race():
        return await asyncio.gather(*[save_tip(1, p1, qd) for _ in range(3)], return_exceptions=True)
    res = client.portal.call(dup_race)
    n = h.val("SELECT COUNT(*) FROM plant_saved_tips WHERE plant_id = $1 AND qa_id = $2", p1, qd)
    check("три параллельных сохранения одного ответа — одна строка",
          n == 1 and all(isinstance(x, dict) for x in res), str(res))

    async def waits_for_plant_lock():
        # Кто-то держит строку растения — сохранение обязано ждать, а не
        # проскочить мимо: так гонки у лимита и дублей не бывает.
        db = await dbmod.get_db()
        async with db.pool.acquire() as conn:
            async with conn.transaction():
                await conn.execute("SELECT 1 FROM plants WHERE id = $1 FOR UPDATE", p1)
                try:
                    await asyncio.wait_for(save_tip(1, p1, ids["Q_QA"]), timeout=0.5)
                    return False
                except asyncio.TimeoutError:
                    return True
    check("сохранение ждёт блокировку строки растения", client.portal.call(waits_for_plant_lock))

    cnt = h.val("SELECT COUNT(*) FROM plant_saved_tips WHERE plant_id = $1", p1)
    extra = [h.qa(p1, 1, f"Вопрос {i}?", f"Ответ {i}", {"type": "qa"}) for i in range(20 - cnt)]
    for q in extra:
        save(p1, q)
    cnt = h.val("SELECT COUNT(*) FROM plant_saved_tips WHERE plant_id = $1", p1)
    check("заполнили до 20", cnt == 20, str(cnt))
    r = save(p1, h.qa(p1, 1, "Двадцать первый?", "Ответ", {"type": "qa"}))
    check("21-й совет — 409, X-Tips-Conflict: limit и текст для человека",
          r.status_code == 409 and r.headers.get("x-tips-conflict") == "limit"
          and r.json().get("detail") == LIMIT_TEXT,
          f"{r.status_code} {r.headers.get('x-tips-conflict')} {r.text[:200]}")
    r = save(p1, ids["Q_QA"])
    check("уже сохранённый при 20 — 200, не 409", r.status_code == 200, str(r.status_code))

    victim = h.val("SELECT id FROM plant_saved_tips WHERE plant_id = $1 AND qa_id = $2", p1, extra[0])
    r = client.delete(f"/plants/{p1}/tips/{victim}")
    check("удаление — 204", r.status_code == 204, str(r.status_code))
    r = client.delete(f"/plants/{p1}/tips/{victim}")
    check("повторное удаление — тоже 204", r.status_code == 204, str(r.status_code))
    other = h.val("SELECT id FROM plant_saved_tips WHERE plant_id = $1 AND qa_id = $2", p1, extra[1])
    current["uid"] = 2
    r = client.delete(f"/plants/{p1}/tips/{other}")
    still = h.val("SELECT COUNT(*) FROM plant_saved_tips WHERE id = $1", other)
    check("чужой не удалит — 404 «Растение не найдено», совет цел",
          r.status_code == 404 and r.json().get("detail") == NOT_FOUND and still == 1,
          f"{r.status_code} {r.text[:200]} {still}")
    current["uid"] = 1

    h.ex("DELETE FROM plant_saved_tips WHERE id = $1", other)  # 18 советов
    new5 = [h.qa(p1, 1, f"Гонка {i}?", "Ответ", {"type": "qa"}) for i in range(5)]

    async def limit_race():
        return await asyncio.gather(*[save_tip(1, p1, q) for q in new5], return_exceptions=True)
    res = client.portal.call(limit_race)
    ok = sum(isinstance(x, dict) for x in res)
    lim = sum(isinstance(x, TipsLimitReached) for x in res)
    cnt = h.val("SELECT COUNT(*) FROM plant_saved_tips WHERE plant_id = $1", p1)
    check("гонка у лимита: прошли 2 из 5, ровно 20", ok == 2 and lim == 3 and cnt == 20,
          f"ok={ok} limit={lim} count={cnt} {res}")


def section_chat(client, h):
    import api.ai.router as ai_router
    from services.ai_service import OFFTOPIC_REFUSAL_PHRASE

    async def fake_answer(question, context_text, user_id=None, plant_id=None):
        if "погода" in question:
            return {"answer": OFFTOPIC_REFUSAL_PHRASE + ". Спросите о растениях.", "model": "test"}
        return {"answer": "Поливайте раз в неделю и следите за светом.", "model": "test"}

    async def fake_context(*a, **k):
        return "контекст"

    async def allow(*a, **k):
        return True, None

    async def noop(*a, **k):
        return None

    ai_router.answer_plant_question = fake_answer
    ai_router.get_plant_context = fake_context
    ai_router.check_limit = allow
    ai_router.increment_usage = noop

    ids = h.ids
    p1, p2 = ids["P1"], ids["P2"]
    current["uid"] = 1

    def history(plant_id):
        r = client.get(f"/ai/chat/{plant_id}", params={"limit": 200})
        return {m["id"]: m for m in r.json().get("messages", [])} if r.status_code == 200 else {}

    r = client.post("/ai/question", json={"question": "Почему сохнут листья?", "plant_id": p2})
    mid = r.json().get("message_id") if r.status_code == 200 else None
    row = h.row("SELECT plant_id, question_text FROM plant_qa_history WHERE id = $1", mid) if mid else None
    check("вопрос о растении: message_id — id строки чата",
          bool(row) and row["plant_id"] == p2 and row["question_text"] == "Почему сохнут листья?",
          r.text[:200])
    r2 = client.post(f"/plants/{p2}/tips", json={"qa_id": mid or 0})
    live_tip = r2.json().get("id") if r2.status_code == 200 else None
    check("живой ответ сохраняется по message_id", r2.status_code == 200, r2.text[:200])

    r = client.post("/ai/question", json={"question": "какая погода завтра", "plant_id": p2})
    check("отказ «не о растениях»: message_id = null",
          r.status_code == 200 and "message_id" in r.json() and r.json()["message_id"] is None,
          r.text[:200])
    r = client.post("/ai/question", json={"question": "Общий вопрос о цветах"})
    check("общий чат: message_id есть",
          r.status_code == 200 and isinstance(r.json().get("message_id"), int), r.text[:200])

    # Сохранить и сразу удалить: в истории снова «можно сохранить», без saved_tip_id.
    q_tmp = h.qa(p2, 1, "Сохранить и удалить?", "Ответ", {"type": "qa"})
    rt = client.post(f"/plants/{p2}/tips", json={"qa_id": q_tmp})
    if rt.status_code == 200:
        client.delete(f"/plants/{p2}/tips/{rt.json()['id']}")
    msgs2 = history(p2)
    check("история: сохранённый живой ответ — его saved_tip_id",
          live_tip is not None and msgs2.get(mid, {}).get("saved_tip_id") == live_tip,
          str(msgs2.get(mid)))
    check("история: после удаления совета — снова можно, saved_tip_id = null",
          msgs2.get(q_tmp, {}).get("can_save_tip") is True
          and "saved_tip_id" in msgs2.get(q_tmp, {}) and msgs2[q_tmp]["saved_tip_id"] is None,
          str(msgs2.get(q_tmp)))

    # Q_QA сохранён (секцией 3 или здесь — повтор безопасен даже при 20 советах).
    r = client.post(f"/plants/{p1}/tips", json={"qa_id": ids["Q_QA"]})
    tip_qa = r.json().get("id") if r.status_code == 200 else None
    msgs = history(p1)

    def m(key):
        return msgs.get(ids[key], {})
    check("история: у всех сообщений есть can_save_tip и saved_tip_id",
          bool(msgs) and all("can_save_tip" in x and "saved_tip_id" in x for x in msgs.values()))
    check("история: сохранённый вопрос — can_save и его saved_tip_id",
          tip_qa is not None and m("Q_QA").get("can_save_tip") is True
          and m("Q_QA").get("saved_tip_id") == tip_qa, str(m("Q_QA")))
    check("история: старый вопрос без type — можно", m("Q_OLD").get("can_save_tip") is True)
    check("история: разборы фото — можно",
          m("Q_PHOTO").get("can_save_tip") is True and m("Q_AUTO").get("can_save_tip") is True)
    check("история: отказ «не растение» — нельзя", m("Q_REFUSAL").get("can_save_tip") is False)
    check("история: разбор без фото — нельзя", m("Q_ANALYSIS_NO_PHOTO").get("can_save_tip") is False)
    check("история: пустой ответ — нельзя", m("Q_EMPTY_ANSWER").get("can_save_tip") is False)
    check("история: message_type прежний",
          m("Q_OLD").get("message_type") == "qa" and m("Q_REFUSAL").get("message_type") == "user_photo")

    r = client.get("/ai/chat")
    gm = r.json().get("messages", []) if r.status_code == 200 else []
    check("общий чат: сохранять нельзя, поля есть",
          bool(gm) and all(x.get("can_save_tip") is False and "saved_tip_id" in x for x in gm),
          str(gm[:1]))


def section_chat_photo(client, h):
    import api.plants.router as plants_router
    import services.plant_service as plant_service

    mode = {"v": "ok"}

    async def fake_analyze(image_bytes, previous_state=None, user_id=None, plant_id=None):
        if mode["v"] == "not_a_plant":
            return {"success": False, "error_code": "not_a_plant",
                    "error": "На фото не растение. Пришлите фото растения"}
        raw = ANALYSIS_UPDATE if mode["v"] == "update" else ANALYSIS_PHOTO
        return {"success": True, "raw_analysis": raw, "plant_name": "Фикус",
                "state_info": {"current_state": "healthy", "state_reason": "проверка"},
                "watering_interval": 9}

    async def fake_upload(image_bytes, user_id, plant_name="plant"):
        return "plants/1/new"

    async def allow(*a, **k):
        return True, None

    async def noop(*a, **k):
        return None

    async def no_achievements(*a, **k):
        return []

    plants_router.analyze_plant_image = fake_analyze
    plants_router.upload_plant_photo = fake_upload
    plants_router.check_limit = allow
    plants_router.increment_usage = noop
    plants_router._safe_increment_photo_count = noop
    plants_router._safe_check_achievements = no_achievements

    p2 = h.ids["P2"]
    current["uid"] = 1
    photo = {"photo": ("p.jpg", b"\xff\xd8" + b"0" * 4000, "image/jpeg")}

    def ctx_of(row):
        ctx = row["context_used"] if row else None
        if isinstance(ctx, str):
            ctx = json.loads(ctx)
        return ctx or {}

    def history(plant_id):
        r = client.get(f"/ai/chat/{plant_id}", params={"limit": 200})
        return {m["id"]: m for m in r.json().get("messages", [])} if r.status_code == 200 else {}

    r = client.post(f"/plants/{p2}/chat-photo", files=photo)
    b = r.json() if r.status_code == 200 else {}
    row = h.row("SELECT answer_text, context_used FROM plant_qa_history WHERE id = $1",
                b["id"]) if b.get("id") else None
    ctx = ctx_of(row)
    check("фото в чате: id — настоящая вставка, можно сохранить",
          r.status_code == 200 and b.get("id", 0) > 0 and bool(row)
          and row["answer_text"] == b.get("answer") and ctx.get("type") == "user_photo"
          and ctx.get("photo_url") == "plants/1/new" and b.get("can_save_tip") is True
          and "saved_tip_id" in b and b["saved_tip_id"] is None,
          f"{r.status_code} {r.text[:300]}")
    if b.get("id"):
        rs = client.post(f"/plants/{p2}/tips", json={"qa_id": b["id"]})
        check("разбор фото из чата сохраняется",
              rs.status_code == 200 and rs.json().get("kind") == "photo", rs.text[:200])

    r = client.get(f"/plants/{p2}/care")
    body = r.json() if r.status_code == 200 else {}
    light = next((x for x in body.get("rows", []) if x["key"] == "light"), {})
    check("после фото в чате /care показывает новый анализ и сегодняшнюю дату",
          light.get("full") == "новый свет" and (body.get("analyzed_at") or "").startswith(h.day(0)),
          f"{light} {body.get('analyzed_at')}")

    mode["v"] = "not_a_plant"
    r = client.post(f"/plants/{p2}/chat-photo", files=photo)
    b = r.json() if r.status_code == 200 else {}
    row = h.row("SELECT answer_text FROM plant_qa_history WHERE id = $1",
                b["id"]) if b.get("id") else None
    check("отказ «не растение»: свой id, сохранить нельзя",
          r.status_code == 200 and b.get("id", 0) > 0 and bool(row)
          and row["answer_text"] == b.get("answer") and b.get("can_save_tip") is False,
          r.text[:300])
    if b.get("id"):
        rs = client.post(f"/plants/{p2}/tips", json={"qa_id": b["id"]})
        check("отказ из /chat-photo в советы не сохраняется — 400",
              rs.status_code == 400 and rs.json().get("detail") == CANT_SAVE, rs.text[:200])
        hm = history(p2).get(b["id"], {})
        check("отказ после перезагрузки истории — тоже нельзя",
              hm.get("can_save_tip") is False and hm.get("saved_tip_id") is None, str(hm))

    # Отказ, который не записался в чат: id = 0, а не чужая последняя строка.
    real_post = plants_router._post_chat_auto_message
    plants_router._post_chat_auto_message = noop
    try:
        before_max = h.val("SELECT MAX(id) FROM plant_qa_history")
        r = client.post(f"/plants/{p2}/chat-photo", files=photo)
        b = r.json() if r.status_code == 200 else {}
        check("отказ не записался: id = 0, сохранить нельзя",
              r.status_code == 200 and b.get("id") == 0 and b.get("can_save_tip") is False
              and h.val("SELECT MAX(id) FROM plant_qa_history") == before_max, r.text[:300])
    finally:
        plants_router._post_chat_auto_message = real_post
    mode["v"] = "ok"

    # Разбор не записался в чат (пустой текст рекомендаций). Раньше приложение
    # получало id последней, чужой строки; теперь id = 0 и сохранить нельзя.
    real_format = plant_service.format_recommendations_text
    plant_service.format_recommendations_text = lambda raw: ""
    try:
        before_max = h.val("SELECT MAX(id) FROM plant_qa_history")
        r = client.post(f"/plants/{p2}/chat-photo", files=photo)
        b = r.json() if r.status_code == 200 else {}
        check("разбор не записался: id = 0, а не чужая строка",
              r.status_code == 200 and b.get("id") == 0 and b.get("can_save_tip") is False
              and h.val("SELECT MAX(id) FROM plant_qa_history") == before_max,
              r.text[:300])
    finally:
        plant_service.format_recommendations_text = real_format

    # «Обновить фото» в карточке: /care берёт его анализ, разбор в чате можно сохранить.
    mode["v"] = "update"
    r = client.post(f"/plants/{p2}/photo", files=photo)
    mode["v"] = "ok"
    check("«Обновить фото»: 200", r.status_code == 200, f"{r.status_code} {r.text[:200]}")
    rc = client.get(f"/plants/{p2}/care")
    light = next((x for x in rc.json().get("rows", []) if x["key"] == "light"), {}) \
        if rc.status_code == 200 else {}
    check("после «Обновить фото» /care показывает его анализ",
          light.get("full") == "свет после обновления", str(light))
    last = h.val("SELECT MAX(id) FROM plant_qa_history WHERE plant_id = $1", p2)
    hm = history(p2).get(last, {})
    check("разбор «Обновить фото» в чате можно сохранить",
          hm.get("message_type") == "auto_analysis" and hm.get("can_save_tip") is True, str(hm))


SECTIONS = [
    ("чистые функции", section_pure),
    ("таблица и удаление", section_schema),
    ("уход и советы", section_care_tips),
    ("чат", section_chat),
    ("фото в чате", section_chat_photo),
]

only = set(sys.argv[1:])

with TestClient(app) as client:
    helpers = Helpers(client)
    seed(helpers)
    for i, (title, fn) in enumerate(SECTIONS, 1):
        if only and str(i) not in only:
            continue
        print(f"\n== {i}. {title} ==")
        try:
            fn(client, helpers)
        except Exception as e:  # секция упала — печатаем и идём дальше
            traceback.print_exc()
            check(f"{title}: секция упала", False, repr(e))

_srv.cleanup()
print("\nИТОГ:", "всё прошло" if not fails else f"упало {len(fails)}: {fails}")
sys.exit(1 if fails else 0)
