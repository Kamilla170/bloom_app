"""
Сохранённые советы: ответы ИИ из чата растения, которые человек сохранил в
блок «Уход». Текст совета — копия ответа: совет не зависит от строки чата.
"""
import logging

from database import get_db
from services.care_service import parse_care_rows, saveable_kind, tip_title

logger = logging.getLogger(__name__)

# Не больше стольких советов на растение. Это защита от злоупотреблений, а не
# экономия места: текст занимает мало.
TIPS_LIMIT = 20


class PlantNotFound(Exception):
    pass


class TipNotSaveable(Exception):
    """Ответ нельзя сохранить: не найден, чужой, из общего чата или отказ."""


class TipsLimitReached(Exception):
    pass


async def ensure_saved_tips_table(conn) -> None:
    """
    Создать таблицу при старте (run_app_migrations). Ошибку не глотаем: таблица
    есть в списке удаления аккаунта, и без неё молча ломалось бы удаление
    любого аккаунта.

    qa_id — без внешнего ключа: таблица чата старше репозитория, и FK на неё
    мог бы уронить миграцию, если схема в проде отличается от кода. Строки
    чата удаляются только вместе с растением или аккаунтом, а с ними уходят и
    советы.
    """
    await conn.execute("""
        CREATE TABLE IF NOT EXISTS plant_saved_tips (
            id SERIAL PRIMARY KEY,
            user_id BIGINT NOT NULL REFERENCES users (user_id) ON DELETE CASCADE,
            plant_id INTEGER NOT NULL REFERENCES plants (id) ON DELETE CASCADE,
            qa_id INTEGER NOT NULL,
            title TEXT NOT NULL,
            answer TEXT NOT NULL,
            kind TEXT NOT NULL,
            answered_at TIMESTAMP NOT NULL,
            created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
            UNIQUE (plant_id, qa_id)
        )
    """)
    await conn.execute("""
        CREATE INDEX IF NOT EXISTS idx_plant_saved_tips_plant_created
        ON plant_saved_tips (plant_id, created_at DESC)
    """)


async def plant_belongs_to(conn, plant_id: int, user_id: int) -> bool:
    return bool(await conn.fetchval(
        "SELECT 1 FROM plants WHERE id = $1 AND user_id = $2", plant_id, user_id
    ))


# Сколько последних разборов просматривать в поисках полей ухода. Предел —
# чтобы не тянуть всю историю: она растёт с каждым фото. Если полей нет ни в
# одном из них, берём исходный анализ растения.
_ANALYSES_TO_SCAN = 20


async def latest_care_rows(conn, plant_id: int) -> tuple:
    """
    Строки ухода из самого свежего анализа, в котором они есть, и дата этого
    анализа. Строк нет нигде — ([], None).

    plants.analysis пишется только при добавлении растения, а «Обновить фото»
    и фото в чате кладут новый анализ в plant_state_history. Поэтому сначала —
    история от свежих к старым, и только потом исходный анализ.

    Разбор без полей ухода пропускаем, и из-за одного такого ответа блок
    «Уход» не должен пустеть, пока в базе есть нормальный анализ. В истории
    такие есть: ответы ИИ обычным текстом (например, просьба переснять
    размытый снимок) сохранялись, пока сервер считал их успешным разбором,
    а в ответе по шаблону ИИ может заполнить поля ухода заглушками.
    """
    history = await conn.fetch("""
        SELECT ai_analysis, change_date
        FROM plant_state_history
        WHERE plant_id = $1 AND ai_analysis IS NOT NULL AND btrim(ai_analysis) <> ''
        ORDER BY change_date DESC NULLS LAST, id DESC
        LIMIT $2
    """, plant_id, _ANALYSES_TO_SCAN)
    for row in history:
        rows = parse_care_rows(row["ai_analysis"])
        if rows:
            return rows, row["change_date"]
    row = await conn.fetchrow("SELECT analysis, saved_date FROM plants WHERE id = $1", plant_id)
    rows = parse_care_rows(row["analysis"]) if row else []
    return (rows, row["saved_date"]) if rows else ([], None)


_TIP_COLUMNS = "id, qa_id, kind, title, answer, answered_at, created_at"


async def list_tips(conn, plant_id: int) -> list:
    rows = await conn.fetch(f"""
        SELECT {_TIP_COLUMNS}
        FROM plant_saved_tips
        WHERE plant_id = $1
        ORDER BY created_at DESC, id DESC
    """, plant_id)
    return [dict(r) for r in rows]


async def get_care(user_id: int, plant_id: int) -> dict:
    """Строки ухода, дата анализа (только если строки есть) и все советы."""
    db = await get_db()
    async with db.pool.acquire() as conn:
        if not await plant_belongs_to(conn, plant_id, user_id):
            raise PlantNotFound()
        rows, analyzed_at = await latest_care_rows(conn, plant_id)
        tips = await list_tips(conn, plant_id)
    return {
        "analyzed_at": analyzed_at,
        "rows": rows,
        "tips": tips,
        "tips_limit": TIPS_LIMIT,
    }


async def save_tip(user_id: int, plant_id: int, qa_id: int) -> dict:
    """
    Сохранить ответ чата в советы растения. Повтор того же ответа возвращает
    уже сохранённый совет — в том числе при заполненном лимите: двойной тап и
    повтор запроса безопасны.

    Строка растения заблокирована на всю транзакцию: параллельные сохранения в
    одно растение идут по очереди, и ни лимит, ни проверка на дубль гонкой не
    обходятся. FOR NO KEY UPDATE, а не FOR UPDATE: он не мешает в это время
    писать чат, историю и фото этого растения (их внешние ключи берут
    FOR KEY SHARE на строку растения).
    """
    db = await get_db()
    async with db.pool.acquire() as conn:
        async with conn.transaction():
            owned = await conn.fetchval(
                "SELECT 1 FROM plants WHERE id = $1 AND user_id = $2 FOR NO KEY UPDATE",
                plant_id, user_id,
            )
            if not owned:
                raise PlantNotFound()

            existing = await conn.fetchrow(f"""
                SELECT {_TIP_COLUMNS} FROM plant_saved_tips
                WHERE plant_id = $1 AND qa_id = $2
            """, plant_id, qa_id)
            if existing:
                return dict(existing)

            qa = await conn.fetchrow("""
                SELECT plant_id, question_text, answer_text, context_used
                FROM plant_qa_history
                WHERE id = $1 AND user_id = $2 AND plant_id = $3
            """, qa_id, user_id, plant_id)
            if not qa:
                raise TipNotSaveable("Сообщение не найдено")
            kind = saveable_kind(qa["plant_id"], qa["question_text"], qa["answer_text"],
                                 qa["context_used"])
            if not kind:
                raise TipNotSaveable("Этот ответ нельзя сохранить")

            count = await conn.fetchval(
                "SELECT COUNT(*) FROM plant_saved_tips WHERE plant_id = $1", plant_id
            )
            if count >= TIPS_LIMIT:
                raise TipsLimitReached()

            # Текст и дату ответа копируем внутри SQL, не через Python: таблица
            # чата старше репозитория, и если question_date в проде окажется
            # timestamptz, asyncpg не принял бы её обратно в параметр timestamp.
            row = await conn.fetchrow(f"""
                INSERT INTO plant_saved_tips
                    (user_id, plant_id, qa_id, title, answer, kind, answered_at)
                SELECT $1::bigint, $2::int, q.id, $4::text, q.answer_text, $5::text,
                       COALESCE(q.question_date::timestamp, LOCALTIMESTAMP)
                FROM plant_qa_history q
                WHERE q.id = $3::int
                RETURNING {_TIP_COLUMNS}
            """, user_id, plant_id, qa_id, tip_title(kind, qa["question_text"]), kind)
            logger.info(f"🔖 Совет сохранён: user={user_id} plant={plant_id} qa={qa_id}")
            return dict(row)


async def delete_tip(user_id: int, plant_id: int, tip_id: int) -> None:
    """Удалить совет. Уже удалённый — не ошибка: повтор запроса безопасен."""
    db = await get_db()
    async with db.pool.acquire() as conn:
        if not await plant_belongs_to(conn, plant_id, user_id):
            raise PlantNotFound()
        await conn.execute("""
            DELETE FROM plant_saved_tips
            WHERE id = $1 AND plant_id = $2 AND user_id = $3
        """, tip_id, plant_id, user_id)


async def saved_tip_ids(plant_id: int, qa_ids: list) -> dict:
    """{qa_id: tip_id} для сообщений чата, которые уже сохранены в советы."""
    if not qa_ids:
        return {}
    db = await get_db()
    async with db.pool.acquire() as conn:
        rows = await conn.fetch("""
            SELECT qa_id, id FROM plant_saved_tips
            WHERE plant_id = $1 AND qa_id = ANY($2::int[])
        """, plant_id, qa_ids)
    return {r["qa_id"]: r["id"] for r in rows}
