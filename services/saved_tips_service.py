"""
Сохранённые советы: ответы ИИ из чата растения, которые человек сохранил в
блок «Уход». Текст совета — копия ответа: совет не зависит от строки чата.
"""
import logging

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
