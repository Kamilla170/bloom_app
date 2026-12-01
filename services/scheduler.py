"""
Планировщик фоновых задач:
- send_watering_reminders: каждые 5 минут проверяет, кому из юзеров пора слать пуш о поливе
- process_auto_payments_job: раз в день в 10:00 МСК — продление подписок через YooKassa
"""

import logging
from datetime import datetime, timedelta

import pytz
from apscheduler.schedulers.asyncio import AsyncIOScheduler

from config import MOSCOW_TZ
from utils.time_utils import get_moscow_now
from database import get_db
from services.fcm_service import send_push_to_user

logger = logging.getLogger(__name__)

_scheduler: AsyncIOScheduler | None = None


def _plural_plants(n: int) -> str:
    """растение / растения / растений"""
    if n % 100 in (11, 12, 13, 14):
        return "растений"
    if n % 10 == 1:
        return "растение"
    if n % 10 in (2, 3, 4):
        return "растения"
    return "растений"


async def send_watering_reminders():
    """Раз в 5 минут проверяет, кому пора слать пуши о поливе."""
    try:
        moscow_now = get_moscow_now()
        today = moscow_now.date()
        now_time_str = moscow_now.strftime("%H:%M")

        db = await get_db()

        # Берём всех, у кого reminder_time уже наступил сегодня и кому ещё не слали
        async with db.pool.acquire() as conn:
            users = await conn.fetch("""
                SELECT user_id, reminder_time
                FROM user_settings
                WHERE reminder_enabled = TRUE
                  AND reminder_time IS NOT NULL
                  AND reminder_time <= $1
                  AND (last_reminder_sent IS NULL OR last_reminder_sent < $2)
            """, now_time_str, today)

        if not users:
            return

        logger.info(f"🔔 Reminder check at {now_time_str}: {len(users)} пользователей")

        for user in users:
            user_id = user['user_id']

            try:
                # Растения, которые ждут полива сегодня или раньше
                async with db.pool.acquire() as conn:
                    plants = await conn.fetch("""
                        SELECT
                            p.id,
                            COALESCE(p.custom_name, p.plant_name, 'Растение #' || p.id) AS display_name
                        FROM plants p
                        WHERE p.user_id = $1
                          AND (p.plant_type = 'regular' OR p.plant_type IS NULL)
                          AND COALESCE(p.reminder_enabled, TRUE) = TRUE
                          AND p.next_watering_date IS NOT NULL
                          AND p.next_watering_date <= $2
                        ORDER BY p.next_watering_date ASC
                    """, user_id, today)

                # Помечаем юзера как обработанного на сегодня — даже если растений 0,
                # чтобы не пробегать его каждые 5 минут до конца дня.
                async with db.pool.acquire() as conn:
                    await conn.execute("""
                        UPDATE user_settings
                        SET last_reminder_sent = $1
                        WHERE user_id = $2
                    """, today, user_id)

                if not plants:
                    logger.info(f"🔔 user={user_id}: нет растений для полива")
                    continue

                count = len(plants)

                if count == 1:
                    title = "🌱 Время полить!"
                    body = f"{plants[0]['display_name']} ждёт воды"
                else:
                    title = f"🌱 Пора полить {count} {_plural_plants(count)}"
                    names = ", ".join(p['display_name'] for p in plants[:3])
                    if count > 3:
                        body = f"{names} и ещё {count - 3}"
                    else:
                        body = names

                sent = await send_push_to_user(
                    user_id=user_id,
                    title=title,
                    body=body,
                    data={
                        "type": "watering_reminder",
                        "plants_count": str(count),
                    },
                )

                logger.info(
                    f"🔔 user={user_id}: отправлено пушей={sent}, растений={count}"
                )

            except Exception as e:
                logger.error(
                    f"❌ Ошибка отправки напоминания user={user_id}: {e}",
                    exc_info=True,
                )

    except Exception as e:
        logger.error(f"❌ send_watering_reminders fatal: {e}", exc_info=True)


def _today_10_msk_utc() -> datetime:
    """Сегодняшние 10:00 МСК в naive UTC — так в БД хранятся сроки."""
    return (
        datetime.now(MOSCOW_TZ)
        .replace(hour=10, minute=0, second=0, microsecond=0)
        .astimezone(pytz.utc)
        .replace(tzinfo=None)
    )


async def process_auto_payments_job(as_of=None):
    """Раз в день — продление подписок с автоплатежом."""
    try:
        # Окно отбора — от 10:00:00 МСК, а не от фактического старта задачи
        # (он плавает на доли секунды и больше). Тогда день списания точно
        # следует из срока: до 10:00:00 включительно — накануне, позже — в тот
        # же день. По этому правилу приложение называет дату в пуше «Скоро
        # продлим» (chargeDateMsk); срок подписки, продлённой повтором в
        # льготный день, — 10:00 и несколько секунд.
        if as_of is None:
            as_of = _today_10_msk_utc()
        # Догон, назначенный перед полуночью, сработал уже в другие сутки:
        # окно от вчерашних 10:00 дало бы внеплановую ночную попытку.
        if (
            pytz.utc.localize(as_of).astimezone(MOSCOW_TZ).date()
            != datetime.now(MOSCOW_TZ).date()
        ):
            logger.info("💳 Догон автоплатежей за прошлые сутки пропущен")
            return
        from services.payment_service import process_auto_payments
        logger.info("💳 Запуск ежедневной обработки автоплатежей")
        await process_auto_payments(as_of=as_of)
    except Exception as e:
        logger.error(f"❌ process_auto_payments_job: {e}", exc_info=True)


async def auto_discounts_job():
    """Раз в час — выдача скидок по включённым автоправилам."""
    try:
        from services.discount_service import run_auto_discounts
        result = await run_auto_discounts()
        if result:
            logger.info(f"🏷️ Автоскидки: {result}")
    except Exception as e:
        logger.error(f"❌ auto_discounts_job: {e}", exc_info=True)


def start_scheduler():
    """Запустить планировщик. Вызывается из api/main.py lifespan startup."""
    global _scheduler
    if _scheduler is not None:
        logger.warning("⚠️ Scheduler уже запущен")
        return

    _scheduler = AsyncIOScheduler(timezone=MOSCOW_TZ)

    # Поливные напоминания переведены на ЛОКАЛЬНЫЕ уведомления в приложении
    # (flutter_local_notifications). Серверный пуш отключён, чтобы не дублировать.
    # _scheduler.add_job(
    #     send_watering_reminders,
    #     trigger="cron",
    #     minute="*/5",
    #     id="watering_reminders",
    #     replace_existing=True,
    #     max_instances=1,
    #     coalesce=True,
    # )

    # Раз в день в 10:00 МСК — автоплатежи
    _scheduler.add_job(
        process_auto_payments_job,
        trigger="cron",
        hour=10,
        minute=0,
        id="auto_payments",
        replace_existing=True,
        max_instances=1,
        coalesce=True,
        # По умолчанию APScheduler выполняет задачу, только если опоздал не
        # больше чем на секунду: занятый в 10:00 цикл событий — и
        # автосписания за сутки молча не случались. Час запаса. От
        # перезапуска процесса это не спасает (задачи в памяти) — см. догон ниже.
        misfire_grace_time=3600,
    )

    # Задачи живут в памяти: перезапуск (деплой) после 10:00 МСК назначает
    # следующий запуск на завтра, и если сегодняшний 10:00 пришёлся на
    # простой, у кого сегодня последний льготный день, последней попытки не
    # было бы. Догоняем разово при любом старте после 10:00 с окном отбора от
    # сегодняшних 10:00. Если прогон в 10:00 был, повтор ничего не спишет:
    # одна попытка в день (get_expiring_subscriptions), постоянный ключ
    # идемпотентности и замок пользователя.
    now_msk = datetime.now(MOSCOW_TZ)
    if now_msk.hour >= 10:
        today_10_utc = _today_10_msk_utc()
        _scheduler.add_job(
            process_auto_payments_job,
            trigger="date",
            run_date=now_msk + timedelta(seconds=30),
            kwargs={"as_of": today_10_utc},
            id="auto_payments_catchup",
            replace_existing=True,
            # По умолчанию допуск — секунда: занятый цикл событий при старте
            # и догон молча пропал бы.
            misfire_grace_time=3600,
        )
        logger.info("💳 Старт после 10:00 МСК — догон автоплатежей через 30 с")

    # Раз в час (в :15) — выдача скидок по включённым автоправилам
    _scheduler.add_job(
        auto_discounts_job,
        trigger="cron",
        minute=15,
        id="auto_discounts",
        replace_existing=True,
        max_instances=1,
        coalesce=True,
    )

    _scheduler.start()
    logger.info(
        "✅ Scheduler запущен: auto_payments в 10:00 МСК, "
        "auto_discounts ежечасно (watering_reminders отключён, локальные пуши)"
    )


def stop_scheduler():
    """Остановить планировщик. Вызывается из api/main.py lifespan shutdown."""
    global _scheduler
    if _scheduler is not None:
        _scheduler.shutdown(wait=False)
        _scheduler = None
        logger.info("🛑 Scheduler остановлен")
