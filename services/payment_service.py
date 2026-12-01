"""
Сервис платежей (API-версия, in-app через YooKassa Mobile SDK)
"""

import asyncio
import logging
import uuid
import aiohttp
import asyncpg
from datetime import datetime, timezone
from typing import Dict, Optional
from base64 import b64encode

from config import YOOKASSA_SHOP_ID, YOOKASSA_SECRET_KEY, PRO_PRICE, MOSCOW_TZ
from services.analytics_recorder import (
    record_yookassa_webhook,
    mark_webhook_processed,
    record_subscription_event,
)

logger = logging.getLogger(__name__)

YOOKASSA_API_URL = "https://api.yookassa.ru/v3"

# Паузы между повторами создания автосписания (секунды). Тесты ставят нули.
_RECURRING_RETRY_DELAYS = (3, 10)

# Замок на пользователя: проверка «можно ли платить» и создание платежа идут
# под ним и в задаче автосписаний, и в ручной оплате. Иначе в 10:00 человек и
# задача могли бы одновременно не увидеть платёж друг друга и списать дважды.
# asyncio.Lock достаточно: сервер — один процесс uvicorn (Dockerfile), задача
# живёт в нём же. Станет процессов больше — нужен pg_advisory_lock.
_payment_locks: Dict[int, asyncio.Lock] = {}


def user_payment_lock(user_id: int) -> asyncio.Lock:
    return _payment_locks.setdefault(user_id, asyncio.Lock())


# Флаг, что колонка payments.subscription_granted уже гарантированно создана
# в текущем процессе. Чтобы не гонять ALTER TABLE на каждый запрос статуса.
_granted_column_ensured = False


def _get_auth_header() -> str:
    credentials = f"{YOOKASSA_SHOP_ID}:{YOOKASSA_SECRET_KEY}"
    encoded = b64encode(credentials.encode()).decode()
    return f"Basic {encoded}"


def _get_headers(idempotency_key: str = None) -> dict:
    headers = {
        "Content-Type": "application/json",
        "Authorization": _get_auth_header(),
    }
    if idempotency_key:
        headers["Idempotence-Key"] = idempotency_key
    return headers


async def _ensure_subscription_granted_column():
    """
    Миграция: колонка-флаг payments.subscription_granted.
    Защищает от двойной выдачи подписки за один платёж (webhook + поллинг).
    Выполняется один раз за жизнь процесса (IF NOT EXISTS — безопасно).
    """
    global _granted_column_ensured
    if _granted_column_ensured:
        return
    try:
        from database import get_db
        db = await get_db()
        async with db.pool.acquire() as conn:
            await conn.execute(
                "ALTER TABLE payments ADD COLUMN IF NOT EXISTS "
                "subscription_granted BOOLEAN DEFAULT FALSE"
            )
        _granted_column_ensured = True
    except Exception as e:
        logger.error(f"❌ Не удалось создать колонку subscription_granted: {e}", exc_info=True)


async def _try_claim_payment(payment_id: str) -> bool:
    """
    Атомарно "занять" платёж для выдачи подписки.

    Возвращает True, если этот вызов первым перевёл subscription_granted в TRUE
    (значит можно выдавать подписку). Возвращает False, если флаг уже был занят
    (значит подписку за этот платёж уже выдал кто-то другой - webhook или
    предыдущий поллинг). Атомарность гарантирует БД: UPDATE ... WHERE
    subscription_granted = FALSE отработает ровно у одного конкурента.
    """
    await _ensure_subscription_granted_column()
    try:
        from database import get_db
        db = await get_db()
        async with db.pool.acquire() as conn:
            claimed = await conn.fetchval(
                """
                UPDATE payments
                SET subscription_granted = TRUE, updated_at = CURRENT_TIMESTAMP
                WHERE payment_id = $1 AND subscription_granted = FALSE
                RETURNING payment_id
                """,
                payment_id,
            )
        return claimed is not None
    except Exception as e:
        logger.error(f"❌ Ошибка claim платежа {payment_id}: {e}", exc_info=True)
        return False


async def _release_claim(payment_id: str):
    """
    Откатить захват флага (если после claim не удалось довести выдачу подписки,
    например не получили данные платежа). Чтобы webhook/следующий поллинг
    смогли попробовать снова.
    """
    try:
        from database import get_db
        db = await get_db()
        async with db.pool.acquire() as conn:
            await conn.execute(
                """
                UPDATE payments
                SET subscription_granted = FALSE, updated_at = CURRENT_TIMESTAMP
                WHERE payment_id = $1
                """,
                payment_id,
            )
    except Exception as e:
        logger.error(f"❌ Ошибка release claim {payment_id}: {e}", exc_info=True)


# Причины отказа ЮKassa, после которых повторять автосписание бессмысленно или
# нельзя: разрешение отозвано (повтор запрещён п. 4.2 ст. 16.1 ЗоЗПП), карта
# истекла или заблокирована. Остальные — например insufficient_funds,
# issuer_unavailable, general_decline — временные: повторим в льготные дни.
# Список причин: yookassa.ru/developers/payment-acceptance/after-the-payment/declined-payments
FINAL_DECLINE_REASONS = {
    "permission_revoked",
    "card_expired",
    "invalid_card_number",
    "invalid_csc",
    "payment_method_restricted",
    "fraud_suspected",
    "country_forbidden",
    "identification_required",
}


async def _handle_recurring_decline(user_id: int, payment_obj: Dict) -> None:
    """Окончательный отказ по автосписанию — стереть способ оплаты, чтобы
    льготные дни не пытались списать снова."""
    reason = (payment_obj.get("cancellation_details") or {}).get("reason")
    if reason not in FINAL_DECLINE_REASONS:
        return
    method_id = (payment_obj.get("payment_method") or {}).get("id")
    from services.subscription_service import clear_auto_pay_method
    await clear_auto_pay_method(user_id, method_id)


async def _fetch_payment_from_yookassa(payment_id: str) -> Optional[Dict]:
    """Запросить актуальный объект платежа у YooKassa."""
    if not YOOKASSA_SHOP_ID or not YOOKASSA_SECRET_KEY:
        return None
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(
                f"{YOOKASSA_API_URL}/payments/{payment_id}",
                headers=_get_headers(),
                timeout=aiohttp.ClientTimeout(total=15),
            ) as resp:
                if resp.status == 200:
                    return await resp.json()
    except Exception as e:
        logger.error(f"❌ Не удалось получить платёж {payment_id} из YooKassa: {e}")
    return None


async def _upsert_payment_from_yookassa(data: Dict) -> None:
    """
    Записать в payments статус платежа по данным, перезапрошенным у ЮKassa.
    Строки нет — создать: ответ на создание платежа мог потеряться (таймаут,
    сбой), а деньги ушли. Без строки вебхук не выдал бы подписку (claim не
    нашёл бы платёж), а в следующий льготный день задача списала бы снова.
    """
    payment_id = data.get("id")
    meta = data.get("metadata") or {}
    try:
        user_id = int(meta.get("user_id"))
    except (TypeError, ValueError):
        return
    try:
        amount = int(float((data.get("amount") or {}).get("value")))
    except (TypeError, ValueError):
        amount = int(meta.get("amount") or 0)
    is_recurring = meta.get("type") == "recurring"

    # Время создания — из ЮKassa (naive UTC, как в БД), а не момент обработки
    # вебхука: иначе отказ, обработанный после полуночи по МСК, засчитался бы
    # попыткой следующего дня и съел её (одна попытка в день).
    created_at = None
    try:
        created_at = (
            datetime.fromisoformat(str(data.get("created_at")).replace("Z", "+00:00"))
            .astimezone(timezone.utc)
            .replace(tzinfo=None)
        )
    except (TypeError, ValueError):
        pass

    from database import get_db
    db = await get_db()
    async with db.pool.acquire() as conn:
        try:
            await conn.execute(
                """
                INSERT INTO payments (payment_id, user_id, amount, currency, status, description, is_recurring, plan_id, created_at)
                VALUES ($1, $2, $3, 'RUB', $4, $5, $6, $7, COALESCE($8::timestamp, LOCALTIMESTAMP))
                ON CONFLICT (payment_id) DO UPDATE
                SET status = EXCLUDED.status, updated_at = CURRENT_TIMESTAMP
                """,
                payment_id, user_id, amount, data.get("status"), data.get("description"),
                is_recurring, meta.get("plan_id") or None, created_at,
            )
        except asyncpg.ForeignKeyViolationError:
            # Аккаунт удалён — писать некуда. Без этого вебхук отвечал бы 400,
            # и ЮKassa повторяла бы его сутки.
            logger.warning(f"⚠️ Платёж {payment_id}: пользователя {user_id} уже нет")
            return
        if is_recurring:
            # Настоящий платёж нашёлся — заготовка «исход неизвестен» той же
            # попытки (create_recurring_payment пишет её минуты спустя) больше
            # не нужна. Чужие попытки не трогаем: поздний повтор вчерашнего
            # вебхука не должен снять блок с сегодняшней.
            await conn.execute(
                """
                UPDATE payments SET status = 'resolved', updated_at = CURRENT_TIMESTAMP
                WHERE user_id = $1 AND status = 'unknown'
                  AND created_at BETWEEN COALESCE($2::timestamp, LOCALTIMESTAMP) - INTERVAL '1 minute'
                                     AND COALESCE($2::timestamp, LOCALTIMESTAMP) + INTERVAL '15 minutes'
                """,
                user_id, created_at,
            )


async def _auto_pay_disabled_since(user_id: int, created_iso: Optional[str]) -> bool:
    """Отключал ли человек автопродление после создания платежа (по событиям
    cancel_auto_payment). Время платежа неизвестно — смотрим последние 3 дня."""
    since = None
    try:
        since = (
            datetime.fromisoformat(str(created_iso).replace("Z", "+00:00"))
            .astimezone(timezone.utc)
            .replace(tzinfo=None)
        )
    except (TypeError, ValueError):
        pass
    from database import get_db
    db = await get_db()
    async with db.pool.acquire() as conn:
        found = await conn.fetchval(
            """
            SELECT 1 FROM subscription_events
            WHERE user_id = $1
              AND event_type = 'auto_pay_disabled'
              AND created_at >= COALESCE($2::timestamp, LOCALTIMESTAMP - INTERVAL '3 days')
                                - INTERVAL '1 minute'
            LIMIT 1
            """,
            user_id, since,
        )
    return bool(found)


async def _maybe_grant_subscription(
    payment_id: str,
    user_id: int,
    yookassa_data: Optional[Dict] = None,
    source: str = "polling_fallback",
):
    """
    Фоллбэк-выдача подписки при поллинге, если платёж succeeded, но подписка
    ещё не выдана (например, webhook не дошёл).

    Защита от дублей: сначала атомарно занимаем флаг. Если заняли - выдаём,
    если нет - значит webhook (или другой поллинг) уже выдал, выходим.

    metadata (days/amount/plan_id) и payment_method берём из объекта платежа
    YooKassa - так же, как это делает webhook из своего payload.
    """
    claimed = await _try_claim_payment(payment_id)
    if not claimed:
        # Подписку за этот платёж уже выдали (webhook успел) - не дублируем.
        return

    # Данные платежа нужны для activate_pro. Если не передали - запросим.
    if yookassa_data is None:
        yookassa_data = await _fetch_payment_from_yookassa(payment_id)

    if not yookassa_data:
        # Не смогли получить данные - откатываем захват, чтобы webhook/следующий
        # поллинг попробовали снова. Иначе подписка потеряется навсегда.
        await _release_claim(payment_id)
        logger.warning(
            f"⚠️ Фоллбэк: не удалось получить данные платежа {payment_id}, claim откатан"
        )
        return

    # Выдаём только по успешному платежу этого же человека — по данным
    # ЮKassa. Раньше статус succeeded в payments мог записать поддельный
    # вебхук, и поллинг /payments/status выдавал по нему Premium.
    meta_user = (yookassa_data.get("metadata") or {}).get("user_id")
    if yookassa_data.get("status") != "succeeded" or str(meta_user) != str(user_id):
        await _release_claim(payment_id)
        if str(meta_user) == str(user_id):
            # Исправить статус в payments на настоящий: старые записи
            # поддельных вебхуков иначе так и висели бы «succeeded».
            await _upsert_payment_from_yookassa(yookassa_data)
        logger.warning(
            f"⛔ Выдача по платежу {payment_id} отклонена: статус в ЮKassa "
            f"{yookassa_data.get('status')}, user_id {meta_user} (ждали {user_id})"
        )
        return

    metadata = yookassa_data.get("metadata", {}) or {}
    days = int(metadata.get("days", 30))
    amount = int(metadata.get("amount", PRO_PRICE))
    plan_id = metadata.get("plan_id") or None
    plan_label = metadata.get("plan_label", f"{days} дней")

    payment_method = yookassa_data.get("payment_method", {}) or {}
    payment_method_id = payment_method.get("id") if payment_method.get("saved") else None
    if (
        metadata.get("type") == "recurring"
        and payment_method_id
        and await _auto_pay_disabled_since(user_id, yookassa_data.get("created_at"))
    ):
        # Человек отключил автопродление, пока платёж был в пути: COALESCE в
        # activate_pro вернул бы карту, и через месяц списание прошло бы без
        # согласия. Без отказа карту возвращаем — её мог стереть переход на
        # free после льготных дней, пока шёл последний платёж.
        payment_method_id = None

    # Сохраняем payment_method_id (для будущих автоплатежей), как делает webhook.
    if payment_method_id:
        try:
            from database import get_db
            db = await get_db()
            async with db.pool.acquire() as conn:
                await conn.execute(
                    "UPDATE payments SET payment_method_id = $1, updated_at = CURRENT_TIMESTAMP "
                    "WHERE payment_id = $2",
                    payment_method_id, payment_id,
                )
        except Exception as e:
            logger.error(f"❌ Не удалось сохранить payment_method_id (фоллбэк): {e}")

    from services.subscription_service import activate_pro
    try:
        expires_at = await activate_pro(
            user_id,
            days=days,
            amount=amount,
            payment_method_id=payment_method_id,
            plan_id=plan_id,
            payment_id=payment_id,
            source=source,
        )
    except Exception:
        # Деньги получены, Premium не выдан — снимаем claim, иначе платёж
        # навсегда остался бы «выданным». Повторит вебхук или поллинг.
        await _release_claim(payment_id)
        raise

    logger.info(
        f"✅ Подписка активирована ({source}): user_id={user_id}, "
        f"plan_id={plan_id}, план={plan_label}, expires={expires_at}"
    )

    await _notify_user_payment_success(user_id, expires_at, plan_label)


async def create_payment(
    user_id: int,
    payment_token: str,
    amount: int = None,
    days: int = 30,
    plan_label: str = "1 месяц",
    plan_id: str = None,
    save_method: bool = True,
) -> Optional[Dict]:
    """
    Создать платёж в YooKassa из payment_token, полученного на клиенте через SDK.
    """
    if not YOOKASSA_SHOP_ID or not YOOKASSA_SECRET_KEY:
        logger.error("❌ YooKassa не настроена")
        return None

    if not payment_token:
        logger.error("❌ Не передан payment_token")
        return None

    if amount is None:
        amount = PRO_PRICE

    idempotency_key = str(uuid.uuid4())
    description = f"Bloom AI подписка - {plan_label} (пользователь {user_id})"

    payload = {
        "amount": {"value": f"{amount}.00", "currency": "RUB"},
        "capture": True,
        "payment_token": payment_token,
        "description": description,
        "metadata": {
            "user_id": str(user_id),
            "type": "subscription",
            "days": str(days),
            "amount": str(amount),
            "plan_label": plan_label,
            "plan_id": plan_id or "",
        },
        "save_payment_method": save_method,
    }

    try:
        async with aiohttp.ClientSession() as session:
            async with session.post(
                f"{YOOKASSA_API_URL}/payments",
                headers=_get_headers(idempotency_key),
                json=payload,
                timeout=aiohttp.ClientTimeout(total=30),
            ) as resp:
                data = await resp.json()

                if resp.status == 200:
                    logger.info(
                        f"✅ Платёж создан: {data['id']} "
                        f"user_id={user_id}, plan_id={plan_id}, {plan_label}, {amount}₽, "
                        f"status={data.get('status')}"
                    )

                    from database import get_db
                    db = await get_db()
                    async with db.pool.acquire() as conn:
                        await conn.execute(
                            """
                            INSERT INTO payments (payment_id, user_id, amount, currency, status, description, plan_id, created_at)
                            VALUES ($1, $2, $3, 'RUB', $4, $5, $6, CURRENT_TIMESTAMP)
                            ON CONFLICT (payment_id) DO NOTHING
                            """,
                            data["id"], user_id, amount, data["status"], description, plan_id,
                        )

                    # Если YooKassa требует подтверждение (3DS), вернём confirmation_url.
                    # SDK на клиенте сам откроет его в WebView.
                    confirmation = data.get("confirmation") or {}
                    confirmation_url = confirmation.get("confirmation_url")

                    return {
                        "payment_id": data["id"],
                        "status": data["status"],
                        "confirmation_url": confirmation_url,
                    }
                else:
                    logger.error(f"❌ Ошибка создания платежа: {resp.status} {data}")
                    return None

    except Exception as e:
        logger.error(f"❌ Ошибка запроса к YooKassa: {e}", exc_info=True)
        return None


async def get_payment_status(
    payment_id: str,
    owner_id: Optional[int] = None,
    grant_source: str = "polling_fallback",
) -> Optional[Dict]:
    """
    Получить актуальный статус платежа.
    Сначала смотрим в БД, если статус не финальный - запрашиваем YooKassa.

    Фоллбэк: если платёж succeeded, но подписка ещё не выдана (webhook не дошёл),
    выдаём подписку прямо здесь - с защитой от двойной выдачи через claim-флаг.
    """
    from database import get_db
    db = await get_db()

    async with db.pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT payment_id, user_id, amount, status, plan_id FROM payments WHERE payment_id = $1",
            payment_id,
        )

    if not row:
        return None

    # owner_id — кто спрашивает. Чужой платёж — как будто его нет: по
    # /payments/status нельзя узнавать чужие суммы и запускать выдачу.
    if owner_id is not None and row["user_id"] != owner_id:
        return None

    status = row["status"]

    # canceled - финальный статус, ничего не выдаём.
    if status == "canceled":
        return {
            "payment_id": row["payment_id"],
            "status": status,
            "amount": row["amount"],
            "plan_id": row["plan_id"],
        }

    # succeeded в базе: статус уже финальный, но могла не выполниться выдача
    # подписки (например, webhook записал статус, а activate_pro упал). Пробуем
    # выдать через фоллбэк - claim не даст задвоить, если подписка уже выдана.
    if status == "succeeded":
        await _maybe_grant_subscription(payment_id, row["user_id"], source=grant_source)
        return {
            "payment_id": row["payment_id"],
            "status": status,
            "amount": row["amount"],
            "plan_id": row["plan_id"],
        }

    # Статус не финальный - спросим YooKassa
    if not YOOKASSA_SHOP_ID or not YOOKASSA_SECRET_KEY:
        return {
            "payment_id": row["payment_id"],
            "status": status,
            "amount": row["amount"],
            "plan_id": row["plan_id"],
        }

    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(
                f"{YOOKASSA_API_URL}/payments/{payment_id}",
                headers=_get_headers(),
                timeout=aiohttp.ClientTimeout(total=15),
            ) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    fresh_status = data.get("status", status)
                    if fresh_status != status:
                        async with db.pool.acquire() as conn:
                            await conn.execute(
                                "UPDATE payments SET status = $1, updated_at = CURRENT_TIMESTAMP WHERE payment_id = $2",
                                fresh_status, payment_id,
                            )

                    # Фоллбэк: платёж только что стал succeeded - выдаём подписку,
                    # если её ещё не выдал webhook. Данные платежа уже есть в data.
                    if fresh_status == "succeeded":
                        await _maybe_grant_subscription(
                            payment_id, row["user_id"], yookassa_data=data,
                            source=grant_source,
                        )

                    return {
                        "payment_id": payment_id,
                        "status": fresh_status,
                        "amount": row["amount"],
                        "plan_id": row["plan_id"],
                    }
    except Exception as e:
        logger.error(f"❌ Не удалось получить статус платежа {payment_id}: {e}")

    return {
        "payment_id": row["payment_id"],
        "status": status,
        "amount": row["amount"],
        "plan_id": row["plan_id"],
    }


async def create_recurring_payment(
    user_id: int,
    payment_method_id: str,
    amount: int = None,
    days: int = 30,
    plan_id: str = None,
    idempotency_key: Optional[str] = None,
) -> Optional[Dict]:
    """
    Создать рекуррентный платёж по сохранённому методу.

    idempotency_key — постоянный для одной попытки (пользователь, срок, день):
    если задача в тот же день запустится повторно, ЮKassa вернёт уже
    созданный платёж, а не спишет второй раз.
    """
    if not YOOKASSA_SHOP_ID or not YOOKASSA_SECRET_KEY:
        return None

    if amount is None:
        amount = PRO_PRICE

    idempotency_key = idempotency_key or str(uuid.uuid4())

    payload = {
        "amount": {"value": f"{amount}.00", "currency": "RUB"},
        "capture": True,
        "payment_method_id": payment_method_id,
        "description": f"Bloom AI - автопродление {days}д (пользователь {user_id})",
        "metadata": {
            "user_id": str(user_id),
            "type": "recurring",
            "days": str(days),
            "amount": str(amount),
            "plan_id": plan_id or "",
        },
    }

    # Ответ ЮKassa может потеряться (таймаут, обрыв, 500), а платёж при этом
    # пройти. Повторяем с ТЕМ ЖЕ ключом: ЮKassa вернёт уже созданный платёж,
    # а не создаст второй (ключ живёт 24 часа). 202 — «ещё обрабатываем».
    # 4xx — запрос неверный, повтор не поможет.
    data: Optional[Dict] = None
    http_status: Optional[int] = None
    error: Optional[str] = None
    # Мог ли хоть один запрос дойти до ЮKassa. Не удалось даже соединиться
    # (DNS, отказ, TLS) — платежа точно нет, исход известен.
    maybe_sent = False
    for attempt in range(len(_RECURRING_RETRY_DELAYS) + 1):
        if attempt:
            await asyncio.sleep(_RECURRING_RETRY_DELAYS[attempt - 1])
        data, http_status, error = None, None, None
        try:
            async with aiohttp.ClientSession() as session:
                async with session.post(
                    f"{YOOKASSA_API_URL}/payments",
                    headers=_get_headers(idempotency_key),
                    json=payload,
                    timeout=aiohttp.ClientTimeout(total=30),
                ) as resp:
                    http_status = resp.status
                    maybe_sent = True
                    try:
                        data = await resp.json(content_type=None)
                    except Exception:
                        data = None
        except Exception as e:
            if not isinstance(e, aiohttp.ClientConnectorError):
                maybe_sent = True
            try:
                error = str(e) or type(e).__name__
            except Exception:
                error = type(e).__name__
            logger.warning(
                f"⚠️ Рекуррентный платёж user_id={user_id}, попытка {attempt + 1}: {error}"
            )
            continue
        if http_status == 200 and isinstance(data, dict) and data.get("id"):
            break
        if http_status in (202, 429) or http_status >= 500:
            logger.warning(
                f"⚠️ Рекуррентный платёж user_id={user_id}, попытка {attempt + 1}: "
                f"HTTP {http_status}"
            )
            continue
        break

    if http_status == 200 and isinstance(data, dict) and data.get("id"):
        logger.info(
            f"✅ Рекуррентный платёж: {data['id']} user_id={user_id}, plan_id={plan_id}, {amount}₽/{days}д"
        )
        try:
            from database import get_db
            db = await get_db()
            async with db.pool.acquire() as conn:
                # ON CONFLICT: при повторе с тем же ключом ЮKassa вернёт
                # уже созданный платёж — вторую строку не пишем.
                await conn.execute(
                    """
                    INSERT INTO payments (payment_id, user_id, amount, currency, status, description, is_recurring, plan_id, created_at)
                    VALUES ($1, $2, $3, 'RUB', $4, $5, TRUE, $6, CURRENT_TIMESTAMP)
                    ON CONFLICT (payment_id) DO NOTHING
                    """,
                    data["id"], user_id, amount, data["status"], payload["description"], plan_id,
                )
        except Exception as e:
            # Платёж в ЮKassa уже создан: строку допишет вебхук
            # (_upsert_payment_from_yookassa), считать это отказом нельзя.
            logger.error(
                f"❌ Не удалось записать рекуррентный платёж {data['id']}: {e}", exc_info=True
            )

        # Банк может отказать сразу, ещё до вебхука.
        if data.get("status") == "canceled":
            await _handle_recurring_decline(user_id, data)

        return {"payment_id": data["id"], "status": data["status"]}

    # Исход неизвестен (сеть, 5xx, 202): платёж мог пройти — тогда его
    # доставит вебхук. Отметка нужна, чтобы отличать такие случаи в аналитике.
    outcome_unknown = maybe_sent and (
        error is not None or http_status in (202, 429) or (http_status or 0) >= 500
    )
    # Строка-попытка: «одна попытка в день» (get_expiring_subscriptions) её
    # видит, и догон после дневного деплоя не повторит ту же попытку.
    # 'unknown' — исход неизвестен: пока заготовка свежая, ручная оплата
    # получит 409 (get_renewal_state), а вебхук по настоящему платежу её
    # закроет. Не пишем, если вебхук успел записать платёж раньше нас.
    # 'failed' — ЮKassa ответила отказом (4xx): платежа нет.
    # Не дошли до ЮKassa вовсе — строки нет: догон может попробовать снова.
    attempt_status = "unknown" if outcome_unknown else ("failed" if http_status else None)
    if attempt_status:
        try:
            from database import get_db
            db = await get_db()
            async with db.pool.acquire() as conn:
                await conn.execute(
                    """
                    INSERT INTO payments (payment_id, user_id, amount, currency, status, description, is_recurring, plan_id, created_at)
                    SELECT $1, $2, $3, 'RUB', $6, $4, TRUE, $5, LOCALTIMESTAMP
                    WHERE NOT EXISTS (
                        SELECT 1 FROM payments
                        WHERE user_id = $2
                          AND is_recurring
                          AND status NOT IN ('unknown', 'resolved', 'failed')
                          AND created_at >= LOCALTIMESTAMP - INTERVAL '10 minutes'
                    )
                    ON CONFLICT (payment_id) DO NOTHING
                    """,
                    f"{attempt_status}:{idempotency_key}", user_id, amount,
                    payload["description"], plan_id, attempt_status,
                )
        except Exception as e:
            logger.error(f"❌ Не удалось записать попытку платежа: {e}", exc_info=True)
    logger.error(
        f"❌ Рекуррентный платёж не создан: user_id={user_id}, HTTP {http_status}, "
        f"{error or data}"
    )
    await record_subscription_event(
        user_id=user_id,
        event_type="payment_failed",
        new_plan_id=plan_id,
        amount_rub=amount,
        source="recurring_create_exception" if error else "recurring_create_error",
        metadata={
            "http_status": http_status,
            "yookassa_response": data,
            "error": error,
            "outcome_unknown": outcome_unknown,
            "days": days,
        },
    )
    if outcome_unknown:
        return {"payment_id": f"unknown:{idempotency_key}", "status": "unknown"}
    return None


async def handle_payment_webhook(payload: dict) -> bool:
    """
    Обработка webhook от YooKassa.

    БЕЗОПАСНОСТЬ: эндпоинт открыт и подпись не проверяет, поэтому телу запроса
    не доверяем ни в чём, что меняет данные. Статус платежа, выдачу Premium и
    стирание карты берём только из платежа, перезапрошенного у ЮKassa.
    """
    webhook_id = await record_yookassa_webhook(payload)

    try:
        event_type = payload.get("event")
        payment_data = payload.get("object", {}) or {}
        if event_type == "refund.succeeded":
            return await _handle_refund_webhook(webhook_id, payment_data)
        payment_id = payment_data.get("id")
        metadata = payment_data.get("metadata", {}) or {}
        user_id = metadata.get("user_id")

        if not payment_id or not user_id:
            logger.warning(f"⚠️ Webhook без payment_id или user_id")
            await mark_webhook_processed(webhook_id, error="missing payment_id or user_id")
            return False

        user_id = int(user_id)
        days = int(metadata.get("days", 30))
        amount = int(metadata.get("amount", PRO_PRICE))
        plan_id = metadata.get("plan_id") or None

        logger.info(
            f"💳 Webhook: event={event_type}, payment_id={payment_id}, "
            f"user_id={user_id}, plan_id={plan_id}, {amount}₽/{days}д"
        )

        if event_type in ("payment.succeeded", "payment.canceled"):
            expected = "succeeded" if event_type == "payment.succeeded" else "canceled"
            verified = await _fetch_payment_from_yookassa(payment_id)
            verified_meta = (verified or {}).get("metadata") or {}
            if (
                not verified
                or verified.get("status") != expected
                or verified.get("id") != payment_id
                or str(verified_meta.get("user_id")) != str(user_id)
            ):
                real_status = verified.get("status") if verified else "нет данных"
                logger.warning(
                    f"⛔ Webhook {event_type} {payment_id}: не подтверждён ЮKassa "
                    f"(статус: {real_status}) — пропущен"
                )
                await mark_webhook_processed(
                    webhook_id, error="payment not verified with yookassa"
                )
                # 400: если ЮKassa была недоступна, настоящий вебхук придёт снова.
                return False

            # Статус — из ЮKassa. Строки нет (ответ на создание потерялся) —
            # создаём, иначе выдача ниже не нашла бы платёж.
            await _upsert_payment_from_yookassa(verified)
            # Для аналитики — тоже из ЮKassa, а не из тела запроса.
            days = int(verified_meta.get("days") or days)
            amount = int(verified_meta.get("amount") or amount)
            plan_id = verified_meta.get("plan_id") or plan_id

            if expected == "succeeded":
                # Единый безопасный путь выдачи (claim от дублей + активация по
                # данным YooKassa), тот же, что и фоллбэк-поллинг.
                await _maybe_grant_subscription(
                    payment_id,
                    user_id,
                    yookassa_data=verified,
                    source="yookassa_webhook",
                )
            else:
                reason = (verified.get("cancellation_details") or {}).get("reason", "unknown")
                logger.warning(f"❌ Платёж отменён: user_id={user_id}, reason={reason}")
                if verified_meta.get("type") == "recurring":
                    await record_subscription_event(
                        user_id=user_id,
                        event_type="payment_failed",
                        new_plan_id=plan_id,
                        amount_rub=amount,
                        payment_id=payment_id,
                        source="yookassa_webhook_recurring_canceled",
                        metadata={"cancellation_reason": reason, "days": days},
                    )
                    await _handle_recurring_decline(user_id, verified)
                    await _notify_user_payment_failed(user_id, reason)

            await mark_webhook_processed(webhook_id)
            return True

        await mark_webhook_processed(webhook_id)
        return True

    except Exception as e:
        logger.error(f"❌ Ошибка webhook: {e}", exc_info=True)
        await mark_webhook_processed(webhook_id, error=str(e))
        return False


async def _handle_refund_webhook(webhook_id, refund_data: Dict) -> bool:
    """
    refund.succeeded. В объекте возврата нет metadata с user_id — раньше такой
    вебхук всегда получал 400, и ЮKassa повторяла его сутки. Возврат
    перезапрашиваем у ЮKassa (тело не проверено), человека находим по платежу.
    """
    refund_id = refund_data.get("id")
    verified = None
    if refund_id and YOOKASSA_SHOP_ID and YOOKASSA_SECRET_KEY:
        try:
            async with aiohttp.ClientSession() as session:
                async with session.get(
                    f"{YOOKASSA_API_URL}/refunds/{refund_id}",
                    headers=_get_headers(),
                    timeout=aiohttp.ClientTimeout(total=15),
                ) as resp:
                    if resp.status == 200:
                        verified = await resp.json(content_type=None)
        except Exception as e:
            logger.error(f"❌ Не удалось получить возврат {refund_id} из YooKassa: {e}")
    if not verified or verified.get("status") != "succeeded":
        await mark_webhook_processed(webhook_id, error="refund not verified with yookassa")
        return False

    payment_id = verified.get("payment_id")
    from database import get_db
    db = await get_db()
    async with db.pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT user_id, plan_id FROM payments WHERE payment_id = $1", payment_id
        )
    if not row:
        logger.warning(f"⚠️ Возврат {refund_id}: платёж {payment_id} не найден")
        await mark_webhook_processed(webhook_id, error="refund for unknown payment")
        return True

    try:
        refund_amount_rub = int(float((verified.get("amount") or {}).get("value")))
    except (TypeError, ValueError):
        refund_amount_rub = None
    await record_subscription_event(
        user_id=row["user_id"],
        event_type="refunded",
        new_plan_id=row["plan_id"],
        amount_rub=refund_amount_rub,
        payment_id=payment_id,
        source="yookassa_webhook_refund",
        metadata={"refund_id": refund_id},
    )
    logger.info(
        f"💸 Возврат: user_id={row['user_id']}, payment_id={payment_id}, amount={refund_amount_rub}"
    )

    # Полный возврат: деньги человеку вернули — дальше по карте этого платежа
    # не списываем, иначе через месяц задача снова взяла бы с него деньги.
    # Premium не снимаем: это решение админа (revoke).
    payment = await _fetch_payment_from_yookassa(payment_id)
    if payment:
        try:
            refunded = float((payment.get("refunded_amount") or {}).get("value") or 0)
            total = float((payment.get("amount") or {}).get("value") or 0)
        except (TypeError, ValueError):
            refunded, total = 0.0, 0.0
        method_id = (payment.get("payment_method") or {}).get("id")
        if total and refunded >= total and method_id:
            from services.subscription_service import clear_auto_pay_method
            await clear_auto_pay_method(row["user_id"], method_id)

    await mark_webhook_processed(webhook_id)
    return True


async def process_auto_payments(as_of: Optional[datetime] = None):
    """
    Обработка автоплатежей - вызывается scheduler'ом.

    as_of — момент, от которого считать окно отбора (naive UTC). Догон после
    перезапуска передаёт сегодняшние 10:00 МСК: отбор тот же, что был бы в
    10:00, и никого не спишут раньше дня, названного в пуше «Скоро продлим».
    """
    from services.subscription_service import get_expiring_subscriptions

    expiring = await get_expiring_subscriptions(days_before=1, as_of=as_of)
    if not expiring:
        logger.info("💳 Нет подписок для автопродления")
        return

    logger.info(f"💳 Найдено {len(expiring)} подписок для автопродления")

    for listed in expiring:
        user_id = listed["user_id"]
        async with user_payment_lock(user_id):
            # Список снят в начале прогона. Пока задача шла по нему, человек
            # мог оплатить сам или отключить автопродление — перепроверяем
            # под тем же замком, что и ручная оплата.
            fresh = await get_expiring_subscriptions(
                days_before=1, user_id=user_id, as_of=as_of
            )
            if not fresh:
                logger.info(f"💳 Автоплатёж пропущен: user_id={user_id} — уже оплачено или отключено")
                continue
            sub = fresh[0]
            method_id = sub["auto_pay_method_id"]
            if not method_id:
                continue

            # Ключ одной попытки: пользователь + срок + день по МСК. Повторный
            # запуск задачи в тот же день не создаст второй платёж.
            expires_at = sub["expires_at"]
            attempt_day = datetime.now(MOSCOW_TZ).strftime("%Y%m%d")
            idempotency_key = (
                f"renew-{user_id}-{expires_at:%Y%m%d%H%M%S}-{attempt_day}"
            )
            result = await create_recurring_payment(
                user_id, method_id,
                amount=sub.get("plan_amount", PRO_PRICE),
                days=sub.get("plan_days", 30),
                plan_id=sub.get("plan_id"),
                idempotency_key=idempotency_key,
            )

            if result and result["status"] == "unknown":
                # Платёж мог пройти: «не удалось, оплатите вручную» здесь
                # подтолкнуло бы ко второй оплате. Исход принесёт вебхук.
                logger.warning(f"⚠️ Автоплатёж: исход неизвестен, user_id={user_id}")
            elif result:
                logger.info(f"✅ Автоплатёж: user_id={user_id}: {result['payment_id']}")
            else:
                logger.error(f"❌ Автоплатёж не создан: user_id={user_id}")
                await _notify_user_payment_failed(user_id, "auto_payment_creation_failed")


async def get_renewal_state(user_id: int) -> str:
    """
    Идёт ли продление — для ручной оплаты в льготные дни:
    'renewed' — автосписание уже прошло (подписку выдаст этот вызов или уже
    выдали); 'in_progress' — платёж проводится или его статус не узнать;
    'checking' — ответ ЮKassa на автосписание потерялся меньше 6 часов назад
    (заготовка 'unknown'), ждём вебхук; 'none' — можно платить.

    Смотрим все рекуррентные платежи текущего срока (с «срок − 2 дня», как
    отбор задачи), а не последние минуты: вебхук может задержаться на часы, и
    ручная оплата поверх прошедшего автосписания взяла бы деньги дважды.
    Незавершённые статусы перепроверяем у ЮKassa: get_payment_status сам
    выдаст подписку, если платёж прошёл.
    """
    from database import get_db
    db = await get_db()
    async with db.pool.acquire() as conn:
        rows = await conn.fetch(
            """
            SELECT p.payment_id, p.status
            FROM payments p
            JOIN subscriptions s ON s.user_id = p.user_id
            WHERE p.user_id = $1
              AND p.is_recurring
              AND p.created_at >= s.expires_at - INTERVAL '2 days'
              AND (
                  p.status IN ('pending', 'waiting_for_capture', 'succeeded')
                  OR (p.status = 'unknown'
                      AND p.created_at >= LOCALTIMESTAMP - INTERVAL '6 hours')
              )
            ORDER BY p.created_at DESC
            """,
            user_id,
        )
    for row in rows:
        if row["status"] == "unknown":
            return "checking"
        info = await get_payment_status(
            row["payment_id"], grant_source="yookassa_renewal_check"
        )
        status = info["status"] if info else None
        if status == "succeeded":
            return "renewed"
        if status != "canceled":
            return "in_progress"
    return "none"


async def _notify_user_payment_success(user_id: int, expires_at: datetime, plan_label: str = ""):
    try:
        from services.fcm_service import send_push_to_user
        expires_str = expires_at.strftime("%d.%m.%Y")
        await send_push_to_user(
            user_id=user_id,
            title="🎉 Подписка активирована!",
            body=f"План: {plan_label}. Активна до {expires_str}",
            data={"type": "subscription_activated"},
        )
    except Exception as e:
        logger.error(f"❌ Не удалось уведомить user_id={user_id}: {e}")


async def _notify_user_payment_failed(user_id: int, reason: str):
    try:
        from services.fcm_service import send_push_to_user
        await send_push_to_user(
            user_id=user_id,
            title="⚠️ Не удалось продлить подписку",
            body="Откройте приложение, чтобы продлить вручную",
            data={"type": "payment_failed"},
        )
    except Exception as e:
        logger.error(f"❌ Не удалось уведомить user_id={user_id}: {e}")


async def cancel_auto_payment(user_id: int):
    from database import get_db
    db = await get_db()

    async with db.pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT plan_id, expires_at FROM subscriptions WHERE user_id = $1",
            user_id,
        )

        await conn.execute(
            """
            UPDATE subscriptions
            SET auto_pay_method_id = NULL, updated_at = CURRENT_TIMESTAMP
            WHERE user_id = $1
            """,
            user_id,
        )

    logger.info(f"🔕 Автоплатёж отключён для user_id={user_id}")

    await record_subscription_event(
        user_id=user_id,
        event_type="auto_pay_disabled",
        old_plan_id=row["plan_id"] if row else None,
        new_plan_id=row["plan_id"] if row else None,
        new_expires_at=row["expires_at"] if row else None,
        source="user_action",
    )
