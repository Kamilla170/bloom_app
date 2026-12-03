"""
Pydantic схемы для REST API
"""

from datetime import datetime, date
from typing import Optional, List
from pydantic import BaseModel, Field

from utils.watering_schedule import MIN_WATERING_INTERVAL, MAX_WATERING_INTERVAL


# === AUTH ===

class YandexAuthRequest(BaseModel):
    """Authorization code, полученный мобильным клиентом через OAuth callback"""
    code: str


class TokenResponse(BaseModel):
    access_token: str
    refresh_token: str
    token_type: str = "bearer"


class RefreshRequest(BaseModel):
    refresh_token: str


class EmailLoginRequest(BaseModel):
    """Запрос magic-link: адрес, на который отправить ссылку входа"""
    email: str = Field(min_length=3, max_length=320)


class EmailLoginResponse(BaseModel):
    success: bool = True
    message: str = ""


class EmailExchangeRequest(BaseModel):
    """Обмен одноразового кода из deep link на пару JWT"""
    code: str = Field(min_length=10, max_length=512)


# === USERS ===

class UserProfile(BaseModel):
    user_id: int
    email: Optional[str] = None
    first_name: Optional[str] = None
    created_at: Optional[datetime] = None
    plants_count: int = 0
    total_waterings: int = 0
    questions_asked: int = 0
    avatar_preset_id: Optional[str] = None
    marketing_consent: bool = False


class UserSettings(BaseModel):
    reminder_enabled: bool = True
    reminder_time: str = "09:00"
    monthly_photo_reminder: bool = True


class UpdateSettingsRequest(BaseModel):
    reminder_enabled: Optional[bool] = None
    reminder_time: Optional[str] = None
    monthly_photo_reminder: Optional[bool] = None


class UpdateProfileRequest(BaseModel):
    avatar_preset_id: Optional[str] = Field(None, min_length=1, max_length=32)
    # Имя пользователь задаёт вручную в профиле. Пустая строка трактуется
    # как сброс имени (на бэке станет NULL, приложение покажет заглушку).
    first_name: Optional[str] = Field(None, max_length=50)
    # Маркетинговое согласие (тумблер «Новости и предложения»). None означает
    # «не менять», true/false включает или выключает рекламные рассылки.
    marketing_consent: Optional[bool] = None


# === ACHIEVEMENTS (компактное представление для тостов и для unseen) ===

class AchievementOut(BaseModel):
    """
    Лёгкое представление разблокированной ачивки для тостов и для unseen.
    Намеренно без полей target / order / is_unlocked / current_value:
    фронт берёт их с экрана Аналитики через AnalyticsResponse,
    а здесь они не нужны.
    """
    code: str
    title: str
    category: str
    icon: str
    description: str
    unlocked_at: Optional[datetime] = None

    @classmethod
    def from_dict(cls, ach: dict) -> "AchievementOut":
        """
        Сконвертировать dict из ACHIEVEMENTS / check_and_unlock в схему API.
        Поддерживает как сырой dict справочника (description_unlocked),
        так и dict из get_analytics_data (description).
        """
        description = ach.get('description') or ach.get('description_unlocked', '')
        return cls(
            code=ach['code'],
            title=ach['title'],
            category=ach['category'],
            icon=ach['icon'],
            description=description,
            unlocked_at=ach.get('unlocked_at'),
        )


class UnseenAchievementsResponse(BaseModel):
    count: int
    achievements: List[AchievementOut] = Field(default_factory=list)


class MarkSeenRequest(BaseModel):
    """
    Если codes пустой/не передан, маркаются все unseen достижения юзера.
    Иначе только указанные.
    """
    codes: Optional[List[str]] = None


# === PLANTS ===

class PlantSummary(BaseModel):
    id: int
    display_name: str
    plant_name: Optional[str] = None
    current_state: str = "healthy"
    state_emoji: str = "🌱"
    watering_interval: int = 7
    last_watered: Optional[datetime] = None
    next_watering_date: Optional[date] = None
    needs_watering: bool = False
    water_status: str = ""
    photo_file_id: Optional[str] = None
    photo_url: Optional[str] = None
    saved_date: Optional[datetime] = None
    current_streak: int = 0
    max_streak: int = 0
    fertilizing_enabled: bool = False
    fertilizing_interval: Optional[int] = None
    last_fertilized: Optional[datetime] = None
    next_fertilizing_date: Optional[date] = None


class PlantDetail(BaseModel):
    id: int
    display_name: str
    plant_name: Optional[str] = None
    current_state: str = "healthy"
    state_emoji: str = "🌱"
    state_name: str = "Здоровое"
    watering_interval: int = 7
    last_watered: Optional[datetime] = None
    next_watering_date: Optional[date] = None
    needs_watering: bool = False
    water_status: str = ""
    photo_file_id: Optional[str] = None
    photo_url: Optional[str] = None
    saved_date: Optional[datetime] = None
    analysis: Optional[str] = None
    current_streak: int = 0
    max_streak: int = 0
    fertilizing_enabled: bool = False
    fertilizing_interval: Optional[int] = None
    last_fertilized: Optional[datetime] = None
    next_fertilizing_date: Optional[date] = None
    # Заполняется только в action-эндпоинтах (save plant, photo update).
    # В GET /plants/{id} всегда пусто.
    newly_unlocked_achievements: List[AchievementOut] = Field(default_factory=list)


class PlantListResponse(BaseModel):
    plants: List[PlantSummary]
    total: int


class AnalysisResponse(BaseModel):
    success: bool
    analysis: Optional[str] = None
    plant_name: Optional[str] = None
    latin_name: Optional[str] = None
    species_description: Optional[str] = None
    confidence: Optional[float] = None
    watering_interval: Optional[int] = None
    state: Optional[str] = None
    fertilizing_enabled: Optional[bool] = None
    fertilizing_interval: Optional[int] = None
    error: Optional[str] = None
    temp_id: Optional[str] = None
    photo_url: Optional[str] = None
    recommendations: Optional[str] = None
    # Короткие «Свет» и «Температура» для карточек экрана результата
    # (например «Прямое солнце», «18–24 °C»). None — ИИ не дал годного
    # значения, карточку приложение не показывает.
    light_short: Optional[str] = None
    temperature_short: Optional[str] = None


class SavePlantRequest(BaseModel):
    temp_id: str
    last_watered_days_ago: Optional[int] = None


class WaterPlantResponse(BaseModel):
    success: bool
    plant_name: str = ""
    next_watering_days: int = 7
    next_watering_date: Optional[date] = None
    current_streak: int = 0
    max_streak: int = 0
    watered_at: Optional[datetime] = None
    newly_unlocked_achievements: List[AchievementOut] = Field(default_factory=list)


class FertilizeResponse(BaseModel):
    success: bool
    plant_name: str = ""
    next_fertilizing_date: Optional[date] = None
    interval: int = 30


class UpdatePlantRequest(BaseModel):
    name: Optional[str] = Field(None, min_length=2, max_length=100)
    fertilizing_enabled: Optional[bool] = None
    # Ручная правка расписания полива. Поля независимы: только интервал — дата
    # пересчитается от последнего полива; только дата — разовый сдвиг, интервал
    # не меняется; оба сразу — явная дата побеждает пересчёт.
    watering_interval: Optional[int] = Field(
        None, ge=MIN_WATERING_INTERVAL, le=MAX_WATERING_INTERVAL
    )
    next_watering_date: Optional[date] = None


class RenamePlantRequest(BaseModel):
    name: str = Field(min_length=2, max_length=100)


class PlantPhotoEntry(BaseModel):
    id: int
    photo_url: str
    created_at: datetime


# === AI ===

class QuestionRequest(BaseModel):
    question: str = Field(min_length=3, max_length=2000)
    plant_id: Optional[int] = None


class QuestionResponse(BaseModel):
    success: bool
    answer: Optional[str] = None
    model: Optional[str] = None
    plant_name: Optional[str] = None
    error: Optional[str] = None
    # id строки чата: по нему ответ сохраняют в советы. None — ответ не
    # сохранён в чат (отказ «не о растениях») или запись не удалась.
    message_id: Optional[int] = None


# === УХОД И СОХРАНЁННЫЕ СОВЕТЫ ===

class CareRow(BaseModel):
    key: str  # watering | light | temperature | humidity | feeding | repotting
    title: str
    short: Optional[str] = None
    full: str


class SavedTipOut(BaseModel):
    id: int
    qa_id: int
    kind: str  # qa | photo
    title: str
    answer: str
    answered_at: datetime
    created_at: datetime


class CareResponse(BaseModel):
    analyzed_at: Optional[datetime] = None
    rows: List[CareRow] = Field(default_factory=list)
    tips: List[SavedTipOut] = Field(default_factory=list)
    tips_limit: int


# Предел INTEGER в Postgres: номер больше — 422 от FastAPI, а не 500 от asyncpg.
PG_INT_MAX = 2_147_483_647


class SaveTipRequest(BaseModel):
    qa_id: int = Field(gt=0, le=PG_INT_MAX)


# === SUBSCRIPTION ===

class PlanInfo(BaseModel):
    plan: str
    expires_at: Optional[datetime] = None
    days_left: Optional[int] = None
    auto_pay: bool = False
    is_grace_period: bool = False
    plan_id: Optional[str] = None
    # Когда кончился прошлый Premium (для бесплатного тарифа). Старые версии
    # приложения поле не читают.
    last_pro_expires_at: Optional[datetime] = None


class UsageStats(BaseModel):
    plan: str
    plants_count: int = 0
    plants_limit: str = "1"
    analyses_used: int = 0
    analyses_limit: str = "1"
    questions_used: int = 0
    questions_limit: str = "1"
    # Можно ли сейчас распознавать фото. None — можно; иначе тот же detail,
    # что /plants/analyze и обновление фото вернут с 403 (code, limit_type,
    # message, limit, resets_at). Приложение показывает экран подписки ДО
    # съёмки, а не после. Старые версии поле не читают.
    analyses_block: Optional[dict] = None


class SubscriptionPlan(BaseModel):
    id: str
    label: str
    price: int
    original_price: int
    days: int
    per_month: Optional[int] = None
    is_popular: bool = False


class DiscountInfo(BaseModel):
    percent: int
    ends_at: datetime
    label: str


class PlansResponse(BaseModel):
    plans: List[SubscriptionPlan]
    discount: Optional[DiscountInfo] = None


class CreatePaymentRequest(BaseModel):
    """
    Запрос на создание платежа.
    payment_token приходит с фронта после tokenization через YooKassa Mobile SDK.
    """
    plan_id: str
    payment_token: Optional[str] = None


class CreatePaymentResponse(BaseModel):
    """
    Ответ на создание платежа.
    status может быть 'pending', 'waiting_for_capture', 'succeeded', 'canceled' и т.п.
    confirmation_url используется когда платёж требует 3-D Secure или внешнего редиректа.
    """
    success: bool
    payment_id: Optional[str] = None
    status: Optional[str] = None
    confirmation_url: Optional[str] = None
    error: Optional[str] = None


class PaymentStatusResponse(BaseModel):
    """
    Текущее состояние платежа (для поллинга с фронта после tokenization).
    Возвращается из GET /payments/status/{payment_id}.
    """
    payment_id: str
    status: str
    amount: int
    plan_id: Optional[str] = None


class RegisterDeviceRequest(BaseModel):
    fcm_token: str
    platform: str = "android"


class SuccessResponse(BaseModel):
    success: bool = True
    message: str = ""
    # Используется в /plants/water-all и любых других action-эндпоинтах,
    # где могут разблокироваться достижения. По умолчанию пусто.
    newly_unlocked_achievements: List[AchievementOut] = Field(default_factory=list)


class ErrorResponse(BaseModel):
    detail: str


# === ANALYTICS ===

class WateringStreakInfo(BaseModel):
    current: int
    max: int
    target: int
    percent: int


class AchievementInfo(BaseModel):
    code: str
    title: str
    category: str
    target: int
    current_value: int
    icon: str
    order: int
    is_unlocked: bool
    unlocked_at: Optional[str] = None
    description: str


class AnalyticsResponse(BaseModel):
    total_plants: int
    healthy_percent: int
    watering_streak: WateringStreakInfo
    achievements: List[AchievementInfo]
    unlocked_count: int
    total_achievements: int


class NextAchievementInfo(BaseModel):
    code: str
    title: str
    category: str
    target: int
    current_value: int
    remaining: int
    percent: int
    icon: str
