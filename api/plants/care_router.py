"""
Блок «Уход» в карточке растения и сохранённые советы.

Отдельный роутер с тем же префиксом /plants: пути /{plant_id}/care и
/{plant_id}/tips на сегмент длиннее GET /plants/{plant_id} и с ним не спорят.
"""
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Path, Response, status

from api.auth.dependencies import get_current_user
from api.schemas import PG_INT_MAX, CareResponse, CareRow, SavedTipOut, SaveTipRequest
from services.saved_tips_service import (
    TIPS_LIMIT,
    PlantNotFound,
    TipNotSaveable,
    TipsLimitReached,
    delete_tip,
    get_care,
    save_tip,
)

router = APIRouter(prefix="/plants", tags=["care"])

# Машинная причина 409: detail — текст для человека. Не 403 limit_reached —
# на него приложение открывает пейвол, а здесь подписка не поможет.
_TIPS_CONFLICT_HEADER = "X-Tips-Conflict"


# Номера в пути — в пределах INTEGER Postgres (см. PG_INT_MAX).
PlantId = Annotated[int, Path(gt=0, le=PG_INT_MAX)]
TipId = Annotated[int, Path(gt=0, le=PG_INT_MAX)]


def _plant_not_found() -> HTTPException:
    return HTTPException(status_code=404, detail="Растение не найдено")


@router.get("/{plant_id}/care", response_model=CareResponse)
async def plant_care(plant_id: PlantId, user_id: int = Depends(get_current_user)):
    """Строки ухода из последнего анализа и сохранённые советы растения."""
    try:
        care = await get_care(user_id, plant_id)
    except PlantNotFound:
        raise _plant_not_found()
    return CareResponse(
        analyzed_at=care["analyzed_at"],
        rows=[CareRow(**r) for r in care["rows"]],
        tips=[SavedTipOut(**t) for t in care["tips"]],
        tips_limit=care["tips_limit"],
    )


@router.post("/{plant_id}/tips", response_model=SavedTipOut)
async def save_plant_tip(
    plant_id: PlantId,
    req: SaveTipRequest,
    user_id: int = Depends(get_current_user),
):
    """Сохранить ответ чата в советы. Повтор того же ответа — тот же совет."""
    try:
        tip = await save_tip(user_id, plant_id, req.qa_id)
    except PlantNotFound:
        raise _plant_not_found()
    except TipNotSaveable as e:
        raise HTTPException(status_code=400, detail=str(e))
    except TipsLimitReached:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"Можно сохранить до {TIPS_LIMIT} советов. Удалите старые в карточке растения",
            headers={_TIPS_CONFLICT_HEADER: "limit"},
        )
    return SavedTipOut(**tip)


@router.delete(
    "/{plant_id}/tips/{tip_id}",
    status_code=status.HTTP_204_NO_CONTENT,
    response_class=Response,
)
async def delete_plant_tip(
    plant_id: PlantId,
    tip_id: TipId,
    user_id: int = Depends(get_current_user),
):
    """Удалить совет. Уже удалённый — тоже 204."""
    try:
        await delete_tip(user_id, plant_id, tip_id)
    except PlantNotFound:
        raise _plant_not_found()
    return Response(status_code=status.HTTP_204_NO_CONTENT)
