from typing import Annotated

from fastapi import Depends
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.session import get_session

SessionDep = Annotated[AsyncSession, Depends(get_session)]

# TODO: TenantDep = Annotated[Tenant, Depends(get_current_tenant)]
#  — разбор Authorization: Bearer <api_key>, сверка хэша, 401 при невалидном ключе.
