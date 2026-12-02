# Thin typed generic repository over SQLAlchemy 2.0 ORM models without extra abstraction layers.
from __future__ import annotations

from collections.abc import Sequence
from typing import Any, Generic, TypeVar

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from argus_forge.core.errors import NotFoundError

ModelT = TypeVar("ModelT")
IdT = TypeVar("IdT")


class AsyncRepository(Generic[ModelT, IdT]):
    def __init__(
        self,
        session: AsyncSession,
        model: type[ModelT],
        *,
        id_attr: str = "id",
    ) -> None:
        self._session = session
        self._model = model
        self._id_attr = id_attr

    @property
    def session(self) -> AsyncSession:
        return self._session

    async def get(self, entity_id: IdT) -> ModelT | None:
        return await self._session.get(self._model, entity_id)

    async def get_or_raise(self, entity_id: IdT) -> ModelT:
        entity = await self.get(entity_id)
        if entity is None:
            raise NotFoundError(
                f"{self._model.__name__} {entity_id!r} not found",
                details={"model": self._model.__name__, "id": entity_id},
            )
        return entity

    async def add(self, entity: ModelT, *, flush: bool = False) -> ModelT:
        self._session.add(entity)
        if flush:
            # Flush only when caller needs DB-generated defaults/PKs before the transaction commits.
            await self._session.flush([entity])
        return entity

    async def add_all(self, entities: Sequence[ModelT], *, flush: bool = False) -> list[ModelT]:
        items = list(entities)
        self._session.add_all(items)
        if flush:
            await self._session.flush(items)
        return items

    async def delete(self, entity: ModelT, *, flush: bool = False) -> None:
        await self._session.delete(entity)
        if flush:
            await self._session.flush()

    async def list_by_ids(self, ids: Sequence[IdT]) -> list[ModelT]:
        if not ids:
            return []
        column: Any = getattr(self._model, self._id_attr)
        stmt = select(self._model).where(column.in_(ids))
        result = await self._session.scalars(stmt)
        return list(result.all())

    async def exists(self, entity_id: IdT) -> bool:
        column: Any = getattr(self._model, self._id_attr)
        stmt = select(column).where(column == entity_id).limit(1)
        return (await self._session.scalar(stmt)) is not None


__all__ = ["AsyncRepository"]
