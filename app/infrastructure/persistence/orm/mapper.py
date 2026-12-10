"""Відображення сутностей на документи сховища через моделі ODM."""

from __future__ import annotations

import dataclasses
from abc import ABC, abstractmethod
from typing import Any, Generic, TypeVar

T = TypeVar("T")


class DocumentMapper(ABC, Generic[T]):
    """Відображення документа сховища в сутність і навпаки.

    Винесено окремо від репозиторію, щоб адаптер лишався однаковим
    для всіх колекцій.
    """

    @abstractmethod
    def to_entity(self, document: dict[str, Any]) -> T:
        ...

    @abstractmethod
    def to_document(self, entity: T) -> dict[str, Any]:
        ...

    @abstractmethod
    def key_of(self, entity: T) -> str:
        """Ключ документа (`_id`) — ідентифікатор сутності."""
        ...


class OdmDocumentMapper(DocumentMapper[T]):
    """Відображення через модель Beanie (етап 17).

    Запис: сутність → модель ODM (перевірка типів полів) → документ з
    ключем `_id`. Читання: документ → модель (перевірка й відновлення
    вкладених об'єктів-значень і переліків) → сутність. Поля моделі — ті
    самі, що й поля сутності, тож перекладу назв немає: модель описує,
    як сутність лежить у колекції.

    Ключ документа складається з одного чи кількох полів (`KEY_FIELDS`
    моделі): асоціативний клас «участь монстра» власного ключа не має й
    ідентифікується парою «зустріч — мітка екземпляра», лайк — парою
    «користувач — пригода».
    """

    def __init__(self, model: Any) -> None:
        entity_type = model.ENTITY
        if not dataclasses.is_dataclass(entity_type):
            raise TypeError(f"{entity_type!r} не є датакласом")
        self._model = model
        self._entity_type = entity_type
        self._key_fields: tuple[str, ...] = tuple(model.KEY_FIELDS)
        self._fields: tuple[str, ...] = tuple(f.name for f in dataclasses.fields(entity_type) if f.init)

    @property
    def model(self) -> Any:
        """Модель ODM колекції."""
        return self._model

    # -- запис ---------------------------------------------------------------

    def key_of(self, entity: T) -> str:
        return ":".join(str(getattr(entity, name)) for name in self._key_fields)

    def to_model(self, entity: T) -> Any:
        """Сутність → модель ODM; невідповідність типу поля — ValueError."""
        payload = {name: getattr(entity, name) for name in self._fields}
        payload["id"] = self.key_of(entity)
        return self._model.model_validate(payload)

    def to_document(self, entity: T) -> dict[str, Any]:
        return self.to_model(entity).model_dump(by_alias=True)

    # -- читання -------------------------------------------------------------

    def to_entity(self, document: dict[str, Any]) -> T:
        return self.from_model(self._model.model_validate(document))

    def from_model(self, model: Any) -> T:
        """Модель ODM → сутність: вкладені об'єкти-значення модель уже
        відновила як доменні датакласи."""
        return self._entity_type(**{name: getattr(model, name) for name in self._fields})
