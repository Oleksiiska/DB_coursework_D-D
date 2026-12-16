"""Помилки предметної області.

Не залежать ані від транспорту, ані від сховища: presentation-шар
перекладає їх у коди HTTP, infrastructure — у записи журналу.
"""

from __future__ import annotations


class DomainError(Exception):
    """Базова помилка предметної області."""


class ValidationError(DomainError):
    """Документ не задовольняє інваріанти сутності.

    Породжує запис у журналі браку (п. 2.11).
    """

    def __init__(self, entity: str, reasons: list[str]) -> None:
        self.entity = entity
        self.reasons = reasons
        super().__init__(f"{entity}: {'; '.join(reasons)}")


class EntityNotFound(DomainError):
    def __init__(self, entity: str, entity_id: str) -> None:
        self.entity = entity
        self.entity_id = entity_id
        super().__init__(f"{entity} {entity_id} не знайдено")


class SourceExhausted(DomainError):
    """Джерело документів вичерпано: CSV дочитано до кінця."""


class UnknownVocabularyTerm(DomainError):
    """Значення не знайдено в контрольованому словнику.

    Не відкидає документ: поле лишається порожнім, значення
    потрапляє в журнал нерозпізнаних (п. 2.11, правило 4).
    """

    def __init__(self, vocabulary: str, term: str) -> None:
        self.vocabulary = vocabulary
        self.term = term
        super().__init__(f"{vocabulary}: невідоме значення {term!r}")


class StorageUnavailable(ConnectionError):
    """Розділ сховища тимчасово недоступний (п. 4.4).

    Не порушення правил предметної області, а стан середовища: тому
    наслідує ConnectionError, і там, де його не обробляють окремо, він
    діє як будь-який збій сховища — пакет лишається непідтвердженим,
    запит отримує відповідь 503. `partitions` — недоступні розділи
    («zone2», «primary»).
    """

    def __init__(self, message: str, partitions: tuple[str, ...] = ()) -> None:
        self.partitions = tuple(partitions)
        super().__init__(message)


class ResourceExhausted(DomainError):
    """Ресурс машини на межі: пам'яті Redis чи машини не вистачає (ризик R18).

    Не збій коду, а стан середовища, на який система відповідає зменшенням
    навантаження: джерела стають на паузу, а дія, що додала б навантаження
    (підвищення швидкості запису чи читання), відхиляється відповіддю 503
    з `Retry-After`, поки тиск не спаде.
    """

    def __init__(self, message: str, retry_after_seconds: int = 10) -> None:
        self.retry_after_seconds = retry_after_seconds
        super().__init__(message)


class PartialWrite(StorageUnavailable):
    """Пакет записано частково: розділи `partitions` недоступні.

    `saved` — скільки документів записано в доступні розділи,
    `failed_keys` — ключі документів, що чекають відновлення розділу.
    """

    def __init__(self, message: str, saved: int, failed_keys: list[str], partitions: tuple[str, ...]) -> None:
        self.saved = saved
        self.failed_keys = list(failed_keys)
        super().__init__(message, partitions)


class PartialRead(StorageUnavailable):
    """Пакетне читання повернуло лише доступні документи.

    `found` — прочитані сутності в порядку запиту, `missing_keys` — ключі
    документів недоступних розділів (вони можуть і не існувати).
    """

    def __init__(self, message: str, found: list, missing_keys: list[str], partitions: tuple[str, ...]) -> None:
        self.found = list(found)
        self.missing_keys = list(missing_keys)
        super().__init__(message, partitions)


class AuthenticationRequired(DomainError):
    """Дія доступна лише після входу, а сеансу немає або він закінчився (блок K)."""

    def __init__(self, message: str = "потрібно увійти") -> None:
        super().__init__(message)


class AccessDenied(DomainError):
    """Роль користувача не дає права на дію (матриця «дія × роль»)."""

    def __init__(self, action: str, role: str | None) -> None:
        self.action = action
        self.role = role
        super().__init__(f"{action}: недостатньо прав (роль {role or 'гість'})")


class Conflict(DomainError):
    """Дія суперечить наявному стану: логін зайнятий, відгук уже залишено."""


class TooManyAttempts(DomainError):
    """Забагато невдалих спроб входу за вікно часу (захист від підбору пароля)."""

    def __init__(self, retry_after_seconds: int) -> None:
        self.retry_after_seconds = retry_after_seconds
        super().__init__(f"забагато невдалих спроб входу, повторіть за {retry_after_seconds} с")
