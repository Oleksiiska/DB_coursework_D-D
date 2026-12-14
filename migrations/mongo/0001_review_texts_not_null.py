"""Коментарі itch.io без тексту, імені автора чи ключа: null → порожній рядок.

До виправлення 10.12.2026 порожній текст коментаря (лише зображення чи емодзі)
записувався як null, хоча в моделі `Review` це обов'язковий рядок; модель
читання такі документи вже приймає (валідатор `comments_with_strings`), а ця
міграція виправляє самі документи, щоб у сховищі не лишалося двох форм.

Оновлення — конвеєр агрегації над масивом reviews одним запитом на кожен
шард (updateMany без ключа розподілу розсилається на всі шарди); повторний
запуск нічого не змінює: умова відбору знаходить лише документи з null.
"""

FIELDS = ("review_id", "author_name", "text")


async def up(db) -> str:
    condition = {"reviews": {"$elemMatch": {"$or": [{name: None} for name in FIELDS]}}}
    fixed = {name: {"$ifNull": [f"$$review.{name}", ""]} for name in FIELDS}
    result = await db["adventures"].update_many(condition, [{"$set": {"reviews": {"$map": {
        "input": "$reviews", "as": "review", "in": {"$mergeObjects": ["$$review", fixed]}}}}}])
    return f"виправлено пригод: {result.modified_count}"
