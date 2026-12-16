"""План фонового читання з бази (методичні вказівки, п. 3: «повзунок на швидкість
читання з БД у шедоу-режимі … запити можуть повторюватись, але загалом
максимум 20 % повторів»).

Служба вирішує, що прочитати наступним: пошук пригод, пошук монстрів чи
картку пригоди за ключем, — і стежить, щоб повтори не перевищили заданої
частки за весь час роботи. Повтор — дослівно той самий запит, що вже був
(влучання в кеш пошуку чи карток); решта запитів нові: інша комбінація слів,
фільтрів і сторінки або ключ пригоди, яку ще не читали. Тому частка влучань
у кеш на панелі не може «прикрасити» швидкість читання з бази.

Слова — англійською, як і корпус (п. 4.6), і в базовій формі: запити, що
різняться лише відмінком чи порядком слів, нормалізатор зводить до одного
ключа кешу (п. 4.7), тож і служба вважає їх одним запитом.
"""

from __future__ import annotations

import collections
import random
from dataclasses import dataclass, field

from app.domain.values import AdventureFilters, MonsterFilters, Page, SortOrder

#: Слова сюжетів і місць дії пригод
ADVENTURE_WORDS: tuple[str, ...] = (
    "abyss", "airship", "arena", "artifact", "asylum", "bandit", "bard", "border", "bridge", "caravan",
    "carnival", "castle", "catacomb", "cathedral", "cave", "circus", "city", "cleric", "clockwork", "conspiracy",
    "crown", "crypt", "cult", "curse", "cursed", "demon", "desert", "devil", "dragon", "drow", "druid", "dungeon",
    "elemental", "fey", "festival", "forest", "fortress", "frontier", "frozen", "funeral", "gem", "ghost", "giant",
    "glacier", "gladiator", "goblin", "golem", "graveyard", "hag", "harbor", "haunted", "heist", "island", "jungle",
    "keep", "king", "knight", "kobold", "labyrinth", "lair", "library", "lich", "lighthouse", "manor", "map",
    "maze", "merchant", "mine", "monastery", "mountain", "murder", "mushroom", "mystery", "necromancer", "noble",
    "observatory", "ogre", "orc", "outpost", "paladin", "pirate", "plague", "portal", "prince", "princess",
    "prison", "prophecy", "queen", "rebellion", "reef", "relic", "ritual", "river", "rogue", "ruins", "sacrifice",
    "sea", "sewer", "shadow", "ship", "shrine", "siege", "skeleton", "smuggler", "spider", "storm", "swamp",
    "sword", "tavern", "temple", "tomb", "tower", "treasure", "troll", "tundra", "underdark", "vampire", "village",
    "volcano", "war", "werewolf", "witch", "wizard", "wraith", "zombie",
)

#: Слова назв і здібностей монстрів SRD
MONSTER_WORDS: tuple[str, ...] = (
    "bandit", "banshee", "basilisk", "bat", "bear", "boar", "bugbear", "chimera", "crocodile", "demon", "devil",
    "dragon", "dryad", "elemental", "ghost", "ghoul", "giant", "gnoll", "goblin", "golem", "griffon", "hag",
    "harpy", "hobgoblin", "hydra", "imp", "kobold", "kraken", "lich", "lizardfolk", "manticore", "medusa",
    "merfolk", "mimic", "mummy", "ogre", "ooze", "orc", "owlbear", "pixie", "quasit", "rat", "sahuagin", "shark",
    "skeleton", "specter", "spider", "sprite", "treant", "troll", "vampire", "werewolf", "wolf", "wraith",
    "wyvern", "yeti", "zombie",
)

CREATURE_TYPES: tuple[str, ...] = ("undead", "dragon", "fiend", "humanoid", "beast", "monstrosity", "giant",
                                   "elemental", "construct", "aberration")
SORTS: tuple[SortOrder, ...] = (SortOrder.RELEVANCE, SortOrder.RATING, SortOrder.REVIEWS, SortOrder.YEAR)


@dataclass(frozen=True, slots=True)
class ReadRequest:
    """Одне читання: `kind` — adventures (пошук пригод), monsters (пошук
    монстрів) або card (картка пригоди за ключем); `repeat` — дослівний повтор
    попереднього запиту."""

    kind: str
    key: str
    text: str = ""
    filters: AdventureFilters | MonsterFilters | None = None
    page: Page = field(default_factory=Page)
    sort: SortOrder = SortOrder.RELEVANCE
    adventure_id: str | None = None
    repeat: bool = False


class ShadowReadPlanner:
    """Наступне читання із сумішшю видів і обмеженою часткою повторів.

    Частка повторів — за весь час роботи екземпляра: повтор обирається з
    імовірністю `repeat_share`, але лише якщо після нього частка не
    перевищить межу. Ключі карток беруться з видачі пошуку (`remember`):
    кожну пригоду картка читає один раз, крім навмисних повторів.
    """

    #: Частки видів читання серед нових запитів
    MIX: tuple[tuple[str, float], ...] = (("card", 0.5), ("adventures", 0.4), ("monsters", 0.1))
    #: Скільки останніх запитів пам'ятати для повторів і скільки ключів — для унікальності
    REPEAT_POOL = 500
    SEEN_LIMIT = 200_000
    #: Скільки ключів пригод з видачі пошуку тримати для карток
    ID_POOL = 20_000

    def __init__(self, repeat_share: float = 0.2, rng: random.Random | None = None) -> None:
        if not 0.0 <= repeat_share <= 0.2:
            raise ValueError("частка повторів фонового читання — від 0 до 0,2 (методичні вказівки: до 20 %)")
        self.repeat_share = repeat_share
        self._rng = rng or random.Random()
        self.total = 0
        self.repeats = 0
        self._recent: collections.deque[ReadRequest] = collections.deque(maxlen=self.REPEAT_POOL)
        self._seen: set[str] = set()
        self._seen_order: collections.deque[str] = collections.deque()
        self._ids: collections.deque[str] = collections.deque(maxlen=self.ID_POOL)
        self._known_ids: set[str] = set()
        self._read_ids: set[str] = set()

    # --- джерело ключів карток ---

    def remember(self, adventure_ids: list[str] | tuple[str, ...]) -> None:
        """Ключі пригод із видачі пошуку — кандидати на читання картки."""
        for adventure_id in adventure_ids:
            if adventure_id and adventure_id not in self._known_ids:
                if len(self._ids) == self._ids.maxlen:
                    self._known_ids.discard(self._ids[0])
                self._ids.append(adventure_id)
                self._known_ids.add(adventure_id)

    @property
    def observed_repeat_share(self) -> float:
        return self.repeats / self.total if self.total else 0.0

    # --- наступне читання ---

    def next(self) -> ReadRequest:
        if self._recent and self._rng.random() < self.repeat_share and \
                (self.repeats + 1) / (self.total + 1) <= self.repeat_share:
            previous = self._rng.choice(tuple(self._recent))
            request = ReadRequest(previous.kind, previous.key, previous.text, previous.filters, previous.page,
                                  previous.sort, previous.adventure_id, repeat=True)
            self.repeats += 1
        else:
            request = self._fresh()
        self.total += 1
        if not request.repeat:
            self._recent.append(request)
        return request

    def _fresh(self) -> ReadRequest:
        kind = self._pick_kind()
        if kind == "card":
            card = self._fresh_card()
            if card is not None:
                return card
            kind = "adventures"
        for _ in range(50):
            request = self._fresh_search(kind)
            if request.key not in self._seen:
                break
        self._mark_seen(request.key)
        return request

    def _pick_kind(self) -> str:
        point, edge = self._rng.random(), 0.0
        for kind, share in self.MIX:
            edge += share
            if point < edge:
                return kind
        return self.MIX[-1][0]

    def _fresh_card(self) -> ReadRequest | None:
        while self._ids:
            adventure_id = self._ids.popleft()
            self._known_ids.discard(adventure_id)
            if adventure_id not in self._read_ids:
                self._read_ids.add(adventure_id)
                if len(self._read_ids) > self.SEEN_LIMIT:
                    self._read_ids.clear()
                return ReadRequest("card", f"card:{adventure_id}", adventure_id=adventure_id)
        return None

    def _fresh_search(self, kind: str) -> ReadRequest:
        words = ADVENTURE_WORDS if kind == "adventures" else MONSTER_WORDS
        terms = sorted(set(self._rng.sample(words, self._rng.choice((1, 2, 2, 3)))))
        page = Page(number=self._rng.choice((1, 1, 1, 2, 3)))
        sort = self._rng.choice(SORTS)
        if kind == "adventures":
            level = self._rng.choice((None, None) + tuple(range(1, 21)))
            players = self._rng.choice((None, None, 3, 4, 5, 6))
            filters: AdventureFilters | MonsterFilters = AdventureFilters(level=level, players=players)
        else:
            filters = MonsterFilters(creature_type=self._rng.choice((None,) + CREATURE_TYPES))
        key = f"{kind}:{' '.join(terms)}:{filters.cache_fragment()}:{page.number}:{sort.value}"
        return ReadRequest(kind, key, text=" ".join(terms), filters=filters, page=page, sort=sort)

    def _mark_seen(self, key: str) -> None:
        self._seen.add(key)
        self._seen_order.append(key)
        if len(self._seen_order) > self.SEEN_LIMIT:
            self._seen.discard(self._seen_order.popleft())
