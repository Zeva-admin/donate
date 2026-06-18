import asyncio
import json
import logging
import os
import random
import signal
import sys
from datetime import datetime, timezone
from pathlib import Path

from aiohttp import web
from aiogram import Bot, Dispatcher, F, Router
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ParseMode
from aiogram.exceptions import TelegramBadRequest
from aiogram.filters import Command, CommandStart
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.fsm.storage.memory import MemoryStorage
from aiogram.types import (
    CallbackQuery,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    LabeledPrice,
    Message,
    PreCheckoutQuery,
)

try:
    import asyncpg
except Exception:
    asyncpg = None

# ---------------------------------------------------------------------------
# ЗАГРУЗКА .env (только если файл есть; на Render переменные задаются в дашборде)
# ---------------------------------------------------------------------------


def _load_local_env(filename: str = ".env") -> None:
    env_path = os.path.join(os.path.dirname(__file__), filename)
    if not os.path.exists(env_path):
        return
    try:
        with open(env_path, "r", encoding="utf-8") as f:
            for raw_line in f:
                line = raw_line.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                key, value = line.split("=", 1)
                key = key.strip()
                if not key or key in os.environ:
                    continue
                value = value.strip()
                if len(value) >= 2 and value[0] == value[-1] and value[0] in {"'", '"'}:
                    value = value[1:-1]
                os.environ[key] = value
    except Exception:
        pass


_load_local_env()

# ---------------------------------------------------------------------------
# НАСТРОЙКИ — берутся из переменных окружения (Render / .env)
# ---------------------------------------------------------------------------

BOT_TOKEN: str = (os.environ.get("BOT_TOKEN") or "").strip()
AUTHOR_NAME: str = (os.environ.get("AUTHOR_NAME") or "автора").strip()
ADMIN_ID: int = int((os.environ.get("ADMIN_ID") or "0").strip() or "0")
GOAL_STARS: int = int((os.environ.get("GOAL_STARS") or "20000").strip() or "20000")
DATABASE_URL: str = (os.environ.get("DATABASE_URL") or "").strip()

STATS_FILE = Path(__file__).parent / "stats.json"

MIN_CUSTOM_AMOUNT = 1
MAX_CUSTOM_AMOUNT = 2500  # текущий лимит Telegram на один счёт в Stars

# с какой суммы запускать "праздничную" анимацию
CELEBRATION_THRESHOLD = 200

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger("donate_bot")

SHUTDOWN_EVENT = asyncio.Event()
_pg_pool: object | None = None

# ---------------------------------------------------------------------------
# ВАРИАНТЫ ПОДДЕРЖКИ — три готовых шаблона, можно менять суммы/тексты
# ---------------------------------------------------------------------------

DONATION_OPTIONS = [
    {
        "title": "Чашка кофе ☕",
        "amount": 25,
        "description": "Небольшой донат — просто чтобы сказать «спасибо»!",
    },
    {
        "title": "Тёплая поддержка 💛",
        "amount": 75,
        "description": "Средний донат — мотивирует продолжать творить!",
    },
    {
        "title": "Вы — звезда! 🌟",
        "amount": 200,
        "description": "Щедрый донат — автор будет очень рад вашей поддержке!",
    },
]

THANK_YOU_PHRASES = [
    "Спасибо огромное! Ваша поддержка — это топливо для новых идей 🚀",
    "Вы сделали день автора лучше! ❤️",
    "Невероятно приятно! Спасибо, что вы с нами 🙏",
    "Каждая звезда — это маленький праздник. Спасибо! ⭐️",
    "Вы крутые! Благодаря вам всё это продолжается 💪",
]

# Уровни поддержки: (порог в звёздах, название уровня)
LEVELS = [
    (0, "🌱 Новичок"),
    (50, "☕ Друг автора"),
    (200, "💪 Соратник"),
    (500, "🌟 Меценат"),
    (1000, "👑 Легенда"),
]

# ---------------------------------------------------------------------------
# СОСТОЯНИЯ FSM
# ---------------------------------------------------------------------------


class DonateStates(StatesGroup):
    waiting_for_amount = State()


router = Router()

# ---------------------------------------------------------------------------
# ХРАНЕНИЕ СТАТИСТИКИ (Supabase/Postgres + локальный fallback)
# ---------------------------------------------------------------------------


def load_stats() -> dict:
    if STATS_FILE.exists():
        try:
            return json.loads(STATS_FILE.read_text(encoding="utf-8"))
        except json.JSONDecodeError:
            logger.warning("Не удалось прочитать %s, начинаю с чистой статистики", STATS_FILE)
    return {"total_stars": 0, "donations": [], "users": {}}


def _save_donation_json(user_id: int, username: str, amount: int) -> int:
    stats = load_stats()
    stats["total_stars"] = stats.get("total_stars", 0) + amount
    stats.setdefault("donations", []).append(
        {
            "user_id": user_id,
            "username": username,
            "amount": amount,
            "date": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        }
    )

    users = stats.setdefault("users", {})
    key = str(user_id)
    entry = users.setdefault(key, {"username": username, "total": 0, "count": 0})
    entry["username"] = username
    entry["total"] = entry.get("total", 0) + amount
    entry["count"] = entry.get("count", 0) + 1

    STATS_FILE.write_text(json.dumps(stats, ensure_ascii=False, indent=2), encoding="utf-8")
    return entry["total"]


def _get_user_total_json(user_id: int) -> dict | None:
    stats = load_stats()
    return stats.get("users", {}).get(str(user_id))


def _get_top_supporters_json(limit: int = 5) -> list[tuple[str, int]]:
    stats = load_stats()
    users = stats.get("users", {})
    items = [(data.get("username") or "Аноним", data.get("total", 0)) for data in users.values()]
    items.sort(key=lambda item: item[1], reverse=True)
    return items[:limit]


def _get_total_stars_json() -> int:
    return load_stats().get("total_stars", 0)


async def _pg_get_pool():
    global _pg_pool
    if asyncpg is None:
        raise RuntimeError("asyncpg is not installed")
    if not DATABASE_URL:
        raise RuntimeError("DATABASE_URL is not set")
    if _pg_pool is not None:
        return _pg_pool
    _pg_pool = await asyncpg.create_pool(
        dsn=DATABASE_URL,
        min_size=1,
        max_size=5,
        command_timeout=10,
    )
    return _pg_pool


async def _pg_ensure_schema() -> None:
    pool = await _pg_get_pool()
    async with pool.acquire() as conn:
        await conn.execute(
            """
            CREATE TABLE IF NOT EXISTS donation_payments (
              id BIGSERIAL PRIMARY KEY,
              telegram_user_id BIGINT NOT NULL,
              username TEXT NOT NULL DEFAULT '',
              amount INTEGER NOT NULL CHECK (amount > 0),
              paid_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            CREATE INDEX IF NOT EXISTS donation_payments_user_idx
              ON donation_payments (telegram_user_id);
            CREATE INDEX IF NOT EXISTS donation_payments_paid_at_idx
              ON donation_payments (paid_at DESC);
            """
        )


async def save_donation(user_id: int, username: str, amount: int) -> int:
    """Сохраняет донат в Supabase и возвращает суммарное количество звёзд пользователя."""
    try:
        await _pg_ensure_schema()
        pool = await _pg_get_pool()
        uid = int(user_id)
        async with pool.acquire() as conn:
            await conn.execute(
                """
                INSERT INTO donation_payments (telegram_user_id, username, amount, paid_at)
                VALUES ($1, $2, $3, NOW())
                """,
                uid,
                str(username or ""),
                int(amount),
            )
            row = await conn.fetchrow(
                """
                SELECT COALESCE(SUM(amount), 0)::BIGINT AS total
                FROM donation_payments
                WHERE telegram_user_id=$1
                """,
                uid,
            )
        return int(row["total"] if row else 0)
    except Exception as exc:
        logger.warning("Supabase save failed, using local stats fallback: %s", exc)
        return _save_donation_json(user_id, username, amount)


async def get_user_total(user_id: int) -> dict | None:
    try:
        await _pg_ensure_schema()
        pool = await _pg_get_pool()
        async with pool.acquire() as conn:
            row = await conn.fetchrow(
                """
                SELECT
                  COALESCE(MAX(username), '') AS username,
                  COALESCE(SUM(amount), 0)::BIGINT AS total,
                  COUNT(*)::BIGINT AS count
                FROM donation_payments
                WHERE telegram_user_id=$1
                """,
                int(user_id),
            )
        if not row or int(row["count"] or 0) <= 0:
            return None
        return {
            "username": str(row["username"] or ""),
            "total": int(row["total"] or 0),
            "count": int(row["count"] or 0),
        }
    except Exception as exc:
        logger.warning("Supabase user stats failed, using local stats fallback: %s", exc)
        return _get_user_total_json(user_id)


async def get_top_supporters(limit: int = 5) -> list[tuple[str, int]]:
    try:
        await _pg_ensure_schema()
        pool = await _pg_get_pool()
        async with pool.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT
                  COALESCE(NULLIF(MAX(username), ''), 'Аноним') AS username,
                  COALESCE(SUM(amount), 0)::BIGINT AS total
                FROM donation_payments
                GROUP BY telegram_user_id
                ORDER BY total DESC
                LIMIT $1
                """,
                int(limit),
            )
        return [(str(row["username"] or "Аноним"), int(row["total"] or 0)) for row in rows]
    except Exception as exc:
        logger.warning("Supabase top stats failed, using local stats fallback: %s", exc)
        return _get_top_supporters_json(limit)


async def get_total_stars() -> int:
    try:
        await _pg_ensure_schema()
        pool = await _pg_get_pool()
        async with pool.acquire() as conn:
            row = await conn.fetchrow("SELECT COALESCE(SUM(amount), 0)::BIGINT AS total FROM donation_payments")
        return int(row["total"] if row else 0)
    except Exception as exc:
        logger.warning("Supabase total stats failed, using local stats fallback: %s", exc)
        return _get_total_stars_json()


async def get_stats_summary() -> dict:
    try:
        await _pg_ensure_schema()
        pool = await _pg_get_pool()
        async with pool.acquire() as conn:
            total_row = await conn.fetchrow(
                """
                SELECT
                  COALESCE(SUM(amount), 0)::BIGINT AS total_stars,
                  COUNT(*)::BIGINT AS donation_count,
                  COUNT(DISTINCT telegram_user_id)::BIGINT AS user_count
                FROM donation_payments
                """
            )
            latest_rows = await conn.fetch(
                """
                SELECT username, amount, paid_at
                FROM donation_payments
                ORDER BY paid_at DESC
                LIMIT 5
                """
            )
        return {
            "total_stars": int(total_row["total_stars"] or 0),
            "donation_count": int(total_row["donation_count"] or 0),
            "user_count": int(total_row["user_count"] or 0),
            "donations": [
                {
                    "username": str(row["username"] or "анонимно"),
                    "amount": int(row["amount"] or 0),
                    "date": str(row["paid_at"] or ""),
                }
                for row in latest_rows
            ],
        }
    except Exception as exc:
        logger.warning("Supabase summary failed, using local stats fallback: %s", exc)
        stats = load_stats()
        return {
            "total_stars": int(stats.get("total_stars", 0) or 0),
            "donation_count": len(stats.get("donations", []) or []),
            "user_count": len(stats.get("users", {}) or {}),
            "donations": list(reversed((stats.get("donations", []) or [])[-5:])),
        }


# ---------------------------------------------------------------------------
# ГЕЙМИФИКАЦИЯ: уровни и прогресс-бары
# ---------------------------------------------------------------------------


def build_progress_bar(ratio: float, length: int = 10) -> str:
    ratio = max(0.0, min(ratio, 1.0))
    filled = round(ratio * length)
    return "█" * filled + "░" * (length - filled)


def level_progress_text(total: int) -> str:
    idx = 0
    for i, (threshold, _name) in enumerate(LEVELS):
        if total >= threshold:
            idx = i
        else:
            break

    current_name = LEVELS[idx][1]

    if idx + 1 < len(LEVELS):
        prev_threshold = LEVELS[idx][0]
        next_threshold, next_name = LEVELS[idx + 1]
        ratio = (total - prev_threshold) / (next_threshold - prev_threshold)
        bar = build_progress_bar(ratio)
        remaining = next_threshold - total
        return f"Уровень: {current_name}\n{bar}  ещё {remaining} ⭐ до уровня «{next_name}»"

    bar = build_progress_bar(1.0)
    return f"Уровень: {current_name}\n{bar}  максимальный уровень достигнут!"


async def goal_progress_text() -> str:
    total = await get_total_stars()
    ratio = total / GOAL_STARS if GOAL_STARS > 0 else 0
    bar = build_progress_bar(ratio)
    return f"🎯 Общая цель поддержки: {bar} {total}/{GOAL_STARS} ⭐"


# ---------------------------------------------------------------------------
# КЛАВИАТУРЫ
# ---------------------------------------------------------------------------


def main_menu_kb() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="💖 Поддержать автора", callback_data="donate_menu")],
            [
                InlineKeyboardButton(text="👤 Мой профиль", callback_data="profile"),
                InlineKeyboardButton(text="🏆 Топ поддержавших", callback_data="top"),
            ],
            [InlineKeyboardButton(text="ℹ️ О поддержке", callback_data="about")],
        ]
    )


def donation_kb() -> InlineKeyboardMarkup:
    buttons = []
    for i, opt in enumerate(DONATION_OPTIONS):
        buttons.append(
            [
                InlineKeyboardButton(
                    text=f"{opt['title']} — {opt['amount']} ⭐",
                    callback_data=f"donate_preset:{i}",
                )
            ]
        )
    buttons.append([InlineKeyboardButton(text="✍️ Своя сумма", callback_data="donate_custom")])
    buttons.append([InlineKeyboardButton(text="« Назад", callback_data="back_to_main")])
    return InlineKeyboardMarkup(inline_keyboard=buttons)


def back_kb() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[[InlineKeyboardButton(text="« Назад", callback_data="back_to_main")]]
    )


def invoice_kb(amount: int) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text=f"⭐ Оплатить {amount}", pay=True)],
            [InlineKeyboardButton(text="❌ Отмена", callback_data="cancel_invoice")],
        ]
    )


# ---------------------------------------------------------------------------
# ТЕКСТЫ
# ---------------------------------------------------------------------------


async def welcome_text(first_name: str) -> str:
    return (
        f"👋 Привет, {first_name}!\n\n"
        f"Это бот для поддержки {AUTHOR_NAME}.\n"
        "Если вам нравится контент и хочется сказать «спасибо» — "
        "жмите кнопку ниже 👇\n\n"
        "Оплата через <b>Telegram Stars</b> ⭐ — встроенную валюту Telegram. "
        "Карты и сторонние сайты не нужны, всё происходит прямо внутри Telegram.\n\n"
        f"{await goal_progress_text()}"
    )


ABOUT_TEXT = (
    "ℹ️ <b>Как это работает</b>\n\n"
    "⭐ Telegram Stars — внутренняя валюта Telegram. "
    "Купить звёзды можно прямо в приложении, при оплате счёта "
    "Telegram предложит пополнить баланс.\n\n"
    "Выберите готовый вариант поддержки или укажите свою сумму — "
    "и подтвердите оплату во всплывающем окне Telegram. "
    "Окно оплаты можно закрыть кнопкой «❌ Отмена», если передумали.\n\n"
    "За донаты выдаются уровни поддержки 🌱☕💪🌟👑 — "
    "узнать свой можно в «Мой профиль».\n\n"
    "Любая сумма — большая мотивация для автора 🙏"
)


async def profile_text(user_id: int) -> str:
    user = await get_user_total(user_id)
    if not user:
        return (
            "👤 <b>Ваш профиль</b>\n\n"
            "Пока вы ещё не поддерживали автора.\n"
            "Сделайте первый донат — и здесь появится ваш уровень и прогресс! ⭐"
        )

    total = user.get("total", 0)
    count = user.get("count", 0)
    return (
        "👤 <b>Ваш профиль</b>\n\n"
        f"Всего поддержали: {total} ⭐\n"
        f"Количество донатов: {count}\n\n"
        f"{level_progress_text(total)}"
    )


async def top_text() -> str:
    top = await get_top_supporters(5)
    if not top:
        return "🏆 <b>Топ поддержавших</b>\n\nПока никто не поддержал автора. Будьте первым! ⭐"

    medals = ["🥇", "🥈", "🥉", "4️⃣", "5️⃣"]
    lines = [f"{medal} {username} — {total} ⭐" for medal, (username, total) in zip(medals, top)]
    return "🏆 <b>Топ поддержавших</b>\n\n" + "\n".join(lines)


# ---------------------------------------------------------------------------
# ВСПОМОГАТЕЛЬНЫЕ ФУНКЦИИ ДЛЯ "ЧИСТОГО ЧАТА"
# ---------------------------------------------------------------------------


async def delete_message_safe(bot: Bot, chat_id: int, message_id: int | None) -> None:
    if not message_id:
        return
    try:
        await bot.delete_message(chat_id, message_id)
    except TelegramBadRequest:
        pass


async def delete_user_message(message: Message) -> None:
    try:
        await message.delete()
    except TelegramBadRequest:
        pass


async def cleanup_invoice(bot: Bot, chat_id: int, state: FSMContext) -> None:
    data = await state.get_data()
    invoice_id = data.get("invoice_message_id")
    if invoice_id:
        await delete_message_safe(bot, chat_id, invoice_id)
        await state.update_data(invoice_message_id=None)


async def show_main_view(bot: Bot, chat_id: int, state: FSMContext, text: str, markup: InlineKeyboardMarkup) -> None:
    """Показывает текст/клавиатуру в ЕДИНОМ главном сообщении.

    Если главное сообщение уже есть — редактирует его, иначе создаёт новое.
    Также подчищает зависший счёт на оплату (если был открыт).
    """
    await cleanup_invoice(bot, chat_id, state)

    data = await state.get_data()
    menu_id = data.get("menu_message_id")

    if menu_id:
        try:
            await bot.edit_message_text(chat_id=chat_id, message_id=menu_id, text=text, reply_markup=markup)
            return
        except TelegramBadRequest as exc:
            if "message is not modified" in str(exc):
                return
            # сообщение могло быть удалено пользователем — отправим новое

    msg = await bot.send_message(chat_id, text, reply_markup=markup)
    await state.update_data(menu_message_id=msg.message_id)


async def send_donation_invoice(bot: Bot, chat_id: int, state: FSMContext, title: str, description: str, amount: int) -> None:
    """Отправляет счёт на оплату в Telegram Stars (валюта XTR) под главным сообщением."""
    await cleanup_invoice(bot, chat_id, state)

    msg = await bot.send_invoice(
        chat_id=chat_id,
        title=title,
        description=description,
        payload=f"donate_{amount}_stars",
        provider_token="",  # для Telegram Stars provider_token не нужен
        currency="XTR",
        prices=[LabeledPrice(label="Поддержка автора", amount=amount)],
        reply_markup=invoice_kb(amount),
    )
    await state.update_data(invoice_message_id=msg.message_id)


# ---------------------------------------------------------------------------
# ОБРАБОТЧИКИ — навигация
# ---------------------------------------------------------------------------


@router.message(CommandStart())
async def cmd_start(message: Message, state: FSMContext) -> None:
    data = await state.get_data()
    old_menu_id = data.get("menu_message_id")
    old_invoice_id = data.get("invoice_message_id")

    await state.clear()
    await delete_message_safe(message.bot, message.chat.id, old_menu_id)
    await delete_message_safe(message.bot, message.chat.id, old_invoice_id)
    await delete_user_message(message)

    await show_main_view(message.bot, message.chat.id, state, await welcome_text(message.from_user.first_name), main_menu_kb())


@router.message(Command("help"))
async def cmd_help(message: Message) -> None:
    await delete_user_message(message)
    await message.answer(
        "/start — главное меню\n"
        "/me — мой профиль и уровень поддержки\n"
        "/top — топ поддержавших\n"
        "/help — это сообщение\n\n"
        "Чтобы поддержать автора, нажмите «💖 Поддержать автора» в главном меню "
        "и выберите вариант оплаты. Окно оплаты можно закрыть кнопкой «❌ Отмена»."
    )


@router.message(Command("me"))
async def cmd_me(message: Message, state: FSMContext) -> None:
    await delete_user_message(message)
    await show_main_view(message.bot, message.chat.id, state, await profile_text(message.from_user.id), back_kb())


@router.message(Command("top"))
async def cmd_top(message: Message, state: FSMContext) -> None:
    await delete_user_message(message)
    await show_main_view(message.bot, message.chat.id, state, await top_text(), back_kb())


@router.message(Command("stats"))
async def cmd_stats(message: Message) -> None:
    if ADMIN_ID and message.from_user.id != ADMIN_ID:
        return

    stats = await get_stats_summary()
    total = stats.get("total_stars", 0)
    donations = stats.get("donations", [])

    text = (
        f"📊 <b>Статистика поддержки</b>\n\n"
        f"Всего получено: {total} ⭐\n"
        f"Количество донатов: {stats.get('donation_count', 0)}\n"
        f"Уникальных пользователей: {stats.get('user_count', 0)}"
    )

    if donations:
        text += "\n\nПоследние донаты:\n"
        for d in donations:
            uname = d.get("username") or "анонимно"
            text += f"• @{uname} — {d['amount']} ⭐\n"

    await message.answer(text)


@router.callback_query(F.data == "back_to_main")
async def cb_back_to_main(callback: CallbackQuery, state: FSMContext) -> None:
    await state.set_state(None)
    await show_main_view(
        callback.bot, callback.message.chat.id, state, await welcome_text(callback.from_user.first_name), main_menu_kb()
    )
    await callback.answer()


@router.callback_query(F.data == "about")
async def cb_about(callback: CallbackQuery, state: FSMContext) -> None:
    await show_main_view(callback.bot, callback.message.chat.id, state, ABOUT_TEXT, back_kb())
    await callback.answer()


@router.callback_query(F.data == "profile")
async def cb_profile(callback: CallbackQuery, state: FSMContext) -> None:
    await show_main_view(callback.bot, callback.message.chat.id, state, await profile_text(callback.from_user.id), back_kb())
    await callback.answer()


@router.callback_query(F.data == "top")
async def cb_top(callback: CallbackQuery, state: FSMContext) -> None:
    await show_main_view(callback.bot, callback.message.chat.id, state, await top_text(), back_kb())
    await callback.answer()


# ---------------------------------------------------------------------------
# ОБРАБОТЧИКИ — донаты и оплата
# ---------------------------------------------------------------------------


@router.callback_query(F.data == "donate_menu")
async def cb_donate_menu(callback: CallbackQuery, state: FSMContext) -> None:
    await show_main_view(
        callback.bot,
        callback.message.chat.id,
        state,
        "Выберите вариант поддержки или укажите свою сумму ⭐",
        donation_kb(),
    )
    await callback.answer()


@router.callback_query(F.data.startswith("donate_preset:"))
async def cb_donate_preset(callback: CallbackQuery, state: FSMContext) -> None:
    index = int(callback.data.split(":")[1])
    option = DONATION_OPTIONS[index]

    await send_donation_invoice(
        callback.bot,
        callback.message.chat.id,
        state,
        title=option["title"],
        description=option["description"],
        amount=option["amount"],
    )
    await callback.answer()


@router.callback_query(F.data == "donate_custom")
async def cb_donate_custom(callback: CallbackQuery, state: FSMContext) -> None:
    await state.set_state(DonateStates.waiting_for_amount)
    await show_main_view(
        callback.bot,
        callback.message.chat.id,
        state,
        "✍️ Введите сумму в звёздах — целое число от "
        f"{MIN_CUSTOM_AMOUNT} до {MAX_CUSTOM_AMOUNT}.\n\n"
        "Например: <code>100</code>",
        back_kb(),
    )
    await callback.answer()


@router.message(DonateStates.waiting_for_amount)
async def process_custom_amount(message: Message, state: FSMContext) -> None:
    text = (message.text or "").strip()
    await delete_user_message(message)

    if not text.isdigit():
        await show_main_view(
            message.bot,
            message.chat.id,
            state,
            "Нужно отправить целое число (только цифры).\n\n"
            f"Сумма от {MIN_CUSTOM_AMOUNT} до {MAX_CUSTOM_AMOUNT} ⭐. Попробуйте ещё раз:",
            back_kb(),
        )
        return

    amount = int(text)
    if not (MIN_CUSTOM_AMOUNT <= amount <= MAX_CUSTOM_AMOUNT):
        await show_main_view(
            message.bot,
            message.chat.id,
            state,
            f"Сумма должна быть от {MIN_CUSTOM_AMOUNT} до {MAX_CUSTOM_AMOUNT} ⭐. Попробуйте ещё раз:",
            back_kb(),
        )
        return

    await state.set_state(None)
    await send_donation_invoice(
        message.bot,
        message.chat.id,
        state,
        title="Поддержка от души 💫",
        description=f"Донат на {amount} ⭐ — спасибо за вашу щедрость!",
        amount=amount,
    )


@router.callback_query(F.data == "cancel_invoice")
async def cb_cancel_invoice(callback: CallbackQuery, state: FSMContext) -> None:
    await delete_message_safe(callback.bot, callback.message.chat.id, callback.message.message_id)
    await state.update_data(invoice_message_id=None)
    await callback.answer("Окно оплаты закрыто")


@router.pre_checkout_query()
async def process_pre_checkout(pre_checkout_query: PreCheckoutQuery) -> None:
    await pre_checkout_query.answer(ok=True)


@router.message(F.successful_payment)
async def process_successful_payment(message: Message, state: FSMContext) -> None:
    payment = message.successful_payment
    amount = payment.total_amount  # для XTR это и есть количество звёзд
    user = message.from_user

    total = await save_donation(user.id, user.username or user.full_name, amount)

    # подчищаем чат: счёт на оплату и служебное сообщение об успешной оплате
    await cleanup_invoice(message.bot, message.chat.id, state)
    await delete_user_message(message)

    phrase = random.choice(THANK_YOU_PHRASES)
    text = (
        f"🎉 Платёж получен!\n\n"
        f"{phrase}\n\n"
        f"Сумма: {amount} ⭐\n\n"
        f"{level_progress_text(total)}"
    )
    await show_main_view(message.bot, message.chat.id, state, text, main_menu_kb())

    # небольшой "праздник" для крупных донатов
    if amount >= CELEBRATION_THRESHOLD:
        try:
            dice_msg = await message.bot.send_dice(message.chat.id, emoji="🎰")
            await asyncio.sleep(4)
            await dice_msg.delete()
        except TelegramBadRequest:
            pass


# ---------------------------------------------------------------------------
# HTTP HEALTH-CHECK SERVER (нужен для Render — сервис обязан слушать $PORT)
# ---------------------------------------------------------------------------


async def start_health_server() -> web.AppRunner:
    app = web.Application()

    async def health(_: web.Request) -> web.Response:
        return web.Response(text="OK", content_type="text/plain")

    app.router.add_get("/", health)
    app.router.add_get("/health", health)

    runner = web.AppRunner(app, access_log=None)
    await runner.setup()

    port_s = os.environ.get("PORT", "10000")
    try:
        port = int(port_s)
    except ValueError:
        port = 10000

    site = web.TCPSite(runner, host="0.0.0.0", port=port)
    await site.start()
    logger.info("Health-check сервер запущен на порту %d", port)
    return runner


# ---------------------------------------------------------------------------
# ЗАПУСК (Render-совместимый)
# ---------------------------------------------------------------------------


async def main() -> None:
    if not BOT_TOKEN:
        logger.critical(
            "BOT_TOKEN не задан. Укажите его через переменную окружения BOT_TOKEN "
            "или в файле .env."
        )
        sys.exit(1)

    bot = Bot(token=BOT_TOKEN, default=DefaultBotProperties(parse_mode=ParseMode.HTML))
    dp = Dispatcher(storage=MemoryStorage())
    dp.include_router(router)

    try:
        await _pg_ensure_schema()
        logger.info("Supabase: connected")
    except Exception as exc:
        logger.warning("Supabase: not connected (%s). Local stats fallback is enabled.", exc)

    # Запускаем HTTP-сервер для health-check (Render требует открытый порт)
    server_runner = await start_health_server()

    def _shutdown() -> None:
        if not SHUTDOWN_EVENT.is_set():
            SHUTDOWN_EVENT.set()
            logger.info("Получен сигнал завершения. Останавливаю бота...")

    loop = asyncio.get_running_loop()
    try:
        loop.add_signal_handler(signal.SIGTERM, _shutdown)
        loop.add_signal_handler(signal.SIGINT, _shutdown)
    except Exception:
        # Windows не поддерживает add_signal_handler
        pass

    try:
        await bot.delete_webhook(drop_pending_updates=True)
        logger.info("Бот запущен, ожидаю сообщения...")

        while not SHUTDOWN_EVENT.is_set():
            try:
                await dp.start_polling(
                    bot,
                    allowed_updates=["message", "callback_query", "pre_checkout_query"],
                    drop_pending_updates=True,
                )
                if not SHUTDOWN_EVENT.is_set():
                    logger.warning("Polling завершился. Перезапуск через 3 секунды...")
                    await asyncio.sleep(3)
            except Exception as exc:
                if SHUTDOWN_EVENT.is_set():
                    break
                logger.error("Ошибка polling: %s. Перезапуск через 5 секунд...", exc)
                await asyncio.sleep(5)
    finally:
        SHUTDOWN_EVENT.set()
        try:
            await server_runner.cleanup()
        except Exception:
            pass
        try:
            global _pg_pool
            if _pg_pool is not None:
                await _pg_pool.close()
                _pg_pool = None
        except Exception:
            pass
        await bot.session.close()
        logger.info("Бот остановлен.")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("Бот остановлен пользователем (KeyboardInterrupt).")
    except SystemExit as exc:
        sys.exit(exc.code)
