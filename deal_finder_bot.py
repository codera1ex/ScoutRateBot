"""
Scout Rate — Clean Single-File Production Build (Pyrofork / Pyrogram)
Features:
  - Main Bot + Multi-Session Userbot Worker Pool
  - Auto-syncs ALL unique groups & channels across all connected assistant sessions
  - Clean minimal UI using <pre> and <blockquote> cards + dedicated /about, /help & Home fallbacks
  - Multi-Service Post Filter: extracts ONLY the requested item & its exact price from long rate-lists
  - Strict Username Resolver: text @mention / t.me link first -> profile username fallback -> ignore if none
  - Strict Buyer & Casual-Chat Auto-Filter (Hindi, Hinglish & English): skips buyer requests & normal banter
  - Multi-Currency Price Detection + Automatic Low-to-High Price Sorting (no extra sort buttons)
  - Strict 12-hour max lookback cap + crash-proof .env parsing + admin commands disabled by default
  - Seller & Spam deduplication + 2-min auto-clean RAM cache

Setup:
  pip install pyrofork tgcrypto python-dotenv

Run:
  Set API_ID, API_HASH, BOT_TOKEN, SESSION_STRINGS in .env, then:
  python3 deal_finder_bot.py
"""

import asyncio
import traceback
from pyrogram.enums import ParseMode as _AlertParseMode
import json
import urllib.request
import urllib.error
import hashlib
import html
import logging
import math
import os
import re
import secrets
import sqlite3
import threading
import time
from pathlib import Path
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Optional

from dotenv import load_dotenv

try:
    from rapidfuzz import fuzz as _rf_fuzz
except ImportError:
    _rf_fuzz = None
from pyrogram import Client, filters, idle
from pyrogram.handlers import MessageHandler
from pyrogram.enums import ChatType, MessageEntityType, ParseMode
from pyrogram.errors import FloodWait, MessageNotModified, RPCError
from pyrogram.types import (
    CallbackQuery,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    Message,
    MessageEntity,
)

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
)
logger = logging.getLogger("deal_finder")


# =============================================================================
# 1. CRASH-PROOF CONFIGURATION (.env values override defaults safely)
# =============================================================================

MAX_LOOKBACK_HOURS = 12


def _env_bool(name: str, default: bool = False) -> bool:
    raw = os.getenv(name)
    if raw is None or not raw.strip():
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def _env_int(
    name: str,
    default: int,
    min_val: Optional[int] = None,
    max_val: Optional[int] = None,
) -> int:
    raw = os.getenv(name)
    if raw is None or not raw.strip():
        val = default
    else:
        s = raw.strip()
        if re.fullmatch(r"[+-]?\d+", s):
            val = int(s)
        else:
            logger.warning("Invalid integer for %s=%r; using default %d until startup validation.", name, raw, default)
            val = default
    if min_val is not None:
        val = max(min_val, val)
    if max_val is not None:
        val = min(max_val, val)
    return val


def _env_float(
    name: str,
    default: float,
    min_val: Optional[float] = None,
    max_val: Optional[float] = None,
) -> float:
    raw = os.getenv(name)
    if raw is None or not raw.strip():
        val = default
    else:
        try:
            val = float(raw.strip())
            if not math.isfinite(val):
                raise ValueError("non-finite")
        except (ValueError, TypeError, OverflowError):
            logger.warning("Invalid float for %s=%r; using default %s until startup validation.", name, raw, default)
            val = default
    if min_val is not None:
        val = max(min_val, val)
    if max_val is not None:
        val = min(max_val, val)
    return val


def _parse_target_groups(raw: str) -> list[int | str]:
    groups: list[int | str] = []
    for item in raw.split(","):
        g = item.strip()
        if not g:
            continue
        if re.fullmatch(r"-?\d+", g):
            groups.append(int(g))
        else:
            cleaned = g.lstrip("@").strip()
            if re.fullmatch(r"[a-zA-Z][a-zA-Z0-9_]{3,31}", cleaned):
                groups.append(cleaned)
            else:
                logger.warning("Ignoring invalid TARGET_GROUPS entry: %r", g)
    return groups


def _parse_admin_ids(raw: str) -> list[int]:
    admins: list[int] = []
    seen: set[int] = set()
    for item in raw.split(","):
        s = item.strip()
        if re.fullmatch(r"\d+", s):
            uid = int(s)
            if uid > 0 and uid not in seen:
                seen.add(uid)
                admins.append(uid)
    return admins


def is_admin_user(user_id: Optional[int], admin_ids: Optional[list[int]] = None) -> bool:
    """Fail-closed admin authorization check (#2/#6): empty list denies everyone."""
    if user_id is None or not isinstance(user_id, int) or user_id <= 0:
        return False
    allowed = ADMIN_IDS if admin_ids is None else admin_ids
    return bool(allowed) and user_id in allowed


GROUP_SYNC_INTERVAL_SECONDS: int = _env_int("GROUP_SYNC_INTERVAL_SECONDS", 600, min_val=60)
AI_FILTER_ENABLED: bool = _env_bool("AI_FILTER_ENABLED", False)
AI_CONSENT_CONFIRMED: bool = _env_bool("AI_CONSENT_CONFIRMED", False)
AI_API_BASE_URL: str = (os.getenv("AI_API_BASE_URL") or "https://openrouter.ai/api/v1").strip().rstrip("/")
AI_API_KEY: str = (os.getenv("AI_API_KEY") or "").strip()
AI_MODEL: str = (os.getenv("AI_MODEL") or "meta-llama/llama-3.1-8b-instruct:free").strip()
AI_TIMEOUT_SECONDS: float = _env_float("AI_TIMEOUT_SECONDS", 4.0, min_val=1.0, max_val=15.0)
AI_MAX_CANDIDATES: int = _env_int("AI_MAX_CANDIDATES", 20, min_val=1, max_val=30)

ROLLING_CACHE_ENABLED: bool = _env_bool("ROLLING_CACHE_ENABLED", True)
SELLER_DB_PATH: str = (os.getenv("SELLER_DB_PATH") or "data/seller_cache.db").strip()
LIVE_FALLBACK_MAX_GROUPS: int = _env_int("LIVE_FALLBACK_MAX_GROUPS", 40, min_val=0)
LIVE_FALLBACK_MIN_RESULTS: int = _env_int("LIVE_FALLBACK_MIN_RESULTS", 5, min_val=1)
DB_PRUNE_INTERVAL_SECONDS: int = _env_int("DB_PRUNE_INTERVAL_SECONDS", 900, min_val=60)

AI_BACKUP_MODELS: list[str] = [
    m.strip()
    for m in (os.getenv("AI_BACKUP_MODELS") or "openai/gpt-oss-20b,qwen/qwen3.8-27b").split(",")
    if m.strip()
]
AI_BACKUP_API_BASE_URL: str = (os.getenv("AI_BACKUP_API_BASE_URL") or "").strip().rstrip("/")
AI_BACKUP_API_KEY: str = (os.getenv("AI_BACKUP_API_KEY") or "").strip()
AI_BACKUP_API_MODEL: str = (os.getenv("AI_BACKUP_API_MODEL") or "").strip()
OWNER_ALERT_COOLDOWN_SECONDS: int = _env_int("OWNER_ALERT_COOLDOWN_SECONDS", 300, min_val=30)
AI_LOW_QUOTA_PCT: int = _env_int("AI_LOW_QUOTA_PCT", 10, min_val=1, max_val=50)


API_ID = _env_int("API_ID", 0, min_val=0)
API_HASH = (os.getenv("API_HASH") or "").strip()
BOT_TOKEN = (os.getenv("BOT_TOKEN") or "").strip()

# Comma-separated Pyrogram string sessions in .env
SESSION_STRINGS: list[str] = [
    s.strip() for s in (os.getenv("SESSION_STRINGS") or "").split(",") if s.strip()
]

# Leave TARGET_GROUPS empty in .env to auto-sync ALL groups & channels joined by your assistant sessions
TARGET_GROUPS: list[int | str] = _parse_target_groups(os.getenv("TARGET_GROUPS") or "")

# Admin user IDs for /status and /sync (empty = admin commands DISABLED by default for security)
ADMIN_IDS: list[int] = _parse_admin_ids(os.getenv("ADMIN_IDS") or "")

BOT_BRAND_NAME = (os.getenv("BOT_BRAND_NAME") or "Scout Rate").strip() or "Scout Rate"
START_IMAGE = (os.getenv("START_IMAGE") or "start_banner.png").strip()
SUPPORT_GROUP_URL = (os.getenv("SUPPORT_GROUP_URL") or "").strip()
LOOKBACK_HOURS = _env_int("LOOKBACK_HOURS", 12, min_val=1, max_val=MAX_LOOKBACK_HOURS)
CACHE_TTL_SECONDS = _env_int("CACHE_TTL_SECONDS", 120, min_val=30, max_val=3600)
MAX_CONCURRENT_CHATS = _env_int("MAX_CONCURRENT_CHATS", 5, min_val=1, max_val=25)
RESULTS_PER_PAGE = _env_int("RESULTS_PER_PAGE", 5, min_val=1, max_val=10)
CHAT_SCAN_TIMEOUT_SECONDS = _env_float("CHAT_SCAN_TIMEOUT_SECONDS", 8.0, min_val=1.0, max_val=30.0)
LIVE_SEARCH_TIMEOUT_SECONDS = _env_float("LIVE_SEARCH_TIMEOUT_SECONDS", 22.0, min_val=3.0, max_val=60.0)
USER_COOLDOWN_SECONDS = _env_int("USER_COOLDOWN_SECONDS", 5, min_val=1, max_val=120)
USD_TO_INR_RATE = _env_float("USD_TO_INR_RATE", 86.0, min_val=1.0, max_val=10000.0)


# =============================================================================
# 2. DATA MODELS & 2-MINUTE EPHEMERAL RAM CACHE
# =============================================================================


@dataclass(slots=True)
class Listing:
    seller_id: int
    seller_name: str
    username: str  # Always verified (@mention in text or profile username)
    price_text: Optional[str]
    price_value: Optional[float]  # Normalized INR equivalent for cross-currency Low->High sort
    snippet: str  # Only the filtered service line(s) matching the user's query
    raw_text: str
    group_title: str
    message_link: Optional[str]
    posted_at: datetime
    relevance_score: int = 0
    ai_unverified: bool = False
    ai_service: Optional[str] = None
    ai_status: str = "unreviewed"


@dataclass(slots=True)
class SearchSession:
    search_id: str
    user_id: int
    query: str
    listings: list[Listing]
    created_at: float
    expires_at: float


def can_access_session(session: Optional[SearchSession], user_id: Optional[int]) -> bool:
    """Fail-closed session ownership check (#5)."""
    return bool(session is not None and user_id is not None and user_id > 0 and session.user_id == user_id)


def resolve_tos_target(
    cache: "EphemeralCache",
    search_id: str,
    user_id: Optional[int],
    page: int,
) -> tuple[Optional[str], int]:
    """Only link Back to Results if the session exists and belongs to the requester (#5)."""
    if not search_id:
        return None, 1
    session = cache.get(search_id)
    if not can_access_session(session, user_id):
        return None, 1
    return search_id, max(1, page)


class EphemeralCache:
    """Bounded temporary RAM store — auto-evicts expired & oldest entries (#5, #8)."""

    def __init__(self, ttl_seconds: int = 120, max_entries: int = 2000) -> None:
        self._ttl = ttl_seconds
        self._max_entries = max(1, max_entries)
        self._store: dict[str, SearchSession] = {}
        self._task: Optional[asyncio.Task] = None

    def put(self, user_id: int, query: str, listings: list[Listing]) -> SearchSession:
        now = time.monotonic()
        if len(self._store) >= self._max_entries:
            self.purge_expired()
        while len(self._store) >= self._max_entries:
            oldest_key = min(self._store, key=lambda k: self._store[k].created_at)
            self._store.pop(oldest_key, None)

        search_id = secrets.token_hex(6)
        while search_id in self._store:
            search_id = secrets.token_hex(6)
        session = SearchSession(
            search_id=search_id,
            user_id=user_id,
            query=query,
            listings=listings,
            created_at=now,
            expires_at=now + self._ttl,
        )
        self._store[search_id] = session
        return session

    def get(self, search_id: str) -> Optional[SearchSession]:
        session = self._store.get(search_id)
        if not session:
            return None
        if time.monotonic() >= session.expires_at:
            self._store.pop(search_id, None)
            return None
        return session

    def delete(self, search_id: str) -> None:
        self._store.pop(search_id, None)

    def purge_expired(self) -> int:
        now = time.monotonic()
        expired = [k for k, v in self._store.items() if now >= v.expires_at]
        for k in expired:
            self._store.pop(k, None)
        return len(expired)

    @property
    def active_count(self) -> int:
        self.purge_expired()
        return len(self._store)

    def start_cleanup_loop(self, interval_seconds: int = 30) -> None:
        if not self._task or self._task.done():
            self._task = asyncio.create_task(self._cleanup_worker(interval_seconds))

    async def stop_cleanup_loop(self) -> None:
        if self._task and not self._task.done():
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        self._store.clear()

    async def _cleanup_worker(self, interval_seconds: int) -> None:
        while True:
            await asyncio.sleep(interval_seconds)
            removed = self.purge_expired()
            if removed:
                logger.debug("Auto-cleaned %d expired RAM cache entries.", removed)


# =============================================================================
# 3. QUERY PARSER, MULTI-SERVICE EXTRACTOR, WTB/CHAT FILTER & MULTI-CURRENCY ENGINE
# =============================================================================

STOP_WORDS = {
    "mujhe", "mujhko", "mera", "mere", "chahiye", "chaiye", "chahie", "chye",
    "leni", "lena", "lene", "hai", "hain", "he", "ho", "ka", "ki", "ke", "ko",
    "se", "me", "mein", "par", "pe", "ek", "bhai", "bro", "yaar", "sir", "ji",
    "koi", "kisi", "batao", "do", "dena", "dila", "milega", "milegi", "mil",
    "jayega", "kitne", "kitna", "wala", "wali", "wale", "sasta", "best", "cheap",
    "i", "want", "need", "buy", "buying", "looking", "for", "find", "search",
    "get", "give", "a", "an", "the", "of", "in", "on", "to", "with", "please",
    "pls", "plz", "price", "rate", "cost", "subscription", "sub", "plan",
    "account", "acc", "service", "deal", "deals", "seller", "sellers",
}

DURATION_WORDS = {
    "month", "months", "mo", "m", "year", "years", "yr", "y",
    "day", "days", "week", "weeks",
}

MODIFIER_WORDS = {
    "usa", "us", "uk", "ind", "india", "indian", "global", "intl", "international",
    "fresh", "old", "new", "aged", "bulk", "private", "shared", "personal",
    "pro", "plus", "premium", "vip", "4k", "uhd", "hd", "original", "verified",
    "working", "active", "live", "real", "id", "ids", "number", "num", "otp",
}

TOKEN_ALIASES: dict[str, set[str]] = {
    "chatgpt": {"chatgpt", "gpt", "openai"},
    "gpt": {"chatgpt", "gpt", "openai"},
    "openai": {"chatgpt", "gpt", "openai"},
    "youtube": {"youtube", "yt"},
    "yt": {"youtube", "yt"},
    "netflix": {"netflix", "nf"},
    "nf": {"netflix", "nf"},
    "spotify": {"spotify", "spot", "sp"},
    "spot": {"spotify", "spot", "sp"},
    "sp": {"spotify", "spot", "sp"},
    "prime": {"prime", "amazon", "amzn"},
    "amazon": {"prime", "amazon", "amzn"},
    "amzn": {"prime", "amazon", "amzn"},
    "canva": {"canva", "canvapro"},
    "capcut": {"capcut", "capcutpro"},
    "crunchyroll": {"crunchyroll", "crunchy"},
    "crunchy": {"crunchyroll", "crunchy"},
    "hotstar": {"hotstar", "jiohotstar", "disney"},
    "disney": {"disney", "hotstar", "jiohotstar"},
    "perplexity": {"perplexity", "pplx"},
    "pplx": {"perplexity", "pplx"},
    "claude": {"claude", "anthropic"},
    "whatsapp": {"whatsapp", "wapp", "wa"},
    "wapp": {"whatsapp", "wapp", "wa"},
    "wa": {"whatsapp", "wapp", "wa"},
    "telegram": {"telegram", "tg"},
    "tg": {"telegram", "tg"},
    "instagram": {"instagram", "insta", "ig"},
    "insta": {"instagram", "insta", "ig"},
    "ig": {"instagram", "insta", "ig"},
    "premium": {"premium", "prem"},
    "prem": {"premium", "prem"},
    "4k": {"4k", "uhd"},
    "uhd": {"4k", "uhd"},
    "usa": {"usa", "us"},
    "us": {"usa", "us"},
    "1m": {"1m", "1 month", "1month", "one month", "monthly", "30 days", "30d"},
    "1month": {"1m", "1 month", "1month", "one month", "monthly", "30 days", "30d"},
    "3m": {"3m", "3 month", "3 months", "3month", "3months"},
    "6m": {"6m", "6 month", "6 months", "6month", "6months"},
    "1y": {"1y", "1 year", "1year", "yearly", "annual", "12m", "12 months"},
    "1year": {"1y", "1 year", "1year", "yearly", "annual", "12m", "12 months"},
}

# Expanded marketplace shorthands & singular/plural alias groups
_EXTRA_ALIAS_GROUPS: list[set[str]] = [
    {"whatsapp", "wapp", "wa", "wp"},
    {"telegram", "tg", "tele"},
    {"instagram", "insta", "ig"},
    {"account", "accounts", "acc", "accs", "acct", "accts", "id", "ids"},
    {"ban", "bans", "banning", "removal", "removals", "takedown", "takedowns"},
    {"unban", "unbans", "recovery", "recoveries", "recover"},
    {"tiktok", "tt"},
    {"facebook", "fb"},
    {"discord", "dc"},
    {"snapchat", "snap"},
    {"twitter", "twt"},
    {"gmail", "mail", "email"},
    {"aged", "old"},
    {"fresh", "new"},
]
for _grp in _EXTRA_ALIAS_GROUPS:
    _merged = set(_grp)
    for _tok in _grp:
        if _tok in TOKEN_ALIASES:
            _merged |= TOKEN_ALIASES[_tok]
    for _tok in _merged:
        TOKEN_ALIASES[_tok] = set(_merged)

# Approximate INR conversion rates used ONLY for cross-currency Low -> High sorting.
# Cards ALWAYS display the seller's original currency & amount.
CURRENCY_INFO: dict[str, tuple[str, bool, float]] = {
    "INR": ("₹", True, 1.0),
    "USD": ("$", True, USD_TO_INR_RATE),
    "USDT": ("USDT", False, USD_TO_INR_RATE),
    "USDC": ("USDC", False, USD_TO_INR_RATE),
    "EUR": ("€", True, 93.0),
    "GBP": ("£", True, 109.0),
    "AED": ("AED", False, 23.4),
    "SAR": ("SAR", False, 22.9),
    "QAR": ("QAR", False, 23.6),
    "KWD": ("KWD", False, 280.0),
    "OMR": ("OMR", False, 223.0),
    "BHD": ("BHD", False, 228.0),
    "PKR": ("PKR", False, 0.31),
    "BDT": ("৳", True, 0.72),
    "NPR": ("NPR", False, 0.625),
    "LKR": ("LKR", False, 0.29),
    "TRY": ("₺", True, 2.45),
    "RUB": ("₽", True, 0.90),
    "UAH": ("₴", True, 2.05),
    "NGN": ("₦", True, 0.055),
    "IDR": ("IDR", False, 0.0054),
    "PHP": ("₱", True, 1.48),
    "BRL": ("R$", True, 14.8),
    "CAD": ("CAD", False, 60.5),
    "AUD": ("AUD", False, 54.0),
    "SGD": ("SGD", False, 64.0),
    "MYR": ("MYR", False, 19.4),
    "THB": ("฿", True, 2.50),
    "VND": ("₫", True, 0.0034),
    "JPY": ("¥", True, 0.56),
    "CNY": ("CNY", False, 11.8),
    "KRW": ("₩", True, 0.060),
    "EGP": ("EGP", False, 1.72),
    "PLN": ("PLN", False, 21.5),
    "ZAR": ("ZAR", False, 4.6),
    "MXN": ("MXN", False, 4.2),
    "STARS": ("⭐", False, 1.60),
    "TON": ("TON", False, 300.0),
    "LTC": ("LTC", False, 8000.0),
    "TRX": ("TRX", False, 20.0),
    "SOL": ("SOL", False, 15000.0),
    "BNB": ("BNB", False, 55000.0),
    "ETH": ("ETH", False, 260000.0),
    "BTC": ("BTC", False, 8000000.0),
    "DOGE": ("DOGE", False, 25.0),
}

SYMBOL_TO_CODE: dict[str, str] = {
    "₹": "INR", "rs": "INR", "rs.": "INR", "rupee": "INR", "rupees": "INR", "/-": "INR", "inr": "INR",
    "r$": "BRL", "brl": "BRL", "$": "USD", "usd": "USD", "usdt": "USDT", "usdc": "USDC",
    "€": "EUR", "eur": "EUR", "£": "GBP", "gbp": "GBP",
    "৳": "BDT", "bdt": "BDT", "tk": "BDT", "taka": "BDT",
    "₺": "TRY", "try": "TRY", "tl": "TRY", "₽": "RUB", "rub": "RUB",
    "₴": "UAH", "uah": "UAH", "₦": "NGN", "ngn": "NGN",
    "₱": "PHP", "php": "PHP", "฿": "THB", "thb": "THB",
    "₫": "VND", "vnd": "VND", "¥": "JPY", "jpy": "JPY",
    "cny": "CNY", "rmb": "CNY", "₩": "KRW", "krw": "KRW",
    "rp": "IDR", "idr": "IDR", "dhs": "AED", "aed": "AED",
    "sar": "SAR", "qar": "QAR", "kwd": "KWD", "omr": "OMR", "bhd": "BHD",
    "pkr": "PKR", "npr": "NPR", "lkr": "LKR", "cad": "CAD", "aud": "AUD",
    "sgd": "SGD", "myr": "MYR", "rm": "MYR", "egp": "EGP", "pln": "PLN",
    "zar": "ZAR", "mxn": "MXN",
    "⭐": "STARS", "🌟": "STARS", "star": "STARS", "stars": "STARS", "xtr": "STARS",
    "ton": "TON", "ltc": "LTC", "trx": "TRX", "sol": "SOL",
    "bnb": "BNB", "eth": "ETH", "btc": "BTC", "doge": "DOGE",
}

_AMT = r"(\d{1,3}(?:,\d{3})+|\d{1,7}(?:\.\d{1,6})?)(k)?"

_SUFFIX_CODES = (
    r"usdt|usdc|usd|inr|rs\.?|rupees?|pkr|bdt|taka|tk|npr|lkr|eur|gbp|aed|dhs|sar|qar|kwd|omr|bhd|"
    r"try|tl|rub|uah|ngn|idr|php|brl|cad|aud|sgd|myr|rm|thb|vnd|jpy|cny|rmb|krw|"
    r"egp|pln|zar|mxn|stars?|xtr|ton|ltc|trx|sol|bnb|eth|btc|doge"
)
_PREFIX_CODES = (
    r"usdt|usdc|usd|inr|pkr|bdt|npr|lkr|eur|gbp|aed|dhs|sar|qar|kwd|omr|bhd|"
    r"rub|uah|ngn|idr|rp|php|brl|cad|aud|sgd|myr|rm|thb|vnd|jpy|cny|rmb|krw|"
    r"egp|pln|zar|mxn|xtr|ton|ltc|trx|sol|bnb|eth|btc|doge"
)
_SYMBOLS = r"R\$|₹|\$|€|£|৳|₺|₽|₴|₦|₱|฿|₫|¥|₩|⭐|🌟"

SUFFIX_PRICE_RE = re.compile(
    rf"(?<![a-zA-Z0-9.]){_AMT}\s*(?:({_SYMBOLS}|/-)|({_SUFFIX_CODES})\b)",
    re.IGNORECASE,
)
PREFIX_PRICE_RE = re.compile(
    rf"(?:({_SYMBOLS})|\b({_PREFIX_CODES})\b)\s*{_AMT}(?![a-zA-Z0-9.])",
    re.IGNORECASE,
)
RS_PREFIX_RE = re.compile(
    rf"\brs\.?\s*{_AMT}(?!\s*(?:pkr|npr|lkr)\b)(?![a-zA-Z0-9.])",
    re.IGNORECASE,
)
GENERIC_PRICE_RE = re.compile(
    r"(?:@|price[:\s-]+|rate[:\s-]+)\s*(\d{2,5}(?:\.\d{1,2})?)\b",
    re.IGNORECASE,
)

# --- Strict Username Extraction (@mention / t.me link, ignoring emails & reserved paths) ---
MENTION_RE = re.compile(r"(?<![a-zA-Z0-9._%+-])@([a-zA-Z][a-zA-Z0-9_]{3,31})\b")
TME_LINK_RE = re.compile(
    r"(?:https?://)?(?:www\.)?(?:t\.me|telegram\.me)/([a-zA-Z][a-zA-Z0-9_]{3,31})\b",
    re.IGNORECASE,
)
CONTACT_CONTEXT_RE = re.compile(
    r"(?:dm|pm|inbox|contact|buy|order|msg|ping|seller|owner|deal|here|fast|to)\W{0,8}$",
    re.IGNORECASE,
)
RESERVED_TME_PATHS = {
    "joinchat", "addstickers", "addemoji", "share", "proxy", "socks",
    "boost", "addlist", "setlanguage", "login", "iv", "s", "c",
}

TOKEN_RE = re.compile(r"[a-zA-Z0-9]+")
# Strips list bullets, emojis & numbered prefixes like "1. " or "2) " WITHOUT stripping "1 Month"
LEADING_BULLET_RE = re.compile(
    r"^(?:\s*(?:\d+[.)]\s+|[•●▪▫▸▹➤➢➣➔➜➡\-–—*+#|~`✨🔥⚡💥⭐🌟✅💎🛒📌📍🔹🔸🤖🎬🎵🎨]+\s*))+"
)

# Words that typically appear on a continuation/plan sub-line under a product header
SUBLINE_PLAN_RE = re.compile(
    r"\b(?:\d+\s*(?:m|mo|month|months|y|yr|year|years|d|day|days|w|week|weeks)|"
    r"monthly|yearly|annual|weekly|lifetime|price|rate|cost|only|just|private|shared|"
    r"personal|slot|screen|profile|upgrade|renewal|on\s+your\s+mail|own\s+mail|fresh|"
    r"instant|delivery|warranty|stock|available|working)\b",
    re.IGNORECASE,
)

# --- Strict WTB / Buyer & Normal Group Chat Auto-Filter (Hindi, Hinglish & English) ---
SELLER_SAFE_PHRASES_RE = re.compile(
    r"(?:"
    r"\b(?:jisko\s+chah?i?ye|jise\s+chah?i?ye|agar\s+chah?i?ye|kisi\s+ko\s+chah?i?ye|"
    r"chah?i?y?e\s+(?:to|toh|ho\s+to)\s+(?:dm|pm|inbox|msg|contact)|"
    r"len[aei]\s+(?:ho\s+)?(?:to|toh)\s+(?:dm|pm|inbox|msg|contact)|"
    r"buy\s+karna\s+(?:ho\s+)?(?:to|toh)\s+(?:dm|pm|inbox)|"
    r"if\s+(?:you|u)\s+(?:need|want)|no\s+(?:\w+\s+)?needed|not\s+needed|"
    r"(?:dm|pm|inbox)\s+(?:me\s+)?(?:to|for)\s+(?:buy|order|purchase|price|rate|details|deals?)|"
    r"need\s+(?:bulk\s+)?buyers?|looking\s+for\s+(?:bulk\s+)?buyers?)\b"
    r"|जिसको\s+चाहिए|जिसे\s+चाहिए|किसी\s+को\s+चाहिए|अगर\s+चाहिए|चाहिए\s+तो\s*(?:dm|pm|मैसेज)"
    r")",
    re.IGNORECASE,
)

HARD_WTB_RE = re.compile(
    r"(?:"
    r"\b(?:wtb|want\s+to\s+buy|looking\s+to\s+buy|wanna\s+buy|"
    r"need\s+(?:a\s+)?(?:trusted\s+)?(?:seller|dealer|supplier|vendor)|"
    r"anyone\s+(?:selling|have|has|got|deals?|provides?)|"
    r"who\s+(?:is\s+selling|sells|has)|"
    r"koi\b.{0,35}\b(?:sell|bech|de|dila|dilwa)\s*(?:kar\s+raha|raha|sakta|dega|do)?|"
    r"(?:mujhe|mjhe|merko|mereko|mujhko)\b.{0,45}\b(?:chahiye|chaiye|chahie|chiye|chye|chaheye|lena|leni|lene|do|dila|dilwa))\b"
    r"|(?:मुझे|मुझको|हमको|मेरेको)\s*.{0,45}(?:चाहिए|चाहिये|लेना\s+है|लेनी\s+है|खरीदना\s+है|दिला\s+दो|दे\s+दो)"
    r"|(?:किसी\s+के\s+पास|कोई\s+(?:बेच|दे\s+सकता|दिला))"
    r")",
    re.IGNORECASE,
)

HARD_WTS_RE = re.compile(
    r"(?:"
    r"\b(?:wts|selling|for\s+sale|on\s+sale|in\s+stock|stock\s+available|available\s+in\s+stock|"
    r"instant\s+delivery|price\s+list|rate\s+list|"
    r"(?:dm|pm|inbox)\s+(?:me\s+)?(?:to|for)\s+(?:buy|order|purchase|price|rate)|"
    r"order\s+now|buy\s+now)\b"
    r"|(?:उपलब्ध\s+है|स्टॉक\s+में|खरीदने\s+के\s+लिए\s+dm|बेच\s+रहा)"
    r")",
    re.IGNORECASE,
)

BUYER_PATTERNS = [
    re.compile(r"\b(?:wtb|buying|need(?:ing)?|looking\s+for|iso)\b", re.IGNORECASE),
    re.compile(r"^\s*lf\b", re.IGNORECASE | re.MULTILINE),
    re.compile(
        r"\b(?:chahiye|chaiye|chahie|chiye|chye|chaheye|lena\s+hai|leni\s+hai|lene\s+hai|"
        r"kharidna\s+hai|buy\s+karna|dila\s+do|dilwa\s+do|de\s+do)\b",
        re.IGNORECASE,
    ),
    re.compile(
        r"(?:चाहिए|चाहिये|लेना\s+है|लेनी\s+है|खरीदना\s+है|मिलेगा\s*क्या|मिलेगा|मिल\s+जाएगा|"
        r"कितने\s+का|रेट\s+क्या|प्राइस\s+क्या|है\s+क्या)",
        re.IGNORECASE,
    ),
    re.compile(
        r"\b(?:anyone\s+(?:selling|have|has|got|deals?)|who\s+(?:is\s+selling|sells|has)|"
        r"kisi\s*ke\s*pa+s|kisi\s+k\s+pas|koi\b.{0,35}\b(?:sell|bech|dega|dila|de\s+sakta)|"
        r"milega|milegi|mil\s+jayega|mil\s+sakta|mil\s+skta|hai\s+kya|h\s+kya)\b",
        re.IGNORECASE,
    ),
    re.compile(
        r"\b(?:my\s+budget|budget\s*(?:is|:|-)?\s*(?:₹|rs|\$|€|£|\d)|"
        r"(?:dm|pm)\s+(?:me\s+)?(?:with\s+)?(?:your\s+)?(?:price|rate|offer|budget)|"
        r"kitne\s+ka\s+(?:hai|milega|padega)|kya\s+(?:rate|price)\s+hai|"
        r"(?:rate|price)\s+kya\s+hai|(?:rate|price)\s+batao)\b",
        re.IGNORECASE,
    ),
    re.compile(r"\b(?:price|rate|available|stock|hai|h)\s*\?", re.IGNORECASE),
    re.compile(r"\b(?:i|me)\s+(?:want|need)\b", re.IGNORECASE),
    re.compile(r"\b(?:mujhe|mjhe|merko|mereko|mujhko)\b", re.IGNORECASE),
]

EXPLICIT_SELLER_CTA_RE = re.compile(
    r"\b(?:restocked|fresh\s+stock|bulk\s+available|trusted\s+seller|"
    r"escrow\s+accepted|mm\s+accepted|dm\s+fast|inbox\s+to\s+buy|grab\s+now|"
    r"slot\s+available|upgrade\s+available|activation\s+available)\b",
    re.IGNORECASE,
)

CONVERSATION_CHATTER_RE = re.compile(
    r"\b(?:i\s+heard|someone\s+said|my\s+friend|is\s+it\s+worth|worth\s+buying|"
    r"should\s+i|does\s+it\s+work|just\s+saw|thinking\s+of\s+buying|"
    r"anyone\s+know|can\s+i\s+get|how\s+much\s+is|review\s+of)\b",
    re.IGNORECASE,
)

SOFT_SELLER_PATTERNS = [EXPLICIT_SELLER_CTA_RE]

SELLER_PATTERNS = [HARD_WTS_RE, EXPLICIT_SELLER_CTA_RE]

CASUAL_QUESTION_RE = re.compile(
    r"(?:"
    r"\b(?:not\s+working|kaam\s+nahi|kam\s+nahi|down\s+hai|ban\s+ho\s+gaya|"
    r"(?<!no\s)(?<!non-)(?<!anti-)banned|"
    r"kaisa\s+hai|kaise\s+(?:use|karu|kare|le)|kyu\s+nahi|error\s+aa\s+raha|"
    r"issue\s+aa\s+raha|problem\s+hai|help\s+me|pls\s+help|anyone\s+help|"
    r"scam\s+hai|scam\s+(?:kar|ho)\s+gaya|scammed|scammer|fake\s+hai)\b"
    r"|(?:काम\s+नहीं|कैसे\s+करें|डाउन\s+है|बैन\s+हो\s+गया)"
    r")",
    re.IGNORECASE,
)

PAST_TENSE_CHATTER_RE = re.compile(
    r"\b(?:"
    r"(?:maine|mene|main|humne)\b.{0,45}\b(?:liya|khareeda|kharida|buy\s+kiya|paid|diya)\s*(?:tha|hai)?|"
    r"(?:liya|khareeda|kharida|mila)\s+tha|"
    r"(?:i|we)\s+(?:bought|paid|lost|got\s+scammed)\b|"
    r"got\s+scammed|scam\s+(?:kar|kr)\s+gaya|paise\s+(?:le\s+kar|lekar)\s+bhag"
    r")\b",
    re.IGNORECASE,
)


def _count_priced_lines(text: str) -> int:
    count = 0
    for line in text.splitlines():
        s = line.strip()
        if len(s) >= 4 and extract_price(s)[0] is not None:
            count += 1
            if count >= 3:
                return count
    return count


def score_offer(text: str, has_item_price: bool) -> int:
    """
    Weighted seller vs buyer/banter scoring:
      - Hard WTB: -100 (instant reject)
      - Soft buyer cues: -45 each
      - Casual complaint / scam / past-tense chatter: -50 to -55
      - Hard WTS: +50 | Item price: +40 | Multi-line catalog (3+ priced lines): +40 | Soft seller cue: +20
    """
    has_explicit_wts = bool(re.search(r"\bwts\b", text, re.IGNORECASE))
    cleaned = SELLER_SAFE_PHRASES_RE.sub(" ", text)

    if HARD_WTB_RE.search(cleaned) and not has_explicit_wts:
        return -100

    score = 0
    buyer_hits = sum(1 for pat in BUYER_PATTERNS if pat.search(cleaned))
    score -= buyer_hits * 45

    has_hard_wts = bool(HARD_WTS_RE.search(text))
    has_soft_seller = any(pat.search(text) for pat in SOFT_SELLER_PATTERNS)
    is_rate_list = _count_priced_lines(text) >= 3

    if CASUAL_QUESTION_RE.search(text) and not (has_hard_wts and is_rate_list):
        score -= 50

    if PAST_TENSE_CHATTER_RE.search(cleaned) and not (has_hard_wts and is_rate_list):
        score -= 55

    if CONVERSATION_CHATTER_RE.search(cleaned) and not (has_hard_wts and is_rate_list):
        score -= 60

    stripped = text.strip()
    if stripped.endswith("?") and len(stripped) < 140 and not has_hard_wts:
        score -= 35

    if has_hard_wts:
        score += 50
    if has_item_price:
        score += 40
    if is_rate_list:
        score += 40
    if has_soft_seller:
        score += 20

    return score


def is_buyer_message(text: str) -> bool:
    """Fast buyer / WTB rejection before heavy extraction."""
    has_explicit_wts = bool(re.search(r"\bwts\b", text, re.IGNORECASE))
    cleaned = SELLER_SAFE_PHRASES_RE.sub(" ", text)

    if HARD_WTB_RE.search(cleaned) and not has_explicit_wts:
        return True

    buyer_hits = sum(1 for pat in BUYER_PATTERNS if pat.search(cleaned))
    if buyer_hits == 0:
        return False

    has_hard_wts = bool(HARD_WTS_RE.search(text))
    if has_hard_wts and buyer_hits == 1 and _count_priced_lines(text) >= 2:
        return False

    return score_offer(text, has_item_price=False) < 0


def has_seller_offer_signal(text: str, has_item_price: bool) -> bool:
    """
    Publish only explicit seller-authorized offers (#11):
      - Explicit HARD_WTS_RE, OR
      - Structured multi-line rate list (3+ priced lines), OR
      - Explicit commercial CTA paired with a verified item price (and no hearsay/chatter).
    """
    has_hard_wts = bool(HARD_WTS_RE.search(text))
    has_explicit_cta = bool(EXPLICIT_SELLER_CTA_RE.search(text))
    is_rate_list = _count_priced_lines(text) >= 3
    if CONVERSATION_CHATTER_RE.search(text) and not (has_hard_wts or is_rate_list):
        return False
    if not (has_hard_wts or is_rate_list or (has_explicit_cta and has_item_price)):
        return False
    return score_offer(text, has_item_price=has_item_price) >= 20


def parse_user_query(raw_query: str) -> tuple[str, list[str]]:
    """
    Turns rough Hinglish/English input into:
      1) tg_query: primary keyword for Telegram server search (high recall)
      2) match_tokens: normalized tokens for service filtering & relevance scoring
    """
    cleaned = raw_query.strip().lower()
    normalized = re.sub(r"\b(\d+)\s*(?:month|months|mo)\b", r"\1m", cleaned)
    normalized = re.sub(r"\b(\d+)\s*(?:year|years|yr)\b", r"\1y", normalized)

    tokens = TOKEN_RE.findall(normalized)
    meaningful = [t for t in tokens if t not in STOP_WORDS]

    if not meaningful:
        meaningful = [t for t in tokens if len(t) > 1]

    if not meaningful:
        unicode_words = [w for w in re.findall(r"\w+", cleaned) if len(w) >= 2]
        if not unicode_words:
            return "", []
        meaningful = unicode_words

    product_tokens = [
        t for t in meaningful
        if not t.isdigit()
        and t not in DURATION_WORDS
        and not re.fullmatch(r"\d+[mywd]", t)
    ]

    specific_product = [t for t in product_tokens if t not in MODIFIER_WORDS]
    if specific_product:
        tg_query = specific_product[0]
    elif product_tokens:
        tg_query = product_tokens[0]
    else:
        tg_query = meaningful[0]
    return tg_query, meaningful


def _token_in_text(lower_text: str, token: str) -> bool:
    variants = set(TOKEN_ALIASES.get(token) or {token})
    if len(token) >= 4 and token.endswith('s') and not token.endswith('ss'):
        stem = token[:-1]
        variants.add(stem)
        if stem in TOKEN_ALIASES:
            variants |= TOKEN_ALIASES[stem]
    for v in variants:
        if len(v) <= 4 or " " in v:
            if re.search(rf"(?<![a-z0-9]){re.escape(v)}(?![a-z0-9])", lower_text):
                return True
        else:
            if v in lower_text:
                return True

    # Word-level fuzzy typo fallback for 5+ char product tokens (e.g. netflx, chatgtp, spotfy)
    if _rf_fuzz is not None and not token.isdigit() and not re.fullmatch(r"\d+[mywd]", token):
        long_variants = [v for v in variants if len(v) >= 5 and " " not in v]
        if long_variants:
            words = TOKEN_RE.findall(lower_text)
            for v in long_variants:
                v_len = len(v)
                for w in words:
                    if len(w) >= 4 and abs(len(w) - v_len) <= 2:
                        if _rf_fuzz.ratio(v, w) >= 85.0:
                            return True
    return False


def compute_relevance(text: str, match_tokens: list[str]) -> int:
    lower = text.lower()
    score = 0
    for token in match_tokens:
        if _token_in_text(lower, token):
            score += 2 if not re.fullmatch(r"\d+[mywd]?", token) else 1
    return score


def _format_amount(value: float, raw_has_k: bool = False) -> str:
    if raw_has_k and value >= 1000:
        k_val = value / 1000.0
        return f"{int(k_val)}k" if k_val.is_integer() else f"{round(k_val, 2)}k"
    if value >= 1 and value.is_integer():
        return str(int(value))
    if value >= 1:
        return f"{value:.2f}".rstrip("0").rstrip(".")
    return f"{value:.6f}".rstrip("0").rstrip(".")


def _build_price_result(
    raw_num: str,
    has_k: bool,
    raw_token: str,
    full_text: str,
    match_end: int,
) -> Optional[tuple[str, float]]:
    code = SYMBOL_TO_CODE.get(raw_token.lower())
    if not code or code not in CURRENCY_INFO:
        return None

    try:
        value = float(raw_num.replace(",", ""))
    except ValueError:
        return None

    if has_k:
        value *= 1000.0
    if value <= 0:
        return None

    if code == "STARS" and raw_token.lower() in ("star", "stars"):
        trailing = full_text[match_end : match_end + 20].lower()
        if value <= 5 or re.match(r"^\s*(?:rating|review|seller|vouch|service)", trailing):
            return None

    if re.match(r"^\s*=", full_text[match_end : match_end + 8]):
        return None

    label, is_prefix, inr_rate = CURRENCY_INFO[code]
    inr_equiv = value * inr_rate

    if inr_equiv < 1.0 or inr_equiv > 500000.0:
        return None

    amt_str = _format_amount(value, raw_has_k=has_k)
    display = f"{label}{amt_str}" if is_prefix else f"{amt_str} {label}"
    return display, inr_equiv


def extract_price(text: str) -> tuple[Optional[str], Optional[float]]:
    """
    Detects price in ANY supported fiat/crypto/Stars currency.
    Returns (display_text_in_original_currency, normalized_inr_sort_value).
    """
    candidates: list[tuple[int, int, str, float]] = []

    for m in SUFFIX_PRICE_RE.finditer(text):
        token = m.group(3) or m.group(4)
        res = _build_price_result(m.group(1), bool(m.group(2)), token, text, m.end())
        if res:
            candidates.append((0, m.start(), res[0], res[1]))

    for m in PREFIX_PRICE_RE.finditer(text):
        token = m.group(1) or m.group(2)
        res = _build_price_result(m.group(3), bool(m.group(4)), token, text, m.end())
        if res:
            candidates.append((0, m.start(), res[0], res[1]))

    if candidates:
        candidates.sort(key=lambda item: (item[0], item[1]))
        _, _, display, sort_val = candidates[0]
        return display, sort_val

    for m in RS_PREFIX_RE.finditer(text):
        res = _build_price_result(m.group(1), bool(m.group(2)), "rs", text, m.end())
        if res:
            return res

    for m in GENERIC_PRICE_RE.finditer(text):
        try:
            value = float(m.group(1))
        except ValueError:
            continue
        if value <= 0 or value > 50000 or (2020 <= value <= 2035):
            continue
        return f"₹{_format_amount(value)}", value

    return None, None


def _count_distinct_prices(text: str) -> int:
    """Counts distinct normalized prices in a single segment to detect ambiguous multi-price lines (#3)."""
    found: set[tuple[str, float]] = set()
    for m in SUFFIX_PRICE_RE.finditer(text):
        token = m.group(3) or m.group(4)
        res = _build_price_result(m.group(1), bool(m.group(2)), token, text, m.end())
        if res:
            found.add((res[0], round(res[1], 2)))
    for m in PREFIX_PRICE_RE.finditer(text):
        token = m.group(1) or m.group(2)
        res = _build_price_result(m.group(3), bool(m.group(4)), token, text, m.end())
        if res:
            found.add((res[0], round(res[1], 2)))
    for m in RS_PREFIX_RE.finditer(text):
        res = _build_price_result(m.group(1), bool(m.group(2)), "rs", text, m.end())
        if res:
            found.add((res[0], round(res[1], 2)))
    return len(found)


def extract_username_from_text(text: str) -> Optional[str]:
    """
    Extracts seller's @username or t.me/username mentioned in the message text.
    Prioritizes usernames near contact cues ('DM @user') and non-bot handles.
    """
    candidates: list[tuple[int, int, int, str]] = []

    for m in MENTION_RE.finditer(text):
        uname = m.group(1)
        prefix = text[max(0, m.start() - 25) : m.start()]
        has_contact_cue = 0 if CONTACT_CONTEXT_RE.search(prefix) else 1
        is_bot_handle = 1 if uname.lower().endswith("bot") else 0
        candidates.append((has_contact_cue, is_bot_handle, m.start(), uname))

    for m in TME_LINK_RE.finditer(text):
        uname = m.group(1)
        if uname.lower() in RESERVED_TME_PATHS:
            continue
        prefix = text[max(0, m.start() - 25) : m.start()]
        has_contact_cue = 0 if CONTACT_CONTEXT_RE.search(prefix) else 1
        is_bot_handle = 1 if uname.lower().endswith("bot") else 0
        candidates.append((has_contact_cue, is_bot_handle, m.start(), uname))

    if not candidates:
        return None

    candidates.sort(key=lambda item: (item[0], item[1], item[2]))
    return candidates[0][3]


def resolve_seller_username(msg: Message, text: str) -> Optional[str]:
    """
    Strict username resolution order:
      1. Mentioned @username / t.me link inside message text
      2. Sender profile username (from_user.username or sender_chat.username)
      3. None -> caller MUST ignore/skip this listing
    """
    text_uname = extract_username_from_text(text)
    if text_uname:
        return text_uname

    if getattr(msg, "from_user", None) and getattr(msg.from_user, "username", None):
        return msg.from_user.username

    if getattr(msg, "sender_chat", None) and getattr(msg.sender_chat, "username", None):
        return msg.sender_chat.username

    return None


def _clean_line_text(line: str) -> str:
    cleaned = LEADING_BULLET_RE.sub("", line).strip()
    cleaned = re.sub(r"\s+", " ", cleaned)
    return cleaned or line.strip()


def clean_snippet(text: str, max_len: int = 140) -> str:
    compact = re.sub(r"\s+", " ", text).strip()
    return compact if len(compact) <= max_len else compact[: max_len - 1].rstrip() + "…"


def _split_into_service_segments(text: str) -> list[str]:
    """
    Splits a post into logical service lines.
    Also splits single-line pipe menus like 'Netflix ₹140 | ChatGPT ₹250 | Canva ₹99'
    ONLY when 2+ segments on that line carry separate prices.
    """
    segments: list[str] = []
    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line:
            continue
        split_done = False
        for sep in ("|", ";", ","):
            if sep in line:
                parts = [p.strip() for p in line.split(sep) if p.strip()]
                priced_parts = sum(1 for p in parts if extract_price(p)[0] is not None)
                if len(parts) >= 2 and priced_parts >= 2:
                    segments.extend(parts)
                    split_done = True
                    break
        if split_done:
            continue
        segments.append(line)
    return segments


def _is_continuation_subline(line: str) -> bool:
    """
    Detects whether a line following a product header (e.g. '🤖 ChatGPT Plus')
    is a plan/price sub-line ('1 Month - ₹250', 'Price: $3') rather than another product.
    """
    price_disp, _ = extract_price(line)
    if price_disp is None:
        return False
    if SUBLINE_PLAN_RE.search(line):
        return True
    alpha_words = re.findall(r"[a-zA-Z]+", line)
    return len(alpha_words) <= 2


def extract_matching_service(
    text: str,
    match_tokens: list[str],
) -> Optional[tuple[str, Optional[str], Optional[float], int]]:
    """
    Filters multi-service seller posts to extract ONLY the item(s) the user searched for,
    along with that specific item's price. Verifies modifier tokens (e.g. usa, 4k, pro)
    against the matched segment + its immediate heading/subline context (never unrelated lines).
    """
    if not match_tokens:
        return None

    segments = _split_into_service_segments(text)
    if not segments:
        return None

    core_tokens = [
        t for t in match_tokens
        if not t.isdigit()
        and t not in DURATION_WORDS
        and not re.fullmatch(r"\d+[mywd]", t)
    ]
    specific_core = [t for t in core_tokens if t not in MODIFIER_WORDS]
    modifier_core = [t for t in core_tokens if t in MODIFIER_WORDS]
    primary_token = specific_core[0] if specific_core else (core_tokens[0] if core_tokens else match_tokens[0])
    duration_tokens = [t for t in match_tokens if re.fullmatch(r"\d+[mywd]", t)]

    required_seg_tokens = specific_core if specific_core else [primary_token]
    matched_indices = [
        idx for idx, seg in enumerate(segments)
        if all(_token_in_text(seg.lower(), rt) for rt in required_seg_tokens)
    ]
    if not matched_indices:
        return None

    candidates: list[tuple[int, float, str, Optional[str], Optional[float]]] = []

    for idx in matched_indices:
        seg = segments[idx]
        # Immediate heading context (only if previous line is an unpriced heading)
        heading_ctx = ""
        if idx > 0 and extract_price(segments[idx - 1])[0] is None and len(segments[idx - 1]) <= 70:
            heading_ctx = segments[idx - 1]

        p_disp, p_val = extract_price(seg)
        # #3: If a single segment carries 2+ distinct prices, price is ambiguous -> Price not specified
        if p_disp is not None and _count_distinct_prices(seg) > 1:
            p_disp, p_val = None, None

        if p_disp is not None and p_val is not None:
            local_ctx = f"{heading_ctx} {seg}".lower()
            if modifier_core and not all(_token_in_text(local_ctx, mt) for mt in modifier_core):
                continue
            clean_item = _clean_line_text(seg)
            rel = compute_relevance(local_ctx, match_tokens)
            candidates.append((rel, p_val, clean_item, p_disp, p_val))
            continue

        # No price on this line: check following continuation/plan sub-lines under this heading
        sublines: list[tuple[int, int, float, str, str, float]] = []
        for look_idx in range(idx + 1, min(len(segments), idx + 6)):
            nxt = segments[look_idx]
            nxt_lower = nxt.lower()
            if _token_in_text(nxt_lower, primary_token) and extract_price(nxt)[0] is None:
                break
            if _is_continuation_subline(nxt):
                sp_disp, sp_val = extract_price(nxt)
                if sp_disp is not None and sp_val is not None:
                    local_ctx = f"{heading_ctx} {seg} {nxt}".lower()
                    if modifier_core and not all(_token_in_text(local_ctx, mt) for mt in modifier_core):
                        continue
                    mod_hit = sum(1 for mt in modifier_core if _token_in_text(nxt_lower, mt))
                    dur_hit = sum(1 for dt in duration_tokens if _token_in_text(nxt_lower, dt))
                    sublines.append((mod_hit, dur_hit, sp_val, _clean_line_text(nxt), sp_disp, sp_val))
            else:
                if extract_price(nxt)[0] is None and SUBLINE_PLAN_RE.search(nxt) and len(nxt) <= 45:
                    continue
                break

        if sublines:
            sublines.sort(key=lambda item: (-item[0], -item[1], item[2]))
            _, _, _, best_sub, sp_disp, sp_val = sublines[0]
            combined = f"{_clean_line_text(seg)} — {best_sub}"
            rel = compute_relevance(f"{heading_ctx} {combined}".lower(), match_tokens)
            candidates.append((rel, sp_val, combined, sp_disp, sp_val))
        else:
            local_ctx = f"{heading_ctx} {seg}".lower()
            if modifier_core and not all(_token_in_text(local_ctx, mt) for mt in modifier_core):
                continue
            clean_item = _clean_line_text(seg)
            rel = compute_relevance(local_ctx, match_tokens)
            candidates.append((rel, float("inf"), clean_item, None, None))

    if not candidates:
        return None

    candidates.sort(key=lambda item: (-item[0], 0 if item[3] is not None else 1, item[1]))
    best_rel, _, best_text, best_price_disp, best_price_val = candidates[0]

    return clean_snippet(best_text, max_len=130), best_price_disp, best_price_val, best_rel


def _text_fingerprint(text: str) -> str:
    normalized = re.sub(r"[^a-z0-9]+", "", text.lower())
    return hashlib.sha1(normalized[:180].encode("utf-8")).hexdigest()


def deduplicate_and_rank(listings: list[Listing]) -> list[Listing]:
    """
    Deduplicates identical reposts/bumps from the SAME seller while preserving:
      - Distinct sellers even when offer text is similar or identical (#9)
      - Distinct plans/prices from the same seller (#9)
    Prefers the newest priced offer when the same seller reposts the exact same listing.
    """
    ordered = sorted(
        listings,
        key=lambda item: (
            0 if item.price_value is not None else 1,
            -item.posted_at.timestamp(),
        ),
    )

    seen_exact: set[tuple[str, str, str]] = set()
    seen_seller_fp: set[tuple[str, str]] = set()
    unique: list[Listing] = []

    for item in ordered:
        fp = _text_fingerprint(item.snippet)
        uname_key = (item.username or "").strip().lower()
        seller_keys = []
        if item.seller_id > 0:
            seller_keys.append(f"id:{item.seller_id}")
        if uname_key:
            seller_keys.append(f"u:{uname_key}")
        if not seller_keys:
            seller_keys.append("anon")

        price_key = (
            f"v:{round(item.price_value, 2)}"
            if item.price_value is not None
            else ((item.price_text or "").strip().lower() or "unpriced")
        )

        # Duplicate if same seller reposted exact same snippet+price, or unpriced bump of priced snippet
        is_dup = False
        for sk in seller_keys:
            if (sk, fp, price_key) in seen_exact:
                is_dup = True
                break
            if price_key == "unpriced" and (sk, fp) in seen_seller_fp:
                is_dup = True
                break
        if is_dup:
            continue

        for sk in seller_keys:
            seen_exact.add((sk, fp, price_key))
            seen_seller_fp.add((sk, fp))
        unique.append(item)

    unique.sort(
        key=lambda x: (
            0 if x.price_value is not None else 1,
            x.price_value if x.price_value is not None else float("inf"),
            -x.relevance_score,
            -x.posted_at.timestamp(),
        )
    )
    return unique


def _get_owner_alert_ids() -> list[int]:
    explicit = _parse_admin_ids(os.getenv("OWNER_ID") or "")
    return explicit if explicit else list(ADMIN_IDS)


def _parse_duration_seconds(raw: Optional[str], default: float = 60.0) -> float:
    if not raw:
        return default
    text = str(raw).strip().lower()
    try:
        return max(1.0, float(text))
    except ValueError:
        pass
    total = 0.0
    matched = False
    for val, unit in re.findall(r"(\d+(?:\.\d+)?)\s*(ms|s|m|h|d)", text):
        matched = True
        num = float(val)
        if unit == "ms":
            total += num / 1000.0
        elif unit == "s":
            total += num
        elif unit == "m":
            total += num * 60.0
        elif unit == "h":
            total += num * 3600.0
        elif unit == "d":
            total += num * 86400.0
    return max(1.0, total) if matched else default


class OwnerAlertManager:
    """Sends rate-limited, loop-safe error and AI quota alerts to Owner/Admin DMs."""

    def __init__(self) -> None:
        self._bot: Optional[Client] = None
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._lock = threading.Lock()
        self._last_sent: dict[str, float] = {}
        self._active = False

    def attach(self, bot: Client, loop: asyncio.AbstractEventLoop) -> None:
        self._bot = bot
        self._loop = loop
        self._active = True

    def detach(self) -> None:
        self._active = False
        self._bot = None
        self._loop = None

    def _should_send(self, key: str, cooldown: int) -> bool:
        now = time.monotonic()
        with self._lock:
            last = self._last_sent.get(key, 0.0)
            if cooldown > 0 and (now - last) < cooldown:
                return False
            self._last_sent[key] = now
            if len(self._last_sent) > 200:
                cutoff = now - 3600
                self._last_sent = {k: v for k, v in self._last_sent.items() if v >= cutoff}
            return True

    def notify(
        self,
        key: str,
        title: str,
        body: str,
        *,
        cooldown_seconds: Optional[int] = None,
    ) -> bool:
        if not self._active or self._bot is None or self._loop is None:
            return False
        recipients = _get_owner_alert_ids()
        if not recipients:
            return False
        cd = OWNER_ALERT_COOLDOWN_SECONDS if cooldown_seconds is None else cooldown_seconds
        if not self._should_send(key, cd):
            return False

        ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
        safe_title = html.escape(title)
        safe_body = html.escape(body.strip()[:3200])
        msg_text = f"🚨 <b>{safe_title}</b>\n🕒 <code>{ts}</code>\n\n<pre>{safe_body}</pre>"

        try:
            running_loop = asyncio.get_running_loop()
        except RuntimeError:
            running_loop = None

        if running_loop is self._loop:
            self._loop.create_task(self._deliver(recipients, msg_text))
        else:
            try:
                self._loop.call_soon_threadsafe(
                    self._loop.create_task, self._deliver(recipients, msg_text)
                )
            except RuntimeError:
                return False
        return True

    async def send_direct(self, title: str, body: str) -> None:
        if self._bot is None:
            return
        recipients = _get_owner_alert_ids()
        if not recipients:
            return
        ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
        msg_text = (
            f"🚨 <b>{html.escape(title)}</b>\n"
            f"🕒 <code>{ts}</code>\n\n"
            f"<pre>{html.escape(body.strip()[:3200])}</pre>"
        )
        await self._deliver(recipients, msg_text)

    async def _deliver(self, recipients: list[int], html_text: str) -> None:
        bot = self._bot
        if bot is None:
            return
        for uid in recipients:
            try:
                await bot.send_message(
                    uid,
                    html_text,
                    parse_mode=_AlertParseMode.HTML,
                    disable_web_page_preview=True,
                )
            except Exception as exc:
                # Never call logger.error here to prevent recursive alert loops
                print(f"[OwnerAlertManager] Failed sending DM to {uid}: {exc}", flush=True)


class OwnerErrorLogHandler(logging.Handler):
    """Forwards ERROR/CRITICAL logger records to OwnerAlertManager."""

    def __init__(self, manager: OwnerAlertManager) -> None:
        super().__init__(level=logging.ERROR)
        self._manager = manager

    def emit(self, record: logging.LogRecord) -> None:
        try:
            if getattr(record, "_skip_owner_alert", False):
                return
            msg = record.getMessage()
            details = f"[{record.levelname}] {record.name}:{record.lineno}\n{msg}"
            if record.exc_info:
                tb = "".join(traceback.format_exception(*record.exc_info))
                details = f"{details}\n\n{tb}"
            sig = f"log:{record.name}:{record.lineno}:{msg[:80]}"
            self._manager.notify(
                sig,
                f"ScoutRateBot {record.levelname}",
                details,
            )
        except Exception:
            pass


class AIJudgeMonitor:
    """
    Tracks live Groq/OpenAI rate-limit headers, handles automatic multi-model/key failover,
    notifies Owner on low quota or 429 exhaustion, and guarantees zero user-facing errors.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._targets: list[dict] = []
        self._stats: dict[str, dict] = {}
        self.total_calls = 0
        self.total_success = 0
        self.total_failovers = 0
        self.total_local_fallbacks = 0
        self.total_tokens_used = 0
        self.last_active_model: str = AI_MODEL
        self.last_latency_ms: int = 0
        self.last_call_at: Optional[float] = None
        self.reload_targets()

    def reload_targets(self) -> None:
        targets: list[dict] = []
        seen: set[tuple[str, str, str]] = set()

        def _add(role: str, base_url: str, api_key: str, model: str) -> None:
            if not (base_url and api_key and model):
                return
            sig = (base_url.rstrip("/"), api_key, model)
            if sig in seen:
                return
            seen.add(sig)
            tid = f"{role}:{model}"
            targets.append(
                {
                    "id": tid,
                    "role": role,
                    "base_url": base_url.rstrip("/"),
                    "api_key": api_key,
                    "model": model,
                }
            )
            if tid not in self._stats:
                self._stats[tid] = {
                    "model": model,
                    "role": role,
                    "calls": 0,
                    "errors": 0,
                    "rate_limits": 0,
                    "cooldown_until": 0.0,
                    "last_status": "ready",
                    "last_error": "",
                    "req_limit": None,
                    "req_remaining": None,
                    "req_reset": None,
                    "tok_limit": None,
                    "tok_remaining": None,
                    "tok_reset": None,
                    "updated_at": None,
                }

        _add("primary", AI_API_BASE_URL, AI_API_KEY, AI_MODEL)
        for idx, bm in enumerate(AI_BACKUP_MODELS, start=1):
            _add(f"backup_{idx}", AI_API_BASE_URL, AI_API_KEY, bm)
        if AI_BACKUP_API_KEY:
            _add(
                "backup_key",
                AI_BACKUP_API_BASE_URL or AI_API_BASE_URL,
                AI_BACKUP_API_KEY,
                AI_BACKUP_API_MODEL or AI_MODEL,
            )

        with self._lock:
            self._targets = targets

    def get_targets(self) -> list[dict]:
        with self._lock:
            return list(self._targets)

    def is_on_cooldown(self, tid: str) -> tuple[bool, int]:
        now = time.time()
        with self._lock:
            st = self._stats.get(tid)
            if not st:
                return False, 0
            rem = int(st["cooldown_until"] - now)
            return (rem > 0, max(0, rem))

    def record_success(
        self,
        target: dict,
        headers: dict[str, str],
        usage: dict,
        latency_ms: int,
        used_backup: bool,
    ) -> Optional[str]:
        tid = target["id"]
        low_warning: Optional[str] = None
        with self._lock:
            self.total_calls += 1
            self.total_success += 1
            if used_backup:
                self.total_failovers += 1
            self.last_active_model = target["model"]
            self.last_latency_ms = latency_ms
            self.last_call_at = time.time()
            self.total_tokens_used += int(usage.get("total_tokens") or 0)

            st = self._stats[tid]
            st["calls"] += 1
            st["last_status"] = "ok"
            st["last_error"] = ""
            st["cooldown_until"] = 0.0
            st["updated_at"] = time.time()

            def _int_hdr(name: str) -> Optional[int]:
                val = headers.get(name)
                if val is None:
                    return None
                try:
                    return int(float(str(val).strip()))
                except ValueError:
                    return None

            rl_req_lim = _int_hdr("x-ratelimit-limit-requests")
            rl_req_rem = _int_hdr("x-ratelimit-remaining-requests")
            rl_tok_lim = _int_hdr("x-ratelimit-limit-tokens")
            rl_tok_rem = _int_hdr("x-ratelimit-remaining-tokens")

            if rl_req_lim is not None:
                st["req_limit"] = rl_req_lim
            if rl_req_rem is not None:
                st["req_remaining"] = rl_req_rem
            if headers.get("x-ratelimit-reset-requests"):
                st["req_reset"] = headers.get("x-ratelimit-reset-requests")
            if rl_tok_lim is not None:
                st["tok_limit"] = rl_tok_lim
            if rl_tok_rem is not None:
                st["tok_remaining"] = rl_tok_rem
            if headers.get("x-ratelimit-reset-tokens"):
                st["tok_reset"] = headers.get("x-ratelimit-reset-tokens")

            # Check low quota threshold for primary model
            if target["role"] == "primary":
                if (
                    st["req_limit"]
                    and st["req_remaining"] is not None
                    and st["req_limit"] > 0
                    and (st["req_remaining"] * 100 / st["req_limit"]) <= AI_LOW_QUOTA_PCT
                ):
                    low_warning = (
                        f"Primary AI model ({target['model']}) requests quota low:\n"
                        f"Remaining: {st['req_remaining']} / {st['req_limit']} "
                        f"(Reset: {st['req_reset'] or 'unknown'})\n"
                        f"Auto-backup chain is ready."
                    )
                elif (
                    st["tok_limit"]
                    and st["tok_remaining"] is not None
                    and st["tok_limit"] > 0
                    and (st["tok_remaining"] * 100 / st["tok_limit"]) <= AI_LOW_QUOTA_PCT
                ):
                    low_warning = (
                        f"Primary AI model ({target['model']}) token quota low:\n"
                        f"Remaining: {st['tok_remaining']} / {st['tok_limit']} "
                        f"(Reset: {st['tok_reset'] or 'unknown'})\n"
                        f"Auto-backup chain is ready."
                    )
        return low_warning

    def record_failure(
        self,
        target: dict,
        *,
        status_code: Optional[int],
        headers: dict[str, str],
        error_text: str,
    ) -> tuple[bool, int]:
        tid = target["id"]
        is_rate_limit = status_code == 429 or "rate_limit" in error_text.lower()

        cooldown = 60
        if is_rate_limit:
            retry_raw = (
                headers.get("retry-after")
                or headers.get("x-ratelimit-reset-tokens")
                or headers.get("x-ratelimit-reset-requests")
            )
            if retry_raw:
                cooldown = int(min(3600, max(15, _parse_duration_seconds(retry_raw, 60.0))))
            else:
                m = re.search(r"try again in\s+([0-9a-zA-Z.]+)", error_text, re.IGNORECASE)
                if m:
                    cooldown = int(min(3600, max(15, _parse_duration_seconds(m.group(1), 60.0))))
                elif "per day" in error_text.lower() or "tpd" in error_text.lower():
                    cooldown = 600
                else:
                    cooldown = 60
        elif status_code in (401, 403, 404):
            cooldown = 600
        else:
            cooldown = 45

        with self._lock:
            self.total_calls += 1
            st = self._stats[tid]
            st["errors"] += 1
            if is_rate_limit:
                st["rate_limits"] += 1
                st["last_status"] = "429_limited"
            else:
                st["last_status"] = f"err_{status_code or 'net'}"
            st["last_error"] = error_text[:180]
            st["cooldown_until"] = time.time() + cooldown
            st["updated_at"] = time.time()

            if headers.get("x-ratelimit-remaining-requests") is not None:
                try:
                    st["req_remaining"] = int(float(headers["x-ratelimit-remaining-requests"]))
                except ValueError:
                    pass
            if headers.get("x-ratelimit-remaining-tokens") is not None:
                try:
                    st["tok_remaining"] = int(float(headers["x-ratelimit-remaining-tokens"]))
                except ValueError:
                    pass
            if headers.get("x-ratelimit-reset-requests"):
                st["req_reset"] = headers["x-ratelimit-reset-requests"]
            if headers.get("x-ratelimit-reset-tokens"):
                st["tok_reset"] = headers["x-ratelimit-reset-tokens"]

        return is_rate_limit, cooldown

    def record_local_fallback(self) -> None:
        with self._lock:
            self.total_local_fallbacks += 1

    def format_status_html(self) -> str:
        now = time.time()
        with self._lock:
            enabled = "ON ✅" if (AI_FILTER_ENABLED and AI_API_KEY) else "OFF ⚪"
            lines = [
                "🤖 <b>ScoutRateBot — AI Judge &amp; Quota Status</b>",
                "",
                f"• <b>AI Judge:</b> {enabled}",
                f"• <b>Last Active Model:</b> <code>{html.escape(self.last_active_model)}</code> ({self.last_latency_ms}ms)",
                f"• <b>Calls:</b> {self.total_success}/{self.total_calls} ok | <b>Backup Failovers:</b> {self.total_failovers}",
                f"• <b>Local Filter Fallbacks:</b> {self.total_local_fallbacks} | <b>Tokens Used:</b> {self.total_tokens_used:,}",
                "",
                "<b>Configured AI Chain (Auto-Failover):</b>",
            ]
            if not self._targets:
                lines.append("• <i>No AI targets configured (running on Local Phase 1+2 Filter).</i>")
            for idx, t in enumerate(self._targets, start=1):
                st = self._stats.get(t["id"], {})
                rem_cd = int(st.get("cooldown_until", 0) - now)
                if rem_cd > 0:
                    badge = f"⏳ Cooldown ({rem_cd}s) — {st.get('last_status')}"
                else:
                    badge = "✅ Ready"

                req_str = (
                    f"{st['req_remaining']:,}/{st['req_limit']:,}"
                    if st.get("req_remaining") is not None and st.get("req_limit")
                    else (f"{st['req_remaining']:,}" if st.get("req_remaining") is not None else "n/a")
                )
                tok_str = (
                    f"{st['tok_remaining']:,}/{st['tok_limit']:,}"
                    if st.get("tok_remaining") is not None and st.get("tok_limit")
                    else (f"{st['tok_remaining']:,}" if st.get("tok_remaining") is not None else "n/a")
                )
                reset_parts = []
                if st.get("req_reset"):
                    reset_parts.append(f"req:{st['req_reset']}")
                if st.get("tok_reset"):
                    reset_parts.append(f"tok:{st['tok_reset']}")
                reset_str = ", ".join(reset_parts) if reset_parts else "n/a"

                lines.append(
                    f"\n<b>{idx}. [{html.escape(t['role'])}]</b> <code>{html.escape(t['model'])}</code>\n"
                    f"   Status: {html.escape(badge)}\n"
                    f"   Req Left: <code>{html.escape(req_str)}</code> | Tok Left: <code>{html.escape(tok_str)}</code>\n"
                    f"   Reset: <code>{html.escape(reset_str)}</code> | 429s: {st.get('rate_limits', 0)}"
                )

            lines.append(
                "\n🛡️ <b>Tier-3 Safety Net:</b> Local Phase 1+2 Filter (always active — zero user errors if all AI limits exceed)."
            )
            return "\n".join(lines)


owner_alerts = OwnerAlertManager()
ai_monitor = AIJudgeMonitor()


_AI_PII_REDACT_RE = re.compile(
    r"(?:@[a-zA-Z0-9_]{3,}|https?://\S+|t\.me/\S+|[\w.+-]+@[\w-]+\.[\w.-]+|\+?\d[\d\s\-()]{7,}\d)",
    re.IGNORECASE,
)


def _redact_for_ai(text: str, max_len: int = 110) -> str:
    """Strips handles, links, emails, and phone numbers before any AI payload construction (#1)."""
    cleaned = _AI_PII_REDACT_RE.sub(" ", text or "")
    cleaned = re.sub(r"\s+", " ", cleaned).strip()
    return cleaned[:max_len]


def _sanitize_ai_query(raw_query: str) -> str:
    """Sends only minimal normalized product/plan terms to AI, never buyer identity or raw PII (#1)."""
    tg_q, tokens = parse_user_query(_redact_for_ai(raw_query, max_len=80))
    if tokens:
        return " ".join(tokens[:8])
    return _redact_for_ai(tg_q or raw_query, max_len=60)


def _build_ai_candidate_payload(idx: int, item: Listing) -> dict:
    """
    Minimum structured product attributes for AI review (#1):
    Never includes raw_text, seller username, seller_id, seller_name, group_title, or message_link.
    """
    source_snippet = item.snippet or ""
    return {
        "id": idx,
        "product_summary": _redact_for_ai(source_snippet, max_len=110),
        "durations": sorted(_extract_plan_durations(source_snippet)),
        "variants": sorted(_extract_plan_variants(source_snippet)),
        "has_price": item.price_text is not None,
        "price": item.price_text,
    }


def _validate_ai_service_label(label: Optional[str], item: Listing) -> Optional[str]:
    """
    Validates AI-produced display label (#3/#4/#10):
      - Must not contain prices/currency assertions (prevents invented/conflicting prices in display text)
      - Must not contain handles or URLs
      - Must not introduce durations or variants absent from the verified source snippet
    """
    if not label:
        return None
    clean = re.sub(r"\s+", " ", str(label)).strip()[:60]
    if not clean:
        return None
    if _AI_PII_REDACT_RE.search(clean):
        return None
    if extract_price(clean)[0] is not None or re.search(r"[₹$€£]|\b(?:rs|inr|usd|usdt|eur|gbp)\b", clean, re.I):
        return None
    src_text = f"{item.snippet or ''} {item.price_text or ''}"
    ai_durs = _extract_plan_durations(clean)
    if ai_durs and not ai_durs.issubset(_extract_plan_durations(src_text)):
        return None
    ai_vars = _extract_plan_variants(clean)
    if ai_vars and not ai_vars.issubset(_extract_plan_variants(src_text)):
        return None
    return clean


from urllib.parse import urlparse as _urlparse

def _validate_ai_endpoint_url(url: str, *, allow_empty: bool = False) -> tuple[bool, str]:
    cleaned = (url or '').strip()
    if not cleaned:
        return (True, '') if allow_empty else (False, 'empty endpoint URL')
    try:
        parsed = _urlparse(cleaned)
    except Exception:
        return False, 'malformed endpoint URL'
    scheme = (parsed.scheme or '').lower()
    host = (parsed.hostname or '').strip().lower().rstrip('.')
    if not host:
        return False, 'missing endpoint host'
    if parsed.username is not None or parsed.password is not None or '@' in (parsed.netloc or ''):
        return False, 'credentials in endpoint URL are forbidden'
    try:
        port = parsed.port
    except ValueError:
        return False, 'invalid endpoint port'
    if port is not None and not (1 <= port <= 65535):
        return False, 'endpoint port out of range'
    blocked_hosts = {
        '0.0.0.0',
        '169.254.169.254',
        'metadata.google.internal',
        'metadata',
    }
    if host in blocked_hosts or host.startswith('169.254.') or host.startswith('10.') or host.startswith('192.168.'):
        return False, 'disallowed internal or metadata endpoint host'
    if scheme == 'https':
        return True, ''
    if scheme == 'http' and host in ('localhost', '127.0.0.1', '::1'):
        return True, ''
    return False, f'unsupported or insecure scheme {scheme!r}'

def _call_ai_endpoint_sync(
    query: str,
    items_payload: list[dict],
    *,
    api_base_url: str,
    api_key: str,
    model: str,
) -> tuple[Optional[dict[int, dict[str, Optional[str]]]], dict[str, str], dict]:
    ok_ep, ep_reason = _validate_ai_endpoint_url(api_base_url, allow_empty=False)
    if not ok_ep:
        raise ValueError(f"Blocked AI endpoint ({ep_reason})")
    url = f"{api_base_url.rstrip('/')}/chat/completions"
    system_prompt = (
        "You are a strict marketplace search filter for structured product candidates. "
        "Given normalized query terms and redacted product attributes, return ONLY valid JSON: "
        '{"items": [{"id": 0, "service": "2-5 word plain product label"}]}. '
        "Keep ONLY genuine seller offers matching the requested product or service. "
        "Reject buyers, chatter, exchange spam, or mismatched products. "
        "For 'service': 2-5 plain words describing ONLY the product (no prices, no currencies, no handles, no new plan claims)."
    )
    user_payload = json.dumps({"query": _sanitize_ai_query(query), "candidates": items_payload}, ensure_ascii=False)
    body = json.dumps(
        {
            "model": model,
            "temperature": 0,
            "messages": [
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": user_payload},
            ],
        }
    ).encode("utf-8")

    req = urllib.request.Request(
        url,
        data=body,
        headers={
            "Authorization": f"Bearer {api_key}",
            "Content-Type": "application/json",
            "User-Agent": "ScoutRateBot/1.0",
        },
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=AI_TIMEOUT_SECONDS) as resp:
        headers = {k.lower(): v for k, v in resp.headers.items()}
        raw = resp.read().decode("utf-8", errors="replace")

    data = json.loads(raw)
    usage = data.get("usage") or {}
    content = (data.get("choices") or [{}])[0].get("message", {}).get("content", "")
    match = re.search(r"\{.*\}", content, re.DOTALL)
    if not match:
        return None, headers, usage
    parsed = json.loads(match.group(0))

    if not isinstance(parsed, dict):
        return None, headers, usage
    valid_ids = {int(p["id"]) for p in items_payload if isinstance(p, dict) and isinstance(p.get("id"), int)}
    refined: dict[int, dict[str, Optional[str]]] = {}
    items = parsed.get("items")
    if isinstance(items, list):
        for entry in items:
            if not isinstance(entry, dict):
                return None, headers, usage
            raw_id = entry.get("id")
            if isinstance(raw_id, bool):
                return None, headers, usage
            if isinstance(raw_id, int):
                eid = raw_id
            elif isinstance(raw_id, str) and raw_id.isdigit():
                eid = int(raw_id)
            else:
                return None, headers, usage
            if valid_ids and eid not in valid_ids:
                return None, headers, usage
            svc = entry.get("service")
            svc_clean = re.sub(r"\s+", " ", str(svc)).strip()[:60] if isinstance(svc, str) and svc.strip() else None
            refined[eid] = {"service": svc_clean, "price": None}
        return refined, headers, usage

    # Backward-compatible fallback if model returns {"keep_ids": [...]}
    keep_ids = parsed.get("keep_ids")
    if isinstance(keep_ids, list):
        for x in keep_ids:
            if isinstance(x, bool):
                return None, headers, usage
            if isinstance(x, int):
                eid = x
            elif isinstance(x, str) and x.isdigit():
                eid = int(x)
            else:
                return None, headers, usage
            if valid_ids and eid not in valid_ids:
                return None, headers, usage
            refined[eid] = {"service": None, "price": None}
        return refined, headers, usage

    return None, headers, usage


def _call_ai_judge_sync(query: str, items_payload: list[dict]) -> Optional[set[int]]:
    refined, _, _ = _call_ai_endpoint_sync(
        query,
        items_payload,
        api_base_url=AI_API_BASE_URL,
        api_key=AI_API_KEY,
        model=AI_MODEL,
    )
    return set(refined.keys()) if refined is not None else None


def _rank_listings_for_query(query: str, listings: list[Listing]) -> list[Listing]:
    q_low = (query or "").lower()
    q_tokens = set(re.findall(r"[a-z0-9]+", q_low))
    wants_ban_svc = bool(q_tokens & {"ban", "bans", "removal", "removals", "takedown", "takedowns", "unban", "recover", "recovery"})
    wants_acc = bool(q_tokens & {"account", "accounts", "acc", "accs", "id", "ids"})

    svc_noise = (
        "shielding", "protect your account", "growth", "boost your account",
        "takedown", "taked0wn", "copyright", "usdt", "exchange", "long-term cooperation",
        "rupees for sale", "dirty funds", "mailer", "panel-as-a-service",
    )
    acc_pos = ("acc", "account", "aged", "fresh", "wts", "selling", "stock", "verified", "2fa", "tdata", "session")
    ban_pos = ("ban", "removal", "removals", "takedown", "unban", "recovery", "recover", "shadow")

    def _key(item: Listing) -> tuple[int, int, float]:
        txt = f"{item.snippet} {item.raw_text}".lower()
        bias = 0
        if any(k in txt for k in svc_noise) and not wants_ban_svc:
            bias += 30
        if wants_acc and not wants_ban_svc:
            if any(k in txt for k in ("unban", "recovery", "recover", "removal", "takedown", "shadow ban", "suspended")):
                bias += 20
            if any(k in txt for k in acc_pos):
                bias -= 15
        if wants_ban_svc:
            if any(k in txt for k in ban_pos):
                bias -= 15
        ts = item.posted_at.timestamp() if getattr(item, "posted_at", None) else 0.0
        return (bias, -int(getattr(item, "relevance_score", 0) or 0), -ts)

    return sorted(listings, key=_key)




_PLAN_VARIANT_TOKENS = {
    "4k", "uhd", "hd", "pro", "plus", "team", "business", "enterprise",
    "family", "individual", "private", "shared", "student", "edu", "premium",
}


_AMBIGUOUS_DURATION_RE = re.compile(r"\b\d+\s*(?:-|to|–|—)\s*\d+\s*(?:d|day|days|w|wk|wks|m|mo|mos|month|months|y|yr|yrs|year|years)\b", re.I)

def _extract_plan_durations(text: str) -> set[str]:
    low = (text or "").lower()
    durs: set[str] = set()
    for m in re.finditer(r"\b(\d+)\s*(y|yr|yrs|year|years)\b", low):
        durs.add(f"{int(m.group(1))}y")
    for m in re.finditer(r"\b(\d+)\s*(m|mo|mos|mon|month|months)\b", low):
        n = int(m.group(1))
        durs.add("1y" if n == 12 else f"{n}m")
    for m in re.finditer(r"\b(\d+)\s*(w|wk|wks|week|weeks)\b", low):
        durs.add(f"{int(m.group(1))}w")
    for m in re.finditer(r"\b(\d+)\s*(d|day|days)\b", low):
        n = int(m.group(1))
        if n == 30:
            durs.add("1m")
        elif n == 7:
            durs.add("1w")
        else:
            durs.add(f"{n}d")
    if re.search(r"\b(?:yearly|annual|annually)\b", low):
        durs.add("1y")
    if re.search(r"\bmonthly\b", low):
        durs.add("1m")
    if re.search(r"\bweekly\b", low):
        durs.add("1w")
    if re.search(r"\bdaily\b", low):
        durs.add("1d")
    if re.search(r"\b(?:lifetime|permanent|forever)\b", low):
        durs.add("lifetime")
    return durs


def _extract_plan_variants(text: str) -> set[str]:
    low = (text or "").lower()
    negated = {
        m.group(1).lower()
        for m in re.finditer(
            r"\b(?:no|not|non[-\s]?|without|excl(?:uding)?)\s+(4k|uhd|hd|pro|plus|team|business|enterprise|family|individual|private|shared|student|edu|premium)\b",
            low,
        )
    }
    tokens = set(re.findall(r"[a-z0-9]+", low))
    return (tokens & _PLAN_VARIANT_TOKENS) - negated


def _is_exact_plan_match(item: Listing, query: str) -> bool:
    """Compares ONLY source-verified snippet & price attributes; AI text cannot manufacture exact matches (#10)."""
    q_durs = _extract_plan_durations(query)
    q_vars = _extract_plan_variants(query)
    if not q_durs and not q_vars:
        return True
    item_txt = f"{getattr(item, 'snippet', '') or ''} {getattr(item, 'price_text', '') or ''}"
    if q_durs:
        item_durs = _extract_plan_durations(item_txt)
        if not (item_durs & q_durs):
            return False
    if q_vars:
        item_vars = _extract_plan_variants(item_txt)
        if not q_vars.issubset(item_vars):
            return False
    return True


def _sort_listings_by_price_and_plan(items: list, query: str = "") -> list:
    has_plan_filter = bool(_extract_plan_durations(query) or _extract_plan_variants(query))
    return sorted(
        items,
        key=lambda it: (
            0 if (not has_plan_filter or _is_exact_plan_match(it, query)) else 1,
            0 if getattr(it, 'price_value', None) is not None else 1,
            getattr(it, 'price_value', None) if getattr(it, 'price_value', None) is not None else float('inf'),
            -getattr(it, 'posted_at').timestamp() if getattr(it, 'posted_at', None) else 0.0,
        ),
    )

def _mark_ai_status(items: list[Listing], status: str) -> list[Listing]:
    for item in items:
        try:
            item.ai_status = status
            item.ai_unverified = (status != "verified")
        except Exception:
            pass
    return items


def _apply_ai_fallback(head: list, tail: list, keep_ids: set) -> list:
    """Explicit 4-state AI outcome separation (#4): kept=verified, dropped=rejected, tail=unreviewed."""
    kept: list[Listing] = []
    rejected: list[Listing] = []
    for i, item in enumerate(head):
        if i in keep_ids:
            kept.append(item)
        else:
            rejected.append(item)
    _mark_ai_status(kept, "verified")
    _mark_ai_status(rejected, "rejected")
    _mark_ai_status(tail, "unreviewed")
    return kept + tail

async def _ai_judge_listings(query: str, listings: list[Listing]) -> list[Listing]:
    if not listings:
        return listings
    # #1: Disable external AI unless explicitly enabled AND source/seller consent is confirmed
    if not (AI_FILTER_ENABLED and AI_CONSENT_CONFIRMED and AI_API_KEY):
        return _mark_ai_status(listings, "unavailable")

    targets = ai_monitor.get_targets()
    if not targets:
        return _mark_ai_status(listings, "unavailable")

    ranked = _rank_listings_for_query(query, listings)
    head = ranked[:AI_MAX_CANDIDATES]
    tail = ranked[AI_MAX_CANDIDATES:]
    safe_query = _sanitize_ai_query(query)
    payload = [_build_ai_candidate_payload(i, item) for i, item in enumerate(head)]

    for idx, target in enumerate(targets):
        on_cd, _ = ai_monitor.is_on_cooldown(target["id"])
        if on_cd:
            continue

        t0 = time.monotonic()
        try:
            keep_ids, headers, usage = await asyncio.wait_for(
                asyncio.to_thread(
                    _call_ai_endpoint_sync,
                    safe_query,
                    payload,
                    api_base_url=target["base_url"],
                    api_key=target["api_key"],
                    model=target["model"],
                ),
                timeout=AI_TIMEOUT_SECONDS + 0.5,
            )
            latency_ms = int((time.monotonic() - t0) * 1000)
            if keep_ids is None:
                ai_monitor.record_failure(
                    target,
                    status_code=None,
                    headers=headers,
                    error_text="Malformed or invalid AI JSON output",
                )
                logger.warning("AI judge (%s) returned invalid/malformed JSON; trying fallback.", target["model"])
                continue
            low_warn = ai_monitor.record_success(
                target,
                headers,
                usage,
                latency_ms,
                used_backup=(idx > 0),
            )
            if low_warn:
                owner_alerts.notify(
                    f"ai_low:{target['id']}",
                    "AI Quota Low Warning",
                    low_warn,
                    cooldown_seconds=1800,
                )
            for _cid, _meta in keep_ids.items():
                if 0 <= _cid < len(head):
                    _it = head[_cid]
                    validated_svc = _validate_ai_service_label(_meta.get("service"), _it)
                    if validated_svc:
                        try:
                            _it.ai_service = validated_svc
                        except Exception:
                            pass
                    # #3: Never allow AI to invent or overwrite item prices.
            return _apply_ai_fallback(head, tail, set(keep_ids.keys()))

        except urllib.error.HTTPError as exc:
            err_headers = {k.lower(): v for k, v in (exc.headers.items() if exc.headers else [])}
            try:
                err_body = exc.read().decode("utf-8", errors="replace")[:300]
            except Exception:
                err_body = str(exc)
            is_rl, cooldown = ai_monitor.record_failure(
                target,
                status_code=exc.code,
                headers=err_headers,
                error_text=err_body,
            )
            next_label = targets[idx + 1]["model"] if (idx + 1) < len(targets) else "Local Phase 1+2 Filter"
            if is_rl:
                logger.warning(
                    "AI model %s hit 429 rate limit (cooldown %ss). Failover -> %s",
                    target["model"],
                    cooldown,
                    next_label,
                )
                owner_alerts.notify(
                    f"ai_429:{target['id']}",
                    "AI Limit Exceeded (Auto-Failover Active)",
                    f"Model: {target['model']} ({target['role']})\n"
                    f"Cooldown: ~{cooldown}s\n"
                    f"Next Backup: {next_label}\n"
                    f"Detail: {err_body}",
                    cooldown_seconds=max(cooldown, 120),
                )
            else:
                logger.warning(
                    "AI model %s HTTP %s (cooldown %ss). Failover -> %s",
                    target["model"],
                    exc.code,
                    cooldown,
                    next_label,
                )
                if exc.code in (401, 403, 404):
                    owner_alerts.notify(
                        f"ai_http:{target['id']}:{exc.code}",
                        f"AI Model Error (HTTP {exc.code})",
                        f"Model: {target['model']}\nNext Backup: {next_label}\nDetail: {err_body}",
                        cooldown_seconds=600,
                    )

        except Exception as exc:
            _, cooldown = ai_monitor.record_failure(
                target,
                status_code=None,
                headers={},
                error_text=str(exc),
            )
            logger.warning("AI model %s failed (%s); trying next backup.", target["model"], exc)

    # Tier 3: All AI targets exhausted or on cooldown -> seamless zero-error local fallback
    ai_monitor.record_local_fallback()
    owner_alerts.notify(
        "ai_all_exhausted",
        "All AI Models Exhausted — Local Fallback Active",
        "All configured AI models/keys hit limits or are on cooldown.\n"
        "Bot is running smoothly on Tier-3 Local Phase 1+2 Filter with ZERO user errors.\n"
        "Send /aistatus to view exact reset timers.",
        cooldown_seconds=900,
    )
    return _mark_ai_status(listings, "unavailable")

class RollingSellerStore:
    """
    Drop-97% Rolling SQLite (WAL + FTS5) Seller Cache:
    - Stores ONLY genuine seller offers (1 latest row per seller per group via UPSERT).
    - Protects recent priced catalogs from being overwritten by newer unpriced 'Available DM' bumps.
    - Auto-prunes offers older than LOOKBACK_HOURS so disk usage stays ~5-15 MB even at 200+ groups.
    """

    def __init__(self, db_path: str) -> None:
        self._db_path = db_path
        if db_path != ":memory:":
            Path(db_path).parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        self._conn = sqlite3.connect(db_path, check_same_thread=False, timeout=10.0)
        self._conn.row_factory = sqlite3.Row
        self._has_fts = False
        self._closed = False
        self._init_schema()

    def _init_schema(self) -> None:
        with self._lock:
            cur = self._conn.cursor()
            cur.execute("PRAGMA journal_mode=WAL;")
            cur.execute("PRAGMA synchronous=NORMAL;")
            cur.execute("PRAGMA temp_store=MEMORY;")
            cur.execute("PRAGMA busy_timeout=5000;")
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS seller_offers (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    chat_id INTEGER NOT NULL,
                    chat_title TEXT NOT NULL,
                    seller_key TEXT NOT NULL,
                    seller_id INTEGER NOT NULL,
                    seller_name TEXT NOT NULL,
                    username TEXT NOT NULL,
                    raw_text TEXT NOT NULL,
                    has_price INTEGER NOT NULL DEFAULT 0,
                    message_link TEXT,
                    posted_at REAL NOT NULL,
                    UNIQUE(chat_id, seller_key)
                );
                """
            )
            cur.execute(
                "CREATE INDEX IF NOT EXISTS idx_seller_offers_posted_at ON seller_offers(posted_at DESC);"
            )
            try:
                cur.execute(
                    """
                    CREATE VIRTUAL TABLE IF NOT EXISTS seller_offers_fts USING fts5(
                        raw_text,
                        content='seller_offers',
                        content_rowid='id',
                        tokenize='unicode61'
                    );
                    """
                )
                cur.execute(
                    """
                    CREATE TRIGGER IF NOT EXISTS seller_offers_ai AFTER INSERT ON seller_offers BEGIN
                        INSERT INTO seller_offers_fts(rowid, raw_text) VALUES (new.id, new.raw_text);
                    END;
                    """
                )
                cur.execute(
                    """
                    CREATE TRIGGER IF NOT EXISTS seller_offers_ad AFTER DELETE ON seller_offers BEGIN
                        INSERT INTO seller_offers_fts(seller_offers_fts, rowid, raw_text)
                        VALUES('delete', old.id, old.raw_text);
                    END;
                    """
                )
                cur.execute(
                    """
                    CREATE TRIGGER IF NOT EXISTS seller_offers_au AFTER UPDATE ON seller_offers BEGIN
                        INSERT INTO seller_offers_fts(seller_offers_fts, rowid, raw_text)
                        VALUES('delete', old.id, old.raw_text);
                        INSERT INTO seller_offers_fts(rowid, raw_text) VALUES (new.id, new.raw_text);
                    END;
                    """
                )
                self._has_fts = True
            except sqlite3.OperationalError as exc:
                logger.warning("SQLite FTS5 unavailable, using rolling scan fallback: %s", exc)
                self._has_fts = False
            self._conn.commit()

    def upsert_offer(
        self,
        *,
        chat_id: int,
        chat_title: str,
        seller_key: str,
        seller_id: int,
        seller_name: str,
        username: str,
        raw_text: str,
        has_price: bool,
        message_link: Optional[str],
        posted_at_ts: float,
        cutoff_ts: float,
    ) -> bool:
        if posted_at_ts < cutoff_ts:
            return False
        hp = 1 if has_price else 0
        with self._lock:
            if self._closed:
                return False
            try:
                existing = self._conn.execute(
                    "SELECT has_price, posted_at FROM seller_offers WHERE chat_id = ? AND seller_key = ?",
                    (chat_id, seller_key),
                ).fetchone()

                if existing is not None:
                    ex_hp = int(existing["has_price"])
                    ex_ts = float(existing["posted_at"])
                    # Never overwrite a recent priced catalog with a newer unpriced bump
                    if ex_hp == 1 and hp == 0 and ex_ts >= cutoff_ts:
                        return False
                    # Never overwrite a newer offer with an older one (unless upgrading unpriced -> priced)
                    if posted_at_ts < ex_ts and not (ex_hp == 0 and hp == 1):
                        return False

                self._conn.execute(
                    """
                    INSERT INTO seller_offers (
                        chat_id, chat_title, seller_key, seller_id, seller_name,
                        username, raw_text, has_price, message_link, posted_at
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(chat_id, seller_key) DO UPDATE SET
                        chat_title = excluded.chat_title,
                        seller_id = excluded.seller_id,
                        seller_name = excluded.seller_name,
                        username = excluded.username,
                        raw_text = excluded.raw_text,
                        has_price = excluded.has_price,
                        message_link = excluded.message_link,
                        posted_at = excluded.posted_at
                    """,
                    (
                        chat_id,
                        chat_title,
                        seller_key,
                        seller_id,
                        seller_name,
                        username,
                        raw_text,
                        hp,
                        message_link,
                        posted_at_ts,
                    ),
                )
                self._conn.commit()
                return True
            except sqlite3.Error as exc:
                try:
                    self._conn.rollback()
                except sqlite3.Error:
                    pass
                logger.warning("RollingSellerStore upsert failed: %s", exc)
                return False

    def _build_fts_query(self, match_tokens: list[str]) -> str:
        core_tokens = [
            t for t in match_tokens
            if not t.isdigit()
            and t not in DURATION_WORDS
            and not re.fullmatch(r"\d+[mywd]", t)
        ]
        specific = [t for t in core_tokens if t not in MODIFIER_WORDS]
        primary = specific[0] if specific else (core_tokens[0] if core_tokens else match_tokens[0])
        variants = TOKEN_ALIASES.get(primary, {primary})

        terms: list[str] = []
        seen: set[str] = set()
        for v in variants:
            for w in TOKEN_RE.findall(v.lower()):
                if len(w) >= 2:
                    exact = f'"{w}"'
                    if exact not in seen:
                        seen.add(exact)
                        terms.append(exact)
                if len(w) >= 4:
                    prefix = f"{w[:3]}*"
                    if prefix not in seen:
                        seen.add(prefix)
                        terms.append(prefix)
                if len(terms) >= 16:
                    break
            if len(terms) >= 16:
                break
        return " OR ".join(terms)

    def query_candidates(self, match_tokens: list[str], cutoff_ts: float, limit: int = 400) -> list[dict]:
        rows_by_id: dict[int, dict] = {}
        fts_query = self._build_fts_query(match_tokens) if self._has_fts else ""

        with self._lock:
            if self._closed:
                return []
            if fts_query:
                try:
                    cur = self._conn.execute(
                        """
                        SELECT o.id, o.chat_id, o.chat_title, o.seller_id, o.seller_name,
                               o.username, o.raw_text, o.message_link, o.posted_at
                        FROM seller_offers_fts f
                        JOIN seller_offers o ON o.id = f.rowid
                        WHERE seller_offers_fts MATCH ? AND o.posted_at >= ?
                        ORDER BY o.posted_at DESC
                        LIMIT ?
                        """,
                        (fts_query, cutoff_ts, limit),
                    )
                    for r in cur.fetchall():
                        rows_by_id[int(r["id"])] = dict(r)
                except sqlite3.Error as exc:
                    logger.debug("FTS5 query fallback for %r: %s", fts_query, exc)

            # Bounded recent scan fallback for rare prefix typos (e.g. 'ntflix') or non-ASCII queries
            if len(rows_by_id) < 20:
                try:
                    cur = self._conn.execute(
                        """
                        SELECT id, chat_id, chat_title, seller_id, seller_name,
                               username, raw_text, message_link, posted_at
                        FROM seller_offers
                        WHERE posted_at >= ?
                        ORDER BY posted_at DESC
                        LIMIT 1500
                        """,
                        (cutoff_ts,),
                    )
                    for r in cur.fetchall():
                        rid = int(r["id"])
                        if rid not in rows_by_id:
                            rows_by_id[rid] = dict(r)
                except sqlite3.Error as exc:
                    logger.warning("RollingSellerStore fallback scan failed: %s", exc)

        return list(rows_by_id.values())

    def prune_expired(self, cutoff_ts: float) -> tuple[int, int]:
        with self._lock:
            if self._closed:
                return 0, 0
            try:
                cur = self._conn.execute("DELETE FROM seller_offers WHERE posted_at < ?", (cutoff_ts,))
                deleted = cur.rowcount or 0
                remaining = int(self._conn.execute("SELECT COUNT(*) FROM seller_offers").fetchone()[0])
                self._conn.commit()
                try:
                    self._conn.execute("PRAGMA wal_checkpoint(PASSIVE);")
                except sqlite3.Error:
                    pass
                return deleted, remaining
            except sqlite3.Error as exc:
                try:
                    self._conn.rollback()
                except sqlite3.Error:
                    pass
                logger.warning("RollingSellerStore prune failed: %s", exc)
                return 0, 0

    def count(self) -> int:
        with self._lock:
            if self._closed:
                return 0
            try:
                return int(self._conn.execute("SELECT COUNT(*) FROM seller_offers").fetchone()[0])
            except sqlite3.Error:
                return 0

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
            try:
                self._conn.execute("PRAGMA wal_checkpoint(TRUNCATE);")
            except sqlite3.Error:
                pass
            try:
                self._conn.close()
            except sqlite3.Error:
                pass


class WorkerPool:
    """
    Manages multiple Pyrogram userbot sessions:
    - Phase 2 passive Drop-97% live listener -> RollingSellerStore (SQLite WAL + FTS5)
    - Instant local search (<0.1s) with smart cold-start live fallback when groups <= LIVE_FALLBACK_MAX_GROUPS
    """

    def __init__(self) -> None:
        self._clients: list[Client] = []
        self._assigned_chats: dict[int, list[tuple[int, str]]] = {}
        self._worker_chat_map: dict[int, dict[int, str]] = {}
        self._sync_lock = asyncio.Lock()
        self._sync_task: Optional[asyncio.Task] = None
        self._prune_task: Optional[asyncio.Task] = None
        self._store: Optional[RollingSellerStore] = (
            RollingSellerStore(SELLER_DB_PATH) if ROLLING_CACHE_ENABLED else None
        )
        self._ingested_count = 0
        self._dropped_count = 0

    @property
    def active_sessions(self) -> int:
        return len(self._clients)

    @property
    def total_indexed_groups(self) -> int:
        return sum(len(chats) for chats in self._assigned_chats.values())

    async def start(self) -> None:
        for idx, session_str in enumerate(SESSION_STRINGS, start=1):
            client = Client(
                name=f"worker_{idx}",
                api_id=API_ID,
                api_hash=API_HASH,
                session_string=session_str,
                in_memory=True,
                no_updates=not ROLLING_CACHE_ENABLED,
            )
            try:
                await client.start()
                me = await client.get_me()
                worker_idx = len(self._clients)
                self._clients.append(client)
                if ROLLING_CACHE_ENABLED and self._store is not None:
                    self._attach_live_listener(client, worker_idx)
                logger.info("Worker #%d started: %s (ID: %s)", idx, me.first_name, me.id)
            except Exception as exc:
                logger.error("Failed starting worker #%d: %s", idx, exc)

        if not self._clients:
            raise RuntimeError("No worker sessions could be started. Check SESSION_STRINGS.")

        await self.sync_groups()
        if self._sync_task is None or self._sync_task.done():
            self._sync_task = asyncio.create_task(self._auto_sync_loop())

        if ROLLING_CACHE_ENABLED and self._store is not None:
            cutoff_ts = (datetime.now(timezone.utc) - timedelta(hours=LOOKBACK_HOURS)).timestamp()
            deleted, remaining = await asyncio.to_thread(self._store.prune_expired, cutoff_ts)
            logger.info(
                "RollingSellerStore ready (%s) — %d active seller offers (pruned %d expired, FTS5=%s).",
                SELLER_DB_PATH,
                remaining,
                deleted,
                self._store._has_fts,
            )
            if self._prune_task is None or self._prune_task.done():
                self._prune_task = asyncio.create_task(self._auto_prune_loop())

    def _attach_live_listener(self, client: Client, worker_idx: int) -> None:
        async def _on_incoming(_client: Client, msg: Message) -> None:
            try:
                await self._ingest_live_message(worker_idx, msg)
            except Exception as exc:
                logger.debug("Live ingest error on worker #%d: %s", worker_idx + 1, exc)

        client.add_handler(
            MessageHandler(
                _on_incoming,
                (filters.group | filters.channel) & (filters.text | filters.caption),
            )
        )

    async def _ingest_live_message(self, worker_idx: int, msg: Message) -> None:
        if self._store is None or not msg.chat:
            return

        # Ownership check: only the assigned worker processes this chat (zero duplicate writes)
        chat_title = self._worker_chat_map.get(worker_idx, {}).get(msg.chat.id)
        if chat_title is None:
            return

        # RAM-first Drop-97% filter (<0.1ms)
        if msg.from_user and msg.from_user.is_bot:
            self._dropped_count += 1
            return

        text = (msg.text or msg.caption or "").strip()
        if not text or text.startswith("/") or len(text) < 8:
            self._dropped_count += 1
            return

        if is_buyer_message(text):
            self._dropped_count += 1
            return

        username = resolve_seller_username(msg, text)
        if not username:
            self._dropped_count += 1
            return

        has_any_price = extract_price(text)[0] is not None
        if not has_seller_offer_signal(text, has_item_price=has_any_price):
            self._dropped_count += 1
            return

        seller_id = 0
        seller_name = f"@{username}"
        if msg.from_user:
            seller_id = msg.from_user.id
            full_name = " ".join(
                p for p in (msg.from_user.first_name, msg.from_user.last_name) if p
            ).strip()
            seller_name = full_name or f"@{username}"
        elif msg.sender_chat:
            seller_id = msg.sender_chat.id
            seller_name = msg.sender_chat.title or f"@{username}"

        seller_key = str(seller_id) if seller_id > 0 else f"u:{username.lower()}"
        msg_dt = msg.date.astimezone(timezone.utc) if msg.date else datetime.now(timezone.utc)
        cutoff_ts = (datetime.now(timezone.utc) - timedelta(hours=LOOKBACK_HOURS)).timestamp()

        try:
            message_link = msg.link or None
        except Exception:
            message_link = None

        saved = await asyncio.to_thread(
            self._store.upsert_offer,
            chat_id=msg.chat.id,
            chat_title=chat_title,
            seller_key=seller_key,
            seller_id=seller_id,
            seller_name=seller_name,
            username=username,
            raw_text=text,
            has_price=has_any_price,
            message_link=message_link,
            posted_at_ts=msg_dt.timestamp(),
            cutoff_ts=cutoff_ts,
        )
        if saved:
            self._ingested_count += 1

    async def _auto_sync_loop(self) -> None:
        while True:
            try:
                await asyncio.sleep(GROUP_SYNC_INTERVAL_SECONDS)
                if self._clients:
                    await self.sync_groups()
            except asyncio.CancelledError:
                break
            except Exception as exc:
                logger.warning("Background group auto-sync failed: %s", exc)

    async def _auto_prune_loop(self) -> None:
        while True:
            try:
                await asyncio.sleep(DB_PRUNE_INTERVAL_SECONDS)
                if self._store is not None:
                    cutoff_ts = (datetime.now(timezone.utc) - timedelta(hours=LOOKBACK_HOURS)).timestamp()
                    deleted, remaining = await asyncio.to_thread(self._store.prune_expired, cutoff_ts)
                    logger.info(
                        "Rolling cache stats — active: %d, pruned: %d, live_saved: %d, ram_dropped: %d",
                        remaining,
                        deleted,
                        self._ingested_count,
                        self._dropped_count,
                    )
            except asyncio.CancelledError:
                break
            except Exception as exc:
                logger.warning("Rolling cache prune failed: %s", exc)

    async def stop(self) -> None:
        for task in (self._sync_task, self._prune_task):
            if task and not task.done():
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass
        self._sync_task = None
        self._prune_task = None
        for client in self._clients:
            try:
                await client.stop()
            except Exception:
                pass
        self._clients.clear()
        self._assigned_chats.clear()
        self._worker_chat_map.clear()
        if self._store is not None:
            self._store.close()

    async def sync_groups(self) -> int:
        """
        Indexes ALL unique groups & channels across all assistant sessions so none are scanned twice.
        Uses atomic swap under a lock so active searches never see a partially synced state.
        """
        async with self._sync_lock:
            new_assigned: dict[int, list[tuple[int, str]]] = {
                i: [] for i in range(len(self._clients))
            }
            new_map: dict[int, dict[int, str]] = {
                i: {} for i in range(len(self._clients))
            }
            claimed_ids: set[int] = set()
            target_filter = set(TARGET_GROUPS)
            target_unames = {str(g).lower() for g in TARGET_GROUPS}

            for idx, client in enumerate(self._clients):
                try:
                    async for dialog in client.get_dialogs():
                        chat = dialog.chat
                        if chat.type not in (ChatType.GROUP, ChatType.SUPERGROUP, ChatType.CHANNEL):
                            continue
                        if target_filter:
                            uname = (chat.username or "").lower()
                            if chat.id not in target_filter and uname not in target_unames:
                                continue
                        if chat.id in claimed_ids:
                            continue
                        claimed_ids.add(chat.id)
                        title = chat.title or "Unknown Group"
                        new_assigned[idx].append((chat.id, title))
                        new_map[idx][chat.id] = title
                except Exception as exc:
                    logger.warning("Dialog sync failed for worker #%d: %s", idx + 1, exc)

            self._assigned_chats = new_assigned
            self._worker_chat_map = new_map
            logger.info(
                "Indexed %d unique chats across %d active sessions.",
                self.total_indexed_groups,
                self.active_sessions,
            )
            return self.total_indexed_groups

    @staticmethod
    def _row_to_listing(row: dict, match_tokens: list[str]) -> Optional[Listing]:
        text = row["raw_text"]
        if is_buyer_message(text):
            return None

        extracted = extract_matching_service(text, match_tokens)
        if not extracted:
            return None
        filtered_snippet, price_text, price_value, relevance = extracted

        if not has_seller_offer_signal(text, has_item_price=price_text is not None):
            return None

        return Listing(
            seller_id=int(row["seller_id"]),
            seller_name=row["seller_name"],
            username=row["username"],
            price_text=price_text,
            price_value=price_value,
            snippet=filtered_snippet,
            raw_text=text,
            group_title=row["chat_title"],
            message_link=row["message_link"],
            posted_at=datetime.fromtimestamp(float(row["posted_at"]), tz=timezone.utc),
            relevance_score=relevance,
        )

    async def _search_local_store(
        self, match_tokens: list[str], cutoff: datetime
    ) -> list[Listing]:
        if self._store is None:
            return []
        rows = await asyncio.to_thread(
            self._store.query_candidates, match_tokens, cutoff.timestamp()
        )
        found: list[Listing] = []
        for row in rows:
            listing = self._row_to_listing(row, match_tokens)
            if listing:
                found.append(listing)
        return found

    async def search_all(self, raw_query: str) -> tuple[str, list[Listing]]:
        tg_query, match_tokens = parse_user_query(raw_query)
        if not tg_query or not match_tokens:
            return "", []

        cutoff = datetime.now(timezone.utc) - timedelta(hours=LOOKBACK_HOURS)
        collected: list[Listing] = []

        # 1. Instant local Rolling SQLite (FTS5 + rapidfuzz) search
        if ROLLING_CACHE_ENABLED and self._store is not None:
            local_hits = await self._search_local_store(match_tokens, cutoff)
            collected.extend(local_hits)

        # 2. Smart Cold-Start Live Fallback:
        #    Runs ONLY when Rolling Cache is disabled OR groups <= LIVE_FALLBACK_MAX_GROUPS
        #    and local cache has fewer than LIVE_FALLBACK_MIN_RESULTS matches.
        #    Automatically disabled past 40+ groups to prevent Telegram FloodWait.
        need_live = (
            not ROLLING_CACHE_ENABLED
            or (
                self.total_indexed_groups <= LIVE_FALLBACK_MAX_GROUPS
                and len(collected) < LIVE_FALLBACK_MIN_RESULTS
            )
        )
        if need_live and self._clients:
            tasks = [
                self._search_worker(idx, client, tg_query, match_tokens, cutoff)
                for idx, client in enumerate(self._clients)
            ]
            try:
                nested = await asyncio.wait_for(
                    asyncio.gather(*tasks, return_exceptions=True),
                    timeout=LIVE_SEARCH_TIMEOUT_SECONDS,
                )
            except asyncio.TimeoutError:
                logger.warning("Live search timed out after %.1fs for %r", LIVE_SEARCH_TIMEOUT_SECONDS, raw_query)
                nested = []
            for batch in nested:
                if isinstance(batch, list):
                    collected.extend(batch)
                elif isinstance(batch, Exception):
                    logger.warning("Worker search error: %s", batch)

        q_lower = raw_query.lower()
        allow_crypto_spam = bool(re.search(r"\b(usdt|exchange|inr|crypto|fund)\b", q_lower))
        if not allow_crypto_spam:
            collected = [
                it for it in collected
                if not _is_crypto_or_promo_spam(getattr(it, "raw_text", "") or getattr(it, "snippet", "") or "")
            ]

        short_tokens = [t for t in match_tokens if len(t) <= 3 and t.isascii() and t.isalpha()]
        if short_tokens and len(match_tokens) == 1:
            tok = short_tokens[0]
            if tok == "usa":
                strict_re = re.compile(r"(\busa\b|\bunited states\b|🇺🇸|сша)", re.I)
            else:
                strict_re = re.compile(rf"\b{re.escape(tok)}\b", re.I)
            collected = [
                it for it in collected
                if strict_re.search(getattr(it, "raw_text", "") or getattr(it, "snippet", "") or "")
            ]

        ranked = deduplicate_and_rank(collected)
        if ranked:
            ranked = await _ai_judge_listings(raw_query, ranked)
        return tg_query, ranked

    async def _search_worker(
        self,
        worker_idx: int,
        client: Client,
        tg_query: str,
        match_tokens: list[str],
        cutoff: datetime,
    ) -> list[Listing]:
        chats = list(self._assigned_chats.get(worker_idx, []))
        if not chats:
            return []

        sem = asyncio.Semaphore(MAX_CONCURRENT_CHATS)

        async def scan(chat_id: int, title: str) -> list[Listing]:
            async with sem:
                try:
                    return await asyncio.wait_for(
                        self._scan_single_chat(
                            client, chat_id, title, tg_query, match_tokens, cutoff
                        ),
                        timeout=CHAT_SCAN_TIMEOUT_SECONDS,
                    )
                except asyncio.TimeoutError:
                    logger.warning("Chat scan timed out after %.1fs (chat_id=%s)", CHAT_SCAN_TIMEOUT_SECONDS, chat_id)
                    return []

        results = await asyncio.gather(
            *(scan(cid, title) for cid, title in chats),
            return_exceptions=True,
        )
        merged: list[Listing] = []
        for batch in results:
            if isinstance(batch, list):
                merged.extend(batch)
            elif isinstance(batch, Exception):
                logger.debug("Chat scan raised unhandled error: %s", batch)
        return merged

    async def _scan_single_chat(
        self,
        client: Client,
        chat_id: int,
        chat_title: str,
        tg_query: str,
        match_tokens: list[str],
        cutoff: datetime,
    ) -> list[Listing]:
        found: list[Listing] = []
        cutoff_ts = cutoff.timestamp()
        try:
            async for msg in client.search_messages(chat_id=chat_id, query=tg_query, limit=30):
                if not msg.date:
                    continue
                msg_dt = msg.date.astimezone(timezone.utc)
                if msg_dt < cutoff:
                    break
                listing = self._to_listing(msg, chat_title, match_tokens, msg_dt)
                if listing:
                    found.append(listing)
                    # Seed RollingSellerStore so future searches hit local DB instantly
                    if ROLLING_CACHE_ENABLED and self._store is not None:
                        s_key = (
                            str(listing.seller_id)
                            if listing.seller_id > 0
                            else f"u:{listing.username.lower()}"
                        )
                        await asyncio.to_thread(
                            self._store.upsert_offer,
                            chat_id=chat_id,
                            chat_title=chat_title,
                            seller_key=s_key,
                            seller_id=listing.seller_id,
                            seller_name=listing.seller_name,
                            username=listing.username,
                            raw_text=listing.raw_text,
                            has_price=listing.price_text is not None,
                            message_link=listing.message_link,
                            posted_at_ts=msg_dt.timestamp(),
                            cutoff_ts=cutoff_ts,
                        )
        except FloodWait as fw:
            if fw.value <= 5:
                await asyncio.sleep(fw.value)
            else:
                logger.warning("Skipping chat %s due to FloodWait (%ss).", chat_id, fw.value)
        except RPCError as exc:
            logger.debug("RPCError in chat %s: %s", chat_id, exc)
        except Exception as exc:
            logger.debug("Error scanning chat %s: %s", chat_id, exc)
        return found

    @staticmethod
    def _to_listing(
        msg: Message,
        chat_title: str,
        match_tokens: list[str],
        msg_dt: datetime,
    ) -> Optional[Listing]:
        text = (msg.text or msg.caption or "").strip()
        if not text or text.startswith("/") or len(text) < 8:
            return None
        if msg.from_user and msg.from_user.is_bot:
            return None

        # 1. Skip WTB / Buyer requests (Hindi, Hinglish & English) automatically
        if is_buyer_message(text):
            return None

        # 2. Strict username check: text mention first -> profile fallback -> ignore if none
        username = resolve_seller_username(msg, text)
        if not username:
            return None

        # 3. Multi-service filter: extract ONLY the requested service line & its exact price
        extracted = extract_matching_service(text, match_tokens)
        if not extracted:
            return None
        filtered_snippet, price_text, price_value, relevance = extracted

        # 4. Reject normal group chats / banter / questions that carry neither a price nor seller intent
        if not has_seller_offer_signal(text, has_item_price=price_text is not None):
            return None

        seller_id = 0
        seller_name = "Seller"

        if msg.from_user:
            seller_id = msg.from_user.id
            full_name = " ".join(
                p for p in (msg.from_user.first_name, msg.from_user.last_name) if p
            ).strip()
            seller_name = full_name or f"@{username}"
        elif msg.sender_chat:
            seller_id = msg.sender_chat.id
            seller_name = msg.sender_chat.title or f"@{username}"

        try:
            message_link = msg.link or None
        except Exception:
            message_link = None

        return Listing(
            seller_id=seller_id,
            seller_name=seller_name,
            username=username,
            price_text=price_text,
            price_value=price_value,
            snippet=filtered_snippet,
            raw_text=text,
            group_title=chat_title,
            message_link=message_link,
            posted_at=msg_dt,
            relevance_score=relevance,
        )


# =============================================================================
# 5. CLEAN, SIMPLE & MODERN TELEGRAM HTML UI (<pre> + <blockquote>)
# =============================================================================


CUSTOM_EMOJI_IDS: dict[str, str] = {
    "bolt": "6120713986078937328",
    "info": "6028435952299413210",
    "book": "5233497454963370945",
    "home": "5326006424839407935",
    "search": "5431420628978641216",
    "user": "5830183642055317610",
    "signal": "6120520167089771101",
    "chat": "5244933196230972438",
    "box": "5208583436305976378",
    "clock": "5983150113483134607",
    "arrow_r": "6120393512799178325",
    "refresh": "5350641313572202027",
    "trash": "5879937509579820068",
    "warn": "5994742986129281025",
    "shield": "5215669479509335000",
    "check": "6123129707614441341",
    "price": "6041905768603586641",
    "sad": "5389038097860144794",
}


def _e(key: str, fallback: str) -> str:
    eid = CUSTOM_EMOJI_IDS.get(key)
    if not eid:
        return fallback
    return f'<tg-emoji emoji-id="{eid}">{fallback}</tg-emoji>'

_TG_EMOJI_TAG_RE = re.compile(r'<tg-emoji emoji-id="(\d+)">(.*?)</tg-emoji>', re.DOTALL)


def _utf16_len(s: str) -> int:
    return len(s.encode("utf-16-le")) // 2


def _extract_custom_emoji_entities(html_text: str) -> tuple[str, list[tuple[int, int, int]]]:
    """
    Replaces <tg-emoji emoji-id="...">fallback</tg-emoji> with fallback and returns
    (cleaned_html, [(custom_emoji_id, start_in_plain, length_in_plain), ...]).
    Note: Exact offsets are computed after Pyrogram parses HTML into plain text.
    """
    # Keep tags for a two-pass check; simpler: tag with placeholders or strip after measuring.
    spans: list[tuple[int, int, str]] = []
    out = []
    last = 0
    for m in _TG_EMOJI_TAG_RE.finditer(html_text):
        out.append(html_text[last:m.start()])
        eid = int(m.group(1))
        fallback = m.group(2)
        token = f"__CE_{eid}__"
        out.append(token)
        spans.append((eid, token, fallback))
        last = m.end()
    out.append(html_text[last:])
    return "".join(out), spans



def _time_ago(dt: datetime) -> str:
    delta = max(0, int((datetime.now(timezone.utc) - dt.astimezone(timezone.utc)).total_seconds()))
    if delta < 10:
        return "just now"
    if delta < 60:
        return f"{delta}s ago"
    mins = delta // 60
    if mins < 60:
        return f"{mins}m ago"
    hrs, rem = divmod(mins, 60)
    return f"{hrs}h {rem}m ago" if rem else f"{hrs}h ago"


def _support_button() -> InlineKeyboardButton:
    if SUPPORT_GROUP_URL and re.match(r"^https?://", SUPPORT_GROUP_URL, re.IGNORECASE):
        return InlineKeyboardButton("💬 Support Group", url=SUPPORT_GROUP_URL)
    return InlineKeyboardButton("💬 Support Group", callback_data="ui:support")


def format_welcome(active_sessions: int = 0, total_groups: int = 0) -> tuple[str, InlineKeyboardMarkup]:
    brand = html.escape(BOT_BRAND_NAME)
    text = (
        f"<b>{_e('bolt', '⚡')} {brand}</b>\n"
        "<blockquote>Live marketplace rate scanner — lowest prices on top, spam filtered out.</blockquote>\n\n"
        "<pre>QUICK SEARCH\n"
        "Type any product or plan name:\n"
        "──────────────────────────\n"
        "▸ ChatGPT Plus 1m\n"
        "▸ Netflix 4K\n"
        "▸ Canva Pro 1y\n"
        "▸ USA WhatsApp</pre>"
    )
    keyboard = InlineKeyboardMarkup(
        [
            [
                InlineKeyboardButton("ℹ️ About", callback_data="ui:about"),
                InlineKeyboardButton("📖 Guide", callback_data="ui:guide"),
            ],
            [_support_button()],
        ]
    )
    return text, keyboard


def format_about(active_sessions: int = 0, total_groups: int = 0) -> tuple[str, InlineKeyboardMarkup]:
    brand = html.escape(BOT_BRAND_NAME)
    text = (
        f"<b>{_e('info', 'ℹ️')} About {brand}</b>\n"
        "<blockquote>Real-time deal discovery built for speed, accuracy, and clean rates.</blockquote>\n\n"
        "<pre>ENGINE SPECS\n"
        "──────────────────────────\n"
        "▸ Exact item &amp; price extraction\n"
        "▸ Buyer &amp; banter auto-filter\n"
        "▸ Priced offers ranked Low → High\n"
        "▸ Direct @seller contact only</pre>"
    )
    keyboard = InlineKeyboardMarkup(
        [
            [
                InlineKeyboardButton("🏠 Home", callback_data="ui:home"),
                InlineKeyboardButton("📖 Guide", callback_data="ui:guide"),
            ],
            [_support_button()],
        ]
    )
    return text, keyboard


PUBLIC_COMMANDS: tuple[tuple[str, str], ...] = (
    ("/start", "Open home screen"),
    ("/help", "View search guide & commands"),
    ("/about", "About this bot"),
)
KNOWN_COMMAND_NAMES: frozenset[str] = frozenset(
    {"start", "about", "help", "status", "sync", "aistatus", "testalert"}
)


def extract_slash_command(text: str) -> Optional[str]:
    """Returns normalized command name (without leading / or @bot) if text is a slash command."""
    s = (text or "").strip()
    if not s.startswith("/"):
        return None
    token = s.split(None, 1)[0][1:]
    cmd = token.split("@", 1)[0].strip().lower()
    return cmd or ""


def format_unknown_command(raw_text: str) -> tuple[str, InlineKeyboardMarkup]:
    cmd = extract_slash_command(raw_text) or ""
    shown = f"/{cmd}" if cmd else "/"
    safe_cmd = html.escape(shown)
    cmds_block = "\n".join(f"{c} — {desc}" for c, desc in PUBLIC_COMMANDS)
    text = (
        f"<b>❓ Unknown command:</b> <code>{safe_cmd}</code>\n"
        "<blockquote>This command is not supported. Send a product keyword to search, or use a supported command below.</blockquote>\n\n"
        f"<pre>COMMANDS\n──────────────────────────\n{cmds_block}</pre>"
    )
    keyboard = InlineKeyboardMarkup(
        [[
            InlineKeyboardButton("📖 Help & Guide", callback_data="ui:guide"),
            InlineKeyboardButton("🏠 Home", callback_data="ui:home"),
        ]]
    )
    return text, keyboard


def format_guide() -> tuple[str, InlineKeyboardMarkup]:
    cmds_block = "\n".join(f"▸ {c} — {desc}" for c, desc in PUBLIC_COMMANDS)
    text = (
        f"<b>{_e('book', '📖')} Search Guide</b>\n"
        "<blockquote>Get the sharpest rates in 3 quick steps.</blockquote>\n\n"
        "<pre>HOW TO USE\n"
        "──────────────────────────\n"
        "1. Send a keyword (e.g. ChatGPT 1m)\n"
        "2. Compare sorted seller rates\n"
        "3. Tap @username to deal directly\n\n"
        "COMMANDS\n"
        "──────────────────────────\n"
        f"{cmds_block}\n\n"
        "PRO TIPS\n"
        "──────────────────────────\n"
        "▸ Keep queries short (Netflix, Canva)\n"
        "▸ Add duration for exact plans (1m, 1y)</pre>"
    )
    keyboard = InlineKeyboardMarkup(
        [
            [
                InlineKeyboardButton("🏠 Home", callback_data="ui:home"),
                InlineKeyboardButton("ℹ️ About", callback_data="ui:about"),
            ],
            [_support_button()],
        ]
    )
    return text, keyboard


def format_support() -> tuple[str, InlineKeyboardMarkup]:
    brand = html.escape(BOT_BRAND_NAME)
    text = (
        f"<b>{_e('chat', '💬')} {brand} Support</b>\n"
        "<blockquote>Need help, want to report a listing, or request a feature?</blockquote>\n\n"
        "<pre>SUPPORT CHECKLIST\n"
        "──────────────────────────\n"
        "▸ Share your search keyword clearly\n"
        "▸ Attach a screenshot for fast fixes</pre>"
    )
    rows = [
        [
            InlineKeyboardButton("🏠 Home", callback_data="ui:home"),
            InlineKeyboardButton("📖 Guide", callback_data="ui:guide"),
        ]
    ]
    if SUPPORT_GROUP_URL and re.match(r"^https?://", SUPPORT_GROUP_URL, re.IGNORECASE):
        rows.insert(0, [InlineKeyboardButton("💬 Join Support Group", url=SUPPORT_GROUP_URL)])
    return text, InlineKeyboardMarkup(rows)


def format_searching(query: str, total_groups: int = 0) -> str:
    safe_q = html.escape(clean_snippet(query, max_len=60))
    return (
        f"<b>{_e('search', '🔍')} Searching Deals...</b>\n"
        f"<pre>Query : {safe_q}</pre>"
    )


def format_no_results(query: str) -> tuple[str, InlineKeyboardMarkup]:
    safe_q = html.escape(clean_snippet(query, max_len=60))
    text = (
        f"<b>{_e('sad', '😕')} No Deals Found</b>\n"
        f"<pre>Query : {safe_q}\n"
        "Tip   : Try a shorter keyword</pre>"
    )
    keyboard = InlineKeyboardMarkup(
        [
            [
                InlineKeyboardButton("🏠 Home", callback_data="ui:home"),
                InlineKeyboardButton("📖 Guide", callback_data="ui:guide"),
            ]
        ]
    )
    return text, keyboard



# --- SMART_SNIPPET_HELPER ---
_NOISE_LINE_RE = re.compile(
    r"^(?:holiday deals?|best deals?|quality\s*[•|·-]\s*reliability|fast delivery|trusted deals|bulk available|dm for price|fix your deal|stop posting your own promo)[\s!emoji\W]*$",
    re.I,
)
_CRYPTO_EXCHANGE_RE = re.compile(
    r"(\b(hong kong|wecoin|वीकॉइन|currency exchange|mixed funds?|hacker funds?|secure funds?|credit card repayment|क्रिएट कार्ड|क्रेडिट कार्ड पुनर्भुगतान|stop posting your own promo)\b|1\s*usdt\s*=)",
    re.I,
)
_SIGNAL_LINE_RE = re.compile(
    r"(\$\s*\d|₹\s*\d|€\s*\d|\b(unban|recover|takedown|removal|ban|account|channel|username|proxy|rdp|boost|escrow|tat|min|hour|day|month|year|flat|starting at|price)\b)",
    re.I,
)

def _is_crypto_or_promo_spam(text: str) -> bool:
    if not text:
        return False
    return bool(_CRYPTO_EXCHANGE_RE.search(text))

def _extract_best_snippet(
    raw_text: str,
    fallback: str = "",
    max_len: int = 165,
    preferred_price: str = "",
) -> str:
    if not raw_text:
        return (fallback or "").strip()[:max_len]
    lines = [re.sub(r"\s+", " ", ln).strip() for ln in raw_text.splitlines()]
    lines = [ln for ln in lines if ln and not re.fullmatch(r"[\W_]+", ln)]
    if not lines:
        return (fallback or "").strip()[:max_len]

    pref_digits = re.sub(r"[^\d.]", "", preferred_price or "")
    topic_line = ""
    price_line = ""
    pref_price_line = ""
    scored = []

    for i, ln in enumerate(lines):
        if _NOISE_LINE_RE.search(ln):
            continue
        has_price = bool(re.search(r"(\$\s*\d|₹\s*\d|€\s*\d|\b\d+\s*(?:usd|usdt|inr|rs|k)\b|pricing|starting at|flat\s*\$)", ln, re.I))
        has_topic = bool(re.search(r"\b(unban|recover|takedown|removal|ban|account|meta|ad|page|ig|instagram|facebook|fb|tiktok|tg|telegram|channel|username|proxy|rdp|boost|escrow|tat)\b", ln, re.I))
        if has_topic and not topic_line:
            topic_line = ln
        if pref_digits and has_price and pref_digits in re.sub(r"[,]", "", ln) and not pref_price_line:
            pref_price_line = ln
        if has_price and not price_line:
            price_line = ln

        score = (4 if has_topic else 0) + (3 if has_price else 0) - i * 0.15
        scored.append((score, i, ln))

    chosen_price = pref_price_line or price_line
    if topic_line and chosen_price and topic_line != chosen_price:
        combined = f"{topic_line} · {chosen_price}"
    elif chosen_price:
        combined = chosen_price
    elif scored:
        scored.sort(key=lambda x: (-x[0], x[1]))
        combined = scored[0][2]
    else:
        combined = (fallback or lines[0]).strip()

    combined = re.sub(r"\s+", " ", combined).strip()
    if len(combined) > max_len:
        combined = combined[: max_len - 1].rstrip() + "…"
    return combined

def _format_card(index: int, item: Listing) -> str:
    ai_svc = _validate_ai_service_label(getattr(item, 'ai_service', None), item) or ''
    matched_snip = (getattr(item, 'snippet', '') or '').strip()
    smart_snippet = ai_svc or matched_snip or "Seller offer"
    safe_name = html.escape(clean_snippet(item.seller_name, max_len=40))
    safe_uname = html.escape(item.username)
    safe_snippet = html.escape(clean_snippet(smart_snippet, max_len=175))
    price_badge = (
        f"{_e('price', '💰')} <b>{html.escape(item.price_text)}</b>"
        if item.price_text
        else f"{_e('chat', '💬')} <i>Price not specified</i>"
    )

    ai_status = getattr(item, 'ai_status', 'unreviewed')
    status_suffix = ""
    if ai_status == "verified":
        status_suffix = " • <i>AI verified</i>"
    elif ai_status == "unreviewed":
        status_suffix = " • <i>Unreviewed</i>"
    elif ai_status == "unavailable":
        status_suffix = " • <i>AI unavailable</i>"

    contact = f"<a href='https://t.me/{safe_uname}'>@{safe_uname}</a>"
    uid_part = f" • <code>{item.seller_id}</code>" if item.seller_id > 0 else ""

    return (
        f"<b>{index}. {safe_name}</b> • {price_badge}\n"
        f"<blockquote>"
        f"{_e('user', '👤')} {contact}{uid_part}\n"
        f"{_e('box', '📦')} {safe_snippet}\n"
        f"{_e('clock', '🕒')} {_time_ago(item.posted_at)}{status_suffix}"
        f"</blockquote>"
    )

def _build_result_pages(
    listings: list[Listing],
    query: str,
    *,
    per_page: int = RESULTS_PER_PAGE,
    max_chars: int = 3950,
    header_reserve: int = 220,
) -> list[list[tuple[int, Listing, str, Optional[str]]]]:
    """
    Dynamically paginates sorted listings so every eligible item appears on exactly one page
    without skipping or repeating entries (#4), and tags exact vs alternative plan sections (#10).
    Returns pages of tuples: (1-based index, item, rendered_card, section_tag).
    """
    if not listings:
        return [[]]

    has_plan_filter = bool(_extract_plan_durations(query) or _extract_plan_variants(query))
    exact_flags = [_is_exact_plan_match(it, query) for it in listings]
    show_sections = has_plan_filter and any(not f for f in exact_flags)

    pages: list[list[tuple[int, Listing, str, Optional[str]]]] = []
    current_page: list[tuple[int, Listing, str, Optional[str]]] = []
    running_len = header_reserve
    last_section: Optional[str] = None

    for idx, (item, is_exact) in enumerate(zip(listings, exact_flags), start=1):
        card = _format_card(idx, item)
        sec_tag = ("exact" if is_exact else "alt") if show_sections else None
        sec_header_len = 48 if (sec_tag and sec_tag != last_section) else 0

        would_overflow_count = len(current_page) >= max(1, per_page)
        would_overflow_chars = bool(current_page) and (running_len + sec_header_len + len(card) + 2 > max_chars)

        if would_overflow_count or would_overflow_chars:
            pages.append(current_page)
            current_page = []
            running_len = header_reserve
            last_section = None
            sec_header_len = 48 if sec_tag else 0

        current_page.append((idx, item, card, sec_tag))
        running_len += sec_header_len + len(card) + 2
        last_section = sec_tag

    if current_page:
        pages.append(current_page)
    return pages


def format_results_page(
    session: SearchSession,
    page: int,
    *,
    per_page: int = RESULTS_PER_PAGE,
    max_chars: int = 3950,
) -> tuple[str, InlineKeyboardMarkup]:
    session.listings = _sort_listings_by_price_and_plan(session.listings, session.query)
    total = len(session.listings)
    safe_q = html.escape(clean_snippet(session.query, max_len=60))

    header_probe = (
        f"<b>{_e('bolt', '⚡')} Deals • {safe_q}</b>\n"
        f"<pre>Sellers : {total} | Sort : Low → High | Page 999/999</pre>\n"
    )
    pages = _build_result_pages(
        session.listings,
        session.query,
        per_page=per_page,
        max_chars=max_chars,
        header_reserve=len(header_probe) + 16,
    )
    total_pages = max(1, len(pages))
    page = max(1, min(page, total_pages))

    header = (
        f"<b>{_e('bolt', '⚡')} Deals • {safe_q}</b>\n"
        f"<pre>Sellers : {total} | Sort : Low → High | Page {page}/{total_pages}</pre>\n"
    )
    footer = ""

    parts: list[str] = []
    active_section: Optional[str] = None
    for _idx, _item, card, sec_tag in pages[page - 1]:
        if sec_tag and sec_tag != active_section:
            if sec_tag == "exact":
                parts.append("<b>✅ Exact Plan Matches</b>")
            else:
                parts.append("<b>🔀 Other Plans / Alternatives</b>")
            active_section = sec_tag
        parts.append(card)

    cards = "\n".join(parts)

    nav_row: list[InlineKeyboardButton] = []
    if page > 1:
        nav_row.append(InlineKeyboardButton("⬅️ Prev", callback_data=f"pg:{session.search_id}:{page - 1}"))
    nav_row.append(InlineKeyboardButton(f"{page} / {total_pages}", callback_data="noop"))
    if page < total_pages:
        nav_row.append(InlineKeyboardButton("Next ➡️", callback_data=f"pg:{session.search_id}:{page + 1}"))

    action_row = [
        InlineKeyboardButton("🔄 Refresh", callback_data=f"rf:{session.search_id}"),
        InlineKeyboardButton("📜 Terms & Services", callback_data=f"tos:{session.search_id}:{page}"),
    ]

    buttons = [nav_row, action_row] if total_pages > 1 else [action_row]
    return header + cards + footer, InlineKeyboardMarkup(buttons)


def format_terms(search_id: str | None = None, page: int = 1) -> tuple[str, InlineKeyboardMarkup]:
    brand = html.escape(BOT_BRAND_NAME)
    text = (
        f"<b>⚖️ {brand} — Terms &amp; Disclaimer</b>\n"
        "<blockquote>Please read carefully before making any deal.</blockquote>\n\n"
        "<b>1. Platform Role</b>\n"
        f"• {brand} is strictly an automated search tool designed to help users discover deals and compare rates faster.\n"
        "• We do not sell any products, nor do we verify, guarantee, or endorse any listed seller.\n\n"
        "<b>2. Scam &amp; Loss Disclaimer</b>\n"
        f"• {brand} and its team are not responsible or liable for any scam, fraud, financial loss, or dispute arising from a deal with any seller found through this bot.\n\n"
        "<b>3. Safe Trading Rule</b>\n"
        "• Always verify the seller independently and use a <b>Trusted Escrow / Middleman</b> before sending any payment.\n\n"
        "<b>4. User Declaration</b>\n"
        f"• By contacting or transacting with any seller found via {brand}, you acknowledge and agree that you are doing so entirely at your own risk and responsibility."
    )
    btn = (
        InlineKeyboardButton("⬅️ Back to Results", callback_data=f"pg:{search_id}:{page}")
        if search_id else InlineKeyboardButton("🏠 Home", callback_data="ui:home")
    )
    return text, InlineKeyboardMarkup([[btn]])


# =============================================================================
# 6. MAIN BOT HANDLERS & SAFE NAVIGATION FALLBACKS
# =============================================================================



def _utf16_len(s: str) -> int:
    return len(s.encode("utf-16-le")) // 2



def _to_sendable_entity(be: object, offset_shift: int = 0) -> MessageEntity | None:
    etype = getattr(be, "type", None)
    if etype is None:
        return None
    offset = int(getattr(be, "offset", 0)) + offset_shift
    length = int(getattr(be, "length", 0))
    kwargs: dict[str, object] = {}
    for attr in ("url", "user", "language", "custom_emoji_id"):
        val = getattr(be, attr, None)
        if val is not None:
            kwargs[attr] = val
    ent = MessageEntity(type=etype, offset=offset, length=length, **kwargs)
    return ent


async def _build_html_and_entities(
    client: Client,
    html_text: str,
) -> tuple[str, list[MessageEntity]]:
    import re as _re

    raw_chunks = _re.split(
        r'(<tg-emoji emoji-id="\d+">.*?</tg-emoji>)',
        html_text,
        flags=_re.DOTALL,
    )
    entities: list[MessageEntity] = []
    parts: list[str] = []
    cur_u16 = 0

    for ch in raw_chunks:
        if not ch:
            continue
        m = _re.fullmatch(
            r'<tg-emoji emoji-id="(\d+)">(.*?)</tg-emoji>',
            ch,
            flags=_re.DOTALL,
        )
        if m:
            eid = int(m.group(1))
            fb = m.group(2)
            fb_len = _utf16_len(fb)
            entities.append(
                MessageEntity(
                    type=MessageEntityType.CUSTOM_EMOJI,
                    offset=cur_u16,
                    length=fb_len,
                    custom_emoji_id=eid,
                )
            )
            parts.append(fb)
            cur_u16 += fb_len
        else:
            try:
                parsed = await client.parser.parse(ch, ParseMode.HTML)
                txt = (
                    parsed.get("message", "")
                    if isinstance(parsed, dict)
                    else getattr(parsed, "message", "")
                )
                ents = (
                    parsed.get("entities")
                    if isinstance(parsed, dict)
                    else getattr(parsed, "entities", None)
                ) or []
                for be in ents:
                    safe_ent = _to_sendable_entity(be, offset_shift=cur_u16)
                    if safe_ent is not None:
                        entities.append(safe_ent)
                parts.append(txt)
                cur_u16 += _utf16_len(txt)
            except Exception:
                clean_txt = _re.sub(r"<[^>]+>", "", ch)
                parts.append(clean_txt)
                cur_u16 += _utf16_len(clean_txt)

    return "".join(parts), entities


class _BotApiSentMessage:
    def __init__(self, client: Client, chat_id: int, message_id: int, text: str = ""):
        self._client = client
        self.id = message_id
        self.chat = type("_Chat", (), {"id": chat_id})()
        self.text = text
        self.caption = None
        self.photo = None

    async def delete(self):
        return await _bot_api_call("deleteMessage", {"chat_id": self.chat.id, "message_id": self.id})


async def _send_rich_html(
    client: Client,
    chat_id: int,
    html_text: str,
    reply_to_message_id: int | None = None,
    reply_markup: InlineKeyboardMarkup | None = None,
    disable_preview: bool = True,
) -> Message:
    payload: dict = {
        "chat_id": chat_id,
        "text": html_text,
        "parse_mode": "HTML",
        "disable_web_page_preview": disable_preview,
    }
    if reply_to_message_id:
        payload["reply_parameters"] = {"message_id": reply_to_message_id}
    kb_payload = _markup_to_bot_api(reply_markup)
    if kb_payload:
        payload["reply_markup"] = kb_payload

    res = await _bot_api_call("sendMessage", payload)
    if res and res.get("message_id"):
        return _BotApiSentMessage(client, chat_id, int(res["message_id"]), html_text)

    plain_text, entities = await _build_html_and_entities(client, html_text)
    entities = [e for e in (_to_sendable_entity(x) for x in entities) if e is not None]
    return await client.send_message(
        chat_id=chat_id,
        text=plain_text,
        entities=entities,
        reply_to_message_id=reply_to_message_id,
        reply_markup=reply_markup,
        disable_web_page_preview=disable_preview,
    )


async def _send_rich_photo(
    client: Client,
    chat_id: int,
    photo: str,
    caption_html: str,
    reply_to_message_id: int | None = None,
    reply_markup: InlineKeyboardMarkup | None = None,
) -> Message:
    plain_caption, entities = await _build_html_and_entities(client, caption_html)
    if len(plain_caption) <= 1024:
        return await client.send_photo(
            chat_id=chat_id,
            photo=photo,
            caption=plain_caption,
            caption_entities=entities,
            reply_to_message_id=reply_to_message_id,
            reply_markup=reply_markup,
        )
    await client.send_photo(chat_id=chat_id, photo=photo, reply_to_message_id=reply_to_message_id)
    return await _send_rich_html(
        client,
        chat_id,
        caption_html,
        reply_to_message_id=reply_to_message_id,
        reply_markup=reply_markup,
    )



import asyncio as _asyncio
import json as _json
import os as _os
import urllib.request as _urllib_request


import http.client as _http_client
import threading as _threading

_BOT_API_LOCK = _threading.Lock()
_BOT_API_CONN: _http_client.HTTPSConnection | None = None


class _SearchAdmissionController:
    """Bounded per-user admission & cancellation-safe cleanup (C07)."""

    def __init__(self, max_inflight_per_user: int = 1) -> None:
        self._max = max(1, int(max_inflight_per_user))
        self._inflight: dict[int, int] = {}

    def try_acquire(self, user_id: int) -> bool:
        cur = self._inflight.get(user_id, 0)
        if cur >= self._max:
            return False
        self._inflight[user_id] = cur + 1
        return True

    def release(self, user_id: int) -> None:
        cur = self._inflight.get(user_id, 0)
        if cur <= 1:
            self._inflight.pop(user_id, None)
        else:
            self._inflight[user_id] = cur - 1


_SEARCH_ADMISSION = _SearchAdmissionController(max_inflight_per_user=1)

def _extract_retry_after_seconds(detail: object) -> Optional[float]:
    if not detail:
        return None
    if isinstance(detail, dict):
        params = detail.get('parameters') or {}
        if isinstance(params, dict) and 'retry_after' in params:
            try:
                return max(0.0, float(params['retry_after']))
            except (TypeError, ValueError):
                return None
    m = re.search(r'retry[_\s-]*after[^\d]*(\d+(?:\.\d+)?)', str(detail), re.I)
    return float(m.group(1)) if m else None


def _bot_api_call_sync(method: str, payload: dict) -> dict | None:
    global _BOT_API_CONN
    token = _os.getenv("BOT_TOKEN", "").strip()
    if not token:
        return None
    path = f"/bot{token}/{method}"
    body = _json.dumps(payload).encode("utf-8")
    headers = {
        "Content-Type": "application/json",
        "Connection": "keep-alive",
    }
    with _BOT_API_LOCK:
        for attempt in range(2):
            try:
                if _BOT_API_CONN is None:
                    _BOT_API_CONN = _http_client.HTTPSConnection("api.telegram.org", timeout=10)
                _BOT_API_CONN.request("POST", path, body=body, headers=headers)
                resp = _BOT_API_CONN.getresponse()
                raw = resp.read()
                data = _json.loads(raw.decode("utf-8"))
                if not data.get("ok"):
                    retry_after = _extract_retry_after_seconds(data)
                    if retry_after is not None:
                        logger.warning("Bot API %s rate-limited (retry_after=%.1fs); no blind resend.", method, retry_after)
                    else:
                        logger.warning("Bot API %s failed: %s", method, data)
                    return None
                return data.get("result")
            except Exception as exc:
                try:
                    if _BOT_API_CONN is not None:
                        _BOT_API_CONN.close()
                except Exception:
                    pass
                _BOT_API_CONN = None
                if attempt == 1:
                    logger.warning("Bot API %s exception: %s", method, exc)
                    return None


async def _bot_api_call(method: str, payload: dict) -> dict | None:
    return await _asyncio.to_thread(_bot_api_call_sync, method, payload)


def _markup_to_bot_api(reply_markup) -> dict | None:
    if not reply_markup:
        return None
    if isinstance(reply_markup, dict):
        return reply_markup
    rows = getattr(reply_markup, "inline_keyboard", None)
    if not rows:
        return None
    kb = []
    for row in rows:
        out_row = []
        for btn in row:
            item = {"text": btn.text}
            if getattr(btn, "callback_data", None) is not None:
                cb = btn.callback_data
                item["callback_data"] = cb.decode("utf-8") if isinstance(cb, bytes) else str(cb)
            elif getattr(btn, "url", None) is not None:
                item["url"] = btn.url
            elif getattr(btn, "switch_inline_query", None) is not None:
                item["switch_inline_query"] = btn.switch_inline_query
            elif getattr(btn, "switch_inline_query_current_chat", None) is not None:
                item["switch_inline_query_current_chat"] = btn.switch_inline_query_current_chat
            out_row.append(item)
        if out_row:
            kb.append(out_row)
    return {"inline_keyboard": kb} if kb else None


async def _safe_edit_or_reply(
    msg: Optional[Message],
    text: str,
    reply_markup: Optional[InlineKeyboardMarkup] = None,
) -> None:
    if msg and "<tg-emoji" in text:
        has_media = bool(getattr(msg, "media", None) or getattr(msg, "photo", None))
        kb_payload = _markup_to_bot_api(reply_markup)
        if has_media and len(text) <= 1024:
            res = await _bot_api_call(
                "editMessageCaption",
                {
                    "chat_id": msg.chat.id,
                    "message_id": msg.id,
                    "caption": text,
                    "parse_mode": "HTML",
                    **({"reply_markup": kb_payload} if kb_payload else {}),
                },
            )
            if res is not None:
                return
        elif not has_media:
            res = await _bot_api_call(
                "editMessageText",
                {
                    "chat_id": msg.chat.id,
                    "message_id": msg.id,
                    "text": text,
                    "parse_mode": "HTML",
                    "disable_web_page_preview": True,
                    **({"reply_markup": kb_payload} if kb_payload else {}),
                },
            )
            if res is not None:
                return

    """
    Safely updates text or media-caption messages; falls back to sending a new
    text message if editing fails (e.g., photo message caption > 1024 chars or stale message).
    """
    if not msg:
        return

    has_media = bool(getattr(msg, "media", None) or getattr(msg, "photo", None))

    if has_media:
        if len(text) <= 1024:
            try:
                await msg.edit_caption(
                    caption=text,
                    reply_markup=reply_markup,
                    parse_mode=ParseMode.HTML,
                )
                return
            except MessageNotModified:
                return
            except RPCError:
                pass
        try:
            await msg.reply_text(
                text,
                reply_markup=reply_markup,
                parse_mode=ParseMode.HTML,
                disable_web_page_preview=True,
            )
        except RPCError:
            pass
        return

    try:
        await msg.edit_text(
            text,
            reply_markup=reply_markup,
            parse_mode=ParseMode.HTML,
            disable_web_page_preview=True,
        )
    except MessageNotModified:
        return
    except RPCError as exc:
        err_low = str(exc).lower()
        if "message_id_invalid" in err_low or "message to edit not found" in err_low:
            try:
                await msg.reply_text(
                    text,
                    reply_markup=reply_markup,
                    parse_mode=ParseMode.HTML,
                    disable_web_page_preview=True,
                )
            except RPCError:
                pass
        else:
            logger.debug("Skipping blind resend after uncertain edit error: %s", exc)


def register_handlers(bot: Client, pool: WorkerPool, cache: EphemeralCache) -> None:
    user_last_search: dict[int, float] = {}
    active_user_searches: set[int] = set()
    active_refreshes: set[str] = set()

    def _is_admin(user_id: int) -> bool:
        # Strict default-deny: if ADMIN_IDS is empty, admin commands stay disabled
        return is_admin_user(user_id)

    def _check_cooldown(user_id: int) -> float:
        now = time.monotonic()
        if len(user_last_search) > 5000:
            cutoff_ts = now - max(USER_COOLDOWN_SECONDS * 2, 60)
            stale = [uid for uid, ts in user_last_search.items() if ts < cutoff_ts]
            for uid in stale:
                user_last_search.pop(uid, None)
        wait_left = USER_COOLDOWN_SECONDS - (now - user_last_search.get(user_id, 0.0))
        if wait_left > 0:
            return wait_left
        user_last_search[user_id] = now
        return 0.0

    async def _run_search(target_msg: Message, user_id: int, raw_query: str) -> None:
        tg_query, match_tokens = parse_user_query(raw_query)
        if not tg_query or not match_tokens:
            await target_msg.reply_text(
                "<blockquote>Thoda clear product ya service ka naam likho (e.g. <code>ChatGPT 1m</code>).</blockquote>",
                parse_mode=ParseMode.HTML,
            )
            return

        if user_id in active_user_searches:
            await target_msg.reply_text(
                "<blockquote>⏳ Ek search already chal rahi hai — uske complete hone ka wait karo.</blockquote>",
                parse_mode=ParseMode.HTML,
            )
            return

        wait_left = _check_cooldown(user_id)
        if wait_left > 0:
            await target_msg.reply_text(
                f"<blockquote>⏳ Thoda ruk jao — <b>{int(wait_left) + 1}s</b> baad dubara search karo.</blockquote>",
                parse_mode=ParseMode.HTML,
            )
            return

        active_user_searches.add(user_id)
        try:
            status_msg = await target_msg.reply_text(
                format_searching(raw_query, pool.total_indexed_groups),
                parse_mode=ParseMode.HTML,
                disable_web_page_preview=True,
            )

            try:
                _, listings = await pool.search_all(raw_query)
            except Exception as exc:
                logger.error("Search failed for query %r: %s", raw_query, exc)
                _, home_kb = format_welcome(pool.active_sessions, pool.total_indexed_groups)
                await _safe_edit_or_reply(
                    status_msg,
                    f"<b>{_e('warn', '⚠️')} Search temporarily failed.</b>\n"
                    "<blockquote>Thodi der baad dubara try karo.</blockquote>",
                    reply_markup=home_kb,
                )
                return

            if not listings:
                no_res_text, no_res_kb = format_no_results(raw_query)
                await _safe_edit_or_reply(status_msg, no_res_text, reply_markup=no_res_kb)
                return

            session = cache.put(user_id=user_id, query=raw_query, listings=listings)
            text, keyboard = format_results_page(session, page=1)
            await _safe_edit_or_reply(status_msg, text, reply_markup=keyboard)
        finally:
            active_user_searches.discard(user_id)

    @bot.on_message(filters.private & filters.incoming & ~filters.me & filters.command("start"))
    async def start_cmd(_: Client, message: Message) -> None:
        text, keyboard = format_welcome(pool.active_sessions, pool.total_indexed_groups)
        if START_IMAGE and os.path.isfile(START_IMAGE):
            try:
                await _send_rich_photo(
                    message._client,
                    message.chat.id,
                    START_IMAGE,
                    text,
                    reply_to_message_id=message.id,
                    reply_markup=keyboard,
                )
                return
            except RPCError as exc:
                logger.warning("Failed sending START_IMAGE banner: %s", exc)
        await _send_rich_html(
            message._client,
            message.chat.id,
            text,
            reply_to_message_id=message.id,
            reply_markup=keyboard,
        )

    @bot.on_message(filters.private & filters.incoming & ~filters.me & filters.command("about"))
    async def about_cmd(_: Client, message: Message) -> None:
        text, keyboard = format_about(pool.active_sessions, pool.total_indexed_groups)
        await _send_rich_html(
            message._client,
            message.chat.id,
            text,
            reply_to_message_id=message.id,
            reply_markup=keyboard,
        )

    @bot.on_message(filters.private & filters.incoming & ~filters.me & filters.command("help"))
    async def help_cmd(_: Client, message: Message) -> None:
        text, keyboard = format_guide()
        await _send_rich_html(
            message._client,
            message.chat.id,
            text,
            reply_to_message_id=message.id,
            reply_markup=keyboard,
        )

    @bot.on_message(filters.private & filters.incoming & ~filters.me & filters.command("status"))
    async def status_cmd(_: Client, message: Message) -> None:
        if not message.from_user or not _is_admin(message.from_user.id):
            return
        await message.reply_text(
            f"<b>{_e('signal', '📡')} System Status</b>\n"
            "<pre>"
            f"Active Sessions : {pool.active_sessions}\n"
            f"Indexed Chats   : {pool.total_indexed_groups}\n"
            f"RAM Cache Items : {cache.active_count}\n"
            f"Lookback Window : {LOOKBACK_HOURS}h (max {MAX_LOOKBACK_HOURS}h)\n"
            f"Auto-Clean TTL  : {CACHE_TTL_SECONDS}s"
            "</pre>\n"
            f"<blockquote>{_e('shield', '🛡️')} Exact Item Filter • Buyer/Banter Auto-Skip • Verified @username • Low→High Sort</blockquote>",
            parse_mode=ParseMode.HTML,
        )

    @bot.on_message(filters.private & filters.incoming & ~filters.me & filters.command("aistatus"))
    async def handle_aistatus(_client: Client, msg: Message) -> None:
        uid = msg.from_user.id if msg.from_user else 0
        if uid not in _get_owner_alert_ids():
            return
        await msg.reply_text(
            ai_monitor.format_status_html(),
            parse_mode=_AlertParseMode.HTML,
            disable_web_page_preview=True,
        )

    @bot.on_message(filters.private & filters.incoming & ~filters.me & filters.command("testalert"))
    async def handle_testalert(_client: Client, msg: Message) -> None:
        uid = msg.from_user.id if msg.from_user else 0
        if uid not in _get_owner_alert_ids():
            return
        await owner_alerts.send_direct(
            "Test Alert — Owner Automation Active",
            "Owner error DM alerts, AI quota monitoring, and 3-tier backup failover are live.",
        )

    @bot.on_message(filters.private & filters.incoming & ~filters.me & filters.command("sync"))
    async def sync_cmd(_: Client, message: Message) -> None:
        if not message.from_user or not _is_admin(message.from_user.id):
            return
        wait = await message.reply_text(
            f"<blockquote>{_e('refresh', '🔄')} Syncing groups & channels across all sessions...</blockquote>",
            parse_mode=ParseMode.HTML,
        )
        count = await pool.sync_groups()
        await _safe_edit_or_reply(
            wait,
            f"<b>{_e('check', '✅')} Sync Complete</b>\n<pre>Indexed Chats : {count}\nSessions      : {pool.active_sessions}</pre>",
        )

    @bot.on_message(
        filters.private
        & filters.incoming
        & ~filters.me
        & filters.text
        & ~filters.command(["start", "about", "help", "status", "sync", "aistatus", "testalert"])
    )
    async def text_search(_: Client, message: Message) -> None:
        if not message.from_user or message.from_user.is_bot or not message.text:
            return
        query = message.text.strip()
        if query.startswith("/"):
            text, keyboard = format_unknown_command(query)
            await _send_rich_html(
                message._client,
                message.chat.id,
                text,
                reply_to_message_id=message.id,
                reply_markup=keyboard,
            )
            return
        if len(query) < 2:
            await message.reply_text(
                "<blockquote>Thoda clear keyword likho (at least 2 characters).</blockquote>",
                parse_mode=ParseMode.HTML,
            )
            return
        await _run_search(message, message.from_user.id, query)

    @bot.on_callback_query()
    async def callback_router(_: Client, cb: CallbackQuery) -> None:
        data = cb.data or ""
        if data == "noop":
            await cb.answer()
            return

        if data.startswith("tos:"):
            parts = data.split(":")
            sid = parts[1] if len(parts) > 1 else ""
            pg = int(parts[2]) if len(parts) > 2 and parts[2].isdigit() else 1
            uid = cb.from_user.id if cb.from_user else None
            safe_sid, safe_pg = resolve_tos_target(cache, sid, uid, pg)
            text, keyboard = format_terms(search_id=safe_sid, page=safe_pg)
            await asyncio.gather(
                cb.answer(),
                _safe_edit_or_reply(cb.message, text, reply_markup=keyboard),
                return_exceptions=True,
            )
            return

        if data.startswith("ui:"):
            screen = data.split(":", 1)[1]
            if screen == "home":
                text, keyboard = format_welcome(pool.active_sessions, pool.total_indexed_groups)
            elif screen == "about":
                text, keyboard = format_about(pool.active_sessions, pool.total_indexed_groups)
            elif screen == "guide":
                text, keyboard = format_guide()
            elif screen == "support":
                text, keyboard = format_support()
            else:
                text, keyboard = format_welcome(pool.active_sessions, pool.total_indexed_groups)
            await _asyncio.gather(
                cb.answer(),
                _safe_edit_or_reply(cb.message, text, reply_markup=keyboard),
                return_exceptions=True,
            )
            return

        parts = data.split(":")
        action = parts[0]
        search_id = parts[1] if len(parts) > 1 else ""

        if action == "cl":
            uid = cb.from_user.id if cb.from_user else None
            existing = cache.get(search_id)
            if existing and not can_access_session(existing, uid):
                await cb.answer("Ye tumhara search result nahi hai.", show_alert=True)
                return
            cache.delete(search_id)
            await cb.answer("Cleared!")
            if cb.message:
                try:
                    await cb.message.delete()
                except RPCError:
                    text, kb = format_welcome(pool.active_sessions, pool.total_indexed_groups)
                    await _safe_edit_or_reply(cb.message, text, reply_markup=kb)
            return

        if action not in ("pg", "rf"):
            # Safe Home fallback for any unknown or legacy callback buttons
            text, keyboard = format_welcome(pool.active_sessions, pool.total_indexed_groups)
            await _safe_edit_or_reply(cb.message, text, reply_markup=keyboard)
            await cb.answer("Returned to Home.")
            return

        session = cache.get(search_id)
        if not session:
            text, keyboard = format_welcome(pool.active_sessions, pool.total_indexed_groups)
            await _safe_edit_or_reply(cb.message, text, reply_markup=keyboard)
            await cb.answer(
                "⌛ Cache auto-cleared. Home par aa gaye — naya search bhejo!",
                show_alert=True,
            )
            return

        uid = cb.from_user.id if cb.from_user else None
        if not can_access_session(session, uid):
            await cb.answer("Ye tumhara search result nahi hai.", show_alert=True)
            return

        if action == "pg":
            if len(parts) < 3 or not parts[2].lstrip("-").isdigit():
                await cb.answer("Invalid page.", show_alert=False)
                return
            page = int(parts[2])
            text, keyboard = format_results_page(session, page=page)
            await _asyncio.gather(
                cb.answer(),
                _safe_edit_or_reply(cb.message, text, reply_markup=keyboard),
                return_exceptions=True,
            )
            return

        if action == "rf":
            if search_id in active_refreshes:
                await cb.answer("🔄 Refresh already in progress...", show_alert=False)
                return
            wait_left = _check_cooldown(uid)
            if wait_left > 0:
                await cb.answer(
                    f"⏳ {int(wait_left) + 1}s baad refresh karo.",
                    show_alert=False,
                )
                return

            active_refreshes.add(search_id)
            try:
                await cb.answer("🔄 Fetching fresh live offers...")
                try:
                    _, listings = await pool.search_all(session.query)
                except Exception as exc:
                    logger.error("Refresh failed for query %r: %s", session.query, exc)
                    text, kb = format_welcome(pool.active_sessions, pool.total_indexed_groups)
                    await _safe_edit_or_reply(cb.message, text, reply_markup=kb)
                    return

                cache.delete(search_id)
                if not listings:
                    no_res_text, no_res_kb = format_no_results(session.query)
                    await _safe_edit_or_reply(cb.message, no_res_text, reply_markup=no_res_kb)
                    return

                fresh = cache.put(user_id=session.user_id, query=session.query, listings=listings)
                text, keyboard = format_results_page(fresh, page=1)
                await _safe_edit_or_reply(cb.message, text, reply_markup=keyboard)
            finally:
                active_refreshes.discard(search_id)


_VALID_BOOL_VALUES = {"1", "0", "true", "false", "yes", "no", "on", "off"}


def validate_config_env(env: Optional[dict[str, str]] = None) -> None:
    """Fail-closed config & admin validator. Raises ValueError with setting-specific errors."""
    source = os.environ if env is None else env
    errors: list[str] = []

    def _get(name: str) -> str:
        return (source.get(name) or "").strip()

    # 1. Required credentials
    raw_api_id = _get("API_ID")
    if not raw_api_id:
        errors.append("API_ID: required positive integer is missing")
    elif not re.fullmatch(r"\d+", raw_api_id) or int(raw_api_id) <= 0:
        errors.append(f"API_ID: must be a positive integer (got {raw_api_id!r})")

    if not _get("API_HASH"):
        errors.append("API_HASH: required non-empty string is missing")

    raw_token = _get("BOT_TOKEN")
    if not raw_token:
        errors.append("BOT_TOKEN: required bot token is missing")
    elif ":" not in raw_token:
        errors.append("BOT_TOKEN: invalid format (expected '<id>:<secret>')")

    raw_sessions = _get("SESSION_STRINGS")
    sessions = [s.strip() for s in raw_sessions.split(",") if s.strip()]
    if not sessions:
        errors.append("SESSION_STRINGS: at least one Pyrogram session string is required")

    # 2. Admin & Owner IDs (#2/#6: empty allowed = default-deny; reject malformed, non-positive, empty segments, duplicates)
    for id_env_name in ("ADMIN_IDS", "OWNER_ID"):
        raw_ids = _get(id_env_name)
        if raw_ids:
            seen_ids: set[int] = set()
            for item in raw_ids.split(","):
                s = item.strip()
                if not s:
                    errors.append(f"{id_env_name}: malformed empty entry in {raw_ids!r}")
                    continue
                if not re.fullmatch(r"\d+", s) or int(s) <= 0:
                    errors.append(f"{id_env_name}: invalid user ID {s!r} (must be positive integer)")
                    continue
                uid = int(s)
                if uid in seen_ids:
                    errors.append(f"{id_env_name}: duplicate user ID {uid}")
                else:
                    seen_ids.add(uid)

    # 3. Target groups (empty allowed = auto-sync; if provided, validate each entry)
    raw_groups = _get("TARGET_GROUPS")
    if raw_groups:
        for item in raw_groups.split(","):
            g = item.strip()
            if not g:
                errors.append(f"TARGET_GROUPS: malformed empty entry in {raw_groups!r}")
                continue
            if re.fullmatch(r"-?\d+", g):
                continue
            cleaned = g.lstrip("@").strip()
            if not re.fullmatch(r"[a-zA-Z][a-zA-Z0-9_]{3,31}", cleaned):
                errors.append(f"TARGET_GROUPS: invalid group identifier {g!r}")

    # 4. Strict integer range checks for ALL integer knobs (#12)
    int_specs = [
        ("LOOKBACK_HOURS", 1, MAX_LOOKBACK_HOURS),
        ("CACHE_TTL_SECONDS", 30, 3600),
        ("MAX_CONCURRENT_CHATS", 1, 25),
        ("RESULTS_PER_PAGE", 1, 10),
        ("USER_COOLDOWN_SECONDS", 1, 120),
        ("GROUP_SYNC_INTERVAL_SECONDS", 60, None),
        ("DB_PRUNE_INTERVAL_SECONDS", 60, None),
        ("LIVE_FALLBACK_MAX_GROUPS", 0, None),
        ("LIVE_FALLBACK_MIN_RESULTS", 1, None),
        ("AI_MAX_CANDIDATES", 1, 30),
        ("OWNER_ALERT_COOLDOWN_SECONDS", 30, None),
        ("AI_LOW_QUOTA_PCT", 1, 50),
    ]
    for name, min_v, max_v in int_specs:
        raw = _get(name)
        if not raw:
            continue
        if len(raw) > 64 or not re.fullmatch(r"[+-]?\d+", raw):
            errors.append(f"{name}: must be a valid bounded integer (got {raw[:32]!r})")
            continue
        val = int(raw)
        if min_v is not None and val < min_v:
            errors.append(f"{name}: must be >= {min_v} (got {val})")
        elif max_v is not None and val > max_v:
            errors.append(f"{name}: must be <= {max_v} (got {val})")

    # 5. Strict finite float range checks for ALL float knobs (#12)
    float_specs = [
        ("AI_TIMEOUT_SECONDS", 1.0, 15.0),
        ("CHAT_SCAN_TIMEOUT_SECONDS", 1.0, 30.0),
        ("LIVE_SEARCH_TIMEOUT_SECONDS", 3.0, 60.0),
        ("USD_TO_INR_RATE", 1.0, 10000.0),
    ]
    for fname, min_f, max_f in float_specs:
        raw_f = _get(fname)
        if not raw_f:
            continue
        try:
            fval = float(raw_f)
            if not math.isfinite(fval):
                raise ValueError("non-finite")
            if fval < min_f or fval > max_f:
                errors.append(f"{fname}: must be between {min_f} and {max_f} (got {fval})")
        except (ValueError, OverflowError):
            errors.append(f"{fname}: must be a finite float (got {raw_f!r})")

    # 6. Strict boolean checks
    for bname in ("AI_FILTER_ENABLED", "AI_CONSENT_CONFIRMED", "ROLLING_CACHE_ENABLED"):
        raw_b = _get(bname)
        if raw_b and raw_b.lower() not in _VALID_BOOL_VALUES:
            errors.append(f"{bname}: must be boolean true/false/1/0 (got {raw_b!r})")

    # 7. URL format & AI endpoint security checks (C11)
    for uname in ("AI_API_BASE_URL", "AI_BACKUP_API_BASE_URL"):
        raw_url = _get(uname)
        ok_u, reason_u = _validate_ai_endpoint_url(raw_url, allow_empty=True)
        if not ok_u:
            errors.append(f"{uname}: {reason_u} (got {raw_url!r})")
    raw_support = _get("SUPPORT_GROUP_URL")
    if raw_support and not re.match(r"^https?://", raw_support, re.I):
        errors.append(f"SUPPORT_GROUP_URL: must start with http:// or https:// (got {raw_support!r})")

    if errors:
        raise ValueError("Invalid configuration:\n- " + "\n- ".join(errors))


def _validate_config() -> None:
    validate_config_env(os.environ)


async def main() -> None:
    _validate_config()
    cache = EphemeralCache(ttl_seconds=CACHE_TTL_SECONDS)
    pool = WorkerPool()

    bot = Client(
        name="main_deal_finder_bot",
        api_id=API_ID,
        api_hash=API_HASH,
        bot_token=BOT_TOKEN,
        in_memory=True,
    )
    register_handlers(bot, pool, cache)

    logger.info("Starting userbot worker pool...")
    try:
        await pool.start()
        logger.info("Starting main bot...")
        await bot.start()
    except Exception:
        for step_name, coro in (
            ("bot.stop", bot.stop()),
            ("pool.stop", pool.stop()),
            ("cache.stop_cleanup_loop", cache.stop_cleanup_loop()),
        ):
            try:
                await coro
            except Exception as cleanup_exc:
                logger.warning("Startup rollback %s failed: %s", step_name, cleanup_exc)
        raise
    cache.start_cleanup_loop(interval_seconds=30)

    loop = asyncio.get_running_loop()
    owner_alerts.attach(bot, loop)
    err_handler = OwnerErrorLogHandler(owner_alerts)
    logger.addHandler(err_handler)

    def _loop_exception_handler(_loop, context) -> None:
        err_msg = context.get("message") or "Unhandled asyncio task exception"
        exc = context.get("exception")
        if exc:
            tb = "".join(traceback.format_exception(type(exc), exc, exc.__traceback__))
            detail = err_msg + "\n" + tb
        else:
            detail = err_msg
        owner_alerts.notify("asyncio_unhandled", "Unhandled Asyncio Exception", detail)
        _loop.default_exception_handler(context)

    loop.set_exception_handler(_loop_exception_handler)

    me = await bot.get_me()
    logger.info("Scout Rate is live as @%s (ID: %s)", me.username, me.id)

    try:
        await idle()
    except Exception as exc:
        await owner_alerts.send_direct(
            "Fatal Bot Crash",
            "".join(traceback.format_exception(type(exc), exc, exc.__traceback__)),
        )
        raise
    finally:
        logger.info("Shutting down cleanly...")
        for step_name, fn in (
            ("removeHandler", lambda: logger.removeHandler(err_handler)),
            ("owner_alerts.detach", owner_alerts.detach),
        ):
            try:
                fn()
            except Exception as exc:
                logger.warning("Shutdown step %s failed: %s", step_name, exc)
        for step_name, coro in (
            ("cache.stop_cleanup_loop", cache.stop_cleanup_loop()),
            ("bot.stop", bot.stop()),
            ("pool.stop", pool.stop()),
        ):
            try:
                await coro
            except Exception as exc:
                logger.warning("Shutdown step %s failed: %s", step_name, exc)


if __name__ == "__main__":
    asyncio.run(main())
