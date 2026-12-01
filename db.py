"""Хранилище панели: схема SQLite, миграция и все запросы.

Модуль не знает ни про flet, ни про mock_data — только sqlite3 и models.
Направление зависимостей: panel.py -> mock_data.py -> db.py.

Форма данных повторяет прежние заглушки один в один, чтобы вёрстка не менялась:
streams() отдаёт то же, что раньше лежало в mock_data.STREAMS, с теми же ключами
аккаунта (включая исторический "seed" — теперь это id строки в accounts).
"""

from __future__ import annotations

import sqlite3
import threading
import time
from pathlib import Path

from models import DEFAULT_MODEL

BASE_DIR = Path(__file__).resolve().parent
DB_PATH = BASE_DIR / "panel.db"
SESSION_DIR = BASE_DIR / "sessions"

# Подписи, которые панель показывает вместо пустоты.
NO_STREAM = "Без потока"
NO_PRESET = "—"

SCHEMA = """
CREATE TABLE IF NOT EXISTS settings (
    key   TEXT PRIMARY KEY,
    value TEXT
);

CREATE TABLE IF NOT EXISTS streams (
    id       INTEGER PRIMARY KEY,
    name     TEXT NOT NULL UNIQUE,
    position INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS account_presets (
    id              INTEGER PRIMARY KEY,
    name            TEXT NOT NULL UNIQUE,
    names           TEXT NOT NULL DEFAULT '',
    surnames        TEXT NOT NULL DEFAULT '',
    avatar_dir      TEXT NOT NULL DEFAULT '',
    username_prefix TEXT NOT NULL DEFAULT '',
    username_suffix TEXT NOT NULL DEFAULT '',
    bio             TEXT NOT NULL DEFAULT '',
    position        INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS channel_presets (
    id                 INTEGER PRIMARY KEY,
    name               TEXT NOT NULL UNIQUE,
    title              TEXT NOT NULL DEFAULT '',
    description        TEXT NOT NULL DEFAULT '',
    avatar_dir         TEXT NOT NULL DEFAULT '',
    username_prefix    TEXT NOT NULL DEFAULT '',
    username_suffix    TEXT NOT NULL DEFAULT '',
    accounts_per_proxy INTEGER NOT NULL DEFAULT 5,
    -- Ссылка на пост, копия которого ложится в созданный канал.
    post_donor         TEXT NOT NULL DEFAULT '',
    position           INTEGER NOT NULL DEFAULT 0
);

-- raw хранит строку ровно как её ввёл человек: панель показывает его же текст,
-- а не канонизированный. Непонятые строки тоже лежат здесь, с host IS NULL,
-- чтобы правка в поле не съедала опечатку молча.
CREATE TABLE IF NOT EXISTS proxies (
    id                INTEGER PRIMARY KEY,
    channel_preset_id INTEGER NOT NULL REFERENCES channel_presets(id) ON DELETE CASCADE,
    raw               TEXT NOT NULL,
    scheme            TEXT,
    host              TEXT,
    port              INTEGER,
    user              TEXT,
    password          TEXT,
    position          INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS accounts (
    id                INTEGER PRIMARY KEY,
    tg_id             INTEGER UNIQUE,
    session_file      TEXT UNIQUE,
    phone             TEXT NOT NULL DEFAULT '',
    username          TEXT,
    first_name        TEXT NOT NULL DEFAULT '',
    last_name         TEXT NOT NULL DEFAULT '',
    status            TEXT NOT NULL DEFAULT 'cooldown',
    stream_id         INTEGER REFERENCES streams(id) ON DELETE SET NULL,
    account_preset_id INTEGER REFERENCES account_presets(id) ON DELETE SET NULL,
    channel_preset_id INTEGER REFERENCES channel_presets(id) ON DELETE SET NULL,
    proxy_id          INTEGER REFERENCES proxies(id) ON DELETE SET NULL,
    channel_id        INTEGER,
    channel_title     TEXT,
    channel_username  TEXT,
    avatar            BLOB,
    last_seen         REAL,
    note              TEXT,
    -- Когда пресет реально доехал до Telegram. NULL = аккаунт ещё не оформляли,
    -- и повторный прогон возьмётся именно за него.
    preset_applied_at REAL
);

CREATE TABLE IF NOT EXISTS broadcast (
    stream_id        INTEGER PRIMARY KEY REFERENCES streams(id) ON DELETE CASCADE,
    channels         TEXT NOT NULL DEFAULT '',
    subscribe        INTEGER NOT NULL DEFAULT 1,
    join_chat        INTEGER NOT NULL DEFAULT 1,
    comment_last     INTEGER NOT NULL DEFAULT 1,
    watch_new        INTEGER NOT NULL DEFAULT 1,
    comment_prompt   TEXT NOT NULL DEFAULT '',
    model            TEXT NOT NULL DEFAULT '',
    match_language   INTEGER NOT NULL DEFAULT 1,
    dm_enabled       INTEGER NOT NULL DEFAULT 1,
    dm_prompt        TEXT NOT NULL DEFAULT '',
    dm_fallback      TEXT NOT NULL DEFAULT '',
    dm_once          INTEGER NOT NULL DEFAULT 1,
    delay_join_lo    INTEGER NOT NULL DEFAULT 40,
    delay_join_hi    INTEGER NOT NULL DEFAULT 90,
    delay_comment_lo INTEGER NOT NULL DEFAULT 120,
    delay_comment_hi INTEGER NOT NULL DEFAULT 300,
    delay_dm_lo      INTEGER NOT NULL DEFAULT 15,
    delay_dm_hi      INTEGER NOT NULL DEFAULT 60
);

CREATE TABLE IF NOT EXISTS events (
    id         INTEGER PRIMARY KEY,
    ts         REAL NOT NULL,
    stream_id  INTEGER,
    account_id INTEGER,
    kind       TEXT NOT NULL,
    text       TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS events_ts ON events(ts DESC);

-- ТЗ: «ссылки на посты хранить, чтобы повторно не комментировать тот же пост».
-- Ключ по тройке: каждый аккаунт папки комментирует пост сам, дубль запрещён
-- только одному и тому же аккаунту.
CREATE TABLE IF NOT EXISTS commented (
    account_id INTEGER NOT NULL,
    chat_id    INTEGER NOT NULL,
    message_id INTEGER NOT NULL,
    link       TEXT,
    ts         REAL NOT NULL,
    PRIMARY KEY (account_id, chat_id, message_id)
);

-- Канал рассылки, закреплённый за одним аккаунтом.
--
-- Пользователь: «1 канал — аккаунт. Или там 20 каналов — 1 аккаунт. Чтобы не
-- пересекались». Поэтому не список каналов на папку, по которому идут все её
-- аккаунты, а раздача: у каждой ссылки ровно один исполнитель.
--
-- last_post_id — граница слежки: посты новее уже комментировали или ещё нет.
-- discussion_id NULL при state='ready' невозможен: без чата обсуждения канал
-- уходит в 'blocked', комментировать там нечего.
CREATE TABLE IF NOT EXISTS targets (
    id            INTEGER PRIMARY KEY,
    stream_id     INTEGER NOT NULL REFERENCES streams(id) ON DELETE CASCADE,
    link          TEXT NOT NULL,
    account_id    INTEGER REFERENCES accounts(id) ON DELETE SET NULL,
    chat_id       INTEGER,
    title         TEXT,
    discussion_id INTEGER,
    last_post_id  INTEGER,
    joined        INTEGER NOT NULL DEFAULT 0,
    state         TEXT NOT NULL DEFAULT 'new',
    note          TEXT,
    ts            REAL,
    UNIQUE (stream_id, link)
);
CREATE INDEX IF NOT EXISTS targets_account ON targets(account_id);

-- ТЗ: «отвечать только один раз» — пара (аккаунт, собеседник).
CREATE TABLE IF NOT EXISTS dm_replied (
    account_id INTEGER NOT NULL,
    peer_id    INTEGER NOT NULL,
    ts         REAL NOT NULL,
    PRIMARY KEY (account_id, peer_id)
);
"""

# ---------- сиды ----------
# Переехали из mock_data: это стартовое наполнение, а не заглушки. После первого
# запуска правит их человек, а не код.

_NAMES = "Мира\nДан\nЛена\nАртём\nКася\nСоня\nИлья\nЭдгар\nВика\nТимур"
_SURNAMES = "Холт\nВершинин\nКовалик\nСмолин\nВозняк\nПетренко\nГринёв"
_AVATARS_ACC = r"assets\avatars\accounts"
_AVATARS_CH = r"assets\avatars\channels"

_SEED_STREAMS = ["Основной", "Прогрев", "Резерв"]

_SEED_ACCOUNT_PRESETS = [
    ("Нейтральный", _NAMES, _SURNAMES, _AVATARS_ACC, "mira", "+5", ""),
    ("Бизнес", "Алексей\nМарина\nСергей\nОльга\nДмитрий",
     "Кравцов\nЛебедева\nМорозов\nСоколова", _AVATARS_ACC, "biz", "+6",
     "Оптовые поставки. Пишите в личные сообщения."),
    ("Крипта", "Max\nLev\nNick\nRoman\nEgor", "Volkov\nSharp\nKane\nOrlov",
     _AVATARS_ACC, "cx", "+6", "p2p · otc"),
]

_SEED_PROXIES = (
    "socks5://user1:pass1@194.35.12.8:1080\n"
    "45.132.77.19:1080:user2:pass2\n"
    "user3:pass3@91.208.44.203:1080"
)

_SEED_CHANNEL_PRESETS = [
    ("Магазин", "Ателье Норд", "Только оригинал. Отправка по РФ и СНГ.",
     _AVATARS_CH, "nordstore", "+4", 5, _SEED_PROXIES),
    ("Новостной", "Сводка 24", "Коротко о главном. Без воды.",
     _AVATARS_CH, "svodka", "+5", 5, ""),
    ("Витрина", "Точка Сбыта", "Каталог в закрепе.",
     _AVATARS_CH, "tochka", "+4", 3, ""),
]

_SEED_CHANNELS = (
    "@crypto_daily_ru\n@nft_signals\nhttps://t.me/trade_notes\n@market_pulse"
)
_SEED_COMMENT_PROMPT = (
    "Ты обычный подписчик канала. Напиши короткий живой комментарий к посту: "
    "одна-две фразы, без эмодзи, без приветствий, без рекламы. "
    "Пиши так, будто печатаешь с телефона."
)
_SEED_DM_PROMPT = (
    "Тебе написали в личные сообщения. Ответь коротко и дружелюбно, "
    "одной фразой, не навязывайся и ничего не продавай."
)
_SEED_DM_FALLBACK = "Привет! Сейчас неудобно, напишу позже."

DEFAULTS = {
    "paxsenix_key": "sk-paxsenix-NDy8YWSLG0atENEmgUyqhaDzXiWk9oEblB6U2_tSHaFlCO4I",
    # Хранилище проекта: сюда и копируем, и отсюда подхватываем положенное руками.
    # В макете тут стоял выдуманный D:\tg\sessions\batch_08.
    "session_dir": str(BASE_DIR / "sessions"),
}

# ---------- соединение ----------

_conn: sqlite3.Connection | None = None
_conn_path: Path | None = None
_lock = threading.RLock()


def connect(path=None) -> sqlite3.Connection:
    """Открывает БД, создаёт схему и сиды. Повторный вызов отдаёт то же соединение.

    Без аргумента функция НИКОГДА не переключает базу: если соединение уже есть,
    она его и возвращает. Иначе любой внутренний вызов connect() после
    connect(временный_путь) утащил бы запись обратно в боевую panel.db — ровно на
    этом тестовый аккаунт однажды и уехал не туда. Сменить базу можно только
    явным путём.

    check_same_thread=False: обработчики flet и корутины движка живут в разных
    потоках, а соединение одно. Записи сериализуются через _lock.
    """
    global _conn, _conn_path
    with _lock:
        if _conn is not None and (path is None or Path(path) == _conn_path):
            return _conn
        target = Path(path) if path is not None else DB_PATH
        if _conn is not None:
            _conn.close()
        conn = sqlite3.connect(target, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys=ON")
        if str(target) != ":memory:":
            # WAL — движок пишет лог, пока UI читает списки.
            conn.execute("PRAGMA journal_mode=WAL")
        conn.executescript(SCHEMA)
        _migrate(conn)
        conn.commit()
        _conn, _conn_path = conn, target
        _seed(conn)
        return conn


# Колонки, дописанные к схеме уже после того, как у людей завелась panel.db.
# CREATE TABLE IF NOT EXISTS существующую таблицу не трогает, поэтому новая
# колонка приезжает только так.
_ADDED_COLUMNS = {
    "accounts": {"preset_applied_at": "REAL"},
    "channel_presets": {"post_donor": "TEXT NOT NULL DEFAULT ''"},
}


def _migrate(conn):
    for table, columns in _ADDED_COLUMNS.items():
        have = {r["name"] for r in conn.execute(f"PRAGMA table_info({table})")}
        for name, decl in columns.items():
            if name not in have:
                conn.execute(f"ALTER TABLE {table} ADD COLUMN {name} {decl}")


def close():
    global _conn, _conn_path
    with _lock:
        if _conn is not None:
            _conn.close()
        _conn, _conn_path = None, None


def _seed(conn):
    with _lock:
        if conn.execute("SELECT COUNT(*) FROM streams").fetchone()[0] == 0:
            for i, name in enumerate(_SEED_STREAMS):
                conn.execute(
                    "INSERT INTO streams(name, position) VALUES(?, ?)", (name, i))
        if conn.execute("SELECT COUNT(*) FROM account_presets").fetchone()[0] == 0:
            for i, row in enumerate(_SEED_ACCOUNT_PRESETS):
                conn.execute(
                    "INSERT INTO account_presets(name, names, surnames, avatar_dir,"
                    " username_prefix, username_suffix, bio, position)"
                    " VALUES(?,?,?,?,?,?,?,?)", (*row, i))
        if conn.execute("SELECT COUNT(*) FROM channel_presets").fetchone()[0] == 0:
            for i, row in enumerate(_SEED_CHANNEL_PRESETS):
                cur = conn.execute(
                    "INSERT INTO channel_presets(name, title, description, avatar_dir,"
                    " username_prefix, username_suffix, accounts_per_proxy, position)"
                    " VALUES(?,?,?,?,?,?,?,?)", (*row[:7], i))
                _write_proxies(conn, cur.lastrowid, row[7])
        for key, value in DEFAULTS.items():
            conn.execute(
                "INSERT OR IGNORE INTO settings(key, value) VALUES(?, ?)", (key, value))
        for row in conn.execute("SELECT id FROM streams").fetchall():
            conn.execute(
                "INSERT OR IGNORE INTO broadcast(stream_id, channels, comment_prompt,"
                " model, dm_prompt, dm_fallback) VALUES(?,?,?,?,?,?)",
                (row["id"], _SEED_CHANNELS, _SEED_COMMENT_PROMPT, DEFAULT_MODEL,
                 _SEED_DM_PROMPT, _SEED_DM_FALLBACK))
        conn.commit()


# ---------- настройки ----------

def get_setting(key, default=""):
    row = connect().execute(
        "SELECT value FROM settings WHERE key = ?", (key,)).fetchone()
    return row["value"] if row else default


def set_setting(key, value):
    conn = connect()
    with _lock:
        conn.execute(
            "INSERT INTO settings(key, value) VALUES(?, ?)"
            " ON CONFLICT(key) DO UPDATE SET value = excluded.value", (key, str(value)))
        conn.commit()


# ---------- потоки и аккаунты ----------

_ACCOUNTS_SQL = """
SELECT a.id, a.phone, a.username, a.first_name, a.last_name, a.status,
       a.channel_title, a.channel_username, p.name AS preset
FROM accounts a
LEFT JOIN account_presets p ON p.id = a.account_preset_id
WHERE a.stream_id IS ?
ORDER BY a.id
"""


def _account(row):
    name = " ".join(x for x in (row["first_name"], row["last_name"]) if x)
    return {
        "seed": row["id"],
        "phone": row["phone"],
        "username": row["username"],
        "name": name or row["phone"] or "без имени",
        "status": row["status"],
        "channel_title": row["channel_title"],
        "channel_username": row["channel_username"],
        "preset": row["preset"] or NO_PRESET,
    }


def accounts(stream_id):
    rows = connect().execute(_ACCOUNTS_SQL, (stream_id,)).fetchall()
    return [_account(r) for r in rows]


def streams():
    """Потоки в форме прежнего mock_data.STREAMS, плюс ключ id.

    «Без потока» — не строка в таблице, а аккаунты с stream_id IS NULL. Группа
    появляется в списке, только когда такие аккаунты есть.
    """
    conn = connect()
    rows = conn.execute("SELECT id, name FROM streams ORDER BY position, id").fetchall()
    out = [{"id": r["id"], "name": r["name"], "accounts": accounts(r["id"])}
           for r in rows]
    orphans = accounts(None)
    if orphans:
        out.append({"id": None, "name": NO_STREAM, "accounts": orphans})
    return out


def totals():
    row = connect().execute(
        "SELECT COUNT(*) AS all_,"
        " SUM(status = 'ok') AS ok,"
        " SUM(status = 'limit') AS lim,"
        " SUM(status = 'dead') AS dead,"
        " SUM(channel_username IS NOT NULL AND channel_username != '') AS channels"
        " FROM accounts").fetchone()
    return {
        "all": row["all_"] or 0,
        "ok": row["ok"] or 0,
        "limit": row["lim"] or 0,
        "dead": row["dead"] or 0,
        "channels": row["channels"] or 0,
    }


def add_stream(name, position=None):
    conn = connect()
    with _lock:
        if position is None:
            position = conn.execute(
                "SELECT COALESCE(MAX(position), -1) + 1 FROM streams").fetchone()[0]
        cur = conn.execute(
            "INSERT INTO streams(name, position) VALUES(?, ?)", (name, position))
        conn.execute(
            "INSERT OR IGNORE INTO broadcast(stream_id, channels, comment_prompt,"
            " model, dm_prompt, dm_fallback) VALUES(?,?,?,?,?,?)",
            (cur.lastrowid, "", _SEED_COMMENT_PROMPT, DEFAULT_MODEL,
             _SEED_DM_PROMPT, _SEED_DM_FALLBACK))
        conn.commit()
        return cur.lastrowid


def rename_stream(stream_id, name):
    conn = connect()
    with _lock:
        conn.execute("UPDATE streams SET name = ? WHERE id = ?", (name, stream_id))
        conn.commit()


def delete_stream(stream_id):
    """Удаляет поток. Аккаунты не пропадают — уезжают в «Без потока»."""
    conn = connect()
    with _lock:
        conn.execute("DELETE FROM streams WHERE id = ?", (stream_id,))
        conn.commit()


def add_account(**f):
    """Заводит или обновляет аккаунт по tg_id. Возвращает id строки."""
    cols = ("tg_id", "session_file", "phone", "username", "first_name", "last_name",
            "status", "stream_id", "account_preset_id", "channel_preset_id",
            "proxy_id", "channel_id", "channel_title", "channel_username",
            "avatar", "last_seen", "note")
    data = {c: f.get(c) for c in cols}
    # NOT NULL DEFAULT '' спасает только когда колонку вообще не перечислили.
    # Мы перечисляем все, поэтому явный None пришлось бы ловить IntegrityError'ом.
    for c in ("phone", "first_name", "last_name"):
        data[c] = data[c] or ""
    data["status"] = data["status"] or "cooldown"
    data["last_seen"] = data["last_seen"] or time.time()
    conn = connect()
    with _lock:
        sets = ", ".join(f"{c} = excluded.{c}" for c in cols if c != "tg_id")
        cur = conn.execute(
            f"INSERT INTO accounts({','.join(cols)})"
            f" VALUES({','.join('?' * len(cols))})"
            f" ON CONFLICT(tg_id) DO UPDATE SET {sets}",
            [data[c] for c in cols])
        conn.commit()
        if cur.lastrowid:
            return cur.lastrowid
        row = conn.execute(
            "SELECT id FROM accounts WHERE tg_id = ?", (data["tg_id"],)).fetchone()
        return row["id"] if row else None


def set_account_stream(account_id, stream_id):
    conn = connect()
    with _lock:
        conn.execute("UPDATE accounts SET stream_id = ? WHERE id = ?",
                     (stream_id, account_id))
        conn.commit()


def delete_account(account_id):
    conn = connect()
    with _lock:
        conn.execute("DELETE FROM accounts WHERE id = ?", (account_id,))
        conn.commit()


def avatar(account_id):
    """BLOB аватарки или None, если её нет. Заглушку рисует вызывающий."""
    row = connect().execute(
        "SELECT avatar FROM accounts WHERE id = ?", (account_id,)).fetchone()
    return row["avatar"] if row and row["avatar"] else None


def session_files():
    rows = connect().execute(
        "SELECT session_file FROM accounts WHERE session_file IS NOT NULL").fetchall()
    return {r["session_file"] for r in rows}


def set_account_status(account_id, status, note=None):
    conn = connect()
    with _lock:
        conn.execute(
            "UPDATE accounts SET status = ?, note = ?, last_seen = ? WHERE id = ?",
            (status, note, time.time(), account_id))
        conn.commit()


# Полная строка аккаунта вместе с его прокси. Ниже её просят и движок, и
# применение пресетов, поэтому запрос один на двоих.
_FULL_ACCOUNT_SQL = (
    "SELECT a.*,"
    " p.scheme AS proxy_scheme, p.host AS proxy_host, p.port AS proxy_port,"
    " p.user AS proxy_user, p.password AS proxy_password"
    " FROM accounts a LEFT JOIN proxies p ON p.id = a.proxy_id"
)


def stream_accounts(stream_id):
    """Полные строки аккаунтов папки плюс прокси — то, чем работает движок.

    streams() отдаёт урезанный вид под список в UI: там нет ни session_file, ни
    прокси, а без них подключаться нечем.
    """
    rows = connect().execute(
        f"{_FULL_ACCOUNT_SQL} WHERE a.stream_id IS ? ORDER BY a.id",
        (stream_id,)).fetchall()
    return [dict(r) for r in rows]


# ---------- применение пресетов ----------

def accounts_for_apply(ids=None, stream_id=None, force=False):
    """Кого оформлять по пресету: строки аккаунтов с прокси.

    Только status='ok': мёртвая сессия не подключится, а отлёживающийся аккаунт
    трогать сменой имени и юзернейма — верный способ добить его окончательно.

    force=False пропускает уже оформленных: смена юзернейма освобождает старый
    и лишний раз светится в истории аккаунта, повторять её без нужды незачем.
    """
    where, args = ["a.status = 'ok'"], []
    if ids is not None:
        if not ids:
            return []
        where.append(f"a.id IN ({','.join('?' * len(ids))})")
        args += list(ids)
    if stream_id is not None:
        where.append("a.stream_id IS ?")
        args.append(stream_id)
    if not force:
        where.append("a.preset_applied_at IS NULL")
    rows = connect().execute(
        f"{_FULL_ACCOUNT_SQL} WHERE {' AND '.join(where)} ORDER BY a.id",
        args).fetchall()
    return [dict(r) for r in rows]


def applied_count(preset_id):
    """Сколько аккаунтов пресета уже оформлено.

    Это сдвиг в списке имён: вторая пачка должна продолжать ряд, а не начинать
    его заново, иначе половина аккаунтов пресета окажется тёзками.
    """
    return connect().execute(
        "SELECT COUNT(*) FROM accounts WHERE account_preset_id = ?"
        " AND preset_applied_at IS NOT NULL", (preset_id,)).fetchone()[0]


def mark_preset_applied(account_id, when=None):
    conn = connect()
    with _lock:
        conn.execute("UPDATE accounts SET preset_applied_at = ? WHERE id = ?",
                     (when if when is not None else time.time(), account_id))
        conn.commit()


_PROFILE_FIELDS = ("first_name", "last_name", "username", "avatar",
                   "channel_id", "channel_title", "channel_username")


def update_account_profile(account_id, **fields):
    """Записывает то, что применение пресета уже поменяло в Telegram.

    Отдельно от add_account: тот заводит строку по tg_id целиком, а здесь
    правится подмножество полей у известной строки.
    """
    cols = [c for c in _PROFILE_FIELDS if c in fields]
    if not cols:
        return
    conn = connect()
    with _lock:
        conn.execute(
            f"UPDATE accounts SET {', '.join(c + ' = ?' for c in cols)}"
            f" WHERE id = ?", [fields[c] for c in cols] + [account_id])
        conn.commit()


# ---------- пресеты ----------

_ACC_FIELDS = ("name", "names", "surnames", "avatar_dir",
               "username_prefix", "username_suffix", "bio")
_CH_FIELDS = ("name", "title", "description", "avatar_dir",
              "username_prefix", "username_suffix", "accounts_per_proxy",
              "post_donor")


def _write_proxies(conn, preset_id, text):
    """Перезаписывает прокси пресета. Разбор — parse_proxy из mock_data.

    Импорт локальный: mock_data тянет flet, а db.py должен оставаться лёгким и
    импортируемым из тестов без GUI.
    """
    from mock_data import parse_proxy

    conn.execute("DELETE FROM proxies WHERE channel_preset_id = ?", (preset_id,))
    for i, raw in enumerate((text or "").splitlines()):
        if not raw.strip():
            continue
        p = parse_proxy(raw) or {}
        conn.execute(
            "INSERT INTO proxies(channel_preset_id, raw, scheme, host, port, user,"
            " password, position) VALUES(?,?,?,?,?,?,?,?)",
            (preset_id, raw.strip(), p.get("scheme"), p.get("host"), p.get("port"),
             p.get("user"), p.get("password"), i))


def _proxy_text(preset_id):
    rows = connect().execute(
        "SELECT raw FROM proxies WHERE channel_preset_id = ? ORDER BY position, id",
        (preset_id,)).fetchall()
    return "\n".join(r["raw"] for r in rows)


def proxies(preset_id):
    """Разобранные прокси пресета, по порядку.

    Непонятые строки (host IS NULL) не отдаём: подключаться через них нечем,
    а в раскладке аккаунтов они бы сдвинули всех остальных.
    """
    rows = connect().execute(
        "SELECT * FROM proxies WHERE channel_preset_id = ? AND host IS NOT NULL"
        " ORDER BY position, id", (preset_id,)).fetchall()
    return [dict(r) for r in rows]


def account_presets():
    rows = connect().execute(
        "SELECT * FROM account_presets ORDER BY position, id").fetchall()
    return [{"id": r["id"], **{f: r[f] for f in _ACC_FIELDS}} for r in rows]


def channel_presets():
    rows = connect().execute(
        "SELECT * FROM channel_presets ORDER BY position, id").fetchall()
    return [{"id": r["id"], **{f: r[f] for f in _CH_FIELDS},
             "proxies": _proxy_text(r["id"])} for r in rows]


def save_preset(kind, data, preset_id=None):
    """Создаёт или обновляет пресет. kind: 'account' | 'channel'."""
    table = "account_presets" if kind == "account" else "channel_presets"
    fields = _ACC_FIELDS if kind == "account" else _CH_FIELDS
    conn = connect()
    with _lock:
        if preset_id is None:
            pos = conn.execute(
                f"SELECT COALESCE(MAX(position), -1) + 1 FROM {table}").fetchone()[0]
            cur = conn.execute(
                f"INSERT INTO {table}({','.join(fields)}, position)"
                f" VALUES({','.join('?' * len(fields))}, ?)",
                [data.get(f, "") for f in fields] + [pos])
            preset_id = cur.lastrowid
        else:
            conn.execute(
                f"UPDATE {table} SET {', '.join(f + ' = ?' for f in fields)}"
                f" WHERE id = ?",
                [data.get(f, "") for f in fields] + [preset_id])
        if kind == "channel":
            _write_proxies(conn, preset_id, data.get("proxies", ""))
        conn.commit()
        return preset_id


def preset_usage(kind, preset_id):
    """Сколько аккаунтов сидит на пресете. Удалять занятый — нельзя."""
    col = "account_preset_id" if kind == "account" else "channel_preset_id"
    return connect().execute(
        f"SELECT COUNT(*) FROM accounts WHERE {col} = ?", (preset_id,)).fetchone()[0]


def delete_preset(kind, preset_id):
    table = "account_presets" if kind == "account" else "channel_presets"
    conn = connect()
    with _lock:
        conn.execute(f"DELETE FROM {table} WHERE id = ?", (preset_id,))
        conn.commit()


def dup_preset(kind, preset_id, data=None):
    """Копия пресета.

    data — состояние из панели, если оно свежее записанного: поля правятся
    прямо в словаре и до «Сохранить» в БД их нет. Без него копируется строка.
    """
    presets = account_presets() if kind == "account" else channel_presets()
    src = data if data is not None else next(
        (p for p in presets if p["id"] == preset_id), None)
    if src is None:
        return None
    data = dict(src)
    data.pop("id", None)
    data["name"] = _free_name(presets, data.get("name") or "Пресет")
    return save_preset(kind, data)


def _free_name(presets, base, suffix="копия"):
    names = {p["name"] for p in presets}
    if base not in names:
        return base
    i, name = 2, f"{base} ({suffix})"
    while name in names:
        i, name = i + 1, f"{base} ({suffix} {i})"
    return name


# Пустой пресет заводится здесь, а не в панели: умолчания живут рядом со схемой.
_NEW_ACCOUNT = {"name": "Новый пресет", "names": "", "surnames": "",
                "avatar_dir": "", "username_prefix": "", "username_suffix": "+4",
                "bio": ""}
_NEW_CHANNEL = {"name": "Новый пресет", "title": "", "description": "",
                "avatar_dir": "", "username_prefix": "", "username_suffix": "+4",
                "accounts_per_proxy": 5, "proxies": "", "post_donor": ""}


def new_preset(kind):
    presets = account_presets() if kind == "account" else channel_presets()
    names = {p["name"] for p in presets}
    data = dict(_NEW_ACCOUNT if kind == "account" else _NEW_CHANNEL)
    base, i = data["name"], 2
    while data["name"] in names:
        data["name"], i = f"{base} {i}", i + 1
    return save_preset(kind, data)


def accounts_on_channel_preset(preset_id):
    """Сколько аккаунтов реально висит на пресете канала.

    Раньше распределение по прокси считало все аккаунты подряд; теперь цифра
    берётся выборкой, как и договаривались.
    """
    return preset_usage("channel", preset_id)


# ---------- настройки рассылки ----------

_BCAST_FLAGS = ("subscribe", "join_chat", "comment_last", "watch_new",
                "match_language", "dm_enabled", "dm_once")
_BCAST_TEXT = ("channels", "comment_prompt", "model", "dm_prompt", "dm_fallback")
_BCAST_RANGES = {"delay_join": ("delay_join_lo", "delay_join_hi"),
                 "delay_comment": ("delay_comment_lo", "delay_comment_hi"),
                 "delay_dm": ("delay_dm_lo", "delay_dm_hi")}


def broadcast(stream_id):
    """Настройки рассылки папки в форме прежнего default_broadcast()."""
    conn = connect()
    row = conn.execute(
        "SELECT * FROM broadcast WHERE stream_id = ?", (stream_id,)).fetchone()
    if row is None:
        with _lock:
            conn.execute(
                "INSERT INTO broadcast(stream_id, channels, comment_prompt, model,"
                " dm_prompt, dm_fallback) VALUES(?,?,?,?,?,?)",
                (stream_id, "", _SEED_COMMENT_PROMPT, DEFAULT_MODEL,
                 _SEED_DM_PROMPT, _SEED_DM_FALLBACK))
            conn.commit()
        row = conn.execute(
            "SELECT * FROM broadcast WHERE stream_id = ?", (stream_id,)).fetchone()
    out = {f: row[f] for f in _BCAST_TEXT}
    out.update({f: bool(row[f]) for f in _BCAST_FLAGS})
    out.update({k: (row[lo], row[hi]) for k, (lo, hi) in _BCAST_RANGES.items()})
    return out


def save_broadcast(stream_id, data):
    cols, vals = [], []
    for f in _BCAST_TEXT:
        if f in data:
            cols.append(f)
            vals.append(data[f])
    for f in _BCAST_FLAGS:
        if f in data:
            cols.append(f)
            vals.append(int(bool(data[f])))
    for key, (lo, hi) in _BCAST_RANGES.items():
        if key in data:
            cols += [lo, hi]
            vals += [int(data[key][0]), int(data[key][1])]
    if not cols:
        return
    conn = connect()
    with _lock:
        conn.execute(
            f"UPDATE broadcast SET {', '.join(c + ' = ?' for c in cols)}"
            f" WHERE stream_id = ?", vals + [stream_id])
        conn.commit()


# ---------- каналы рассылки ----------
# Каналы не общие для папки, а розданные: у каждой ссылки ровно один аккаунт.
# «1 канал — аккаунт. Или там 20 каналов — 1 аккаунт. Чтобы не пересекались».

TARGET_FIELDS = ("account_id", "chat_id", "title", "discussion_id",
                 "last_post_id", "joined", "state", "note")


def parse_channels(text):
    """Строки поля «Каналы» → список ссылок, без пустых и дублей.

    Порядок сохраняем: по нему идёт раздача, и человеку понятнее, когда
    первый канал списка достался первому аккаунту.
    """
    out, seen = [], set()
    for line in (text or "").splitlines():
        s = line.strip().rstrip("/")
        if not s or s in seen:
            continue
        seen.add(s)
        out.append(s)
    return out


def targets(stream_id):
    rows = connect().execute(
        "SELECT * FROM targets WHERE stream_id = ? ORDER BY id",
        (stream_id,)).fetchall()
    return [dict(r) for r in rows]


def account_targets(account_id):
    """Каналы, закреплённые за аккаунтом и годные к работе."""
    rows = connect().execute(
        "SELECT * FROM targets WHERE account_id = ? AND state != 'blocked'"
        " ORDER BY id", (account_id,)).fetchall()
    return [dict(r) for r in rows]


def update_target(target_id, **fields):
    cols = [k for k in fields if k in TARGET_FIELDS]
    if not cols:
        return
    conn = connect()
    with _lock:
        conn.execute(
            f"UPDATE targets SET {', '.join(c + ' = ?' for c in cols)}, ts = ?"
            f" WHERE id = ?",
            [fields[c] for c in cols] + [time.time(), target_id])
        conn.commit()


def sync_targets(stream_id):
    """Сверяет таблицу со списком каналов папки и раздаёт непривязанные.

    Раздаём тому аккаунту, у кого сейчас меньше всего каналов. **Уже
    закреплённое не трогаем никогда**: аккаунт на свой канал подписан и вступил
    в его чат обсуждения, перетасовка при добавлении нового аккаунта увела бы
    канал у того, кто эту работу уже проделал.

    Аккаунтов больше, чем каналов — лишние простаивают, это нормально.
    Аккаунтов нет вовсе — ссылки заводятся с account_id IS NULL и ждут импорта.
    """
    conn = connect()
    links = parse_channels(broadcast(stream_id).get("channels", ""))
    rows = {r["link"]: dict(r) for r in conn.execute(
        "SELECT * FROM targets WHERE stream_id = ?", (stream_id,)).fetchall()}

    with _lock:
        for link in links:
            if link not in rows:
                conn.execute(
                    "INSERT INTO targets(stream_id, link, ts) VALUES(?,?,?)",
                    (stream_id, link, time.time()))
        gone = [link for link in rows if link not in links]
        if gone:
            conn.executemany(
                "DELETE FROM targets WHERE stream_id = ? AND link = ?",
                [(stream_id, link) for link in gone])
        conn.commit()

    # Рабочие аккаунты папки: мёртвый не подключится, а ограниченный Telegram
    # («спам») подключится, но писать не сможет — каналы на него тратить незачем.
    accs = [r["id"] for r in conn.execute(
        "SELECT id FROM accounts WHERE stream_id IS ?"
        " AND status NOT IN ('dead','spam') ORDER BY id",
        (stream_id,)).fetchall()]
    if not accs:
        return targets(stream_id)

    load = {a: 0 for a in accs}
    free = []
    for t in targets(stream_id):
        if t["account_id"] in load:
            load[t["account_id"]] += 1
        else:
            # Либо ссылка новая, либо её аккаунт удалён или умер — в раздачу.
            free.append(t["id"])

    with _lock:
        for tid in free:
            owner = min(load, key=lambda a: (load[a], a))
            load[owner] += 1
            # joined и state сбрасываем: новый владелец никуда не вступал, а
            # прежний блок мог быть личным (бан именно того аккаунта). chat_id и
            # discussion_id — свойства канала, они переезжают как есть.
            conn.execute(
                "UPDATE targets SET account_id = ?, joined = 0, state = 'new',"
                " note = NULL, ts = ? WHERE id = ?",
                (owner, time.time(), tid))
        conn.commit()
    return targets(stream_id)


# ---------- лог и дедупликация ----------

def log_event(kind, text, stream_id=None, account_id=None):
    conn = connect()
    with _lock:
        conn.execute(
            "INSERT INTO events(ts, stream_id, account_id, kind, text)"
            " VALUES(?,?,?,?,?)", (time.time(), stream_id, account_id, kind, text))
        conn.commit()


def clear_events(stream_id=None):
    conn = connect()
    with _lock:
        if stream_id is None:
            conn.execute("DELETE FROM events")
        else:
            conn.execute("DELETE FROM events WHERE stream_id = ?", (stream_id,))
        conn.commit()


def event_counts(stream_id=None, since=None):
    """Сколько событий каждого вида. Отсюда берутся плитки на «Запуске».

    Считаем по той же таблице, из которой рисуется лента под плитками: иначе
    цифра и строки под ней рано или поздно разойдутся.
    """
    sql, args = "SELECT kind, COUNT(*) AS n FROM events", []
    where = []
    if stream_id is not None:
        where.append("stream_id = ?")
        args.append(stream_id)
    if since is not None:
        where.append("ts >= ?")
        args.append(since)
    if where:
        sql += " WHERE " + " AND ".join(where)
    sql += " GROUP BY kind"
    return {r["kind"]: r["n"] for r in connect().execute(sql, args).fetchall()}


def events(stream_id=None, limit=200):
    sql = ("SELECT e.*, a.username FROM events e"
           " LEFT JOIN accounts a ON a.id = e.account_id")
    args = []
    if stream_id is not None:
        sql += " WHERE e.stream_id = ?"
        args.append(stream_id)
    sql += " ORDER BY e.ts DESC LIMIT ?"
    args.append(limit)
    return [dict(r) for r in connect().execute(sql, args).fetchall()]


def was_commented(account_id, chat_id, message_id):
    return connect().execute(
        "SELECT 1 FROM commented WHERE account_id = ? AND chat_id = ?"
        " AND message_id = ?", (account_id, chat_id, message_id)).fetchone() is not None


def mark_commented(account_id, chat_id, message_id, link=None):
    conn = connect()
    with _lock:
        conn.execute(
            "INSERT OR IGNORE INTO commented(account_id, chat_id, message_id, link, ts)"
            " VALUES(?,?,?,?,?)", (account_id, chat_id, message_id, link, time.time()))
        conn.commit()


def was_dm_replied(account_id, peer_id):
    return connect().execute(
        "SELECT 1 FROM dm_replied WHERE account_id = ? AND peer_id = ?",
        (account_id, peer_id)).fetchone() is not None


def mark_dm_replied(account_id, peer_id):
    conn = connect()
    with _lock:
        conn.execute(
            "INSERT OR IGNORE INTO dm_replied(account_id, peer_id, ts) VALUES(?,?,?)",
            (account_id, peer_id, time.time()))
        conn.commit()
