"""SQLite-backed persistent retry queue.

Survives middleware restarts. One row per (chat_uid, msg_uid) pair.

Every row's message is edited to show the recovered image. kind says what
it is: 'placeholder' rows point at an image message, or at the name a
failed shop sticker arrived as; 'text' rows point at a failure text, which
gets the image as a reply if the edit cannot show it.
sticker is 1 if QQ marked the picture as a sticker.
"""
from __future__ import annotations

import logging
import sqlite3
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Optional

log = logging.getLogger(__name__)


SCHEMA = """
CREATE TABLE IF NOT EXISTS pending (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    hash            TEXT NOT NULL,
    msg_uid         TEXT NOT NULL,
    chat_module_id  TEXT NOT NULL,
    chat_uid        TEXT NOT NULL,
    message_text    TEXT NOT NULL DEFAULT '',
    author_uid      TEXT,
    author_name     TEXT,
    author_alias    TEXT,
    author_kind     TEXT NOT NULL DEFAULT 'member',
    original_url    TEXT,
    first_seen      REAL NOT NULL,
    attempts        INTEGER NOT NULL DEFAULT 0,
    next_try_at     REAL NOT NULL,
    kind            TEXT NOT NULL DEFAULT 'placeholder',
    sticker         INTEGER NOT NULL DEFAULT 0,
    UNIQUE(chat_module_id, chat_uid, msg_uid)
);
CREATE INDEX IF NOT EXISTS idx_due ON pending(next_try_at);
CREATE INDEX IF NOT EXISTS idx_hash ON pending(hash);

CREATE TABLE IF NOT EXISTS image_sighting (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    md5             TEXT NOT NULL,
    appid           TEXT NOT NULL DEFAULT '',
    fileid          TEXT NOT NULL DEFAULT '',
    fileid_time     INTEGER,
    chat_module_id  TEXT NOT NULL DEFAULT '',
    chat_uid        TEXT NOT NULL DEFAULT '',
    msg_uid         TEXT NOT NULL DEFAULT '',
    seen_at         REAL NOT NULL,
    UNIQUE(md5, fileid, chat_module_id, chat_uid, msg_uid)
);
CREATE INDEX IF NOT EXISTS idx_sighting_msg
    ON image_sighting(chat_module_id, chat_uid, msg_uid);
"""


@dataclass
class PendingRow:
    id: int
    hash: str
    msg_uid: str
    chat_module_id: str
    chat_uid: str
    message_text: str
    author_uid: Optional[str]
    author_name: Optional[str]
    author_alias: Optional[str]
    author_kind: str
    original_url: Optional[str]
    first_seen: float
    attempts: int
    next_try_at: float
    kind: str = "placeholder"
    sticker: int = 0


@dataclass
class Sighting:
    """One sighting of a QQ image: its identifiers and the message it came
    in. fileid never carries an rkey; fileid_time is the upload time inside
    the fileid, in unix seconds."""
    md5: str
    appid: str = ""
    fileid: str = ""
    fileid_time: Optional[int] = None
    chat_module_id: str = ""
    chat_uid: str = ""
    msg_uid: str = ""
    seen_at: float = 0.0


@dataclass
class PastFill:
    """An image that failed in the past and should be filled in: the
    message it belongs to and how to deliver it (kind, as in pending).
    author_name, if given, is the name shown for author_uid. url is the
    address of a shop sticker, whose md5 is its id."""
    md5: str
    chat_module_id: str
    chat_uid: str
    msg_uid: str
    kind: str
    author_uid: Optional[str] = None
    author_name: Optional[str] = None
    url: str | None = None


class Queue:
    def __init__(self, path: Path):
        self.path = path
        path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        # IMMEDIATE: a write that another program holds up opens no transaction.
        # Left open, the next read would tie it to the file as it is then, and
        # SQLite would refuse every later write.
        self._con = sqlite3.connect(str(path), check_same_thread=False, isolation_level="IMMEDIATE")
        try:
            # A program that reads the file no longer holds up writes to it.
            self._con.execute("PRAGMA journal_mode=WAL")
        except sqlite3.OperationalError:
            # The file is still in the old mode and is being read right now.
            log.warning("queue file not switched to WAL; the next start tries again", exc_info=True)
        self._con.executescript(SCHEMA)
        self._ensure_columns()
        self._con.commit()

    def _ensure_columns(self) -> None:
        columns = {
            row[1]
            for row in self._con.execute("PRAGMA table_info(pending)").fetchall()
        }
        migrations = (
            (
                "message_text",
                "ALTER TABLE pending ADD COLUMN message_text TEXT NOT NULL DEFAULT ''",
            ),
            ("author_uid", "ALTER TABLE pending ADD COLUMN author_uid TEXT"),
            ("author_name", "ALTER TABLE pending ADD COLUMN author_name TEXT"),
            ("author_alias", "ALTER TABLE pending ADD COLUMN author_alias TEXT"),
            (
                "author_kind",
                "ALTER TABLE pending ADD COLUMN author_kind TEXT NOT NULL DEFAULT 'member'",
            ),
            (
                "kind",
                "ALTER TABLE pending ADD COLUMN kind TEXT NOT NULL DEFAULT 'placeholder'",
            ),
            ("sticker", "ALTER TABLE pending ADD COLUMN sticker INTEGER NOT NULL DEFAULT 0"),
        )
        for name, sql in migrations:
            if name not in columns:
                self._con.execute(sql)

    def close(self) -> None:
        with self._lock:
            self._con.close()

    def enqueue(
        self,
        hash_: str,
        msg_uid: str,
        chat_module_id: str,
        chat_uid: str,
        message_text: str,
        author_uid: Optional[str],
        author_name: Optional[str],
        author_alias: Optional[str],
        author_kind: str,
        original_url: Optional[str],
        first_try_at: float,
        kind: str = "placeholder",
        sticker: bool = False,
    ) -> bool:
        """Insert a pending entry. Returns True if inserted, False if it
        was already present (same chat+msg) or could not be stored: the
        message it belongs to goes on regardless. Idempotent by design.
        """
        now = time.time()
        with self._lock:
            try:
                self._con.execute(
                    """
                    INSERT INTO pending
                        (hash, msg_uid, chat_module_id, chat_uid,
                         message_text, author_uid, author_name, author_alias,
                         author_kind, original_url, first_seen, attempts, next_try_at,
                         kind, sticker)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?, ?)
                    """,
                    (hash_, msg_uid, chat_module_id, chat_uid,
                     message_text, author_uid, author_name, author_alias,
                     author_kind, original_url, now, first_try_at, kind, sticker),
                )
                self._con.commit()
                return True
            except sqlite3.IntegrityError:
                return False
            except sqlite3.Error:
                log.exception("queueing hash=%s for a later fill failed", hash_)
                return False

    def add_past_fills(self, fills: list[PastFill]) -> int:
        """Store past fills as pending rows, due now, in one transaction.
        A message that already has a row is skipped. Returns how many were
        new."""
        now = time.time()
        with self._lock:
            before = self._con.total_changes
            self._con.executemany(
                """
                INSERT OR IGNORE INTO pending
                    (hash, msg_uid, chat_module_id, chat_uid, author_uid,
                     author_name, author_kind, original_url, first_seen,
                     attempts, next_try_at, kind)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?)
                """,
                [
                    (f.md5, f.msg_uid, f.chat_module_id, f.chat_uid,
                     f.author_uid, f.author_name,
                     "named" if f.author_name else "member",
                     f.url, now, now, f.kind)
                    for f in fills
                ],
            )
            self._con.commit()
            return self._con.total_changes - before

    def add_sightings(self, sightings: list[Sighting]) -> int:
        """Store sightings in one transaction; ones already stored are
        skipped. Returns how many were new."""
        now = time.time()
        with self._lock:
            before = self._con.total_changes
            self._con.executemany(
                """
                INSERT OR IGNORE INTO image_sighting
                    (md5, appid, fileid, fileid_time, chat_module_id,
                     chat_uid, msg_uid, seen_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    (s.md5, s.appid, s.fileid, s.fileid_time, s.chat_module_id,
                     s.chat_uid, s.msg_uid, s.seen_at or now)
                    for s in sightings
                ],
            )
            self._con.commit()
            return self._con.total_changes - before

    def due(self, limit: int = 100) -> list[PendingRow]:
        now = time.time()
        with self._lock:
            rows = self._con.execute(
                """
                SELECT id, hash, msg_uid, chat_module_id, chat_uid,
                       message_text, author_uid, author_name, author_alias,
                       author_kind, original_url, first_seen, attempts, next_try_at, kind,
                       sticker
                FROM pending
                WHERE next_try_at <= ?
                ORDER BY next_try_at ASC
                LIMIT ?
                """,
                (now, limit),
            ).fetchall()
        return [PendingRow(*r) for r in rows]

    def all_pending(self, limit: int = -1) -> list[PendingRow]:
        with self._lock:
            rows = self._con.execute(
                """
                SELECT id, hash, msg_uid, chat_module_id, chat_uid,
                       message_text, author_uid, author_name, author_alias,
                       author_kind, original_url, first_seen, attempts, next_try_at, kind,
                       sticker
                FROM pending
                ORDER BY next_try_at ASC
                LIMIT ?
                """,
                (limit,),
            ).fetchall()
        return [PendingRow(*r) for r in rows]

    def pending_by_hashes(self, hashes: list[str]) -> list[PendingRow]:
        if not hashes:
            return []
        placeholders = ", ".join("?" for _ in hashes)
        with self._lock:
            rows = self._con.execute(
                f"""
                SELECT id, hash, msg_uid, chat_module_id, chat_uid,
                       message_text, author_uid, author_name, author_alias,
                       author_kind, original_url, first_seen, attempts, next_try_at, kind,
                       sticker
                FROM pending
                WHERE hash IN ({placeholders})
                ORDER BY next_try_at ASC
                """,
                tuple(hashes),
            ).fetchall()
        return [PendingRow(*r) for r in rows]

    def has_hash(self, hash_: str) -> bool:
        with self._lock:
            row = self._con.execute(
                "SELECT 1 FROM pending WHERE hash = ? LIMIT 1", (hash_,)
            ).fetchone()
        return row is not None

    def reschedule(self, row_id: int, attempts: int, next_try_at: float) -> None:
        with self._lock:
            self._con.execute(
                "UPDATE pending SET attempts = ?, next_try_at = ? WHERE id = ?",
                (attempts, next_try_at, row_id),
            )
            self._con.commit()

    def defer(self, row_id: int, next_try_at: float) -> None:
        with self._lock:
            self._con.execute(
                "UPDATE pending SET next_try_at = ? WHERE id = ?",
                (next_try_at, row_id),
            )
            self._con.commit()

    def remove(self, row_id: int) -> None:
        with self._lock:
            self._con.execute("DELETE FROM pending WHERE id = ?", (row_id,))
            self._con.commit()

    def count(self) -> int:
        with self._lock:
            return self._con.execute("SELECT COUNT(*) FROM pending").fetchone()[0]

    def earliest_due(self) -> Optional[float]:
        with self._lock:
            r = self._con.execute(
                "SELECT MIN(next_try_at) FROM pending"
            ).fetchone()
        return r[0] if r and r[0] is not None else None
