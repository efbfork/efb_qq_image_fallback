"""The pictures still to be filled in and the identifiers of those seen, in
the database of efb-telegram-master (ETM), through its connections."""
from __future__ import annotations

import logging
import time
from typing import cast

from efb_telegram_master.db import BaseModel, ContentTextField, database
from efb_telegram_master.db_runtime import connection_scope
from peewee import (
    AutoField,
    BigIntegerField,
    BooleanField,
    CompositeKey,
    Database,
    DoubleField,
    Expression,
    IntegerField,
    TextField,
)

log = logging.getLogger(__name__)

# ETM's database is a proxy for one; its connection_scope is typed for the database itself.
_database = cast(Database, database)


class PendingRow(BaseModel):
    """A message whose picture is still to be filled in; one row per message."""

    id = AutoField()
    hash = TextField(index=True)
    msg_uid = TextField()
    chat_module_id = TextField()
    chat_uid = TextField()
    message_text = ContentTextField(default="")
    author_uid = TextField(null=True)
    author_name = ContentTextField(null=True)
    author_alias = ContentTextField(null=True)
    author_kind = TextField(default="member")
    original_url = TextField(null=True)  # the picture's address at QQ; the hash of a shop sticker is its id
    first_seen = DoubleField(default=time.time)
    attempts = IntegerField(default=0)
    next_try_at = DoubleField(default=time.time)
    # How the picture is delivered: a 'placeholder' row points at an image message, or at the name a failed shop
    # sticker arrived as, that is edited in place; a 'text' row at a failure text, which gets the picture as a reply.
    kind = TextField(default="placeholder")
    sticker = BooleanField(default=False)  # QQ marked the picture as a sticker

    class Meta:  # pyrefly: ignore[bad-override]  # peewee reads the Meta of each model class by itself
        table_name = "image_pending"
        indexes = ((("chat_module_id", "chat_uid", "msg_uid"), True),)


class Sighting(BaseModel):
    """One sighting of a QQ image: its identifiers and the message it came in."""

    md5 = TextField()
    appid = TextField(default="")
    fileid = TextField(default="")  # never carries an rkey
    fileid_time = BigIntegerField(null=True)  # the upload time inside the fileid, in unix seconds
    chat_module_id = TextField(default="")
    chat_uid = TextField(default="")
    msg_uid = TextField(default="")
    seen_at = DoubleField(default=time.time)

    class Meta:  # pyrefly: ignore[bad-override]  # peewee reads the Meta of each model class by itself
        table_name = "image_sighting"
        # The message comes first: pictures are looked up by it.
        primary_key = CompositeKey("chat_module_id", "chat_uid", "msg_uid", "md5", "fileid")


class Queue:
    """Rows go in as dicts of their columns. Every call gives its database
    connection back."""

    def __init__(self) -> None:
        # Rows whose removal failed. They stay hidden until one works, so that
        # a picture that went out is not sent again.
        self._gone: set[int] = set()
        with connection_scope(_database):
            database.create_tables([PendingRow, Sighting])

    def enqueue(self, row: dict[str, object]) -> bool:
        """Insert a pending entry. Returns True if inserted, False if it
        was already present (same chat+msg) or could not be stored: the
        message it belongs to goes on regardless. Idempotent by design.
        """
        try:
            return _add(PendingRow, row)
        except Exception:
            log.exception("queueing hash=%s for a later fill failed", row["hash"])
            return False

    def add_sighting(self, row: dict[str, object]) -> None:
        """Store a sighting, unless it is already stored."""
        _add(Sighting, row)

    def due(self, limit: int = 100) -> list[PendingRow]:
        return self._rows(PendingRow.next_try_at <= time.time(), limit=limit)  # pyrefly: ignore[unsupported-operation]  # pyrefly does not bind the operators of peewee's stubs

    def all_pending(self, limit: int | None = None) -> list[PendingRow]:
        return self._rows(limit=limit)

    def pending_by_hashes(self, hashes: list[str]) -> list[PendingRow]:
        return self._rows(PendingRow.hash.in_(hashes))  # pyrefly: ignore[bad-argument-count, bad-argument-type]  # pyrefly does not bind the operators of peewee's stubs

    def _rows(self, *where: Expression, limit: int | None = None) -> list[PendingRow]:
        rows = PendingRow.select().where(PendingRow.id.not_in(self._gone), *where)  # pyrefly: ignore[bad-argument-count, bad-argument-type]  # pyrefly does not bind the operators of peewee's stubs
        with connection_scope(_database):
            return list(rows.order_by(PendingRow.next_try_at, PendingRow.id).limit(limit))

    def has_hash(self, hash_: str) -> bool:
        with connection_scope(_database):
            return PendingRow.select().where(PendingRow.hash == hash_).exists()

    def reschedule(self, row_id: int, attempts: int, next_try_at: float) -> None:
        with connection_scope(_database):
            PendingRow.update(attempts=attempts, next_try_at=next_try_at).where(PendingRow.id == row_id).execute()

    def defer(self, row_id: int, next_try_at: float) -> None:
        with connection_scope(_database):
            PendingRow.update(next_try_at=next_try_at).where(PendingRow.id == row_id).execute()

    def remove(self, row_id: int) -> None:
        self._gone.add(row_id)
        with connection_scope(_database):
            PendingRow.delete().where(PendingRow.id.in_(self._gone)).execute()  # pyrefly: ignore[bad-argument-count, bad-argument-type]  # pyrefly does not bind the operators of peewee's stubs
        self._gone.clear()

    def count(self) -> int:
        with connection_scope(_database):
            return PendingRow.select().count()


def _add(model: type[BaseModel], row: dict[str, object]) -> bool:
    """Insert the row, unless it is there already. Returns whether it was
    inserted."""
    with connection_scope(_database):
        return model.insert(row).on_conflict_ignore().as_rowcount().execute() == 1
