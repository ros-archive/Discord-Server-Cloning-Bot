"""Persistent storage for per-channel webhooks and source->dest message id mappings.

SQLite is used synchronously but every public method offloads the actual
query to a thread via asyncio.to_thread, so the event loop never blocks on
disk I/O.
"""

from __future__ import annotations

import asyncio
import json
import sqlite3
from pathlib import Path
from typing import NamedTuple, Optional

DB_PATH = Path(__file__).parent / "relay.db"


class WebhookRecord(NamedTuple):
    webhook_id: int
    webhook_token: str


class MessageMapping(NamedTuple):
    dest_message_id: int
    dest_channel_id: int
    webhook_id: int
    webhook_token: str


class FailedMessage(NamedTuple):
    source_message_id: int
    attempts: int


class Database:
    def __init__(self, path: Path = DB_PATH) -> None:
        self._conn = sqlite3.connect(path, check_same_thread=False)
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._init_schema()

    def _init_schema(self) -> None:
        self._conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS webhooks (
                dest_channel_id INTEGER PRIMARY KEY,
                webhook_id INTEGER NOT NULL,
                webhook_token TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS message_map (
                source_message_id INTEGER PRIMARY KEY,
                source_channel_id INTEGER NOT NULL,
                dest_message_id INTEGER NOT NULL,
                dest_channel_id INTEGER NOT NULL,
                webhook_id INTEGER NOT NULL,
                webhook_token TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS emoji_map (
                source_emoji_id INTEGER PRIMARY KEY,
                dest_emoji_id INTEGER NOT NULL
            );

            CREATE TABLE IF NOT EXISTS backfill_cursor (
                source_channel_id INTEGER PRIMARY KEY,
                last_message_id INTEGER NOT NULL
            );

            CREATE TABLE IF NOT EXISTS failed_messages (
                source_message_id INTEGER PRIMARY KEY,
                source_channel_id INTEGER NOT NULL,
                dest_channel_id INTEGER NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 1,
                last_error TEXT
            );

            CREATE TABLE IF NOT EXISTS messages (
                message_id INTEGER PRIMARY KEY,
                channel_id INTEGER NOT NULL,
                guild_id INTEGER,
                author_id INTEGER NOT NULL,
                author_name TEXT NOT NULL,
                author_is_bot INTEGER NOT NULL DEFAULT 0,
                webhook_id INTEGER,
                message_type INTEGER NOT NULL,
                content TEXT NOT NULL,
                created_at TEXT NOT NULL,
                edited_at TEXT,
                deleted_at TEXT,
                reply_to_id INTEGER,
                attachments TEXT NOT NULL DEFAULT '[]',
                embeds TEXT NOT NULL DEFAULT '[]',
                stickers TEXT NOT NULL DEFAULT '[]',
                reactions TEXT NOT NULL DEFAULT '[]'
            );
            CREATE INDEX IF NOT EXISTS idx_messages_channel
                ON messages (channel_id, message_id);

            -- One row per version of a message's content, oldest first
            -- (version 0 is the first content we saw). Latest = messages.content.
            CREATE TABLE IF NOT EXISTS message_edits (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                message_id INTEGER NOT NULL,
                content TEXT NOT NULL,
                embeds TEXT NOT NULL DEFAULT '[]',
                edited_at TEXT NOT NULL,
                recorded_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now'))
            );
            CREATE INDEX IF NOT EXISTS idx_message_edits_message
                ON message_edits (message_id, id);

            CREATE TABLE IF NOT EXISTS settings (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );
            """
        )
        self._conn.commit()
        self._seed_cursor_from_message_map()

    def _seed_cursor_from_message_map(self) -> None:
        """One-time (but idempotent) backfill of backfill_cursor from
        whatever's already in message_map, so upgrading an existing
        relay.db doesn't force a full history rescan on the next
        !backfill -- the cursor starts at the highest source message id
        already relayed per channel and only ever moves forward from
        there.

        Safe to re-run: MAX() means running this again after new messages
        have advanced a channel's cursor further via set_cursor never
        moves it backward.
        """
        self._conn.execute(
            """
            INSERT INTO backfill_cursor (source_channel_id, last_message_id)
            SELECT source_channel_id, MAX(source_message_id)
            FROM message_map
            GROUP BY source_channel_id
            ON CONFLICT(source_channel_id) DO UPDATE SET
                last_message_id = MAX(last_message_id, excluded.last_message_id)
            """
        )
        self._conn.commit()

    # --- webhooks ---------------------------------------------------

    async def get_webhook(self, dest_channel_id: int) -> Optional[WebhookRecord]:
        return await asyncio.to_thread(self._get_webhook, dest_channel_id)

    def _get_webhook(self, dest_channel_id: int) -> Optional[WebhookRecord]:
        row = self._conn.execute(
            "SELECT webhook_id, webhook_token FROM webhooks WHERE dest_channel_id = ?",
            (dest_channel_id,),
        ).fetchone()
        return WebhookRecord(*row) if row else None

    async def save_webhook(self, dest_channel_id: int, webhook_id: int, webhook_token: str) -> None:
        await asyncio.to_thread(self._save_webhook, dest_channel_id, webhook_id, webhook_token)

    def _save_webhook(self, dest_channel_id: int, webhook_id: int, webhook_token: str) -> None:
        self._conn.execute(
            """
            INSERT INTO webhooks (dest_channel_id, webhook_id, webhook_token)
            VALUES (?, ?, ?)
            ON CONFLICT(dest_channel_id) DO UPDATE SET
                webhook_id = excluded.webhook_id,
                webhook_token = excluded.webhook_token
            """,
            (dest_channel_id, webhook_id, webhook_token),
        )
        self._conn.commit()

    # --- message map --------------------------------------------------

    async def get_mapping(self, source_message_id: int) -> Optional[MessageMapping]:
        return await asyncio.to_thread(self._get_mapping, source_message_id)

    def _get_mapping(self, source_message_id: int) -> Optional[MessageMapping]:
        row = self._conn.execute(
            "SELECT dest_message_id, dest_channel_id, webhook_id, webhook_token "
            "FROM message_map WHERE source_message_id = ?",
            (source_message_id,),
        ).fetchone()
        return MessageMapping(*row) if row else None

    async def save_mapping(
        self,
        source_message_id: int,
        source_channel_id: int,
        dest_message_id: int,
        dest_channel_id: int,
        webhook_id: int,
        webhook_token: str,
    ) -> None:
        await asyncio.to_thread(
            self._save_mapping,
            source_message_id,
            source_channel_id,
            dest_message_id,
            dest_channel_id,
            webhook_id,
            webhook_token,
        )

    def _save_mapping(
        self,
        source_message_id: int,
        source_channel_id: int,
        dest_message_id: int,
        dest_channel_id: int,
        webhook_id: int,
        webhook_token: str,
    ) -> None:
        self._conn.execute(
            """
            INSERT INTO message_map
                (source_message_id, source_channel_id, dest_message_id,
                 dest_channel_id, webhook_id, webhook_token)
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT(source_message_id) DO UPDATE SET
                dest_message_id = excluded.dest_message_id,
                dest_channel_id = excluded.dest_channel_id,
                webhook_id = excluded.webhook_id,
                webhook_token = excluded.webhook_token
            """,
            (
                source_message_id,
                source_channel_id,
                dest_message_id,
                dest_channel_id,
                webhook_id,
                webhook_token,
            ),
        )
        self._conn.commit()

    async def already_relayed(self, source_message_id: int) -> bool:
        return (await self.get_mapping(source_message_id)) is not None

    # --- message archive ---------------------------------------------

    async def archive_message(self, row: dict) -> None:
        await asyncio.to_thread(self._archive_message, row)

    def _record_version(self, message_id: int, content: str, embeds_json: str, at: str) -> None:
        """Append a history row unless the latest stored version already has
        this exact content (so unfurl-only edit events and re-scans of an
        unchanged message don't add noise)."""
        last = self._conn.execute(
            "SELECT content FROM message_edits WHERE message_id = ? ORDER BY id DESC LIMIT 1",
            (message_id,),
        ).fetchone()
        if last is None or last[0] != content:
            self._conn.execute(
                "INSERT INTO message_edits (message_id, content, embeds, edited_at) VALUES (?, ?, ?, ?)",
                (message_id, content, embeds_json, at),
            )

    def _archive_message(self, row: dict) -> None:
        # Upsert but keep deleted_at, so re-scanning history doesn't resurrect
        # a message we saw get deleted.
        self._conn.execute(
            """
            INSERT INTO messages
                (message_id, channel_id, guild_id, author_id, author_name,
                 author_is_bot, webhook_id, message_type, content, created_at,
                 edited_at, reply_to_id, attachments, embeds, stickers, reactions)
            VALUES
                (:message_id, :channel_id, :guild_id, :author_id, :author_name,
                 :author_is_bot, :webhook_id, :message_type, :content, :created_at,
                 :edited_at, :reply_to_id, :attachments, :embeds, :stickers, :reactions)
            ON CONFLICT(message_id) DO UPDATE SET
                author_name = excluded.author_name,
                content = excluded.content,
                edited_at = excluded.edited_at,
                attachments = excluded.attachments,
                embeds = excluded.embeds,
                stickers = excluded.stickers,
                reactions = excluded.reactions
            """,
            {
                **row,
                "attachments": json.dumps(row["attachments"]),
                "embeds": json.dumps(row["embeds"]),
                "stickers": json.dumps(row["stickers"]),
                "reactions": json.dumps(row["reactions"]),
            },
        )
        # Baseline version (or, on a re-scan, an edit made while we were offline).
        self._record_version(
            row["message_id"], row["content"], json.dumps(row["embeds"]),
            row["edited_at"] or row["created_at"],
        )
        self._conn.commit()

    async def archive_edit(self, message_id: int, content, embeds, edited_at: str) -> None:
        await asyncio.to_thread(self._archive_edit, message_id, content, embeds, edited_at)

    def _archive_edit(self, message_id: int, content, embeds, edited_at: str) -> None:
        # Only touches rows we already archived; fields absent from the edit
        # payload (None) are left as-is.
        embeds_json = json.dumps(embeds) if embeds is not None else None
        cur = self._conn.execute(
            """
            UPDATE messages SET
                content = COALESCE(?, content),
                embeds = COALESCE(?, embeds),
                edited_at = ?
            WHERE message_id = ?
            """,
            (content, embeds_json, edited_at, message_id),
        )
        if cur.rowcount and content is not None:
            self._record_version(message_id, content, embeds_json or "[]", edited_at)
        self._conn.commit()

    async def archive_delete(self, message_ids: list[int], deleted_at: str) -> None:
        await asyncio.to_thread(self._archive_delete, message_ids, deleted_at)

    def _archive_delete(self, message_ids: list[int], deleted_at: str) -> None:
        self._conn.executemany(
            "UPDATE messages SET deleted_at = ? WHERE message_id = ? AND deleted_at IS NULL",
            [(deleted_at, mid) for mid in message_ids],
        )
        self._conn.commit()

    # --- emoji map ---------------------------------------------------

    async def get_emoji_mapping(self, source_emoji_id: int) -> Optional[int]:
        return await asyncio.to_thread(self._get_emoji_mapping, source_emoji_id)

    def _get_emoji_mapping(self, source_emoji_id: int) -> Optional[int]:
        row = self._conn.execute(
            "SELECT dest_emoji_id FROM emoji_map WHERE source_emoji_id = ?",
            (source_emoji_id,),
        ).fetchone()
        return row[0] if row else None

    async def save_emoji_mapping(self, source_emoji_id: int, dest_emoji_id: int) -> None:
        await asyncio.to_thread(self._save_emoji_mapping, source_emoji_id, dest_emoji_id)

    def _save_emoji_mapping(self, source_emoji_id: int, dest_emoji_id: int) -> None:
        self._conn.execute(
            """
            INSERT INTO emoji_map (source_emoji_id, dest_emoji_id)
            VALUES (?, ?)
            ON CONFLICT(source_emoji_id) DO UPDATE SET
                dest_emoji_id = excluded.dest_emoji_id
            """,
            (source_emoji_id, dest_emoji_id),
        )
        self._conn.commit()

    # --- backfill cursor -----------------------------------------------
    #
    # Tracks the highest source message id !backfill has already walked
    # per channel, so a re-run can ask Discord for only what's new
    # (history(after=cursor)) instead of re-fetching and re-checking the
    # channel's entire history every time.

    async def get_cursor(self, source_channel_id: int) -> Optional[int]:
        return await asyncio.to_thread(self._get_cursor, source_channel_id)

    def _get_cursor(self, source_channel_id: int) -> Optional[int]:
        row = self._conn.execute(
            "SELECT last_message_id FROM backfill_cursor WHERE source_channel_id = ?",
            (source_channel_id,),
        ).fetchone()
        return row[0] if row else None

    async def set_cursor(self, source_channel_id: int, last_message_id: int) -> None:
        await asyncio.to_thread(self._set_cursor, source_channel_id, last_message_id)

    def _set_cursor(self, source_channel_id: int, last_message_id: int) -> None:
        # MAX(...) guards against ever moving the cursor backward, e.g. if
        # calls race or a message id is processed out of order.
        self._conn.execute(
            """
            INSERT INTO backfill_cursor (source_channel_id, last_message_id)
            VALUES (?, ?)
            ON CONFLICT(source_channel_id) DO UPDATE SET
                last_message_id = MAX(last_message_id, excluded.last_message_id)
            """,
            (source_channel_id, last_message_id),
        )
        self._conn.commit()

    async def reset_cursor(self, source_channel_id: int) -> None:
        """Used by `!backfill full` to force a complete history rescan."""
        await asyncio.to_thread(self._reset_cursor, source_channel_id)

    def _reset_cursor(self, source_channel_id: int) -> None:
        self._conn.execute(
            "DELETE FROM backfill_cursor WHERE source_channel_id = ?", (source_channel_id,)
        )
        self._conn.commit()

    # --- failed message retry queue -------------------------------------
    #
    # Only ever holds *retryable* failures (rate limits, Discord-side
    # errors) -- permanent failures (bad payload, too large, etc.) are
    # never inserted, so this table can't accumulate messages that will
    # fail identically forever.

    async def get_failed_messages(self, source_channel_id: int) -> list[FailedMessage]:
        return await asyncio.to_thread(self._get_failed_messages, source_channel_id)

    def _get_failed_messages(self, source_channel_id: int) -> list[FailedMessage]:
        rows = self._conn.execute(
            "SELECT source_message_id, attempts FROM failed_messages WHERE source_channel_id = ?",
            (source_channel_id,),
        ).fetchall()
        return [FailedMessage(*row) for row in rows]

    async def record_failure(
        self, source_message_id: int, source_channel_id: int, dest_channel_id: int, error: str
    ) -> None:
        await asyncio.to_thread(
            self._record_failure, source_message_id, source_channel_id, dest_channel_id, error
        )

    def _record_failure(
        self, source_message_id: int, source_channel_id: int, dest_channel_id: int, error: str
    ) -> None:
        self._conn.execute(
            """
            INSERT INTO failed_messages (source_message_id, source_channel_id, dest_channel_id, attempts, last_error)
            VALUES (?, ?, ?, 1, ?)
            ON CONFLICT(source_message_id) DO UPDATE SET
                attempts = attempts + 1,
                last_error = excluded.last_error
            """,
            (source_message_id, source_channel_id, dest_channel_id, error),
        )
        self._conn.commit()

    async def clear_failure(self, source_message_id: int) -> None:
        await asyncio.to_thread(self._clear_failure, source_message_id)

    def _clear_failure(self, source_message_id: int) -> None:
        self._conn.execute("DELETE FROM failed_messages WHERE source_message_id = ?", (source_message_id,))
        self._conn.commit()

    # --- settings (small persistent key/value store) ----------------------

    async def get_setting(self, key: str) -> Optional[str]:
        return await asyncio.to_thread(self._get_setting, key)

    def _get_setting(self, key: str) -> Optional[str]:
        row = self._conn.execute("SELECT value FROM settings WHERE key = ?", (key,)).fetchone()
        return row[0] if row else None

    async def set_setting(self, key: str, value: str) -> None:
        await asyncio.to_thread(self._set_setting, key, value)

    def _set_setting(self, key: str, value: str) -> None:
        self._conn.execute(
            """
            INSERT INTO settings (key, value) VALUES (?, ?)
            ON CONFLICT(key) DO UPDATE SET value = excluded.value
            """,
            (key, value),
        )
        self._conn.commit()

    async def delete_setting(self, key: str) -> None:
        await asyncio.to_thread(self._delete_setting, key)

    def _delete_setting(self, key: str) -> None:
        self._conn.execute("DELETE FROM settings WHERE key = ?", (key,))
        self._conn.commit()

    def close(self) -> None:
        self._conn.close()
