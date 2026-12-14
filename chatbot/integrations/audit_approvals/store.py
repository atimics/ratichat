"""SQLite record of which card belongs to which lead issue."""

import sqlite3
import time
from contextlib import contextmanager


class CardStore:
    def __init__(self, db_path, now=time.time):
        self.db_path = str(db_path)
        self.now = now
        self._memory = sqlite3.connect(":memory:") if self.db_path == ":memory:" else None
        with self._db() as db:
            db.executescript("""
                CREATE TABLE IF NOT EXISTS ratiaudit_cards (
                    platform TEXT NOT NULL, issue_number INTEGER NOT NULL,
                    channel_id TEXT NOT NULL, message_id TEXT NOT NULL,
                    state TEXT NOT NULL DEFAULT 'pending',
                    created_at REAL NOT NULL, updated_at REAL NOT NULL,
                    PRIMARY KEY(platform, issue_number)
                );
                CREATE UNIQUE INDEX IF NOT EXISTS ratiaudit_cards_message
                    ON ratiaudit_cards(platform, channel_id, message_id);
            """)

    @contextmanager
    def _db(self):
        db = self._memory or sqlite3.connect(self.db_path, timeout=5)
        db.row_factory = sqlite3.Row
        try:
            with db:
                yield db
        finally:
            if self._memory is None:
                db.close()

    def by_issue(self, platform, issue_number):
        with self._db() as db:
            row = db.execute("SELECT * FROM ratiaudit_cards WHERE platform=? AND issue_number=?",
                             (platform, int(issue_number))).fetchone()
        return dict(row) if row else None

    def by_message(self, platform, channel_id, message_id):
        with self._db() as db:
            row = db.execute("SELECT * FROM ratiaudit_cards WHERE platform=? AND channel_id=? AND message_id=?",
                             (platform, str(channel_id), str(message_id))).fetchone()
        return dict(row) if row else None

    def save(self, platform, issue_number, channel_id, message_id):
        stamp = self.now()
        with self._db() as db:
            db.execute("INSERT OR IGNORE INTO ratiaudit_cards VALUES (?,?,?,?,'pending',?,?)",
                       (platform, int(issue_number), str(channel_id), str(message_id), stamp, stamp))

    def set_state(self, issue_number, state):
        with self._db() as db:
            db.execute("UPDATE ratiaudit_cards SET state=?, updated_at=? WHERE issue_number=?",
                       (state, self.now(), int(issue_number)))
