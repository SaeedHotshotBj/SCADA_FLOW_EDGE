"""Shared process-wide lock for the Edge SQLite database."""

import threading

DB_LOCK = threading.RLock()
