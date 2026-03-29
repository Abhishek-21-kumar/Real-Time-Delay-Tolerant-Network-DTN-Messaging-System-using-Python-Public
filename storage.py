"""
storage.py — Thread-safe JSON-based message storage for the DTN system.

Provides:
  - Persistent message storage in messages.json
  - Delivery confirmations in delivered.json
  - Duplicate detection by message UUID
  - TTL-based message expiry / cleanup
  - Thread-safe access via threading.Lock
"""

import json
import os
import threading
from datetime import datetime, timezone
from utils import (
    MESSAGES_FILE, DELIVERED_FILE, setup_logger, get_timestamp
)


class MessageStore:
    """Manages DTN message persistence with deduplication and TTL.
    
    All public methods are thread-safe.
    
    Attributes:
        messages_file:   Path to the pending-messages JSON file.
        delivered_file:  Path to the delivered-messages JSON file.
        logger:          Logger instance.
    """

    def __init__(self, messages_file: str = None, delivered_file: str = None):
        """Initialise the store and load existing data from disk.
        
        Args:
            messages_file:  Override default messages file path.
            delivered_file: Override default delivered file path.
        """
        self.messages_file = messages_file or MESSAGES_FILE
        self.delivered_file = delivered_file or DELIVERED_FILE
        self.logger = setup_logger("Storage")
        self._lock = threading.Lock()

        # In-memory caches (loaded from / synced to disk)
        self._messages: list[dict] = []       # Pending messages
        self._delivered: list[dict] = []      # Delivered messages
        self._seen_ids: set[str] = set()      # All known message IDs

        self._load_from_disk()

    # ────────────────────── Disk I/O ──────────────────────

    def _load_from_disk(self) -> None:
        """Load messages and delivered lists from JSON files."""
        self._messages = self._read_json(self.messages_file)
        self._delivered = self._read_json(self.delivered_file)

        # Populate the seen-IDs set from both stores
        for msg in self._messages + self._delivered:
            self._seen_ids.add(msg["id"])

        self.logger.info(
            f"Loaded {len(self._messages)} pending, "
            f"{len(self._delivered)} delivered messages from disk."
        )

    def _save_messages(self) -> None:
        """Persist the pending messages list to disk."""
        self._write_json(self.messages_file, self._messages)

    def _save_delivered(self) -> None:
        """Persist the delivered messages list to disk."""
        self._write_json(self.delivered_file, self._delivered)

    @staticmethod
    def _read_json(path: str) -> list:
        """Read a JSON array from a file. Returns [] if file missing/corrupt."""
        if not os.path.exists(path):
            return []
        try:
            with open(path, "r", encoding="utf-8") as f:
                data = json.load(f)
            return data if isinstance(data, list) else []
        except (json.JSONDecodeError, IOError):
            return []

    @staticmethod
    def _write_json(path: str, data: list) -> None:
        """Write a JSON array to a file atomically."""
        tmp = path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=2, ensure_ascii=False)
        # Atomic rename (best-effort on Windows)
        if os.path.exists(path):
            os.replace(tmp, path)
        else:
            os.rename(tmp, path)

    # ────────────────────── Public API ─────────────────────

    def store_message(self, msg: dict) -> bool:
        """Store a message if it hasn't been seen before.
        
        Args:
            msg: DTN message dictionary (must contain 'id' key).
        
        Returns:
            True if stored (new message), False if duplicate.
        """
        with self._lock:
            if msg["id"] in self._seen_ids:
                self.logger.debug(f"Duplicate message ignored: {msg['id'][:8]}")
                return False

            self._messages.append(msg)
            self._seen_ids.add(msg["id"])
            self._save_messages()
            self.logger.info(
                f"📥 Stored message {msg['id'][:8]}... "
                f"({msg['source']} → {msg['destination']})"
            )
            return True

    def mark_delivered(self, msg_id: str) -> bool:
        """Move a message from pending to delivered.
        
        Args:
            msg_id: The UUID of the message to mark.
        
        Returns:
            True if message was found and moved, False otherwise.
        """
        with self._lock:
            for i, msg in enumerate(self._messages):
                if msg["id"] == msg_id:
                    msg["delivered"] = True
                    msg["delivered_at"] = get_timestamp()
                    self._delivered.append(msg)
                    self._messages.pop(i)
                    self._save_messages()
                    self._save_delivered()
                    self.logger.info(f"✅ Message {msg_id[:8]}... marked as delivered.")
                    return True

            # Check if already delivered
            for msg in self._delivered:
                if msg["id"] == msg_id:
                    self.logger.debug(f"Message {msg_id[:8]}... already delivered.")
                    return True

            self.logger.warning(f"Message {msg_id[:8]}... not found for delivery mark.")
            return False

    def is_duplicate(self, msg_id: str) -> bool:
        """Check if a message ID has been seen before.
        
        Args:
            msg_id: The UUID to check.
        
        Returns:
            True if already seen, False otherwise.
        """
        with self._lock:
            return msg_id in self._seen_ids

    def get_pending_messages(self, destination: str = None) -> list[dict]:
        """Retrieve pending (undelivered) messages.
        
        Args:
            destination: If provided, filter by destination node name.
        
        Returns:
            List of pending message dicts (copies).
        """
        with self._lock:
            if destination:
                return [
                    msg.copy() for msg in self._messages
                    if msg["destination"] == destination
                ]
            return [msg.copy() for msg in self._messages]

    def get_delivered_messages(self) -> list[dict]:
        """Retrieve all delivered messages.
        
        Returns:
            List of delivered message dicts (copies).
        """
        with self._lock:
            return [msg.copy() for msg in self._delivered]

    def get_all_messages(self) -> list[dict]:
        """Retrieve all messages (pending + delivered).
        
        Returns:
            Combined list sorted by timestamp.
        """
        with self._lock:
            combined = [m.copy() for m in self._messages + self._delivered]
            combined.sort(key=lambda m: m.get("timestamp", ""))
            return combined

    def cleanup_expired(self, default_ttl: int = 3600) -> int:
        """Remove messages whose TTL has expired.
        
        Args:
            default_ttl: Fallback TTL in seconds if message has none.
        
        Returns:
            Number of messages removed.
        """
        now = datetime.now(timezone.utc)
        removed = 0

        with self._lock:
            remaining = []
            for msg in self._messages:
                try:
                    created = datetime.fromisoformat(msg["timestamp"])
                    ttl = msg.get("ttl", default_ttl)
                    age = (now - created).total_seconds()
                    if age > ttl:
                        self.logger.info(
                            f"🗑️  Expired message {msg['id'][:8]}... "
                            f"(age={age:.0f}s > TTL={ttl}s)"
                        )
                        removed += 1
                        continue
                except (ValueError, KeyError):
                    pass  # Keep messages with unparseable timestamps
                remaining.append(msg)

            if removed:
                self._messages = remaining
                self._save_messages()
                self.logger.info(f"Cleanup complete: {removed} expired message(s) removed.")

        return removed

    def get_stats(self) -> dict:
        """Return storage statistics.
        
        Returns:
            dict with counts of pending, delivered, and total messages.
        """
        with self._lock:
            return {
                "pending": len(self._messages),
                "delivered": len(self._delivered),
                "total_seen": len(self._seen_ids)
            }
