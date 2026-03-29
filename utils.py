"""
utils.py — Helper functions for the DTN Messaging System.

Provides:
  - UUID-based message ID generation
  - ISO 8601 timestamp generation
  - Dual-output logging (console + file)
  - Configuration load/save
  - Local IP address detection
  - Shared constants
"""

import uuid
import socket
import json
import os
import logging
from datetime import datetime, timezone

# ──────────────────────────── Constants ────────────────────────────
DEFAULT_TCP_PORT = 5000          # Default port for TCP message exchange
DISCOVERY_PORT = 5001            # UDP port for auto-discovery beacons
BEACON_INTERVAL = 5              # Seconds between discovery beacons
FORWARD_INTERVAL = 10            # Seconds between forwarding sweeps
MAX_TTL = 3600                   # Default message TTL in seconds (1 hour)
MAX_RETRIES = 3                  # Max send retries before giving up
RETRY_BACKOFF = 2                # Exponential backoff base (seconds)
MAX_MESSAGE_SIZE = 65536         # 64 KB max message size
BUFFER_SIZE = 4096               # TCP receive buffer size
HEADER_SIZE = 4                  # 4-byte length-prefix header

# Default config file path (relative to working directory)
CONFIG_FILE = "config.json"
MESSAGES_FILE = "messages.json"
DELIVERED_FILE = "delivered.json"
LOG_FILE = "dtn.log"


# ──────────────────────────── ID & Time ────────────────────────────

def generate_message_id() -> str:
    """Generate a unique message ID using UUID4.
    
    Returns:
        str: A unique UUID string, e.g. '550e8400-e29b-41d4-a716-446655440000'
    """
    return str(uuid.uuid4())


def get_timestamp() -> str:
    """Get the current UTC time as an ISO 8601 string.
    
    Returns:
        str: ISO 8601 timestamp, e.g. '2026-03-28T19:45:00+00:00'
    """
    return datetime.now(timezone.utc).isoformat()


# ──────────────────────────── Logging ──────────────────────────────

def setup_logger(name: str = "DTN", log_file: str = None) -> logging.Logger:
    """Set up a logger that writes to both console and a log file.
    
    Args:
        name:     Logger name (appears in log entries).
        log_file: Path to log file. Defaults to LOG_FILE constant.
    
    Returns:
        logging.Logger: Configured logger instance.
    """
    if log_file is None:
        log_file = LOG_FILE

    logger = logging.getLogger(name)
    logger.setLevel(logging.DEBUG)

    # Prevent adding duplicate handlers if called multiple times
    if logger.handlers:
        return logger

    # Log format: timestamp | level | logger name | message
    formatter = logging.Formatter(
        fmt="%(asctime)s | %(levelname)-7s | %(name)-10s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S"
    )

    # Console handler (INFO and above)
    console_handler = logging.StreamHandler()
    console_handler.setLevel(logging.INFO)
    console_handler.setFormatter(formatter)
    logger.addHandler(console_handler)

    # File handler (DEBUG and above — captures everything)
    file_handler = logging.FileHandler(log_file, encoding="utf-8")
    file_handler.setLevel(logging.DEBUG)
    file_handler.setFormatter(formatter)
    logger.addHandler(file_handler)

    return logger


# ──────────────────────────── Config ───────────────────────────────

def default_config() -> dict:
    """Return a default configuration dictionary.
    
    Returns:
        dict: Default config with placeholder values.
    """
    return {
        "node_name": "NodeA",
        "tcp_port": DEFAULT_TCP_PORT,
        "discovery_port": DISCOVERY_PORT,
        "known_peers": [],          # List of {"name": ..., "ip": ..., "port": ...}
        "enable_discovery": True,
        "enable_delay_simulation": False,
        "simulated_delay_sec": 2,
        "message_ttl_sec": MAX_TTL,
        "forward_interval_sec": FORWARD_INTERVAL,
        "beacon_interval_sec": BEACON_INTERVAL
    }


def load_config(path: str = None) -> dict:
    """Load configuration from a JSON file.  Creates a default file if missing.
    
    Args:
        path: Path to config file. Defaults to CONFIG_FILE constant.
    
    Returns:
        dict: Configuration dictionary.
    """
    if path is None:
        path = CONFIG_FILE

    if not os.path.exists(path):
        config = default_config()
        save_config(config, path)
        return config

    with open(path, "r", encoding="utf-8") as f:
        config = json.load(f)

    # Merge with defaults so new keys are always present
    merged = default_config()
    merged.update(config)
    return merged


def save_config(config: dict, path: str = None) -> None:
    """Save configuration to a JSON file.
    
    Args:
        config: Configuration dictionary to save.
        path:   Path to config file. Defaults to CONFIG_FILE constant.
    """
    if path is None:
        path = CONFIG_FILE

    with open(path, "w", encoding="utf-8") as f:
        json.dump(config, f, indent=4, ensure_ascii=False)


# ──────────────────────────── Networking Helpers ───────────────────

def get_local_ip() -> str:
    """Detect the machine's LAN IP address.
    
    Uses a UDP trick: connect to a non-routable address to determine
    which interface would be used, then read its IP.  Falls back to
    '127.0.0.1' if detection fails.
    
    Returns:
        str: LAN IP address string.
    """
    try:
        # This doesn't actually send data — it just determines the route
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
            s.connect(("10.255.255.255", 1))
            ip = s.getsockname()[0]
        return ip
    except Exception:
        return "127.0.0.1"


# ──────────────────────────── Message Builder ─────────────────────

def build_message(source: str, destination: str, data: str,
                  msg_type: str = "DATA", ttl: int = None,
                  msg_id: str = None) -> dict:
    """Build a well-formed DTN message dictionary.
    
    Args:
        source:      Name of the originating node.
        destination: Name of the target node.
        data:        The message payload (text).
        msg_type:    Message type — 'DATA', 'ACK', or 'FORWARD'.
        ttl:         Time-to-live in seconds (defaults to MAX_TTL).
        msg_id:      Optional pre-set message ID (used for ACKs).
    
    Returns:
        dict: Complete DTN message dictionary.
    """
    if ttl is None:
        ttl = MAX_TTL

    return {
        "id": msg_id or generate_message_id(),
        "type": msg_type,
        "source": source,
        "destination": destination,
        "timestamp": get_timestamp(),
        "ttl": ttl,
        "data": data,
        "hops": [],          # Track the relay path
        "delivered": False
    }


def format_message_display(msg: dict) -> str:
    """Format a message dict into a human-readable string for display.
    
    Args:
        msg: DTN message dictionary.
    
    Returns:
        str: Formatted multi-line string.
    """
    hops = " → ".join(msg.get("hops", [])) or "(direct)"
    status = "✔ Delivered" if msg.get("delivered") else "⏳ Pending"
    return (
        f"┌─────────────────────────────────────────────\n"
        f"│ ID:   {msg['id'][:8]}...{msg['id'][-4:]}\n"
        f"│ From: {msg['source']}  →  To: {msg['destination']}\n"
        f"│ Type: {msg['type']}   Status: {status}\n"
        f"│ Time: {msg['timestamp']}\n"
        f"│ TTL:  {msg['ttl']}s   Hops: {hops}\n"
        f"│ Data: {msg['data']}\n"
        f"└─────────────────────────────────────────────"
    )
