"""
network.py — TCP socket server and client for DTN message exchange.

Implements:
  - DTNServer:  Threaded TCP server that receives messages from peers.
  - DTNClient:  Sends messages to peers with retry + exponential backoff.
  - Length-prefixed JSON framing (4-byte big-endian header).
  - Configurable delay simulation for realistic DTN behavior.
"""

import json
import socket
import struct
import threading
import time
from utils import (
    setup_logger, BUFFER_SIZE, HEADER_SIZE,
    MAX_MESSAGE_SIZE, MAX_RETRIES, RETRY_BACKOFF
)


class DTNServer:
    """Threaded TCP server that listens for incoming DTN messages.
    
    When a message arrives it is passed to a user-supplied callback
    for routing / storage.
    
    Attributes:
        host:           Bind address (usually '0.0.0.0').
        port:           TCP port to listen on.
        on_message_cb:  Callback(msg_dict) invoked for each received message.
        running:        Server running flag.
    """

    def __init__(self, host: str, port: int, on_message_cb=None):
        """Initialise the server.
        
        Args:
            host:          Address to bind (use '0.0.0.0' for all interfaces).
            port:          TCP port number.
            on_message_cb: Callback function that receives a message dict.
        """
        self.host = host
        self.port = port
        self.on_message_cb = on_message_cb
        self.running = False
        self.logger = setup_logger("Server")
        self._server_socket = None
        self._thread = None

    def start(self) -> None:
        """Start the TCP server in a background daemon thread."""
        self.running = True
        self._thread = threading.Thread(target=self._listen, daemon=True)
        self._thread.start()
        self.logger.info(f"🟢 TCP server started on {self.host}:{self.port}")

    def stop(self) -> None:
        """Gracefully stop the server."""
        self.running = False
        if self._server_socket:
            try:
                self._server_socket.close()
            except OSError:
                pass
        self.logger.info("🔴 TCP server stopped.")

    def _listen(self) -> None:
        """Main server loop — accept connections and handle them."""
        self._server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._server_socket.settimeout(1.0)  # Allow periodic running-flag checks

        try:
            self._server_socket.bind((self.host, self.port))
            self._server_socket.listen(5)
        except OSError as e:
            self.logger.error(f"Cannot bind to {self.host}:{self.port} — {e}")
            self.running = False
            return

        while self.running:
            try:
                conn, addr = self._server_socket.accept()
                # Handle each client in its own thread
                handler = threading.Thread(
                    target=self._handle_client,
                    args=(conn, addr),
                    daemon=True
                )
                handler.start()
            except socket.timeout:
                continue  # loop back and re-check self.running
            except OSError:
                if self.running:
                    self.logger.error("Server socket error.")
                break

    def _handle_client(self, conn: socket.socket, addr: tuple) -> None:
        """Handle a single incoming TCP connection.
        
        Protocol:
          1. Read 4-byte big-endian length prefix.
          2. Read exactly that many bytes of JSON payload.
          3. Decode and pass to callback.
          4. Close connection.
        """
        self.logger.debug(f"Connection from {addr[0]}:{addr[1]}")
        try:
            conn.settimeout(10.0)

            # Step 1: Read the 4-byte header
            header = self._recv_exact(conn, HEADER_SIZE)
            if header is None:
                return
            msg_len = struct.unpack("!I", header)[0]

            # Sanity check
            if msg_len > MAX_MESSAGE_SIZE:
                self.logger.warning(f"Message too large ({msg_len} bytes) from {addr}")
                return

            # Step 2: Read the payload
            payload = self._recv_exact(conn, msg_len)
            if payload is None:
                return

            # Step 3: Decode JSON
            try:
                msg = json.loads(payload.decode("utf-8"))
            except (json.JSONDecodeError, UnicodeDecodeError) as e:
                self.logger.warning(f"Invalid JSON from {addr}: {e}")
                return

            self.logger.info(
                f"📨 Received {msg.get('type', '?')} message "
                f"from {msg.get('source', '?')} → {msg.get('destination', '?')} "
                f"(id={msg.get('id', '?')[:8]}...)"
            )

            # Step 4: Invoke the callback
            if self.on_message_cb:
                self.on_message_cb(msg, addr)

        except socket.timeout:
            self.logger.warning(f"Timeout reading from {addr}")
        except Exception as e:
            self.logger.error(f"Error handling client {addr}: {e}")
        finally:
            conn.close()

    @staticmethod
    def _recv_exact(conn: socket.socket, n: int) -> bytes | None:
        """Read exactly n bytes from a socket.
        
        Returns:
            bytes if successful, None on connection drop.
        """
        data = b""
        while len(data) < n:
            chunk = conn.recv(min(n - len(data), BUFFER_SIZE))
            if not chunk:
                return None
            data += chunk
        return data


class DTNClient:
    """Sends DTN messages to peers over TCP with retry support.
    
    Messages are JSON-encoded with a 4-byte length prefix.
    
    Attributes:
        delay_enabled:  Whether to simulate network delay before sending.
        delay_seconds:  Simulated delay duration.
    """

    def __init__(self, delay_enabled: bool = False, delay_seconds: float = 2.0):
        """Initialise the client.
        
        Args:
            delay_enabled: Enable artificial delay simulation.
            delay_seconds: How many seconds to delay (if enabled).
        """
        self.delay_enabled = delay_enabled
        self.delay_seconds = delay_seconds
        self.logger = setup_logger("Client")

    def send_message(self, ip: str, port: int, msg: dict) -> bool:
        """Send a single message to a peer.
        
        Args:
            ip:   Peer's IP address.
            port: Peer's TCP port.
            msg:  DTN message dictionary.
        
        Returns:
            True if sent successfully, False on failure.
        """
        # Simulate network delay if enabled
        if self.delay_enabled:
            self.logger.debug(f"⏱️  Simulating {self.delay_seconds}s network delay...")
            time.sleep(self.delay_seconds)

        try:
            payload = json.dumps(msg, ensure_ascii=False).encode("utf-8")
            header = struct.pack("!I", len(payload))

            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
                s.settimeout(10.0)
                s.connect((ip, port))
                s.sendall(header + payload)

            self.logger.info(
                f"📤 Sent {msg.get('type', '?')} to {ip}:{port} "
                f"(id={msg.get('id', '?')[:8]}...)"
            )
            return True

        except ConnectionRefusedError:
            self.logger.warning(f"❌ Connection refused by {ip}:{port}")
        except socket.timeout:
            self.logger.warning(f"❌ Connection timed out to {ip}:{port}")
        except OSError as e:
            self.logger.warning(f"❌ Network error sending to {ip}:{port}: {e}")

        return False

    def send_with_retry(self, ip: str, port: int, msg: dict,
                        retries: int = None) -> bool:
        """Send a message with exponential-backoff retries.
        
        Args:
            ip:      Peer's IP address.
            port:    Peer's TCP port.
            msg:     DTN message dictionary.
            retries: Max retry attempts (defaults to MAX_RETRIES).
        
        Returns:
            True if eventually sent, False after all retries exhausted.
        """
        if retries is None:
            retries = MAX_RETRIES

        for attempt in range(1, retries + 1):
            self.logger.debug(f"Send attempt {attempt}/{retries} to {ip}:{port}")
            if self.send_message(ip, port, msg):
                return True

            if attempt < retries:
                wait = RETRY_BACKOFF ** attempt
                self.logger.info(f"⏳ Retrying in {wait}s... (attempt {attempt}/{retries})")
                time.sleep(wait)

        self.logger.error(
            f"💀 Failed to send to {ip}:{port} after {retries} attempts. "
            f"Message {msg.get('id', '?')[:8]}... will be stored for later."
        )
        return False

    def forward_to_peers(self, msg: dict, peers: list[dict],
                         exclude_ips: list[str] = None) -> list[str]:
        """Forward a message to all known peers (except excluded ones).
        
        Args:
            msg:         DTN message dictionary.
            peers:       List of peer dicts with 'ip' and 'port' keys.
            exclude_ips: IP addresses to skip (e.g., the sender).
        
        Returns:
            List of IPs that received the message successfully.
        """
        if exclude_ips is None:
            exclude_ips = []

        successful = []
        for peer in peers:
            if peer["ip"] in exclude_ips:
                continue
            if self.send_message(peer["ip"], peer["port"], msg):
                successful.append(peer["ip"])

        return successful
