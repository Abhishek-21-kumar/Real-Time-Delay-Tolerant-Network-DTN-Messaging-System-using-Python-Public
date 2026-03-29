"""
discovery.py — UDP broadcast-based auto-discovery for DTN nodes on a LAN.

Each node periodically broadcasts a beacon announcing its presence.
Other nodes listen for beacons and add newly discovered peers.

Beacon payload (JSON):
  {
    "node_name": "NodeA",
    "ip": "192.168.1.10",
    "port": 5000,
    "timestamp": "2026-03-28T19:50:00+00:00"
  }
"""

import json
import socket
import threading
import time
from utils import (
    setup_logger, get_timestamp, get_local_ip,
    DISCOVERY_PORT, BEACON_INTERVAL
)


class NodeDiscovery:
    """Handles LAN peer discovery via UDP broadcasts.
    
    Runs two background threads:
      - Beacon sender:   Broadcasts this node's presence periodically.
      - Beacon listener: Receives broadcasts from other nodes.
    
    Attributes:
        node_name:  This node's friendly name.
        tcp_port:   The TCP port this node listens on for messages.
        disc_port:  UDP port for discovery beacons.
        interval:   Seconds between beacon broadcasts.
        peers:      Dict of discovered peers keyed by node_name.
        on_discover_cb: Optional callback when a new peer is found.
    """

    def __init__(self, node_name: str, tcp_port: int,
                 disc_port: int = None, interval: float = None,
                 on_discover_cb=None):
        """Initialise the discovery service.
        
        Args:
            node_name:      Friendly name for this node.
            tcp_port:       TCP port this node accepts messages on.
            disc_port:      UDP discovery port (default DISCOVERY_PORT).
            interval:       Beacon interval in seconds (default BEACON_INTERVAL).
            on_discover_cb: Callback(peer_dict) when a new peer is found.
        """
        self.node_name = node_name
        self.tcp_port = tcp_port
        self.disc_port = disc_port or DISCOVERY_PORT
        self.interval = interval or BEACON_INTERVAL
        self.on_discover_cb = on_discover_cb
        self.logger = setup_logger("Discovery")

        self.peers: dict[str, dict] = {}   # {node_name: {name, ip, port, last_seen}}
        self._lock = threading.Lock()
        self.running = False

    def start(self) -> None:
        """Start both beacon sender and listener threads."""
        self.running = True

        sender = threading.Thread(target=self._beacon_sender, daemon=True)
        sender.start()

        listener = threading.Thread(target=self._beacon_listener, daemon=True)
        listener.start()

        self.logger.info(
            f"🔍 Discovery started (UDP port {self.disc_port}, "
            f"interval {self.interval}s)"
        )

    def stop(self) -> None:
        """Stop the discovery service."""
        self.running = False
        self.logger.info("🔍 Discovery stopped.")

    def get_peers(self) -> list[dict]:
        """Return a list of currently known peers.
        
        Returns:
            List of peer dicts: [{name, ip, port, last_seen}, ...]
        """
        with self._lock:
            return list(self.peers.values())

    def add_manual_peer(self, name: str, ip: str, port: int) -> None:
        """Manually register a peer (e.g., from config or CLI).
        
        Args:
            name: Peer node name.
            ip:   Peer IP address.
            port: Peer TCP port.
        """
        with self._lock:
            self.peers[name] = {
                "name": name,
                "ip": ip,
                "port": port,
                "last_seen": get_timestamp()
            }
        self.logger.info(f"➕ Manually added peer: {name} ({ip}:{port})")

    # ────────────────────── Beacon Sender ─────────────────────

    def _beacon_sender(self) -> None:
        """Periodically broadcast a UDP beacon on the LAN."""
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
        sock.settimeout(1.0)

        local_ip = get_local_ip()

        while self.running:
            beacon = {
                "node_name": self.node_name,
                "ip": local_ip,
                "port": self.tcp_port,
                "timestamp": get_timestamp()
            }
            payload = json.dumps(beacon, ensure_ascii=False).encode("utf-8")

            try:
                sock.sendto(payload, ("<broadcast>", self.disc_port))
                self.logger.debug(
                    f"📡 Beacon sent: {self.node_name} @ {local_ip}:{self.tcp_port}"
                )
            except OSError as e:
                self.logger.debug(f"Beacon send error: {e}")

            time.sleep(self.interval)

        sock.close()

    # ────────────────────── Beacon Listener ───────────────────

    def _beacon_listener(self) -> None:
        """Listen for UDP beacons from other nodes."""
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)

        # On Windows, binding to '' allows receiving broadcasts
        try:
            sock.bind(("", self.disc_port))
        except OSError as e:
            self.logger.error(f"Cannot bind discovery listener on port {self.disc_port}: {e}")
            return

        sock.settimeout(1.0)
        self.logger.debug(f"Listening for beacons on UDP port {self.disc_port}")

        while self.running:
            try:
                data, addr = sock.recvfrom(4096)
                self._process_beacon(data, addr)
            except socket.timeout:
                continue
            except OSError:
                if self.running:
                    self.logger.error("Beacon listener socket error.")
                break

        sock.close()

    def _process_beacon(self, data: bytes, addr: tuple) -> None:
        """Parse and handle a received beacon.
        
        Args:
            data: Raw UDP payload bytes.
            addr: (ip, port) tuple of the sender.
        """
        try:
            beacon = json.loads(data.decode("utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError):
            return  # Ignore malformed beacons

        peer_name = beacon.get("node_name")
        peer_ip = beacon.get("ip", addr[0])
        peer_port = beacon.get("port")

        # Ignore our own beacons
        if peer_name == self.node_name:
            return

        if not peer_name or not peer_port:
            return

        is_new = False
        with self._lock:
            if peer_name not in self.peers:
                is_new = True
            self.peers[peer_name] = {
                "name": peer_name,
                "ip": peer_ip,
                "port": peer_port,
                "last_seen": get_timestamp()
            }

        if is_new:
            self.logger.info(f"🆕 Discovered new peer: {peer_name} ({peer_ip}:{peer_port})")
            if self.on_discover_cb:
                self.on_discover_cb(self.peers[peer_name])
