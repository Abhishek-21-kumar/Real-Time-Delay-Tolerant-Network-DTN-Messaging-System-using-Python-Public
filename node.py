"""
node.py — Main entry point for the DTN Messaging System.

Ties together all modules:
  - Starts the TCP server (network.py)
  - Starts UDP auto-discovery (discovery.py)
  - Manages message storage (storage.py)
  - Runs periodic forwarding sweeps
  - Provides a CLI menu for interaction
  - Optionally launches the Tkinter GUI (gui.py)

Usage:
    python node.py                               # Defaults from config.json
    python node.py --name NodeA --port 5000       # Override name/port
    python node.py --gui                          # Launch with GUI
    python node.py --peers 192.168.1.10:5000      # Add initial peers
"""

import argparse
import sys
import os
import threading
import time

# Ensure imports work when running from the project directory
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from utils import (
    setup_logger, load_config, save_config, get_local_ip,
    build_message, format_message_display, get_timestamp,
    DEFAULT_TCP_PORT, DISCOVERY_PORT
)
from storage import MessageStore
from network import DTNServer, DTNClient
from discovery import NodeDiscovery
from gui import DTNGui


class DTNNode:
    """Main DTN node that orchestrates all subsystems.
    
    Attributes:
        name:       Friendly node name.
        ip:         This node's detected LAN IP.
        port:       TCP port for DTN messages.
        config:     Configuration dictionary.
        store:      MessageStore instance.
        server:     DTNServer instance.
        client:     DTNClient instance.
        discovery:  NodeDiscovery instance.
        gui:        DTNGui instance (or None).
    """

    def __init__(self, config: dict):
        """Initialise the DTN node with the given config.
        
        Args:
            config: Configuration dictionary (from config.json or CLI).
        """
        self.config = config
        self.name = config["node_name"]
        self.ip = get_local_ip()
        self.port = config["tcp_port"]
        self.logger = setup_logger("Node")

        # ── Subsystem setup ──────────────────────────
        self.store = MessageStore()

        self.server = DTNServer(
            host="0.0.0.0",
            port=self.port,
            on_message_cb=self._on_message_received
        )

        self.client = DTNClient(
            delay_enabled=config.get("enable_delay_simulation", False),
            delay_seconds=config.get("simulated_delay_sec", 2)
        )

        self.discovery = NodeDiscovery(
            node_name=self.name,
            tcp_port=self.port,
            disc_port=config.get("discovery_port", DISCOVERY_PORT),
            interval=config.get("beacon_interval_sec", 5),
            on_discover_cb=self._on_peer_discovered
        )

        self.gui: DTNGui | None = None
        self._running = False
        self._forward_interval = config.get("forward_interval_sec", 10)

    # ───────────────────── Lifecycle ──────────────────────

    def start(self, enable_gui: bool = False) -> None:
        """Start all subsystems and enter the main loop.
        
        Args:
            enable_gui: If True, launch the Tkinter GUI instead of CLI.
        """
        self._running = True

        self.logger.info("=" * 55)
        self.logger.info(f"  DTN Node '{self.name}' starting...")
        self.logger.info(f"  IP: {self.ip}  |  TCP Port: {self.port}")
        self.logger.info("=" * 55)

        # Add manually configured peers
        for peer in self.config.get("known_peers", []):
            self.discovery.add_manual_peer(
                peer.get("name", f"Peer_{peer['ip']}"),
                peer["ip"],
                peer["port"]
            )

        # Start subsystems
        self.server.start()
        if self.config.get("enable_discovery", True):
            self.discovery.start()

        # Start periodic forwarding thread
        fwd_thread = threading.Thread(target=self._periodic_forward, daemon=True)
        fwd_thread.start()

        # Start periodic cleanup thread
        cleanup_thread = threading.Thread(target=self._periodic_cleanup, daemon=True)
        cleanup_thread.start()

        if enable_gui:
            self._start_gui()
        else:
            self._cli_menu()

    def stop(self) -> None:
        """Shut down all subsystems."""
        self._running = False
        self.server.stop()
        self.discovery.stop()
        self.logger.info("Node shut down complete.")

    # ───────────────────── Message Handling ────────────────

    def _on_message_received(self, msg: dict, addr: tuple) -> None:
        """Callback invoked when the TCP server receives a message.
        
        Routing logic:
          1. If it's an ACK → mark original message as delivered.
          2. If it's for this node → deliver and send ACK back.
          3. Otherwise → store and forward (relay).
        """
        msg_type = msg.get("type", "DATA")
        msg_id = msg.get("id", "?")
        source = msg.get("source", "?")
        destination = msg.get("destination", "?")

        # ── Handle ACK ──
        if msg_type == "ACK":
            original_id = msg.get("data", "")  # ACK carries original msg ID
            self.logger.info(f"✅ ACK received for message {original_id[:8]}...")
            self.store.mark_delivered(original_id)

            # Notify GUI
            if self.gui:
                self.gui.add_message(
                    "System", self.name,
                    f"Delivery confirmed for message {original_id[:8]}...",
                    msg_type="SYSTEM"
                )
            return

        # ── Duplicate check ──
        if self.store.is_duplicate(msg_id):
            self.logger.debug(f"Duplicate message {msg_id[:8]}... ignored.")
            return

        # ── Message is for this node ──
        if destination == self.name:
            self.logger.info(
                f"📬 MESSAGE DELIVERED: {source} → {self.name}: {msg.get('data', '')}"
            )
            msg["delivered"] = True
            self.store.store_message(msg)
            self.store.mark_delivered(msg_id)

            # Notify GUI
            if self.gui:
                self.gui.add_message(
                    source, destination, msg.get("data", ""),
                    msg_type="DATA", timestamp=msg.get("timestamp")
                )

            # Send ACK back toward the source
            self._send_ack(msg, addr)
            return

        # ── Message needs forwarding (relay) ──
        self.logger.info(
            f"🔀 Relaying message {msg_id[:8]}... "
            f"({source} → {destination}) — not for this node."
        )

        # Add this node to the hop list
        if self.name not in msg.get("hops", []):
            msg.setdefault("hops", []).append(self.name)

        self.store.store_message(msg)

        # Notify GUI
        if self.gui:
            self.gui.add_message(
                source, destination, msg.get("data", ""),
                msg_type="FORWARD", timestamp=msg.get("timestamp")
            )

        # Immediately try to forward
        self._forward_message(msg)

    def _send_ack(self, original_msg: dict, sender_addr: tuple) -> None:
        """Send a delivery acknowledgement back.
        
        The ACK is forwarded toward the source using known peers.
        
        Args:
            original_msg: The message being acknowledged.
            sender_addr:  (ip, port) of the node that sent us the message.
        """
        ack = build_message(
            source=self.name,
            destination=original_msg["source"],
            data=original_msg["id"],  # Carry the original message ID
            msg_type="ACK",
            msg_id=f"ack-{original_msg['id']}"
        )

        # Try to send directly to source first, then via sender, then broadcast
        source = original_msg["source"]
        peers = self.discovery.get_peers()

        # Find source peer
        source_peer = next((p for p in peers if p["name"] == source), None)

        if source_peer:
            self.client.send_message(source_peer["ip"], source_peer["port"], ack)
        else:
            # Send back through the sender
            self.client.send_message(sender_addr[0], self.port, ack)
            # Also broadcast to all peers
            self.client.forward_to_peers(ack, peers, exclude_ips=[self.ip])

    def _forward_message(self, msg: dict) -> None:
        """Attempt to forward a message to the destination or relay peers.
        
        Args:
            msg: DTN message dictionary.
        """
        destination = msg["destination"]
        peers = self.discovery.get_peers()
        hops = msg.get("hops", [])

        # Try direct delivery first
        dest_peer = next((p for p in peers if p["name"] == destination), None)
        if dest_peer:
            success = self.client.send_with_retry(
                dest_peer["ip"], dest_peer["port"], msg
            )
            if success:
                self.logger.info(f"📤 Forwarded directly to {destination}")
                return

        # Forward to all peers (except self and already-visited hops)
        exclude = [self.ip]
        for p in peers:
            if p["name"] in hops:
                exclude.append(p["ip"])

        successful = self.client.forward_to_peers(msg, peers, exclude_ips=exclude)
        if successful:
            self.logger.info(f"📤 Forwarded to {len(successful)} peer(s)")
        else:
            self.logger.debug(
                f"No peers available to forward {msg['id'][:8]}... "
                f"— stored for later."
            )

    def send_new_message(self, destination: str, text: str) -> None:
        """Create and send a new message from this node.
        
        If the destination is unreachable, the message is stored
        for future forwarding.
        
        Args:
            destination: Target node name.
            text:        Message text.
        """
        msg = build_message(
            source=self.name,
            destination=destination,
            data=text,
            ttl=self.config.get("message_ttl_sec", 3600)
        )

        self.logger.info(
            f"📝 New message → {destination}: {text} "
            f"(id={msg['id'][:8]}...)"
        )

        self.store.store_message(msg)

        # Attempt immediate delivery
        self._forward_message(msg)

    # ───────────────────── Periodic Tasks ─────────────────

    def _periodic_forward(self) -> None:
        """Periodically attempt to forward all pending messages."""
        while self._running:
            time.sleep(self._forward_interval)
            pending = self.store.get_pending_messages()
            if pending:
                self.logger.debug(
                    f"⏰ Forwarding sweep: {len(pending)} pending message(s)"
                )
                for msg in pending:
                    if not msg.get("delivered", False):
                        self._forward_message(msg)

                # Update GUI status
                if self.gui:
                    stats = self.store.get_stats()
                    self.gui.update_status(
                        f"Pending: {stats['pending']}  |  "
                        f"Delivered: {stats['delivered']}  |  "
                        f"Peers: {len(self.discovery.get_peers())}"
                    )

    def _periodic_cleanup(self) -> None:
        """Periodically clean up expired messages."""
        while self._running:
            time.sleep(60)  # Check every minute
            ttl = self.config.get("message_ttl_sec", 3600)
            removed = self.store.cleanup_expired(default_ttl=ttl)
            if removed:
                self.logger.info(f"🧹 Cleanup: removed {removed} expired message(s)")

    def _on_peer_discovered(self, peer: dict) -> None:
        """Callback when a new peer is discovered via UDP.
        
        Triggers immediate forwarding of stored messages.
        """
        self.logger.info(
            f"🆕 New peer '{peer['name']}' discovered! "
            f"Attempting to forward stored messages..."
        )

        # Update GUI peer list
        if self.gui:
            self.gui.update_peers(self.discovery.get_peers())
            self.gui.add_message(
                "System", self.name,
                f"Discovered new peer: {peer['name']} ({peer['ip']}:{peer['port']})",
                msg_type="SYSTEM"
            )

        # Forward any pending messages for this peer
        pending = self.store.get_pending_messages(destination=peer["name"])
        for msg in pending:
            self._forward_message(msg)

        # Also forward relay messages through the new peer
        all_pending = self.store.get_pending_messages()
        for msg in all_pending:
            if msg["destination"] != peer["name"]:
                self._forward_message(msg)

    # ───────────────────── GUI ────────────────────────────

    def _start_gui(self) -> None:
        """Initialise and start the Tkinter GUI."""
        self.gui = DTNGui(
            node_name=self.name,
            node_ip=self.ip,
            send_callback=self._gui_send
        )

        # Populate initial peer list
        self.gui.update_peers(self.discovery.get_peers())
        self.gui.start()  # This blocks until the window is closed

    def _gui_send(self, destination: str, text: str) -> None:
        """Callback from the GUI send button.
        
        Args:
            destination: Target node name.
            text:        Message text.
        """
        self.send_new_message(destination, text)

    # ───────────────────── CLI Menu ───────────────────────

    def _cli_menu(self) -> None:
        """Interactive command-line menu for the node."""
        menu = """
╔══════════════════════════════════════════════╗
║         DTN Messaging System — Menu          ║
╠══════════════════════════════════════════════╣
║  1 │ Send a Message                          ║
║  2 │ View Stored Messages (Pending)          ║
║  3 │ View Delivered Messages                 ║
║  4 │ View Known Peers                        ║
║  5 │ Add Peer Manually                       ║
║  6 │ View Node Info                          ║
║  7 │ Launch GUI                              ║
║  0 │ Exit                                    ║
╚══════════════════════════════════════════════╝
"""
        print(f"\n🌐 DTN Node '{self.name}' is running at {self.ip}:{self.port}")
        print(f"   Discovery: {'ON' if self.config.get('enable_discovery') else 'OFF'}")
        print(f"   Delay Simulation: {'ON' if self.config.get('enable_delay_simulation') else 'OFF'}")

        while self._running:
            print(menu)
            try:
                choice = input("  Select option ➤ ").strip()
            except (EOFError, KeyboardInterrupt):
                choice = "0"

            if choice == "1":
                self._cli_send_message()
            elif choice == "2":
                self._cli_view_pending()
            elif choice == "3":
                self._cli_view_delivered()
            elif choice == "4":
                self._cli_view_peers()
            elif choice == "5":
                self._cli_add_peer()
            elif choice == "6":
                self._cli_node_info()
            elif choice == "7":
                print("\n  Launching GUI... (CLI will be unavailable)")
                self._start_gui()
                print("\n  GUI closed. Returning to CLI.")
            elif choice == "0":
                print("\n  Shutting down node...")
                self.stop()
                break
            else:
                print("  ⚠ Invalid option. Try again.")

    def _cli_send_message(self) -> None:
        """CLI: Prompt user to send a new message."""
        print("\n  ─── Send Message ───")
        peers = self.discovery.get_peers()
        if peers:
            print("  Known peers:")
            for i, p in enumerate(peers, 1):
                print(f"    {i}. {p['name']} ({p['ip']}:{p['port']})")

        dest = input("  Destination node name: ").strip()
        if not dest:
            print("  ⚠ Cancelled.")
            return

        text = input("  Message: ").strip()
        if not text:
            print("  ⚠ Cancelled.")
            return

        self.send_new_message(dest, text)
        print(f"  ✔ Message queued for delivery to '{dest}'")

    def _cli_view_pending(self) -> None:
        """CLI: Display all pending messages."""
        pending = self.store.get_pending_messages()
        if not pending:
            print("\n  📭 No pending messages.")
            return

        print(f"\n  📬 Pending Messages ({len(pending)}):")
        for msg in pending:
            print(format_message_display(msg))

    def _cli_view_delivered(self) -> None:
        """CLI: Display all delivered messages."""
        delivered = self.store.get_delivered_messages()
        if not delivered:
            print("\n  📭 No delivered messages.")
            return

        print(f"\n  ✅ Delivered Messages ({len(delivered)}):")
        for msg in delivered:
            print(format_message_display(msg))

    def _cli_view_peers(self) -> None:
        """CLI: Display all known peers."""
        peers = self.discovery.get_peers()
        if not peers:
            print("\n  📡 No peers discovered yet.")
            return

        print(f"\n  📡 Known Peers ({len(peers)}):")
        print("  ┌──────────────┬─────────────────┬───────┬─────────────────────┐")
        print("  │ Name         │ IP              │ Port  │ Last Seen           │")
        print("  ├──────────────┼─────────────────┼───────┼─────────────────────┤")
        for p in peers:
            last = p.get('last_seen', 'N/A')[:19]
            print(f"  │ {p['name']:<12} │ {p['ip']:<15} │ {p['port']:<5} │ {last:<19} │")
        print("  └──────────────┴─────────────────┴───────┴─────────────────────┘")

    def _cli_add_peer(self) -> None:
        """CLI: Manually add a peer."""
        print("\n  ─── Add Peer ───")
        name = input("  Peer name: ").strip()
        ip = input("  Peer IP address: ").strip()
        port_str = input(f"  Peer TCP port [{DEFAULT_TCP_PORT}]: ").strip()
        port = int(port_str) if port_str else DEFAULT_TCP_PORT

        if not name or not ip:
            print("  ⚠ Cancelled.")
            return

        self.discovery.add_manual_peer(name, ip, port)

        # Save to config for persistence
        self.config.setdefault("known_peers", []).append({
            "name": name, "ip": ip, "port": port
        })
        save_config(self.config)
        print(f"  ✔ Peer '{name}' added and saved to config.")

    def _cli_node_info(self) -> None:
        """CLI: Display node information and stats."""
        stats = self.store.get_stats()
        print(f"""
  ─── Node Information ───
  Name:              {self.name}
  IP Address:        {self.ip}
  TCP Port:          {self.port}
  Discovery:         {'Enabled' if self.config.get('enable_discovery') else 'Disabled'}
  Delay Simulation:  {'Enabled' if self.config.get('enable_delay_simulation') else 'Disabled'}
  ─── Statistics ───
  Pending Messages:  {stats['pending']}
  Delivered:         {stats['delivered']}
  Total Seen:        {stats['total_seen']}
  Known Peers:       {len(self.discovery.get_peers())}
  Forward Interval:  {self._forward_interval}s
  Message TTL:       {self.config.get('message_ttl_sec', 3600)}s
""")


# ═══════════════════════ Entry Point ═══════════════════════

def parse_args() -> argparse.Namespace:
    """Parse command-line arguments."""
    parser = argparse.ArgumentParser(
        description="DTN Messaging System — Store-Carry-Forward Node",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  python node.py --name NodeA --port 5000
  python node.py --name NodeB --port 5001 --gui
  python node.py --name NodeA --peers 192.168.1.20:5000,192.168.1.30:5001
  python node.py --delay              # Enable delay simulation
"""
    )
    parser.add_argument("--name", "-n", type=str, default=None,
                        help="Node name (default: from config.json)")
    parser.add_argument("--port", "-p", type=int, default=None,
                        help=f"TCP port (default: {DEFAULT_TCP_PORT})")
    parser.add_argument("--disc-port", type=int, default=None,
                        help=f"Discovery UDP port (default: {DISCOVERY_PORT})")
    parser.add_argument("--gui", "-g", action="store_true",
                        help="Launch with Tkinter GUI")
    parser.add_argument("--no-discovery", action="store_true",
                        help="Disable UDP auto-discovery")
    parser.add_argument("--delay", "-d", action="store_true",
                        help="Enable delay simulation")
    parser.add_argument("--delay-sec", type=float, default=None,
                        help="Simulated delay in seconds (default: 2)")
    parser.add_argument("--peers", type=str, default=None,
                        help="Comma-separated list of peers (ip:port or name@ip:port)")
    parser.add_argument("--config", "-c", type=str, default=None,
                        help="Path to config file (default: config.json)")
    return parser.parse_args()


def main() -> None:
    """Entry point: parse args, load config, and start the node."""
    args = parse_args()

    # Load configuration
    config = load_config(args.config)

    # CLI overrides
    if args.name:
        config["node_name"] = args.name
    if args.port:
        config["tcp_port"] = args.port
    if args.disc_port:
        config["discovery_port"] = args.disc_port
    if args.no_discovery:
        config["enable_discovery"] = False
    if args.delay:
        config["enable_delay_simulation"] = True
    if args.delay_sec:
        config["simulated_delay_sec"] = args.delay_sec

    # Parse --peers flag (format: name@ip:port or ip:port)
    if args.peers:
        for entry in args.peers.split(","):
            entry = entry.strip()
            if "@" in entry:
                name_part, addr_part = entry.split("@", 1)
            else:
                name_part = None
                addr_part = entry

            if ":" in addr_part:
                ip, port_str = addr_part.rsplit(":", 1)
                port = int(port_str)
            else:
                ip = addr_part
                port = DEFAULT_TCP_PORT

            peer_name = name_part or f"Peer_{ip}"
            config.setdefault("known_peers", []).append({
                "name": peer_name, "ip": ip, "port": port
            })

    # Create and start the node
    node = DTNNode(config)
    try:
        node.start(enable_gui=args.gui)
    except KeyboardInterrupt:
        print("\n\n  Interrupted. Shutting down...")
        node.stop()


if __name__ == "__main__":
    main()
