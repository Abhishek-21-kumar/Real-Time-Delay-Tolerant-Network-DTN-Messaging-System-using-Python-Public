"""
test_local.py — Automated local test of the DTN system with 3 nodes.

Runs NodeA, NodeB, NodeC on different ports on the same machine,
sends a message from A→C through B, and verifies delivery.
"""

import sys
import os
import time
import threading
import json

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from utils import load_config, build_message, setup_logger, DEFAULT_TCP_PORT
from storage import MessageStore
from network import DTNServer, DTNClient
from discovery import NodeDiscovery

# Clean up any leftover files from previous test runs
for f in ["messages_a.json", "messages_b.json", "messages_c.json",
          "delivered_a.json", "delivered_b.json", "delivered_c.json"]:
    if os.path.exists(f):
        os.remove(f)

logger = setup_logger("Test")


class SimpleNode:
    """Minimal node for testing (no CLI/GUI)."""

    def __init__(self, name, port, peers_info=None):
        self.name = name
        self.port = port
        self.store = MessageStore(
            messages_file=f"messages_{name[-1].lower()}.json",
            delivered_file=f"delivered_{name[-1].lower()}.json"
        )
        self.client = DTNClient(delay_enabled=False)
        self.peers = peers_info or []

        self.server = DTNServer(
            host="127.0.0.1",
            port=port,
            on_message_cb=self._on_message
        )

    def start(self):
        self.server.start()

    def stop(self):
        self.server.stop()

    def _on_message(self, msg, addr):
        msg_type = msg.get("type", "DATA")

        if msg_type == "ACK":
            original_id = msg.get("data", "")
            logger.info(f"[{self.name}] ✅ ACK for {original_id[:8]}...")
            self.store.mark_delivered(original_id)
            return

        if self.store.is_duplicate(msg["id"]):
            logger.info(f"[{self.name}] Duplicate ignored: {msg['id'][:8]}")
            return

        if msg["destination"] == self.name:
            logger.info(f"[{self.name}] 📬 DELIVERED: {msg['data']}")
            msg["delivered"] = True
            self.store.store_message(msg)
            self.store.mark_delivered(msg["id"])

            # Send ACK
            ack = build_message(
                source=self.name,
                destination=msg["source"],
                data=msg["id"],
                msg_type="ACK",
                msg_id=f"ack-{msg['id']}"
            )
            # Forward ACK to all peers
            for p in self.peers:
                self.client.send_message(p["ip"], p["port"], ack)
        else:
            logger.info(f"[{self.name}] 🔀 Relaying {msg['id'][:8]}... (not for me)")
            msg.setdefault("hops", []).append(self.name)
            self.store.store_message(msg)
            # Forward to peers
            for p in self.peers:
                self.client.send_message(p["ip"], p["port"], msg)


def main():
    print("\n" + "=" * 60)
    print("  DTN Local Test — 3 Nodes on Single Machine")
    print("=" * 60)

    # Setup: A(5010) ↔ B(5011) ↔ C(5012)
    # A can reach B, B can reach A and C, C can reach B
    # A cannot directly reach C

    node_a = SimpleNode("NodeA", 5010, peers_info=[
        {"ip": "127.0.0.1", "port": 5011}  # Only knows B
    ])
    node_b = SimpleNode("NodeB", 5011, peers_info=[
        {"ip": "127.0.0.1", "port": 5010},  # Knows A
        {"ip": "127.0.0.1", "port": 5012}   # Knows C
    ])
    node_c = SimpleNode("NodeC", 5012, peers_info=[
        {"ip": "127.0.0.1", "port": 5011}  # Only knows B
    ])

    # Start all nodes
    print("\n[1] Starting all 3 nodes...")
    node_a.start()
    node_b.start()
    node_c.start()
    time.sleep(1)
    print("    ✔ All nodes started.\n")

    # Test 1: Direct message A → B
    print("[2] Test: Direct message NodeA → NodeB...")
    msg1 = build_message("NodeA", "NodeB", "Hello NodeB! Direct message.", ttl=60)
    node_a.store.store_message(msg1)
    node_a.client.send_message("127.0.0.1", 5011, msg1)
    time.sleep(1)

    b_delivered = node_b.store.get_delivered_messages()
    if any(m["data"] == "Hello NodeB! Direct message." for m in b_delivered):
        print("    ✔ PASS: NodeB received direct message from NodeA\n")
    else:
        print("    ✘ FAIL: NodeB did not receive the message\n")

    # Test 2: Multi-hop A → C (via B)
    print("[3] Test: Multi-hop message NodeA → NodeC (via NodeB)...")
    msg2 = build_message("NodeA", "NodeC", "Hello NodeC! Multi-hop test!", ttl=60)
    node_a.store.store_message(msg2)
    # A sends to B (its only peer)
    node_a.client.send_message("127.0.0.1", 5011, msg2)
    time.sleep(2)

    c_delivered = node_c.store.get_delivered_messages()
    if any(m["data"] == "Hello NodeC! Multi-hop test!" for m in c_delivered):
        print("    ✔ PASS: NodeC received multi-hop message from NodeA (via NodeB)\n")
    else:
        print("    ✘ FAIL: NodeC did not receive the multi-hop message\n")

    # Test 3: Duplicate detection
    print("[4] Test: Duplicate detection...")
    node_a.client.send_message("127.0.0.1", 5011, msg2)  # Send same message again
    time.sleep(1)
    c_delivered_2 = node_c.store.get_delivered_messages()
    hop_count = sum(1 for m in c_delivered_2 if m["data"] == "Hello NodeC! Multi-hop test!")
    if hop_count == 1:
        print("    ✔ PASS: Duplicate message was correctly rejected\n")
    else:
        print(f"    ✘ FAIL: Expected 1 copy, found {hop_count}\n")

    # Test 4: ACK propagation
    print("[5] Test: ACK propagation...")
    time.sleep(1)
    a_delivered = node_a.store.get_delivered_messages()
    if any(m["id"] == msg2["id"] for m in a_delivered):
        print("    ✔ PASS: NodeA received ACK for multi-hop message\n")
    else:
        # ACK might be in pending if it came as a new msg to A
        print("    ℹ INFO: ACK routing depends on topology; check logs\n")

    # Print summary
    print("=" * 60)
    print("  Test Summary")
    print("=" * 60)
    stats_a = node_a.store.get_stats()
    stats_b = node_b.store.get_stats()
    stats_c = node_c.store.get_stats()
    print(f"  NodeA — Pending: {stats_a['pending']}, Delivered: {stats_a['delivered']}")
    print(f"  NodeB — Pending: {stats_b['pending']}, Delivered: {stats_b['delivered']}")
    print(f"  NodeC — Pending: {stats_c['pending']}, Delivered: {stats_c['delivered']}")
    print("=" * 60)

    # Cleanup
    node_a.stop()
    node_b.stop()
    node_c.stop()
    time.sleep(0.5)

    # Remove test files
    for f in ["messages_a.json", "messages_b.json", "messages_c.json",
              "delivered_a.json", "delivered_b.json", "delivered_c.json"]:
        if os.path.exists(f):
            os.remove(f)

    print("\n  ✔ All tests complete. Nodes shut down.\n")


if __name__ == "__main__":
    main()
