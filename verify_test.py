"""
verify_test.py — Clean verification test for DTN system.
"""
import sys, os, time
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from utils import build_message
from storage import MessageStore
from network import DTNServer, DTNClient

# Clean previous test files
for f in ["msg_a.json","msg_b.json","msg_c.json","del_a.json","del_b.json","del_c.json"]:
    if os.path.exists(f):
        os.remove(f)

store_b = MessageStore("msg_b.json", "del_b.json")
store_c = MessageStore("msg_c.json", "del_c.json")
client = DTNClient()

def on_b(msg, addr):
    if store_b.is_duplicate(msg["id"]):
        return
    if msg["type"] == "ACK":
        return
    if msg["destination"] == "NodeB":
        msg["delivered"] = True
        store_b.store_message(msg)
        store_b.mark_delivered(msg["id"])
    else:
        msg.setdefault("hops", []).append("NodeB")
        store_b.store_message(msg)
        client.send_message("127.0.0.1", 5032, msg)

def on_c(msg, addr):
    if store_c.is_duplicate(msg["id"]):
        return
    if msg["destination"] == "NodeC":
        msg["delivered"] = True
        store_c.store_message(msg)
        store_c.mark_delivered(msg["id"])

srv_b = DTNServer("127.0.0.1", 5031, on_b)
srv_c = DTNServer("127.0.0.1", 5032, on_c)
srv_b.start()
srv_c.start()
time.sleep(0.5)

# TEST 1: Direct A -> B
print("TEST 1: Direct message A -> B")
m1 = build_message("NodeA", "NodeB", "Direct test")
client.send_message("127.0.0.1", 5031, m1)
time.sleep(1)
delivered = store_b.get_delivered_messages()
r1 = any(x["data"] == "Direct test" for x in delivered)
print("  PASS" if r1 else "  FAIL")

# TEST 2: Multi-hop A -> C via B
print("TEST 2: Multi-hop A -> C via B")
m2 = build_message("NodeA", "NodeC", "Multi-hop test")
client.send_message("127.0.0.1", 5031, m2)
time.sleep(2)
delivered_c = store_c.get_delivered_messages()
r2 = any(x["data"] == "Multi-hop test" for x in delivered_c)
print("  PASS" if r2 else "  FAIL")

# TEST 3: Duplicate detection
print("TEST 3: Duplicate detection")
client.send_message("127.0.0.1", 5031, m2)
time.sleep(1)
delivered_c2 = store_c.get_delivered_messages()
count = sum(1 for x in delivered_c2 if x["data"] == "Multi-hop test")
r3 = (count == 1)
print("  PASS" if r3 else "  FAIL (copies: %d)" % count)

# TEST 4: Message structure
print("TEST 4: Message structure validation")
r4 = all([
    m2.get("id"),
    m2.get("timestamp"),
    m2.get("source") == "NodeA",
    m2.get("destination") == "NodeC",
    m2.get("type") == "DATA",
    m2.get("ttl") > 0,
])
print("  PASS" if r4 else "  FAIL")

# Cleanup
srv_b.stop()
srv_c.stop()
time.sleep(0.5)
for f in ["msg_a.json","msg_b.json","msg_c.json","del_a.json","del_b.json","del_c.json"]:
    if os.path.exists(f):
        os.remove(f)

print()
all_pass = r1 and r2 and r3 and r4
print("=" * 40)
print("ALL 4 TESTS PASSED" if all_pass else "SOME TESTS FAILED")
print("=" * 40)
