# 🌐 DTN Messaging System
## Design and Implementation of a Real-World Delay Tolerant Network Messaging System using Python (Laptop-Based)

A fully functional **Delay Tolerant Network (DTN)** messaging system that enables laptops to exchange messages over a LAN **without internet** using the **Store-Carry-Forward** paradigm. Designed for final-year networking projects and demonstrations with 2–4 laptops.

---

## 📚 Table of Contents

1. [What is DTN?](#what-is-dtn)
2. [Store-Carry-Forward Explained](#store-carry-forward-explained)
3. [System Architecture](#system-architecture)
4. [Folder Structure](#folder-structure)
5. [Setup Instructions](#setup-instructions)
6. [How to Run](#how-to-run)
7. [Testing Without Internet](#testing-without-internet)
8. [Multi-Hop Demonstration](#multi-hop-demonstration)
9. [CLI Commands Reference](#cli-commands-reference)
10. [GUI Guide](#gui-guide)
11. [Configuration Reference](#configuration-reference)
12. [Troubleshooting](#troubleshooting)

---

## What is DTN?

**Delay Tolerant Networking (DTN)** is a networking architecture designed for environments where continuous end-to-end connectivity **cannot be guaranteed**. Unlike the traditional Internet, DTN handles:

- **Intermittent connections** — Nodes may go offline and come back at any time.
- **Long delays** — Messages may take minutes, hours, or days to reach their destination.
- **Network partitions** — Not all nodes can necessarily reach each other directly.

### Real-World DTN Applications

| Application              | Example                                              |
|--------------------------|------------------------------------------------------|
| **Space Communication**  | NASA's Deep Space Network for Mars rover data        |
| **Disaster Relief**      | Communication when cell towers are destroyed         |
| **Military Networks**    | Battlefield communication with mobile units          |
| **Rural Connectivity**   | Data delivery to remote villages via mobile buses     |
| **Wildlife Monitoring**  | Animal-mounted sensors relaying data when in range   |

---

## Store-Carry-Forward Explained

The core mechanism of DTN is **Store-Carry-Forward**:

```
┌─────────────────────────────────────────────────────────────────────┐
│                    Store-Carry-Forward Mechanism                     │
├─────────────────────────────────────────────────────────────────────┤
│                                                                     │
│  1. STORE  📥   When a message is created or received but the       │
│                 destination is not reachable, the message is         │
│                 stored persistently in local storage.                │
│                                                                     │
│  2. CARRY  🎒   The node "carries" the stored message while         │
│                 moving (physically or waiting for new connections).  │
│                                                                     │
│  3. FORWARD 📤  When a path to the destination (or a closer node)  │
│                 becomes available, the message is forwarded.         │
│                                                                     │
└─────────────────────────────────────────────────────────────────────┘
```

### Example Scenario

Imagine three laptops: **A**, **B**, and **C**.

1. **Laptop A** wants to send "Hello!" to **Laptop C**, but C is offline.
2. A **stores** the message locally.
3. **Laptop B** comes online and connects to A.
4. A **forwards** the message to B (since B might be able to reach C).
5. B **stores** and **carries** the message.
6. Later, **Laptop C** comes online and connects to B.
7. B **forwards** the message to C — delivery complete! ✅
8. C sends an **ACK** (acknowledgement) back through B to A.

---

## System Architecture

```
┌──────────────────────────────────────────────────────────────────────┐
│                       DTN Node Architecture                           │
│                                                                       │
│   ┌──────────────┐       ┌──────────────┐       ┌────────────────┐   │
│   │   CLI Menu   │       │  Tkinter GUI │       │  Auto-Discovery│   │
│   │   (Terminal)  │       │   (Window)   │       │  (UDP Beacon)  │   │
│   └──────┬───────┘       └──────┬───────┘       └───────┬────────┘   │
│          │                      │                       │            │
│          └──────────┬───────────┘                       │            │
│                     ▼                                   ▼            │
│            ┌────────────────┐                 ┌─────────────────┐    │
│            │    node.py     │◄───────────────►│  discovery.py   │    │
│            │  (Orchestrator)│                 │  (Peer Finding) │    │
│            └────────┬───────┘                 └─────────────────┘    │
│                     │                                                │
│          ┌──────────┴──────────┐                                     │
│          ▼                     ▼                                     │
│   ┌──────────────┐    ┌──────────────┐                               │
│   │ network.py   │    │  storage.py  │                               │
│   │ (TCP Socket  │    │  (JSON-based │                               │
│   │  Server +    │    │   Message    │                               │
│   │  Client)     │    │   Store)     │                               │
│   └──────────────┘    └──────────────┘                               │
│          │                     │                                      │
│          ▼                     ▼                                      │
│   ┌──────────────┐    ┌──────────────┐                               │
│   │  TCP/IP      │    │ messages.json│                               │
│   │  (Port 5000) │    │ delivered.json│                              │
│   └──────────────┘    └──────────────┘                               │
│                                                                       │
│   ┌──────────────────────────────────────┐                           │
│   │           utils.py                    │                           │
│   │  (UUID, Logging, Config, Helpers)     │                           │
│   └──────────────────────────────────────┘                           │
└──────────────────────────────────────────────────────────────────────┘
```

### Component Responsibilities

| Module         | Purpose                                                    |
|----------------|-----------------------------------------------------------|
| `node.py`      | Main entry point, orchestrates all components              |
| `network.py`   | TCP server (receive) and client (send) with retry logic    |
| `storage.py`   | Persistent JSON storage, deduplication, TTL cleanup        |
| `discovery.py` | UDP broadcast-based automatic peer discovery               |
| `gui.py`       | Tkinter dark-themed chat interface                         |
| `utils.py`     | UUID generation, timestamps, logging, config management    |
| `config.json`  | Node-specific configuration (name, port, peers)            |

---

## Folder Structure

```
DTN project/
├── node.py              # 🚀 Main entry point
├── network.py           # 🔌 TCP socket server & client
├── storage.py           # 💾 Message storage & dedup
├── discovery.py         # 📡 UDP auto-discovery
├── gui.py               # 🖥️  Tkinter GUI
├── utils.py             # 🔧 Helpers & constants
├── config.json          # ⚙️  Configuration
├── requirements.txt     # 📦 Dependencies (stdlib only)
├── README.md            # 📖 This documentation
├── messages.json        # 📬 (auto-created) Pending messages
├── delivered.json       # ✅ (auto-created) Delivered messages
└── dtn.log              # 📝 (auto-created) Log file
```

---

## Setup Instructions

### Prerequisites

- **Python 3.8+** installed on each laptop
- **2–4 laptops** connected to the **same local network** (WiFi or Ethernet)
- **No internet required** — just a LAN connection

### Step 1: Verify Python

Open a terminal/command prompt on each laptop and run:

```bash
python --version
```

You should see `Python 3.8` or later.

### Step 2: Copy Project Files

Copy the entire `DTN project` folder to each laptop. You can use:
- USB drive
- Local network file sharing
- Any file transfer method

### Step 3: Configure Each Laptop

Edit `config.json` on **each laptop** to set a unique node name:

**Laptop 1 (`config.json`):**
```json
{
    "node_name": "NodeA",
    "tcp_port": 5000,
    "discovery_port": 5001
}
```

**Laptop 2 (`config.json`):**
```json
{
    "node_name": "NodeB",
    "tcp_port": 5000,
    "discovery_port": 5001
}
```

**Laptop 3 (`config.json`):**
```json
{
    "node_name": "NodeC",
    "tcp_port": 5000,
    "discovery_port": 5001
}
```

> **Note:** The `tcp_port` can be the same on different laptops since they have different IPs.

### Step 4 (Optional): Add Known Peers Manually

If auto-discovery doesn't work on your network, add peers manually in `config.json`:

```json
{
    "node_name": "NodeA",
    "tcp_port": 5000,
    "known_peers": [
        {"name": "NodeB", "ip": "192.168.1.20", "port": 5000},
        {"name": "NodeC", "ip": "192.168.1.30", "port": 5000}
    ]
}
```

> Run `ipconfig` (Windows) or `ifconfig` / `ip addr` (Linux/Mac) to find each laptop's IP.

---

## How to Run

### Basic Usage (CLI Mode)

```bash
# On Laptop 1:
python node.py --name NodeA --port 5000

# On Laptop 2:
python node.py --name NodeB --port 5000

# On Laptop 3:
python node.py --name NodeC --port 5000
```

### With GUI

```bash
python node.py --name NodeA --port 5000 --gui
```

### With Delay Simulation

```bash
python node.py --name NodeA --port 5000 --delay --delay-sec 3
```

### With Manual Peers

```bash
python node.py --name NodeA --peers NodeB@192.168.1.20:5000,NodeC@192.168.1.30:5000
```

### All Options

```
python node.py --help
```

| Flag            | Description                              | Default      |
|-----------------|------------------------------------------|-------------|
| `--name`        | Node name                                | From config |
| `--port`        | TCP port                                 | 5000        |
| `--disc-port`   | UDP discovery port                       | 5001        |
| `--gui`         | Launch with Tkinter GUI                  | Off         |
| `--no-discovery`| Disable auto-discovery                   | Enabled     |
| `--delay`       | Enable delay simulation                  | Off         |
| `--delay-sec`   | Simulated delay duration (seconds)       | 2           |
| `--peers`       | Initial peers (name@ip:port,...)         | None        |
| `--config`      | Path to config file                      | config.json |

---

## Testing Without Internet

### Method 1: WiFi Hotspot (Recommended)

1. Turn **off** WiFi and mobile data on all laptops.
2. On one laptop, create a **WiFi hotspot** (no internet needed):
   - **Windows:** Settings → Network & Internet → Mobile hotspot
   - **Mac:** System Preferences → Sharing → Internet Sharing
3. Connect all other laptops to this hotspot.
4. Run the DTN node on each laptop.

### Method 2: Direct Ethernet

1. Connect two laptops with an Ethernet cable.
2. Set static IPs on both (e.g., `192.168.1.10` and `192.168.1.20`).
3. Run nodes with manual peer configuration.

### Method 3: Local Router (No Internet)

1. Connect all laptops to the same router/switch (no WAN connection).
2. Auto-discovery should detect peers automatically.

### Method 4: Single Machine (Development/Testing)

Run multiple nodes on the same machine with different ports:

```bash
# Terminal 1:
python node.py --name NodeA --port 5000 --disc-port 6001

# Terminal 2:
python node.py --name NodeB --port 5002 --disc-port 6002

# Terminal 3:
python node.py --name NodeC --port 5004 --disc-port 6003
```

Then manually add peers:
- On NodeA: Add NodeB (127.0.0.1:5002)
- On NodeB: Add NodeA (127.0.0.1:5000) and NodeC (127.0.0.1:5004)
- On NodeC: Add NodeB (127.0.0.1:5002)

---

## Multi-Hop Demonstration

This walkthrough demonstrates the complete Store-Carry-Forward mechanism with 3 nodes.

### Setup

```
NodeA ←──── connected ────→ NodeB ←──── connected ────→ NodeC
  │                                                        │
  │         NodeA CANNOT directly reach NodeC              │
  └──────────────── no connection ─────────────────────────┘
```

### Step-by-Step

1. **Start NodeA and NodeB** (leave NodeC offline):
   ```bash
   # Terminal 1:
   python node.py --name NodeA --port 5000
   
   # Terminal 2:
   python node.py --name NodeB --port 5002
   ```

2. **Add peers**:
   - On NodeA CLI: Add peer NodeB
   - On NodeB CLI: Add peer NodeA

3. **Send message from NodeA to NodeC**:
   ```
   Select option ➤ 1
   Destination node name: NodeC
   Message: Hello from NodeA! This is a multi-hop test.
   ```
   
   **What happens:**
   - NodeA stores the message (NodeC is unreachable)
   - NodeA forwards to NodeB (only known peer)
   - NodeB stores the message (NodeC not yet known)

4. **Start NodeC** and add NodeB as a peer:
   ```bash
   # Terminal 3:
   python node.py --name NodeC --port 5004
   ```
   
   **What happens:**
   - NodeB discovers NodeC (or you add manually)
   - NodeB's forwarding sweep finds the stored message
   - NodeB forwards the message to NodeC
   - NodeC receives and displays: `📬 MESSAGE DELIVERED: NodeA → NodeC`
   - ACK is sent back: NodeC → NodeB → NodeA
   - NodeA shows: `✅ ACK received`

5. **Check logs on each node**:
   - NodeA: "Message stored" → "Forwarded to NodeB" → "ACK received"
   - NodeB: "Received" → "Stored (relay)" → "Forwarded to NodeC" → "ACK forwarded"
   - NodeC: "Received" → "Delivered" → "ACK sent"

---

## CLI Commands Reference

```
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
```

### Option 1: Send a Message
- Enter the destination node name and message text.
- The system automatically handles routing and forwarding.

### Option 2: View Stored Messages
- Shows all pending (undelivered) messages with full details.

### Option 3: View Delivered Messages
- Shows all messages that have been successfully delivered.

### Option 4: View Known Peers
- Displays a table of all discovered/configured peers.

### Option 5: Add Peer Manually
- Enter a peer's name, IP address, and port to add it.

### Option 6: View Node Info
- Shows node configuration and statistics.

### Option 7: Launch GUI
- Opens the Tkinter chat window (CLI pauses while GUI is open).

---

## GUI Guide

The GUI provides a modern dark-themed chat interface.

### Features:
- **Header:** Shows node name and IP address
- **Peer List (Left):** Displays all known peers with status
- **Chat Area (Center):** Color-coded messages:
  - 🟢 **Green** — Messages you sent
  - 🟡 **Yellow** — Messages received
  - ⚪ **Gray** — System notifications
  - 🔴 **Red** — Forwarded message notifications
- **Input Area (Bottom):** Destination selector + message box + send button
- **Status Bar:** Shows pending count, delivered count, peer count

---

## Configuration Reference

### config.json

```json
{
    "node_name": "NodeA",           // Unique name for this node
    "tcp_port": 5000,               // TCP port for message exchange
    "discovery_port": 5001,         // UDP port for auto-discovery
    "known_peers": [                // Manually configured peers
        {
            "name": "NodeB",
            "ip": "192.168.1.20",
            "port": 5000
        }
    ],
    "enable_discovery": true,       // Enable/disable UDP auto-discovery
    "enable_delay_simulation": false, // Simulate network delays
    "simulated_delay_sec": 2,       // Delay duration in seconds
    "message_ttl_sec": 3600,        // Message Time-To-Live (1 hour)
    "forward_interval_sec": 10,     // Forwarding sweep interval
    "beacon_interval_sec": 5        // Discovery beacon interval
}
```

---

## Troubleshooting

### "Cannot bind to port"
- Another program is using the port. Try a different port: `--port 5005`
- On Windows, check with: `netstat -ano | findstr :5000`

### "No peers discovered"
- Make sure all laptops are on the **same network/subnet**.
- Try adding peers manually with option 5 or `--peers` flag.
- Check firewall settings — allow Python through the firewall.

### Windows Firewall
When you run the node for the first time, Windows may ask to allow Python through the firewall. **Allow it** on private networks.

To manually allow:
1. Open Windows Defender Firewall
2. Click "Allow an app through firewall"
3. Find Python and enable for Private networks

### Messages not forwarding
- Verify peers are connected (option 4).
- Check the log file (`dtn.log`) for errors.
- Ensure the destination name matches exactly (case-sensitive).

### GUI not opening
- Make sure `tkinter` is installed with your Python installation.
- On Linux: `sudo apt install python3-tk`
- On Windows/Mac: tkinter is included by default.

---

## Message Format

Each DTN message is a JSON object:

```json
{
    "id": "550e8400-e29b-41d4-a716-446655440000",
    "type": "DATA",
    "source": "NodeA",
    "destination": "NodeC",
    "timestamp": "2026-03-28T19:45:00+00:00",
    "ttl": 3600,
    "data": "Hello from NodeA!",
    "hops": ["NodeB"],
    "delivered": false
}
```

| Field         | Description                                          |
|---------------|------------------------------------------------------|
| `id`          | Unique UUID for deduplication                        |
| `type`        | `DATA` (regular), `ACK` (acknowledgement), `FORWARD` |
| `source`      | Originating node name                                |
| `destination` | Target node name                                     |
| `timestamp`   | ISO 8601 creation time                               |
| `ttl`         | Time-to-live in seconds                              |
| `data`        | Message payload text                                 |
| `hops`        | List of relay nodes the message passed through        |
| `delivered`   | Whether the message has been delivered               |

---

## Technical Details

### Protocol
- **Transport:** TCP with 4-byte big-endian length prefix
- **Encoding:** JSON (UTF-8)
- **Discovery:** UDP broadcast

### Key Features
- ✅ Multi-hop routing
- ✅ Store-Carry-Forward
- ✅ Duplicate detection (UUID-based)
- ✅ Delivery confirmation (ACK)
- ✅ TTL-based message expiry
- ✅ Retry with exponential backoff
- ✅ Delay simulation for DTN realism
- ✅ Auto-discovery via UDP broadcast
- ✅ Thread-safe message storage
- ✅ Dual interface (CLI + GUI)
- ✅ Persistent storage (survives restart)
- ✅ Comprehensive logging

---

## License

This project is developed for educational purposes as a final-year networking project.

---

*Built with Python 🐍 — No external dependencies required.*
