"""
gui.py — Tkinter-based GUI chat interface for the DTN Messaging System.

Provides a modern dark-themed chat window with:
  - Real-time message display
  - Peer list with online status
  - Destination selector
  - Send message input
  - Status bar with node stats
  - Log viewer panel
"""

import tkinter as tk
from tkinter import ttk, scrolledtext, messagebox
import threading
import queue
from datetime import datetime


class DTNGui:
    """Tkinter GUI for the DTN node.
    
    Communicates with the main node logic through:
      - send_callback: called when the user sends a message
      - A thread-safe queue for incoming display updates
    
    Attributes:
        node_name:      This node's name (shown in title bar).
        node_ip:        This node's IP address.
        send_callback:  Function(destination, message_text) to call on send.
        msg_queue:      Queue for updating the GUI from other threads.
    """

    # ──────────── Color Palette (Dark Theme) ──────────────
    BG_DARK = "#1a1a2e"
    BG_MEDIUM = "#16213e"
    BG_LIGHT = "#0f3460"
    BG_INPUT = "#1f2940"
    ACCENT = "#e94560"
    ACCENT_HOVER = "#ff6b81"
    TEXT_PRIMARY = "#eaeaea"
    TEXT_SECONDARY = "#8892b0"
    TEXT_SENT = "#64ffda"
    TEXT_RECEIVED = "#ffd93d"
    TEXT_SYSTEM = "#8892b0"
    BORDER = "#233554"
    ONLINE_GREEN = "#00e676"
    OFFLINE_RED = "#ff5252"

    def __init__(self, node_name: str, node_ip: str, send_callback=None):
        """Initialise the GUI (does not start the main loop yet).
        
        Args:
            node_name:     Friendly name for this node.
            node_ip:       This node's LAN IP.
            send_callback: Function(destination: str, text: str) -> None
        """
        self.node_name = node_name
        self.node_ip = node_ip
        self.send_callback = send_callback
        self.msg_queue = queue.Queue()
        self.peers: dict[str, dict] = {}
        self.root = None
        self._running = False

    # ─────────────────── Public API ───────────────────────

    def start(self) -> None:
        """Build and run the GUI (blocks until window is closed)."""
        self._running = True
        self.root = tk.Tk()
        self.root.title(f"DTN Messenger — {self.node_name} ({self.node_ip})")
        self.root.geometry("900x650")
        self.root.minsize(750, 500)
        self.root.configure(bg=self.BG_DARK)
        self.root.protocol("WM_DELETE_WINDOW", self._on_close)

        self._configure_styles()
        self._build_ui()
        self._poll_queue()
        self.root.mainloop()

    def add_message(self, sender: str, destination: str, text: str,
                    msg_type: str = "DATA", timestamp: str = None) -> None:
        """Thread-safe: queue a message for display.
        
        Args:
            sender:      Who sent the message.
            destination: Who it's for.
            text:        Message body.
            msg_type:    DATA / ACK / FORWARD / SYSTEM.
            timestamp:   ISO timestamp (auto-generated if None).
        """
        if timestamp is None:
            timestamp = datetime.now().strftime("%H:%M:%S")
        else:
            try:
                dt = datetime.fromisoformat(timestamp)
                timestamp = dt.strftime("%H:%M:%S")
            except ValueError:
                pass

        self.msg_queue.put({
            "sender": sender,
            "destination": destination,
            "text": text,
            "type": msg_type,
            "timestamp": timestamp
        })

    def update_peers(self, peers: list[dict]) -> None:
        """Thread-safe: update the peer list display.
        
        Args:
            peers: List of peer dicts with 'name', 'ip', 'port' keys.
        """
        self.msg_queue.put({"_update_peers": peers})

    def update_status(self, text: str) -> None:
        """Thread-safe: update the status bar text."""
        self.msg_queue.put({"_update_status": text})

    # ─────────────────── UI Construction ──────────────────

    def _configure_styles(self) -> None:
        """Set up ttk styles for the dark theme."""
        style = ttk.Style()
        style.theme_use("clam")

        style.configure("Dark.TFrame", background=self.BG_DARK)
        style.configure("Medium.TFrame", background=self.BG_MEDIUM)
        style.configure("Header.TLabel",
                        background=self.BG_MEDIUM,
                        foreground=self.TEXT_PRIMARY,
                        font=("Segoe UI", 14, "bold"))
        style.configure("Sub.TLabel",
                        background=self.BG_MEDIUM,
                        foreground=self.TEXT_SECONDARY,
                        font=("Segoe UI", 9))
        style.configure("Status.TLabel",
                        background=self.BG_DARK,
                        foreground=self.TEXT_SECONDARY,
                        font=("Segoe UI", 9))
        style.configure("Peer.TLabel",
                        background=self.BG_MEDIUM,
                        foreground=self.TEXT_PRIMARY,
                        font=("Segoe UI", 10))
        style.configure("Accent.TButton",
                        background=self.ACCENT,
                        foreground="white",
                        font=("Segoe UI", 10, "bold"),
                        padding=(15, 8))
        style.map("Accent.TButton",
                  background=[("active", self.ACCENT_HOVER)])

    def _build_ui(self) -> None:
        """Construct all UI widgets."""
        # ── Header ──
        header = ttk.Frame(self.root, style="Medium.TFrame")
        header.pack(fill=tk.X, padx=0, pady=0)

        header_inner = ttk.Frame(header, style="Medium.TFrame")
        header_inner.pack(fill=tk.X, padx=15, pady=10)

        ttk.Label(header_inner, text=f"🌐 DTN Messenger",
                  style="Header.TLabel").pack(side=tk.LEFT)
        ttk.Label(header_inner,
                  text=f"Node: {self.node_name}  |  IP: {self.node_ip}",
                  style="Sub.TLabel").pack(side=tk.RIGHT)

        # ── Main content area ──
        main = ttk.Frame(self.root, style="Dark.TFrame")
        main.pack(fill=tk.BOTH, expand=True, padx=10, pady=5)

        # Left: Peer list
        peer_frame = ttk.Frame(main, style="Medium.TFrame", width=200)
        peer_frame.pack(side=tk.LEFT, fill=tk.Y, padx=(0, 5))
        peer_frame.pack_propagate(False)

        ttk.Label(peer_frame, text="  📡  Known Peers",
                  style="Peer.TLabel").pack(fill=tk.X, pady=(10, 5), padx=5)

        self.peer_listbox = tk.Listbox(
            peer_frame, bg=self.BG_MEDIUM, fg=self.TEXT_PRIMARY,
            selectbackground=self.BG_LIGHT,
            selectforeground=self.TEXT_PRIMARY,
            font=("Segoe UI", 10),
            borderwidth=0, highlightthickness=0,
            activestyle="none"
        )
        self.peer_listbox.pack(fill=tk.BOTH, expand=True, padx=5, pady=5)

        # Right: Chat area
        chat_frame = ttk.Frame(main, style="Dark.TFrame")
        chat_frame.pack(side=tk.LEFT, fill=tk.BOTH, expand=True)

        self.chat_display = scrolledtext.ScrolledText(
            chat_frame, wrap=tk.WORD, state=tk.DISABLED,
            bg=self.BG_MEDIUM, fg=self.TEXT_PRIMARY,
            font=("Consolas", 10),
            borderwidth=0, highlightthickness=1,
            highlightcolor=self.BORDER,
            highlightbackground=self.BORDER,
            insertbackground=self.TEXT_PRIMARY,
            padx=10, pady=10
        )
        self.chat_display.pack(fill=tk.BOTH, expand=True)

        # Configure text tags for colored messages
        self.chat_display.tag_configure("sent", foreground=self.TEXT_SENT)
        self.chat_display.tag_configure("received", foreground=self.TEXT_RECEIVED)
        self.chat_display.tag_configure("system", foreground=self.TEXT_SYSTEM)
        self.chat_display.tag_configure("timestamp", foreground=self.TEXT_SECONDARY)
        self.chat_display.tag_configure("accent", foreground=self.ACCENT)

        # ── Input area ──
        input_frame = ttk.Frame(self.root, style="Dark.TFrame")
        input_frame.pack(fill=tk.X, padx=10, pady=(0, 10))

        # Destination dropdown
        dest_frame = ttk.Frame(input_frame, style="Dark.TFrame")
        dest_frame.pack(side=tk.LEFT, padx=(0, 5))

        ttk.Label(dest_frame, text="To:", style="Status.TLabel").pack(side=tk.LEFT)
        self.dest_var = tk.StringVar(value="(select peer)")
        self.dest_combo = ttk.Combobox(
            dest_frame, textvariable=self.dest_var,
            state="normal", width=15,
            font=("Segoe UI", 10)
        )
        self.dest_combo.pack(side=tk.LEFT, padx=5)

        # Message input
        self.msg_entry = tk.Entry(
            input_frame, bg=self.BG_INPUT, fg=self.TEXT_PRIMARY,
            font=("Segoe UI", 11),
            insertbackground=self.TEXT_PRIMARY,
            borderwidth=0, highlightthickness=1,
            highlightcolor=self.ACCENT,
            highlightbackground=self.BORDER
        )
        self.msg_entry.pack(side=tk.LEFT, fill=tk.X, expand=True, ipady=8, padx=5)
        self.msg_entry.bind("<Return>", lambda e: self._on_send())

        # Send button
        send_btn = ttk.Button(input_frame, text="Send ➤",
                              style="Accent.TButton",
                              command=self._on_send)
        send_btn.pack(side=tk.RIGHT)

        # ── Status bar ──
        self.status_var = tk.StringVar(value="Ready")
        status_bar = ttk.Label(self.root, textvariable=self.status_var,
                               style="Status.TLabel")
        status_bar.pack(fill=tk.X, padx=15, pady=(0, 5))

        # Show welcome message
        self._display_system(f"Welcome to DTN Messenger! Node '{self.node_name}' is online.")

    # ─────────────────── Event Handlers ───────────────────

    def _on_send(self) -> None:
        """Handle the send button / Enter key press."""
        dest = self.dest_var.get().strip()
        text = self.msg_entry.get().strip()

        if not text:
            return
        if not dest or dest == "(select peer)":
            messagebox.showwarning("No Destination",
                                   "Please select a destination peer.")
            return

        # Display locally
        self._display_sent(dest, text)

        # Clear input
        self.msg_entry.delete(0, tk.END)

        # Call the send callback
        if self.send_callback:
            threading.Thread(
                target=self.send_callback,
                args=(dest, text),
                daemon=True
            ).start()

    def _on_close(self) -> None:
        """Handle window close."""
        self._running = False
        self.root.destroy()

    # ─────────────────── Display Helpers ──────────────────

    def _display_sent(self, dest: str, text: str) -> None:
        """Display a message the user just sent."""
        ts = datetime.now().strftime("%H:%M:%S")
        self.chat_display.configure(state=tk.NORMAL)
        self.chat_display.insert(tk.END, f"[{ts}] ", "timestamp")
        self.chat_display.insert(tk.END, f"You → {dest}: ", "sent")
        self.chat_display.insert(tk.END, f"{text}\n")
        self.chat_display.configure(state=tk.DISABLED)
        self.chat_display.see(tk.END)

    def _display_received(self, sender: str, text: str, ts: str) -> None:
        """Display an incoming message."""
        self.chat_display.configure(state=tk.NORMAL)
        self.chat_display.insert(tk.END, f"[{ts}] ", "timestamp")
        self.chat_display.insert(tk.END, f"{sender}: ", "received")
        self.chat_display.insert(tk.END, f"{text}\n")
        self.chat_display.configure(state=tk.DISABLED)
        self.chat_display.see(tk.END)

    def _display_system(self, text: str) -> None:
        """Display a system/log message."""
        ts = datetime.now().strftime("%H:%M:%S")
        self.chat_display.configure(state=tk.NORMAL)
        self.chat_display.insert(tk.END, f"[{ts}] ", "timestamp")
        self.chat_display.insert(tk.END, f"ℹ {text}\n", "system")
        self.chat_display.configure(state=tk.DISABLED)
        self.chat_display.see(tk.END)

    def _display_forwarded(self, sender: str, dest: str, ts: str) -> None:
        """Display a forward notification."""
        self.chat_display.configure(state=tk.NORMAL)
        self.chat_display.insert(tk.END, f"[{ts}] ", "timestamp")
        self.chat_display.insert(tk.END,
                                 f"↗ Forwarding message from {sender} → {dest}\n",
                                 "accent")
        self.chat_display.configure(state=tk.DISABLED)
        self.chat_display.see(tk.END)

    def _update_peer_list(self, peers: list[dict]) -> None:
        """Refresh the peer listbox and destination dropdown."""
        self.peer_listbox.delete(0, tk.END)
        names = []
        for p in peers:
            label = f"  🟢 {p['name']} ({p['ip']})"
            self.peer_listbox.insert(tk.END, label)
            names.append(p["name"])

        self.dest_combo["values"] = names
        if names and self.dest_var.get() == "(select peer)":
            self.dest_var.set(names[0])

    # ─────────────────── Queue Polling ────────────────────

    def _poll_queue(self) -> None:
        """Check the message queue every 100ms and update the GUI."""
        while not self.msg_queue.empty():
            item = self.msg_queue.get_nowait()

            # Internal peer-list update
            if "_update_peers" in item:
                self._update_peer_list(item["_update_peers"])
                continue

            # Internal status update
            if "_update_status" in item:
                self.status_var.set(item["_update_status"])
                continue

            # Regular message display
            msg_type = item.get("type", "DATA")
            if msg_type == "SYSTEM":
                self._display_system(item["text"])
            elif msg_type == "FORWARD":
                self._display_forwarded(
                    item["sender"], item["destination"], item["timestamp"]
                )
            elif item["sender"] == self.node_name:
                # Already shown by _on_send
                pass
            else:
                self._display_received(
                    item["sender"], item["text"], item["timestamp"]
                )

        if self._running and self.root:
            self.root.after(100, self._poll_queue)
