import os
import sys
import socket
import threading
import time
import tkinter as tk
from tkinter import ttk
from queue import Queue, Empty

if getattr(sys, "frozen", False):
    BASE_DIR = os.path.dirname(sys.executable)
else:
    BASE_DIR = os.path.dirname(os.path.abspath(__file__))

MC1_STATUS_PATH = os.path.join(BASE_DIR, "MC1_status.txt")
UDP_SETTINGS_PATH = os.path.join(BASE_DIR, "udp_settings.txt")
TCP_SETTINGS_PATH = os.path.join(BASE_DIR, "tcp_settings.txt")

DEFAULT_TCP_IP = "192.168.0.3"
DEFAULT_TCP_PORT = 9000
DEFAULT_UDP_IP = "0.0.0.0"
DEFAULT_UDP_PORT = 9000

MAX_TRAY = 30

lock_in = False
tray_confirmed = False
batch1_locked = False
batch2_locked = False
batch1_dirty = False
batch2_dirty = False

variables = {
    "MC1_Tray_Batches": 1,
    "MC1_Batch1_Count": 0,
    "MC1_Batch2_Count": 0,
    "MC1_Initial": 0,
    "MC1_Initial_Count": 0,
    "MC1_Pallet_Count": 0,
    "MC1_Current_Count": 0,
    "picked_L": 0,
    "Done_Left": 0,
    "Batch1_Locked": False,
    "Batch2_Locked": False,
    "Total_Locked": False,
}

SHORT_TO_FULL_KEY = {
    "Tray_Batches": "MC1_Tray_Batches",
    "Batch1_Count": "MC1_Batch1_Count",
    "Batch2_Count": "MC1_Batch2_Count",
    "Initial_Count": "MC1_Initial_Count",
    "Pallet_Count": "MC1_Pallet_Count",
    "Current_Count": "MC1_Current_Count",
    "picked_L": "picked_L",
    "Done_Left": "Done_Left",
    "Batch1_Locked": "Batch1_Locked",
    "Batch2_Locked": "Batch2_Locked",
    "Total_Locked": "Total_Locked",
}

udp_running = False
udp_socket = None
udp_thread = None
udp_client_addr = None
event_queue = Queue()
udp_log_lines = []

tcp_running = False
tcp_server_socket = None
tcp_thread = None
tcp_log_lines = []
tcp_client_addr = None
last_robot_seen_time = 0.0
ROBOT_DISCONNECT_DELAY = 3.0

last_status_serialized = None
last_status_mtime = None
applying_external_state = False


def read_text_file(path):
    with open(path, "r", encoding="utf-8") as f:
        return f.read()


def append_udp_log(message):
    udp_log_lines.append(message)
    if len(udp_log_lines) > 250:
        del udp_log_lines[:80]


def append_tcp_log(message):
    tcp_log_lines.append(message)
    if len(tcp_log_lines) > 250:
        del tcp_log_lines[:80]


def safe_queue(action, payload=None):
    event_queue.put((action, payload))


def str_to_typed_value(raw):
    text = str(raw).strip()
    lower = text.lower()
    if lower in ("true", "1", "yes", "on"):
        return True
    if lower in ("false", "0", "no", "off"):
        return False
    try:
        return int(text)
    except ValueError:
        return text


def bool_to_int(value):
    return 1 if bool(value) else 0


def parse_int_or_fallback(raw_text, fallback_value):
    try:
        return int(str(raw_text).strip())
    except Exception:
        return fallback_value


def parse_and_clamp(raw_text, max_allowed, fallback_value):
    value = parse_int_or_fallback(raw_text, fallback_value)
    if value < 0:
        value = 0
    if value > max_allowed:
        value = max_allowed
    return value


def normalize_variable_value(name, value):
    if name in ("MC1_Tray_Batches", "MC1_Batch1_Count", "MC1_Batch2_Count", "MC1_Initial_Count", "MC1_Pallet_Count", "MC1_Current_Count", "picked_L"):
        value = parse_int_or_fallback(value, variables.get(name, 0))
        if value < 0:
            value = 0
        if name == "MC1_Tray_Batches":
            value = 1 if value not in (1, 2) else value
        if name in ("MC1_Batch1_Count", "MC1_Batch2_Count", "MC1_Initial_Count") and value > MAX_TRAY:
            value = MAX_TRAY
        return value

    if name in ("Done_Left", "Batch1_Locked", "Batch2_Locked", "Total_Locked"):
        if isinstance(value, str):
            value = str_to_typed_value(value)
        return bool_to_int(value) if name == "Done_Left" else bool(value)

    return value


def get_effective_capacity():
    initial = max(0, min(MAX_TRAY, int(variables.get("MC1_Initial_Count", 0))))
    return MAX_TRAY - initial


def get_total_target():
    return int(variables.get("MC1_Batch1_Count", 0)) + int(variables.get("MC1_Batch2_Count", 0))


def get_batch2_visual_start():
    initial = int(variables.get("MC1_Initial_Count", 0))
    batch1 = int(variables.get("MC1_Batch1_Count", 0))
    batch2 = int(variables.get("MC1_Batch2_Count", 0))
    effective_capacity = get_effective_capacity()
    total_target = batch1 + batch2

    spacer = 1 if (int(variables.get("MC1_Tray_Batches", 1)) == 2 and batch2 > 0 and total_target < effective_capacity) else 0
    return initial + batch1 + spacer


def recompute_current_count():
    if "picked_L" in variables:
        variables["MC1_Pallet_Count"] = int(variables["picked_L"])
    variables["MC1_Current_Count"] = max(
        0,
        int(variables["MC1_Batch1_Count"]) + int(variables["MC1_Batch2_Count"]) - int(variables["MC1_Pallet_Count"]),
    )


def serialize_status_text():
    recompute_current_count()
    return (
        f"Tray_Batches:{int(variables['MC1_Tray_Batches'])}\n"
        f"Batch1_Count:{int(variables['MC1_Batch1_Count'])}\n"
        f"Batch2_Count:{int(variables['MC1_Batch2_Count'])}\n"
        f"Pallet_Count:{int(variables['MC1_Pallet_Count'])}\n"
        f"Current_Count:{int(variables['MC1_Current_Count'])}\n"
        f"picked_L:{int(variables['picked_L'])}\n"
        f"Done_Left:{int(bool(variables['Done_Left']))}\n"
        f"Batch1_Locked:{bool(variables['Batch1_Locked'])}\n"
        f"Batch2_Locked:{bool(variables['Batch2_Locked'])}\n"
        f"Total_Locked:{bool(variables['Total_Locked'])}\n"
    )


def write_status():
    global last_status_serialized, last_status_mtime
    try:
        text = serialize_status_text()
        with open(MC1_STATUS_PATH, "w", encoding="utf-8") as f:
            f.write(text)
        last_status_serialized = text
        try:
            last_status_mtime = os.path.getmtime(MC1_STATUS_PATH)
        except OSError:
            pass
    except Exception as e:
        print(f"Error writing status file: {e}")


def read_status_file():
    if not os.path.exists(MC1_STATUS_PATH):
        return None

    loaded = {}
    try:
        with open(MC1_STATUS_PATH, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if ":" not in line:
                    continue
                key, value = line.split(":", 1)
                key = key.strip()
                value = value.strip()
                full_key = SHORT_TO_FULL_KEY.get(key, key)
                if full_key in variables:
                    loaded[full_key] = normalize_variable_value(full_key, value)

        if not loaded:
            return None

        for key in variables:
            if key not in loaded:
                loaded[key] = variables[key]

        return loaded
    except Exception as e:
        append_tcp_log(f"[FILE ERROR] Failed to read status file: {e}")
        return None


def load_status_into_variables():
    loaded = read_status_file()
    if loaded is None:
        return False
    variables.update(loaded)
    recompute_current_count()
    return True


def sync_count_variables():
    variables["MC1_Batch1_Count"] = batch1_var.get()
    variables["MC1_Initial"] = initial_var.get()
    variables["MC1_Batch2_Count"] = batch2_var.get()
    variables["MC1_Initial_Count"] = initial_var.get()
    recompute_current_count()


def refresh_status_file():
    if applying_external_state:
        return
    sync_count_variables()
    write_status()


def update_total():
    total = batch1_var.get() + batch2_var.get()
    total_label.config(text=f"{total} Molds Total")


def update_tray_visual():
    try:
        tray_canvas.delete("all")
    except Exception:
        return

    initial = max(0, min(MAX_TRAY, initial_var.get()))
    batch1 = max(0, batch1_var.get())
    batch2 = max(0, batch2_var.get())
    placed = max(0, min(batch1 + batch2, int(variables.get("picked_L", 0))))
    effective_capacity = MAX_TRAY - initial
    total_target = batch1 + batch2
    spacer = 1 if (int(variables.get("MC1_Tray_Batches", 1)) == 2 and batch2 > 0 and total_target < effective_capacity) else 0

    cols = 5
    rows = 6
    cell_w = 54
    cell_h = 20
    pad_x = 8
    pad_y = 8

    batch1_start = initial
    batch1_end = batch1_start + batch1
    batch2_start = batch1_end + spacer
    batch2_end = batch2_start + batch2

    for idx in range(MAX_TRAY):
        row = idx // cols
        col = idx % cols
        x1 = pad_x + col * cell_w
        y1 = pad_y + row * cell_h
        x2 = x1 + 34
        y2 = y1 + 14

        fill = "#d9d9d9"
        outline = "#666666"

        if idx < initial:
            fill = "#7ea6ff"
        elif batch1_start <= idx < batch1_end:
            fill = "#88c97f" if (idx - batch1_start) < min(placed, batch1) else "#f0d76a"
        elif batch2_start <= idx < batch2_end:
            placed_in_b2 = max(0, placed - batch1)
            fill = "#88c97f" if (idx - batch2_start) < min(placed_in_b2, batch2) else "#f0d76a"
        elif spacer == 1 and idx == batch1_end:
            fill = "#ffffff"
            outline = "#999999"

        tray_canvas.create_rectangle(x1, y1, x2, y2, fill=fill, outline=outline)

    visual_info_var.set(
        f"Placed: {placed} / {total_target}   Initial: {initial}   Capacity Left: {MAX_TRAY - initial}"
    )


def apply_variables_to_ui():
    global tray_confirmed, batch1_locked, batch2_locked, lock_in
    global batch1_dirty, batch2_dirty, applying_external_state

    applying_external_state = True
    try:
        if int(bool(variables["Done_Left"])) == 1:
            unlock_cycle(external_trigger=True)
            return

        tray_batches = 1 if int(variables["MC1_Tray_Batches"]) not in (1, 2) else int(variables["MC1_Tray_Batches"])
        initial = max(0, min(MAX_TRAY, int(variables["MC1_Initial_Count"])))
        effective_capacity = MAX_TRAY - initial
        batch1 = max(0, min(effective_capacity, int(variables["MC1_Batch1_Count"])))
        max_batch2 = max(0, effective_capacity - batch1)
        batch2 = max(0, min(max_batch2, int(variables["MC1_Batch2_Count"])))

        variables["MC1_Tray_Batches"] = tray_batches
        variables["MC1_Initial_Count"] = initial
        variables["MC1_Batch1_Count"] = batch1
        variables["MC1_Batch2_Count"] = batch2
        variables["picked_L"] = int(variables.get("picked_L", variables.get("MC1_Pallet_Count", 0)))
        recompute_current_count()

        batch_choice.set(tray_batches)
        initial_var.set(initial)
        batch1_var.set(batch1)
        batch2_var.set(0 if tray_batches == 1 else batch2)

        initial_entry_var.set(str(initial_var.get()))
        batch1_entry_var.set(str(batch1_var.get()))
        batch2_entry_var.set(str(batch2_var.get()))

        batch1_locked = bool(variables["Batch1_Locked"])
        batch2_locked = bool(variables["Batch2_Locked"])
        lock_in = bool(variables["Total_Locked"])

        batch1_dirty = False
        batch2_dirty = False

        has_active_state = (
            batch1_var.get() > 0
            or batch2_var.get() > 0
            or int(variables["MC1_Pallet_Count"]) > 0
            or batch1_locked
            or batch2_locked
            or lock_in
        )

        tray_confirmed = has_active_state
        confirm_tray_button.config(state="disabled" if tray_confirmed else "normal")
        batch_menu.config(state="readonly")

        update_controls(write_file=False)
    finally:
        applying_external_state = False


def watch_status_file():
    global last_status_mtime, last_status_serialized

    try:
        if os.path.exists(MC1_STATUS_PATH):
            mtime = os.path.getmtime(MC1_STATUS_PATH)
            if last_status_mtime is None:
                last_status_mtime = mtime
            elif mtime != last_status_mtime:
                last_status_mtime = mtime
                content = None
                try:
                    content = read_text_file(MC1_STATUS_PATH)
                except Exception:
                    pass

                if content is not None and content != last_status_serialized:
                    loaded = read_status_file()
                    if loaded is not None:
                        variables.update(loaded)
                        recompute_current_count()
                        apply_variables_to_ui()
                        write_status()
    except Exception as e:
        append_tcp_log(f"[FILE WATCH ERROR] {e}")
        refresh_tcp_log_widget()

    root.after(500, watch_status_file)


def get_snapshot_text():
    sync_count_variables()
    return (
        f"MC1_Tray_Batches={variables['MC1_Tray_Batches']};"
        f"MC1_Batch1_Count={variables['MC1_Batch1_Count']};"
        f"MC1_Batch2_Count={variables['MC1_Batch2_Count']};"
        f"MC1_Pallet_Count={variables['MC1_Pallet_Count']};"
        f"MC1_Current_Count={variables['MC1_Current_Count']};"
        f"picked_L={variables['picked_L']};"
        f"Done_Left={int(bool(variables['Done_Left']))};"
        f"Batch1_Locked={variables['Batch1_Locked']};"
        f"Batch2_Locked={variables['Batch2_Locked']};"
        f"Total_Locked={variables['Total_Locked']}"
    )


def get_ur_value(name):
    sync_count_variables()
    if name not in variables:
        return None
    value = variables[name]
    if isinstance(value, bool):
        return bool_to_int(value)
    try:
        return int(value)
    except Exception:
        return None


def get_variable_value(name):
    sync_count_variables()
    return variables.get(name, "Variable not found")


def set_variable_value(name, value):
    if name not in variables:
        return "Variable not found"

    variables[name] = normalize_variable_value(name, value)

    if name == "MC1_Initial_Count":
        variables[name] = max(0, min(MAX_TRAY, int(variables[name])))

    if name in ("MC1_Batch1_Count", "MC1_Batch2_Count"):
        variables[name] = max(0, min(get_effective_capacity(), int(variables[name])))

    if name == "picked_L":
        variables["MC1_Pallet_Count"] = int(variables["picked_L"])
    elif name == "MC1_Pallet_Count":
        variables["picked_L"] = int(variables["MC1_Pallet_Count"])

    if variables["MC1_Batch1_Count"] + variables["MC1_Batch2_Count"] > get_effective_capacity():
        variables["MC1_Batch2_Count"] = max(0, get_effective_capacity() - variables["MC1_Batch1_Count"])

    if variables["MC1_Tray_Batches"] == 1:
        variables["MC1_Batch2_Count"] = 0
        variables["Batch2_Locked"] = False

    recompute_current_count()
    write_status()
    root.after(0, apply_variables_to_ui)
    return "Updated"


def save_udp_settings():
    try:
        with open(UDP_SETTINGS_PATH, "w", encoding="utf-8") as f:
            f.write(f"LOCAL_IP={udp_local_ip_var.get().strip()}\n")
            f.write(f"LOCAL_PORT={udp_local_port_var.get().strip()}\n")
            f.write(f"REMOTE_IP={udp_remote_ip_var.get().strip()}\n")
            f.write(f"REMOTE_PORT={udp_remote_port_var.get().strip()}\n")
    except Exception as e:
        append_udp_log(f"[SETTINGS] Failed to save UDP settings: {e}")


def load_udp_settings():
    if not os.path.exists(UDP_SETTINGS_PATH):
        return
    try:
        with open(UDP_SETTINGS_PATH, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if "=" not in line:
                    continue
                key, value = line.split("=", 1)
                if key == "LOCAL_IP":
                    udp_local_ip_var.set(value)
                elif key == "LOCAL_PORT":
                    udp_local_port_var.set(value)
                elif key == "REMOTE_IP":
                    udp_remote_ip_var.set(value)
                elif key == "REMOTE_PORT":
                    udp_remote_port_var.set(value)
    except Exception as e:
        append_udp_log(f"[SETTINGS] Failed to load UDP settings: {e}")


def process_udp_command(message, addr):
    global udp_client_addr
    udp_client_addr = addr

    text = message.strip()
    if not text:
        return "ERR Empty command"

    parts = text.split(maxsplit=2)
    cmd = parts[0].upper()

    if cmd == "PING":
        return "PONG"

    if cmd == "STATUS":
        return get_snapshot_text()

    if cmd == "GET":
        if len(parts) < 2:
            return "ERR Usage: GET variable_name"
        name = parts[1]
        value = get_variable_value(name)
        return f"{name}={value}"

    if cmd == "SET":
        if len(parts) < 3:
            return "ERR Usage: SET variable_name value"
        name = parts[1]
        value = str_to_typed_value(parts[2])
        result = set_variable_value(name, value)
        if result == "Updated":
            return f"OK {name}={get_variable_value(name)}"
        return f"ERR {result}"

    if cmd == "DONE":
        set_variable_value("Done_Left", 1)
        return "OK Done_Left=1"

    if cmd == "UNLOCK":
        root.after(0, unlock_cycle)
        return "OK Unlock requested"

    return "ERR Unknown command"


def udp_server_loop(bind_ip, bind_port):
    global udp_running, udp_socket

    local_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    local_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    local_sock.settimeout(0.5)

    try:
        local_sock.bind((bind_ip, bind_port))
        udp_socket = local_sock
        safe_queue("ui_msg", f"🟢 UDP RUNNING on {bind_ip}:{bind_port}")
        safe_queue("log", f"[START] UDP listening on {bind_ip}:{bind_port}")

        while udp_running:
            try:
                data, addr = local_sock.recvfrom(4096)
            except socket.timeout:
                continue
            except OSError:
                break

            try:
                message = data.decode("utf-8", errors="replace")
            except Exception:
                message = str(data)

            safe_queue("log", f"[RX] {addr[0]}:{addr[1]} -> {message.strip()}")
            reply = process_udp_command(message, addr)

            if reply:
                try:
                    local_sock.sendto(reply.encode("utf-8"), addr)
                    safe_queue("log", f"[TX] {addr[0]}:{addr[1]} <- {reply}")
                except Exception as e:
                    safe_queue("log", f"[ERROR] Failed to reply to {addr}: {e}")

    except Exception as e:
        safe_queue("ui_msg", "🔴 UDP STOPPED")
        safe_queue("log", f"[ERROR] UDP server failed: {e}")
    finally:
        try:
            local_sock.close()
        except Exception:
            pass
        udp_socket = None
        udp_running = False
        safe_queue("ui_msg", "🔴 UDP STOPPED")
        safe_queue("log", "[STOP] UDP server stopped")


def start_udp_server():
    global udp_running, udp_thread

    if udp_running:
        append_udp_log("[INFO] UDP already running")
        refresh_udp_log_widget()
        return

    bind_ip = udp_local_ip_var.get().strip() or DEFAULT_UDP_IP
    bind_port = parse_int_or_fallback(udp_local_port_var.get(), DEFAULT_UDP_PORT)
    udp_local_port_var.set(str(bind_port))
    save_udp_settings()

    udp_running = True
    udp_status_var.set("🟡 Starting UDP...")
    udp_thread = threading.Thread(target=udp_server_loop, args=(bind_ip, bind_port), daemon=True)
    udp_thread.start()
    update_udp_buttons()


def stop_udp_server():
    global udp_running, udp_socket
    udp_running = False
    if udp_socket is not None:
        try:
            udp_socket.close()
        except Exception:
            pass
        udp_socket = None
    udp_status_var.set("🔴 UDP STOPPED")
    update_udp_buttons()


def send_udp_message():
    remote_ip = udp_remote_ip_var.get().strip()
    remote_port = parse_int_or_fallback(udp_remote_port_var.get(), DEFAULT_UDP_PORT)
    message = udp_send_var.get().strip()

    if not remote_ip:
        append_udp_log("[ERROR] Remote IP is empty")
        refresh_udp_log_widget()
        return

    if not message:
        append_udp_log("[ERROR] Message is empty")
        refresh_udp_log_widget()
        return

    udp_remote_port_var.set(str(remote_port))
    save_udp_settings()

    try:
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.settimeout(1.0)
        sock.sendto(message.encode("utf-8"), (remote_ip, remote_port))
        append_udp_log(f"[MANUAL TX] {remote_ip}:{remote_port} <- {message}")

        try:
            data, addr = sock.recvfrom(4096)
            reply = data.decode("utf-8", errors="replace")
            append_udp_log(f"[MANUAL RX] {addr[0]}:{addr[1]} -> {reply}")
        except socket.timeout:
            append_udp_log("[MANUAL RX] No reply")
        finally:
            sock.close()
    except Exception as e:
        append_udp_log(f"[ERROR] Manual send failed: {e}")

    refresh_udp_log_widget()


def send_current_status_to_remote():
    udp_send_var.set("STATUS")
    send_udp_message()


def refresh_udp_log_widget():
    global udp_log_text
    if udp_log_text is None:
        return
    try:
        if not udp_log_text.winfo_exists():
            udp_log_text = None
            return
        udp_log_text.config(state="normal")
        udp_log_text.delete("1.0", tk.END)
        udp_log_text.insert(tk.END, "\n".join(udp_log_lines[-80:]))
        udp_log_text.see(tk.END)
        udp_log_text.config(state="disabled")
    except Exception:
        udp_log_text = None


def save_tcp_settings():
    try:
        with open(TCP_SETTINGS_PATH, "w", encoding="utf-8") as f:
            f.write(f"LOCAL_IP={tcp_local_ip_var.get().strip()}\n")
            f.write(f"LOCAL_PORT={tcp_local_port_var.get().strip()}\n")
    except Exception as e:
        append_tcp_log(f"[SETTINGS] Failed to save TCP settings: {e}")


def load_tcp_settings():
    if not os.path.exists(TCP_SETTINGS_PATH):
        return
    try:
        with open(TCP_SETTINGS_PATH, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if "=" not in line:
                    continue
                key, value = line.split("=", 1)
                if key == "LOCAL_IP":
                    tcp_local_ip_var.set(value)
                elif key == "LOCAL_PORT":
                    tcp_local_port_var.set(value)
    except Exception as e:
        append_tcp_log(f"[SETTINGS] Failed to load TCP settings: {e}")


def build_tcp_status_line():
    sync_count_variables()
    return (
        f"MC1_Tray_Batches {get_ur_value('MC1_Tray_Batches')}\n"
        f"MC1_Batch1_Count {get_ur_value('MC1_Batch1_Count')}\n"
        f"MC1_Batch2_Count {get_ur_value('MC1_Batch2_Count')}\n"
        f"MC1_Pallet_Count {get_ur_value('MC1_Pallet_Count')}\n"
        f"MC1_Current_Count {get_ur_value('MC1_Current_Count')}\n"
        f"Done_Left {get_ur_value('Done_Left')}\n"
        f"Batch1_Locked {get_ur_value('Batch1_Locked')}\n"
        f"Batch2_Locked {get_ur_value('Batch2_Locked')}\n"
        f"Total_Locked {get_ur_value('Total_Locked')}\n"
    )


def process_tcp_command(message):
    msg = message.strip()
    upper = msg.upper()

    if upper == "PING":
        return "PONG\n"

    if upper == "STATUS":
        return build_tcp_status_line()

    if upper.startswith("GET "):
        var_name = msg[4:].strip()
        value = get_ur_value(var_name)
        if value is None:
            return f"{var_name} -1\n"
        return f"{var_name} {value}\n"

    if upper.startswith("SET "):
        parts = msg.split(None, 2)
        if len(parts) != 3:
            return "ERR -1\n"

        var_name = parts[1].strip()
        raw_value = parts[2].strip()
        value = str_to_typed_value(raw_value)

        result = set_variable_value(var_name, value)
        if result != "Updated":
            return "ERR -1\n"

        final_value = get_ur_value(var_name)
        if final_value is None:
            return "ERR -1\n"
        return f"{var_name} {final_value}\n"

    return "ERR -1\n"


def refresh_tcp_log_widget():
    global tcp_log_text
    if tcp_log_text is None:
        return
    try:
        if not tcp_log_text.winfo_exists():
            tcp_log_text = None
            return
        tcp_log_text.config(state="normal")
        tcp_log_text.delete("1.0", tk.END)
        tcp_log_text.insert(tk.END, "\n".join(tcp_log_lines[-80:]))
        tcp_log_text.see(tk.END)
        tcp_log_text.config(state="disabled")
    except Exception:
        tcp_log_text = None


def update_tcp_client_status():
    now = time.time()

    if tcp_client_addr is not None:
        tcp_client_var.set(f"Connected client: {tcp_client_addr[0]}:{tcp_client_addr[1]}")
        robot_status_var.set("Robot Connected")
        try:
            robot_status_label.config(fg="green")
            robot_status_canvas.itemconfig(robot_status_light, fill="green", outline="green")
        except Exception:
            pass
    else:
        tcp_client_var.set("No robot/client connected")
        if last_robot_seen_time > 0 and (now - last_robot_seen_time) < ROBOT_DISCONNECT_DELAY:
            robot_status_var.set("Robot Reconnecting...")
            try:
                robot_status_label.config(fg="orange")
                robot_status_canvas.itemconfig(robot_status_light, fill="orange", outline="orange")
            except Exception:
                pass
        else:
            robot_status_var.set("Robot Disconnected")
            try:
                robot_status_label.config(fg="red")
                robot_status_canvas.itemconfig(robot_status_light, fill="red", outline="red")
            except Exception:
                pass



def handle_tcp_client(conn, addr):
    global tcp_client_addr, last_robot_seen_time
    tcp_client_addr = addr
    last_robot_seen_time = time.time()
    safe_queue("tcp_client", addr)
    safe_queue("tcp_log", f"[TCP CONNECT] {addr[0]}:{addr[1]}")

    try:
        conn.settimeout(1.0)
        buffer = ""
        while tcp_running:
            try:
                data = conn.recv(1024)
                if not data:
                    break
                last_robot_seen_time = time.time()
                buffer += data.decode("utf-8", errors="ignore")
                while "\n" in buffer:
                    line, buffer = buffer.split("\n", 1)
                    line = line.strip()
                    if not line:
                        continue
                    safe_queue("tcp_log", f"[TCP RX] {addr[0]}:{addr[1]} -> {line}")
                    reply = process_tcp_command(line)
                    conn.sendall(reply.encode("utf-8"))
                    safe_queue("tcp_log", f"[TCP TX] {addr[0]}:{addr[1]} <- {reply.strip()}")
            except socket.timeout:
                continue
    except Exception as e:
        safe_queue("tcp_log", f"[TCP ERROR] {e}")
    finally:
        try:
            conn.close()
        except Exception:
            pass
        if tcp_client_addr == addr:
            tcp_client_addr = None
            safe_queue("tcp_client", None)
        safe_queue("tcp_log", f"[TCP CLOSE] {addr[0]}:{addr[1]}")


def tcp_server_loop(bind_ip, bind_port):
    global tcp_running, tcp_server_socket

    try:
        server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server.bind((bind_ip, bind_port))
        server.listen(5)
        server.settimeout(1.0)
        tcp_server_socket = server

        safe_queue("tcp_ui_msg", f"🟢 TCP RUNNING on {bind_ip}:{bind_port}")
        safe_queue("tcp_log", f"[TCP SERVER] Listening on {bind_ip}:{bind_port}")

        while tcp_running:
            try:
                conn, addr = server.accept()
            except socket.timeout:
                continue
            except OSError:
                break

            threading.Thread(target=handle_tcp_client, args=(conn, addr), daemon=True).start()

    except Exception as e:
        safe_queue("tcp_ui_msg", "🔴 TCP ERROR")
        safe_queue("tcp_log", f"[TCP SERVER ERROR] {e}")
    finally:
        tcp_running = False
        if tcp_server_socket is not None:
            try:
                tcp_server_socket.close()
            except Exception:
                pass
        tcp_server_socket = None
        safe_queue("tcp_ui_msg", "🔴 TCP STOPPED")
        safe_queue("tcp_client", None)


def start_tcp_server():
    global tcp_running, tcp_thread

    if tcp_running:
        append_tcp_log("[INFO] TCP already running")
        refresh_tcp_log_widget()
        return

    bind_ip = tcp_local_ip_var.get().strip() or DEFAULT_TCP_IP
    bind_port = parse_int_or_fallback(tcp_local_port_var.get(), DEFAULT_TCP_PORT)
    tcp_local_ip_var.set(bind_ip)
    tcp_local_port_var.set(str(bind_port))
    save_tcp_settings()

    tcp_running = True
    tcp_status_var.set("🟡 Starting TCP...")
    tcp_thread = threading.Thread(target=tcp_server_loop, args=(bind_ip, bind_port), daemon=True)
    tcp_thread.start()
    update_tcp_buttons()


def stop_tcp_server():
    global tcp_running, tcp_server_socket, tcp_client_addr

    tcp_running = False
    tcp_client_addr = None
    if tcp_server_socket is not None:
        try:
            tcp_server_socket.close()
        except Exception:
            pass
        tcp_server_socket = None

    tcp_status_var.set("🔴 TCP STOPPED")
    update_tcp_buttons()
    update_tcp_client_status()


def update_tcp_buttons():
    global tcp_start_button, tcp_stop_button
    start_state = "disabled" if tcp_running else "normal"
    stop_state = "normal" if tcp_running else "disabled"

    try:
        if tcp_start_button is not None and tcp_start_button.winfo_exists():
            tcp_start_button.config(state=start_state)
    except Exception:
        pass

    try:
        if tcp_stop_button is not None and tcp_stop_button.winfo_exists():
            tcp_stop_button.config(state=stop_state)
    except Exception:
        pass


def process_event_queue():
    changed_logs = False

    while True:
        try:
            action, payload = event_queue.get_nowait()
        except Empty:
            break

        if action == "ui_msg":
            udp_status_var.set(payload)
            update_udp_buttons()
        elif action == "log":
            append_udp_log(payload)
            changed_logs = True
        elif action == "tcp_ui_msg":
            tcp_status_var.set(payload)
            update_tcp_buttons()
        elif action == "tcp_log":
            append_tcp_log(payload)
            changed_logs = True
        elif action == "tcp_client":
            update_tcp_client_status()

    update_tcp_client_status()

    if changed_logs:
        refresh_udp_log_widget()
        refresh_tcp_log_widget()

    root.after(150, process_event_queue)


def update_udp_buttons():
    global udp_start_button, udp_stop_button
    start_state = "disabled" if udp_running else "normal"
    stop_state = "normal" if udp_running else "disabled"

    try:
        if udp_start_button is not None and udp_start_button.winfo_exists():
            udp_start_button.config(state=start_state)
    except Exception:
        pass

    try:
        if udp_stop_button is not None and udp_stop_button.winfo_exists():
            udp_stop_button.config(state=stop_state)
    except Exception:
        pass


root = tk.Tk()
root.title("MC1-Robot Integration")
root.geometry("720x980")

status_var = tk.StringVar(value="🔴 UNLOCKED - CONFIRM TRAY")
robot_status_var = tk.StringVar(value="Robot Disconnected")
udp_status_var = tk.StringVar(value="🔴 UDP STOPPED")
tcp_status_var = tk.StringVar(value="🔴 TCP STOPPED")
tcp_client_var = tk.StringVar(value="No robot/client connected")

udp_local_ip_var = tk.StringVar(value=DEFAULT_UDP_IP)
udp_local_port_var = tk.StringVar(value=str(DEFAULT_UDP_PORT))
udp_remote_ip_var = tk.StringVar(value="127.0.0.1")
udp_remote_port_var = tk.StringVar(value=str(DEFAULT_UDP_PORT))
udp_send_var = tk.StringVar(value="PING")

tcp_local_ip_var = tk.StringVar(value=DEFAULT_TCP_IP)
tcp_local_port_var = tk.StringVar(value=str(DEFAULT_TCP_PORT))

udp_window = None
udp_log_text = None
udp_start_button = None
udp_stop_button = None
tcp_log_text = None
tcp_start_button = None
tcp_stop_button = None

header_frame = tk.Frame(root)
header_frame.pack(fill="x", padx=16, pady=8)

tk.Label(header_frame, textvariable=status_var, font=("Arial", 16, "bold")).grid(row=0, column=0, sticky="w")

robot_status_frame = tk.Frame(header_frame)
robot_status_frame.grid(row=1, column=1, sticky="e")

robot_status_canvas = tk.Canvas(robot_status_frame, width=18, height=18, highlightthickness=0)
robot_status_canvas.pack(side="left", padx=(0, 6))
robot_status_light = robot_status_canvas.create_oval(3, 3, 15, 15, fill="red", outline="red")

robot_status_label = tk.Label(robot_status_frame, textvariable=robot_status_var, font=("Arial", 11, "bold"), fg="red")
robot_status_label.pack(side="left")

tk.Button(header_frame, text="OPEN COMM WINDOW", width=18, command=lambda: open_udp_window()).grid(row=1, column=0, columnspan=2, pady=(6, 0))
header_frame.grid_columnconfigure(0, weight=1)
header_frame.grid_columnconfigure(1, weight=1)
header_frame.grid_columnconfigure(0, weight=1)
header_frame.grid_columnconfigure(1, weight=1)

top_frame = tk.Frame(root)
top_frame.pack(pady=5)

tk.Label(top_frame, text="How many batches to fit in tray").grid(row=0, column=0, columnspan=2, pady=(0, 5))

batch_choice = tk.IntVar(value=1)
batch_menu = ttk.Combobox(top_frame, textvariable=batch_choice, values=[1, 2], state="readonly", width=10)
batch_menu.grid(row=1, column=0, padx=5)

confirm_tray_button = tk.Button(top_frame, text="CONFIRM", width=12)
confirm_tray_button.grid(row=1, column=1, padx=5)

total_label = tk.Label(root, text="0 Molds Total", font=("Arial", 20))
total_label.pack(pady=12)

visual_section = tk.LabelFrame(root, text="Placed Illustration", padx=8, pady=8)
visual_section.pack(padx=18, pady=(0, 10), fill="x")
visual_info_var = tk.StringVar(value="Placed: 0 / 0   Initial: 0   Capacity Left: 30")
visual_info_label = tk.Label(visual_section, textvariable=visual_info_var, font=("Arial", 11, "bold"))
visual_info_label.pack(anchor="center", pady=(0, 6))
tray_canvas = tk.Canvas(visual_section, width=360, height=128, bg="white", highlightthickness=1, highlightbackground="#aaaaaa")
tray_canvas.pack(anchor="center")
legend_frame = tk.Frame(visual_section)
legend_frame.pack(anchor="center", pady=(6, 0))
for _name, _color in [("Placed", "#88c97f"), ("Target", "#f0d76a"), ("Unused", "#d9d9d9"), ("Initial", "#7ea6ff"), ("Spacer", "#ffffff")]:
    _item = tk.Frame(legend_frame)
    _item.pack(side="left", padx=(0, 12))
    _box = tk.Canvas(_item, width=12, height=12, highlightthickness=1, highlightbackground="#666666", bg=_color)
    _box.pack(side="left", padx=(0, 4))
    tk.Label(_item, text=_name, font=("Arial", 9)).pack(side="left")

def update_visual_visibility():
    visual_info_label.pack(anchor="center", pady=(0, 6))
    if visual_tray_visible:
        tray_canvas.pack(anchor="center")
        legend_frame.pack(anchor="center", pady=(6, 0))
        toggle_visual_button.config(text="HIDE TRAY")
    else:
        tray_canvas.pack_forget()
        legend_frame.pack_forget()
        toggle_visual_button.config(text="SHOW TRAY")

def toggle_visual_tray():
    global visual_tray_visible
    visual_tray_visible = not visual_tray_visible
    update_visual_visibility()

toggle_visual_button = tk.Button(visual_section, text="HIDE TRAY", font=("Arial", 10, "bold"), command=toggle_visual_tray)
toggle_visual_button.pack(pady=(6, 0))

initial_var = tk.IntVar(value=0)
batch1_var = tk.IntVar(value=0)
batch2_var = tk.IntVar(value=0)

initial_entry_var = tk.StringVar(value="0")
batch1_entry_var = tk.StringVar(value="0")
batch2_entry_var = tk.StringVar(value="0")

numpad_window = None
active_entry = None
active_entry_var = None
numpad_display_var = None
numpad_old_value = ""
numpad_target_name = ""
visual_tray_visible = True

# NUMPAD
def close_numpad():
    global numpad_window, active_entry, active_entry_var, numpad_display_var, numpad_old_value, numpad_target_name
    if numpad_window is not None:
        try:
            numpad_window.destroy()
        except Exception:
            pass
    numpad_window = None
    active_entry = None
    active_entry_var = None
    numpad_display_var = None
    numpad_old_value = ""
    numpad_target_name = ""
visual_tray_visible = True


def numpad_press(value):
    if numpad_display_var is None:
        return
    current = numpad_display_var.get().strip()
    if current == "0":
        current = ""
    if len(current) >= 3:
        return
    numpad_display_var.set(current + str(value))


def numpad_clear():
    if numpad_display_var is not None:
        numpad_display_var.set("")


def numpad_backspace():
    if numpad_display_var is not None:
        current = numpad_display_var.get()
        numpad_display_var.set(current[:-1] if current else "")


def numpad_enter():
    global batch2_dirty

    if active_entry is None or active_entry_var is None or numpad_display_var is None:
        close_numpad()
        return

    raw = numpad_display_var.get().strip()
    try:
        entered_value = int(raw)
    except ValueError:
        entered_value = None

    if entered_value is None or entered_value <= 0:
        active_entry_var.set(numpad_old_value)
        close_numpad()
        return

    if active_entry is initial_entry:
        final_value = min(entered_value, MAX_TRAY)
        initial_entry_var.set(str(final_value))
        commit_initial_from_entry()
        update_controls()
        close_numpad()
        return

    if active_entry is batch1_entry:
        final_value = min(entered_value, get_effective_capacity())
        batch1_entry_var.set(str(final_value))
        commit_batch1_from_entry()

        if variables["MC1_Tray_Batches"] == 2:
            max_batch2 = get_effective_capacity() - batch1_var.get()
            if batch2_var.get() > max_batch2:
                batch2_var.set(max_batch2)
                batch2_entry_var.set(str(max_batch2))
                batch2_dirty = False

        update_controls()
        close_numpad()
        return

    if active_entry is batch2_entry:
        max_allowed = max(0, get_effective_capacity() - batch1_var.get())
        final_value = min(entered_value, max_allowed)

        if final_value <= 0:
            active_entry_var.set(numpad_old_value)
            close_numpad()
            return

        batch2_entry_var.set(str(final_value))
        commit_batch2_from_entry()
        update_controls()
        close_numpad()
        return

    close_numpad()


def open_numpad(entry_widget, entry_var, target_name):
    global numpad_window, active_entry, active_entry_var, numpad_display_var, numpad_old_value, numpad_target_name

    if str(entry_widget.cget("state")) == "disabled":
        return

    if numpad_window is not None:
        close_numpad()

    active_entry = entry_widget
    active_entry_var = entry_var
    numpad_old_value = entry_var.get()
    numpad_target_name = target_name
    numpad_display_var = tk.StringVar(value=entry_var.get())

    numpad_window = tk.Toplevel(root)
    numpad_window.title(f"Enter {target_name}")
    numpad_window.resizable(False, False)
    numpad_window.transient(root)
    numpad_window.grab_set()

    root.update_idletasks()
    win_w = 320
    win_h = 500
    x = root.winfo_rootx() + (root.winfo_width() // 2) - (win_w // 2)
    y = root.winfo_rooty() + (root.winfo_height() // 2) - (win_h // 2)
    numpad_window.geometry(f"{win_w}x{win_h}+{x}+{y}")

    main_frame = tk.Frame(numpad_window, padx=10, pady=10)
    main_frame.pack(fill="both", expand=True)

    tk.Label(main_frame, text=f"{target_name} Input", font=("Arial", 14, "bold")).grid(row=0, column=0, columnspan=3, pady=(0, 8))
    display = tk.Entry(main_frame, textvariable=numpad_display_var, justify="right", font=("Consolas", 24, "bold"), width=12)
    display.grid(row=1, column=0, columnspan=3, padx=4, pady=(0, 12), sticky="ew")

    buttons = [
        ("7", lambda: numpad_press("7")), ("8", lambda: numpad_press("8")), ("9", lambda: numpad_press("9")),
        ("4", lambda: numpad_press("4")), ("5", lambda: numpad_press("5")), ("6", lambda: numpad_press("6")),
        ("1", lambda: numpad_press("1")), ("2", lambda: numpad_press("2")), ("3", lambda: numpad_press("3")),
        ("C", numpad_clear), ("0", lambda: numpad_press("0")), ("⌫", numpad_backspace),
    ]

    row = 2
    col = 0
    for text, cmd in buttons:
        tk.Button(main_frame, text=text, width=8, height=2, font=("Arial", 16, "bold"), command=cmd).grid(row=row, column=col, padx=4, pady=4, sticky="nsew")
        col += 1
        if col > 2:
            col = 0
            row += 1

    tk.Button(main_frame, text="ENTER", height=2, font=("Arial", 16, "bold"), command=numpad_enter).grid(row=6, column=0, columnspan=2, padx=4, pady=(12, 4), sticky="nsew")
    tk.Button(main_frame, text="CANCEL", height=2, font=("Arial", 14), command=close_numpad).grid(row=6, column=2, padx=4, pady=(12, 4), sticky="nsew")

    for i in range(3):
        main_frame.grid_columnconfigure(i, weight=1)
    for i in range(2, 7):
        main_frame.grid_rowconfigure(i, weight=1)

    display.focus_set()
    numpad_window.bind("<Return>", lambda event: numpad_enter())
    numpad_window.protocol("WM_DELETE_WINDOW", close_numpad)


# UI helpers
def commit_initial_from_entry():
    effective_value = parse_and_clamp(initial_entry_var.get(), MAX_TRAY, initial_var.get())
    initial_var.set(effective_value)
    initial_entry_var.set(str(effective_value))

    effective_capacity = MAX_TRAY - initial_var.get()
    if batch1_var.get() > effective_capacity:
        batch1_var.set(effective_capacity)
        batch1_entry_var.set(str(batch1_var.get()))
    if batch2_var.get() > max(0, effective_capacity - batch1_var.get()):
        batch2_var.set(max(0, effective_capacity - batch1_var.get()))
        batch2_entry_var.set(str(batch2_var.get()))


def commit_batch1_from_entry():
    global batch1_dirty
    committed = parse_and_clamp(batch1_entry_var.get(), get_effective_capacity(), batch1_var.get())
    batch1_var.set(committed)
    batch1_entry_var.set(str(committed))
    batch1_dirty = False


def commit_batch2_from_entry():
    global batch2_dirty
    max_allowed = get_effective_capacity() - batch1_var.get()
    if max_allowed < 0:
        max_allowed = 0
    committed = parse_and_clamp(batch2_entry_var.get(), max_allowed, batch2_var.get())
    batch2_var.set(committed)
    batch2_entry_var.set(str(committed))
    batch2_dirty = False


def update_locked_state():
    global lock_in
    variables["Batch1_Locked"] = batch1_locked
    variables["Batch2_Locked"] = batch2_locked

    if not tray_confirmed:
        lock_in = False
        variables["Total_Locked"] = False
        status_var.set("🔴 UNLOCKED - CONFIRM TRAY")
        return

    total_locked = batch1_locked if variables["MC1_Tray_Batches"] == 1 else (batch1_locked and batch2_locked)
    lock_in = total_locked
    variables["Total_Locked"] = total_locked

    if total_locked:
        status_var.set("🟡 LOCKED - WAITING ROBOT")
    else:
        status_var.set("🟢 READY - SELECT / LOCK BATCHES")


def update_big_displays():
    if batch1_locked:
        batch1_big.config(text=f"{batch1_var.get()}")
        batch1_entry.grid_remove()
        batch1_big.grid(row=3, column=1, padx=4, pady=4)
        batch1_unit_label.config(text="Molds")
    else:
        batch1_big.grid_remove()
        batch1_entry.grid(row=3, column=1, padx=4, pady=4)
        batch1_unit_label.config(text="")

    if variables["MC1_Tray_Batches"] == 2 and batch2_locked:
        batch2_big.config(text=f"{batch2_var.get()}")
        batch2_entry.grid_remove()
        batch2_big.grid(row=1, column=1, padx=4, pady=4)
        batch2_unit_label.config(text="Molds")
    else:
        batch2_big.grid_remove()
        batch2_entry.grid(row=1, column=1, padx=4, pady=4)
        batch2_unit_label.config(text="")


def update_entry_states():
    if not tray_confirmed:
        initial_entry.config(state="disabled")
        batch1_entry.config(state="disabled")
        batch2_entry.config(state="disabled")
        return
    initial_entry.config(state="disabled" if (batch1_locked or batch2_locked) else "normal")
    batch1_entry.config(state="disabled" if batch1_locked else "normal")
    if variables["MC1_Tray_Batches"] == 2 and not batch2_locked:
        batch2_entry.config(state="normal")
    else:
        batch2_entry.config(state="disabled")


def update_template_buttons():
    if not tray_confirmed:
        btn_minus_initial.config(state="disabled")
        btn_plus_initial.config(state="disabled")
        btn15_1.config(state="disabled")
        btn30_1.config(state="disabled")
        btn15_2.config(state="disabled")
        btn30_2.config(state="disabled")
        return

    btn_minus_initial.config(state="normal" if (tray_confirmed and initial_var.get() > 0 and not batch1_locked and not batch2_locked) else "disabled")
    btn_plus_initial.config(state="normal" if (tray_confirmed and initial_var.get() < MAX_TRAY and not batch1_locked and not batch2_locked) else "disabled")

    if batch1_locked:
        btn15_1.config(state="disabled")
        btn30_1.config(state="disabled")
    else:
        btn15_1.config(state="normal" if get_effective_capacity() >= 15 else "disabled")
        btn30_1.config(state="normal" if get_effective_capacity() >= 30 else "disabled")

    if variables["MC1_Tray_Batches"] == 1 or batch2_locked:
        btn15_2.config(state="disabled")
        btn30_2.config(state="disabled")
    else:
        rem2 = get_effective_capacity() - batch1_var.get()
        btn15_2.config(state="normal" if rem2 >= 15 else "disabled")
        btn30_2.config(state="normal" if rem2 >= 30 else "disabled")


def update_plus_minus_buttons():
    if not tray_confirmed:
        btn_minus1.config(state="disabled")
        btn_plus1.config(state="disabled")
        btn_minus2.config(state="disabled")
        btn_plus2.config(state="disabled")
        return

    btn_minus1.config(state="normal" if batch1_var.get() > 0 else "disabled")
    btn_plus1.config(state="disabled" if batch1_locked else ("normal" if batch1_var.get() < get_effective_capacity() else "disabled"))

    if variables["MC1_Tray_Batches"] == 1:
        btn_minus2.config(state="disabled")
        btn_plus2.config(state="disabled")
    else:
        btn_minus2.config(state="normal" if batch2_var.get() > 0 else "disabled")
        if batch2_locked:
            btn_plus2.config(state="disabled")
        else:
            btn_plus2.config(state="normal" if batch2_var.get() < (get_effective_capacity() - batch1_var.get()) else "disabled")


def update_lock_buttons():
    if not tray_confirmed:
        batch1_lock_button.config(text="LOCK BATCH 1", state="disabled")
        batch2_lock_button.config(text="LOCK BATCH 2", state="disabled")
        return

    batch1_lock_button.config(text="BATCH 1 LOCKED" if batch1_locked else "LOCK BATCH 1", state="disabled" if batch1_locked else "normal")

    if variables["MC1_Tray_Batches"] == 1:
        batch2_lock_button.config(text="LOCK BATCH 2", state="disabled")
    else:
        if not batch1_locked:
            batch2_lock_button.config(text="LOCK B1 FIRST", state="disabled")
        elif batch2_locked:
            batch2_lock_button.config(text="BATCH 2 LOCKED", state="disabled")
        else:
            batch2_lock_button.config(text="LOCK BATCH 2", state="normal")


def update_controls(write_file=True):
    sync_count_variables()
    update_total()
    update_tray_visual()
    update_entry_states()
    update_template_buttons()
    update_plus_minus_buttons()
    update_lock_buttons()
    update_big_displays()
    update_locked_state()
    if write_file and not applying_external_state:
        write_status()


def reset_for_new_tray_choice(write_file=True):
    global tray_confirmed, batch1_locked, batch2_locked, batch1_dirty, batch2_dirty, lock_in
    tray_confirmed = False
    batch1_locked = False
    batch2_locked = False
    batch1_dirty = False
    batch2_dirty = False
    lock_in = False

    initial_var.set(0)
    batch1_var.set(0)
    batch2_var.set(0)
    initial_entry_var.set("0")
    batch1_entry_var.set("0")
    batch2_entry_var.set("0")

    variables["MC1_Batch1_Count"] = 0
    variables["MC1_Batch2_Count"] = 0
    variables["MC1_Initial_Count"] = 0
    variables["MC1_Pallet_Count"] = 0
    variables["MC1_Current_Count"] = 0
    variables["picked_L"] = 0
    variables["Done_Left"] = 0
    variables["Batch1_Locked"] = False
    variables["Batch2_Locked"] = False
    variables["Total_Locked"] = False

    update_controls(write_file=write_file)


# BATCH 1 UI
batch1_section = tk.LabelFrame(root, text="Batch 1 Mold Count", padx=10, pady=10)
batch1_section.pack(padx=18, pady=10, fill="x")
frame1 = tk.Frame(batch1_section)
frame1.pack()
frame1.grid_columnconfigure(0, weight=1)
frame1.grid_columnconfigure(1, weight=1)
frame1.grid_columnconfigure(2, weight=1)

def plus_initial():
    if not tray_confirmed or batch1_locked or batch2_locked:
        return
    if initial_var.get() >= MAX_TRAY:
        return
    initial_var.set(initial_var.get() + 1)
    initial_entry_var.set(str(initial_var.get()))
    commit_initial_from_entry()
    update_controls()

def minus_initial():
    if not tray_confirmed or batch1_locked or batch2_locked:
        return
    initial_var.set(max(0, initial_var.get() - 1))
    initial_entry_var.set(str(initial_var.get()))
    commit_initial_from_entry()
    update_controls()

def plus_batch1():
    global batch1_dirty
    if not tray_confirmed or batch1_locked:
        return
    new_value = batch1_var.get() + 1
    if new_value > get_effective_capacity():
        return
    batch1_var.set(new_value)
    batch1_entry_var.set(str(new_value))
    batch1_dirty = False
    update_controls()

def minus_batch1():
    global batch1_dirty, batch2_dirty
    if not tray_confirmed:
        return
    new_value = max(0, batch1_var.get() - 1)
    batch1_var.set(new_value)
    batch1_entry_var.set(str(new_value))
    batch1_dirty = False
    if variables["MC1_Tray_Batches"] == 2 and batch2_var.get() > (get_effective_capacity() - batch1_var.get()):
        batch2_var.set(get_effective_capacity() - batch1_var.get())
        batch2_entry_var.set(str(batch2_var.get()))
        batch2_dirty = False
    update_controls()

def set_batch1(value):
    global batch1_dirty, batch2_dirty
    if not tray_confirmed or batch1_locked:
        return
    if value > get_effective_capacity():
        return
    batch1_var.set(value)
    batch1_entry_var.set(str(value))
    batch1_dirty = False
    if variables["MC1_Tray_Batches"] == 2 and batch2_var.get() > (get_effective_capacity() - batch1_var.get()):
        batch2_var.set(get_effective_capacity() - batch1_var.get())
        batch2_entry_var.set(str(batch2_var.get()))
        batch2_dirty = False
    update_controls()

tk.Label(frame1, text="Initial", font=("Arial", 10, "bold")).grid(row=0, column=1, pady=(2, 2))

# INITIAL
btn_minus_initial = tk.Button(frame1, text="-", width=8, font=("Arial", 14, "bold"), command=minus_initial)
btn_minus_initial.grid(row=1, column=0, padx=6, pady=4)

initial_entry = tk.Entry(frame1, textvariable=initial_entry_var, width=10, justify="center", state="disabled", font=("Arial", 14, "bold"))
initial_entry.grid(row=1, column=1, padx=6, pady=4)

btn_plus_initial = tk.Button(frame1, text="+", width=8, font=("Arial", 14, "bold"), command=plus_initial)
btn_plus_initial.grid(row=1, column=2, padx=6, pady=4)

# COUNT PRESET
btn15_1 = tk.Button(frame1, text="15", width=8, font=("Arial", 14, "bold"), command=lambda: set_batch1(15))
btn15_1.grid(row=2, column=0, padx=6, pady=4)

tk.Label(frame1, text="Count", font=("Arial", 10, "bold")).grid(row=2, column=1)

btn30_1 = tk.Button(frame1, text="30", width=8, font=("Arial", 14, "bold"), command=lambda: set_batch1(30))
btn30_1.grid(row=2, column=2, padx=6, pady=4)

# COUNT INPUT
btn_minus1 = tk.Button(frame1, text="-", width=8, font=("Arial", 14, "bold"), command=minus_batch1)
btn_minus1.grid(row=3, column=0, padx=6, pady=4)

batch1_entry = tk.Entry(frame1, textvariable=batch1_entry_var, width=10, justify="center", font=("Arial", 14, "bold"))
batch1_entry.grid(row=3, column=1, padx=6, pady=4)

btn_plus1 = tk.Button(frame1, text="+", width=8, font=("Arial", 14, "bold"), command=plus_batch1)
btn_plus1.grid(row=3, column=2, padx=6, pady=4)

batch1_big = tk.Label(frame1, font=("Arial", 28, "bold"), width=6, anchor="center")
batch1_big.grid(row=3, column=1)
batch1_big.grid_remove()

batch1_unit_label = tk.Label(frame1, text="", font=("Arial", 12))
batch1_unit_label.grid(row=4, column=1)
batch1_lock_button = tk.Button(batch1_section, text="LOCK BATCH 1", width=18)
batch1_lock_button.pack(pady=(8, 0))

# BATCH 2 UI
batch2_section = tk.LabelFrame(root, text="Batch 2 Mold Count", padx=10, pady=10)
batch2_section.pack(padx=18, pady=10, fill="x")
frame2 = tk.Frame(batch2_section)
frame2.pack()
frame2.grid_columnconfigure(0, weight=1)
frame2.grid_columnconfigure(1, weight=1)
frame2.grid_columnconfigure(2, weight=1)

def plus_batch2():
    global batch2_dirty
    if not tray_confirmed or batch2_locked or variables["MC1_Tray_Batches"] == 1:
        return
    new_value = batch2_var.get() + 1
    max_allowed = get_effective_capacity() - batch1_var.get()
    if new_value > max_allowed:
        return
    batch2_var.set(new_value)
    batch2_entry_var.set(str(new_value))
    batch2_dirty = False
    update_controls()

def minus_batch2():
    global batch2_dirty
    if not tray_confirmed or variables["MC1_Tray_Batches"] == 1:
        return
    new_value = max(0, batch2_var.get() - 1)
    batch2_var.set(new_value)
    batch2_entry_var.set(str(new_value))
    batch2_dirty = False
    update_controls()

def set_batch2(value):
    global batch2_dirty
    if not tray_confirmed or batch2_locked or variables["MC1_Tray_Batches"] == 1:
        return
    max_allowed = get_effective_capacity() - batch1_var.get()
    if value > max_allowed:
        return
    batch2_var.set(value)
    batch2_entry_var.set(str(value))
    batch2_dirty = False
    update_controls()

btn15_2 = tk.Button(frame2, text="15", width=8, font=("Arial", 14, "bold"), command=lambda: set_batch2(15))
btn15_2.grid(row=0, column=0, padx=6, pady=4)
btn30_2 = tk.Button(frame2, text="30", width=8, font=("Arial", 14, "bold"), command=lambda: set_batch2(30))
btn30_2.grid(row=0, column=2, padx=6, pady=4)
btn_minus2 = tk.Button(frame2, text="-", width=8, font=("Arial", 14, "bold"), command=minus_batch2)
btn_minus2.grid(row=1, column=0, padx=6, pady=4)
batch2_entry = tk.Entry(frame2, textvariable=batch2_entry_var, width=10, justify="center", font=("Arial", 14, "bold"))
batch2_entry.grid(row=1, column=1, padx=6, pady=4)
btn_plus2 = tk.Button(frame2, text="+", width=8, font=("Arial", 14, "bold"), command=plus_batch2)
btn_plus2.grid(row=1, column=2, padx=6, pady=4)
batch2_big = tk.Label(frame2, font=("Arial", 28, "bold"), width=6, anchor="center")
batch2_big.grid(row=1, column=1, padx=6, pady=4)
batch2_big.grid_remove()
batch2_unit_label = tk.Label(frame2, text="", font=("Arial", 12))
batch2_unit_label.grid(row=2, column=1, pady=(0, 6))
batch2_lock_button = tk.Button(batch2_section, text="LOCK BATCH 2", width=18)
batch2_lock_button.pack(pady=(8, 0))

def close_udp_window():
    global udp_window, udp_log_text, udp_start_button, udp_stop_button, tcp_log_text, tcp_start_button, tcp_stop_button
    try:
        if udp_window is not None and udp_window.winfo_exists():
            udp_window.destroy()
    except Exception:
        pass
    udp_window = None
    udp_log_text = None
    udp_start_button = None
    udp_stop_button = None
    tcp_log_text = None
    tcp_start_button = None
    tcp_stop_button = None


def open_udp_window():
    global udp_window, udp_log_text, udp_start_button, udp_stop_button, tcp_log_text, tcp_start_button, tcp_stop_button
    if udp_window is not None:
        try:
            if udp_window.winfo_exists():
                udp_window.lift()
                udp_window.focus_force()
                refresh_udp_log_widget()
                refresh_tcp_log_widget()
                update_udp_buttons()
                update_tcp_buttons()
                update_tcp_client_status()
                return
        except Exception:
            udp_window = None

    udp_window = tk.Toplevel(root)
    udp_window.title("Communication Interface")
    udp_window.geometry("860x740")
    udp_window.transient(root)

    root.update_idletasks()
    x = root.winfo_rootx() + 40
    y = root.winfo_rooty() + 40
    udp_window.geometry(f"860x740+{x}+{y}")

    outer = tk.Frame(udp_window, padx=10, pady=10)
    outer.pack(fill="both", expand=True)

    tcp_section = tk.LabelFrame(outer, text="TCP Server for UR (Recommended)", padx=8, pady=8)
    tcp_section.pack(fill="x", pady=(0, 10))
    tk.Label(tcp_section, textvariable=tcp_status_var, font=("Arial", 12, "bold")).pack(anchor="w", pady=(0, 4))
    tk.Label(tcp_section, textvariable=tcp_client_var, font=("Arial", 10)).pack(anchor="w", pady=(0, 8))

    tcp_cfg_frame = tk.Frame(tcp_section)
    tcp_cfg_frame.pack(fill="x", pady=(0, 8))
    tk.Label(tcp_cfg_frame, text="Local IP").grid(row=0, column=0, sticky="w", padx=4, pady=2)
    tk.Entry(tcp_cfg_frame, textvariable=tcp_local_ip_var, width=16).grid(row=0, column=1, padx=4, pady=2)
    tk.Label(tcp_cfg_frame, text="Local Port").grid(row=0, column=2, sticky="w", padx=4, pady=2)
    tk.Entry(tcp_cfg_frame, textvariable=tcp_local_port_var, width=10).grid(row=0, column=3, padx=4, pady=2)

    tcp_btn_frame = tk.Frame(tcp_section)
    tcp_btn_frame.pack(fill="x", pady=(0, 8))
    tcp_start_button = tk.Button(tcp_btn_frame, text="START TCP", width=14, command=start_tcp_server)
    tcp_start_button.pack(side="left", padx=4)
    tcp_stop_button = tk.Button(tcp_btn_frame, text="STOP TCP", width=14, command=stop_tcp_server)
    tcp_stop_button.pack(side="left", padx=4)
    tk.Button(tcp_btn_frame, text="SAVE TCP SETTINGS", width=18, command=save_tcp_settings).pack(side="left", padx=4)

    tk.Label(tcp_section, text="UR examples: GET Total_Locked, GET MC1_Batch1_Count, SET picked_L 5, SET Done_Left 1, STATUS, PING", anchor="w").pack(fill="x", padx=4, pady=(0, 6))
    tcp_log_text = tk.Text(tcp_section, height=10, state="disabled")
    tcp_log_text.pack(fill="x", expand=False, padx=4, pady=4)

    udp_section = tk.LabelFrame(outer, text="UDP Tools / Monitor", padx=8, pady=8)
    udp_section.pack(fill="both", expand=True)
    tk.Label(udp_section, textvariable=udp_status_var, font=("Arial", 12, "bold")).pack(anchor="w", pady=(0, 8))

    udp_cfg_frame = tk.Frame(udp_section)
    udp_cfg_frame.pack(fill="x", pady=(0, 8))
    tk.Label(udp_cfg_frame, text="Local IP").grid(row=0, column=0, sticky="w", padx=4, pady=2)
    tk.Entry(udp_cfg_frame, textvariable=udp_local_ip_var, width=16).grid(row=0, column=1, padx=4, pady=2)
    tk.Label(udp_cfg_frame, text="Local Port").grid(row=0, column=2, sticky="w", padx=4, pady=2)
    tk.Entry(udp_cfg_frame, textvariable=udp_local_port_var, width=10).grid(row=0, column=3, padx=4, pady=2)
    tk.Label(udp_cfg_frame, text="Remote IP").grid(row=1, column=0, sticky="w", padx=4, pady=2)
    tk.Entry(udp_cfg_frame, textvariable=udp_remote_ip_var, width=16).grid(row=1, column=1, padx=4, pady=2)
    tk.Label(udp_cfg_frame, text="Remote Port").grid(row=1, column=2, sticky="w", padx=4, pady=2)
    tk.Entry(udp_cfg_frame, textvariable=udp_remote_port_var, width=10).grid(row=1, column=3, padx=4, pady=2)

    udp_btn_frame = tk.Frame(udp_section)
    udp_btn_frame.pack(fill="x", pady=(4, 8))
    udp_start_button = tk.Button(udp_btn_frame, text="START UDP", width=14, command=start_udp_server)
    udp_start_button.pack(side="left", padx=4)
    udp_stop_button = tk.Button(udp_btn_frame, text="STOP UDP", width=14, command=stop_udp_server)
    udp_stop_button.pack(side="left", padx=4)
    tk.Button(udp_btn_frame, text="SAVE UDP SETTINGS", width=16, command=save_udp_settings).pack(side="left", padx=4)
    tk.Button(udp_btn_frame, text="SEND STATUS", width=14, command=send_current_status_to_remote).pack(side="left", padx=4)

    udp_send_frame = tk.Frame(udp_section)
    udp_send_frame.pack(fill="x", pady=(0, 8))
    tk.Entry(udp_send_frame, textvariable=udp_send_var).pack(side="left", padx=4, fill="x", expand=True)
    tk.Button(udp_send_frame, text="SEND", width=12, command=send_udp_message).pack(side="left", padx=4)

    tk.Label(udp_section, text="Supported inbound UDP commands: PING, STATUS, GET <name>, SET <name> <value>, DONE, UNLOCK", anchor="w").pack(fill="x", padx=4, pady=(0, 6))
    udp_log_text = tk.Text(udp_section, height=12, state="disabled")
    udp_log_text.pack(fill="both", expand=True, padx=4, pady=4)

    udp_window.protocol("WM_DELETE_WINDOW", close_udp_window)

    refresh_tcp_log_widget()
    refresh_udp_log_widget()
    update_tcp_buttons()
    update_udp_buttons()
    update_tcp_client_status()


def batch1_key_typed(event=None):
    global batch1_dirty
    if tray_confirmed and not batch1_locked:
        batch1_dirty = True


def batch2_key_typed(event=None):
    global batch2_dirty
    if tray_confirmed and not batch2_locked and variables["MC1_Tray_Batches"] == 2:
        batch2_dirty = True


def commit_batch1_entry(event=None):
    global batch1_dirty, batch2_dirty
    if not tray_confirmed:
        return
    if batch1_locked:
        batch1_entry_var.set(str(batch1_var.get()))
        batch1_dirty = False
        update_controls()
        return
    commit_batch1_from_entry()
    if variables["MC1_Tray_Batches"] == 2 and batch2_var.get() > (get_effective_capacity() - batch1_var.get()):
        batch2_var.set(get_effective_capacity() - batch1_var.get())
        batch2_entry_var.set(str(batch2_var.get()))
        batch2_dirty = False
    update_controls()


def commit_batch2_entry(event=None):
    global batch2_dirty
    if not tray_confirmed or variables["MC1_Tray_Batches"] == 1:
        return
    if batch2_locked:
        batch2_entry_var.set(str(batch2_var.get()))
        batch2_dirty = False
        update_controls()
        return
    commit_batch2_from_entry()
    update_controls()


def tray_batch_changed(event=None):
    if lock_in:
        return
    reset_for_new_tray_choice()
    confirm_tray_button.config(state="normal")
    batch_menu.config(state="readonly")


def confirm_tray_choice():
    global tray_confirmed, batch1_dirty, batch2_dirty
    if lock_in:
        return
    tray_confirmed = True
    batch1_dirty = False
    batch2_dirty = False
    variables["MC1_Tray_Batches"] = batch_choice.get()
    commit_initial_from_entry()
    if variables["MC1_Tray_Batches"] == 1:
        batch2_var.set(0)
        batch2_entry_var.set("0")
    update_controls()
    confirm_tray_button.config(state="disabled")
    refresh_status_file()


def lock_batch1():
    global batch1_locked, batch2_dirty
    if not tray_confirmed or batch1_locked:
        return
    commit_batch1_from_entry()
    if variables["MC1_Tray_Batches"] == 2:
        max_batch2 = MAX_TRAY - batch1_var.get()
        if batch2_var.get() > max_batch2:
            batch2_var.set(max_batch2)
            batch2_entry_var.set(str(max_batch2))
            batch2_dirty = False
    batch1_locked = True
    update_controls()
    refresh_status_file()


def lock_batch2():
    global batch2_locked
    if not tray_confirmed or variables["MC1_Tray_Batches"] == 1 or not batch1_locked or batch2_locked:
        return
    commit_batch2_from_entry()
    batch2_locked = True
    update_controls()
    refresh_status_file()


def unlock_cycle(external_trigger=False):
    global lock_in, tray_confirmed, batch1_locked, batch2_locked, batch1_dirty, batch2_dirty, applying_external_state

    prev_external = applying_external_state
    if external_trigger:
        applying_external_state = True

    try:
        close_numpad()
        lock_in = False
        tray_confirmed = False
        batch1_locked = False
        batch2_locked = False
        batch1_dirty = False
        batch2_dirty = False

        variables["Done_Left"] = 0
        variables["MC1_Current_Count"] = 0
        variables["MC1_Pallet_Count"] = 0
        variables["picked_L"] = 0
        variables["Batch1_Locked"] = False
        variables["Batch2_Locked"] = False
        variables["Total_Locked"] = False

        initial_var.set(0)
        batch1_var.set(0)
        batch2_var.set(0)
        initial_entry_var.set("0")
        batch1_entry_var.set("0")
        batch2_entry_var.set("0")

        variables["MC1_Batch1_Count"] = 0
        variables["MC1_Batch2_Count"] = 0
        variables["MC1_Initial_Count"] = 0

        batch1_big.grid_remove()
        batch2_big.grid_remove()
        batch1_entry.grid(row=1, column=1, padx=6, pady=4)
        batch2_entry.grid(row=1, column=1, padx=6, pady=4)

        batch_menu.config(state="readonly")
        confirm_tray_button.config(state="normal")

        update_controls(write_file=False)
        status_var.set("🟢 DONE - READY")
        write_status()
    finally:
        applying_external_state = prev_external if external_trigger else False


def simulate_done():
    set_variable_value("Done_Left", 1)


sim_frame = tk.Frame(root)
sim_frame.pack(pady=12)
tk.Button(sim_frame, text="SIMULATE Done_Left (Robot)", command=simulate_done, width=28).pack(side="left", padx=4)
tk.Button(sim_frame, text="OPEN COMM WINDOW", command=open_udp_window, width=18).pack(side="left", padx=4)

batch_menu.bind("<<ComboboxSelected>>", tray_batch_changed)
confirm_tray_button.config(command=confirm_tray_choice)
batch1_lock_button.config(command=lock_batch1)
batch2_lock_button.config(command=lock_batch2)

initial_entry.bind("<Return>", lambda event: (commit_initial_from_entry(), update_controls()))
initial_entry.bind("<Button-1>", lambda event: open_numpad(initial_entry, initial_entry_var, "Initial"))

batch1_entry.bind("<KeyRelease>", batch1_key_typed)
batch1_entry.bind("<Return>", commit_batch1_entry)
batch1_entry.bind("<Button-1>", lambda event: open_numpad(batch1_entry, batch1_entry_var, "Batch 1"))

batch2_entry.bind("<KeyRelease>", batch2_key_typed)
batch2_entry.bind("<Return>", commit_batch2_entry)
batch2_entry.bind("<Button-1>", lambda event: open_numpad(batch2_entry, batch2_entry_var, "Batch 2"))

load_udp_settings()
load_tcp_settings()

# Force default communication settings every launch
udp_local_ip_var.set(DEFAULT_UDP_IP)
udp_local_port_var.set(str(DEFAULT_UDP_PORT))
udp_remote_ip_var.set("127.0.0.1")
udp_remote_port_var.set(str(DEFAULT_UDP_PORT))
tcp_local_ip_var.set(DEFAULT_TCP_IP)
tcp_local_port_var.set(str(DEFAULT_TCP_PORT))

# Force fresh startup every launch
reset_for_new_tray_choice(write_file=False)
variables["MC1_Pallet_Count"] = 0
variables["MC1_Current_Count"] = 0
variables["MC1_Initial_Count"] = 0
variables["Done_Left"] = 0
variables["Batch1_Locked"] = False
variables["Batch2_Locked"] = False
variables["Total_Locked"] = False
write_status()

update_udp_buttons()
update_tcp_buttons()
update_tcp_client_status()
append_udp_log("[INFO] UDP interface ready")
append_tcp_log("[INFO] TCP interface ready")
append_tcp_log("[INFO] Fresh startup reset applied")
visual_tray_visible = True
update_visual_visibility()

root.after(150, process_event_queue)
root.after(500, watch_status_file)

root.mainloop()
