# Laser_Rev13.py
#
# Rev13 = laser_Rev11_v4 (v4.2) เปลี่ยนชื่อตามลำดับเวอร์ชันหลัก
# ประวัติการแก้ (roof/laser safety + ลบ Pause/Resume) อยู่ใน git และ changelog ด้านล่าง
# เวอร์ชันเก่าทั้งหมดย้ายไปที่ archive/
#
# ===== v4.2 (2026-07-22) — ลบกลไก Pause/Resume ทั้งหมด =====
#  18. ลบปุ่ม Pause/Resume + เมธอด pause_program / resume_program /
#      _rearm_prefire_after_resume / _is_program_paused และ key "paused"
#      ใน program dict รวมถึง loop รอ paused ใน manager runner
#      เหตุผล: Start Program / Stop Program ครอบคลุมการใช้งานแทนได้ และฝนตก
#      เปลี่ยนเป็น STOP แล้ว (v4.1) จึงไม่มีสถานะ paused เกิดขึ้นอีก
#      postrest guard เปลี่ยนจาก _is_program_paused เป็น _is_program_active
#
# ===== v4.1 (2026-07-22) — แก้จากการใช้งานจริง (ฝนตก) =====
#  15. _on_rain_started() → เปลี่ยนจาก "pause" เป็น "STOP" โปรแกรม
#      เหตุ: pause ไม่ได้หยุด FireRestScheduler รอบปัจจุบัน (มันเช็คแค่ stop_event
#      ไม่เช็ค paused) มันจึงยิง on_fire ต่อ → _guard_fire_by_roof เจอหลังคาปิด
#      (เพราะฝน) → เด้ง popup "Roof Closed / Laser firing is blocked" ซ้ำๆ
#      การ STOP จะ set oneshot_stop ทำให้ scheduler หยุดจริง
#      ** ผู้ใช้ต้องกด Start เองอีกครั้งหลังฝนหยุด (ไม่ resume อัตโนมัติ) **
#  16. _guard_fire_by_roof() → ระงับ popup block laser เมื่อ is_raining_now()
#      (หลังคาปิดเพราะฝนเป็นเรื่องปกติ + โปรแกรมกำลังถูกสั่งหยุดอยู่แล้ว)
#  17. _show_rain_popup() → ปรับข้อความ PAUSED → STOPPED
#
# ===== v4 (2026-07-20) — แก้บั๊กที่พบจากการตรวจสอบ v3 =====
#
#   8. remove_program()        → เพิ่ม _reindex_after_remove(): remap state ที่ผูกกับ index
#                                (_prefire_timers, _postrest_timers, _delayed_close_after_ids,
#                                 active_program_idx, tele_owner_idx)
#                                เดิม del programs[idx] ทำให้ index เลื่อนแต่ state ไม่ตาม
#                                → timer ไปทำงานให้โปรแกรมผิดตัว / CSV owner ผิด
#   9. roof_close()            → $STANDBY เดิมเป็น async (fire-and-forget) ไม่การันตีว่า
#                                เลเซอร์ดับก่อนหลังคาเคลื่อน ตอนนี้ใช้ _send_standby_sync()
#                                รอผลจริงใน background thread แล้วค่อยสั่งปิด (UI ไม่ค้าง)
#  10. _is_roof_auto_close_enabled() → รวม 2 flag ที่เคยขัดกัน
#                                (roof_auto_sched_var / roof_auto_ctrl_var)
#                                ฝั่ง "ปิด" เป็น permissive (OR) กันกรณีเปิดหลังคาได้แต่ไม่มีใครปิด
#                                ฝั่ง "เปิด" (prefire) ยังใช้ roof_auto_sched_var อย่างเดียวตามเดิม
#  11. _delayed_close_after_ids → เปลี่ยนจาก handle เดี่ยวเป็น dict ต่อโปรแกรม
#                                เดิมโปรแกรม A หยุดแล้วไปยกเลิก delayed close ของโปรแกรม B
#  12. _monitor_roof_during_fire → เพิ่ม grace period สำหรับสถานะ N/A ขณะยิง
#                                ถ้าอ่านสถานะหลังคาไม่ได้ต่อเนื่องเกิน roof_na_grace_sec (ค่าเริ่มต้น 10s)
#                                จะสั่ง STANDBY (fail-safe) — ตั้ง self.roof_na_grace_sec = 0 เพื่อปิด
#  13. _rearm_prefire_after_resume() → ใช้ compute_next_occurrence() แทน date.today()
#                                เดิมคำนวณผิดสำหรับ mode once (ต้องใช้ once_date) และช่วงข้ามเที่ยงคืน
#  14. postrest guard           → บล็อกเฉพาะตอน paused (ไม่ใช่ทุกกรณีที่ไม่ active)
#                                กันไม่ให้หลังคาค้างเปิดเมื่อโปรแกรมจบตามปกติ
#
# ===== v3 (2026-07-20) — แก้บั๊กความปลอดภัยเรื่องหลังคา/เลเซอร์ =====
#
# อาการที่พบ:
#   A) ฝนตกระหว่างรอรอบถัดไป → โปรแกรม pause แต่ timer หลังคาที่ค้างอยู่ไม่ถูกยกเลิก
#      หลังฝนหยุด ผู้ใช้เปิดหลังคาเอง+ยิง manual → timer เก่าสั่งปิดหลังคา แต่เลเซอร์ไม่ตัด
#   B) โปรแกรมถูก Stop แล้ว แต่ prefire ยังเปิดหลังคาเองภายหลัง (orphan timer)
#
# สิ่งที่แก้:
#   1. _on_rain_started()      → ยกเลิก prefire/postrest timer ของโปรแกรมที่ถูก pause
#   2. roof_close()            → เพิ่ม interlock: ถ้า is_firing ให้สั่ง $STANDBY ก่อนปิดเสมอ
#                                (ครอบคลุมทุกเส้นทาง: auto postrest, delayed close, ปุ่ม Close, rain)
#   3. _schedule_roof_close_if_open() → เก็บ after() handle ให้ยกเลิกได้
#   4. resume_program()        → re-arm prefire หลัง resume (ชดเชยข้อ 1)
#   5. stop_program()          → แก้ลำดับ: สั่งหยุด thread + join ก่อน แล้วค่อยยกเลิก timer
#                                (เดิมยกเลิกก่อน ทำให้ on_rest ตั้ง timer ใหม่หลังยกเลิก)
#   6. _is_program_active()    → ใหม่: prefire/postrest ตรวจสถานะซ้ำตอน timer ทำงานจริง
#                                ถ้าโปรแกรมหยุด/pause แล้ว จะไม่แตะหลังคา
#   7. _schedule_prefire_api() → ไม่ตั้ง timer ถ้าเวลายิงผ่านไปแล้ว
#                                (เดิม delay=max(0,lead) ทำให้เปิดหลังคาทันที)
#
# เทสต์: test_roof_safety_v4.py  (pytest test_roof_safety_v3.py -v)
#
# หมายเหตุ: _monitor_roof_during_fire ยังคงเช็คเฉพาะ state == "OFF" ตามเดิม
#           ถ้า limit API ล่มจน cache หมดอายุจะคืน "N/A" ซึ่งไม่ตัดเลเซอร์
#
from __future__ import annotations
import socket, threading, queue, time, csv, os, sys, re, json, calendar
import ctypes
from ctypes import wintypes
try:
    import msvcrt               # Windows-only (ใช้กับ data logger ล็อกไฟล์)
except Exception:
    msvcrt = None
from datetime import datetime, timedelta, timezone, date
try:
    from zoneinfo import ZoneInfo, ZoneInfoNotFoundError
    try:
        TZ = ZoneInfo("Asia/Bangkok")
    except ZoneInfoNotFoundError:
        TZ = timezone(timedelta(hours=7))
except Exception:
    TZ = timezone(timedelta(hours=7))

from api_clients import SlidingRoofClient, LimitStatusClient, RoofResult
from tutorial_overlay import TutorialOverlay
import tkinter as tk
from tkinter import ttk, messagebox, filedialog

from matplotlib.backends.backend_tkagg import FigureCanvasTkAgg
from matplotlib.figure import Figure

try:
    from version import __version__ as APP_VERSION
except Exception:
    APP_VERSION = "0.0.0"
try:
    import updater as _updater
except Exception:
    _updater = None


# ---------------- Paths ----------------
# LOG_DIR = "logs"
# LOG_DIR = r"C:\Users\LiDAR\OneDrive - NARIT (1)\LiDAR\LiDAR-data\Laser-logs"
LOG_DIR = r"logs/data"

# เก็บ settings ในโฟลเดอร์ข้อมูลผู้ใช้ (%LOCALAPPDATA%\LaserControl) — อยู่นอกโฟลเดอร์
# ติดตั้ง จึง "คงอยู่" แม้ auto-update จะ copy ทับโฟลเดอร์ติดตั้ง (กันค่าที่ตั้งไว้หาย/โดนทับ)
_APP_DATA_DIR = os.path.join(
    os.environ.get("LOCALAPPDATA") or os.path.expanduser("~"), "LaserControl")
SETTINGS_DIR = os.path.join(_APP_DATA_DIR, "setting")
os.makedirs(LOG_DIR, exist_ok=True)
os.makedirs(SETTINGS_DIR, exist_ok=True)
CONFIG_FILE = os.path.join(SETTINGS_DIR, "laser_scheduler_settings.json")

# ย้าย config เดิมจากโฟลเดอร์ติดตั้ง (เวอร์ชันก่อนหน้าที่เก็บไว้ใน .\setting) มาที่ใหม่
# ครั้งแรกที่ยังไม่มีไฟล์ใหม่ — ผู้ใช้จะไม่เสียค่าที่ตั้งไว้ตอนอัปเกรด
if not os.path.exists(CONFIG_FILE):
    try:
        import shutil
        if getattr(sys, "frozen", False):
            _app_dir = os.path.dirname(sys.executable)
        else:
            _app_dir = os.path.dirname(os.path.abspath(__file__))
        for _legacy in (
            os.path.join(_app_dir, "setting", "laser_scheduler_settings.json"),
            os.path.join("setting", "laser_scheduler_settings.json"),
        ):
            if os.path.exists(_legacy):
                shutil.copy2(_legacy, CONFIG_FILE)
                break
    except Exception:
        pass

# พอร์ตเริ่มต้นของเลเซอร์ — ใช้เมื่อผู้ใช้เว้นช่อง Port ว่าง (ไม่ต้องระบุ Port)
DEFAULT_LASER_PORT = 2323

# ---------------- Data Logger (continuous CSV) ----------------
# ฟิลด์จาก Weather Station (ลำดับคอลัมน์ในไฟล์ log) — ใช้ร่วมกับการ์ดหน้า Main
WEATHER_FIELDS = [
    "RecNum", "TimeStamp", "BattV", "PTemp_C",
    "AirT_C", "RH", "RHT_C", "VP_mbar", "BP_mbar",
    "WS_ms", "WindDir", "MaxWS_ms", "WSPrev", "WindDirPrev",
    "MaxWSprev", "Invalid_Wind",
    "Rain_mm", "Strikes", "Dist_km",
    "SlrFD_W", "SlrTF_MJ", "PPFD",
    "TiltNS_deg", "TiltWE_deg",
    "VWC", "EC", "T", "P", "PA", "VR",
]

# คอลัมน์แบบเดียวกับ Telemetry + "Laser" (สถานะเชื่อมต่อ) + Weather Station (prefix WX_)
# หมายเหตุ: คอลัมน์ WX_* จะว่างจนกว่าจะต่อ API Weather Station (ค่าอ่านจาก self._wx_vars)
DATALOG_HEADER = [
    "Date", "Time", "Timezone", "Laser",
    "STATUS", "QSDELAY", "DTEMF", "LTEMF", "overload", "ROOF_STATUS",
    "In_Temp(C)", "In_RH(%)", "Out_Temp(C)", "Out_RH(%)",
] + ["WX_" + f for f in WEATHER_FIELDS]


def open_write_locked_append(path: str):
    """เปิดไฟล์เพื่อเขียนต่อ (append) แบบ 'ล็อกไม่ให้คนอื่นแก้ไข' บน Windows
    - คนอื่นยัง 'เปิดอ่าน' ได้ (FILE_SHARE_READ) แต่ 'เขียน/ลบ' ไม่ได้ขณะโปรแกรมถืออยู่
    - โปรแกรมเองเขียนต่อได้ปกติผ่าน handle ที่ถือไว้
    คืน Python text file object (เขียนแล้ว flush); ปิดเมื่อหมุนไฟล์/ปิดโปรแกรม
    """
    GENERIC_WRITE = 0x40000000
    FILE_SHARE_READ = 0x00000001          # อนุญาตอ่านอย่างเดียว (ไม่แชร์การเขียน/ลบ)
    OPEN_ALWAYS = 4                        # มีอยู่ก็เปิด ไม่มีก็สร้าง
    FILE_ATTRIBUTE_NORMAL = 0x80
    INVALID = ctypes.c_void_p(-1).value

    kernel32 = ctypes.windll.kernel32
    CreateFileW = kernel32.CreateFileW
    CreateFileW.restype = wintypes.HANDLE
    CreateFileW.argtypes = [wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD,
                            wintypes.LPVOID, wintypes.DWORD, wintypes.DWORD,
                            wintypes.HANDLE]
    handle = CreateFileW(path, GENERIC_WRITE, FILE_SHARE_READ, None,
                         OPEN_ALWAYS, FILE_ATTRIBUTE_NORMAL, None)
    if not handle or handle == INVALID:
        raise OSError(f"CreateFileW failed (err={ctypes.get_last_error()}) for {path}")
    # แปลง OS handle → C fd → Python file (append mode)
    fd = msvcrt.open_osfhandle(int(handle), os.O_APPEND)
    return os.fdopen(fd, "a", encoding="utf-8", newline="")


# ---------------- Laser Client ----------------
class LaserClient:
    def _send_and_read_one(self, cmd: str, timeout_s: float) -> str:
        """Send command and read response safely (multi-line tolerant), drain leftovers, drop echo."""
        if not self.sock:
            raise RuntimeError("Not connected")

        s = self.sock
        # ส่งคำสั่ง
        s.sendall((cmd.strip() + "\n").encode())

        # อ่านอย่างน้อย 1 บรรทัด (หรือจน timeout)
        s.settimeout(timeout_s)
        chunks: list[bytes] = []
        try:
            while True:
                b = s.recv(1024)
                if not b:
                    if not chunks:
                        # recv คืน b"" ทั้งที่ยังไม่ได้ข้อมูล = ฝั่งเลเซอร์ปิด connection แล้ว
                        raise ConnectionError("laser closed the connection")
                    break
                chunks.append(b)
                if b.endswith(b"\n"):
                    break
        except socket.timeout:
            pass

        data = b"".join(chunks)

        # ✅ Drain เศษข้อมูลที่ค้างอยู่ (กัน response ไปโผล่ในคำสั่งถัดไป)
        try:
            s.settimeout(0.02)
            while True:
                b = s.recv(4096)
                if not b:
                    break
                data += b
        except socket.timeout:
            pass

        text = data.decode(errors="ignore").replace("\r", "")
        lines = [ln.strip() for ln in text.split("\n") if ln.strip()]
        if not lines:
            return ""

        # บางเครื่อง echo คำสั่งกลับมา → ตัดทิ้ง
        c = cmd.strip()
        if lines and lines[0].startswith(c):
            lines = lines[1:]

        # ✅ เลือกบรรทัดที่ตรงกับคำสั่งที่ถาม (กัน response สลับ/หลุด)
        expect = ""
        try:
            s_cmd = cmd.strip()
            if s_cmd.startswith("$"):
                s_cmd = s_cmd[1:]
            expect = s_cmd.split()[0].upper() if s_cmd else ""
        except Exception:
            expect = ""

        if expect:
            for ln in lines:
                up = ln.upper()
                if expect in up:
                    return ln

        # fallback: คืนบรรทัดสุดท้ายที่มีข้อมูล
        return lines[-1] if lines else ""

    @staticmethod
    def _needs_login(cmd: str, resp: str) -> bool:
        """เลเซอร์ตอบว่าต้อง login (session หมดอายุ) ทั้งที่คำสั่งไม่ใช่ $LOGIN"""
        if not resp:
            return False
        if cmd.strip().upper().startswith("$LOGIN"):
            return False
        return "LOGIN" in resp.upper()

    def _reconnect_locked(self) -> None:
        """เปิด socket ใหม่ + $LOGIN (ต้องถือ self.lock อยู่แล้ว)"""
        try:
            if self.sock:
                self.sock.close()
        except Exception:
            pass
        self.sock = None
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.settimeout(self.timeout)
        s.connect((self.host, self.port))
        self.sock = s
        self._login_locked()
        self.reconnect_count += 1
        self._emit(f"connection lost -> reconnected to {self.host}:{self.port} + re-login "
                   f"(#{self.reconnect_count})")

    def _emit(self, msg: str) -> None:
        cb = self.on_event
        if callable(cb):
            try:
                cb(msg)
            except Exception:
                pass

    def _login_locked(self) -> None:
        user = (self.login_user or "").strip()
        if user and self.sock:
            self._send_and_read_one(f"$LOGIN {user}", timeout_s=float(self.timeout))

    def _exchange_locked(self, cmd: str, timeout_s: float) -> str:
        """ส่งคำสั่ง (ต้องถือ self.lock) พร้อมกู้คืน session อัตโนมัติ:
          - connection หลุด (เช่น หลังเครื่อง sleep) → reconnect + $LOGIN แล้วส่งซ้ำ 1 ครั้ง
          - เลเซอร์ตอบว่าต้อง login (session หมดอายุ) → $LOGIN แล้วส่งซ้ำ 1 ครั้ง
        """
        try:
            resp = self._send_and_read_one(cmd, timeout_s=timeout_s)
        except OSError:
            self._reconnect_locked()
            resp = self._send_and_read_one(cmd, timeout_s=timeout_s)
        if self._needs_login(cmd, resp):
            self._emit(f"laser asked to login ({resp!r}) on {cmd.strip()} -> re-login")
            self._login_locked()
            self.relogin_count += 1
            resp = self._send_and_read_one(cmd, timeout_s=timeout_s)
        return resp

    def try_send_cmd(self, cmd: str, call_timeout: float | None = None) -> str | None:
        if not self.sock:
            raise RuntimeError("Not connected")

        # พยายามจับล็อกแบบไม่บล็อก
        locked = self.lock.acquire(blocking=False)
        if not locked:
            return None  # BUSY: มีคนใช้อยู่ (เช่น Telemetry/คำสั่งอื่น)

        try:
            timeout_s = float(call_timeout) if call_timeout is not None else float(self.timeout)
            # lightweight poll (often called on the Tk main thread): NO reconnect here —
            # a reconnect can block for seconds. Session recovery happens in send_cmd
            # (worker threads: scheduler $FIRE/$STANDBY, manual commands).
            resp = self._send_and_read_one(cmd, timeout_s=timeout_s)
            return resp.strip() if resp else ""
        finally:
            # กู้คืน timeout เดิม (กัน side effect)
            try:
                if self.sock:
                    self.sock.settimeout(self.timeout)
            except Exception:
                pass
            self.lock.release()

    def get_status(self):
        # ใช้ non-blocking + timeout สั้น
        resp = self.try_send_cmd("$STATUS ?", call_timeout=0.4)
        if not resp:
            return None  # กลับ None เพื่อให้ผู้เรียกตัดสินใจว่าจะคงค่าเดิมไว้
        parts = resp.split()
        if len(parts) < 2:
            return None
        try:
            state = int(parts[1][0:2], 16)
        except ValueError:
            return None

        if state & 0b10000000:
            mode = "FIRE"
        elif state & 0b01000000:
            mode = "STANDBY"
        else:
            mode = "STOP"

        # ready = "Not Ready" if state & 0b00000001 else "Ready"
        return f"{mode} "


    def __init__(self, host: str, port: int, timeout: float = 3.0, login_user: str = ""):
        self.host = host
        self.port = port
        self.timeout = timeout
        self.sock: socket.socket | None = None
        self.lock = threading.Lock()
        self.login_user = login_user      # ใช้ re-login อัตโนมัติเมื่อ session หลุด
        self.reconnect_count = 0
        self.relogin_count = 0
        self.on_event = None              # callback(msg) แจ้งเหตุการณ์ reconnect/re-login

    def connect(self):
        self.close()
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.settimeout(self.timeout)
        s.connect((self.host, self.port))
        self.sock = s

    def close(self):
        with self.lock:
            if self.sock:
                try: self.sock.close()
                except Exception: pass
                self.sock = None

    def send_cmd(self, cmd: str) -> str:
        with self.lock:
            if not self.sock:
                raise RuntimeError("Not connected")
            resp = self._exchange_locked(cmd, timeout_s=float(self.timeout))
            # กู้คืน timeout เดิม
            try:
                if self.sock:
                    self.sock.settimeout(self.timeout)
            except Exception:
                pass
            return resp.strip() if resp else ""


# ---------------- One-shot Scheduler (single occurrence) ----------------
class FireRestScheduler(threading.Thread):
    def __init__(
        self,
        start_time: datetime,
        end_time: datetime,
        fire_ms: int,
        rest_ms: int,
        on_fire,
        on_rest,
        on_tick,
        stop_event: threading.Event,
        on_done=None,
    ):
        super().__init__(daemon=True)
        self.start_dt = start_time
        self.end_dt = end_time
        self.fire_td = timedelta(milliseconds=fire_ms)
        self.rest_td = timedelta(milliseconds=rest_ms)
        self.on_fire = on_fire
        self.on_rest = on_rest
        self.on_tick = on_tick
        self.stop_event = stop_event
        self.on_done = on_done

    @staticmethod
    def count_fire_cycles(start_dt: datetime, end_dt: datetime, fire_td: timedelta, rest_td: timedelta) -> int:
        if end_dt <= start_dt or fire_td.total_seconds() <= 0 or rest_td.total_seconds() < 0:
            return 0
        cycle = fire_td + rest_td
        total = end_dt - start_dt
        full = int(total // cycle)
        leftover = total - (cycle * full)
        return full + (1 if leftover >= fire_td else 0)

    def run(self):
        try:
            now = datetime.now(TZ)
            while not self.stop_event.is_set() and now < self.start_dt:
                time.sleep(0.2)
                now = datetime.now(TZ)
                try: self.on_tick(now)
                except Exception: pass

            # ป้องกัน loop ค้าง (busy-spin) ถ้า fire+rest <= 0
            if (self.fire_td + self.rest_td).total_seconds() <= 0:
                return

            current = self.start_dt
            while not self.stop_event.is_set() and current < self.end_dt:
                # FIRE
                fire_until = min(current + self.fire_td, self.end_dt)
                if datetime.now(TZ) < fire_until:
                    try: self.on_fire()
                    except Exception: pass
                while not self.stop_event.is_set() and datetime.now(TZ) < fire_until:
                    time.sleep(0.2)
                    try: self.on_tick(datetime.now(TZ))
                    except Exception: pass
                if self.stop_event.is_set() or datetime.now(TZ) >= self.end_dt:
                    break

                # REST
                rest_until = min(fire_until + self.rest_td, self.end_dt)
                if datetime.now(TZ) < rest_until:
                    try: self.on_rest(False)
                    except Exception: pass
                while not self.stop_event.is_set() and datetime.now(TZ) < rest_until:
                    time.sleep(0.2)
                    try: self.on_tick(datetime.now(TZ))
                    except Exception: pass
                current = rest_until
        finally:
            try: self.on_rest(True)
            except Exception: pass
            try:
                if self.on_done: self.on_done()
            except Exception:
                pass


# ---------------- Calendar Dialog ----------------
class CalendarDialog(tk.Toplevel):
    """
    ปฏิทินเลือกวัน:
      - multi=True  -> เลือกหลายวัน (Only select date)
      - multi=False -> เลือกวันเดียว (Once)
    ผลลัพธ์: set[date] หรือ None หากยกเลิก
    """
    def __init__(self, master, title="Select dates", multi=True, initial=None):
        super().__init__(master)
        self.title(title)
        self.resizable(False, False)
        self.transient(master)
        self.grab_set()

        self.result = None

        self.multi = multi
        self.selected: set[date] = set(initial or [])
        today = date.today()
        self.year = today.year
        self.month = today.month

        frm_top = ttk.Frame(self); frm_top.pack(padx=8, pady=6, fill=tk.X)
        self.lbl_title = ttk.Label(frm_top, text="")
        btn_prev = ttk.Button(frm_top, text="<", width=3, command=self.prev_month)
        btn_next = ttk.Button(frm_top, text=">", width=3, command=self.next_month)
        btn_prev.pack(side=tk.LEFT)
        self.lbl_title.pack(side=tk.LEFT, expand=True)
        btn_next.pack(side=tk.LEFT)

        self.grid_frame = ttk.Frame(self); self.grid_frame.pack(padx=8, pady=6)

        frm_bot = ttk.Frame(self); frm_bot.pack(padx=8, pady=8, fill=tk.X)
        ttk.Button(frm_bot, text="Today", command=self.go_today).pack(side=tk.LEFT)
        ttk.Button(frm_bot, text="Cancel", command=self.cancel).pack(side=tk.RIGHT)
        ttk.Button(frm_bot, text="OK", command=self.ok).pack(side=tk.RIGHT, padx=6)

        self.buttons = []  # เก็บปุ่มวัน
        self.draw_month()
        self.protocol("WM_DELETE_WINDOW", self.cancel)
        self.wait_visibility()
        self.focus()
        self.wait_window(self) 

    def draw_month(self):
        for w in self.grid_frame.winfo_children():
            w.destroy()
        self.buttons.clear()

        self.lbl_title.config(text=f"{calendar.month_name[self.month]} {self.year}")

        # headers
        days = ["Mon","Tue","Wed","Thu","Fri","Sat","Sun"]
        for i, d in enumerate(days):
            ttk.Label(self.grid_frame, text=d, width=4, anchor="center").grid(row=0, column=i, padx=1, pady=1)

        monthcal = calendar.Calendar(firstweekday=0).monthdatescalendar(self.year, self.month)
        for r, week in enumerate(monthcal, start=1):
            for c, d in enumerate(week):
                def mkcmd(dd=d):
                    return lambda: self.toggle_date(dd)
                if d.month != self.month:
                    b = ttk.Label(self.grid_frame, text=str(d.day), width=4, anchor="center", foreground="gray")
                    b.grid(row=r, column=c, padx=1, pady=1)
                else:
                    selected = (d in self.selected)
                    btn = tk.Button(self.grid_frame, text=str(d.day), width=4,
                                    relief=tk.SUNKEN if selected else tk.RAISED,
                                    command=mkcmd(d))
                    btn.grid(row=r, column=c, padx=1, pady=1)
                    self.buttons.append((d, btn))

    def update_buttons(self):
        for d, btn in self.buttons:
            btn.config(relief=tk.SUNKEN if d in self.selected else tk.RAISED)

    def toggle_date(self, d: date):
        if self.multi:
            if d in self.selected:
                self.selected.remove(d)
            else:
                self.selected.add(d)
        else:
            self.selected = {d}
        self.update_buttons()

    def prev_month(self):
        if self.month == 1:
            self.month = 12; self.year -= 1
        else:
            self.month -= 1
        self.draw_month()

    def next_month(self):
        if self.month == 12:
            self.month = 1; self.year += 1
        else:
            self.month += 1
        self.draw_month()

    def go_today(self):
        t = date.today()
        self.year, self.month = t.year, t.month
        self.draw_month()

    def ok(self):
        self.result = set(self.selected)
        self.destroy()

    def cancel(self):
        self.result = None
        self.destroy()


# ---------------- Tkinter App ----------------
class _QueuedAfter:
    """handle of an after() requested from a worker thread (run later by the Tk main loop)"""
    __slots__ = ("ms", "func", "args", "cancelled", "real_id")

    def __init__(self, ms, func, args):
        self.ms = ms
        self.func = func
        self.args = args
        self.cancelled = False
        self.real_id = None


class _Frozen:
    """read-only stand-in for a Tk variable (snapshot taken on the main thread)"""
    __slots__ = ("_v",)

    def __init__(self, v):
        self._v = v

    def get(self):
        return self._v


class _NullLock:
    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


class App(tk.Tk):
    def __init__(self):
        super().__init__()
        # --- worker threads must never block on the Tk main loop ---
        self._ui_q = queue.Queue()             # after() requests from worker threads
        self._var_cache = {}                   # mirror of Tk vars, readable from any thread
        self._prog_ctl_lock = threading.RLock()
        self._safety_stop = threading.Event()  # stops the safety threads on close
        self._safety_threads = {}
        self._tele_path = None
        self.after(30, self._drain_ui_q)
        # --- Sliding roof API base ---192.168.3.209:8000/api/gpio/23
        self.roof_api_base = "http://192.168.3.150:8000/door"
        self.limit_api_url = "http://192.168.3.150:8000/limit/status"
        self.log_dir = LOG_DIR
        # self.roof_api_base = "http://192.168.49.8:8000/door/"
        # self.limit_api_url = "http://192.168.49.8:8000/limit/status"
        self._roof_polling = False
        self._limit_poll_inflight = False
        self._roof_state_cached = "N/A"
        self._roof_state_ts = 0.0

        # --- Rain Sensor ---
        self.rain_enabled = True          # เปิด/ปิดการทำงานของ Rain Sensor
        self.rain_api_url = "http://192.168.3.150:8000/api/rain"
        self.rain_api_timeout = 2.5    # seconds – HTTP request timeout
        self.rain_stale_sec   = 10.0   # seconds – grace period ก่อนแสดง N/A
        self.rain_poll_interval = 1    # seconds – ความถี่ poll (ขั้นต่ำ 1)
        # How the app decides "raining":
        #   "api"       -> use the API is_raining flag (default, original behavior)
        #   "intensity" -> raining when intensity >= threshold (ignore is_raining)
        #   "either"    -> raining when EITHER condition holds
        self.rain_decision_mode       = "either"   # default: API flag OR intensity (fail-safe)
        self.rain_intensity_threshold = 0.2        # mm/hr — used by "intensity"/"either" modes
        self._rain_is_raining = False          # สถานะฝนล่าสุด
        self._rain_online = False              # สถานะ online/offline ของ sensor (จากฟิลด์ "online" ใน API)
        self._rain_intensity = 0.0             # mm/hr
        self._rain_total = 0.0                 # mm total
        self._rain_poll_stop = False
        self._rain_poll_inflight = False
        self._rain_last_ts = ""
        self._rain_last_ok_ts: float | None = None   # monotonic time ของการอ่านสำเร็จล่าสุด
        self._rain_fail_count: int = 0               # จำนวน consecutive failures
        self._rain_popup_ts: float = 0.0             # monotonic time ที่แสดง popup ล่าสุด (cooldown กัน popup ซ้ำ)
        self._RAIN_POPUP_COOLDOWN: float = 300.0     # seconds — do not show the popup again within 5 min

        # --- Auto-restart after rain (optional feature, toggleable) ---
        # When rain stops the programs and it stays dry for N minutes, auto-start them again
        self.auto_restart_enabled   = False          # default OFF (opt-in)
        self.auto_restart_delay_min = 30             # minutes it must stay dry before restart
        self._rain_stopped_programs = []             # indices of programs stopped by rain (pending restart)
        self._rain_last_wet_ts: float | None = None  # monotonic time rain was last seen
        self._auto_restart_after_id = None
        self._auto_restart_stop = False              # stop flag for the watcher (set on close)
        # cached laser state (plain str, safe to read from any thread) — written to every
        # JSONL record and logged on change
        self._laser_state_cached = "Disconnected"
        # keep-awake while a program runs (prevents missed fires from PC idle-sleep)
        self._keep_awake_on = False
        self._keep_awake_stop = False
        self._keep_awake_after_id = None
        self._in_auto_restart = False                # prevents start_program from dropping idx from pending during auto-restart
        # _rain_monitor_stop ถูกลบออก (ไม่ได้ใช้งาน — ใช้ _rain_poll_stop แทน)

          # ใช้ bool สำหรับหยุด polling ใน _poll_roof_status()
        self.roof_client = SlidingRoofClient(
            base_url_getter=lambda: self.roof_api_base,
            timeout=4.0,
            logger=getattr(self, "log", None),
        )
        self.limit_client = LimitStatusClient(
            url_getter=lambda: self.limit_api_url,
            timeout=3.0,
            logger=getattr(self, "log", None),
        )
        self.title(f"Laser Software Rev13  (v{APP_VERSION})")
        self.geometry("1460x900")
        # ต่ำสุด = ผลรวม minsize ของ 3 คอลัมน์ + ขอบ → เนื้อหาไม่ถูกตัดตอนย่อ
        self.minsize(1400, 640)
        self.resizable(True, True)  # ปรับขนาดได้ทั้งสองแกน

        self._roof_state_cached = "N/A"
        self._roof_state_ts = 0.0
        self._limit_poll_inflight = False


        self.tele_pause_until = 0.0 

        self.msg_q: queue.Queue[str] = queue.Queue()
        self.laser: LaserClient | None = None
        self.is_firing = False
        self.manual_lock = threading.Lock()

        # Telemetry
        self.tele_thread: threading.Thread | None = None
        self.tele_stop = threading.Event()
        self.tele_interval_sec = 2
        self.last_dtemf: float | None = None
        self.last_ltemf: float | None = None
        self.tele_owner_idx: int | None = None  # ติดตามว่า CSV นี้เป็นของโปรแกรมไหน

        # CSV manual (parallel) สำหรับกรณีกด FIRE/STANDBY ระหว่าง Timer
        self.manual_parallel_path: str | None = None
        self._manual_header_written: str | None = None

        # programs list (แต่ละโปรแกรมเก็บตัวแปร/วิดเจ็ต/สถานะของตัวเอง)
        self.programs: list[dict] = []

        # --- Auto sliding roof by scheduler ---
        self.roof_auto_sched_var = tk.BooleanVar(value=True)
        self._prefire_timers = {}
        self._postrest_timers = {}
        # after() id ของ delayed roof close แยกตามโปรแกรม (key = idx, None = manual/global)
        self._delayed_close_after_ids: dict = {}
        # ถ้าอ่านสถานะหลังคาไม่ได้ (N/A) ต่อเนื่องเกินกี่วินาทีขณะยิง → สั่ง STANDBY
        # ตั้ง 0 เพื่อปิดพฤติกรรมนี้ (กลับไปตัดเฉพาะตอนอ่านได้ว่า OFF เท่านั้น)
        self.roof_na_grace_sec = 10.0
        self._roof_na_since: float | None = None
        # --- Temp & RH Sensor state (ต้องอยู่ก่อน tk vars) ---

        self.sensor_enabled        = True
        self.sensor_api_url        = "http://192.168.49.8:8000/api/sensor"
        self.sensor_api_timeout    = 5.0
        self.sensor_poll_interval  = 5      # วินาที
        self._sensor_poll_stop     = False
        self._sensor_poll_inflight = False
        self._sensor_last_ok_ts: float | None = None
        self._sensor_stale_sec     = 30.0
        # cache ค่าล่าสุด
        self._sensor_in_temp   = 0.0
        self._sensor_in_humi   = 0.0
        self._sensor_in_dew    = 0.0
        self._sensor_out_temp  = 0.0
        self._sensor_out_humi  = 0.0
        self._sensor_out_dew   = 0.0

        # --- Weather Station UI variables (ทุก field เริ่มเป็น "-" รอต่อ API ภายหลัง) ---
        self._WX_FIELDS = WEATHER_FIELDS   # ใช้รายการเดียวกับ Data Logger (sync คอลัมน์)
        self._wx_vars       = {k: tk.StringVar(value="-") for k in self._WX_FIELDS}
        self._wx_status_var = tk.StringVar(value="Offline")
        self._wx_ts_var     = tk.StringVar(value="-")

        # --- Weather Station (CR300) API config/state ---
        self.weather_enabled        = True
        self.weather_api_base       = "http://192.168.3.150:8000/api/cr300"
        self.weather_api_timeout    = 5.0
        self.weather_poll_interval  = 60       # วินาที (live stream ~60s)
        self.weather_stale_sec      = 180.0    # เกินเท่านี้ไม่มีข้อมูลใหม่ → N/A
        self.weather_stream         = "live"   # live | averaged
        self._weather_poll_stop     = False
        self._weather_poll_inflight = False
        self._weather_last_ok_ts: float | None = None
        # data-freshness tracking: the API can keep answering with the SAME frozen
        # record (e.g. CR300 stopped logging) — that must show as Stale, not Online
        self._wx_last_recnbr = None
        self._wx_recnbr_since: float | None = None
        self._weather_stale = False
        # map ชื่อ field จาก API → ชื่อใน WEATHER_FIELDS (เฉพาะที่ชื่อไม่ตรงกัน)
        self._WX_API_ALIAS = {
            "RecNbr": "RecNum",
            "BattV_Min": "BattV",          # averaged stream ใช้ BattV_Min
            "WindDir_D1_WVT": "WindDir",   # averaged: ทิศลมเฉลี่ยแบบเวกเตอร์
        }

        # --- Data Logger (CSV ต่อเนื่อง วันละ 1 ไฟล์ ล็อกไม่ให้คนอื่นแก้) ---
        self.datalog_enabled   = True
        self.datalog_interval  = 300        # วินาที (ค่าเริ่มต้น 5 min)
        self.datalog_dir       = ""         # ว่าง = ใช้ Logs directory เดียวกับระบบ
        self._datalog_stop     = threading.Event()
        self._datalog_after_id = None       # id ของ after() ลูปบันทึก
        self._datalog_fh       = None       # file handle ที่ถือล็อกไว้
        self._datalog_path     = None
        self._datalog_cur_date = None       # ISO date ของไฟล์ที่เปิดอยู่
        self._datalog_fail_ts  = 0.0        # cooldown log error เปิดไฟล์ไม่ได้
        # file I/O runs on a dedicated writer thread (never on the Tk main thread:
        # a slow/blocked write to the OneDrive-synced folder must not freeze the UI)
        self._datalog_q        = queue.Queue()
        self._datalog_io_lock  = threading.RLock()
        self._datalog_thread   = threading.Thread(
            target=self._datalog_writer_loop, daemon=True, name="DataLogWriter")
        self._datalog_thread.start()
        self.datalog_enabled_var  = tk.BooleanVar(value=self.datalog_enabled)
        self.datalog_interval_var = tk.IntVar(value=self.datalog_interval)
        self.datalog_dir_var      = tk.StringVar(value=self.datalog_dir)
        self._datalog_status_var  = tk.StringVar(value="-")

        # --- Event log (JSON Lines): บันทึก Schedule/program events รายวัน ---
        # เขียนไฟล์บน background thread เท่านั้น — log()/_sched_log() แค่ enqueue
        # (ห้ามทำ file I/O บน main thread เพราะจะทำให้ Tk event loop ค้าง)
        self.schedlog_enabled = True
        self._schedlog_lock   = threading.Lock()
        self._schedlog_q      = queue.Queue()
        self._schedlog_stop   = threading.Event()
        self.schedlog_enabled_var = tk.BooleanVar(value=self.schedlog_enabled)
        self._schedlog_thread = threading.Thread(
            target=self._schedlog_writer_loop, daemon=True, name="SchedLogWriter")
        self._schedlog_thread.start()
        self._datalog_last_var    = tk.StringVar(value="Data Logger: starting…")  # indicator หน้า Main

        # --- Rain sensor UI variables (ประกาศก่อน _build_ui) ---
        self.rain_api_url_var      = tk.StringVar(value=self.rain_api_url)
        self.rain_timeout_var      = tk.DoubleVar(value=self.rain_api_timeout)
        self.rain_stale_var        = tk.DoubleVar(value=self.rain_stale_sec)
        self.rain_interval_var     = tk.IntVar(value=self.rain_poll_interval)
        self.rain_enabled_var      = tk.BooleanVar(value=self.rain_enabled)
        # Rain decision source
        self.rain_decision_mode_var       = tk.StringVar(value=self.rain_decision_mode)
        self.rain_intensity_threshold_var = tk.DoubleVar(value=self.rain_intensity_threshold)
        # Auto-restart after rain
        self.auto_restart_enabled_var = tk.BooleanVar(value=self.auto_restart_enabled)
        self.auto_restart_delay_var   = tk.IntVar(value=self.auto_restart_delay_min)
        self.rain_status_var       = tk.StringVar(value="Rain: -")
        self.rain_online_var       = tk.StringVar(value="-")   # Sensor online/offline
        self.rain_intensity_var    = tk.StringVar(value="-")
        self.rain_total_var        = tk.StringVar(value="-")
        # Temp/RH Sensor UI vars
        self.sensor_enabled_var    = tk.BooleanVar(value=self.sensor_enabled)
        self.sensor_api_url_var    = tk.StringVar(value=self.sensor_api_url)
        self.sensor_timeout_var    = tk.DoubleVar(value=self.sensor_api_timeout)
        self.sensor_interval_var   = tk.IntVar(value=self.sensor_poll_interval)
        self.sensor_stale_var      = tk.DoubleVar(value=self._sensor_stale_sec)
        # Weather Station (CR300) UI vars
        self.weather_enabled_var   = tk.BooleanVar(value=self.weather_enabled)
        self.weather_api_base_var  = tk.StringVar(value=self.weather_api_base)
        self.weather_timeout_var   = tk.DoubleVar(value=self.weather_api_timeout)
        self.weather_interval_var  = tk.IntVar(value=self.weather_poll_interval)
        self.weather_stale_var     = tk.DoubleVar(value=self.weather_stale_sec)
        self.weather_stream_var    = tk.StringVar(value=self.weather_stream)
        # display vars
        self.sensor_in_temp_var    = tk.StringVar(value="-")
        self.sensor_in_humi_var    = tk.StringVar(value="-")
        self.sensor_in_dew_var     = tk.StringVar(value="-")
        self.sensor_out_temp_var   = tk.StringVar(value="-")
        self.sensor_out_humi_var   = tk.StringVar(value="-")
        self.sensor_out_dew_var    = tk.StringVar(value="-")
        self.sensor_ts_var         = tk.StringVar(value="-")

        # --- Temp Control state (ต้องประกาศก่อน _build_ui) ---
        self.temp_ctl_enabled   = tk.BooleanVar(value=True)
        self.max_temp_var       = tk.DoubleVar(value=32.5)   # LTEMF threshold
        self.max_dtemf_var      = tk.DoubleVar(value=35.0)   # DTEMF threshold
        self._temp_alarm_active  = False  # LTEMF alarm flag
        self._dtemf_alarm_active = False  # DTEMF alarm flag

        self._batch_stopping = False  # FIX: ต้องเป็น False ตอน startup

        # --- roof auto flag (ป้องกัน AttributeError) ---
        self.roof_auto_var = tk.BooleanVar(value=False)
        # default = เปิด safety fire
        self.safety_fire_enabled_var = tk.BooleanVar(value=True)
        self.roof_auto_ctrl_var = tk.BooleanVar(value=True)  # เปิดอัตโนมัติ/ปิดตามสถานะเลเซอร์
        self.roof_preopen_sec = 15  # เปิดก่อน FIRE กี่วินาที
        self.roof_postclose_sec = 3  # ปิดหลัง REST กี่วินาที
        self.roof_move_sec = 9.0    # เวลาหลังคาเคลื่อนเปิด/ปิดจริง ~8-9 วิ (ใช้คิด retry)
        self.roof_open_retries = 2  # จำนวนครั้งที่ลองเปิดหลังคาใน prefire ถ้ายังไม่เปิด

        # --- Monday warmup logic ---
        self.monday_warmup_enabled_var = tk.BooleanVar(value=False)
        self.monday_warmup_threshold_var = tk.DoubleVar(value=26.90)
        self.monday_warmup_lead_min_var = tk.IntVar(value=30)
        self._monday_warmup_sent = {}
        self._monday_ready = {}
        self._monday_last_poll = {}

        self._ui_refs = {}
        self._tutorial = None
        self._qsdelay_last_poll = 0.0
        self._dfreq_last_poll = 0.0

        self._patch_messagebox_with_timestamp()

        # Build UI
        self._build_ui()
        # Start roof auto-refresh after UI is ready
        # self.after(1000, lambda: self.roof_toggle_auto() if self.roof_auto_var.get() else None)
        self._init_plots()
        self.after(200, self._drain_logs)
        self.after(500, self._update_clock_and_plot)
        # temperature monitor runs on the SafetyMonitor thread (see _start_safety_threads)
        self.after(1000, self._ui_telemetry_tick)

        self.after(1000, self._auto_update_status)

        # during-fire roof monitor runs on the SafetyMonitor thread
        # rain polling runs on the RainPoller thread (see _start_safety_threads)
        # Temp/RH sensor polling
        if getattr(self, 'sensor_enabled', True):
            self.after(2000, self._poll_sensor)
        # Weather Station (CR300) polling
        if getattr(self, 'weather_enabled', True):
            self.after(2500, self._poll_weather)

        # Auto-restart watcher (รันตลอด ทำงานเฉพาะเมื่อ auto_restart_enabled)
        self.after(5000, self._auto_restart_tick)
        # Keep-awake watcher (กัน PC sleep ระหว่างมีโปรแกรมรัน)
        self.after(6000, self._keep_awake_tick)

        # roof status polling runs on the RoofStatusPoller thread (see _start_safety_threads)

        self.active_program_lock = threading.Lock()
        self.active_program_idx = None

        self._load_config_into_ui()
        # mirror the Tk vars that automation reads, then start the safety loops on
        # their own threads (roof status, rain, during-fire roof + temperature) so they
        # keep working even if the UI thread is blocked
        self._setup_var_cache()
        self._start_safety_threads()
        if not self.programs:  # อย่างน้อย 1 โปรแกรม
            self.add_program()

        self.protocol("WM_DELETE_WINDOW", self.on_close)

        # เริ่ม Data Logger (บันทึก CSV ต่อเนื่อง) — หน่วงเล็กน้อยให้ UI พร้อม
        self.after(1500, self._start_datalog)

        # เช็คอัปเดตอัตโนมัติตอนเปิด (เงียบ ๆ — เตือนเฉพาะเมื่อเจอเวอร์ชันใหม่)
        self.after(3000, lambda: self.check_for_updates(manual=False))

    # ---------- Auto-update ----------
    def check_for_updates(self, manual: bool = False):
        """
        เช็คเวอร์ชันใหม่จาก GitHub Releases
        manual=True  → กดจากปุ่ม (แจ้งผลทุกกรณี รวมถึง 'เป็นเวอร์ชันล่าสุดแล้ว')
        manual=False → auto ตอนเปิด (แจ้งเฉพาะเมื่อมีอัปเดต)
        """
        if _updater is None:
            if manual:
                messagebox.showinfo("Updates", "Updater module is not available")
            return

        def on_result(info, err=None):
            self.after(0, lambda: self._on_update_check_result(info, manual, err))

        try:
            _updater.check_for_update_async(on_result)
        except Exception as e:
            if manual:
                self.after(0, lambda: messagebox.showerror("Updates", f"Update check failed:\n{e}"))

    def _on_update_check_result(self, info, manual: bool, err=None):
        # เช็คไม่สำเร็จ (เน็ต/timeout/HTTP) — แยกจาก 'เป็นล่าสุดแล้ว'
        if err:
            if manual:
                messagebox.showwarning(
                    "Updates",
                    "Update check failed\n"
                    f"{err}\n\n"
                    "Check your internet/proxy connection and try again"
                )
            return

        if info is None:
            if manual:
                messagebox.showinfo(
                    "Updates",
                    f"You are on the latest version (v{APP_VERSION})"
                )
            return

        # มีเวอร์ชันใหม่
        notes = (info.notes or "").strip()
        if len(notes) > 500:
            notes = notes[:500] + " ..."
        msg = (
            f"New version available: {info.version}\n"
            f"Current version: v{APP_VERSION}\n\n"
            f"{notes}\n\n"
            "Download and update now?\n"
            "(The app will briefly close and reopen automatically)"
        )
        if not messagebox.askyesno("Update available", msg):
            return

        if not _updater.is_frozen():
            messagebox.showinfo(
                "Updates",
                "Running from source (.py) — auto-update works only for the installed version (.exe)\n"
                f"Download manually at:\n{info.html_url}"
            )
            return

        self._run_update(info)

    def _run_update(self, info):
        """หน้าต่างแสดง progress ระหว่างดาวน์โหลด แล้วสั่ง apply + ปิดแอป"""
        win = tk.Toplevel(self)
        win.title("Updating ...")
        win.geometry("360x120")
        win.resizable(False, False)
        win.transient(self)
        ttk.Label(win, text=f"Downloading {info.version} ...").pack(anchor="w", padx=14, pady=(14, 6))
        pb = ttk.Progressbar(win, mode="determinate", maximum=100, length=320)
        pb.pack(padx=14, pady=4)
        pct = ttk.Label(win, text="0%")
        pct.pack(anchor="e", padx=14)

        def progress_cb(done, total):
            val = int(done * 100 / total) if total else 0
            self.after(0, lambda: (pb.configure(value=val), pct.configure(text=f"{val}%")))

        def worker():
            try:
                _updater.apply_update(info, progress_cb=progress_cb)
                # apply สำเร็จ → swap.bat กำลังรอแอปปิด → ปิดแอปเดี๋ยวนี้
                self.after(300, self._shutdown_for_update)
            except Exception as e:
                self.after(0, lambda: (win.destroy(),
                                       messagebox.showerror("Update failed", f"Update failed:\n{e}")))

        threading.Thread(target=worker, daemon=True, name="UpdateApply").start()

    def _shutdown_for_update(self):
        """
        ปิดแอปให้ swap.bat ทำงานต่อ (copy ทับ + เปิดใหม่)
        ❗ ต้อง force-exit ด้วย os._exit เพื่อให้ process ตายทันทีและ
        ปลด lock ไฟล์ LaserControl.exe — ไม่งั้น thread/matplotlib ที่ค้าง
        จะทำให้ process ไม่ปิดสนิท exe ยังถูกล็อก robocopy เขียนทับไม่ได้
        (สาเหตุที่อัปเดต 13.0.1→13.0.2 แล้ว exe ไม่เปลี่ยน)
        """
        # บันทึกค่าทั้งหมดก่อนปิดเพื่ออัปเดต
        try:
            self.save_config()
        except Exception:
            pass
        try:
            self._roof_poll_stop = True
            self._rain_poll_stop = True
            try:
                self._safety_stop.set()          # stop RoofStatusPoller/RainPoller/SafetyMonitor
            except Exception:
                pass
            # หยุด network scan ที่อาจกำลังรันอยู่ (กัน callback หลังปิดหน้าต่าง)
            if hasattr(self, "_scan_stop_flag"):
                self._scan_stop_flag.set()
            self._weather_poll_stop = True
            self._auto_restart_stop = True
            self._keep_awake_stop = True
            try:
                self._set_keep_awake(False)          # คืนสิทธิ์ให้ Windows sleep ได้ตามปกติ
            except Exception:
                pass
            try:
                if getattr(self, "_auto_restart_after_id", None) is not None:
                    self.after_cancel(self._auto_restart_after_id)
            except Exception:
                pass
            self.stop_all_programs()
            self._stop_telemetry()
            self._datalog_stop.set()
            try:
                self._datalog_q.put_nowait(None)    # stop DataLogWriter
            except Exception:
                pass
            self._datalog_close()
            if self.laser:
                self.laser.close()
        except Exception:
            pass
        try:
            self.destroy()
        except Exception:
            pass
        # บังคับปิด process ทันที (ปล่อย lock ไฟล์ให้ swap.bat copy ทับได้)
        os._exit(0)

    # ---------- UI ----------
    # ------------------------------------------------------------------ #
    #  Scrollable tab helper                                              #
    # ------------------------------------------------------------------ #
    @staticmethod
    def _make_scrollable_tab(tab_frame: "tk.Frame") -> "tk.Frame":
        """
        ครอบ tab_frame ด้วย Canvas + Scrollbar แนวตั้ง
        คืน inner frame ที่ควร pack/grid widget เข้าไป
        Widget ใน inner frame จะ scroll ได้เมื่อเนื้อหาเกินความสูงหน้าต่าง
        """
        canvas = tk.Canvas(tab_frame, highlightthickness=0)
        vsb    = ttk.Scrollbar(tab_frame, orient="vertical", command=canvas.yview)
        canvas.configure(yscrollcommand=vsb.set)

        vsb.pack(side=tk.RIGHT, fill=tk.Y)
        canvas.pack(side=tk.LEFT, fill=tk.BOTH, expand=True)

        inner = ttk.Frame(canvas)
        win_id = canvas.create_window((0, 0), window=inner, anchor="nw")

        def _on_inner_configure(event):
            canvas.configure(scrollregion=canvas.bbox("all"))

        def _on_canvas_configure(event):
            # ขยาย inner frame ให้เต็มความกว้าง canvas เสมอ
            canvas.itemconfigure(win_id, width=event.width)

        def _on_mousewheel(event):
            # Windows/macOS delta; Linux Button-4/5
            if event.num == 4:
                canvas.yview_scroll(-1, "units")
            elif event.num == 5:
                canvas.yview_scroll(1, "units")
            else:
                canvas.yview_scroll(int(-1 * (event.delta / 120)), "units")

        inner.bind("<Configure>", _on_inner_configure)
        canvas.bind("<Configure>", _on_canvas_configure)

        # bind mouse wheel ทั้ง Windows (<MouseWheel>) และ Linux (<Button-4/5>)
        for seq in ("<MouseWheel>", "<Button-4>", "<Button-5>"):
            canvas.bind(seq, _on_mousewheel)
            inner.bind(seq, _on_mousewheel)

        return inner

    def _build_ui(self):
        nb = ttk.Notebook(self)
        nb.pack(fill=tk.BOTH, expand=True, padx=4, pady=4)

        tab_main    = ttk.Frame(nb)
        tab_cfg     = ttk.Frame(nb)
        tab_network = ttk.Frame(nb)
        tab_conn    = ttk.Frame(nb)
        nb.add(tab_main,    text="Main")
        nb.add(tab_cfg,     text="Settings / Config")
        nb.add(tab_network, text="Network Scanner")
        nb.add(tab_conn,    text="Test Connection")
        self._nb = nb
        self._tab_main    = tab_main
        self._tab_cfg     = tab_cfg
        self._tab_network = tab_network
        self._tab_conn    = tab_conn

        # Scrollable inner frames สำหรับ tab ที่มีเนื้อหายาว
        tab_cfg_inner     = self._make_scrollable_tab(tab_cfg)
        tab_network_inner = self._make_scrollable_tab(tab_network)
        tab_conn_inner    = self._make_scrollable_tab(tab_conn)

        root = ttk.Frame(tab_main); root.pack(fill=tk.BOTH, expand=True, padx=10, pady=10)

        # Connection
        conn = ttk.LabelFrame(root, text="Connection")
        conn.grid(row=0, column=0, columnspan=3, sticky="nwe", padx=5, pady=5)
        btn_connect = ttk.Button(conn, text="Connect", command=self.connect)
        btn_connect.grid(row=0, column=0, padx=5)
        btn_disconnect = ttk.Button(conn, text="Disconnect", command=self.disconnect)
        btn_disconnect.grid(row=0, column=1, padx=5)
        btn_tutorial = ttk.Button(conn, text="Tutorial", command=self._start_tutorial)
        btn_tutorial.grid(row=0, column=2, padx=5)
        btn_update = ttk.Button(conn, text="Check for updates",
                                command=lambda: self.check_for_updates(manual=True))
        btn_update.grid(row=0, column=3, padx=5)
        self.conn_status = ttk.Label(conn, text="Disconnected", foreground="red")
        self.conn_status.grid(row=0, column=4, padx=10)

        self._ui_refs["connect_btn"] = btn_connect
        self._ui_refs["disconnect_btn"] = btn_disconnect
        self._ui_refs["tutorial_btn"] = btn_tutorial
        self._ui_refs["check_update_btn"] = btn_update

        # Manual controls
        man = ttk.LabelFrame(root, text="Manual Control")
        man.grid(row=1, column=0, sticky="nwe", padx=5, pady=5)
        btn_fire = ttk.Button(man, text="FIRE", command=self.cmd_fire, width=10)
        btn_fire.grid(row=0, column=0, padx=5, pady=2)
        
        btn_standby = ttk.Button(man, text="STANDBY", command=self.cmd_standby, width=10)
        btn_standby.grid(row=0, column=1, padx=5, pady=2)
        # ttk.Button(man, text="TEMP?", command=self.cmd_temp, width=10).grid(row=0, column=2, padx=5, pady=2)
        btn_stop = ttk.Button(man, text="STOP", command=self.cmd_stop, width=10)
        btn_stop.grid(row=0, column=3, padx=5, pady=2)
        self._ui_refs["manual_frame"] = man
        self._ui_refs["fire_btn"] = btn_fire
        self._ui_refs["standby_btn"] = btn_standby
        self._ui_refs["stop_btn"] = btn_stop

        self.laser_status_var = tk.StringVar(value="Laser: -")
        ttk.Label(conn, textvariable=self.laser_status_var, foreground="blue").grid(
            row=2, column=0, columnspan=9, sticky="w", padx=10, pady=4
        )

        # --- Right column: stack Rain + Temp&RH + Weather ชิดบน (ไม่มีช่องว่าง) ---
        right_col = ttk.Frame(root)
        right_col.grid(row=1, column=2, rowspan=3, sticky="new", padx=5, pady=5)

        # --- Rain Sensor status display in Main ---
        rain_frm = ttk.LabelFrame(right_col, text="Rain Sensor")
        rain_frm.pack(fill="x", pady=(0, 6))
        self._ui_refs["rain_frame"] = rain_frm

        # Row 0: status + intensity + total
        ttk.Label(rain_frm, text="Status:").grid(row=0, column=0, sticky="e", padx=5, pady=4)
        self.rain_status_lbl = ttk.Label(rain_frm, textvariable=self.rain_status_var,
                                          font=("Segoe UI", 10, "bold"), foreground="gray")
        self.rain_status_lbl.grid(row=0, column=1, sticky="w", padx=5, pady=4)

        ttk.Label(rain_frm, text="Intensity:").grid(row=0, column=2, sticky="e", padx=5, pady=4)
        ttk.Label(rain_frm, textvariable=self.rain_intensity_var).grid(row=0, column=3, sticky="w", padx=5, pady=4)

        ttk.Label(rain_frm, text="Total:").grid(row=0, column=4, sticky="e", padx=5, pady=4)
        ttk.Label(rain_frm, textvariable=self.rain_total_var).grid(row=0, column=5, sticky="w", padx=5, pady=4)

        # Row 1: sensor online/offline status
        ttk.Label(rain_frm, text="Sensor:").grid(row=1, column=0, sticky="e", padx=5, pady=4)
        self.rain_online_lbl = ttk.Label(rain_frm, textvariable=self.rain_online_var,
                                         font=("Segoe UI", 10, "bold"), foreground="gray")
        self.rain_online_lbl.grid(row=1, column=1, sticky="w", padx=5, pady=4)

        # Row 2: last update timestamp
        ttk.Label(rain_frm, text="Last update:").grid(row=2, column=0, sticky="e", padx=5, pady=2)
        self.rain_ts_var = tk.StringVar(value="-")
        ttk.Label(rain_frm, textvariable=self.rain_ts_var, foreground="gray").grid(
            row=2, column=1, columnspan=4, sticky="w", padx=5, pady=2)


        

        # --- Temp & RH Sensor display in Main (card-based layout) ---
        sensor_frm = ttk.LabelFrame(right_col, text="Temp & RH Sensor")
        sensor_frm.pack(fill="x", pady=(0, 6))
        self._ui_refs["sensor_frame"] = sensor_frm

        # Section headers
        ttk.Label(sensor_frm, text="Indoor",
                  font=("Segoe UI", 8, "bold"), foreground="gray"
                  ).grid(row=0, column=0, columnspan=3, pady=(6, 2), padx=6)
        ttk.Separator(sensor_frm, orient="vertical"
                      ).grid(row=0, column=3, rowspan=4, sticky="ns", padx=6)
        ttk.Label(sensor_frm, text="Outdoor",
                  font=("Segoe UI", 8, "bold"), foreground="gray"
                  ).grid(row=0, column=4, columnspan=3, pady=(6, 2), padx=6)

        # Helper: one mini-card (label on top, big value, small unit)
        def _sensor_card(parent, label, textvariable, unit, row, col):
            frm = ttk.Frame(parent, relief="groove", borderwidth=1)
            frm.grid(row=row, column=col, padx=4, pady=4, sticky="nswe")
            ttk.Label(frm, text=label,  font=("Segoe UI", 8),
                      foreground="gray").pack(pady=(4, 0))
            ttk.Label(frm, textvariable=textvariable,
                      font=("Segoe UI", 13, "bold"), width=6,
                      anchor="center").pack()
            ttk.Label(frm, text=unit, font=("Segoe UI", 8),
                      foreground="gray").pack(pady=(0, 4))

        _sensor_card(sensor_frm, "Temp",  self.sensor_in_temp_var,  "°C", 1, 0)
        _sensor_card(sensor_frm, "RH",    self.sensor_in_humi_var,  "%",  1, 1)
        _sensor_card(sensor_frm, "Dew",   self.sensor_in_dew_var,   "°C", 1, 2)
        _sensor_card(sensor_frm, "Temp",  self.sensor_out_temp_var, "°C", 1, 4)
        _sensor_card(sensor_frm, "RH",    self.sensor_out_humi_var, "%",  1, 5)
        _sensor_card(sensor_frm, "Dew",   self.sensor_out_dew_var,  "°C", 1, 6)

        # Last update
        ttk.Label(sensor_frm, text="Last update:",
                  font=("Segoe UI", 8)).grid(row=2, column=0, sticky="e", padx=5, pady=(2,6))
        ttk.Label(sensor_frm, textvariable=self.sensor_ts_var,
                  font=("Segoe UI", 8),
                  foreground="gray").grid(row=2, column=1, columnspan=6, sticky="w", padx=2, pady=(2,6))

        # --- Weather Station display in Main (card-based, same style) ---
        self._build_weather_panel(right_col)

        # Telemetry
        tele = ttk.LabelFrame(root, text="Telemetry – DTEMF / LTEMF")
        tele.grid(row=1, column=1, sticky="nwe", padx=5, pady=5)
        ttk.Label(tele, text="DTEMF:").grid(row=0, column=0, sticky="e")
        self.lbl_dtemf = ttk.Label(tele, text="-"); self.lbl_dtemf.grid(row=0, column=1, sticky="w", padx=5)
        ttk.Label(tele, text="LTEMF:").grid(row=0, column=2, sticky="e")
        self.lbl_ltemf = ttk.Label(tele, text="-"); self.lbl_ltemf.grid(row=0, column=3, sticky="w", padx=5)
        self.record_var = tk.BooleanVar(value=False)
        chk_csv = ttk.Checkbutton(tele, text="Save CSV", variable=self.record_var, command=self._toggle_telemetry)
        chk_csv.grid(row=1, column=0, sticky="w", pady=4)
        self._ui_refs["save_csv_chk"] = chk_csv
        ttk.Label(tele, text="File:").grid(row=1, column=1, sticky="e")
        self.csv_name_var = tk.StringVar(value=self._default_csv_name())
        ttk.Entry(tele, textvariable=self.csv_name_var, width=44)\
            .grid(row=1, column=2, columnspan=2, sticky="we", padx=5)
        self._ui_refs["tele_frame"] = tele

        # Setting
        setting = ttk.LabelFrame(root, text="Setting")
        setting.grid(row=2, column=0, sticky="nwe", padx=5, pady=5)
        self._ui_refs["setting_frame"] = setting
        f_qs = ttk.Frame(setting); f_qs.pack(fill=tk.X, pady=2)
        ttk.Label(f_qs, text="QSDELAY (µs):").pack(side=tk.LEFT, padx=5)
        self.qsdelay_var = tk.StringVar(value="220")
        qs_entry = ttk.Entry(f_qs, textvariable=self.qsdelay_var, width=10); qs_entry.pack(side=tk.LEFT)
        self._ui_refs["qs_entry"] = qs_entry
        btn_qs_set = ttk.Button(f_qs, text="Set", command=self.apply_qsdelay); btn_qs_set.pack(side=tk.LEFT, padx=4)
        self.qsdelay_live_var = tk.StringVar(value="-")
        ttk.Label(f_qs, text="Value:").pack(side=tk.LEFT, padx=(8, 2))
        ttk.Label(f_qs, textvariable=self.qsdelay_live_var, width=6).pack(side=tk.LEFT)
        ttk.Label(f_qs, text="recommend: 0 – 400", foreground="gray").pack(side=tk.LEFT, padx=8)
        qs_entry.bind("<Return>", lambda _: self.apply_qsdelay())

        f_df = ttk.Frame(setting); f_df.pack(fill=tk.X, pady=2)
        ttk.Label(f_df, text="Frequency (Hz):").pack(side=tk.LEFT, padx=5)
        self.freq_var = tk.StringVar(value="20")
        fr_entry = ttk.Entry(f_df, textvariable=self.freq_var, width=10); fr_entry.pack(side=tk.LEFT)
        self._ui_refs["df_entry"] = fr_entry
        btn_df_set = ttk.Button(f_df, text="Set", command=self.apply_dfreq); btn_df_set.pack(side=tk.LEFT, padx=4)
        # Live DFREQ value (เหมือน QSDELAY Value:)
        self.dfreq_live_var = tk.StringVar(value="-")
        ttk.Label(f_df, text="Value:").pack(side=tk.LEFT, padx=(8, 2))
        ttk.Label(f_df, textvariable=self.dfreq_live_var, width=6).pack(side=tk.LEFT)
        ttk.Label(f_df, text="recommend: 1 – 22", foreground="gray").pack(side=tk.LEFT, padx=8)
        fr_entry.bind("<Return>", lambda _: self.apply_dfreq())

        btn_save_settings = ttk.Button(setting, text="Save Settings", command=self.save_config)
        btn_save_settings.pack(anchor="e", padx=5, pady=4)
        self._ui_refs["save_settings_btn"] = btn_save_settings
        # ===== Temp Control (วางใน Setting) =====
        tempf = ttk.LabelFrame(setting, text="Temp Control")
        tempf.pack(fill=tk.X, padx=4, pady=4)
        self._ui_refs["temp_frame"] = tempf

        temp_enable = ttk.Checkbutton(tempf, text="Enable", variable=self.temp_ctl_enabled)
        temp_enable.grid(row=0, column=0, padx=5, pady=5, sticky="w")

        # LTEMF row
        ttk.Label(tempf, text="Max LTEMF (°C):")\
            .grid(row=0, column=1, padx=5, pady=5, sticky="e")
        temp_max = ttk.Entry(tempf, textvariable=self.max_temp_var, width=8)
        temp_max.grid(row=0, column=2, padx=5, pady=5, sticky="w")
        ttk.Label(tempf, text="(Laser internal — STANDBY if exceeded)",
                  foreground="gray").grid(row=0, column=3, padx=5, sticky="w")

        # DTEMF row
        ttk.Label(tempf, text="Max DTEMF (°C):")\
            .grid(row=1, column=1, padx=5, pady=5, sticky="e")
        temp_dmax = ttk.Entry(tempf, textvariable=self.max_dtemf_var, width=8)
        temp_dmax.grid(row=1, column=2, padx=5, pady=5, sticky="w")
        ttk.Label(tempf, text="(Diode temp — STANDBY if exceeded)",
                  foreground="gray").grid(row=1, column=3, padx=5, sticky="w")

        self._ui_refs["temp_enable"] = temp_enable
        self._ui_refs["temp_max"]    = temp_max
        self._ui_refs["temp_dmax"]   = temp_dmax

        # ---- Control Sliding Roof (under Setting) ----
        roof_group = ttk.LabelFrame(setting, text="Control Sliding Roof")
        roof_group.pack(fill=tk.X, padx=4, pady=4)
        self._ui_refs["roof_frame"] = roof_group
        # roof_group.grid(row=3, column=0, sticky="nwe", padx=4, pady=4)

        frm_roof = ttk.Frame(roof_group); frm_roof.pack(fill=tk.X, padx=6, pady=6)

        btn_roof_open = ttk.Button(frm_roof, text="Open", width=16,
                   command=self.roof_open)
        btn_roof_open.pack(side=tk.LEFT, padx=3)
        btn_roof_close = ttk.Button(frm_roof, text="Close", width=16,
                   command=self.roof_close)
        btn_roof_close.pack(side=tk.LEFT, padx=3)
        # ttk.Button(frm_roof, text="Refresh status", width=18,
        #            command=self.roof_refresh).pack(side=tk.LEFT, padx=3)

        # self.roof_status_var = tk.StringVar(value="Status: -")
        # ttk.Label(frm_roof, textvariable=self.roof_status_var).pack(side=tk.LEFT, padx=10)
        # ttk.Label(f_roof, text="Status: ").pack(side=tk.LEFT, padx=(12,0))

        # self.roof_status_var = tk.StringVar(value="UNKNOWN")
        self.roof_status_var = tk.StringVar(value="N/A")

        self.roof_status_lbl = ttk.Label(frm_roof, textvariable=self.roof_status_var)
        self.roof_status_lbl.pack(side=tk.LEFT, padx=2)
        self._ui_refs["roof_open_btn"] = btn_roof_open
        self._ui_refs["roof_close_btn"] = btn_roof_close
        self._ui_refs["roof_status_lbl"] = self.roof_status_lbl

        # หมายเหตุ: checkbox "Enable auto open/close" ย้ายไปแท็บ Settings/Config แล้ว
        # (ดู _build_config_tab → กรอบ Sliding Roof Timing)

        # self.roof_auto_var = tk.BooleanVar(value=True)
        # ttk.Checkbutton(frm_roof, text="Auto-refresh (5s)",
        #                 variable=self.roof_auto_var,
        #                 command=self.roof_toggle_auto).pack(side=tk.RIGHT, padx=3)

        # Programs group
        prog_box = ttk.LabelFrame(root, text="Scheduled Programs")
        prog_box.grid(row=2, column=1, columnspan=1, sticky="nwe", padx=5, pady=5)
        self._ui_refs["programs_frame"] = prog_box

        toolbar = ttk.Frame(prog_box); toolbar.pack(fill=tk.X, pady=3)
        btn_add_prog = ttk.Button(toolbar, text="+ Add Program", command=self.add_program)
        btn_add_prog.pack(side=tk.LEFT, padx=4)
        btn_start_all = ttk.Button(toolbar, text="Start All", command=self.start_all)
        btn_start_all.pack(side=tk.LEFT, padx=4)
        btn_stop_all = ttk.Button(toolbar, text="Stop All", command=self.stop_all_programs)
        btn_stop_all.pack(side=tk.LEFT, padx=4)

        btn_remove_all = ttk.Button(toolbar, text="Remove All", command=self.remove_all_programs)
        btn_remove_all.pack(side=tk.LEFT, padx=4)
        self._ui_refs["add_program_btn"] = btn_add_prog
        self._ui_refs["start_all_btn"] = btn_start_all
        self._ui_refs["stop_all_btn"] = btn_stop_all
        self._ui_refs["remove_all_btn"] = btn_remove_all

        # 👇 นาฬิกามุมขวา
        self.clock_var = tk.StringVar(value="Time: -")
        ttk.Label(toolbar, textvariable=self.clock_var).pack(side=tk.RIGHT, padx=6)

        self.prog_nb = ttk.Notebook(prog_box); self.prog_nb.pack(fill=tk.BOTH, expand=True)

        # Plots + Logs
        vis = ttk.Panedwindow(root, orient=tk.HORIZONTAL); vis.grid(row=3, column=0, columnspan=2, sticky="nswe", padx=5, pady=5)
        self.plot_frame = ttk.LabelFrame(vis, text="Realtime Charts")
        logs_container = ttk.LabelFrame(vis, text="Logs")
        vis.add(self.plot_frame, weight=3); vis.add(logs_container, weight=2)
        self._ui_refs["charts_frame"] = self.plot_frame
        self._ui_refs["logs_frame"] = logs_container

        # Data Logger indicator — แถบบางล่างสุดของกรอบ Logs (ไม่รบกวน layout หลัก)
        dlog_bar = ttk.Frame(logs_container)
        dlog_bar.pack(side=tk.BOTTOM, fill=tk.X, padx=4, pady=(0, 2))
        self._datalog_main_lbl = ttk.Label(dlog_bar, textvariable=self._datalog_last_var,
                                           font=("Segoe UI", 8), foreground="gray")
        self._datalog_main_lbl.pack(side=tk.LEFT, padx=4)

        nb = ttk.Notebook(logs_container); nb.pack(fill=tk.BOTH, expand=True, padx=4, pady=4)

        tab_all = ttk.Frame(nb); nb.add(tab_all, text="All except Schedule")
        ttk.Button(tab_all, text="Clear", command=self.clear_terminal).pack(anchor="ne", padx=6, pady=4)
        self.log_text = tk.Text(tab_all, height=16); self.log_text.pack(fill=tk.BOTH, expand=True)

        tab_sched = ttk.Frame(nb); nb.add(tab_sched, text="Schedule Logs")
        ttk.Button(tab_sched, text="Clear", command=self.clear_sched_terminal).pack(anchor="ne", padx=6, pady=4)
        self.sched_log_text = tk.Text(tab_sched, height=16); self.sched_log_text.pack(fill=tk.BOTH, expand=True)

        # ---------- Terminal Tab ----------
        tab_term = ttk.Frame(nb); nb.add(tab_term, text="Terminal")
        self._build_terminal_tab(tab_term)

        self._build_config_tab(tab_cfg_inner)
        self._build_network_tab(tab_network_inner)
        self._build_conn_settings_tab(tab_conn_inner)

        # Responsive column weights: left panel | right panel | rain sensor
        # col0=left panel, col1=right panel (programs+logs), col2=sensors
        # minsize ของแต่ละคอลัมน์ = ความกว้างต่ำสุดที่เนื้อหาไม่ถูกตัดตอนย่อหน้าต่าง
        root.columnconfigure(0, weight=2, minsize=320)   # left panel
        root.columnconfigure(1, weight=4, minsize=580)   # Telemetry + Scheduled Programs
        root.columnconfigure(2, weight=2, minsize=460)   # sensors + weather
        root.rowconfigure(3, weight=1)  # vis/charts row expands

    # ------------------------------------------------------------------ #
    #  Terminal Tab                                                        #
    # ------------------------------------------------------------------ #
    def _build_terminal_tab(self, parent):
        """Tab: Manual Command Terminal – ส่งคำสั่งตรงไปยังเลเซอร์"""
        self._term_history: list[str] = []
        self._term_hist_idx: int = -1

        out_frame = ttk.Frame(parent)
        out_frame.pack(fill=tk.BOTH, expand=True, padx=6, pady=(6, 2))

        self.term_text = tk.Text(
            out_frame, height=14, state="disabled",
            bg="#1e1e1e", fg="#d4d4d4", insertbackground="white",
            font=("Consolas", 10),
        )
        self.term_text.pack(side=tk.LEFT, fill=tk.BOTH, expand=True)
        sb = ttk.Scrollbar(out_frame, command=self.term_text.yview)
        sb.pack(side=tk.RIGHT, fill=tk.Y)
        self.term_text.configure(yscrollcommand=sb.set)

        self.term_text.tag_configure("cmd",  foreground="#9cdcfe")
        self.term_text.tag_configure("resp", foreground="#b5cea8")
        self.term_text.tag_configure("err",  foreground="#f44747")
        self.term_text.tag_configure("info", foreground="#dcdcaa")

        quick_frame = ttk.LabelFrame(parent, text="Quick Commands")
        quick_frame.pack(fill=tk.X, padx=6, pady=2)
        quick_cmds = [
            ("STATUS",  "$STATUS ?"), ("DTEMF",   "$DTEMF ?"),
            ("LTEMF",   "$LTEMF ?"),  ("QSDELAY", "$QSDELAY ?"),
            ("DFREQ",   "$DFREQ ?"),  ("PARA",    "$PARA ?"),
            ("FPARA",   "$FPARA ?"),  ("TEXTS",   "$TEXTS ?"),
            ("HELP",    "$HELP ?"),   ("HOURS",   "$HOURS ?"),
        ]
        for i, (label, cmd) in enumerate(quick_cmds):
            ttk.Button(quick_frame, text=label, width=9,
                       command=lambda c=cmd: self._term_send(c),
                       ).grid(row=0, column=i, padx=2, pady=4)

        inp_frame = ttk.Frame(parent)
        inp_frame.pack(fill=tk.X, padx=6, pady=(2, 6))
        ttk.Label(inp_frame, text="Command:").pack(side=tk.LEFT, padx=(0, 4))
        self.term_cmd_var = tk.StringVar()
        self._term_entry = ttk.Entry(inp_frame, textvariable=self.term_cmd_var,
                                     font=("Consolas", 10))
        self._term_entry.pack(side=tk.LEFT, fill=tk.X, expand=True, padx=(0, 4))
        ttk.Button(inp_frame, text="Send",  width=8,
                   command=self._term_send_from_entry).pack(side=tk.LEFT, padx=2)
        ttk.Button(inp_frame, text="Clear", width=8,
                   command=self._term_clear).pack(side=tk.LEFT, padx=2)

        self._term_entry.bind("<Return>", lambda _: self._term_send_from_entry())
        self._term_entry.bind("<Up>",     self._term_hist_up)
        self._term_entry.bind("<Down>",   self._term_hist_down)

        self._term_print("info", "Terminal ready. Type a command (e.g. $STATUS ?) and press Enter or Send.")
        self._term_print("info", "Arrow Up/Down to recall previous commands  |  Quick buttons above for common commands")

    def _term_print(self, tag: str, text: str):
        def _insert():
            self.term_text.configure(state="normal")
            ts = datetime.now(TZ).strftime("%H:%M:%S")
            self.term_text.insert(tk.END, f"[{ts}] {text}\n", tag)
            self.term_text.configure(state="disabled")
            self.term_text.see(tk.END)
        self.after(0, _insert)

    def _term_clear(self):
        self.term_text.configure(state="normal")
        self.term_text.delete("1.0", tk.END)
        self.term_text.configure(state="disabled")

    def _term_send_from_entry(self):
        cmd = self.term_cmd_var.get().strip()
        if not cmd:
            return
        self.term_cmd_var.set("")
        self._term_send(cmd)

    def _term_send(self, cmd: str):
        if not self.laser:
            self._term_print("err", "Not connected. Please connect first.")
            return
        if not self._term_history or self._term_history[-1] != cmd:
            self._term_history.append(cmd)
        self._term_hist_idx = -1
        self._term_print("cmd", f">>> {cmd}")

        def worker():
            try:
                resp = self.laser.send_cmd(cmd)
                if resp:
                    self._term_print("resp", f"    {resp}")
                else:
                    self._term_print("info", "    (no response)")
                self._log_laser_io(cmd, resp=resp, panel=False, origin="terminal")
            except Exception as e:
                self._term_print("err", f"    ERROR: {e}")
                self._log_laser_io(cmd, err=e, panel=False, origin="terminal")

        threading.Thread(target=worker, daemon=True).start()

    def _term_hist_up(self, event):
        if not self._term_history:
            return
        if self._term_hist_idx == -1:
            self._term_hist_idx = len(self._term_history) - 1
        else:
            self._term_hist_idx = max(0, self._term_hist_idx - 1)
        self.term_cmd_var.set(self._term_history[self._term_hist_idx])
        self._term_entry.icursor(tk.END)

    def _term_hist_down(self, event):
        if not self._term_history or self._term_hist_idx == -1:
            return
        if self._term_hist_idx < len(self._term_history) - 1:
            self._term_hist_idx += 1
            self.term_cmd_var.set(self._term_history[self._term_hist_idx])
        else:
            self._term_hist_idx = -1
            self.term_cmd_var.set("")
        self._term_entry.icursor(tk.END)

    def _build_config_tab(self, parent):
        """Tab 2: กำหนด roof_api_base, limit_api_url และ logs directory"""
        parent.columnconfigure(0, weight=1)
        parent.columnconfigure(1, weight=1)

        conn_cfg = ttk.LabelFrame(parent, text="Laser Connection Settings")
        self._ui_refs["cfg_conn_frame"] = conn_cfg
        conn_cfg.grid(row=0, column=0, columnspan=2, sticky="nwe", padx=8, pady=(8, 8))
        conn_cfg.columnconfigure(1, weight=1)

        self.ip_var = tk.StringVar(value="127.0.0.1")
        # Port เป็น StringVar เพื่อให้ 'เว้นว่างได้' (ไม่ต้องระบุ Port)
        # ถ้าเว้นว่างจะใช้ DEFAULT_LASER_PORT อัตโนมัติ
        self.port_var = tk.StringVar(value="")
        self.user_var = tk.StringVar(value="VR70AB07")

        ttk.Label(conn_cfg, text="IP").grid(row=0, column=0, sticky="w", padx=6, pady=4)
        ip_entry = ttk.Entry(conn_cfg, textvariable=self.ip_var, width=20)
        ip_entry.grid(row=0, column=1, sticky="w", padx=6, pady=4)

        ttk.Label(conn_cfg, text="Port").grid(row=1, column=0, sticky="w", padx=6, pady=4)
        port_entry = ttk.Entry(conn_cfg, textvariable=self.port_var, width=10)
        port_entry.grid(row=1, column=1, sticky="w", padx=6, pady=4)
        ttk.Label(conn_cfg, text=f"(optional — default {DEFAULT_LASER_PORT})",
                  foreground="gray").grid(row=1, column=2, sticky="w", padx=6, pady=4)

        ttk.Label(conn_cfg, text="User").grid(row=2, column=0, sticky="w", padx=6, pady=4)
        user_entry = ttk.Entry(conn_cfg, textvariable=self.user_var, width=16)
        user_entry.grid(row=2, column=1, sticky="w", padx=6, pady=4)

        self._ui_refs["ip_entry"] = ip_entry
        self._ui_refs["port_entry"] = port_entry
        self._ui_refs["user_entry"] = user_entry

        self.roof_api_base_var = tk.StringVar(value=str(getattr(self, "roof_api_base", "")))
        self.limit_api_url_var = tk.StringVar(value=str(getattr(self, "limit_api_url", "")))
        self.log_dir_var = tk.StringVar(value=str(getattr(self, "log_dir", LOG_DIR)))

        # Two independent column containers so frames stack vertically without
        # row-height coupling between the columns (keeps both sides balanced).
        left_col = ttk.Frame(parent)
        left_col.grid(row=1, column=0, sticky="nwe")
        left_col.columnconfigure(0, weight=1)
        right_col = ttk.Frame(parent)
        right_col.grid(row=1, column=1, sticky="nwe")
        right_col.columnconfigure(0, weight=1)

        # ---- [LEFT] Roof Settings ----
        roof_lf = ttk.LabelFrame(left_col, text="Roof Settings")
        self._ui_refs["cfg_roof_frame"] = roof_lf
        roof_lf.grid(row=0, column=0, sticky="nwe", padx=8, pady=(8, 8))
        roof_lf.columnconfigure(1, weight=1)

        ttk.Label(roof_lf, text="roof_api_base").grid(row=0, column=0, sticky="w", padx=6, pady=4)
        ttk.Entry(roof_lf, textvariable=self.roof_api_base_var, width=44).grid(row=0, column=1, sticky="we", padx=6, pady=4)

        ttk.Label(roof_lf, text="limit_api_url").grid(row=1, column=0, sticky="w", padx=6, pady=4)
        ttk.Entry(roof_lf, textvariable=self.limit_api_url_var, width=44).grid(row=1, column=1, sticky="we", padx=6, pady=4)

        self.prefire_open_sec_var = tk.DoubleVar(value=float(getattr(self, "roof_preopen_sec", 15)))
        self.postrest_close_sec_var = tk.DoubleVar(value=float(getattr(self, "roof_postclose_sec", 3)))

        ttk.Label(roof_lf, text="Pre-open lead (sec)").grid(row=2, column=0, sticky="w", padx=6, pady=4)
        ttk.Entry(roof_lf, textvariable=self.prefire_open_sec_var, width=10).grid(row=2, column=1, sticky="w", padx=6, pady=4)

        ttk.Label(roof_lf, text="Post-close delay (sec)").grid(row=3, column=0, sticky="w", padx=6, pady=4)
        ttk.Entry(roof_lf, textvariable=self.postrest_close_sec_var, width=10).grid(row=3, column=1, sticky="w", padx=6, pady=4)

        ttk.Label(roof_lf, text="Used by auto open/close around FIRE/REST", foreground="gray")\
            .grid(row=4, column=0, columnspan=2, sticky="w", padx=6, pady=(0, 6))

        # Auto open/close toggle (ย้ายมาจากหน้า Main)
        self.roof_auto_sched_cb = ttk.Checkbutton(
            roof_lf,
            text="Enable auto open (T-15s) / auto close (+3s)",
            variable=self.roof_auto_sched_var,
        )
        self.roof_auto_sched_cb.grid(row=5, column=0, columnspan=2, sticky="w", padx=6, pady=(2, 6))
        self._ui_refs["roof_auto_cb"] = self.roof_auto_sched_cb
        self._update_roof_auto_label()

        # ---- [RIGHT] Logs & System Settings ----
        logs_lf = ttk.LabelFrame(right_col, text="Logs & System Settings")
        logs_lf.grid(row=0, column=0, sticky="nwe", padx=8, pady=(8, 8))
        logs_lf.columnconfigure(1, weight=1)

        ttk.Label(logs_lf, text="Logs directory").grid(row=0, column=0, sticky="w", padx=6, pady=4)
        ttk.Entry(logs_lf, textvariable=self.log_dir_var, width=44).grid(row=0, column=1, sticky="we", padx=6, pady=4)

        def browse_dir():
            try:
                d = filedialog.askdirectory(title="Select logs directory")
                if d:
                    self.log_dir_var.set(d)
            except Exception:
                pass

        ttk.Button(logs_lf, text="Browse", command=browse_dir).grid(row=0, column=2, padx=6, pady=4)

        if not hasattr(self, "safety_fire_enabled_var"):
            self.safety_fire_enabled_var = tk.BooleanVar(value=bool(getattr(self, "safety_fire_enabled", True)))

        def _on_toggle_safety():
            self.safety_fire_enabled = bool(self.safety_fire_enabled_var.get())
            try:
                self.log(f"Safety Fire = {'ON' if self.safety_fire_enabled else 'OFF'}")
            except Exception:
                pass

        ttk.Checkbutton(
            logs_lf,
            text="Enable Safety Fire (Block FIRE when Roof != ON)",
            variable=self.safety_fire_enabled_var,
            command=_on_toggle_safety
        ).grid(row=1, column=0, columnspan=3, sticky="w", padx=6, pady=4)

        ttk.Checkbutton(
            logs_lf,
            text="Enable Monday STANDBY warmup logic",
            variable=self.monday_warmup_enabled_var
        ).grid(row=2, column=0, columnspan=3, sticky="w", padx=6, pady=(0, 4))

        ttk.Label(logs_lf, text="Warmup lead (min)").grid(row=3, column=0, sticky="w", padx=6, pady=4)
        ttk.Entry(logs_lf, textvariable=self.monday_warmup_lead_min_var, width=10).grid(row=3, column=1, sticky="w", padx=6, pady=4)

        ttk.Label(logs_lf, text="DTEMF ready >= (°C)").grid(row=4, column=0, sticky="w", padx=6, pady=4)
        ttk.Entry(logs_lf, textvariable=self.monday_warmup_threshold_var, width=10).grid(row=4, column=1, sticky="w", padx=6, pady=4)

        # ---- [RIGHT COL 1] Data Logger (continuous CSV) ----
        dlog_lf = ttk.LabelFrame(right_col, text="Data Logger (continuous CSV — one file per day)")
        dlog_lf.grid(row=1, column=0, sticky="nwe", padx=8, pady=(0, 8))
        dlog_lf.columnconfigure(1, weight=1)
        self._ui_refs["cfg_datalog_frame"] = dlog_lf

        def _toggle_datalog():
            self._apply_datalog_enabled(bool(self.datalog_enabled_var.get()))
        ttk.Checkbutton(dlog_lf, text="Enable Data Logger automatically (lock file against edits)",
                        variable=self.datalog_enabled_var,
                        command=_toggle_datalog
                        ).grid(row=0, column=0, columnspan=3, sticky="w", padx=6, pady=(6, 2))

        ttk.Label(dlog_lf, text="Log directory").grid(row=1, column=0, sticky="w", padx=6, pady=4)
        ttk.Entry(dlog_lf, textvariable=self.datalog_dir_var, width=44).grid(
            row=1, column=1, sticky="we", padx=4, pady=4)

        def _browse_datalog_dir():
            try:
                d = filedialog.askdirectory(title="Select Data Logger directory")
                if d:
                    self.datalog_dir_var.set(d)
            except Exception:
                pass
        ttk.Button(dlog_lf, text="Browse", command=_browse_datalog_dir).grid(
            row=1, column=2, padx=6, pady=4)
        ttk.Label(dlog_lf, text="Leave empty = use the system Logs directory",
                  foreground="gray").grid(row=2, column=1, columnspan=2, sticky="w", padx=4)

        ttk.Label(dlog_lf, text="Log interval (s):").grid(row=3, column=0, sticky="w", padx=6, pady=4)
        ttk.Entry(dlog_lf, textvariable=self.datalog_interval_var, width=8).grid(
            row=3, column=1, sticky="w", padx=4, pady=4)
        ttk.Label(dlog_lf, text="Logging interval (default 300 = 5 min)",
                  foreground="gray").grid(row=3, column=2, sticky="w", padx=6)

        ttk.Label(dlog_lf, text="Status:").grid(row=4, column=0, sticky="w", padx=6, pady=(0, 6))
        ttk.Label(dlog_lf, textvariable=self._datalog_status_var,
                  foreground="gray").grid(row=4, column=1, columnspan=2, sticky="w", padx=4, pady=(0, 6))

        ttk.Label(dlog_lf,
                  text="Logs continuously (includes Laser status column) · file datalog_YYYYMMDD.csv\nWhile logging, others can read but cannot edit/delete it until the app closes",
                  foreground="gray", justify="left").grid(
            row=5, column=0, columnspan=3, sticky="w", padx=6, pady=(0, 6))

        ttk.Separator(dlog_lf, orient="horizontal").grid(
            row=6, column=0, columnspan=3, sticky="we", padx=6, pady=(2, 4))

        def _toggle_schedlog():
            try:
                self.schedlog_enabled = bool(self.schedlog_enabled_var.get())
            except Exception:
                pass
        self.schedlog_enabled_cb = ttk.Checkbutton(
            dlog_lf,
            text="Log Schedule/Event entries as JSON (schedule_YYYYMMDD.jsonl)",
            variable=self.schedlog_enabled_var,
            command=_toggle_schedlog)
        self.schedlog_enabled_cb.grid(row=7, column=0, columnspan=3, sticky="w", padx=6, pady=(0, 2))
        self._ui_refs["cfg_schedlog_cb"] = self.schedlog_enabled_cb
        ttk.Label(dlog_lf,
                  text="Logs program/schedule events, one line per event (for later review)",
                  foreground="gray", justify="left").grid(
            row=8, column=0, columnspan=3, sticky="w", padx=6, pady=(0, 6))

        # ---- [LEFT COL 0] Temp & RH Sensor Settings ----
        sensor_lf = ttk.LabelFrame(right_col, text="Temp & RH Sensor Settings")
        self._ui_refs["cfg_sensor_frame"] = sensor_lf
        sensor_lf.grid(row=2, column=0, sticky="nwe", padx=8, pady=(0, 8))
        sensor_lf.columnconfigure(1, weight=0)
        sensor_lf.columnconfigure(3, weight=1)   # trailing spacer absorbs slack

        def _toggle_sensor_from_settings():
            self._apply_sensor_enabled(bool(self.sensor_enabled_var.get()))
        ttk.Checkbutton(sensor_lf, text="Enable Temp & RH Sensor",
                         variable=self.sensor_enabled_var,
                         command=_toggle_sensor_from_settings,
        ).grid(row=0, column=0, columnspan=4, sticky="w", padx=6, pady=(6, 2))

        ttk.Label(sensor_lf, text="sensor_api_url:").grid(row=1, column=0, sticky="w", padx=6, pady=4)
        ttk.Entry(sensor_lf, textvariable=self.sensor_api_url_var).grid(row=1, column=1, columnspan=3, sticky="we", padx=6, pady=4)
        ttk.Label(sensor_lf, text="(e.g. http://192.168.49.8:8000/api/sensor)", foreground="gray").grid(row=2, column=1, columnspan=3, sticky="w", padx=6, pady=(0, 4))

        ttk.Label(sensor_lf, text="Request timeout (s):").grid(row=3, column=0, sticky="w", padx=6, pady=4)
        ttk.Entry(sensor_lf, textvariable=self.sensor_timeout_var, width=8).grid(row=3, column=1, sticky="w", padx=6, pady=4)
        ttk.Label(sensor_lf, text="HTTP timeout per request", foreground="gray").grid(row=3, column=2, sticky="w", padx=6)

        ttk.Label(sensor_lf, text="Poll interval (s):").grid(row=4, column=0, sticky="w", padx=6, pady=4)
        ttk.Entry(sensor_lf, textvariable=self.sensor_interval_var, width=8).grid(row=4, column=1, sticky="w", padx=6, pady=4)
        ttk.Label(sensor_lf, text="Fetch interval (recommended 5–30 s)", foreground="gray").grid(row=4, column=2, sticky="w", padx=6)

        ttk.Label(sensor_lf, text="Stale threshold (s):").grid(row=5, column=0, sticky="w", padx=6, pady=4)
        ttk.Entry(sensor_lf, textvariable=self.sensor_stale_var, width=8).grid(row=5, column=1, sticky="w", padx=6, pady=4)
        ttk.Label(sensor_lf, text="How long before showing N/A when unreadable", foreground="gray").grid(row=5, column=2, sticky="w", padx=6)

        # ---- [LEFT COL 0] Rain Sensor Settings ----
        rain_lf = ttk.LabelFrame(left_col, text="Rain Sensor Settings")
        self._ui_refs["cfg_rain_frame"] = rain_lf
        rain_lf.grid(row=1, column=0, sticky="nwe", padx=8, pady=(0, 8))
        rain_lf.columnconfigure(1, weight=1)

        def _toggle_rain_from_settings():
            self._apply_rain_enabled(bool(self.rain_enabled_var.get()))
        ttk.Checkbutton(
            rain_lf, text="Enable Rain Sensor",
            variable=self.rain_enabled_var,
            command=_toggle_rain_from_settings,
        ).grid(row=0, column=0, columnspan=3, sticky="w", padx=6, pady=(8, 2))

        ttk.Label(rain_lf, text="rain_api_url").grid(row=1, column=0, sticky="w", padx=6, pady=4)
        ttk.Entry(rain_lf, textvariable=self.rain_api_url_var, width=44).grid(row=1, column=1, sticky="we", padx=6, pady=4)
        ttk.Label(rain_lf, text="(e.g. http://192.168.3.150:8000/api/rain)",
                  foreground="gray").grid(row=1, column=2, padx=6, sticky="w")

        rain_timing = ttk.LabelFrame(rain_lf, text="Rain Sensor Timing")
        rain_timing.grid(row=2, column=0, columnspan=3, sticky="we", padx=6, pady=(4, 6))
        rain_timing.columnconfigure(2, weight=1)

        ttk.Label(rain_timing, text="Request timeout (s):").grid(row=0, column=0, sticky="w", padx=6, pady=4)
        ttk.Entry(rain_timing, textvariable=self.rain_timeout_var, width=8).grid(row=0, column=1, sticky="w", padx=4, pady=4)
        ttk.Label(rain_timing, text="HTTP timeout per request (recommended 1.5–5)",
                  foreground="gray").grid(row=0, column=2, sticky="w", padx=6)

        ttk.Label(rain_timing, text="Stale threshold (s):").grid(row=1, column=0, sticky="w", padx=6, pady=4)
        ttk.Entry(rain_timing, textvariable=self.rain_stale_var, width=8).grid(row=1, column=1, sticky="w", padx=4, pady=4)
        ttk.Label(rain_timing, text="How long before showing N/A when unreadable (recommended 5–30)",
                  foreground="gray").grid(row=1, column=2, sticky="w", padx=6)

        ttk.Label(rain_timing, text="Poll interval (s):").grid(row=2, column=0, sticky="w", padx=6, pady=4)
        ttk.Entry(rain_timing, textvariable=self.rain_interval_var, width=8).grid(row=2, column=1, sticky="w", padx=4, pady=4)
        ttk.Label(rain_timing, text="Fetch interval (recommended 1–5 s)",
                  foreground="gray").grid(row=2, column=2, sticky="w", padx=6)

        ttk.Separator(rain_timing, orient="horizontal").grid(
            row=3, column=0, columnspan=3, sticky="we", padx=6, pady=(4, 4))
        ttk.Label(rain_timing, text="Rain decision source:").grid(
            row=4, column=0, sticky="w", padx=6, pady=(0, 2))
        _rb = ttk.Frame(rain_timing)
        _rb.grid(row=4, column=1, columnspan=2, sticky="w", padx=4, pady=(0, 2))
        ttk.Radiobutton(_rb, text="API is_raining", value="api",
                        variable=self.rain_decision_mode_var).pack(side="left", padx=(0, 10))
        ttk.Radiobutton(_rb, text="Intensity ≥ threshold", value="intensity",
                        variable=self.rain_decision_mode_var).pack(side="left", padx=(0, 10))
        ttk.Radiobutton(_rb, text="Either", value="either",
                        variable=self.rain_decision_mode_var).pack(side="left")
        ttk.Label(rain_timing, text="Intensity threshold (mm/hr):").grid(row=5, column=0, sticky="w", padx=6, pady=4)
        ttk.Entry(rain_timing, textvariable=self.rain_intensity_threshold_var, width=8).grid(row=5, column=1, sticky="w", padx=4, pady=4)
        ttk.Label(rain_timing, text="used by Intensity / Either modes (0 = disabled)",
                  foreground="gray").grid(row=5, column=2, sticky="w", padx=6)

        # ---- Auto-restart after rain (optional) ----
        auto_rs = ttk.LabelFrame(rain_lf, text="Auto-restart after rain (optional)")
        auto_rs.grid(row=3, column=0, columnspan=3, sticky="we", padx=6, pady=(4, 6))
        auto_rs.columnconfigure(2, weight=1)
        self._ui_refs["cfg_auto_restart_frame"] = auto_rs

        def _toggle_auto_restart():
            self._apply_auto_restart_enabled(bool(self.auto_restart_enabled_var.get()))
        ttk.Checkbutton(
            auto_rs,
            text="Auto-start programs stopped by rain once it has stayed dry long enough",
            variable=self.auto_restart_enabled_var,
            command=_toggle_auto_restart,
        ).grid(row=0, column=0, columnspan=3, sticky="w", padx=6, pady=(4, 2))

        ttk.Label(auto_rs, text="Dry wait (minutes):").grid(row=1, column=0, sticky="w", padx=6, pady=4)
        ttk.Entry(auto_rs, textvariable=self.auto_restart_delay_var, width=8).grid(row=1, column=1, sticky="w", padx=4, pady=4)
        ttk.Label(auto_rs, text="It must stay dry this long before restarting (default 30)",
                  foreground="gray").grid(row=1, column=2, sticky="w", padx=6)
        ttk.Label(auto_rs,
                  text="Requires the Rain Sensor online and the Laser connected to auto-start",
                  foreground="gray").grid(row=2, column=0, columnspan=3, sticky="w", padx=6, pady=(0, 4))

        # ---- [FULL WIDTH row 4] Weather Station (CR300) Settings ----
        wx_lf = ttk.LabelFrame(parent, text="Weather Station (CR300) Settings")
        self._ui_refs["cfg_weather_frame"] = wx_lf
        wx_lf.grid(row=2, column=0, columnspan=2, sticky="nwe", padx=8, pady=(0, 8))
        wx_lf.columnconfigure(1, weight=1)

        def _toggle_weather_from_settings():
            self._apply_weather_enabled(bool(self.weather_enabled_var.get()))
        ttk.Checkbutton(
            wx_lf, text="Enable Weather Station",
            variable=self.weather_enabled_var,
            command=_toggle_weather_from_settings,
        ).grid(row=0, column=0, columnspan=3, sticky="w", padx=6, pady=(8, 2))

        ttk.Label(wx_lf, text="weather_api_base").grid(row=1, column=0, sticky="w", padx=6, pady=4)
        ttk.Entry(wx_lf, textvariable=self.weather_api_base_var, width=44).grid(
            row=1, column=1, sticky="we", padx=6, pady=4)
        ttk.Label(wx_lf, text="(e.g. http://192.168.3.77:8000 or .../api/cr300 — a full .../live URL also works)",
                  foreground="gray").grid(row=1, column=2, padx=6, sticky="w")

        ttk.Label(wx_lf, text="Stream").grid(row=2, column=0, sticky="w", padx=6, pady=4)
        ttk.Combobox(wx_lf, textvariable=self.weather_stream_var, width=10, state="readonly",
                     values=("live", "averaged")).grid(row=2, column=1, sticky="w", padx=6, pady=4)
        ttk.Label(wx_lf, text="live = real-time ~60s · averaged = hourly average",
                  foreground="gray").grid(row=2, column=2, sticky="w", padx=6)

        wx_timing = ttk.LabelFrame(wx_lf, text="Weather Timing")
        wx_timing.grid(row=3, column=0, columnspan=3, sticky="we", padx=6, pady=(4, 6))
        wx_timing.columnconfigure(2, weight=1)

        ttk.Label(wx_timing, text="Request timeout (s):").grid(row=0, column=0, sticky="w", padx=6, pady=4)
        ttk.Entry(wx_timing, textvariable=self.weather_timeout_var, width=8).grid(row=0, column=1, sticky="w", padx=4, pady=4)
        ttk.Label(wx_timing, text="HTTP timeout per request (recommended 3–10)",
                  foreground="gray").grid(row=0, column=2, sticky="w", padx=6)

        ttk.Label(wx_timing, text="Poll interval (s):").grid(row=1, column=0, sticky="w", padx=6, pady=4)
        ttk.Entry(wx_timing, textvariable=self.weather_interval_var, width=8).grid(row=1, column=1, sticky="w", padx=4, pady=4)
        ttk.Label(wx_timing, text="Fetch interval (live 30–60, averaged 300–600)",
                  foreground="gray").grid(row=1, column=2, sticky="w", padx=6)

        ttk.Label(wx_timing, text="Stale threshold (s):").grid(row=2, column=0, sticky="w", padx=6, pady=4)
        ttk.Entry(wx_timing, textvariable=self.weather_stale_var, width=8).grid(row=2, column=1, sticky="w", padx=4, pady=4)
        ttk.Label(wx_timing, text="No new record for this long → Stale; values cleared (live 180–600; averaged min 2 h)",
                  foreground="gray").grid(row=2, column=2, sticky="w", padx=6)

        btns = ttk.Frame(parent)
        btns.grid(row=3, column=1, sticky="se", padx=8, pady=(4, 8))
        btn_cfg_save = ttk.Button(btns, text="Apply & Save", command=self._apply_and_save_config)
        btn_cfg_save.pack(side=tk.RIGHT, padx=4)
        self._ui_refs["config_save_btn"] = btn_cfg_save

    # ------------------------------------------------------------------ #
    #  Weather Station panel (Main tab)                                    #
    # ------------------------------------------------------------------ #
    def _build_weather_panel(self, parent):
        """การ์ด Weather Station ในแท็บ Main — แสดงค่าจาก weather station
        (ทุกช่องเริ่มเป็น '-' รอต่อ API ภายหลัง — ใช้ self._wx_vars[...] อัปเดต)"""
        wx = ttk.LabelFrame(parent, text="Weather Station")
        wx.pack(fill="x", pady=(0, 6))
        self._ui_refs["weather_frame"] = wx
        v = self._wx_vars

        # ---- header: status · Rec · Batt ----
        head = ttk.Frame(wx)
        head.grid(row=0, column=0, columnspan=4, sticky="we", padx=6, pady=(4, 2))
        self._wx_status_lbl = ttk.Label(head, textvariable=self._wx_status_var,
                                        font=("Segoe UI", 8, "bold"),
                                        foreground="gray")
        self._wx_status_lbl.pack(side="left")
        ttk.Label(head, text="  ·  Rec ", font=("Segoe UI", 8),
                  foreground="gray").pack(side="left")
        ttk.Label(head, textvariable=v["RecNum"], font=("Segoe UI", 8)).pack(side="left")
        ttk.Label(head, text="   Batt ", font=("Segoe UI", 8),
                  foreground="gray").pack(side="left")
        ttk.Label(head, textvariable=v["BattV"], font=("Segoe UI", 8)).pack(side="left")
        ttk.Label(head, text=" V", font=("Segoe UI", 8),
                  foreground="gray").pack(side="left")

        # ---- primary 4 cards ----
        def card(label, var, unit, col):
            frm = ttk.Frame(wx, relief="groove", borderwidth=1)
            frm.grid(row=1, column=col, padx=4, pady=4, sticky="nswe")
            ttk.Label(frm, text=label, font=("Segoe UI", 8),
                      foreground="gray").pack(pady=(4, 0))
            ttk.Label(frm, textvariable=var, font=("Segoe UI", 13, "bold"),
                      width=6, anchor="center").pack()
            ttk.Label(frm, text=unit, font=("Segoe UI", 8),
                      foreground="gray").pack(pady=(0, 4))
        card("Air temp", v["AirT_C"],  "°C",  0)
        card("Humidity", v["RH"],      "%",   1)
        card("Wind",     v["WS_ms"],   "m/s", 2)
        card("Rain",     v["Rain_mm"], "mm",  3)
        for c in range(4):
            wx.columnconfigure(c, weight=1)   # 4 การ์ดหลักกระจายเต็มความกว้าง

        # ---- grouped detail (2×2 mini frames) ----
        groups = [
            ("Wind", [("Dir", "WindDir", "°"), ("Gust", "MaxWS_ms", "m/s"),
                      ("Prev", "WSPrev", "m/s"), ("Invalid", "Invalid_Wind", "")]),
            ("Solar / Light", [("SlrFD", "SlrFD_W", "W/m²"), ("SlrTF", "SlrTF_MJ", "MJ"),
                               ("PPFD", "PPFD", "µmol")]),
            ("Pressure / Tilt", [("BP", "BP_mbar", "mbar"), ("VP", "VP_mbar", "mbar"),
                                 ("Tilt NS", "TiltNS_deg", "°"), ("Tilt WE", "TiltWE_deg", "°")]),
            ("Soil (CS655)", [("VWC", "VWC", ""), ("EC", "EC", ""), ("Temp", "T", "°C"),
                              ("PA", "PA", ""), ("VR", "VR", "")]),
        ]
        gf = ttk.Frame(wx)
        gf.grid(row=2, column=0, columnspan=4, sticky="nwe", padx=4, pady=(2, 2))
        gf.columnconfigure(0, weight=1)
        gf.columnconfigure(1, weight=1)       # 2 คอลัมน์กลุ่มย่อยกว้างเท่ากัน
        for i, (title, items) in enumerate(groups):
            lf = ttk.LabelFrame(gf, text=title)
            lf.grid(row=i // 2, column=i % 2, sticky="nsew", padx=4, pady=4)
            lf.columnconfigure(1, weight=1)    # ดันค่าไปชิดขวาเต็มกล่อง
            for r, (lbl, key, unit) in enumerate(items):
                ttk.Label(lf, text=lbl, font=("Segoe UI", 8),
                          foreground="gray").grid(row=r, column=0, sticky="w", padx=(6, 8), pady=1)
                ttk.Label(lf, textvariable=v[key], font=("Segoe UI", 9, "bold")
                          ).grid(row=r, column=1, sticky="e", padx=(0, 3), pady=1)
                ttk.Label(lf, text=unit, font=("Segoe UI", 8),
                          foreground="gray").grid(row=r, column=2, sticky="w", padx=(0, 6), pady=1)

        # ---- last update ----
        ttk.Label(wx, text="Last update:", font=("Segoe UI", 8)
                  ).grid(row=3, column=0, sticky="e", padx=5, pady=(0, 6))
        ttk.Label(wx, textvariable=self._wx_ts_var, font=("Segoe UI", 8),
                  foreground="gray").grid(row=3, column=1, columnspan=3, sticky="w",
                                          padx=2, pady=(0, 6))

    # ------------------------------------------------------------------ #
    #  Network Scanner Tab                                                 #
    # ------------------------------------------------------------------ #
    def _build_network_tab(self, parent):
        """Tab: Network Scanner — scan หาอุปกรณ์ใน subnet (แบบ Advanced IP Scanner)"""
        parent.columnconfigure(0, weight=1)
        parent.rowconfigure(1, weight=1)
        self._scan_all = []                 # ผลลัพธ์ทั้งหมด (แหล่งข้อมูลหลักของตาราง)
        self._scan_sort_key = ("ip", False) # (คอลัมน์, เรียงกลับ)

        # ---- Top controls ----
        ctrl = ttk.LabelFrame(parent, text="Scan Settings")
        ctrl.grid(row=0, column=0, sticky="nwe", padx=10, pady=(10, 4))
        ctrl.columnconfigure(3, weight=1)

        ttk.Label(ctrl, text="Subnet (e.g. 192.168.1):").grid(
            row=0, column=0, padx=8, pady=8, sticky="w")
        self._scan_subnet_var = tk.StringVar(value="192.168.1")
        _scan_subnet_ent = ttk.Entry(ctrl, textvariable=self._scan_subnet_var, width=18)
        _scan_subnet_ent.grid(row=0, column=1, padx=4, pady=8, sticky="w")
        self._ui_refs["scan_subnet_entry"] = _scan_subnet_ent

        # สแกนแบบ Ping ทุกเครื่อง (เหมือน Advanced IP Scanner)

        ttk.Label(ctrl, text="Timeout (s):").grid(row=0, column=4, padx=(12, 4), sticky="w")
        self._scan_timeout_var = tk.DoubleVar(value=0.3)
        ttk.Entry(ctrl, textvariable=self._scan_timeout_var, width=6).grid(
            row=0, column=5, padx=4, sticky="w")

        ttk.Label(ctrl, text="Range:").grid(row=0, column=6, padx=(12, 4), sticky="w")
        self._scan_start_var = tk.IntVar(value=1)
        self._scan_end_var   = tk.IntVar(value=254)
        ttk.Entry(ctrl, textvariable=self._scan_start_var, width=5).grid(
            row=0, column=7, padx=2, sticky="w")
        ttk.Label(ctrl, text="–").grid(row=0, column=8)
        ttk.Entry(ctrl, textvariable=self._scan_end_var, width=5).grid(
            row=0, column=9, padx=2, sticky="w")

        self._scan_btn = ttk.Button(ctrl, text="▶  Start Scan", command=self._net_scan_start)
        self._scan_btn.grid(row=0, column=10, padx=(16, 8), pady=8)
        self._ui_refs["scan_start_btn"] = self._scan_btn

        self._scan_stop_btn = ttk.Button(ctrl, text="■  Stop", state="disabled",
                                          command=self._net_scan_stop)
        self._scan_stop_btn.grid(row=0, column=11, padx=(0, 8), pady=8)

        # ---- progress + status ----
        prog_frame = ttk.Frame(parent)
        prog_frame.grid(row=1, column=0, sticky="we", padx=10, pady=2)
        prog_frame.columnconfigure(0, weight=1)

        self._scan_progress = ttk.Progressbar(prog_frame, mode="determinate", length=400)
        self._scan_progress.grid(row=0, column=0, sticky="we", padx=(0, 8))
        self._scan_status_var = tk.StringVar(value="Ready")
        ttk.Label(prog_frame, textvariable=self._scan_status_var, width=40).grid(
            row=0, column=1, sticky="w")

        # ช่องค้นหา — กรองตาราง (IP / MAC / Name)
        ttk.Label(prog_frame, text="🔍 Search:").grid(row=0, column=2, padx=(12, 4), sticky="e")
        self._scan_search_var = tk.StringVar()
        _search_ent = ttk.Entry(prog_frame, textvariable=self._scan_search_var, width=22)
        _search_ent.grid(row=0, column=3, sticky="w")
        self._scan_search_var.trace_add("write", lambda *a: self._scan_refresh())
        self._ui_refs["scan_search_entry"] = _search_ent

        # ---- results table ----
        result_frame = ttk.LabelFrame(parent, text="Found Devices")
        result_frame.grid(row=2, column=0, sticky="nswe", padx=10, pady=(4, 10))
        result_frame.columnconfigure(0, weight=1)
        result_frame.rowconfigure(0, weight=1)
        parent.rowconfigure(2, weight=1)

        # คอลัมน์แบบเดียวกับ Advanced IP Scanner
        cols = ("status", "name", "ip", "manufacturer", "mac", "comments")
        self._scan_tree = ttk.Treeview(result_frame, columns=cols,
                                        show="headings", height=14,
                                        selectmode="extended")
        self._ui_refs["scan_results_tree"] = self._scan_tree
        for col, w, txt, anchor in [
            ("status",        56, "Status",       "center"),
            ("name",         190, "Name",         "w"),
            ("ip",           130, "IP",           "w"),
            ("manufacturer", 170, "Manufacturer", "w"),
            ("mac",          150, "MAC address",  "w"),
            ("comments",     210, "Comments",     "w"),
        ]:
            # คลิกหัวคอลัมน์เพื่อจัดเรียง (เหมือน Advanced IP Scanner)
            self._scan_tree.heading(col, text=txt,
                                    command=lambda c=col: self._scan_sort_col(c))
            self._scan_tree.column(col, width=w, minwidth=50, anchor=anchor)

        vsb = ttk.Scrollbar(result_frame, orient="vertical",
                             command=self._scan_tree.yview)
        self._scan_tree.configure(yscrollcommand=vsb.set)
        self._scan_tree.grid(row=0, column=0, sticky="nswe")
        vsb.grid(row=0, column=1, sticky="ns")

        # double-click → ใช้ IP นี้
        self._scan_tree.bind("<Double-1>", self._net_scan_use_selected)
        # คัดลอกได้: Ctrl+C และคลิกขวา (เลือกหลายแถวด้วย Shift/Ctrl ได้)
        self._scan_tree.bind("<Control-c>", lambda e: self._scan_copy("row"))
        self._scan_tree.bind("<Control-C>", lambda e: self._scan_copy("row"))
        self._scan_tree.bind("<Button-3>",  self._scan_popup_menu)
        self._scan_tree.bind("<Control-a>",
                             lambda e: (self._scan_tree.selection_set(
                                 self._scan_tree.get_children()), "break")[1])

        btn_row = ttk.Frame(result_frame)
        btn_row.grid(row=1, column=0, columnspan=2, sticky="e", padx=4, pady=4)
        ttk.Button(btn_row, text="Use Selected IP",
                   command=self._net_scan_use_selected).pack(side=tk.LEFT, padx=4)
        ttk.Button(btn_row, text="Copy Selected",
                   command=lambda: self._scan_copy("row")).pack(side=tk.LEFT, padx=4)
        ttk.Button(btn_row, text="Clear Results",
                   command=self._net_scan_clear).pack(side=tk.LEFT, padx=4)
        ttk.Label(btn_row, text="Double-click = apply IP · Ctrl+C / right-click = copy",
                  foreground="gray").pack(side=tk.LEFT, padx=8)

        # internal state
        self._scan_running   = False
        self._scan_stop_flag = threading.Event()

    # -- scan helpers --
    def _net_scan_clear(self):
        self._scan_all = []
        for row in self._scan_tree.get_children():
            self._scan_tree.delete(row)

    def _net_scan_start(self):
        if self._scan_running:
            return
        subnet  = self._scan_subnet_var.get().strip().rstrip(".")
        # อ่านค่าอย่างทนทาน — เว้นว่าง/ผิดรูปแบบ ใช้ค่าเริ่มต้นแทน (ไม่ให้ crash)
        try:
            timeout = max(0.05, float(self._scan_timeout_var.get()))
        except Exception:
            timeout = 0.3
        try:
            start = max(1, min(254, int(self._scan_start_var.get())))
        except Exception:
            start = 1
        try:
            end = max(1, min(254, int(self._scan_end_var.get())))
        except Exception:
            end = 254
        if start > end:
            start, end = end, start

        if not subnet or not re.fullmatch(r"\d{1,3}(\.\d{1,3}){2}", subnet):
            messagebox.showwarning(
                "Scan", "Please enter a valid subnet prefix (e.g. 192.168.1)")
            return

        # โหลดฐาน OUI ครั้งเดียวบน main thread ก่อน (กัน 80 threads โหลดพร้อมกัน)
        self._load_oui_db()

        self._net_scan_clear()
        self._scan_running = True
        self._scan_stop_flag.clear()
        self._scan_btn.config(state="disabled")
        self._scan_stop_btn.config(state="normal")
        total = end - start + 1
        self._scan_total = total
        self._scan_progress.config(maximum=total, value=0)
        self._scan_status_var.set(
            f"Scanning {subnet}.{start} – {subnet}.{end} ...")

        def _probe(ip):
            """ตรวจเครื่อง → คืน dict ถ้ามีชีวิต (ตอบ ping หรือตอบ ARP) มิฉะนั้น None"""
            if self._scan_stop_flag.is_set():
                return None
            alive, latency = self._ping_host(ip, timeout)
            # ping ส่ง ARP ก่อนเสมอ → อ่าน MAC จาก cache ได้แม้ ping ถูกบล็อก
            mac = self._get_mac(ip)
            if not alive:
                if not mac:
                    return None          # ตายจริง (ไม่ตอบทั้ง ping และ ARP)
                latency = None           # มีชีวิตแต่บล็อก ping (เจอผ่าน ARP)
            return {
                "ip":      ip,
                "name":    self._device_name(ip),
                "mac":     mac,
                "vendor":  self._oui_vendor(mac),
                "latency": latency,
            }

        def worker():
            import concurrent.futures
            ips = [f"{subnet}.{last}" for last in range(start, end + 1)]
            # ping ทีละหลายเครื่องพร้อมกันให้เร็ว (เหมือน Advanced IP Scanner)
            workers = 80
            done = 0
            found = 0
            with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as ex:
                futures = {ex.submit(_probe, ip): ip for ip in ips}
                for fut in concurrent.futures.as_completed(futures):
                    done += 1
                    if not self._scan_stop_flag.is_set():
                        try:
                            res = fut.result()
                        except Exception:
                            res = None
                        if res:
                            found += 1
                            self.after(0, self._scan_insert_row, res)
                    if done % 5 == 0 or done == total:
                        self.after(0, lambda v=done, f=found:
                                   (self._scan_progress.config(value=v),
                                    self._scan_status_var.set(
                                        f"Scanning… {v}/{total}  |  {f} alive")))

            self.after(0, self._net_scan_done)

        threading.Thread(target=worker, daemon=True).start()

    @staticmethod
    def _scan_row_values(res):
        """แปลง dict ผลลัพธ์ → tuple ค่าในตาราง"""
        # ไม่มีชื่อ → แสดง IP ในคอลัมน์ Name (เหมือน Advanced IP Scanner)
        name = res["name"] if res["name"] not in ("", "-") else res["ip"]
        lat = res.get("latency")
        if isinstance(lat, int):
            status, comments = "●", f"{lat} ms"       # ตอบ ping
        else:
            status, comments = "○", "via ARP"          # เจอผ่าน ARP (บล็อก ping)
        return (status, name, res["ip"], res["vendor"], res["mac"], comments)

    def _scan_matches(self, res, query):
        """True ถ้าแถวเข้ากับคำค้น (IP / MAC / Name / Manufacturer)"""
        if not query:
            return True
        q = query.lower()
        return (q in str(res["ip"]).lower()
                or q in str(res["mac"]).lower()
                or q in str(res["name"]).lower()
                or q in str(res["vendor"]).lower())

    def _scan_insert_row(self, res):
        """เก็บผลลัพธ์ไว้ในลิสต์หลัก + แทรกลงตารางถ้าตรงกับคำค้น (main thread)"""
        self._scan_all.append(res)
        if self._scan_matches(res, self._scan_search_var.get().strip()):
            self._scan_tree.insert("", tk.END, values=self._scan_row_values(res))

    def _scan_refresh(self, *args):
        """สร้างตารางใหม่จากลิสต์หลัก — กรองตามคำค้น + จัดเรียงตามสถานะปัจจุบัน"""
        if not hasattr(self, "_scan_tree"):
            return
        query = self._scan_search_var.get().strip()
        col, rev = getattr(self, "_scan_sort_key", ("ip", False))
        rows = [r for r in self._scan_all if self._scan_matches(r, query)]
        if col == "ip":
            rows.sort(key=lambda r: self._ip_key(r["ip"]), reverse=rev)
        elif col == "comments":
            # ARP-only (latency None) จัดให้อยู่ท้ายเสมอ
            rows.sort(key=lambda r: (r.get("latency") is None,
                                     r.get("latency") or 0), reverse=rev)
        else:
            _keymap = {"name": "name", "manufacturer": "vendor", "mac": "mac"}
            k = _keymap.get(col, "ip")
            rows.sort(key=lambda r: str(r.get(k, "")).lower(), reverse=rev)
        for r in self._scan_tree.get_children():
            self._scan_tree.delete(r)
        for r in rows:
            self._scan_tree.insert("", tk.END, values=self._scan_row_values(r))
        # อัปเดตแถบสถานะเมื่อไม่ได้กำลังสแกน (รวมกรณีล้าง filter → คืนสรุป alive/dead)
        if not self._scan_running:
            self._scan_status_var.set(self._scan_status_summary())

    def _scan_status_summary(self):
        """ข้อความสรุปสำหรับแถบสถานะ (คิดจากผลลัพธ์ + คำค้นปัจจุบัน)"""
        if not self._scan_all:
            return "Ready"
        alive = len(self._scan_all)
        dead  = max(0, getattr(self, "_scan_total", alive) - alive)
        query = self._scan_search_var.get().strip()
        if query:
            shown = len(self._scan_tree.get_children())
            return f"{alive} alive, {dead} dead · showing {shown} (filter: {query})"
        return f"Done — {alive} alive, {dead} dead"

    def _scan_copy(self, what="row"):
        """คัดลอกแถวที่เลือกไปคลิปบอร์ด (รองรับหลายแถว)"""
        sel = self._scan_tree.selection()
        if not sel:
            return
        idx = {"name": 1, "ip": 2, "manufacturer": 3, "mac": 4, "comments": 5}
        lines = []
        for item in sel:
            vals = self._scan_tree.item(item, "values")
            if what == "row":
                # ทุกคอลัมน์ยกเว้น Status (คั่นด้วย tab → วางใน Excel ได้)
                lines.append("\t".join(str(v) for v in vals[1:]))
            else:
                lines.append(str(vals[idx[what]]))
        text = "\n".join(lines)
        try:
            self.clipboard_clear()
            self.clipboard_append(text)
        except Exception:
            return
        # แจ้งสั้นๆ ที่แถบสถานะ แล้วคืนค่าเดิม
        self._scan_status_var.set(f"📋 Copied {len(sel)} row(s)")
        self.after(1200, lambda: self._scan_status_var.set(
            self._scan_status_summary()) if not self._scan_running else None)

    def _scan_popup_menu(self, event):
        """เมนูคลิกขวา → Copy"""
        row = self._scan_tree.identify_row(event.y)
        if row and row not in self._scan_tree.selection():
            self._scan_tree.selection_set(row)
        if not self._scan_tree.selection():
            return
        menu = tk.Menu(self._scan_tree, tearoff=0)
        menu.add_command(label="Copy row(s)", command=lambda: self._scan_copy("row"))
        menu.add_separator()
        menu.add_command(label="Copy IP", command=lambda: self._scan_copy("ip"))
        menu.add_command(label="Copy MAC address", command=lambda: self._scan_copy("mac"))
        menu.add_command(label="Copy Name", command=lambda: self._scan_copy("name"))
        menu.add_command(label="Copy Manufacturer",
                         command=lambda: self._scan_copy("manufacturer"))
        try:
            menu.tk_popup(event.x_root, event.y_root)
        finally:
            menu.grab_release()

    # -- low-level probes (thread-safe, no shared Tk state) --
    @staticmethod
    def _tcp_open(ip, port, timeout):
        """True ถ้าต่อ TCP ไปยัง ip:port ได้ภายใน timeout"""
        try:
            s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            s.settimeout(timeout)
            s.connect((ip, int(port)))
            s.close()
            return True
        except Exception:
            return False

    @staticmethod
    def _resolve_host(ip):
        try:
            return socket.gethostbyaddr(ip)[0]
        except Exception:
            return ""

    @staticmethod
    def _netbios_name(ip):
        """ดึงชื่อเครื่องผ่าน NetBIOS (nbtstat) — ใช้เมื่อ reverse DNS ไม่มีชื่อ"""
        import subprocess
        try:
            out = subprocess.run(
                ["nbtstat", "-A", ip], capture_output=True, text=True, timeout=2,
                creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
            for line in (out.stdout or "").splitlines():
                # ชื่อคอมพิวเตอร์ = entry <00> ที่เป็น UNIQUE
                m = re.match(r"\s*(\S.*?)\s*<00>\s+UNIQUE", line)
                if m:
                    name = m.group(1).strip()
                    if name and name != "__MSBROWSE__":
                        return name
        except Exception:
            pass
        return ""

    @classmethod
    def _device_name(cls, ip):
        """ชื่อเครื่อง: reverse DNS ก่อน ถ้าไม่มีลอง NetBIOS"""
        h = cls._resolve_host(ip)
        if h and h != ip:
            return h
        nb = cls._netbios_name(ip)
        return nb if nb else "-"

    @staticmethod
    def _ping_host(ip, timeout, retries=2):
        """ping แบบ Windows (ลองซ้ำได้) → คืน (alive, latency_ms). ไม่เด้ง console."""
        import subprocess
        ms = max(200, int(float(timeout) * 1000))
        for _ in range(max(1, retries)):
            try:
                out = subprocess.run(
                    ["ping", "-n", "1", "-w", str(ms), ip],
                    capture_output=True, text=True,
                    creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
                text = (out.stdout or "")
                if "TTL=" in text.upper():
                    m = re.search(r"time[=<]\s*(\d+)\s*ms", text, re.IGNORECASE)
                    return True, (int(m.group(1)) if m else 0)
            except Exception:
                pass
        return False, 0

    @staticmethod
    def _get_mac(ip):
        """อ่าน MAC address ของ ip จากตาราง ARP (ต้อง ping/ต่อ ip นั้นมาก่อน)"""
        import subprocess
        try:
            out = subprocess.run(
                ["arp", "-a", ip], capture_output=True, text=True,
                creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
            m = re.search(r"([0-9A-Fa-f]{2}[-:]){5}[0-9A-Fa-f]{2}", out.stdout or "")
            if m:
                mac = m.group(0).replace("-", ":").upper()
                # ข้าม MAC ที่ไม่ใช่เครื่องจริง (broadcast/incomplete)
                if mac not in ("FF:FF:FF:FF:FF:FF", "00:00:00:00:00:00"):
                    return mac
        except Exception:
            pass
        return ""

    # OUI ที่มั่นใจว่าถูกต้อง (ที่เหลือปล่อยว่าง หรือโหลดจากไฟล์ manuf/oui.csv)
    _OUI_SEED = {
        "00:50:56": "VMware", "00:0C:29": "VMware", "00:05:69": "VMware",
        "00:1C:14": "VMware", "08:00:27": "VirtualBox", "0A:00:27": "VirtualBox",
        "52:54:00": "QEMU/KVM", "B8:27:EB": "Raspberry Pi",
        "DC:A6:32": "Raspberry Pi", "E4:5F:01": "Raspberry Pi",
        "D8:3A:DD": "Raspberry Pi", "2C:CF:67": "Raspberry Pi",
    }
    _OUI_DB = None   # cache (dict) — สร้างครั้งแรกที่เรียก

    @classmethod
    def _load_oui_db(cls):
        """สร้างตาราง OUI→vendor ครั้งเดียว; โหลดจากไฟล์ oui.csv/manuf ข้างโปรแกรม"""
        if cls._OUI_DB is not None:
            return cls._OUI_DB
        db = dict(cls._OUI_SEED)
        # หาไฟล์ข้างสคริปต์ และ (ตอน build เป็น .exe) ในโฟลเดอร์ที่ PyInstaller แตกไฟล์
        base_dirs = [os.path.dirname(os.path.abspath(__file__))]
        _meipass = getattr(sys, "_MEIPASS", None)
        if _meipass:
            base_dirs.insert(0, _meipass)
        for base in base_dirs:
            for fname in ("oui.csv", "manuf", "oui.txt"):
                path = os.path.join(base, fname)
                try:
                    if not os.path.exists(path):
                        continue
                    with open(path, "r", encoding="utf-8", errors="ignore") as fh:
                        for line in fh:
                            line = line.strip()
                            if not line or line.startswith("#"):
                                continue
                            # แยกเฉพาะตัวคั่นตัวแรก → เก็บชื่อ vendor ที่มี ',' ได้ครบ
                            parts = re.split(r"[\t,;]", line, maxsplit=1)
                            if len(parts) < 2:
                                continue
                            pref = parts[0].strip().replace("-", ":").upper()
                            if re.fullmatch(r"[0-9A-F]{2}:[0-9A-F]{2}:[0-9A-F]{2}", pref):
                                vendor = parts[1].split("#")[0].strip()
                                if vendor:
                                    db.setdefault(pref, vendor)
                except Exception:
                    pass
            if len(db) > len(cls._OUI_SEED):
                break   # โหลดสำเร็จจาก base นี้แล้ว ไม่ต้องหาต่อ
        cls._OUI_DB = db
        return db

    @classmethod
    def _oui_vendor(cls, mac):
        if not mac or len(mac) < 8:
            return ""
        return cls._load_oui_db().get(mac[:8], "")

    @staticmethod
    def _ip_key(ip):
        """คีย์เรียง IP ตามตัวเลขจริง (ไม่ใช่ string)"""
        try:
            return tuple(int(o) for o in str(ip).split("."))
        except Exception:
            return (0, 0, 0, 0)

    def _scan_sort_col(self, col):
        """คลิกหัวคอลัมน์เพื่อจัดเรียง (สลับ asc/desc) แล้ววาดตารางใหม่"""
        cur_col, cur_rev = getattr(self, "_scan_sort_key", ("ip", False))
        rev = (not cur_rev) if col == cur_col else False
        self._scan_sort_key = (col, rev)
        self._scan_refresh()

    def _net_scan_stop(self):
        self._scan_stop_flag.set()

    def _net_scan_done(self):
        self._scan_running = False
        self._scan_btn.config(state="normal")
        self._scan_stop_btn.config(state="disabled")
        # จัดเรียงตาม IP ให้อ่านง่าย (เหมือน Advanced IP Scanner)
        self._scan_sort_key = ("ip", False)
        self._scan_refresh()
        self._scan_status_var.set(self._scan_status_summary())

    def _net_scan_use_selected(self, event=None):
        sel = self._scan_tree.selection()
        if not sel:
            # ลอง selection จาก double-click
            item = self._scan_tree.identify_row(
                getattr(event, "y", 0)) if event else None
            if item:
                sel = (item,)
        if not sel:
            messagebox.showinfo("Select", "Please select a device from the list.")
            return
        ip = str(self._scan_tree.set(sel[0], "ip"))
        # 1) อัปเดต vars หลัก (แท็บ Settings/Config)
        if hasattr(self, "ip_var"):
            self.ip_var.set(ip)
        # 2) อัปเดตฟอร์มแท็บ Test Connection ให้ตรงกันด้วย
        if hasattr(self, "_cs_ip_var"):
            self._cs_ip_var.set(ip)
        self.log(f"Network Scanner → applied IP={ip}")
        messagebox.showinfo("Applied",
                            f"IP: {ip}\n\nApplied to Settings/Config and Test Connection.\n"
                            "Go to Test Connection or Main tab to connect.")

    # ------------------------------------------------------------------ #
    #  Connection Settings Tab                                             #
    # ------------------------------------------------------------------ #
    def _build_conn_settings_tab(self, parent):
        """Tab: Connection Settings — IP, Port, User/Login, Password"""
        parent.columnconfigure(0, weight=1)

        # ---- Laser Connection ----
        lf_conn = ttk.LabelFrame(parent, text="Laser Connection")
        lf_conn.grid(row=0, column=0, sticky="nwe", padx=12, pady=(12, 6))
        lf_conn.columnconfigure(1, weight=1)

        self._cs_ip_var   = tk.StringVar()
        self._cs_port_var = tk.StringVar()
        self._cs_user_var = tk.StringVar()
        self._cs_pass_var = tk.StringVar()

        # sync ค่าเริ่มต้นจาก vars หลัก (ถ้ามี)
        def _sync_from_main():
            self._cs_ip_var.set(getattr(self, "ip_var",
                                        tk.StringVar(value="")).get() if hasattr(self, "ip_var") else "")
            self._cs_port_var.set(str(getattr(self, "port_var",
                                              tk.IntVar(value=23)).get()) if hasattr(self, "port_var") else "23")
            self._cs_user_var.set(getattr(self, "user_var",
                                          tk.StringVar(value="")).get() if hasattr(self, "user_var") else "")

        _sync_from_main()

        fields = [
            ("IP Address",  self._cs_ip_var,   False, 22),
            ("Port",        self._cs_port_var,  False, 8),
            ("Login User",  self._cs_user_var,  False, 20),
            ("Password",    self._cs_pass_var,  True,  20),
        ]
        self._cs_pass_entry = None
        for r, (label, var, is_pass, w) in enumerate(fields):
            ttk.Label(lf_conn, text=label + ":").grid(
                row=r, column=0, sticky="w", padx=10, pady=7)
            kw = {"show": "●"} if is_pass else {}
            ent = ttk.Entry(lf_conn, textvariable=var, width=w, **kw)
            ent.grid(row=r, column=1, sticky="w", padx=6, pady=7)
            if label == "IP Address":
                self._ui_refs["cs_ip_entry"] = ent
            if is_pass:
                self._cs_pass_entry = ent
                # toggle show/hide
                self._cs_show_pass = tk.BooleanVar(value=False)
                def _toggle_pass(e=ent, v=self._cs_show_pass):
                    e.config(show="" if v.get() else "●")
                ttk.Checkbutton(lf_conn, text="Show", variable=self._cs_show_pass,
                                command=_toggle_pass).grid(
                    row=r, column=2, padx=6, sticky="w")

        ttk.Label(lf_conn, text="Login format:  $LOGIN <user>  (auto on connect)",
                  foreground="gray").grid(
            row=len(fields), column=0, columnspan=3, sticky="w", padx=10, pady=(0, 8))

        # ---- Buttons ----
        btn_frame = ttk.Frame(lf_conn)
        btn_frame.grid(row=len(fields)+1, column=0, columnspan=3,
                       sticky="w", padx=8, pady=(0, 10))

        ttk.Button(btn_frame, text="Apply & Save",
                   command=self._cs_apply_save).pack(side=tk.LEFT, padx=4)
        ttk.Button(btn_frame, text="Test Connection",
                   command=self._cs_test_connect).pack(side=tk.LEFT, padx=4)
        ttk.Button(btn_frame, text="Connect Now",
                   command=self._cs_connect_now).pack(side=tk.LEFT, padx=4)

        self._cs_status_var = tk.StringVar(value="")
        ttk.Label(lf_conn, textvariable=self._cs_status_var,
                  foreground="blue").grid(
            row=len(fields)+2, column=0, columnspan=3,
            sticky="w", padx=10, pady=(0, 8))

        # ---- Quick Presets ----
        lf_preset = ttk.LabelFrame(parent, text="Quick Presets")
        self._ui_refs["cs_preset_frame"] = lf_preset
        lf_preset.grid(row=1, column=0, sticky="nwe", padx=12, pady=6)

        presets = [
            ("Viron Default",  "192.168.103.103", 23),
            ("Localhost Test", "127.0.0.1",        23),
        ]
        for col, (name, ip, port) in enumerate(presets):
            ttk.Button(
                lf_preset, text=name,
                command=lambda i=ip, p=port: self._cs_apply_preset(i, p),
                width=18,
            ).grid(row=0, column=col, padx=8, pady=8)

        # ---- Saved Profiles ----
        lf_prof = ttk.LabelFrame(parent, text="Saved Profiles")
        self._ui_refs["cs_profile_frame"] = lf_prof
        lf_prof.grid(row=2, column=0, sticky="nwe", padx=12, pady=6)
        lf_prof.columnconfigure(0, weight=1)

        prof_top = ttk.Frame(lf_prof); prof_top.pack(fill=tk.X, padx=6, pady=4)
        ttk.Label(prof_top, text="Profile name:").pack(side=tk.LEFT)
        self._cs_prof_name_var = tk.StringVar(value="Profile 1")
        ttk.Entry(prof_top, textvariable=self._cs_prof_name_var, width=18).pack(
            side=tk.LEFT, padx=4)
        ttk.Button(prof_top, text="Save Profile",
                   command=self._cs_save_profile).pack(side=tk.LEFT, padx=4)
        ttk.Button(prof_top, text="Load Selected",
                   command=self._cs_load_profile).pack(side=tk.LEFT, padx=4)
        ttk.Button(prof_top, text="Delete Selected",
                   command=self._cs_delete_profile).pack(side=tk.LEFT, padx=4)

        self._cs_prof_list = tk.Listbox(lf_prof, height=5, selectmode=tk.SINGLE)
        self._cs_prof_list.pack(fill=tk.BOTH, expand=True, padx=6, pady=(0, 6))
        self._cs_prof_list.bind("<Double-1>", lambda _: self._cs_load_profile())

        # load profiles from config
        self._cs_profiles: dict = {}
        self._cs_reload_profile_list()

    # -- Connection Settings helpers --
    def _cs_apply_preset(self, ip: str, port: int):
        self._cs_ip_var.set(ip)
        self._cs_port_var.set(str(port))
        if hasattr(self, "ip_var"):
            self.ip_var.set(ip)
        if hasattr(self, "port_var"):
            self.port_var.set(port)
        self._cs_status_var.set(f"Preset applied: {ip}:{port}")

    def _cs_apply_save(self):
        """sync ค่าจาก tab นี้ไปยัง ip_var / port_var / user_var หลัก แล้ว save"""
        try:
            ip   = self._cs_ip_var.get().strip()
            port = int(self._cs_port_var.get().strip())
            user = self._cs_user_var.get().strip()
            if hasattr(self, "ip_var"):
                self.ip_var.set(ip)
            if hasattr(self, "port_var"):
                self.port_var.set(port)
            if hasattr(self, "user_var"):
                self.user_var.set(user)
            self.save_config()
            self._cs_status_var.set(f"✅ Saved: {ip}:{port}  user={user}")
        except Exception as e:
            self._cs_status_var.set(f"❌ Error: {e}")

    def _cs_test_connect(self):
        """ทดสอบ TCP ว่าเชื่อมได้ไหม (ไม่ login)"""
        ip      = self._cs_ip_var.get().strip()
        try:
            port = int(self._cs_port_var.get().strip())
        except Exception:
            port = 23
        self._cs_status_var.set(f"Testing {ip}:{port} ...")

        def worker():
            try:
                t0 = time.monotonic()
                s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                s.settimeout(3.0)
                s.connect((ip, port))
                s.close()
                ms = int((time.monotonic() - t0) * 1000)
                self.after(0, lambda: self._cs_status_var.set(
                    f"✅ Reachable: {ip}:{port}  ({ms} ms)"))
            except Exception as e:
                self.after(0, lambda err=str(e): self._cs_status_var.set(
                    f"❌ Cannot connect: {err}"))

        threading.Thread(target=worker, daemon=True).start()

    def _cs_connect_now(self):
        """Apply แล้ว connect ทันที"""
        self._cs_apply_save()
        self._nb.select(self._tab_main)
        self.after(100, self.connect)

    def _cs_save_profile(self):
        name = self._cs_prof_name_var.get().strip()
        if not name:
            messagebox.showwarning("Profile", "Please enter a profile name.")
            return
        self._cs_profiles[name] = {
            "ip":   self._cs_ip_var.get().strip(),
            "port": self._cs_port_var.get().strip(),
            "user": self._cs_user_var.get().strip(),
        }
        self._cs_reload_profile_list()
        self._cs_status_var.set(f"✅ Profile '{name}' saved")
        self._save_profiles_to_config()

    def _cs_load_profile(self):
        sel = self._cs_prof_list.curselection()
        if not sel:
            messagebox.showinfo("Profile", "Please select a profile.")
            return
        name = self._cs_prof_list.get(sel[0])
        prof = self._cs_profiles.get(name)
        if not prof:
            return
        self._cs_ip_var.set(prof.get("ip", ""))
        self._cs_port_var.set(str(prof.get("port", 23)))
        self._cs_user_var.set(prof.get("user", ""))
        self._cs_status_var.set(f"✅ Profile '{name}' loaded")

    def _cs_delete_profile(self):
        sel = self._cs_prof_list.curselection()
        if not sel:
            return
        name = self._cs_prof_list.get(sel[0])
        if messagebox.askyesno("Delete", f"Delete profile '{name}'?"):
            self._cs_profiles.pop(name, None)
            self._cs_reload_profile_list()
            self._save_profiles_to_config()

    def _cs_reload_profile_list(self):
        try:
            self._cs_prof_list.delete(0, tk.END)
            for name in sorted(self._cs_profiles.keys()):
                self._cs_prof_list.insert(tk.END, name)
        except Exception:
            pass

    def _save_profiles_to_config(self):
        """บันทึก profiles ลง JSON config เดิม"""
        try:
            if os.path.exists(CONFIG_FILE):
                with open(CONFIG_FILE, "r", encoding="utf-8") as f:
                    data = json.load(f)
            else:
                data = {}
            data["conn_profiles"] = self._cs_profiles
            with open(CONFIG_FILE, "w", encoding="utf-8") as f:
                json.dump(data, f, ensure_ascii=False, indent=2)
        except Exception as e:
            self.log(f"Save profiles failed: {e}")

    def _apply_config_tab(self):
        """Apply ค่าในแท็บ API / Logs ไปใช้จริงระหว่างรัน"""
        try:
            global LOG_DIR
            self.roof_api_base = self.roof_api_base_var.get().strip()
            self.limit_api_url = self.limit_api_url_var.get().strip()
            # ใช้ _apply_rain_enabled เพื่อให้ปิด/เปิด poll + ปิด popup ให้เรียบร้อย
            _new_rain = bool(self.rain_enabled_var.get())
            if _new_rain != bool(getattr(self, "rain_enabled", True)):
                self._apply_rain_enabled(_new_rain)   # เปลี่ยนสถานะ → apply side-effect
            else:
                self.rain_enabled = _new_rain
                if not _new_rain:
                    self._close_rain_popup()           # ปิดอยู่แล้วแต่เผื่อ popup ค้าง
            self.sensor_enabled = bool(self.sensor_enabled_var.get())
            self.sensor_api_url = self.sensor_api_url_var.get().strip()
            try:
                self.sensor_api_timeout = max(0.5, float(self.sensor_timeout_var.get()))
            except Exception: pass
            try:
                self.sensor_poll_interval = max(1, int(self.sensor_interval_var.get()))
            except Exception: pass
            try:
                self._sensor_stale_sec = max(1.0, float(self.sensor_stale_var.get()))
            except Exception: pass
            # Data logger: อัปเดต interval + directory + สถานะเปิด/ปิด
            try:
                self.datalog_interval = max(5, int(self.datalog_interval_var.get()))
            except Exception: pass
            try:
                _new_dir = self.datalog_dir_var.get().strip()
                if _new_dir != getattr(self, "datalog_dir", ""):
                    self.datalog_dir = _new_dir
                    # เปลี่ยนโฟลเดอร์ → ปิดไฟล์เดิมเพื่อให้เปิดไฟล์ใหม่ในโฟลเดอร์ใหม่
                    self._datalog_close()
            except Exception: pass
            try:
                self._apply_datalog_enabled(bool(self.datalog_enabled_var.get()))
            except Exception: pass
            self.rain_api_url      = self.rain_api_url_var.get().strip()
            try:
                self.rain_api_timeout = max(0.5, float(self.rain_timeout_var.get()))
            except Exception:
                pass
            try:
                self.rain_stale_sec = max(1.0, float(self.rain_stale_var.get()))
            except Exception:
                pass
            try:
                self.rain_poll_interval = max(1, int(self.rain_interval_var.get()))
            except Exception:
                pass
            # Rain decision source
            _m = str(self.rain_decision_mode_var.get() or "api")
            self.rain_decision_mode = _m if _m in ("api", "intensity", "either") else "api"
            try:
                self.rain_intensity_threshold = max(0.0, float(self.rain_intensity_threshold_var.get()))
            except Exception:
                pass
            # Auto-restart after rain
            try:
                self.auto_restart_delay_min = max(1, int(self.auto_restart_delay_var.get()))
            except Exception:
                pass
            try:
                self._apply_auto_restart_enabled(bool(self.auto_restart_enabled_var.get()))
            except Exception:
                pass
            # Weather Station (CR300)
            self.weather_api_base = self.weather_api_base_var.get().strip()
            self.weather_stream   = (self.weather_stream_var.get().strip() or "live")
            try:
                self.weather_api_timeout = max(0.5, float(self.weather_timeout_var.get()))
            except Exception:
                pass
            try:
                self.weather_poll_interval = max(5, int(self.weather_interval_var.get()))
            except Exception:
                pass
            try:
                self.weather_stale_sec = max(5.0, float(self.weather_stale_var.get()))
            except Exception:
                pass
            # เปิด/ปิด poll ให้ครบ side-effect (เปลี่ยนสถานะเท่านั้นจึง restart)
            _new_wx = bool(self.weather_enabled_var.get())
            if _new_wx != bool(getattr(self, "weather_enabled", True)):
                self._apply_weather_enabled(_new_wx)
            else:
                self.weather_enabled = _new_wx
            self.safety_fire_enabled = bool(self.safety_fire_enabled_var.get())
            self.monday_warmup_enabled = bool(self.monday_warmup_enabled_var.get())

            try:
                self.roof_preopen_sec = max(0.0, float(self.prefire_open_sec_var.get()))
            except Exception:
                self.roof_preopen_sec = float(getattr(self, "roof_preopen_sec", 15))

            try:
                self.roof_postclose_sec = max(0.0, float(self.postrest_close_sec_var.get()))
            except Exception:
                self.roof_postclose_sec = float(getattr(self, "roof_postclose_sec", 3))

            new_dir = self.log_dir_var.get().strip() or getattr(self, "log_dir", LOG_DIR) or LOG_DIR

            # update instance + global (เพื่อให้ฟังก์ชันเดิมที่อ้าง LOG_DIR ยังทำงาน)
            LOG_DIR = new_dir
            self.log_dir = new_dir
            os.makedirs(new_dir, exist_ok=True)

            # ถ้า csv_name ยังเป็นค่า default ของวัน -> ปรับให้ชี้โฟลเดอร์ใหม่
            # เพิ่มท้าย ๆ ใน _apply_config_tab() ก่อน log "Apply Config..."
            try:
                self.safety_fire_enabled = bool(self.safety_fire_enabled_var.get())
            except Exception:
                self.safety_fire_enabled = bool(getattr(self, "safety_fire_enabled", True))

            try:
                self.monday_warmup_enabled = bool(self.monday_warmup_enabled_var.get())
            except Exception:
                self.monday_warmup_enabled = bool(getattr(self, "monday_warmup_enabled", False))

            self.log(
                "Apply Config: updated roof_api_base / limit_api_url / logs directory | "
                f"Safety Fire = {'ON' if self._is_safety_fire_enabled() else 'OFF'}"
            )
            self._update_roof_auto_label()

            try:
                cur = (self.csv_name_var.get() or "").strip()
                if not cur or os.path.basename(cur).startswith("telemetry_"):
                    self.csv_name_var.set(self._default_csv_name())
            except Exception:
                pass

        except Exception as e:
            try:
                self.log(f"Apply Config failed: {e}")
            except Exception:
                pass

    def _apply_and_save_config(self):
        self._apply_config_tab()
        self.save_config()
        try:
            messagebox.showinfo("Config", "Saved configuration successfully.")
        except Exception:
            pass

    # ---------- Tutorial demo helpers (safe: ไม่ต่อเลเซอร์/ไม่ยิง) ----------
    def _tut_set(self, ref_key, value):
        """กรอกค่าตัวอย่างลง widget (Entry/Combobox) + สำรองค่าเดิมไว้คืนทีหลัง"""
        w = self._ui_refs.get(ref_key)
        if w is None:
            return
        try:
            cur = w.get()
        except Exception:
            cur = None
        if ref_key not in self._tut_backup:
            self._tut_backup[ref_key] = cur
        try:
            if w.winfo_class() == "TCombobox":
                w.set(value)
            else:
                w.delete(0, "end")
                w.insert(0, value)
        except Exception:
            pass

    def _tut_demo_cycles(self):
        """คำนวณ LOOP จากค่าตัวอย่างที่กรอกไว้ (ปลอดภัย ไม่ยุ่งเลเซอร์)"""
        try:
            self.preview_cycles(0)
        except Exception:
            pass

    def _tut_demo_rain_show(self):
        """
        จำลอง 'ฝนตก' แบบปลอดภัย — แสดงผลอย่างเดียว ไม่ส่งคำสั่งจริง:
          • หยุด poll ชั่วคราว (กันค่าจริงมาเขียนทับจอ)
          • ตั้งสถานะ Rain Sensor เป็น RAINING + ค่าตัวอย่าง
          • เด้ง popup ฝนตก (ตัวเดียวกับของจริง — บอกผลกระทบครบ)
        ** ไม่เรียก _on_rain_started จึงไม่ปิดหลังคา/ไม่ STANDBY จริง **
        """
        try:
            if not getattr(self, "_tut_rain_active", False):
                self._tut_rain_poll_backup = getattr(self, "_rain_poll_stop", False)
            self._tut_rain_active = True
            self._rain_poll_stop = True   # หยุด poll ชั่วคราว
            ts = datetime.now(TZ).strftime("%Y-%m-%d %H:%M:%S")
            self._update_rain_ui(True, 2.5, 294.8, ts, stale=False, online=True)
            self._show_rain_popup(ts)
        except Exception:
            pass

    def _tut_demo_rain_clear(self):
        """เลิกจำลองฝน — ปิด popup, คืนสถานะ poll, รีเซ็ตจอ"""
        if not getattr(self, "_tut_rain_active", False):
            return
        try:
            win = getattr(self, "_rain_popup_win", None)
            if win is not None and win.winfo_exists():
                win.destroy()
            self._rain_popup_win = None
        except Exception:
            pass
        try:
            self._rain_poll_stop = getattr(self, "_tut_rain_poll_backup", False)
            self._show_rain_na()   # จอจะอัปเดตเป็นค่าจริงเองเมื่อ poll ทำงานต่อ
        except Exception:
            pass
        self._tut_rain_active = False

    def _tut_demo_temp_show(self):
        """
        จำลอง 'อุณหภูมิสูงเกิน' แบบปลอดภัย — แสดงผลอย่างเดียว:
          • เด้ง popup Overheat Warning (ตัวเดียวกับของจริง)
          • โชว์ค่า DTEMF สูงเกิน Max ที่ป้าย Telemetry (สีแดง)
        ** ไม่แตะ last_dtemf/last_ltemf จึงไม่ทำให้ temp monitor จริง trigger
           (ไม่ส่ง STANDBY จริง / ไม่ปิดหลังคาจริง) **
        """
        try:
            if not getattr(self, "_tut_temp_active", False):
                self._tut_temp_lbl_backup = (
                    self.lbl_dtemf.cget("text"), self.lbl_ltemf.cget("text"))
            self._tut_temp_active = True
            try:
                max_d = float(self.max_dtemf_var.get())
            except Exception:
                max_d = 35.0
            try:
                max_l = float(self.max_temp_var.get())
            except Exception:
                max_l = 32.5
            demo_d = max_d + 23.0     # เกิน Max ชัด ๆ
            demo_l = max_l - 3.0      # ตัวนี้ปกติ
            try:
                self.lbl_dtemf.config(text=f"{demo_d:.2f}", foreground="red")
            except Exception:
                pass
            self._show_overheat_popup_dual("DTEMF", demo_d, max_d, demo_l, max_l)
        except Exception:
            pass

    def _tut_demo_temp_clear(self):
        """เลิกจำลองอุณหภูมิ — ปิด popup, คืนป้าย Telemetry"""
        if not getattr(self, "_tut_temp_active", False):
            return
        # ปิด popup เฉพาะเมื่อไม่มี alarm จริงกำลังทำงาน
        if not self._temp_alarm_active and not self._dtemf_alarm_active:
            try:
                self._hide_overheat_popup()
            except Exception:
                pass
        try:
            d, l = getattr(self, "_tut_temp_lbl_backup", ("-", "-"))
            self.lbl_dtemf.config(text=d, foreground="")
            self.lbl_ltemf.config(text=l)
        except Exception:
            pass
        self._tut_temp_active = False

    def _tut_restore_demo(self):
        """คืนค่าทุกช่องที่ demo แก้ กลับเป็นค่าเดิม + เลิกจำลองฝน/อุณหภูมิ"""
        self._tut_demo_rain_clear()
        self._tut_demo_temp_clear()
        for ref_key, cur in (getattr(self, "_tut_backup", {}) or {}).items():
            if cur is None:
                continue
            w = self._ui_refs.get(ref_key)
            if w is None:
                continue
            try:
                if w.winfo_class() == "TCombobox":
                    w.set(cur)
                else:
                    w.delete(0, "end")
                    w.insert(0, cur)
            except Exception:
                pass
        self._tut_backup = {}
        for ref_key, cur in (getattr(self, "_tut_backup", {}) or {}).items():
            if cur is None:
                continue
            w = self._ui_refs.get(ref_key)
            if w is None:
                continue
            try:
                if w.winfo_class() == "TCombobox":
                    w.set(cur)
                else:
                    w.delete(0, "end")
                    w.insert(0, cur)
            except Exception:
                pass
        self._tut_backup = {}

    def _start_tutorial(self):
        self._tut_backup = {}

        main    = lambda: self._nb.select(self._tab_main)
        cfg     = lambda: self._nb.select(self._tab_cfg)
        conn    = lambda: self._nb.select(self._tab_conn)
        netscan = lambda: self._nb.select(self._tab_network)
        R = "rect"

        # ---- on_show ที่รวม 'สลับแท็บ + กรอกค่าตัวอย่าง (demo)' ----
        def show_qs():   main();  self._tut_set("qs_entry", "220")
        def show_fq():   main();  self._tut_set("df_entry", "20")
        def show_mode(): main();  self._tut_set("mode_cb", "everyday")
        def show_time(): main();  self._tut_set("start_entry", "16:30"); self._tut_set("end_entry", "16:50")
        def show_fr():   main();  self._tut_set("fire_entry", "1"); self._tut_set("rest_entry", "1")
        def show_calc(): main();  self._tut_demo_cycles()
        def show_rain():       main();  self._tut_demo_rain_show()
        def show_after_rain(): self._tut_demo_rain_clear(); main()
        def show_temp():       main();  self._tut_demo_temp_show()
        def show_after_temp(): self._tut_demo_temp_clear(); main()

        steps = [
            {"title": "Welcome — Laser Control user guide",
             "body": ("This guide walks through every button/value on every tab, with a 'sample-value demo'\n(Fills values for show only — safe, not sent to the real laser; originals are restored when the guide closes)\n\nUsage order: set up connection → Connect → set laser parameters →\nset a program/manual fire → open roof → fire → watch charts/logs\n\nThe red circle points at what is being explained • press Next to continue"),
             "widget": "connect_btn", "on_show": main},

            # ================= TAB: Test Connection =================
            {"title": "Test Connection tab — connection form",
             "body": ("Enter the laser connection details:\n• IP Address = laser IP (e.g. 192.168.103.103)\n• Port = TCP port (default 23)\n• Login User / Password = device account (tick Show to reveal the password)\nButtons: Apply & Save, Test Connection, Connect Now"),
             "widget": "cs_ip_entry", "on_show": conn},

            {"title": "Test Connection — Quick Presets",
             "body": ("Preset connection shortcuts:\n• Viron Default = standard IP/Port for the Viron device\n• Localhost Test = 127.0.0.1 (local test)\nPressing one auto-fills the IP/Port fields"),
             "widget": "cs_preset_frame", "on_show": conn, "shape": R},

            {"title": "Test Connection — Saved Profiles",
             "body": ("Save multiple setting profiles:\n• Name a Profile → Save Profile\n• Pick from the list → Load Selected\n• Delete Selected = remove the selected profile\nHandy when switching between several lasers"),
             "widget": "cs_profile_frame", "on_show": conn, "shape": R},

            # ================= TAB: Network Scanner =================
            {"title": "Network Scanner tab — scan settings",
             "body": ("Find the laser IP automatically when unknown:\n• Subnet = network prefix (e.g. 192.168.1)\n• Timeout = seconds to wait per IP (0.3 is fine)\n• Range = last-octet range to scan (1–254)\nPings every host, like Advanced IP Scanner"),
             "widget": "scan_subnet_entry", "on_show": netscan},

            {"title": "Network Scanner — start scanning",
             "body": ("• Start Scan = begin searching the LAN for devices\n• Stop = stop the scan midway\nThe progress bar + status show how far it has gone and how many devices were found"),
             "widget": "scan_start_btn", "on_show": netscan},

            {"title": "Network Scanner — results",
             "body": ("Table (like Advanced IP Scanner): Status / Name / IP /\nManufacturer / MAC address / Comments\n• 🔍 Search box = filter the table (IP / MAC / Name / Manufacturer)\n• Click a column header to sort · the bottom bar shows alive/dead\n• Double-click a row (or Use Selected IP) → auto-fill that IP\n• Clear Results = clear the list\nThen press Connect on the Main tab"),
             "widget": "scan_results_tree", "on_show": netscan, "shape": R},

            # ================= TAB: Settings / Config =================
            {"title": "Settings/Config tab — Laser Connection",
             "body": ("Set the laser IP / Port / User (synced with the Test Connection tab)\nEdit here or on Test Connection — the values stay in sync"),
             "widget": "cfg_conn_frame", "on_show": cfg, "shape": R},

            {"title": "Settings/Config — Roof Settings (important)",
             "body": ("Configure the roof system + safety:\n• roof_api_base / limit_api_url = API for opening/closing and reading roof status\n• Pre-open lead (recommended 15s) = open the roof ahead of firing\n• Post-close delay (recommended 3-5s) = close the roof after rest\n• Enable Safety Fire = block firing if the roof is not open (keep this on)"),
             "widget": "cfg_roof_frame", "on_show": cfg, "shape": R},

            {"title": "Settings/Config — Temp & RH Sensor",
             "body": ("Configure the temperature/humidity sensor:\n• sensor_api_url = sensor API address\n• Request timeout / Poll interval / Stale threshold\n• Poll recommended 5–30 s (too frequent loads the network)"),
             "widget": "cfg_sensor_frame", "on_show": cfg, "shape": R},

            {"title": "Settings/Config — Rain Sensor",
             "body": ("Configure the rain sensor (emergency stop when it rains):\n• rain_api_url = rain sensor API address\n• Timeout / Stale / Poll interval (Poll 1–5s to react quickly to rain)\nWhen it rains the system auto-STOPs programs, closes the roof, and standbys the laser"),
             "widget": "cfg_rain_frame", "on_show": cfg, "shape": R},

            {"title": "Settings/Config — save",
             "body": ("After editing this tab, always press 'Apply & Save'\nValues are written to the settings file and take effect immediately"),
             "widget": "config_save_btn", "on_show": cfg},

            # ================= TAB: Main =================
            {"title": "3. Connect the laser — Connect button",
             "body": ("Back on the Main tab, press 'Connect' to connect using the configured IP/Port\n• Success → status becomes 'Connected' (green)\n• You must connect before FIRE/programs can run\n• Disconnect = drop the connection"),
             "widget": "connect_btn", "on_show": main},

            {"title": "4. Manual Control",
             "body": ("• FIRE = fire immediately (blocked if the roof is not open)\n• STANDBY = pause firing\n• STOP = emergency stop; stop firing + stop recording\nGood for a quick test before setting up a program"),
             "widget": "manual_frame", "on_show": main, "shape": R},

            {"title": "5. QSDELAY (µs) — demo: enter 220",
             "body": ("QSDELAY = Q-switch delay (microseconds); affects pulse energy\n• Recommended range: 0 – 400\n• (Demo) 220 is filled in for show — type it yourself and press 'Set' to send for real\n• 'Value:' = value read back from the device (confirms it was set)"),
             "widget": "qs_entry", "on_show": show_qs},

            {"title": "6. Frequency (Hz) — demo: enter 20",
             "body": ("Frequency = pulses fired per second\n• Recommended range: 1 – 22 Hz\n• (Demo) 20 is filled in for show — press 'Set' to send for real\n• Higher = faster firing"),
             "widget": "df_entry", "on_show": show_fq},

            {"title": "6.1 Save laser settings",
             "body": ("Press 'Save Settings' to remember QSDELAY / Frequency\nThey are restored next time you open the app"),
             "widget": "save_settings_btn", "on_show": main},

            {"title": "7. Temp Control — overheat protection",
             "body": ("Tick 'Enable' to protect the laser from overheating\n• Max LTEMF (°C) = internal temperature ceiling (e.g. 32-35)\n• Max DTEMF (°C) = diode temperature ceiling (e.g. 35-55)\nOver the ceiling → auto STANDBY immediately"),
             "widget": "temp_frame", "on_show": main, "shape": R},

            # ---- จำลองอุณหภูมิสูงเกิน (แสดงผลอย่างเดียว ปลอดภัย) ----
            {"title": "7.1 Simulate overheat — display",
             "body": ("(Demo) This is what an 'over-temperature' looks like:\n• The DTEMF value in Telemetry turns red, above Max\n• An 'Overheat Warning' popup (red background) appears\n  showing which value triggered it + the Max\n*** Display simulation only — no real laser command is sent ***"),
             "widget": "tele_frame", "on_show": show_temp, "shape": R},

            {"title": "7.2 Simulate overheat — effects",
             "body": ("When the temperature truly exceeds the ceiling (DTEMF or LTEMF), the system immediately:\n1) Sends STANDBY to stop firing (prevents damage)\n2) Auto-closes the roof after 5 seconds\n3) Keeps the popup until the temperature drops below Max (with hysteresis)\n\nCSV keeps recording • the popup closes itself once the temperature is normal"),
             "widget": "temp_frame", "on_show": main, "shape": R},

            {"title": "8. Sliding Roof",
             "body": ("Firing is allowed only when the roof is open (ON)\n• Open / Close = open/close manually • the ON/OFF label = status\n• Closing the roof always stops the laser first (interlock)\n• Rain → auto-close the roof + stop programs"),
             "widget": "roof_frame", "on_show": show_after_temp, "shape": R},

            {"title": "8.1 Auto open/close the roof (on the Settings tab)",
             "body": ("Go to Settings/Config → Roof Settings\nTick 'Enable auto open/close' to let the system handle it:\n• Open before fire time (Pre-open lead)\n• Close after rest (Post-close delay)\nGood for long program runs"),
             "widget": "roof_auto_cb", "on_show": cfg, "shape": R},

            {"title": "9. Scheduled firing programs",
             "body": ("Schedule firing as automatic FIRE/REST cycles\nEach program is a tab (Program 1, 2, ...)\nThe next steps demo sample values"),
             "widget": "programs_frame", "on_show": main, "shape": R},

            {"title": "9.1 Mode — demo: choose everyday",
             "body": ("Mode sets which days it runs:\n• everyday=every day • weekdays=Mon-Fri\n• selectday=only selected dates • once=a single day\n(Demo) everyday is selected for show"),
             "widget": "mode_cb", "on_show": show_mode},

            {"title": "9.2 Start/End — demo 16:30–16:50",
             "body": ("• Start (HH:MM) = start time\n• End (HH:MM) = end time\n(Demo) 16:30 → 16:50 is filled in (crossing midnight is allowed)"),
             "widget": "start_entry", "on_show": show_time},

            {"title": "9.3 Fire/Rest — demo 1 / 1",
             "body": ("A cycle = Fire then Rest, repeated until the end time\n• Minutes in M.SS format: 1.30=1 min 30 s, 0.30=30 s\n• (Demo) Fire=1, Rest=1 for show\n• Fire must be >0 • Rest=0 is allowed (continuous firing)"),
             "widget": "fire_entry", "on_show": show_fr},

            {"title": "9.4 Calculate Cycles — demo calculation",
             "body": ("(Demo) Calculate from the sample values → see 'LOOP = N'\nUse it to check how many cycles the window/Fire/Rest will produce before starting"),
             "widget": "calc_cycles_btn", "on_show": show_calc},

            {"title": "9.5 Preview Fire Times",
             "body": ("Press 'Preview Fire Times' to see every actual fire time (HH:MM:SS)\nCheck it before pressing Start (shown as a list window)"),
             "widget": "preview_btn", "on_show": main},

            {"title": "9.6 Start Program",
             "body": ("Press 'Start Program' to run on schedule\n• Status shows Firing/Resting + a progress bar\n• With auto roof on → the roof opens/closes itself\n• Rain → auto STOP"),
             "widget": "start_program_btn", "on_show": main},

            {"title": "9.7 Stop Program",
             "body": ("Press 'Stop Program' to stop this program\n• STANDBY + stop recording + close the roof (if auto)\n• Use Start/Stop instead of pause (there is no pause button)"),
             "widget": "stop_program_btn", "on_show": main},

            {"title": "9.8 Duplicate / add more programs",
             "body": ("• Duplicate = copy this program into a new tab\n• + Add Program = add a new program\n• Start All / Stop All / Remove All = manage every program at once"),
             "widget": "duplicate_btn", "on_show": main},

            {"title": "10. Rain Sensor",
             "body": ("Shows rain status/intensity/accumulation in real time\nRain detected → automatically: 1) STOP all programs 2) close the roof 3) STANDBY\nAfter the rain stops you must press Start again yourself"),
             "widget": "rain_frame", "on_show": main, "shape": R},

            {"title": "11. Temperature/Humidity sensor",
             "body": ("Shows Temp / RH / Dew point for both Indoor and Outdoor\nUse it to judge the environment for firing (humidity/dew point)"),
             "widget": "sensor_frame", "on_show": main, "shape": R},

            # ---- จำลองฝนตก (แสดงผลอย่างเดียว ปลอดภัย) ----
            {"title": "11.1 Simulate rain — display",
             "body": ("(Demo) This is what 'rain' looks like:\n• Rain Sensor status changes to 🌧 RAINING (blue)\n  with Intensity (mm/hr) and Total (mm)\n• A 'Rain Detected!' popup appears with details + time\n*** Display simulation only — no real laser/roof command is sent ***"),
             "widget": "rain_frame", "on_show": show_rain, "shape": R},

            {"title": "11.2 Simulate rain — automatic effects",
             "body": ("When it truly rains, the system does 3 things immediately for safety:\n1) STOP every running scheduled program\n2) Close the roof (always stops the laser first — interlock)\n3) Send STANDBY to stop firing\n\nAfter the rain stops the status returns to No Rain, but programs do not restart by themselves\n→ you must press 'Start Program' again"),
             "widget": "roof_frame", "on_show": main, "shape": R},

            {"title": "12. Telemetry & CSV logging",
             "body": ("Shows DTEMF/LTEMF (laser temperatures) live\n• Tick 'Save CSV' to log to a file • the File: box sets the name/path\nFiles are kept in logs/data"),
             "widget": "save_csv_chk", "on_show": show_after_rain},

            {"title": "13. Real-time charts",
             "body": ("• Top chart = FIRE(1)/REST(0), showing the fire/rest rhythm\n• Bottom chart = DTEMF/LTEMF trend\nWatch that it follows the cycle and the temperature stays normal"),
             "widget": "charts_frame", "on_show": main, "shape": R},

            {"title": "14. Logs & Terminal",
             "body": ("3 sub-tabs: All except Schedule (combined log), Schedule Logs\n(scheduler log), Terminal (type commands straight to the laser $STATUS ...)\nUse them to monitor/troubleshoot"),
             "widget": "logs_frame", "on_show": main, "shape": R},

            {"title": "15. App updates",
             "body": ("Checks for new versions automatically on launch, or press 'Check for updates'\nIf available → confirm → download → it closes and reopens itself (no reinstall needed)"),
             "widget": "check_update_btn", "on_show": main},

            {"title": "End of guide — the real usage order",
             "body": ("1) Connection/Settings → configure + Apply & Save\n2) Connect\n3) QSDELAY/Frequency + enable Temp Control\n4) Set a program (Mode/time/Fire-Rest) → Preview → Start\n   or fire manually with FIRE (open the roof first)\n5) Watch the charts/Logs • rain stops everything for you\n\nThe demo sample values are restored when this guide closes\nYou can reopen it anytime from the 'Tutorial' button"),
             "widget": "tutorial_btn", "on_show": main},
        ]
        self._tutorial = TutorialOverlay(self, steps, self._ui_refs,
                                         on_close=self._tut_restore_demo)
        self._tutorial.start()

    def _auto_update_status(self):
        if self.laser:
            try:
                status = self.laser.get_status()  # อาจได้ None ถ้า BUSY/timeout
                if status:                        # มีค่าใหม่ค่อยอัปเดต
                    self.laser_status_var.set(f"Laser: {status}")
                    self._set_laser_state(status)
            except Exception as e:
                self.laser_status_var.set("Laser: ERROR")
                self._set_laser_state("ERROR")
        else:
            self.laser_status_var.set("Laser: -")
            self._set_laser_state("Disconnected")

        # เว้น 5 วินาทีตามที่ต้องการ
        self.after(5000, self._auto_update_status)

    # ----- Program Tab Builder -----
    def add_program(self, init_data: dict | None = None):
        idx = len(self.programs)

        tab = ttk.Frame(self.prog_nb)
        self.prog_nb.add(tab, text=f"Program {idx+1}")

        pv = {
            "name": tk.StringVar(value=f"Program {idx+1}"),
            "enabled": tk.BooleanVar(value=True),
            "mode": tk.StringVar(value="everyday"),  # everyday / selectday / once
            "start": tk.StringVar(value="16:30"),
            "end": tk.StringVar(value="16:50"),
            # "fire_min": tk.IntVar(value=1),
            # "rest_min": tk.IntVar(value=1),

            "fire_ms": tk.StringVar(value="1"),   # minutes, supports M.SS (e.g., 2.30)
            "rest_ms": tk.StringVar(value="1"),

            "times": tk.StringVar(value="48"),    # โหมด 24h: จำนวนครั้ง/วัน (คำนวณ Rest)

            "once_date": tk.StringVar(value=date.today().isoformat()),
            "sel_dates": set(),  # only select date (set of date)
            "edit_mode": tk.BooleanVar(value=True),
        }

        def _cur_idx(v=pv):
            try:
                return self.programs.index(v)
            except ValueError:
                return -1


        if init_data:
            pv["name"].set(init_data.get("name", f"Program {idx+1}"))
            pv["enabled"].set(bool(init_data.get("enabled", True)))
            pv["mode"].set(init_data.get("mode", "everyday"))
            pv["start"].set(init_data.get("start", "16:30"))
            pv["end"].set(init_data.get("end", "16:50"))
            pv["fire_ms"].set(self._ms_to_minutes_text(int(init_data.get("fire_ms", 60000))))
            pv["rest_ms"].set(self._ms_to_minutes_text(int(init_data.get("rest_ms", 60000))))
            pv["times"].set(str(init_data.get("times", 48)))


            pv["edit_mode"] = tk.BooleanVar(value=True)  # เริ่มต้นแก้ไขได้

            if pv["mode"].get() == "once":
                d = init_data.get("once_date", date.today().isoformat())
                pv["once_date"].set(d)
            else:
                ds = init_data.get("dates", [])
                try:
                    pv["sel_dates"] = {date.fromisoformat(x) for x in ds}
                except Exception:
                    pv["sel_dates"] = set()

        # Row 0: enable + mode
        row0 = ttk.Frame(tab); row0.pack(fill=tk.X, pady=3)
        ttk.Checkbutton(row0, text="Enable", variable=pv["enabled"]).pack(side=tk.LEFT, padx=4)



        ttk.Label(row0, text="Mode").pack(side=tk.LEFT)
        mode_cb = ttk.Combobox(
            row0,
            textvariable=pv["mode"],
            width=16,
            state="readonly",
            values=["everyday", "weekdays", "selectday", "once", "24h"]
        )

        mode_cb.pack(side=tk.LEFT, padx=4)
        pv["mode_cb"] = mode_cb
        if "mode_cb" not in self._ui_refs:
            self._ui_refs["mode_cb"] = mode_cb


        # row_name = ttk.Frame(tab); row_name.pack(fill=tk.X, pady=3)
        ttk.Label(row0, text="Program Name").pack(side=tk.LEFT, padx=4)
        name_entry = ttk.Entry(row0, textvariable=pv["name"], width=15)
        name_entry.pack(side=tk.LEFT, padx=4)
        pv["name_entry"] = name_entry

        def _apply_name(_=None, i=idx):
            self._update_program_tab_titles()
            self.save_config()

        ttk.Button(row0, text="Apply", command=_apply_name).pack(side=tk.LEFT, padx=4)
        name_entry.bind("<Return>", _apply_name)

        # Row 1: time + fire/rest
        row1 = ttk.Frame(tab); row1.pack(fill=tk.X, pady=3)
        ttk.Label(row1, text="Start (HH:MM)").pack(side=tk.LEFT)
        pv["start_entry"] = ttk.Entry(row1, textvariable=pv["start"], width=8)
        pv["start_entry"].pack(side=tk.LEFT, padx=4)
        ttk.Label(row1, text="End (HH:MM)").pack(side=tk.LEFT)
        pv["end_entry"] = ttk.Entry(row1, textvariable=pv["end"], width=8)
        pv["end_entry"].pack(side=tk.LEFT, padx=4)
        ttk.Label(row1, text="Fire (min)").pack(side=tk.LEFT)
        pv["fire_entry"] = ttk.Entry(row1, textvariable=pv["fire_ms"], width=5)
        pv["fire_entry"].pack(side=tk.LEFT, padx=4)
        ttk.Label(row1, text="Rest (min)").pack(side=tk.LEFT)
        pv["rest_entry"] = ttk.Entry(row1, textvariable=pv["rest_ms"], width=5)
        pv["rest_entry"].pack(side=tk.LEFT, padx=4)

        if "fire_entry" not in self._ui_refs:
            self._ui_refs["fire_entry"] = pv["fire_entry"]
        if "rest_entry" not in self._ui_refs:
            self._ui_refs["rest_entry"] = pv["rest_entry"]
        if "start_entry" not in self._ui_refs:
            self._ui_refs["start_entry"] = pv["start_entry"]
        if "end_entry" not in self._ui_refs:
            self._ui_refs["end_entry"] = pv["end_entry"]

        # Row 2: date area by mode
        date_area = ttk.Frame(tab); date_area.pack(fill=tk.X, pady=3)
        pv["date_area"] = date_area

        # once UI
        once_frm = ttk.Frame(date_area)
        ttk.Label(once_frm, text="Once date:").pack(side=tk.LEFT)
        ttk.Label(once_frm, textvariable=pv["once_date"]).pack(side=tk.LEFT, padx=6)
        ttk.Button(once_frm, text="Select Date", command=lambda v=pv: self.pick_once_date(v)).pack(side=tk.LEFT, padx=4)

        # selectday UI
        only_frm = ttk.Frame(date_area)
        ttk.Label(only_frm, text="Selected dates:").pack(side=tk.LEFT)
        lbl = ttk.Label(only_frm, text="(0)"); lbl.pack(side=tk.LEFT, padx=6)
        pv["dates_label"] = lbl
        ttk.Button(only_frm, text="Select Multiple Dates", command=lambda v=pv: self.pick_multi_dates(v)).pack(side=tk.LEFT, padx=4)

        pv["once_frm"] = once_frm
        pv["only_frm"] = only_frm

        # 24h UI: จำนวนครั้ง/วัน → คำนวณ Rest ให้กระจายเต็ม 24 ชม.
        h24_frm = ttk.Frame(date_area)
        ttk.Label(h24_frm, text="Run 24h/day — Times/day:").pack(side=tk.LEFT)
        pv["times_entry"] = ttk.Entry(h24_frm, textvariable=pv["times"], width=6)
        pv["times_entry"].pack(side=tk.LEFT, padx=4)
        pv["h24_rest_lbl"] = ttk.Label(h24_frm, text="", foreground="gray")
        pv["h24_rest_lbl"].pack(side=tk.LEFT, padx=10)
        pv["h24_frm"] = h24_frm

        # อัปเดต Rest อัตโนมัติเมื่อแก้ Times/day หรือ Fire (เฉพาะโหมด 24h)
        def _h24_trace(*_a, v=pv):
            if v["mode"].get().lower() == "24h":
                self._recompute_h24(v)
        pv["times"].trace_add("write", _h24_trace)
        pv["fire_ms"].trace_add("write", _h24_trace)

        # Row 3: preview + status + progress
        row2 = ttk.Frame(tab); row2.pack(fill=tk.X, pady=3)
        btn_calc = ttk.Button(row2, text="Calculate Cycles",
                command=lambda i=idx: self.preview_cycles(i))
        btn_calc.pack(side=tk.LEFT, padx=4)
        if "calc_cycles_btn" not in self._ui_refs:
            self._ui_refs["calc_cycles_btn"] = btn_calc

        btn_preview = ttk.Button(row2, text="Preview Fire Times",
                command=lambda i=idx: self.preview_fire_times(i))
        btn_preview.pack(side=tk.LEFT, padx=4)
        if "preview_btn" not in self._ui_refs:
            self._ui_refs["preview_btn"] = btn_preview

        cyc = ttk.Label(row2, text="LOOP = -"); cyc.pack(side=tk.LEFT, padx=8)


        status = ttk.Label(row2, text="Idle")
        status.pack(side=tk.LEFT, padx=10)
        prog = ttk.Progressbar(row2, length=200, mode="determinate", maximum=1, value=0); prog.pack(side=tk.LEFT, padx=6)
        count = ttk.Label(row2, text="", foreground="gray"); count.pack(side=tk.LEFT, padx=6)

        pv["cycle_label"] = cyc
        pv["status_lbl"] = status
        pv["progbar"] = prog
        pv["count_lbl"] = count

        # Row 4: start/stop/remove
        row3 = ttk.Frame(tab); row3.pack(fill=tk.X, pady=3)
        btn_start_prog = ttk.Button(row3, text="Start Program", command=lambda v=pv: self.start_program(_cur_idx(v)))
        btn_start_prog.pack(side=tk.LEFT, padx=4)
        if "start_program_btn" not in self._ui_refs:
            self._ui_refs["start_program_btn"] = btn_start_prog
        btn_stop_prog = ttk.Button(row3, text="Stop Program",  command=lambda v=pv: self.stop_program(_cur_idx(v)))
        btn_stop_prog.pack(side=tk.LEFT, padx=4)
        if "stop_program_btn" not in self._ui_refs:
            self._ui_refs["stop_program_btn"] = btn_stop_prog
        ttk.Button(row3, text="Remove Program",command=lambda v=pv: self.remove_program(_cur_idx(v))).pack(side=tk.LEFT, padx=4)
        btn_dup = ttk.Button(row3, text="Duplicate",     command=lambda v=pv: self.duplicate_program(_cur_idx(v)))
        btn_dup.pack(side=tk.LEFT, padx=4)
        if "duplicate_btn" not in self._ui_refs:
            self._ui_refs["duplicate_btn"] = btn_dup
        # ปุ่ม Pause/Resume และกลไก pause ถูกลบออกทั้งหมด — ใช้ Start Program / Stop Program แทน

        # runtime state
        # pv["runner"] = None
        # pv["stop_event"] = threading.Event()
        # pv["active_thread"] = None
        # pv["tab"] = tab

        pv["runner"] = None             # เธรดผู้จัดการโปรแกรม
        pv["manager_stop"] = None       # Event หยุดผู้จัดการ
        pv["active_thread"] = None      # เธรด one-shot ที่กำลังทำงาน
        pv["oneshot_stop"] = None       # Event หยุด one-shot รอบปัจจุบัน
        pv["tab"] = tab

        self.programs.append(pv)

        # react to mode change
        def on_mode_change(_=None, v=pv):
            if v["mode"].get().lower() == "once":
                v["once_date"].set(date.today().isoformat())
            self._render_date_area(v)
        mode_cb.bind("<<ComboboxSelected>>", on_mode_change)
        self._render_date_area(pv)
        self._update_program_tab_titles()

        return idx

    def remove_program(self, idx: int):
        # ✅ ต้องกัน idx ผิดก่อน (เช่น -1 หรือเกินช่วง)
        if idx is None or idx < 0 or idx >= len(self.programs):
            return

        v = self.programs[idx]

        with self.active_program_lock:
            if self.active_program_idx == idx:
                self.active_program_idx = None

        # หยุดการทำงานก่อนลบแท็บ/ลบ list
        self.stop_program(idx)

        try:
            self.prog_nb.forget(v["tab"])
            v["tab"].destroy()
        except Exception:
            pass

        del self.programs[idx]
        # ❗ index ของโปรแกรมที่เหลือเลื่อนลง 1 → ต้อง remap state ที่ผูกกับ index
        self._reindex_after_remove(idx)
        self._update_program_tab_titles()
        self.save_config()

    def _reindex_after_remove(self, removed_idx: int) -> None:
        """
        หลังลบโปรแกรมที่ index=removed_idx ทุก index ที่มากกว่าจะเลื่อนลง 1
        state ที่ผูกกับ index ต้องถูก remap ไม่งั้น timer/CSV จะชี้ผิดโปรแกรม
        """
        # 1) timer dicts: ทิ้ง key ที่ถูกลบ, เลื่อน key ที่มากกว่าลง 1
        for d in (self._prefire_timers, self._postrest_timers):
            t = d.pop(removed_idx, None)
            if t and getattr(t, "is_alive", lambda: False)():
                try:
                    t.cancel()
                except Exception:
                    pass
            for k in sorted(k for k in d.keys() if k > removed_idx):
                d[k - 1] = d.pop(k)

        # 2) delayed roof close handle (dict ต่อโปรแกรม)
        dc = getattr(self, "_delayed_close_after_ids", None)
        if isinstance(dc, dict):
            aid = dc.pop(removed_idx, None)
            if aid is not None:
                self._cancel_handle(aid)
            for k in sorted(k for k in dc.keys() if k > removed_idx):
                dc[k - 1] = dc.pop(k)

        # 3) index ที่เก็บเป็นค่าเดี่ยว
        for attr in ("active_program_idx", "tele_owner_idx"):
            cur = getattr(self, attr, None)
            if cur is None:
                continue
            if cur == removed_idx:
                setattr(self, attr, None)
            elif cur > removed_idx:
                setattr(self, attr, cur - 1)

        # 4) รายการ index ที่รอ auto-restart (ลบตัวที่ถูกลบ, เลื่อนตัวที่มากกว่าลง 1)
        pend = getattr(self, "_rain_stopped_programs", None)
        if isinstance(pend, list):
            self._rain_stopped_programs = [
                (i - 1 if i > removed_idx else i)
                for i in pend if i != removed_idx
            ]

    def _update_program_tab_titles(self):
        for i, v in enumerate(self.programs):
            try:
                nm = (v.get("name").get().strip() if v.get("name") else "")  # type: ignore
                tab_name = nm if nm else f"Program {i+1}"
                self.prog_nb.tab(v["tab"], text=tab_name)
            except Exception:
                pass

    def duplicate_program(self, idx: int):
        if idx < 0 or idx >= len(self.programs):
            return
        v = self.programs[idx]

        # ดึงค่าปัจจุบันเป็น init_data
        init_data = {
            "name": (v["name"].get().strip() if v.get("name") else f"Program {idx+1}") + " (copy)",
            "enabled": bool(v["enabled"].get()),
            "mode": v["mode"].get().lower(),
            "start": v["start"].get(),
            "end": v["end"].get(),
            "fire_ms": self._minutes_text_to_ms(v["fire_ms"].get()),
            "rest_ms": self._minutes_text_to_ms(v["rest_ms"].get()),
            "times": v["times"].get(),
        }

        if init_data["mode"] == "once":
            init_data["once_date"] = v["once_date"].get()
        elif init_data["mode"] == "selectday":
            init_data["dates"] = [d.isoformat() for d in sorted(v["sel_dates"])]

        new_idx = self.add_program(init_data)
        self.prog_nb.select(self.programs[new_idx]["tab"])
        self.save_config()

    def _render_date_area(self, v: dict):
        for w in v["date_area"].winfo_children():
            w.pack_forget()

        mode = v["mode"].get().lower()
        if mode == "everyday":
            ttk.Label(
                v["date_area"],
                text="Run every day",
                foreground="gray"
            ).pack(anchor="w")

        elif mode == "weekdays":
            ttk.Label(
                v["date_area"],
                text="Run Monday – Friday (Skip weekend)",
                foreground="gray"
            ).pack(anchor="w")

        elif mode == "24h":
            # ยิงต่อเนื่อง 24 ชม. ทุกวัน — ตั้งจำนวนครั้ง/วัน + Fire, ระบบคำนวณ Rest
            # Start/End/Rest ไม่ใช้ → ปิดไว้กันสับสน
            for key in ("start_entry", "end_entry", "rest_entry"):
                try:
                    v[key].config(state="disabled")
                except Exception:
                    pass
            v["h24_frm"].pack(fill=tk.X)
            self._recompute_h24(v)

        elif mode == "once":
            v["once_frm"].pack(fill=tk.X)

        else:  # selectday
            cnt = len(v["sel_dates"])
            v["dates_label"].config(text=f"({cnt})")
            v["only_frm"].pack(fill=tk.X)

        if mode != "24h":
            # กลับมาเปิดช่อง Start/End/Rest ตามสถานะแก้ไข
            st = "normal" if v.get("edit_mode") and v["edit_mode"].get() else "disabled"
            for key in ("start_entry", "end_entry", "rest_entry"):
                try:
                    v[key].config(state=st)
                except Exception:
                    pass
        
    def _recompute_h24(self, v: dict):
        """โหมด 24h: จาก Times/day + Fire → คำนวณ Rest ให้กระจายเต็ม 24 ชม.
        เขียนผลลง v["rest_ms"] (ให้ runner ใช้ต่อได้เลย) และอัปเดต label.
        คืน (ok: bool, msg: str)
        """
        lbl = v.get("h24_rest_lbl")
        try:
            n = int(float(str(v["times"].get()).strip()))
        except Exception:
            if lbl: lbl.config(text="Times/day must be a number", foreground="#b00")
            return False, "Times/day must be a number"
        if n <= 0:
            if lbl: lbl.config(text="Times/day must be > 0", foreground="#b00")
            return False, "Times/day must be greater than 0"
        try:
            fire_min = self._parse_minutes_text(v["fire_ms"].get())
        except Exception as e:
            if lbl: lbl.config(text=f"Invalid Fire: {e}", foreground="#b00")
            return False, f"Invalid Fire: {e}"

        cycle_min = 1440.0 / n            # 24 ชม. = 1440 min หารจำนวนครั้ง
        rest_min = cycle_min - fire_min
        if fire_min <= 0:
            if lbl: lbl.config(text="Fire must be > 0", foreground="#b00")
            return False, "Fire must be greater than 0"
        if rest_min < 0:
            if lbl:
                lbl.config(text=f"Fire too long — {cycle_min:.2f} min",
                           foreground="#b00")
            return False, (f"Fire ({fire_min:.2f} min) is longer than the cycle "
                           f"({cycle_min:.2f} min) for {n} times/day")

        rest_ms = int(round(rest_min * 60000))
        v["rest_ms"].set(self._ms_to_minutes_text(rest_ms))
        if lbl:
            lbl.config(
                text=(f"→ cycle {cycle_min:.2f} min  (Fire {fire_min:g} + "
                      f"Rest {self._ms_to_minutes_text(rest_ms)})"),
                foreground="gray")
        return True, ""

    def _ui_update_prog(self, idx: int, done: int, total: int, state: str):
        try:
            self.after(0, lambda: self._update_prog_ui(idx, done, total, state))
        except Exception:
            pass

    def pick_once_date(self, v: dict):
        dlg = CalendarDialog(self, title="Select Date (Once)", multi=False)
        if dlg.result:
            d = sorted(list(dlg.result))[0]
            v["once_date"].set(d.isoformat())

    def pick_multi_dates(self, v: dict):
        dlg = CalendarDialog(self, title="Select Multiple Dates", multi=True, initial=v["sel_dates"])
        if dlg.result is not None:
            v["sel_dates"] = set(dlg.result)
            self._render_date_area(v)

    # ---------- Plots ----------
    def _init_plots(self):
        self.fig = Figure(figsize=(8, 5.2), dpi=100)
        self.ax1 = self.fig.add_subplot(211)
        self.ax1.set_ylim(-0.2, 1.2); self.ax1.set_ylabel("FIRE (1) / REST (0)")
        self.ax1.grid(True, linestyle=":", alpha=0.5)
        self.line_x, self.line_y = [], []
        (self.line_status,) = self.ax1.plot([], [], lw=2)

        self.ax2 = self.fig.add_subplot(212)
        self.ax2.set_ylabel("DTEMF / LTEMF")
        self.ax2.grid(True, linestyle=":", alpha=0.5)
        self.tele_x, self.tele_d, self.tele_l = [], [], []
        (self.line_dtemf,) = self.ax2.plot([], [], lw=1.6, label="DTEMF")
        (self.line_ltemf,) = self.ax2.plot([], [], lw=1.6, label="LTEMF")
        self.ax2.legend(loc="upper left")
        
        self.canvas = FigureCanvasTkAgg(self.fig, master=self.plot_frame)
        self.canvas.draw()
        widget = self.canvas.get_tk_widget()
        widget.pack(fill=tk.BOTH, expand=True)

        # ▼ สร้างเมนูคลิกขวาสำหรับกราฟ
        self.chart_menu = tk.Menu(widget, tearoff=0)
        self.chart_menu.add_command(label="Clear chart", command=self.clear_charts)

        # bind คลิกขวา (ปุ่ม 3) ให้แสดงเมนู
        widget.bind("<Button-3>", self._on_chart_right_click)

    def clear_charts(self):
        """ล้างข้อมูลกราฟทั้งหมด"""
        # ล้างข้อมูลที่เก็บไว้
        self.line_x.clear()
        self.line_y.clear()
        self.tele_x.clear()
        self.tele_d.clear()
        self.tele_l.clear()

        # ล้างเส้นกราฟ
        self.line_status.set_data([], [])
        self.line_dtemf.set_data([], [])
        self.line_ltemf.set_data([], [])

        # รีเซ็ตแกนให้เป็นค่า default คร่าว ๆ
        now = datetime.now(TZ)
        self.ax1.set_xlim(now - timedelta(minutes=5), now + timedelta(seconds=5))
        self.ax1.set_ylim(-0.2, 1.2)

        self.ax2.set_xlim(now - timedelta(minutes=5), now + timedelta(seconds=5))
        self.ax2.set_ylim(0, 1)  # เดี๋ยวพอมีข้อมูลใหม่ autoscale ใน `_update_clock_and_plot`

        self.canvas.draw_idle()
        self.log("Clear charts")

    def _on_chart_right_click(self, event):
        """แสดงเมนูคลิกขวาบนกราฟ"""
        try:
            self.chart_menu.tk_popup(event.x_root, event.y_root)
        finally:
            self.chart_menu.grab_release()

    def _append_status_point(self, y: int):
        now = datetime.now(TZ)
        self.line_x.append(now); self.line_y.append(y)
        cutoff = now - timedelta(hours=3)
        while self.line_x and self.line_x[0] < cutoff:
            self.line_x.pop(0); self.line_y.pop(0)

    def _append_telemetry_point(self, d: float | None, l: float | None):
        now = datetime.now(TZ)
        self.tele_x.append(now)
        self.tele_d.append(float("nan") if d is None else d)
        self.tele_l.append(float("nan") if l is None else l)
        cutoff = now - timedelta(hours=3)
        while self.tele_x and self.tele_x[0] < cutoff:
            self.tele_x.pop(0); self.tele_d.pop(0); self.tele_l.pop(0)

    def _ui_telemetry_tick(self):
        """
        อัปเดตตัวเลขบน UI และกราฟ 'ตลอดเวลา'
        - ถ้ากำลังอัด CSV อยู่: ปล่อยให้ thread CSV เป็นคนอ่าน ลดการชนกัน (แต่ยังอัปเดต label จากค่า last_* ที่มี)
        - ถ้าไม่ได้อัด CSV: อ่านแบบเบา ๆ ด้วย try_send_cmd(timeout สั้น) โดยไม่แย่งงานคำสั่งควบคุม
        """
        try:
            # ถ้า CSV thread ทำงานอยู่ ให้หลีกทาง (ไม่ query ซ้ำ)
            csv_running = bool(self.tele_thread and self.tele_thread.is_alive())

            if not csv_running:
                # อ่านแบบเบา ๆ (quiet + non-blocking)
                d = self._query_float_quiet("$DTEMF ?", timeout_s=0.35)
                l = self._query_float_quiet("$LTEMF ?", timeout_s=0.35)

                # อัปเดตค่า cache/label ถ้าอ่านได้
                if d is not None:
                    self.last_dtemf = d
                if l is not None:
                    self.last_ltemf = l

                # อัปเดตกราฟเมื่อมีค่าใหม่อย่างน้อยหนึ่งตัว
                if d is not None or l is not None:
                    self._append_telemetry_point(d if d is not None else self.last_dtemf,
                                                l if l is not None else self.last_ltemf)

            # อัปเดต Label จากค่า cache ล่าสุด (ถ้ามี)
            if self.last_dtemf is not None:
                self.lbl_dtemf.config(text=f"{self.last_dtemf}")
            if self.last_ltemf is not None:
                self.lbl_ltemf.config(text=f"{self.last_ltemf}")

            # Realtime QSDELAY (lightweight poll)
            try:
                if self.laser:
                    now = time.monotonic()
                    if now - self._qsdelay_last_poll >= 1.0:
                        self._qsdelay_last_poll = now
                        focused = False
                        try:
                            focused = (self.focus_get() == self._ui_refs.get("qs_entry"))
                        except Exception:
                            focused = False
                        if not focused:
                            resp = self.laser.try_send_cmd("$QSDELAY ?", call_timeout=0.35)
                            if resp and "QSDELAY" in resp.upper():
                                m = re.search(r"[-+]?\d+(?:\.\d+)?", resp)
                                if m and hasattr(self, "qsdelay_live_var"):
                                    self.qsdelay_live_var.set(m.group(0))
            except Exception:
                pass

            # Realtime DFREQ (lightweight poll)
            try:
                if self.laser:
                    now = time.monotonic()
                    if now - self._dfreq_last_poll >= 1.0:
                        self._dfreq_last_poll = now
                        focused = False
                        try:
                            focused = (self.focus_get() == self._ui_refs.get("df_entry"))
                        except Exception:
                            focused = False
                        if not focused:
                            resp = self.laser.try_send_cmd("$DFREQ ?", call_timeout=0.35)
                            if resp and "DFREQ" in resp.upper():
                                m = re.search(r"[-+]?\d+(?:\.\d+)?", resp)
                                if m and hasattr(self, "dfreq_live_var"):
                                    self.dfreq_live_var.set(m.group(0))
            except Exception:
                pass

        finally:
            # วนทุก 1 วินาที
            self.after(1000, self._ui_telemetry_tick)

    # ---------- Connection & Commands ----------
    def _get_laser_port(self) -> int:
        """คืนพอร์ตที่ใช้จริง — ถ้าช่อง Port ว่าง/ไม่ถูกต้อง ใช้ DEFAULT_LASER_PORT"""
        try:
            raw = str(self.port_var.get()).strip()
        except Exception:
            raw = ""
        if not raw:
            return DEFAULT_LASER_PORT
        try:
            return int(raw)
        except Exception:
            return DEFAULT_LASER_PORT

    def connect(self):
        host, port = self.ip_var.get().strip(), self._get_laser_port()
        try:
            self.laser = LaserClient(host, port, login_user=self.user_var.get().strip())
            self.laser.on_event = lambda m: self._laser_log(m)
            self.laser.connect()
            self.log(f"Connected to {host}:{port}")
            self._set_laser_state("Connected")
            self.conn_status.config(text="Connected", foreground="green")
            self._send(f"$LOGIN {self.user_var.get().strip()}")
            self.log(f"LOGIN user → {self.user_var.get().strip()}")

            # อ่านค่า QSDELAY/DFREQ จากเครื่องจริงครั้งแรก (ให้ Value ไม่อ้างอิงค่าที่กด Set)
            try:
                r1 = self.laser.try_send_cmd("$QSDELAY ?", call_timeout=0.5)
                if r1 and "QSDELAY" in r1.upper():
                    m = re.search(r"[-+]?\d+(?:\.\d+)?", r1)
                    if m:
                        self.qsdelay_live_var.set(m.group(0))
                r2 = self.laser.try_send_cmd("$DFREQ ?", call_timeout=0.5)
                if r2 and "DFREQ" in r2.upper():
                    m = re.search(r"[-+]?\d+(?:\.\d+)?", r2)
                    if m:
                        self.dfreq_live_var.set(m.group(0))
            except Exception:
                pass
            self.save_config()
        except Exception as e:
            messagebox.showerror("Connect failed", str(e))
            self.log(f"Connect failed: {e}")
            self.conn_status.config(text="Disconnected", foreground="red")
            self._set_laser_state("Disconnected")

    def disconnect(self):
        # Stop all running programs before disconnecting
        try:
            self.stop_all_programs()
        except Exception:
            pass

        # ยกเลิก timer ทุกโปรแกรมก่อน
        for i in range(len(self.programs)):
            try: self._cancel_api_timers_for(i)
            except Exception: pass

        self._stop_telemetry()
        if self.laser: self.laser.close()
        self.log("Disconnected")
        self.conn_status.config(text="Disconnected", foreground="red")
        self._set_laser_state("Disconnected")

    def _send(self, cmd: str):
        def worker():
            try:
                if not self.laser: raise RuntimeError("Not connected")
                resp = self.laser.send_cmd(cmd)
                self._log_laser_io(cmd, resp=resp)
                return resp
            except Exception as e:
                self._log_laser_io(cmd, err=e)
                return ""
        threading.Thread(target=worker, daemon=True).start()

    # ---------- Manual controls ----------
    def cmd_fire(self):
        if not self.laser:
            try:
                messagebox.showwarning(
                    "Laser Not Connected",
                    "Laser is not connected.\nPlease click Connect before firing."
                )
            except Exception:
                pass
            try:
                self.log("FIRE blocked: laser not connected")
            except Exception:
                pass
            return

        # --- SAFETY INTERLOCK ---
        if not self._guard_fire_by_roof():
            with self.manual_lock:
                self.is_firing = False
            try:
                self._append_status_point(0)
            except Exception:
                pass
            return

        with self.manual_lock:
            self.is_firing = True
        self._append_status_point(1)
        # self._send("$FIRE")
        self._safe_fire()

        # (ส่วน auto CSV เดิมของคุณคงไว้ได้)


        # กรณีไม่มี telemetry thread → โหมด Manual ล้วน (เหมือนเดิม)
        if not (self.tele_thread and self.tele_thread.is_alive()):
            stamp = datetime.now(TZ).strftime('%Y%m%d_%H%M%S')
            manual_csv = os.path.join(getattr(self, "log_dir", LOG_DIR), f"telemetry_manual_{stamp}.csv")
            self.csv_name_var.set(manual_csv)
            self.record_var.set(True)
            self._start_telemetry()
            self.log(f"CSV START (manual) → {manual_csv}")
        else:
            # มี telemetry thread อยู่แล้ว → ส่วนใหญ่คือ CSV ของ Timer
            if self.tele_owner_idx is not None:
                # เริ่มบันทึกไฟล์ Manual parallel โดยใช้ thread เดิม
                stamp = datetime.now(TZ).strftime('%Y%m%d_%H%M%S')
                manual_csv = os.path.join(getattr(self, "log_dir", LOG_DIR), f"telemetry_manual_{stamp}.csv")
                self.manual_parallel_path = manual_csv
                self._manual_header_written = None
                self.log(f"CSV MANUAL PARALLEL START → {manual_csv}")
            # ถ้า tele_owner_idx เป็น None แสดงว่า thread นี้เป็นของ Manual อยู่แล้ว → ไม่ต้องทำอะไรเพิ่ม

    def cmd_standby(self):
        self.tele_pause_until = time.monotonic() + 1.5
        with self.manual_lock:
            self.is_firing = False
        self._append_status_point(0)
        self._send("$STANDBY")

        # ถ้ามีโปรแกรม Timer เป็นเจ้าของ CSV → ห้ามหยุด thread หลัก
        if self.tele_owner_idx is not None:
            # ปิดเฉพาะไฟล์ manual parallel (ถ้ามี)
            if self.manual_parallel_path:
                self.log(f"CSV MANUAL PARALLEL STOP → {self.manual_parallel_path}")
            self.manual_parallel_path = None
            self._manual_header_written = None
        else:
            # โหมด Manual ปกติ: STANDBY แล้วหยุด CSV ทั้งหมด
            if self.tele_thread and self.tele_thread.is_alive():
                self._stop_telemetry()
                self.record_var.set(False)
                self.log("CSV STOP (manual)")

    def cmd_stop(self):
        """Emergency STOP: หยุดยิง + หยุด CSV + ส่งคำสั่ง $STOP ไปที่เลเซอร์"""
        with self.manual_lock:
            self.is_firing = False
        self._append_status_point(0)

        # หยุดการบันทึก CSV ถ้ากำลังอัดอยู่
        try:
            if self.tele_thread and self.tele_thread.is_alive():  # FIX: ใช้ attribute จริงของคลาสนี้
                self._stop_telemetry()
                self.log("CSV STOP (manual STOP)")

            if hasattr(self, "record_var"):
                self.record_var.set(False)
            if hasattr(self, "tele_owner_idx"):
                self.tele_owner_idx = None
        except Exception as e:
            print("STOP: CSV stop error:", e)

        self._send("$STOP")

    def cmd_temp(self): self._send("$LTEMF ?")
    def cmd_qsdelay_query(self): self._send("$QSDELAY ?")
    def cmd_dfreq_query(self): self._send("$DFREQ ?")

    def apply_qsdelay(self):
        val = self.qsdelay_var.get().strip()
        if not re.fullmatch(r"\d+", val):
            messagebox.showerror("QSDELAY", "Please enter an integer value (µs)."); return
        iv = int(val)
        if not (0 <= iv <= 400):
            messagebox.showwarning("QSDELAY", "Recommended range: 0 – 400 µs.")
        self._send(f"$QSDELAY {iv}")
        self.log(f"QSDELAY → {iv} µs")
        self.save_config()

    def apply_dfreq(self):
        raw = self.freq_var.get().strip()
        m = re.fullmatch(r"(?i)\s*([0-9]+(?:\.\d+)?)\s*([kKmM]?)\s*", raw)
        if not m:
            messagebox.showerror("Frequency", "Invalid format (e.g., 20 or 1k)."); return
        val = float(m.group(1)); unit = m.group(2).lower()
        if unit == "k": val *= 1000
        elif unit == "m": val *= 1_000_000
        hz = int(val)
        if not (1 <= hz <= 22):
            messagebox.showwarning("Frequency", "Recommended range: 1 – 22 Hz.")
        self._send(f"$DFREQ {hz}")
        self.log(f"DFREQ → {hz} Hz")
        self.save_config()

    # ---------- Telemetry ----------
    def _default_csv_name(self) -> str:
        return os.path.join(getattr(self, "log_dir", LOG_DIR), f"telemetry_{datetime.now(TZ).strftime('%Y%m%d')}.csv")

    # ================================================================== #
    #  Data Logger — บันทึก CSV ต่อเนื่องตลอดเวลา (วันละ 1 ไฟล์, ล็อกไฟล์)  #
    # ================================================================== #
    def _datalog_dir(self) -> str:
        """โฟลเดอร์เก็บไฟล์ data logger — ใช้ค่าที่ตั้งไว้ ถ้าว่างใช้ Logs directory"""
        d = (getattr(self, "datalog_dir", "") or "").strip()
        if not d:
            d = getattr(self, "log_dir", LOG_DIR) or LOG_DIR
        return d

    def _datalog_path_for_today(self) -> str:
        d = self._datalog_dir()
        os.makedirs(d, exist_ok=True)
        return os.path.join(d, f"datalog_{datetime.now(TZ).strftime('%Y%m%d')}.csv")

    def _build_logger_row(self, d=None, l=None) -> list:
        """สร้างแถวข้อมูล 1 แถว (คอลัมน์ตาม DATALOG_HEADER)
        ต้องเรียกบน main thread (อ่าน Tk variables) — ค่า DTEMF/LTEMF (d,l)
        ให้ query มาจาก worker ก่อนแล้วส่งเข้ามา (เลี่ยง block UI)"""
        now = datetime.now(TZ)
        connected = bool(self.laser)
        with self.manual_lock:
            status_num = 1 if self.is_firing else 0
        try:
            qs = (self.qsdelay_live_var.get().strip()
                  if hasattr(self, "qsdelay_live_var") else self.qsdelay_var.get().strip())
        except Exception:
            qs = ""

        try:    maxv = float(self.max_temp_var.get())
        except Exception: maxv = None
        try:    max_dtemf = float(self.max_dtemf_var.get())
        except Exception: max_dtemf = None
        try:    temp_enabled = bool(self.temp_ctl_enabled.get())
        except Exception: temp_enabled = True
        ltemf_over = (temp_enabled and l is not None and maxv is not None and l > maxv)
        dtemf_over = (temp_enabled and d is not None and max_dtemf is not None and d > max_dtemf)
        overload = ltemf_over or dtemf_over

        roof_state = self._get_roof_status_cached()
        in_t, in_rh, out_t, out_rh = self._sensor_csv_values()

        # ค่าจาก Weather Station — อ่านจาก self._wx_vars (ว่าง "-" จนกว่าจะต่อ API)
        # เมื่อฟังก์ชันรับค่าจาก API ตั้งค่า self._wx_vars[...].set(...) แล้ว
        # คอลัมน์ WX_* จะถูกบันทึกให้อัตโนมัติโดยไม่ต้องแก้ตรงนี้
        wx_vals = []
        for f in WEATHER_FIELDS:
            try:
                v = str(self._wx_vars[f].get()).strip()
            except Exception:
                v = ""
            wx_vals.append("" if v in ("", "-") else v)

        return [
            now.strftime("%Y-%m-%d"),
            now.strftime("%H:%M:%S"),
            now.tzname() or "UTC+7",
            "Connected" if connected else "Disconnected",
            status_num, qs,
            d if d is not None else "",
            l if l is not None else "",
            overload, roof_state,
            in_t, in_rh, out_t, out_rh,
        ] + wx_vals

    def _datalog_ensure_file(self):
        """เปิดไฟล์ของวันนี้ (หมุนไฟล์เมื่อข้ามวัน) พร้อมเขียน header ถ้าไฟล์ใหม่"""
        today = datetime.now(TZ).date().isoformat()
        if self._datalog_fh is not None and self._datalog_cur_date == today:
            return
        self._datalog_close()                     # ปิดไฟล์วันก่อน (ถ้ามี)
        path, need_header = self._datalog_pick_file()
        self._datalog_fh = open_write_locked_append(path)
        self._datalog_path = path
        self._datalog_cur_date = today
        if need_header:
            csv.writer(self._datalog_fh).writerow(DATALOG_HEADER)
            self._datalog_fh.flush()
        try:
            self.after(0, lambda p=path: self._datalog_status_var.set(
                f"Logging → {os.path.basename(p)}"))
        except Exception:
            pass
        self.log(f"Data logger → {path} (locked)")

    @staticmethod
    def _datalog_header_matches(path: str) -> bool:
        """True ถ้าบรรทัดแรกของไฟล์ = DATALOG_HEADER ปัจจุบัน (คอลัมน์ตรงกัน)"""
        try:
            with open(path, "r", newline="", encoding="utf-8") as f:
                first = next(csv.reader(f), [])
            return first == DATALOG_HEADER
        except Exception:
            return False

    def _datalog_pick_file(self):
        """เลือกไฟล์ของวันนี้ที่คอลัมน์ตรงรูปแบบปัจจุบัน
        - ไฟล์ใหม่/ว่าง → ใช้เลย (ต้องเขียน header)
        - มีอยู่+header ตรง → append ต่อ (ไม่เขียน header)
        - มีอยู่แต่ header ไม่ตรง (เช่น ไฟล์เก่าไม่มีคอลัมน์ WX) → เลื่อนไป _2, _3, ...
        คืน (path, need_header)
        """
        base = self._datalog_path_for_today()        # .../datalog_YYYYMMDD.csv
        root, ext = os.path.splitext(base)
        candidates = [base] + [f"{root}_{n}{ext}" for n in range(2, 100)]
        for path in candidates:
            if (not os.path.exists(path)) or os.path.getsize(path) == 0:
                return path, True                    # ไฟล์ใหม่ → เขียน header
            if self._datalog_header_matches(path):
                return path, False                   # header ตรง → เขียนต่อ
            # header ไม่ตรง → ลองไฟล์ถัดไป (กันเหลื่อมคอลัมน์)
        return base, True

    def _datalog_close(self):
        lock = self.__dict__.get("_datalog_io_lock")
        if lock is not None:
            with lock:
                self._datalog_close_nolock()
        else:
            self._datalog_close_nolock()

    def _datalog_close_nolock(self):
        fh = self._datalog_fh
        self._datalog_fh = None
        self._datalog_cur_date = None
        if fh is not None:
            try:
                fh.flush()
                fh.close()
            except Exception:
                pass

    def _datalog_tick(self):
        """รอบบันทึกหนึ่งครั้ง — ทำงานบน main thread (ปลอดภัยกับ Tk)
        query DTEMF/LTEMF ใน worker สั้นๆ (ไม่ block UI) แล้วค่อยเขียนไฟล์"""
        if self._datalog_stop.is_set():
            return
        try:
            if getattr(self, "datalog_enabled", True):
                if self.laser:
                    # query เลเซอร์นอก main thread แล้วค่อยเขียน (เลี่ยง block UI)
                    def _q():
                        d = l = None
                        try:
                            d = self._query_float_quiet("$DTEMF ?")
                            l = self._query_float_quiet("$LTEMF ?")
                        except Exception:
                            pass
                        try:
                            self.after(0, lambda: self._datalog_write(d, l))
                        except Exception:
                            pass
                    threading.Thread(target=_q, daemon=True, name="DataLogQuery").start()
                else:
                    self._datalog_write(None, None)
            else:
                self._datalog_close()
        except Exception as e:
            now_ts = time.monotonic()
            if now_ts - self._datalog_fail_ts >= 60.0:
                self._datalog_fail_ts = now_ts
                self.log(f"Data logger tick error: {e} (suppress next 60s)")
        finally:
            if not self._datalog_stop.is_set():
                interval_ms = max(5, int(getattr(self, "datalog_interval", 300))) * 1000
                self._datalog_after_id = self.after(interval_ms, self._datalog_tick)

    def _datalog_write(self, d, l):
        """สร้างแถวบน main thread (อ่าน Tk vars) แล้วส่งให้ writer thread เขียนไฟล์
        — ไม่มี file I/O บน main thread"""
        if not getattr(self, "datalog_enabled", True) or self._datalog_stop.is_set():
            return
        try:
            row = self._build_logger_row(d, l)
        except Exception as e:
            self.log(f"Data logger row error: {e}")
            return
        self._datalog_q.put(row)

    def _datalog_write_row_io(self, row):
        """เขียนแถวลงไฟล์ (บล็อก I/O — เรียกบน DataLogWriter thread เท่านั้น)"""
        if not getattr(self, "datalog_enabled", True) or self._datalog_stop.is_set():
            return
        try:
            with self._datalog_io_lock:
                self._datalog_ensure_file()
                if self._datalog_fh is None:
                    return
                csv.writer(self._datalog_fh).writerow(row)
                self._datalog_fh.flush()
                fn = os.path.basename(self._datalog_path or "")
            t = datetime.now(TZ).strftime("%H:%M:%S")
            self.after(0, lambda t=t, fn=fn: self._datalog_flash(t, fn))
        except Exception as e:
            now_ts = time.monotonic()
            if now_ts - self._datalog_fail_ts >= 60.0:
                self._datalog_fail_ts = now_ts
                self.log(f"Data logger error: {e} (suppress next 60s)")
            self._datalog_close()                 # ปล่อย handle ให้ลองเปิดใหม่รอบหน้า

    def _datalog_writer_loop(self):
        """DataLogWriter thread: เขียนแถวจากคิวทีละแถว; None = หยุด"""
        while True:
            try:
                row = self._datalog_q.get()
            except Exception:
                continue
            if row is None:
                break
            self._datalog_write_row_io(row)

    def _start_datalog(self):
        """เริ่มลูปบันทึก (after-based) — เรียกครั้งเดียวตอนเปิดแอป"""
        self._datalog_stop.clear()
        if self._datalog_after_id is None:
            self._datalog_after_id = self.after(100, self._datalog_tick)
        if not self.datalog_enabled:
            self._datalog_status_var.set("Disabled")

    def _apply_datalog_enabled(self, enabled: bool):
        """เปิด/ปิด data logger จาก checkbox"""
        self.datalog_enabled = bool(enabled)
        try:
            self.datalog_enabled_var.set(self.datalog_enabled)
        except Exception:
            pass
        if self.datalog_enabled:
            self._datalog_stop.clear()
            # ยกเลิก tick ที่ค้าง แล้วรันทันที (เปิด+ล็อกไฟล์เดี๋ยวนี้) — กันลูปซ้อน
            if self._datalog_after_id is not None:
                try: self.after_cancel(self._datalog_after_id)
                except Exception: pass
                self._datalog_after_id = None
            self._datalog_tick()
            self.log("Data logger: ENABLED")
            self._datalog_last_var.set("Data Logger: on (waiting…)")
        else:
            self._datalog_close()
            self.log("Data logger: DISABLED")
            self._datalog_status_var.set("Disabled")
            self._datalog_last_var.set("Data Logger: off")
            lbl = getattr(self, "_datalog_main_lbl", None)
            if lbl is not None:
                try: lbl.configure(foreground="gray")
                except Exception: pass

    def _datalog_flash(self, t: str, fn: str):
        """อัปเดต indicator หน้า Main เมื่อเพิ่งบันทึก (เขียวแวบสั้นๆ)"""
        self._datalog_last_var.set(f"●  Data log saved {t}  ·  {fn}")
        lbl = getattr(self, "_datalog_main_lbl", None)
        if lbl is not None:
            try:
                lbl.configure(foreground="#1a8a34")           # เขียวตอนเพิ่งบันทึก
                self.after(1500, lambda: lbl.configure(foreground="gray"))
            except Exception:
                pass

    def _toggle_telemetry(self):
        if self.record_var.get(): self._start_telemetry()
        else: self._stop_telemetry()

    def _start_telemetry(self, path: str | None = None):
        """เริ่ม Telemetry CSV — เรียกได้จาก UI (checkbox) หรือจาก runner thread (ส่ง path มา)"""
        if not self.laser:
            self._alert("Telemetry", "Device not connected — telemetry CSV not started.")
            self._on_ui(self.record_var.set, False)
            return

        if path is None:
            path = str(self._cv("csv_name", "csv_name_var", "") or "").strip() or self._default_csv_name()
        if not os.path.isabs(path) and not path.startswith(getattr(self, "log_dir", LOG_DIR) + os.sep):
            path = os.path.join(getattr(self, "log_dir", LOG_DIR), path)
        self._on_ui(self.csv_name_var.set, path)
        self._tele_path = path

        os.makedirs(os.path.dirname(path), exist_ok=True)

        new_file = not os.path.exists(path)
        try:
            if new_file:
                with open(path, "w", newline="", encoding="utf-8") as f:
                    csv.writer(f).writerow([
                        "Date", "Time", "Timezone",
                        "STATUS", "QSDELAY", "DTEMF", "LTEMF", "overload", "ROOF_STATUS",
                        "In_Temp(C)", "In_RH(%)", "Out_Temp(C)", "Out_RH(%)"
                    ])
        except Exception as e:
            self._alert("CSV", f"Cannot create CSV file: {e}", kind="error")
            self._on_ui(self.record_var.set, False); return

        if self.tele_thread and self.tele_thread.is_alive():
            self.tele_stop.set()
            try:
                self.tele_thread.join(timeout=0.5)
            except Exception:
                pass
            self.tele_stop.clear()

        def worker():
            self.log("Started Telemetry recording (CSV)")

            while not self.tele_stop.is_set():
                if time.monotonic() < self.tele_pause_until:
                    time.sleep(0.2)
                    continue

                ts = datetime.now(TZ).isoformat(timespec="seconds")
                d = self._query_float("$DTEMF ?")
                l = self._query_float("$LTEMF ?")

                if d is not None:
                    self.last_dtemf = d
                    self.after(0, lambda v=d: self.lbl_dtemf.config(text=f"{v}"))
                if l is not None:
                    self.last_ltemf = l
                    self.after(0, lambda v=l: self.lbl_ltemf.config(text=f"{v}"))


                with self.manual_lock:
                    status_num = 1 if self.is_firing else 0
                # qs = self.qsdelay_var.get().strip()
                qs = (str(self._cv("qsdelay_live", "qsdelay_live_var", "") or "").strip()
                      or str(self._cv("qsdelay", "qsdelay_var", "") or "").strip())
                

                try:
                    maxv = float(self._cv("max_temp", "max_temp_var"))
                except Exception:
                    maxv = None
                try:
                    max_dtemf = float(self._cv("max_dtemf", "max_dtemf_var"))
                except Exception:
                    max_dtemf = None

                # ===== จำค่าล่าสุดของ DTEMF / LTEMF =====
                if not hasattr(self, "last_dtemf_value"):
                    self.last_dtemf_value = None
                if not hasattr(self, "last_ltemf_value"):
                    self.last_ltemf_value = None

                if d is not None:
                    self.last_dtemf_value = d
                else:
                    d = self.last_dtemf_value

                if l is not None:
                    self.last_ltemf_value = l
                else:
                    l = self.last_ltemf_value

                # overload: ตรวจทั้ง LTEMF และ DTEMF
                try:
                    temp_enabled = bool(self._cv("temp_ctl_enabled", "temp_ctl_enabled", True))
                except Exception:
                    temp_enabled = True
                ltemf_over = (temp_enabled and l is not None and maxv is not None and l > maxv)
                dtemf_over = (temp_enabled and d is not None and max_dtemf is not None and d > max_dtemf)
                overload = ltemf_over or dtemf_over

                try:
                    self.after(0, lambda dd=d, ll=l: self._append_telemetry_point(
                        float(dd) if dd is not None else None,
                        float(ll) if ll is not None else None
                    ))
                except Exception:
                    pass

                if overload:
                    triggered = "DTEMF" if dtemf_over else "LTEMF"
                    trig_val  = (float(d) if dtemf_over and d is not None else
                                 float(l) if l is not None else 0.0)
                    trig_max  = (float(max_dtemf) if dtemf_over and max_dtemf is not None else
                                 float(maxv) if maxv is not None else 0.0)
                    other_val = (float(l) if dtemf_over and l is not None else
                                 float(d) if d is not None else None)
                    other_max = (float(maxv) if dtemf_over and maxv is not None else
                                 float(max_dtemf) if max_dtemf is not None else 0.0)
                    self._ui_call(self._show_overheat_popup_dual,
                                  triggered, trig_val, trig_max, other_val, other_max)
                else:
                    self._ui_call(self._hide_overheat_popup)

                try:
                    # เตรียม row เดียว ใช้ได้ทั้ง main CSV และ manual parallel
                    now = datetime.now(TZ)
                    date_str = now.strftime("%Y-%m-%d")
                    time_str = now.strftime("%H:%M:%S")
                    tz_str = now.tzname() or "UTC+7"

                    roof_state = self._get_roof_status_cached()
                    in_t, in_rh, out_t, out_rh = self._sensor_csv_values()

                    row = [
                        date_str,           # Date
                        time_str,           # Time
                        tz_str,             # Timezone
                        status_num,         # STATUS (1 = Fire, 0 = Rest)
                        qs,                 # QSDELAY
                        d if d is not None else "",  # DTEMF
                        l if l is not None else "",  # LTEMF
                        overload,           # overload flag
                        roof_state,         # ROOF_STATUS
                        in_t,               # Indoor Temp (°C)
                        in_rh,              # Indoor RH (%)
                        out_t,              # Outdoor Temp (°C)
                        out_rh              # Outdoor RH (%)
                    ]

                    # เขียนไฟล์หลัก (Timer หรือ Manual ปกติ)
                    main_path = self._tele_path or self._default_csv_name()
                    with open(main_path, "a", newline="", encoding="utf-8") as f:
                        csv.writer(f).writerow(row)

                    # ถ้ามีไฟล์ Manual parallel ให้เขียนซ้ำลงไปด้วย
                    manual_path = getattr(self, "manual_parallel_path", None)
                    if manual_path:
                        try:
                            os.makedirs(os.path.dirname(manual_path), exist_ok=True)

                            # สร้าง header ไฟล์ manual ครั้งแรก
                            if self._manual_header_written != manual_path or not os.path.exists(manual_path):
                                with open(manual_path, "w", newline="", encoding="utf-8") as mf:
                                    csv.writer(mf).writerow([
                                        "Date", "Time", "Timezone",
                                        "STATUS", "QSDELAY", "DTEMF", "LTEMF", "overload", "ROOF_STATUS",
                                        "In_Temp(C)", "In_RH(%)", "Out_Temp(C)", "Out_RH(%)"
                                    ])
                                self._manual_header_written = manual_path

                            with open(manual_path, "a", newline="", encoding="utf-8") as mf:
                                csv.writer(mf).writerow(row)
                        except Exception as e2:
                            self.log(f"Manual parallel CSV write failed: {e2}")

                except Exception as e:
                    self.log(f"CSV write failed: {e}")

                for _ in range(int(self.tele_interval_sec * 10)):
                    if self.tele_stop.is_set():
                        break
                    time.sleep(0.1)
            self.log("Stopped Telemetry recording (CSV)")

        self.tele_thread = threading.Thread(target=worker, daemon=True)
        self.tele_thread.start()

    def _stop_telemetry(self):
        if self.tele_thread and self.tele_thread.is_alive():
            self.tele_stop.set()
            self.tele_thread.join(timeout=0.5)
        self.tele_thread = None
        self.tele_stop.clear()
        self.tele_owner_idx = None

        # ล้างสถานะ manual parallel
        self.manual_parallel_path = None
        self._manual_header_written = None

    def _cmd_name_from(self, cmd: str) -> str:
        # "$DTEMF ?" -> "DTEMF"
        s = cmd.strip()
        if s.startswith("$"):
            s = s[1:]
        return s.split()[0].upper() if s else ""

    def _query_float(self, cmd: str) -> float | None:
        try:
            if not self.laser:
                return None
            expect = self._cmd_name_from(cmd)

            resp = self.laser.try_send_cmd(cmd, call_timeout=0.6)
            if resp is None:
                return None  # BUSY
            self._log_laser_io(cmd, resp=resp)

            # ✅ กันค่าหลุด: ต้องเป็นคำตอบของคำสั่งที่เราถามจริง
            if expect and (expect not in resp.upper()):
                return None

            m = re.search(r"[-+]?\d+(?:\.\d+)?(?:[eE][-+]?\d+)?", resp)
            return float(m.group(0)) if m else None
        except Exception:
            return None
        
    def _query_float_quiet(self, cmd: str, timeout_s: float = 0.35) -> float | None:
        """อ่านค่า float แบบเบา ๆ: non-blocking, quiet (ไม่เขียน log), timeout สั้น"""
        try:
            if not self.laser:
                return None
            if time.monotonic() < self.tele_pause_until:
                return None

            expect = self._cmd_name_from(cmd)

            resp = self.laser.try_send_cmd(cmd, call_timeout=timeout_s)
            if resp is None:
                return None  # BUSY

            # ✅ กันค่าหลุด: ต้องเป็นคำตอบของคำสั่งที่เราถามจริง
            if expect and (expect not in resp.upper()):
                return None

            m = re.search(r"[-+]?\d+(?:\.\d+)?(?:[eE][-+]?\d+)?", resp)
            return float(m.group(0)) if m else None
        except Exception:
            return None
       
    def _parse_float_safe(self, s: str) -> float | None:
        """ดึงค่าทศนิยมตัวแรกจากสตริง เช่น '$LTEMF=33.2C' -> 33.2"""
        if s is None:
            return None
        m = re.search(r"([-+]?\d+(?:\.\d+)?)", str(s))
        try:
            return float(m.group(1)) if m else None
        except Exception:
            return None

    def _query_ltemf(self) -> float | None:
        """คืน LTEMF (°C): พยายาม query แบบเร็ว ถ้า busy ใช้ค่าล่าสุดจาก telemetry"""
        # 1) ถ้า telemetry เพิ่งอัปเดต มีค่าล่าสุด ใช้เลยเพื่อลดชนกับคำสั่งควบคุม
        if self.last_ltemf is not None and (time.monotonic() >= self.tele_pause_until):
            return self.last_ltemf
        # 2) ลองถามแบบ timeout สั้น
        try:
            if not self.laser:
                return None
            resp = self.laser.try_send_cmd("$LTEMF ?", call_timeout=0.6)
            if resp is None:
                return self.last_ltemf  # busy → คืนค่าล่าสุดที่มี
            m = re.search(r"[-+]?\d+(?:\.\d+)?", resp)
            return float(m.group(0)) if m else self.last_ltemf
        except Exception:
            return self.last_ltemf

    def _temp_monitor_tick(self):
        """ตรวจอุณหภูมิหนึ่งรอบ — เรียกทุก 1 วินาทีจาก SafetyMonitor thread
        - DTEMF > max_dtemf → STANDBY ทันที (Diode อันตราย)
        - LTEMF > max_ltemf → STANDBY ทันที (ตัวเครื่องร้อน)
        - CSV ยังทำงานต่อในทั้งสองกรณี
        """
        if self._cv("temp_ctl_enabled", "temp_ctl_enabled", True):
            hysteresis = 0.3

            lval = self.last_ltemf   # cache จาก telemetry
            dval = self.last_dtemf

            try:
                max_ltemf = float(self._cv("max_temp", "max_temp_var", 32.5))
            except Exception:
                max_ltemf = 32.5
            try:
                max_dtemf = float(self._cv("max_dtemf", "max_dtemf_var", 35.0))
            except Exception:
                max_dtemf = 35.0

            # ---- ตรวจ DTEMF (สำคัญกว่า ทำก่อน) ----
            if dval is not None:
                if dval > max_dtemf and not self._dtemf_alarm_active:
                    self._dtemf_alarm_active = True
                    with self.manual_lock:
                        self.is_firing = False
                    self._on_ui(self._append_status_point, 0)
                    self._send("$STANDBY")
                    self.log(f"⚠ Over-Temp DTEMF: {dval:.2f} °C > {max_dtemf:.2f} °C → STANDBY")
                    self._delayed_close_later(5.0)
                    self._ui_call(self._show_overheat_popup_dual,
                                  "DTEMF", dval, max_dtemf, lval, max_ltemf)
                elif dval <= (max_dtemf - hysteresis) and self._dtemf_alarm_active:
                    self._dtemf_alarm_active = False
                    self.log(f"✅ DTEMF back to normal: {dval:.2f} °C")
                    if not self._temp_alarm_active:
                        self._ui_call(self._hide_overheat_popup)

            # ---- ตรวจ LTEMF ----
            if lval is not None:
                if lval > max_ltemf and not self._temp_alarm_active:
                    self._temp_alarm_active = True
                    with self.manual_lock:
                        self.is_firing = False
                    self._on_ui(self._append_status_point, 0)
                    self._send("$STANDBY")
                    self.log(f"⚠ Over-Temp LTEMF: {lval:.2f} °C > {max_ltemf:.2f} °C → STANDBY")
                    self._delayed_close_later(5.0)
                    self._ui_call(self._show_overheat_popup_dual,
                                  "LTEMF", lval, max_ltemf, dval, max_dtemf)
                elif lval <= (max_ltemf - hysteresis) and self._temp_alarm_active:
                    self._temp_alarm_active = False
                    self.log(f"✅ LTEMF back to normal: {lval:.2f} °C")
                    if not self._dtemf_alarm_active:
                        self._ui_call(self._hide_overheat_popup)
        else:
            # Temp Control ปิด → reset alarm ทั้งคู่
            if self._temp_alarm_active or self._dtemf_alarm_active:
                self._ui_call(self._hide_overheat_popup)
            self._temp_alarm_active = False
            self._dtemf_alarm_active = False

    # ---------- Logs & clock ----------
    def clear_terminal(self): self.log_text.delete("1.0", tk.END)
    def clear_sched_terminal(self): self.sched_log_text.delete("1.0", tk.END)

    def _event_log_json(self, src: str, msg: str, program=None):
        """คิว event ลงไฟล์ JSON Lines รายวัน (schedule_YYYYMMDD.jsonl)
        เรียกจาก log()/_sched_log() ได้ทุก thread — ทำแค่ enqueue (ไม่มี file I/O)
        จึงไม่บล็อก Tk event loop; การเขียนไฟล์จริงอยู่บน _schedlog_writer_loop()
        เงียบเสมอเมื่อ error (กัน recursion กับ log())"""
        # ใช้ __dict__ ตรงๆ — getattr บน tk.Tk ที่ยังไม่ init จะ recurse (เรียกได้จากทุก thread)
        if not self.__dict__.get("schedlog_enabled", True):
            return
        try:
            rec = {"ts": datetime.now(TZ).isoformat(timespec="seconds"),
                   "src": src, "msg": str(msg)}
            if program is not None:
                rec["program"] = program
            # สถานะเลเซอร์ ณ ตอนบันทึก (cache string — อ่านได้ทุก thread;
            # ใช้ __dict__ ตรงๆ เลี่ยง tk.Tk.__getattr__ ตอนยังไม่ได้ตั้งค่า)
            rec["laser"] = self.__dict__.get("_laser_state_cached", "-")
            self._schedlog_q.put_nowait(rec)
        except Exception:
            pass

    def _laser_log(self, msg: str, panel: bool = True):
        """บันทึกเหตุการณ์ฝั่งเลเซอร์ (src="laser") ลง JSONL (+ แสดงใน Logs ถ้า panel)"""
        if panel:
            try:
                stamp = datetime.now(TZ).strftime("%H:%M:%S")
                self.msg_q.put(f"[{stamp}] LASER: {msg}")
            except Exception:
                pass
        self._event_log_json("laser", msg)

    # query ที่ยิงถี่ทุกวินาที — แสดงใน Logs panel ตามเดิม แต่ไม่บันทึกลง JSONL
    _LASER_JSON_SKIP = ("DTEMF", "LTEMF")

    def _skip_laser_json(self, cmd: str) -> bool:
        c = cmd.strip()
        return c.endswith("?") and self._cmd_name_from(c) in self._LASER_JSON_SKIP

    def _log_laser_io(self, cmd: str, resp=None, err=None, panel: bool = True,
                      origin: str = ""):
        """คำสั่ง/คำตอบเลเซอร์: แสดงเป็น >>/<< ใน Logs panel และบันทึกลง JSONL
        (src="laser") ทุกคำสั่ง ยกเว้น query $DTEMF ? / $LTEMF ?"""
        c = cmd.strip()
        if panel:
            try:
                if err is not None:
                    self.msg_q.put(f">> {c}\n!! {err}")
                else:
                    self.msg_q.put(f">> {c}\n<< {resp}")
            except Exception:
                pass
        if self._skip_laser_json(c):
            return
        if err is not None:
            msg = f">> {c} | !! {err}"
        else:
            msg = f">> {c} | << {resp if resp else '(no reply)'}"
        if origin:
            msg = f"[{origin}] {msg}"
        self._event_log_json("laser", msg)

    def _set_laser_state(self, state: str):
        """อัปเดต cache สถานะเลเซอร์ + บันทึกเมื่อสถานะเปลี่ยน"""
        state = (state or "-").strip() or "-"
        old = self.__dict__.get("_laser_state_cached", "-")
        if state == old:
            return
        self._laser_state_cached = state
        self._laser_log(f"Laser state: {old} -> {state}")

    def _schedlog_write_record(self, rec: dict):
        """เขียน record เดียวลงไฟล์ JSONL (บล็อก I/O — ต้องเรียกบน writer thread เท่านั้น)"""
        try:
            d = self._datalog_dir()
            os.makedirs(d, exist_ok=True)
            path = os.path.join(d, f"schedule_{datetime.now(TZ).strftime('%Y%m%d')}.jsonl")
            line = json.dumps(rec, ensure_ascii=False)
            with self._schedlog_lock:
                with open(path, "a", encoding="utf-8") as f:
                    f.write(line + "\n")
        except Exception:
            pass

    def _schedlog_writer_loop(self):
        """background thread: ดึง record จากคิวแล้วเขียนไฟล์ทีละรายการ
        สั่งหยุดด้วยการ put(None) (sentinel) ใน on_close — จะ flush คิวที่ค้างให้หมดก่อน"""
        q = self._schedlog_q
        while True:
            try:
                rec = q.get()
            except Exception:
                continue
            if rec is None:          # sentinel = ปิดโปรแกรม
                break
            self._schedlog_write_record(rec)

    def log(self, msg: str):
        stamp = datetime.now(TZ).strftime("%H:%M:%S")
        self.msg_q.put(f"[{stamp}] {msg}")
        self._event_log_json("app", msg)

    def _sched_log(self, idx, msg: str):
        stamp = datetime.now(TZ).strftime("%H:%M:%S")
        label = f"SCHED#{idx+1}" if idx is not None else "SCHED"
        self.msg_q.put(f"[{label}] [{stamp}] {msg}")
        self._event_log_json("sched", msg,
                             program=(idx + 1 if idx is not None else None))

    def _drain_logs(self):
        try:
            while True:
                msg = self.msg_q.get_nowait()
                if msg.startswith("[SCHED#"):
                    self.sched_log_text.insert(tk.END, msg + "\n"); self.sched_log_text.see(tk.END)
                else:
                    self.log_text.insert(tk.END, msg + "\n"); self.log_text.see(tk.END)
        except queue.Empty:
            pass
        self.after(200, self._drain_logs)

    def _update_clock_and_plot(self):
        # อัปเดตเส้นกราฟ
        self.line_status.set_data(self.line_x, self.line_y)
        if self.line_x:
            self.ax1.set_xlim(self.line_x[0], self.line_x[-1] + timedelta(seconds=5))
        self.line_dtemf.set_data(self.tele_x, self.tele_d)
        self.line_ltemf.set_data(self.tele_x, self.tele_l)
        if self.tele_x:
            self.ax2.set_xlim(self.tele_x[0], self.tele_x[-1] + timedelta(seconds=5))
            vals = [v for v in (self.tele_d + self.tele_l) if v == v]
            if vals:
                ymin, ymax = min(vals), max(vals)
                if ymin == ymax: ymin -= 1; ymax += 1
                pad = (ymax - ymin) * 0.1
                self.ax2.set_ylim(ymin - pad, ymax + pad)
        self.canvas.draw_idle()

        # จุดสถานะ (อัพเดตทุกวินาที)
        with self.manual_lock:
            y = 1 if self.is_firing else 0
        self._append_status_point(y)

        # ⏰ อัปเดตข้อความเวลา
        now = datetime.now(TZ)
        utc_off = now.utcoffset().total_seconds()/3600 if now.utcoffset() else 7
        if hasattr(self, "clock_var"):
            self.clock_var.set(f"Time: {now.strftime('%Y-%m-%d %H:%M:%S')} (UTC{utc_off:+.0f})")

        self.after(1000, self._update_clock_and_plot)

    # ---------- Program logic ----------
    def _parse_hhmm_into(self, base_date: date, hhmm: str) -> datetime:
        hh, mm = [int(x) for x in hhmm.strip().split(":")]
        return datetime(base_date.year, base_date.month, base_date.day, hh, mm, tzinfo=TZ)

    def preview_cycles(self, idx: int):
        if idx < 0 or idx >= len(self.programs): return
        v = self.programs[idx]
        try:
            if v["mode"].get().lower() == "24h":
                ok, msg = self._recompute_h24(v)
                if not ok:
                    messagebox.showerror("Invalid 24H", msg)
                    return
                start_dt = self._parse_hhmm_into(date.today(), "00:00")
                end_dt = start_dt + timedelta(days=1)
            else:
                start_dt = self._parse_hhmm_into(date.today(), v["start"].get())
                end_dt = self._parse_hhmm_into(date.today(), v["end"].get())
                if end_dt <= start_dt: end_dt += timedelta(days=1)
            fire_td = timedelta(milliseconds=self._minutes_text_to_ms(v["fire_ms"].get()))
            rest_td = timedelta(milliseconds=self._minutes_text_to_ms(v["rest_ms"].get()))
            n = FireRestScheduler.count_fire_cycles(start_dt, end_dt, fire_td, rest_td)
            v["cycle_label"].config(text=f"LOOP = {n} cycles")
            self._sched_log(idx, f"Preview cycles: {start_dt} → {end_dt}, fire={fire_td}, rest={rest_td} → {n} cycles")
        except Exception as e:
            messagebox.showerror("Invalid inputs", str(e))

    def preview_fire_times(self, idx: int):
        # """Show fire times for the current start/end window (example for 1 day)."""
        """ see: FireRestScheduler.compute_fire_times """
        if idx < 0 or idx >= len(self.programs):
            return
        v = self.programs[idx]
        try:
            if v["mode"].get().lower() == "24h":
                ok, msg = self._recompute_h24(v)
                if not ok:
                    messagebox.showerror("Invalid 24H", msg)
                    return
                start_dt = self._parse_hhmm_into(date.today(), "00:00")
                end_dt = start_dt + timedelta(days=1)
            else:
                start_dt = self._parse_hhmm_into(date.today(), v["start"].get())
                end_dt = self._parse_hhmm_into(date.today(), v["end"].get())
                if end_dt <= start_dt:
                    end_dt += timedelta(days=1)

            fire_td = timedelta(milliseconds=self._minutes_text_to_ms(v["fire_ms"].get()))
            rest_td = timedelta(milliseconds=self._minutes_text_to_ms(v["rest_ms"].get()))

            if fire_td.total_seconds() <= 0:
                raise ValueError("Fire duration must be greater than 0 minutes.")
            if rest_td.total_seconds() < 0:
                raise ValueError("Rest duration must not be negative.")

            times = []
            cur = start_dt
            max_events = 500   # safety limit to prevent huge lists
            while cur < end_dt and len(times) < max_events:
                times.append(cur)
                cur += fire_td + rest_td

            if not times:
                messagebox.showinfo(
                    "Preview fire times",
                    "No fire times found in the selected window.\nPlease check start/end times and fire/rest values.",
                )
                return

            # lines = [f"{i+1:02d}) {t.strftime('%H:%M')}" for i, t in enumerate(times)]
            lines = [
                f"{i+1:02d}) {t.strftime('%H:%M:%S')}.{int(t.microsecond/1000):03d}"
                for i, t in enumerate(times)
            ]

            msg = "Fire times for the current window (based on start/end):\n\n" + "\n".join(lines)

            # If there are too many entries, show only the first 100.
            if len(lines) > 100:
                msg += f"\n\n... total {len(lines)} entries (showing only the first 100)"

            messagebox.showinfo("Preview fire times", msg)
        except Exception as e:
            messagebox.showerror("Invalid inputs", str(e))

    def _update_prog_ui(self, idx: int, done: int, total: int, state: str):
        if idx < 0 or idx >= len(self.programs): return
        v = self.programs[idx]
        v["progbar"].configure(maximum=max(1, total), value=done)
        v["count_lbl"].config(text=f"{done} / {total} times" if total > 0 else "")
        v["status_lbl"].config(text=state)

    def _parse_minutes_text(self, text: str) -> float:
        s = (text or "").strip().replace(",", ".")
        if not s:
            raise ValueError("Duration is required.")
        if "." in s:
            left, right = s.split(".", 1)
            if right.isdigit() and len(right) in (1, 2):
                minutes = int(left) if left else 0
                seconds = int(right) * 10 if len(right) == 1 else int(right)
                if seconds >= 60:
                    raise ValueError("Seconds must be between 00 and 59.")
                return minutes + (seconds / 60.0)
        return float(s)

    def _minutes_text_to_ms(self, text: str) -> int:
        return int(round(self._parse_minutes_text(text) * 60000))

    def _ms_to_minutes_text(self, ms: int) -> str:
        total_sec = int(round(ms / 1000.0))
        minutes = total_sec // 60
        seconds = total_sec % 60
        if seconds == 0:
            return f"{minutes}"
        return f"{minutes}.{seconds:02d}"

    def _next_fire_time(self, now_dt: datetime, start_dt: datetime, end_dt: datetime, fire_ms: int, rest_ms: int):
        if now_dt <= start_dt:
            return start_dt
        fire_td = timedelta(milliseconds=fire_ms)
        cycle = timedelta(milliseconds=fire_ms + rest_ms)
        if cycle.total_seconds() <= 0:
            return None
        elapsed = now_dt - start_dt
        cycles = int(elapsed // cycle)
        elapsed_in_cycle = elapsed - cycle * cycles
        if elapsed_in_cycle < fire_td:
            # ยังอยู่ในช่วง FIRE ของรอบปัจจุบัน → เริ่มยิงรอบนี้ต่อได้เลย
            candidate = start_dt + cycle * cycles
        else:
            # อยู่ในช่วง REST → รอรอบถัดไป
            candidate = start_dt + cycle * (cycles + 1)
        if candidate >= end_dt:
            return None
        return candidate

    def _align_fire_start_for_roof(self, s_dt, e_dt, fire_ms, rest_ms, now_dt):
        """กันเคส 'เริ่มกลางรอบ fire' แล้วเปิดหลังคาไม่ทัน → เลื่อนไปยิงรอบถัดไป

        อาการเดิม: ถ้ากด Start ขณะอยู่ในช่วง fire ของรอบปัจจุบัน (เช่น ตั้ง 00:25–23:45
        ยิง 5 พัก 25 แล้วกดเริ่ม 12:56 ซึ่งตกในสล็อต 12:55–13:00) ระบบจะพยายามยิงทันที
        แต่ prefire ถูกข้าม (เวลายิงผ่านไปแล้ว) หลังคาจึงยังปิด → guard บล็อก + เด้ง 'Roof Closed'

        เลื่อน s_dt ไปรอบยิงถัดไปจนกว่าจะเหลือเวลาพอให้ prefire เปิดหลังคาก่อนยิง
        คืนค่า s_dt ใหม่ (อาจเท่าเดิม) หรือ None ถ้าไม่เหลือรอบที่ทันในหน้าต่างนี้

        ใช้เฉพาะเมื่อ auto-roof เปิด + safety เปิด + หลังคายังไม่ ON
        (ถ้าหลังคาเปิดอยู่แล้ว/ไม่ต้องพึ่งหลังคา → ยิงรอบปัจจุบันได้เลย)
        """
        try:
            if s_dt is None:
                return None
            if not self._roof_auto_on():
                return s_dt
            if not self._is_safety_fire_enabled():
                return s_dt
            if self._get_roof_status_cached() == "ON":
                return s_dt
            # ต้องการเวลา >= roof_preopen_sec เพื่อให้ prefire ถูกตั้ง (ไม่ถูกข้าม)
            # + buffer เล็กน้อยให้หลังคาเคลื่อน/cache อัปเดตทัน
            req = float(getattr(self, "roof_preopen_sec", 15)) + 2.0
            cycle = timedelta(milliseconds=(fire_ms + rest_ms))
            if cycle.total_seconds() <= 0:
                return s_dt
            guard = 0
            while (s_dt - now_dt).total_seconds() < req:
                s_dt = s_dt + cycle
                if s_dt >= e_dt:
                    return None
                guard += 1
                if guard > 100000:
                    return None
            return s_dt
        except Exception:
            return s_dt

    def clear_dtemf_cache(self):
        self.last_dtemf = None
        try:
            self._on_ui(self.lbl_dtemf.config, text="-")
        except Exception:
            pass

    def _reset_monday_warmup_state(self, idx: int):
        self._monday_warmup_sent[idx] = False
        self._monday_ready[idx] = False
        self._monday_last_poll[idx] = 0.0

    def _maybe_run_monday_warmup(self, idx: int, mode_now: str, start_dt: datetime):
        if mode_now not in ("weekdays", "weekday"):
            return
        if not bool(self._cv("monday_warmup_enabled", "monday_warmup_enabled_var", False)):
            return
        if start_dt.weekday() != 0:
            return

        lead_min = max(0, int(self._cv("monday_warmup_lead_min", "monday_warmup_lead_min_var", 30)))
        threshold = float(self._cv("monday_warmup_threshold", "monday_warmup_threshold_var", 26.9))
        warmup_dt = start_dt - timedelta(minutes=lead_min)
        now_dt = datetime.now(TZ)

        if now_dt < warmup_dt:
            return

        if not self._monday_warmup_sent.get(idx, False):
            self.clear_dtemf_cache()
            self.tele_pause_until = time.monotonic() + 1.5
            try:
                self._send("$STANDBY")
                self._sched_log(idx, f"Monday warmup: send STANDBY at {now_dt.strftime('%Y-%m-%d %H:%M:%S')}")
            except Exception as e:
                self._sched_log(idx, f"Monday warmup: STANDBY failed: {e}")
            self._monday_warmup_sent[idx] = True

        last_poll = float(self._monday_last_poll.get(idx, 0.0))
        if (time.monotonic() - last_poll) < 5.0:
            return

        self._monday_last_poll[idx] = time.monotonic()
        d = self._query_float_quiet("$DTEMF ?", timeout_s=0.35)
        if d is None:
            return

        self.last_dtemf = d
        try:
            self.after(0, lambda v=d: self.lbl_dtemf.config(text=f"{v}"))
        except Exception:
            pass

        if d >= threshold:
            if not self._monday_ready.get(idx, False):
                self._sched_log(idx, f"Monday warmup READY: DTEMF={d:.2f} >= {threshold:.2f}")
            self._monday_ready[idx] = True
        else:
            self._sched_log(idx, f"Monday warmup WARMING: DTEMF={d:.2f} < {threshold:.2f}")

    def _finalize_friday_weekday_window(self, idx: int, mode_now: str, start_dt: datetime):
        if mode_now not in ("weekdays", "weekday"):
            return
        if not bool(self._cv("monday_warmup_enabled", "monday_warmup_enabled_var", False)):
            return
        if start_dt.weekday() != 4:
            return

        self.tele_pause_until = time.monotonic() + 1.5
        try:
            self._send("$STOP")
            self._sched_log(idx, "Friday final cycle done -> STOP")
        except Exception as e:
            self._sched_log(idx, f"Friday final cycle STOP failed: {e}")

        self.clear_dtemf_cache()
        self._reset_monday_warmup_state(idx)
        self._sched_log(idx, "Friday final cycle done -> DTEMF cache cleared")

    def compute_next_occurrence(self, idx: int, now_dt: datetime):
        if idx < 0 or idx >= len(self.programs):
            return None, None
        return self._next_occurrence_for(self.programs[idx], now_dt)

    @staticmethod
    def _program_snapshot(v: dict) -> dict:
        """plain copy of a program's schedule fields, taken on the main thread at Start;
        the runner thread reads this instead of Tk vars (fields are locked while running)"""
        def g(k, default=""):
            try:
                return v[k].get()
            except Exception:
                return default
        return {
            "mode": _Frozen(str(g("mode", "everyday"))),
            "start": _Frozen(str(g("start", "00:00"))),
            "end": _Frozen(str(g("end", "00:00"))),
            "once_date": _Frozen(str(g("once_date", ""))),
            "sel_dates": set(v.get("sel_dates") or []),
        }

    def _next_occurrence_for(self, v: dict, now_dt: datetime):
        """v = program dict (Tk vars) or a _program_snapshot (works the same)"""
        mode = v["mode"].get().lower()
        start_hhmm = v["start"].get().strip()
        end_hhmm = v["end"].get().strip()

        def mk_se(d: date):
            s = self._parse_hhmm_into(d, start_hhmm)
            e = self._parse_hhmm_into(d, end_hhmm)
            if e <= s:  # รองรับช่วงข้ามเที่ยงคืน เช่น 23:00 → 01:00
                e += timedelta(days=1)
            return s, e

        if mode == "24h":
            # ยิงต่อเนื่องทั้งวันทุกวัน — หน้าต่าง = เที่ยงคืนวันนี้ → เที่ยงคืนวันถัดไป
            # (วันต่อวันต่อเนื่องกันพอดี เพราะรอบหารเต็ม 1440 min)
            today = now_dt.date()
            s = self._parse_hhmm_into(today, "00:00")
            e = s + timedelta(days=1)
            return s, e

        if mode == "everyday":
            today = now_dt.date()

            # ตรวจหน้าต่างที่ "เริ่มเมื่อวาน" ก่อน — กรณีข้ามเที่ยงคืนแล้วยังอยู่ในช่วง
            # (เช่น เริ่ม 23:55 ของเมื่อวาน จบ 12:40 ของวันนี้) → ต้อง Active ทันที
            s_prev, e_prev = mk_se(today - timedelta(days=1))
            if s_prev <= now_dt < e_prev:
                return s_prev, e_prev

            s, e = mk_se(today)
            if now_dt < s:
                # ยังไม่ถึงเวลาเริ่มของวันนี้ → รอวันนี้
                return s, e
            elif s <= now_dt < e:
                # Inside today's window -> return window start, caller will align to next fire time
                return s, e
            else:
                # เลยช่วงของวันนี้แล้ว → ไปวันถัดไป
                return mk_se(today + timedelta(days=1))

        elif mode == "once":
            try:
                d = date.fromisoformat(v["once_date"].get())
            except Exception:
                return None, None
            s, e = mk_se(d)

            if now_dt < s:
                return s, e
            if s <= now_dt < e:
                return s, e
            return None, None

        elif mode in ("weekdays", "weekday"):
            # หน้าต่างใช้ได้ถ้า "วันเริ่ม" หรือ "วันจบ" เป็นวันทำงาน (จ.–ศ.)
            # เช่น อาทิตย์ 23:55 → จันทร์ 12:35 ใช้ได้ (จบวันจันทร์)
            def _win_valid(dd: date) -> bool:
                ws, we = mk_se(dd)
                return (dd.weekday() < 5) or (we.date().weekday() < 5)

            today = now_dt.date()

            # 1) หน้าต่างที่เริ่มเมื่อวาน ข้ามเที่ยงคืนมา และยังไม่จบ
            prev = today - timedelta(days=1)
            if _win_valid(prev):
                s_prev, e_prev = mk_se(prev)
                if s_prev <= now_dt < e_prev:
                    return s_prev, e_prev

            # 2) หน้าต่างของวันนี้ (ถ้าใช้ได้)
            if _win_valid(today):
                s, e = mk_se(today)
                if now_dt < s:
                    return s, e
                if s <= now_dt < e:
                    return s, e

            # 3) หาวันเริ่มถัดไปที่ใช้ได้ (เริ่มหลังเวลาปัจจุบัน)
            d = today
            for _ in range(14):
                d += timedelta(days=1)
                if _win_valid(d):
                    s, e = mk_se(d)
                    if s > now_dt:
                        return s, e
            return None, None


        else:  # selectday
            if not v["sel_dates"]:
                return None, None

            # หน้าต่างข้ามเที่ยงคืนที่เริ่มจาก "วันที่เลือกเมื่อวาน" และยังไม่จบ
            today = now_dt.date()
            prev = today - timedelta(days=1)
            if prev in v["sel_dates"]:
                s_prev, e_prev = mk_se(prev)
                if s_prev <= now_dt < e_prev:
                    return s_prev, e_prev

            # ถ้าวันนี้ถูกเลือก และตอนนี้อยู่ในหน้าต่างเวลา → เริ่มต่อได้ทันที
            if today in v["sel_dates"]:
                s, e = mk_se(today)
                if s <= now_dt < e:
                    return s, e

            for d in sorted(v["sel_dates"]):
                s, e = mk_se(d)
                if s > now_dt:
                    return s, e
            return None, None

    def _set_program_editable(self, v: dict, editable: bool):
        state = "normal" if editable else "disabled"

        # widget หลัก
        for key in ("start_entry", "end_entry", "fire_entry", "rest_entry",
                    "mode_cb", "name_entry", "times_entry"):
            w = v.get(key)
            if w:
                try:
                    w.config(state=state)
                except Exception:
                    pass

        # โหมด 24h: Start/End/Rest ไม่ใช้ → ปิดไว้เสมอแม้ตอนปลดล็อกแก้ไข
        if editable and v.get("mode") and v["mode"].get().lower() == "24h":
            for key in ("start_entry", "end_entry", "rest_entry"):
                w = v.get(key)
                if w:
                    try:
                        w.config(state="disabled")
                    except Exception:
                        pass

        # ปุ่ม/องค์ประกอบใน date_area (Once/Selectday)
        try:
            for child in v["date_area"].winfo_children():
                for w in child.winfo_children():
                    try:
                        w.config(state=state)
                    except Exception:
                        pass
        except Exception:
            pass

        v["edit_mode"].set(editable)

    def edit_program(self, idx: int):
        if idx < 0 or idx >= len(self.programs):
            return
        v = self.programs[idx]

        # ถ้ากำลังรันอยู่ ต้อง Stop ก่อน
        if v.get("runner") and v["runner"].is_alive():
            messagebox.showwarning("Program running", "Please stop the program before editing.")
            return

        self._set_program_editable(v, True)
        self._sched_log(idx, "Program unlocked (Edit)")

    def start_program(self, idx: int):
        if idx < 0 or idx >= len(self.programs):
            return
        v = self.programs[idx]

        # ผู้ใช้สั่ง Start เอง → เอา idx ออกจากรายการรอ auto-restart (ถือว่าจัดการเองแล้ว)
        if not getattr(self, "_in_auto_restart", False):
            try:
                if idx in self._rain_stopped_programs:
                    self._rain_stopped_programs.remove(idx)
            except Exception:
                pass

        if not self.laser:
            self._alert("Laser Not Connected",
                        "Laser is not connected.\nPlease click Connect before starting the program.")
            try:
                self._sched_log(idx, "Start blocked: Laser not connected")
            except Exception:
                pass
            return

        # ตรวจฝนก่อน: ถ้ามีฝนอยู่จะยังไม่ start
        if self.is_raining_now():
            self._alert("Rain Detected",
                        "Cannot start the scheduled program while it is raining.\n"
                        "Please wait until rain stops before starting.")
            self._sched_log(idx, "⛔ Start blocked: Rain sensor active")
            return

        if not v["enabled"].get():
            self._sched_log(idx, "Program is disabled (Enable=OFF)")
            return

        # เคลียร์ของเก่า
        self.stop_program(idx)

        # โหมด 24h: คำนวณ Rest จาก Times/day + Fire ก่อน (เขียนลง rest_ms)
        if v["mode"].get().lower() == "24h":
            ok, msg = self._recompute_h24(v)
            if not ok:
                self._alert("Invalid 24H", msg, kind="error")
                self._sched_log(idx, f"Start blocked (24H): {msg}")
                return

        try:
            fire_ms = self._minutes_text_to_ms(v["fire_ms"].get())
            rest_ms = self._minutes_text_to_ms(v["rest_ms"].get())
        except Exception as e:
            self._alert("Invalid inputs", str(e), kind="error")
            self._sched_log(idx, f"Start blocked: invalid Fire/Rest value: {e}")
            return

        if fire_ms <= 0:
            self._alert("Invalid inputs", "Fire duration must be greater than 0 minutes.", kind="error")
            self._sched_log(idx, "Start blocked: Fire duration <= 0")
            return
        if rest_ms < 0:
            self._alert("Invalid inputs", "Rest duration must not be negative.", kind="error")
            self._sched_log(idx, "Start blocked: Rest duration < 0")
            return

        self._set_program_editable(v, False)
        self._sched_log(idx, "Program locked (Start)")
        self._reset_monday_warmup_state(idx)

        # ใช้ event ที่เก็บใน dict (จะได้สั่งหยุดจาก stop_program ได้)
        v["manager_stop"] = threading.Event()

        # snapshot of the schedule (runner thread must not read Tk vars)
        snap = self._program_snapshot(v)
        snap_mode = snap["mode"].get().lower()

        def runner():
            self._sched_log(idx, "MANAGER START")
            while not v["manager_stop"].is_set():
                if idx < 0 or idx >= len(self.programs):
                    self._sched_log(idx, "Program was removed (manager exit)")
                    break

                now_dt = datetime.now(TZ)

                s_dt, e_dt = self._next_occurrence_for(snap, now_dt)

                if not s_dt:
                    self._sched_log(idx, "No next occurrence (program finished by its rules)")
                    break

                # If already inside the window, align to the next fire time instead of starting immediately
                if s_dt <= now_dt < e_dt:
                    aligned = self._next_fire_time(now_dt, s_dt, e_dt, fire_ms, rest_ms)
                    if aligned is None:
                        mode_now0 = snap_mode
                        if mode_now0 == "once":
                            # Once → ไม่มีรอบยิงเหลือ จบโปรแกรม
                            self._sched_log(idx, "No remaining fire time in the current window")
                            break
                        # โหมดวนรอบ → ข้ามช่วงท้ายที่ไม่มีรอบยิง ไปหน้าต่างถัดไป
                        self._sched_log(idx, "No fire cycles left in this window → skipping to the next window")
                        s_dt, e_dt = self._next_occurrence_for(snap, e_dt)
                        if not s_dt:
                            break
                        now_dt = datetime.now(TZ)
                        if s_dt <= now_dt < e_dt:
                            a2 = self._next_fire_time(now_dt, s_dt, e_dt, fire_ms, rest_ms)
                            if a2 is not None:
                                s_dt = a2
                    else:
                        s_dt = aligned

                # ❗ ถ้าเริ่มกลางรอบ fire จนเปิดหลังคาไม่ทัน → เลื่อนไปรอบยิงถัดไป
                # (กันอาการ "Roof Closed" ตอนกด Start กลางสล็อตยิง)
                if s_dt is not None:
                    s_adj = self._align_fire_start_for_roof(
                        s_dt, e_dt, fire_ms, rest_ms, datetime.now(TZ))
                    if s_adj is None:
                        self._sched_log(
                            idx, "Started mid-window: no cycle leaves time to pre-open the roof in this window → next window")
                        s_dt, e_dt = self._next_occurrence_for(snap, e_dt)
                        if not s_dt:
                            self._sched_log(idx, "No next occurrence (program finished)")
                            break
                    elif s_adj != s_dt:
                        self._sched_log(
                            idx,
                            f"Started mid fire-slot: shifting to the next fire cycle "
                            f"{s_adj.strftime('%H:%M:%S')} so the roof can pre-open in time")
                        s_dt = s_adj

                try:
                    self._schedule_prefire_api(idx, s_dt)
                except Exception as e:
                    self._sched_log(idx, f"Failed to schedule auto-open: {e}")


                total = FireRestScheduler.count_fire_cycles(
                    s_dt, e_dt,
                    timedelta(milliseconds=fire_ms),
                    timedelta(milliseconds=rest_ms)
                )


                done = 0
                self._ui_update_prog(idx, 0, 0, f"Waiting {s_dt.strftime('%Y-%m-%d %H:%M:%S')} (Active={self.active_program_idx})")


                LEAD = 20  # วินาที กันเริ่ม telemetry ใกล้เวลาเริ่มจริง
                while True:
                    if v["manager_stop"].is_set():
                        break

                    now2 = datetime.now(TZ)
                    try:
                        self._maybe_run_monday_warmup(idx, snap_mode, s_dt)
                    except Exception as e:
                        self._sched_log(idx, f"Monday warmup logic error: {e}")

                    if now2 >= (s_dt - timedelta(seconds=LEAD)):
                        break

                    time.sleep(0.2)

                if v["manager_stop"].is_set():
                    break

                # ===== ถึงเวลาเริ่มแล้ว ค่อย claim active program =====
                with self.active_program_lock:
                    if self.active_program_idx is None:
                        self.active_program_idx = idx
                    elif self.active_program_idx != idx:
                        self._sched_log(idx, f"Blocked: active program = P{self.active_program_idx+1}")
                        self._ui_update_prog(idx, 0, 0, f"Blocked (Active=P{self.active_program_idx+1})")

                        time.sleep(1.0)
                        continue

                # ===== เริ่ม CSV/telemetry ของโปรแกรมนี้ (หลัง claim active เท่านั้น) =====
                stamp = s_dt.strftime('%Y%m%d_%H%M%S')
                csvname = os.path.join(getattr(self, "log_dir", LOG_DIR), f"telemetry_sched_P{idx+1}_{stamp}.csv")
                self._on_ui(self.record_var.set, True)
                self._start_telemetry(path=csvname)
                self.tele_owner_idx = idx
                self._sched_log(idx, f"CSV START → {csvname}")

                # one-shot ของช่วงนี้
                local_stop = threading.Event()
                v["oneshot_stop"] = local_stop


                def on_fire():
                    nonlocal done

                    # หน่วงป้อง telemetry overlap
                    self.tele_pause_until = time.monotonic() + 1.5

                    # --- SAFETY INTERLOCK: Roof ต้อง ON เท่านั้น ---
                    if not self._guard_fire_by_roof():
                        # บล็อกการยิง: ต้องทำให้สถานะกลับไปเป็นไม่ยิงด้วย
                        with self.manual_lock:
                            self.is_firing = False

                        # อัปเดต UI/กราฟสถานะผ่าน main thread
                        try:
                            self.after(0, lambda: self._append_status_point(0))
                            self.after(0, lambda: self._update_prog_ui(idx, done, total, f"Blocked (Roof Closed) ({done}/{total})"))
                        except Exception:
                            pass

                        # ไม่เพิ่ม done และไม่ยิง
                        return

                    # --- ผ่าน interlock แล้ว ค่อยยิง ---
                    with self.manual_lock:
                        self.is_firing = True

                    done += 1
                    # (UI update ควรผ่าน after เพื่อชัวร์ว่าอยู่ main thread)
                    try:
                        self.after(0, lambda: self._update_prog_ui(idx, done, total, f"Firing ({done}/{total})"))
                        self.after(0, lambda: self._append_status_point(1))
                    except Exception:
                        pass

                    # self._send("$FIRE")
                    self._safe_fire()


                def on_rest(is_last: bool = False):
                    # หน่วงป้อง telemetry overlap
                    self.tele_pause_until = time.monotonic() + 1.5

                    with self.manual_lock:
                        self.is_firing = False

                    # ---------- UI ----------
                    status_txt = f"Resting ({done}/{total})"
                    if is_last:
                        status_txt = f"Resting FINAL ({done}/{total})"
                    else:
                        # บอกเวลายิงรอบถัดไป (คำนวณจากเวลาจริง → แม่นแม้มีรอบถูกบล็อก)
                        try:
                            nf = self._next_fire_time(datetime.now(TZ), s_dt, e_dt,
                                                      fire_ms, rest_ms)
                            if nf is not None:
                                status_txt = (f"Resting ({done}/{total}) — "
                                              f"next fire {nf.strftime('%H:%M:%S')}")
                        except Exception:
                            pass

                    # self._update_prog_ui(idx, done, total, status_txt)
                    # self._append_status_point(0)
                    def _ui_rest():
                        self._update_prog_ui(idx, done, total, status_txt)
                        self._append_status_point(0)

                    try:
                        self.after(0, _ui_rest)   # หรือ self._ui_call(_ui_rest) ถ้าคุณมี _ui_call ที่ใช้ self.after แล้ว
                    except Exception:
                        pass


                    # ---------- ส่งคำสั่งเลเซอร์พัก ----------
                    self._send("$STANDBY")

                    # ---------- postrest เหมือนเดิม (delay +3s เปิด/ปิดตามระบบคุณ) ----------
                    # ❗ คุณต้องการให้ final rest ก็มี postrest เช่นกัน
                    self._schedule_postrest_api(idx)

                    # ---------- ถ้าเป็น REST ครั้งสุดท้าย ----------
                    if is_last:
                        self._sched_log(idx, "FINAL REST → roof close scheduled")
                        try:
                            # ปรับตามฟังก์ชันปิดหลังคาที่คุณใช้จริง
                            self._schedule_roof_close_if_open("final rest", idx)
                        except Exception as e:
                            self._sched_log(idx, f"roof close error: {e}")
                        return   # ❗ ห้ามตั้ง prefire ต่อ

                    # ---------- Rest ปกติ → ตั้ง prefire รอบถัดไป ----------
                    # ❗ ใช้เวลายิงตามตาราง (grid) ไม่ใช่ now + rest:
                    #    ถ้า on_rest ถูกเรียกช้า (เช่น เครื่องตื่นจาก sleep / event loop ค้าง)
                    #    now + rest จะเลยเวลายิงจริง → prefire เปิดหลังคาไม่ทัน → ยิงถูกบล็อก
                    try:
                        next_fire_start = self._next_fire_time(
                            datetime.now(TZ), s_dt, e_dt, fire_ms, rest_ms)
                        if next_fire_start is not None and next_fire_start < e_dt:
                            self._schedule_prefire_api(idx, next_fire_start)
                    except Exception as e:
                        self._sched_log(idx, f"Failed to schedule next auto-open: {e}")


                fr = FireRestScheduler(
                    start_time=s_dt,
                    end_time=e_dt,
                    fire_ms=fire_ms,
                    rest_ms=rest_ms,
                    on_fire=on_fire,
                    on_rest=on_rest,                 # ← ไม่ใช้ lambda แบบเดิมแล้ว
                    on_tick=lambda _now: None,
                    stop_event=local_stop,
                )

                v["active_thread"] = fr
                fr.start()
                fr.join()

                try:
                    self._finalize_friday_weekday_window(idx, snap_mode, s_dt)
                except Exception as e:
                    self._sched_log(idx, f"Friday finalize logic error: {e}")

                self._cancel_api_timers_for(idx)    # << ใส่บรรทัดนี้


                # ปิด CSV ถ้ายังเป็นของโปรแกรมนี้
                if self.tele_owner_idx == idx:
                    self._stop_telemetry()
                    self._on_ui(self.record_var.set, False)
                    self._sched_log(idx, "CSV STOP (end of schedule)")

                v["active_thread"] = None
                v["oneshot_stop"] = None

                with self.active_program_lock:
                    if self.active_program_idx == idx:
                        self.active_program_idx = None

                # ตรวจโหมดโปรแกรมปัจจุบัน
                mode_now = snap_mode

                # เตรียมตัวแปรสำหรับดูว่ามีรอบถัดไปไหม
                next_s = None

                # ถ้าเป็นโหมดที่มีรอบหลายวัน และยังไม่ถูกสั่งหยุด → คำนวณรอบถัดไป
                # (24h ต้องอยู่ในลิสต์นี้ด้วย ไม่งั้นจะหยุดหลังจบวันแรก)
                if not v["manager_stop"].is_set() and mode_now in ("everyday", "weekdays", "selectday", "24h"):
                    try:
                        next_s, _ = self._next_occurrence_for(snap, datetime.now(TZ))
                    except Exception as e:
                        self._sched_log(idx, f"Failed to compute next occurrence: {e}")
                        next_s = None

                    if next_s:
                        # ข้อความหน้า UI ให้ต่างกันเล็กน้อย
                        if mode_now == "everyday":
                            state_txt = f"Done (next run {next_s.strftime('%Y-%m-%d %H:%M')})"
                        elif mode_now == "24h":
                            state_txt = "Running 24h (continuous)"
                        else:  # weekdays / select day
                            state_txt = f"Done (next run {next_s.strftime('%Y-%m-%d %H:%M')})"
                    else:
                        state_txt = "Done"
                else:
                    # โหมด Once หรือถูกสั่งหยุด → จบแค่รอบนี้
                    state_txt = "Done"

                self._ui_update_prog(idx, done, total, state_txt)


                # เงื่อนไขออกจาก manager loop:
                # 1) มีการสั่งหยุด (Stop Program / Stop All)
                # 2) ไม่มีรอบถัดไปแล้ว (next_s เป็น None)  → เช่น Select Day ครบทุกวันที่เลือกแล้ว / Once ทำครบแล้ว
                if v["manager_stop"].is_set() or next_s is None:
                    break


            self._sched_log(idx, "MANAGER STOP")

        v["runner"] = threading.Thread(target=runner, daemon=True)
        v["runner"].start()

    def stop_program(self, idx: int):
        """หยุดโปรแกรม — เรียกได้ทั้งจาก UI และจาก worker (เช่น RainPoller); serialize ด้วย lock"""
        with self._ctl_lock():
            return self._stop_program_impl(idx)

    def _stop_program_impl(self, idx: int):
        if idx < 0 or idx >= len(self.programs):
            return
        v = self.programs[idx]

        # ❗ ลำดับสำคัญ: ต้องสั่งหยุดเธรดก่อน แล้วค่อยยกเลิก timer
        # ถ้ายกเลิก timer ก่อน on_rest ที่กำลังทำงานอยู่จะตั้ง timer ใหม่หลังการยกเลิก
        # ทำให้เกิด orphan timer ที่ไปเปิด/ปิดหลังคาเองหลังโปรแกรมหยุดไปแล้ว
        # 1) หยุดเธรดผู้จัดการ
        if v.get("manager_stop") is not None:
            v["manager_stop"].set()

        # 2) หยุด one-shot รอบที่กำลังทำงาน (ถ้ามี)
        if v.get("oneshot_stop") is not None:
            try:
                v["oneshot_stop"].set()
            except Exception:
                pass

        # 3) รอให้ callback ที่ค้างอยู่ (on_fire/on_rest) จบก่อน แล้วค่อยยกเลิก timer
        th = v.get("active_thread")
        if th and getattr(th, "is_alive", lambda: False)():
            try:
                th.join(timeout=0.8)
            except Exception:
                pass

        # 4) ยกเลิก timer auto roof ของโปรแกรมนี้ (หลังเธรดหยุดแล้ว)
        try:
            self._cancel_api_timers_for(idx)
        except Exception:
            pass
        try:
            self._cancel_delayed_roof_close(idx)
        except Exception:
            pass

        self._reset_monday_warmup_state(idx)

        if v.get("runner") and v["runner"].is_alive():
            # ไม่ต้อง join นาน ปล่อยให้จบเองเพราะมี fr.join อยู่ใน runner
            pass
        v["runner"] = None
        v["active_thread"] = None
        v["oneshot_stop"] = None

        # กันเหนียว: เผื่อ callback ที่ค้างอยู่เพิ่งตั้ง timer ใหม่ระหว่างที่กำลังหยุด
        try:
            self._cancel_api_timers_for(idx)
        except Exception:
            pass

        # 3) อัปเดต UI
        self._ui_update_prog(idx, 0, 0, "Stopped")

        self._sched_log(idx, "Stop Program pressed → stop scheduler")

        # 4) บังคับ STANDBY และเคลียร์สถานะในแอป
        try:
            self._send("$STANDBY")
            self._sched_log(idx, "Force → $STANDBY")
        except Exception as e:
            self._sched_log(idx, f"Force STANDBY failed: {e}")

        if not getattr(self, "_batch_stopping", False):
            try:
                self._schedule_roof_close_if_open("Stop Program", idx)
            except Exception:
                pass

        with self.manual_lock:
            self.is_firing = False
        self._on_ui(self._append_status_point, 0)

        with self.active_program_lock:
            if self.active_program_idx == idx:
                self.active_program_idx = None

        self._on_ui(self._set_program_editable, v, True)
        self._sched_log(idx, "Program unlocked (Stop)")

        if self.tele_thread and self.tele_thread.is_alive() and self.tele_owner_idx == idx:
            self._stop_telemetry()
            self._on_ui(self.record_var.set, False)
            self._sched_log(idx, "CSV STOP (by Stop Program)")
        

    def start_all(self):
        for i, v in enumerate(self.programs):
            # ถ้ากำลังรันอยู่ ให้ข้าม (ไม่ restart)
            if v.get("runner") and v["runner"].is_alive():
                self._sched_log(i, "Start All: already running → skip")
                continue
            self.start_program(i)

    def stop_all_programs(self):
        """หยุดทุกโปรแกรม + ยกเลิก timer ทั้งหมด แล้วค่อยเช็คปิดหลังคาหลัง 5 วินาที"""
        # บอก stop_program ว่ากำลังหยุดแบบ batch จะได้ไม่สั่งปิดหลังคาซ้ำหลายครั้ง
        self._batch_stopping = True
        try:
            # หยุดโปรแกรมทุกตัว (จะส่ง STANDBY + หยุด CSV ผ่าน stop_program)
            for i in reversed(range(len(self.programs))):
                self.stop_program(i)
        finally:
            self._batch_stopping = False

        # ยกเลิก timer auto roof ของทุกโปรแกรม
        # for i in range(len(self.programs)):
        for i in reversed(range(len(self.programs))):
            try:
                self._cancel_api_timers_for(i)
            except Exception:
                pass

        with self.active_program_lock:
            self.active_program_idx = None

        # หลังจากหยุดหมดแล้ว ถ้าหลังคายังเปิดอยู่ → สั่งปิดหลัง 5 วินาที
        try:
            self._schedule_roof_close_if_open("Stop All")
        except Exception:
            pass

    def remove_all_programs(self):
        # หยุดทั้งหมดก่อน (จะส่ง STANDBY และหยุด CSV ผ่าน stop_program ของแต่ละโปรแกรม)
        self.stop_all_programs()

        # ลบจากท้ายมาหน้าเพื่อหลีกเลี่ยง index shift
        for i in reversed(range(len(self.programs))):
            self.remove_program(i)

        # เพื่อความชัวร์ ปิดบันทึก CSV/เจ้าของให้ว่าง (เผื่อไม่มีโปรแกรมไหนเป็นเจ้าของอยู่แล้ว)
        try:
            self._stop_telemetry()
        except Exception:
            pass
        self.tele_owner_idx = None
        if hasattr(self, "record_var"):
            self.record_var.set(False)

    # ---------- Config ----------
    def save_config(self):
        try:
            data = {
                "ip": self.ip_var.get().strip(),
                "port": self._get_laser_port(),
                "user": self.user_var.get().strip(),
                "qsdelay": self.qsdelay_var.get().strip(),
                "freq": self.freq_var.get().strip(),
                "roof_api_base": getattr(self, "roof_api_base", ""),
                "limit_api_url": getattr(self, "limit_api_url", ""),
                "rain_enabled":      bool(getattr(self, "rain_enabled", True)),
                "sensor_enabled":    bool(getattr(self, "sensor_enabled", True)),
                "sensor_api_url":    getattr(self, "sensor_api_url", ""),
                "sensor_api_timeout": float(getattr(self, "sensor_api_timeout", 5.0)),
                "sensor_poll_interval": int(getattr(self, "sensor_poll_interval", 5)),
                "sensor_stale_sec":  float(getattr(self, "_sensor_stale_sec", 30.0)),
                "rain_api_url":      getattr(self, "rain_api_url", ""),
                "rain_api_timeout":  float(getattr(self, "rain_api_timeout", 2.5)),
                "rain_stale_sec":    float(getattr(self, "rain_stale_sec", 10.0)),
                "rain_poll_interval": int(getattr(self, "rain_poll_interval", 1)),
                "rain_decision_mode":       str(getattr(self, "rain_decision_mode", "api")),
                "rain_intensity_threshold": float(getattr(self, "rain_intensity_threshold", 0.2)),
                "auto_restart_enabled":   bool(getattr(self, "auto_restart_enabled", False)),
                "auto_restart_delay_min": int(getattr(self, "auto_restart_delay_min", 30)),
                "weather_enabled":      bool(getattr(self, "weather_enabled", True)),
                "weather_api_base":     getattr(self, "weather_api_base", ""),
                "weather_api_timeout":  float(getattr(self, "weather_api_timeout", 5.0)),
                "weather_poll_interval": int(getattr(self, "weather_poll_interval", 60)),
                "weather_stale_sec":    float(getattr(self, "weather_stale_sec", 180.0)),
                "weather_stream":       getattr(self, "weather_stream", "live"),
                "log_dir": getattr(self, "log_dir", LOG_DIR),
                "safety_fire_enabled": bool(self._is_safety_fire_enabled()),
                "roof_auto_ctrl_enabled": bool(self.roof_auto_ctrl_var.get()),  # FIX: เพิ่ม save
                "max_ltemf": float(self.max_temp_var.get()),
                "max_dtemf": float(self.max_dtemf_var.get()),
                "monday_warmup_enabled": bool(self.monday_warmup_enabled_var.get()),
                "monday_warmup_lead_min": int(self.monday_warmup_lead_min_var.get()),
                "monday_warmup_threshold": float(self.monday_warmup_threshold_var.get()),
                "prefire_open_sec": float(getattr(self, "roof_preopen_sec", 15)),
                "postrest_close_sec": float(getattr(self, "roof_postclose_sec", 3)),
                "roof_move_sec": float(getattr(self, "roof_move_sec", 9.0)),
                "roof_open_retries": int(getattr(self, "roof_open_retries", 3)),
                "schedlog_enabled": bool(self.schedlog_enabled_var.get()) if hasattr(self, "schedlog_enabled_var") else bool(getattr(self, "schedlog_enabled", True)),
                "datalog_enabled": bool(getattr(self, "datalog_enabled", True)),
                "datalog_interval": int(getattr(self, "datalog_interval", 300)),
                "datalog_dir": getattr(self, "datalog_dir", ""),
                "programs": []
            }
            for v in self.programs:
                try:
                    item = {
                        "name": v["name"].get().strip() if v.get("name") else "",
                        "enabled": bool(v["enabled"].get()),
                        "mode": v["mode"].get().lower(),
                        "start": v["start"].get(),
                        "end": v["end"].get(),
                        "fire_ms": self._minutes_text_to_ms(v["fire_ms"].get()),
                        "rest_ms": self._minutes_text_to_ms(v["rest_ms"].get()),
                        "times": v["times"].get(),
                    }
                    if item["mode"] == "once":
                        item["once_date"] = v["once_date"].get()
                    elif item["mode"] == "selectday":
                        item["dates"] = [d.isoformat() for d in sorted(v["sel_dates"])]
                    data["programs"].append(item)
                except Exception as e:
                    # โปรแกรมที่มีค่าผิด (เช่น Fire/Rest ว่าง) — ข้าม ไม่ให้ save ทั้งก้อนล้ม
                    self.log(f"Skipped saving a program with invalid values: {e}")
            with open(CONFIG_FILE, "w", encoding="utf-8") as f:
                json.dump(data, f, ensure_ascii=False, indent=2)
            self.log("Settings saved")
        except Exception as e:
            self.log(f"Failed to save settings: {e}")

    def _load_config_into_ui(self):
        global LOG_DIR

        if not os.path.exists(CONFIG_FILE):
            return

        # ---------- load json ----------
        try:
            with open(CONFIG_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
        except Exception as e:
            self.log(f"Failed to read settings: {e}")
            return

        try:
            # ---------- Main tab ----------
            self.ip_var.set(data.get("ip", self.ip_var.get()))
            # Port อาจไม่มีใน config (เว้นว่างได้) — เก็บเป็นสตริง, ว่าง = ใช้ default ตอน connect
            _saved_port = data.get("port", "")
            self.port_var.set("" if _saved_port in (None, "") else str(_saved_port))
            self.user_var.set(data.get("user", self.user_var.get()))
            self.qsdelay_var.set(data.get("qsdelay", self.qsdelay_var.get()))
            self.freq_var.set(data.get("freq", self.freq_var.get()))

            # ---------- API / Logs tab ----------
            self.roof_api_base = data.get(
                "roof_api_base",
                getattr(self, "roof_api_base", "")
            )
            self.limit_api_url = data.get(
                "limit_api_url",
                getattr(self, "limit_api_url", "")
            )
            self.rain_enabled      = bool(data.get("rain_enabled", getattr(self, "rain_enabled", True)))
            self.sensor_enabled    = bool(data.get("sensor_enabled", getattr(self, "sensor_enabled", True)))
            self.sensor_api_url    = data.get("sensor_api_url", getattr(self, "sensor_api_url", ""))
            self.sensor_api_timeout = float(data.get("sensor_api_timeout", getattr(self, "sensor_api_timeout", 5.0)))
            self.sensor_poll_interval = int(data.get("sensor_poll_interval", getattr(self, "sensor_poll_interval", 5)))
            self._sensor_stale_sec = float(data.get("sensor_stale_sec", getattr(self, "_sensor_stale_sec", 30.0)))
            self.rain_api_url      = data.get("rain_api_url", getattr(self, "rain_api_url", ""))
            self.rain_api_timeout  = float(data.get("rain_api_timeout",  getattr(self, "rain_api_timeout", 2.5)))
            self.rain_stale_sec    = float(data.get("rain_stale_sec",    getattr(self, "rain_stale_sec", 10.0)))
            self.rain_poll_interval = int(data.get("rain_poll_interval", getattr(self, "rain_poll_interval", 1)))
            # rain decision mode (back-compat: old bool rain_intensity_override -> "either"/"api")
            _mode = data.get("rain_decision_mode")
            if _mode is None:
                _mode = "either" if bool(data.get("rain_intensity_override", False)) else getattr(self, "rain_decision_mode", "api")
            self.rain_decision_mode = _mode if _mode in ("api", "intensity", "either") else "api"
            self.rain_intensity_threshold = float(data.get("rain_intensity_threshold", getattr(self, "rain_intensity_threshold", 0.2)))
            if hasattr(self, "rain_decision_mode_var"):
                try: self.rain_decision_mode_var.set(self.rain_decision_mode)
                except Exception: pass
            if hasattr(self, "rain_intensity_threshold_var"):
                try: self.rain_intensity_threshold_var.set(self.rain_intensity_threshold)
                except Exception: pass
            # Auto-restart after rain
            self.auto_restart_enabled   = bool(data.get("auto_restart_enabled", getattr(self, "auto_restart_enabled", False)))
            self.auto_restart_delay_min = int(data.get("auto_restart_delay_min", getattr(self, "auto_restart_delay_min", 30)))
            if hasattr(self, "auto_restart_enabled_var"):
                try: self.auto_restart_enabled_var.set(self.auto_restart_enabled)
                except Exception: pass
            if hasattr(self, "auto_restart_delay_var"):
                try: self.auto_restart_delay_var.set(self.auto_restart_delay_min)
                except Exception: pass
            # Weather Station (CR300)
            self.weather_enabled     = bool(data.get("weather_enabled", getattr(self, "weather_enabled", True)))
            self.weather_api_base    = data.get("weather_api_base", getattr(self, "weather_api_base", ""))
            self.weather_api_timeout = float(data.get("weather_api_timeout", getattr(self, "weather_api_timeout", 5.0)))
            self.weather_poll_interval = int(data.get("weather_poll_interval", getattr(self, "weather_poll_interval", 60)))
            self.weather_stale_sec   = float(data.get("weather_stale_sec", getattr(self, "weather_stale_sec", 180.0)))
            self.weather_stream      = data.get("weather_stream", getattr(self, "weather_stream", "live"))
            for _attr, _var in (("weather_enabled", "weather_enabled_var"),
                                ("weather_api_base", "weather_api_base_var"),
                                ("weather_api_timeout", "weather_timeout_var"),
                                ("weather_poll_interval", "weather_interval_var"),
                                ("weather_stale_sec", "weather_stale_var"),
                                ("weather_stream", "weather_stream_var")):
                if hasattr(self, _var):
                    try:
                        getattr(self, _var).set(getattr(self, _attr))
                    except Exception:
                        pass
            self.log_dir = data.get(
                "log_dir",
                getattr(self, "log_dir", LOG_DIR)
            )
            self.roof_preopen_sec = float(data.get("prefire_open_sec", getattr(self, "roof_preopen_sec", 15)))
            self.roof_postclose_sec = float(data.get("postrest_close_sec", getattr(self, "roof_postclose_sec", 3)))
            self.roof_move_sec = float(data.get("roof_move_sec", getattr(self, "roof_move_sec", 9.0)))
            self.roof_open_retries = int(data.get("roof_open_retries", getattr(self, "roof_open_retries", 3)))
            self.schedlog_enabled = bool(data.get("schedlog_enabled", getattr(self, "schedlog_enabled", True)))
            if hasattr(self, "schedlog_enabled_var"):
                try:
                    self.schedlog_enabled_var.set(self.schedlog_enabled)
                except Exception:
                    pass

            # Data logger settings
            self.datalog_enabled = bool(data.get("datalog_enabled", getattr(self, "datalog_enabled", True)))
            self.datalog_interval = int(data.get("datalog_interval", getattr(self, "datalog_interval", 300)))
            self.datalog_dir = data.get("datalog_dir", getattr(self, "datalog_dir", ""))
            if hasattr(self, "datalog_enabled_var"):
                self.datalog_enabled_var.set(self.datalog_enabled)
            if hasattr(self, "datalog_interval_var"):
                self.datalog_interval_var.set(self.datalog_interval)
            if hasattr(self, "datalog_dir_var"):
                self.datalog_dir_var.set(self.datalog_dir)

            # FIX: load roof_auto_ctrl_var
            roof_auto_ctrl = bool(data.get("roof_auto_ctrl_enabled", True))
            if hasattr(self, "roof_auto_ctrl_var"):
                self.roof_auto_ctrl_var.set(roof_auto_ctrl)

            # load temp thresholds
            if hasattr(self, "max_temp_var"):
                self.max_temp_var.set(float(data.get("max_ltemf", 32.5)))
            if hasattr(self, "max_dtemf_var"):
                self.max_dtemf_var.set(float(data.get("max_dtemf", 35.0)))

            # sync vars (กรณี UI tab 2 ถูก build แล้ว)
            if hasattr(self, "roof_api_base_var"):
                self.roof_api_base_var.set(self.roof_api_base)
            if hasattr(self, "limit_api_url_var"):
                self.limit_api_url_var.set(self.limit_api_url)
            if hasattr(self, "rain_enabled_var"):
                self.rain_enabled_var.set(self.rain_enabled)
            if hasattr(self, "sensor_enabled_var"):
                self.sensor_enabled_var.set(self.sensor_enabled)
                self.sensor_api_url_var.set(self.sensor_api_url)
                self.sensor_timeout_var.set(self.sensor_api_timeout)
                self.sensor_interval_var.set(self.sensor_poll_interval)
                self.sensor_stale_var.set(self._sensor_stale_sec)
            if hasattr(self, "rain_api_url_var"):
                self.rain_api_url_var.set(self.rain_api_url)
            # ถ้า config บอก disabled → หยุด poll และแสดง Disabled
            if not self.rain_enabled:
                self._rain_poll_stop = True
                try:
                    self.rain_status_var.set("Disabled")
                    self.rain_status_lbl.configure(foreground="gray")
                    self.rain_online_var.set("-")
                    self.rain_online_lbl.configure(foreground="gray")
                    self.rain_intensity_var.set("-")
                    self.rain_total_var.set("-")
                    self.rain_ts_var.set("-")
                except Exception:
                    pass
            if not self.sensor_enabled:
                self._sensor_poll_stop = True
                try:
                    for v in (self.sensor_in_temp_var, self.sensor_in_humi_var,
                              self.sensor_in_dew_var, self.sensor_out_temp_var,
                              self.sensor_out_humi_var, self.sensor_out_dew_var,
                              self.sensor_ts_var):
                        v.set("-")
                except Exception:
                    pass
            if hasattr(self, "rain_timeout_var"):
                self.rain_timeout_var.set(self.rain_api_timeout)
            if hasattr(self, "rain_stale_var"):
                self.rain_stale_var.set(self.rain_stale_sec)
            if hasattr(self, "rain_interval_var"):
                self.rain_interval_var.set(self.rain_poll_interval)
            if hasattr(self, "log_dir_var"):
                self.log_dir_var.set(self.log_dir)
            if hasattr(self, "prefire_open_sec_var"):
                self.prefire_open_sec_var.set(self.roof_preopen_sec)
            if hasattr(self, "postrest_close_sec_var"):
                self.postrest_close_sec_var.set(self.roof_postclose_sec)

            LOG_DIR = self.log_dir

            # ---------- Safety Fire (ตัวเดียว คุมทั้งระบบ) ----------
            enabled = bool(data.get("safety_fire_enabled", True))

            # runtime flag (เผื่อโค้ดเก่า)
            self.safety_fire_enabled = enabled

            monday_enabled = bool(data.get("monday_warmup_enabled", False))
            monday_lead_min = int(data.get("monday_warmup_lead_min", 30))
            monday_threshold = float(data.get("monday_warmup_threshold", 26.90))

            # UI variable (checkbox)
            if hasattr(self, "safety_fire_enabled_var"):
                self.safety_fire_enabled_var.set(enabled)
            else:
                self.safety_fire_enabled_var = tk.BooleanVar(value=enabled)

            if hasattr(self, "monday_warmup_enabled_var"):
                self.monday_warmup_enabled_var.set(monday_enabled)
            else:
                self.monday_warmup_enabled_var = tk.BooleanVar(value=monday_enabled)

            if hasattr(self, "monday_warmup_lead_min_var"):
                self.monday_warmup_lead_min_var.set(monday_lead_min)
            else:
                self.monday_warmup_lead_min_var = tk.IntVar(value=monday_lead_min)

            if hasattr(self, "monday_warmup_threshold_var"):
                self.monday_warmup_threshold_var.set(monday_threshold)
            else:
                self.monday_warmup_threshold_var = tk.DoubleVar(value=monday_threshold)

            try:
                self.log(
                    f"Config loaded: Safety Fire = {'ON' if enabled else 'OFF'} | "
                    f"Monday Warmup = {'ON' if monday_enabled else 'OFF'}"
                )
            except Exception:
                pass
            self._update_roof_auto_label()

            # load connection profiles (Connection Settings tab)
            if hasattr(self, "_cs_profiles"):
                profiles = data.get("conn_profiles", {})
                if isinstance(profiles, dict):
                    self._cs_profiles = profiles
                    self._cs_reload_profile_list()

            # ---------- restore scheduled programs ----------
            # (programs ถูก save ไว้แล้ว แต่เดิมไม่ได้โหลดกลับ → schedule หายหลังเปิดใหม่)
            progs = data.get("programs", [])
            if isinstance(progs, list) and progs:
                for p in progs:
                    try:
                        self.add_program(p)
                    except Exception as e:
                        self.log(f"Failed to load programs: {e}")
                self._update_program_tab_titles()

        except Exception as e:
            self.log(f"Failed to load config into UI: {e}")

    # ---- Sliding Roof helpers (moved HTTP to api_clients.py) ----
    def _roof_set_status(self, text: str):
        self.after(0, lambda: self.roof_status_var.set(f"Status: {text}"))

    def _on_roof_result(self, res: RoofResult):
        """callback จาก SlidingRoofClient (ทำงานใน thread) -> อัปเดต UI ผ่าน after()"""
        def apply():
            if res.ok and res.state in ("ON", "OFF"):
                try:
                    self._apply_roof_status(res.state)
                except Exception:
                    pass
            elif not res.ok:
                # cooldown กัน log "Roof API error" ซ้ำ — แสดงทุก 30s เท่านั้น
                now_ts = time.monotonic()
                last = getattr(self, "_last_roof_api_err_ts", 0.0)
                if now_ts - last >= 30.0:
                    self._last_roof_api_err_ts = now_ts
                    if hasattr(self, "log"):
                        self.log(f"Roof API error: {res.error} (suppress next 30s)")
        self.after(0, apply)

    # ---- Sliding Roof public actions ----
    def roof_open(self):
        if self.is_raining_now():
            # ปุ่มที่ผู้ใช้กด → message box ตามเดิม; ระบบอัตโนมัติ → แจ้งแบบไม่ต้องกด OK
            self._alert("Rain Detected",
                        "Cannot open the roof while it is raining.\n"
                        "Please wait until rain stops.")
            self.log("⛔ Roof OPEN blocked: Rain sensor reports active rainfall.")
            return
        self.roof_client.post_open(on_result=self._on_roof_result)

    def _send_standby_sync(self) -> bool:
        """
        ส่ง $STANDBY แบบรอผลจริง (send_cmd มี lock ภายในอยู่แล้ว)
        คืน True ถ้าส่งสำเร็จ — ต้องเรียกจาก background thread เท่านั้น (บล็อกจนกว่าจะได้ผล)
        """
        try:
            if not self.laser:
                return False
            resp = self.laser.send_cmd("$STANDBY")
            self._log_laser_io("$STANDBY", resp=resp)
            return True
        except Exception as e:
            self._log_laser_io("$STANDBY", err=e)
            return False

    def roof_close(self, reason: str = "manual/auto"):
        """
        SAFETY INTERLOCK (ฝั่งปิดหลังคา):
        ห้ามปิดหลังคาขณะเลเซอร์ยังยิงอยู่ — ต้องดับเลเซอร์ให้เสร็จก่อนเสมอ
        ครอบคลุมทุกเส้นทางที่สั่งปิด: auto postrest, delayed close, ปุ่ม Close, rain
        """
        if not getattr(self, "is_firing", False):
            self.roof_client.post_close(on_result=self._on_roof_result)
            return

        # เคลียร์สถานะในแอปทันที (กัน logic อื่นคิดว่ายังยิงอยู่)
        self.tele_pause_until = time.monotonic() + 1.5
        with self.manual_lock:
            self.is_firing = False
        try:
            self.after(0, lambda: self._append_status_point(0))
        except Exception:
            pass
        self.log(f"🛑 Roof CLOSE requested while firing → laser STANDBY first ({reason})")

        # รอให้ STANDBY ส่งถึงเลเซอร์จริงก่อน แล้วค่อยสั่งปิดหลังคา
        # ทำใน thread เพื่อไม่ให้ UI ค้าง (send_cmd เป็น blocking + มี timeout)
        def _seq():
            if not self._send_standby_sync():
                self.log(f"⚠ STANDBY not confirmed ({reason}) → still closing the roof for safety")
            self.roof_client.post_close(on_result=self._on_roof_result)

        threading.Thread(target=_seq, daemon=True, name="RoofCloseSeq").start()

    def roof_refresh(self):
        self.roof_client.get_status(on_result=self._on_roof_result)

    def roof_toggle_auto(self):
        """เปิด/ปิดการ polling สถานะ roof/limit ทุก 1 วินาที"""
        want = self.roof_auto_var.get()
        if want:
            self._roof_poll_stop = False
            self._poll_roof_status()
        else:
            self._roof_poll_stop = True
            self._roof_polling = False

    def _external_on(self):
        try:
            self.roof_open()
            self.log("AUTO: Roof OPEN (prefire)")
        except Exception as e:
            self.log(f"AUTO: Roof OPEN failed :: {e}")

    def _external_off(self):
        try:
            self.roof_close(reason="auto postrest")
            self.log("AUTO: Roof CLOSE (postrest)")
        except Exception as e:
            self.log(f"AUTO: Roof CLOSE failed :: {e}")

    def _update_roof_auto_label(self):
        try:
            pre = float(getattr(self, "roof_preopen_sec", 15))
            post = float(getattr(self, "roof_postclose_sec", 3))
            text = f"Enable auto open (T-{pre:g}s) / auto close (+{post:g}s)"
            if hasattr(self, "roof_auto_sched_cb"):
                self.roof_auto_sched_cb.config(text=text)
        except Exception:
            pass

    def _is_roof_auto_close_enabled(self) -> bool:
        """
        การ 'ปิด' หลังคาอัตโนมัติ — เปิดใช้ถ้า flag ตัวใดตัวหนึ่งเปิดอยู่

        เดิมมี 2 flag คุมคนละเส้นทาง:
          roof_auto_sched_var → prefire/postrest
          roof_auto_ctrl_var  → delayed close
        ถ้าตั้งขัดกันจะเกิดกรณี "เปิดหลังคาได้แต่ไม่มีใครปิด" ซึ่งอันตรายกว่า
        จึงให้ฝั่งปิดเป็นแบบ permissive (ปิดคือทิศทางที่ปลอดภัย)
        ส่วนฝั่ง 'เปิด' (prefire) ยังคงต้องใช้ roof_auto_sched_var อย่างเดียวตามเดิม
        """
        try:
            a = bool(self._roof_auto_on())
        except Exception:
            a = False
        try:
            b = bool(self._cv("roof_auto_ctrl", "roof_auto_ctrl_var", False))
        except Exception:
            b = False
        return a or b

    def _schedule_roof_close_if_open(self, reason: str = "", idx: int | None = None):
        # """
        # ปิดหลังคาอัตโนมัติหลัง 5 วินาที ถ้าเปิดโหมดควบคุมหลังคาอัตโนมัติไว้
        # """
        if not self._is_roof_auto_close_enabled():
            self.log(f"Auto roof OFF → not auto-closing the roof ({reason})")
            return

        try:
            state = self._get_roof_status_cached()
        except Exception:
            state = "N/A"

        if state == "ON":
            try:
                self.log(f"Roof still OPEN after {reason} → schedule CLOSE in 5s")
            except Exception:
                pass
            try:
                # เก็บ handle แยกตามโปรแกรม เพื่อให้ยกเลิกได้โดยไม่กระทบโปรแกรมอื่น
                self._cancel_delayed_roof_close(idx)
                # threading.Timer (not Tk after): must fire even if the UI thread is blocked
                t = threading.Timer(5.0, lambda i=idx: self._delayed_roof_close(i))
                t.daemon = True
                t.start()
                self._delayed_close_after_ids[idx] = t
            except Exception as e:
                try:
                    self.log(f"schedule roof_close failed ({reason}): {e}")
                except Exception:
                    pass
        else:
            self.log(f"Roof already closed ({state}) → no need to close ({reason})")

    def _cancel_delayed_roof_close(self, idx: int | None = None) -> None:
        """
        ยกเลิก after() ปิดหลังคาที่ค้างอยู่
        idx=None → ยกเลิกทั้งหมด, ระบุ idx → ยกเลิกเฉพาะของโปรแกรมนั้น
        """
        d = self._delayed_close_after_ids
        keys = list(d.keys()) if idx is None else [idx]
        for k in keys:
            aid = d.pop(k, None)
            if aid is not None:
                self._cancel_handle(aid)

    def _delayed_roof_close(self, idx: int | None = None):
        # """เรียกปิดหลังคาหลังหน่วงเวลา"""
        self._delayed_close_after_ids.pop(idx, None)
        try:
            self.log("Executing delayed roof_close ...")
            self.roof_close(reason="delayed close after final rest")
            self.log("roof_close executed successfully (after delay)")
        except Exception as e:
            self.log(f"roof_close error after delay: {e}")

    def _is_program_active(self, idx: int) -> bool:
        """
        โปรแกรมยัง 'ทำงานอยู่จริง' หรือไม่
        ใช้กันไม่ให้ timer ที่ค้างอยู่ไปสั่งเปิด/ปิดหลังคาหลังจากโปรแกรมหยุดแล้ว
        """
        try:
            if idx < 0 or idx >= len(self.programs):
                return False
            v = self.programs[idx]
            ms = v.get("manager_stop")
            if ms is not None and ms.is_set():
                return False
            r = v.get("runner")
            return bool(r and r.is_alive())
        except Exception:
            return False

    def _schedule_prefire_api(self, idx: int, start_dt: datetime) -> None:
        # cancel old
        t_old = self._prefire_timers.pop(idx, None)
        if t_old and getattr(t_old, 'is_alive', lambda: False)():
            try: t_old.cancel()
            except Exception: pass
        if not self._roof_auto_on():
            return
        if not self.laser:              # ยังไม่ connect → ไม่ตั้ง
            return
        if not self._is_program_active(idx):
            self._sched_log(idx, "prefire not scheduled: program already stopped")
            return

        now = datetime.now(TZ)
        lead = (start_dt - now).total_seconds() - float(getattr(self, "roof_preopen_sec", 15))
        # ❗ ถ้าเวลายิงผ่านไปแล้ว อย่าตั้ง timer ที่ delay=0 (จะเปิดหลังคาทันทีโดยไม่ตั้งใจ)
        if lead < -1.0:
            self._sched_log(
                idx,
                f"prefire not scheduled: fire time {start_dt.strftime('%H:%M:%S')} already passed "
                f"({-lead:.0f}s ago)"
            )
            return
        delay = max(0.0, lead)

        def _go():
            # ❗ timer อาจทำงานช้ามาก (เช่น เครื่อง sleep แล้วตื่น) — ถ้าเลยเวลายิงไปแล้ว
            #    ห้ามเปิดหลังคาให้รอบที่ผ่านไปแล้ว (รอบถัดไป on_rest จะตั้ง prefire ใหม่เอง)
            if datetime.now(TZ) >= start_dt:
                self._sched_log(
                    idx,
                    f"⛔ prefire skipped: fire time {start_dt.strftime('%H:%M:%S')} already "
                    f"passed (late timer, e.g. after PC sleep)")
                return
            # ตรวจสถานะซ้ำ ณ เวลาที่ timer ทำงานจริง (ไม่ใช่แค่ตอนตั้ง)
            if not self._is_program_active(idx):
                self._sched_log(idx, "⛔ prefire cancelled: program stopped → not opening the roof")
                return
            if self.is_raining_now():
                self._sched_log(idx, "⛔ prefire cancelled: raining → not opening the roof")
                return

            # Safety off → ไม่บังคับ/ไม่รอ roof (เปิดให้ครั้งเดียวพอ)
            if not self._is_safety_fire_enabled():
                if self._roof_auto_on():
                    self._external_on()
                self.log("Safety Fire = OFF: Roof not ON (prefire popup suppressed, allow firing)")
                return

            # เปิดหลังคา + รอให้ 'เปิดจริง' (หลังคาเคลื่อน ~8-9 วิ) พร้อม retry
            # กันกรณี POST /door/open พลาดชั่วคราว หรือหลังคาเปิดช้ากว่าปกติ
            move_sec = float(getattr(self, "roof_move_sec", 9.0))
            per_wait = move_sec + 4.0          # margin + เวลา roof-poll อัปเดต cache
            max_attempts = int(getattr(self, "roof_open_retries", 3))
            opened = False
            for attempt in range(1, max_attempts + 1):
                # เลิกถ้าโปรแกรมหยุด/ฝนตกระหว่าง retry
                if not self._is_program_active(idx):
                    self._sched_log(idx, "⛔ prefire cancelled during retry: program stopped")
                    return
                if self.is_raining_now():
                    self._sched_log(idx, "⛔ prefire cancelled during retry: raining")
                    return
                if self._roof_auto_on():
                    self._external_on()        # POST เปิดหลังคา (ลองเปิดซ้ำได้ — idempotent)
                if self._wait_roof_on(timeout=per_wait, interval=0.5):
                    opened = True
                    if attempt > 1:
                        self._sched_log(idx, f"✅ prefire: roof opened successfully (retry {attempt})")
                    break
                self._sched_log(
                    idx,
                    f"prefire: roof not open within {per_wait:.0f}s "
                    f"(attempt {attempt}/{max_attempts}) → retrying open")

            if not opened:
                # ❗ โปรแกรมอาจถูก Stop/ฝนตก ระหว่างรอ _wait_roof_on รอบสุดท้าย
                # ถ้าไม่ active แล้ว ห้ามเด้ง popup (กันการแจ้งเตือนค้างหลังหยุดโปรแกรม)
                if not self._is_program_active(idx):
                    self._sched_log(idx, "prefire: auto-open failed but program stopped → no warning")
                    return
                if self.is_raining_now():
                    self._sched_log(idx, "prefire: auto-open failed while raining (roof intentionally closed) → no warning")
                    return
                # ครบ retry แล้วยังไม่เปิด → เตือน (non-blocking) + ปล่อยให้ guard บล็อกการยิง
                try:
                    self.after(0, lambda: self._warn_roof(
                        "Roof Closed!",
                        "Auto-open failed: the roof did not open in time after retries.\n"
                        "Firing is blocked until the roof is ON."))
                except Exception:
                    pass
                self.log("❌ auto-open failed after retries — roof did not open in time")
                return

        t = threading.Timer(delay, _go)
        t.daemon = True
        t.start()
        self._prefire_timers[idx] = t

    def _schedule_postrest_api(self, idx: int) -> None:
        t_old = self._postrest_timers.pop(idx, None)
        if t_old and getattr(t_old, 'is_alive', lambda: False)():
            try: t_old.cancel()
            except Exception: pass
        if not self._roof_auto_on():
            return
        if not self._is_program_active(idx):
            self._sched_log(idx, "postrest not scheduled: program already stopped")
            return

        def _go():
            # ตรวจซ้ำ ณ เวลาที่ timer ทำงานจริง — postrest ปิดหลังคาระหว่างรอบพัก
            # ถ้าโปรแกรมถูกสั่งหยุดไปแล้ว stop_program จัดการปิดหลังคาเอง จึงไม่ต้องปิดซ้ำ
            if not self._is_program_active(idx):
                self._sched_log(idx, "⛔ postrest cancelled: program stopped → not closing the roof")
                return
            if self._roof_auto_on():
                self._external_off()
        t = threading.Timer(float(getattr(self, "roof_postclose_sec", 3)), _go)
        t.daemon = True
        t.start()
        self._postrest_timers[idx] = t

    def _cancel_api_timers_for(self, idx: int) -> None:
        for d in (self._prefire_timers, self._postrest_timers):
            t = d.pop(idx, None)
            if t and getattr(t, 'is_alive', lambda: False)():
                try: t.cancel()
                except Exception: pass

    def on_close(self):
        # บันทึกค่าทั้งหมดอัตโนมัติก่อนปิด (รวม Scheduled Programs)
        try:
            self.save_config()
        except Exception as e:
            try:
                self.log(f"Auto-save on close failed: {e}")
            except Exception:
                pass
        try:
            self._roof_poll_stop = True
            self._rain_poll_stop = True
            try:
                self._safety_stop.set()          # stop RoofStatusPoller/RainPoller/SafetyMonitor
            except Exception:
                pass
            # หยุด network scan ที่อาจกำลังรันอยู่ (กัน callback หลังปิดหน้าต่าง)
            if hasattr(self, "_scan_stop_flag"):
                self._scan_stop_flag.set()
            self._weather_poll_stop = True
            self._auto_restart_stop = True
            self._keep_awake_stop = True
            try:
                self._set_keep_awake(False)          # คืนสิทธิ์ให้ Windows sleep ได้ตามปกติ
            except Exception:
                pass
            try:
                if getattr(self, "_auto_restart_after_id", None) is not None:
                    self.after_cancel(self._auto_restart_after_id)
            except Exception:
                pass
            self.stop_all_programs()
            self._stop_telemetry()
            # หยุด data logger + ปล่อยล็อกไฟล์
            self._datalog_stop.set()
            try:
                self._datalog_q.put_nowait(None)    # stop DataLogWriter
            except Exception:
                pass
            self._datalog_close()
            # flush event log ที่ค้างในคิวแล้วหยุด writer thread
            try:
                self._schedlog_stop.set()
                self._schedlog_q.put_nowait(None)
            except Exception:
                pass
            if self.laser: self.laser.close()
        except Exception:
            pass
        self.destroy()

    # ------------------------------------------------------------------ #
    #  Thread safety: worker threads must never block on the Tk main loop #
    # ------------------------------------------------------------------ #
    def after(self, ms, func=None, *args):
        """Thread-aware after(): on the main thread it is the normal Tk after();
        from a worker thread the request is queued for the main loop and this
        returns immediately. (A plain Tk call from a worker waits for the main
        loop — that froze the whole schedule while the UI was blocked, 2026-12-02.)"""
        if threading.current_thread() is threading.main_thread() or "_ui_q" not in self.__dict__:
            return tk.Tk.after(self, ms, func, *args)
        if func is None:                       # after(ms) == sleep
            time.sleep(max(0, ms) / 1000.0)
            return None
        h = _QueuedAfter(ms, func, args)
        self._ui_q.put(("after", h))
        return h

    def after_cancel(self, id):
        if isinstance(id, _QueuedAfter):
            id.cancelled = True                # re-checked when it fires
            rid = id.real_id
            if rid is not None:
                if threading.current_thread() is threading.main_thread():
                    try:
                        tk.Tk.after_cancel(self, rid)
                    except Exception:
                        pass
                else:
                    self._ui_q.put(("cancel", rid))
            return None
        if threading.current_thread() is threading.main_thread() or "_ui_q" not in self.__dict__:
            return tk.Tk.after_cancel(self, id)
        self._ui_q.put(("cancel", id))
        return None

    def _drain_ui_q(self):
        """main thread, every 30 ms: run the after() requests queued by worker threads"""
        try:
            while True:
                kind, obj = self._ui_q.get_nowait()
                try:
                    if kind == "after":
                        if obj.cancelled:
                            continue

                        def _fire(h=obj):
                            if not h.cancelled:
                                h.func(*h.args)
                        obj.real_id = tk.Tk.after(self, obj.ms, _fire)
                    elif kind == "cancel":
                        tk.Tk.after_cancel(self, obj)
                except Exception:
                    pass
        except queue.Empty:
            pass
        try:
            tk.Tk.after(self, 30, self._drain_ui_q)
        except Exception:
            pass

    def _on_ui(self, fn, *args, **kwargs):
        """run fn on the UI thread: directly if already there, otherwise queued"""
        if threading.current_thread() is threading.main_thread():
            return fn(*args, **kwargs)
        self.after(0, lambda: fn(*args, **kwargs))
        return None

    def _cv(self, key, var_attr=None, default=None):
        """read a Tk variable safely from any thread:
        main thread -> the variable itself; worker -> the cached copy (kept in sync by
        a write trace); no cache entry (tests / before setup) -> the variable."""
        d = self.__dict__
        if var_attr and var_attr in d and threading.current_thread() is threading.main_thread():
            try:
                return d[var_attr].get()
            except Exception:
                pass
        cache = d.get("_var_cache")
        if cache and key in cache:
            return cache[key]
        if var_attr and var_attr in d:
            try:
                return d[var_attr].get()
            except Exception:
                pass
        return default

    # Tk vars read by automation / safety threads (mirrored into _var_cache)
    _WATCHED_VARS = (
        ("safety_fire_enabled",     "safety_fire_enabled_var"),
        ("roof_auto_sched",         "roof_auto_sched_var"),
        ("roof_auto_ctrl",          "roof_auto_ctrl_var"),
        ("monday_warmup_enabled",   "monday_warmup_enabled_var"),
        ("monday_warmup_lead_min",  "monday_warmup_lead_min_var"),
        ("monday_warmup_threshold", "monday_warmup_threshold_var"),
        ("temp_ctl_enabled",        "temp_ctl_enabled"),
        ("max_temp",                "max_temp_var"),
        ("max_dtemf",               "max_dtemf_var"),
        ("qsdelay_live",            "qsdelay_live_var"),
        ("qsdelay",                 "qsdelay_var"),
    )

    def _setup_var_cache(self):
        """mirror the watched Tk vars into self._var_cache (main thread, once)"""
        cache = self.__dict__.setdefault("_var_cache", {})
        for key, attr in self._WATCHED_VARS:
            var = self.__dict__.get(attr)
            if var is None:
                continue

            def _upd(*_a, k=key, v=var):
                try:
                    cache[k] = v.get()
                except Exception:
                    pass   # keep the last valid value (e.g. while a field is being edited)
            _upd()
            try:
                var.trace_add("write", _upd)
            except Exception:
                pass

    def _roof_auto_on(self) -> bool:
        return bool(self._cv("roof_auto_sched", "roof_auto_sched_var", False))

    def _ctl_lock(self):
        lk = self.__dict__.get("_prog_ctl_lock")
        return lk if lk is not None else _NullLock()

    def _cancel_handle(self, h):
        """cancel a delayed action: threading.Timer or Tk after-id"""
        if h is None:
            return
        try:
            if hasattr(h, "cancel") and not isinstance(h, str):
                h.cancel()
            else:
                self.after_cancel(h)
        except Exception:
            pass

    def _delayed_close_later(self, delay_s: float = 5.0):
        """roof close after a delay on a threading.Timer (fires even if the UI is blocked)"""
        t = threading.Timer(delay_s, self._delayed_roof_close)
        t.daemon = True
        t.start()
        return t

    def _alert(self, title: str, message: str, kind: str = "warning"):
        """a user action on the UI thread -> normal message box;
        automatic paths (auto-restart, worker threads) -> non-blocking notice"""
        if (threading.current_thread() is threading.main_thread()
                and not self.__dict__.get("_in_auto_restart", False)):
            try:
                (messagebox.showerror if kind == "error" else messagebox.showwarning)(title, message)
            except Exception:
                pass
        else:
            self._notify(title, message)

    def _notify(self, title: str, message: str):
        """non-blocking notice (nothing waits for OK) — safe from any thread"""
        try:
            self.log(f"[{title}] " + str(message).replace("\n", " "))
        except Exception:
            pass
        self._on_ui(self._show_notice, title, message)

    def _show_notice(self, title: str, message: str):
        wins = self.__dict__.setdefault("_notice_wins", {})
        old = wins.pop(title, None)
        if old is not None:
            try:
                if old.winfo_exists():
                    old.destroy()
            except Exception:
                pass
        try:
            win = tk.Toplevel(self)
        except Exception:
            return
        wins[title] = win
        win.title(title)
        try:
            win.attributes("-topmost", True)
        except Exception:
            pass
        win.resizable(False, False)
        ts = datetime.now(TZ).strftime("%Y-%m-%d %H:%M:%S")
        frm = ttk.Frame(win, padding=14)
        frm.pack(fill="both", expand=True)
        ttk.Label(frm, text=title, font=("Segoe UI", 11, "bold")).pack(anchor="w")
        ttk.Label(frm, text=f"{message}\n\nDetected at: {ts} (UTC+7)",
                  justify="left").pack(anchor="w", pady=(6, 8))

        def _close():
            try:
                if win.winfo_exists():
                    win.destroy()
            except Exception:
                pass
            if wins.get(title) is win:
                wins.pop(title, None)
        ttk.Button(frm, text="OK", command=_close).pack(anchor="e")
        win.protocol("WM_DELETE_WINDOW", _close)
        win.after(60000, _close)            # auto-close after 60 s

    def _ensure_safety_thread(self, name, target):
        threads = self.__dict__.setdefault("_safety_threads", {})
        t = threads.get(name)
        if t is not None and t.is_alive():
            return t
        t = threading.Thread(target=target, daemon=True, name=name)
        threads[name] = t
        t.start()
        return t

    def _start_safety_threads(self):
        self._ensure_safety_thread("RoofStatusPoller", self._roof_status_loop)
        self._ensure_safety_thread("RainPoller", self._rain_loop)
        self._ensure_safety_thread("SafetyMonitor", self._safety_monitor_loop)

    def _safety_monitor_loop(self):
        """SafetyMonitor thread: during-fire roof check + over-temperature check, 1 s"""
        stop = self._safety_stop
        while not stop.wait(1.0):
            try:
                self._monitor_roof_during_fire()
            except Exception as e:
                self.log(f"Roof monitor error: {e}")
            try:
                self._temp_monitor_tick()
            except Exception as e:
                self.log(f"Temp monitor error: {e}")

    def _ui_call(self, fn, *args, **kwargs):
        try:
            self.after(0, lambda: fn(*args, **kwargs))
        except Exception:
            pass

    def _show_overheat_popup_dual(self, triggered_by: str, trig_val: float, trig_max: float,
                                   other_val, other_max: float):
        """แสดง popup เตือนร้อนเกิน พร้อมแสดงค่าทั้ง DTEMF และ LTEMF"""
        other_name = "LTEMF" if triggered_by == "DTEMF" else "DTEMF"

        if getattr(self, "overheat_win", None) is None or not self.overheat_win.winfo_exists():
            self.overheat_win = tk.Toplevel(self)
            self.overheat_win.title("Overheat Warning")
            self.overheat_win.attributes("-topmost", True)
            self.overheat_win.geometry("400x220+120+120")
            self.overheat_win.resizable(False, False)

            frm = tk.Frame(self.overheat_win, bg="#8B0000", padx=14, pady=14)
            frm.pack(fill="both", expand=True)

            self.lbl_over_title = tk.Label(
                frm, text="⚠  Laser temperature exceeded limit!",
                font=("Segoe UI", 13, "bold"), fg="white", bg="#8B0000")
            self.lbl_over_title.pack(anchor="w")

            self.lbl_over_trig = tk.Label(
                frm, text="", font=("Consolas", 22, "bold"),
                fg="#FFD700", bg="#8B0000")
            self.lbl_over_trig.pack(anchor="center", pady=(6, 2))

            self.lbl_over_other = tk.Label(
                frm, text="", font=("Consolas", 14),
                fg="#FFB3B3", bg="#8B0000")
            self.lbl_over_other.pack(anchor="center", pady=(0, 6))

            self.lbl_over_hint = tk.Label(
                frm,
                text="STANDBY sent automatically.\nWindow closes when temperature drops below Max.",
                font=("Segoe UI", 9), fg="white", bg="#8B0000", justify="left")
            self.lbl_over_hint.pack(anchor="w")

            tk.Button(frm, text="Close", command=self._hide_overheat_popup,
                      cursor="hand2").pack(anchor="e", pady=(8, 0))

        # อัปเดตค่า
        try:
            self.lbl_over_trig.config(
                text=f"{triggered_by}: {trig_val:.2f} °C  (Max {trig_max:.2f} °C)  ← TRIGGERED")
            other_text = (f"{other_name}: {other_val:.2f} °C  (Max {other_max:.2f} °C)"
                          if other_val is not None else f"{other_name}: N/A")
            self.lbl_over_other.config(text=other_text)
        except Exception:
            pass

        try:
            self.overheat_win.deiconify()
            self.overheat_win.lift()
            self.overheat_win.attributes("-topmost", True)
        except Exception:
            pass

    def _show_overheat_popup(self, ltemf: float, maxv: float):
        """backward-compat wrapper"""
        self._show_overheat_popup_dual("LTEMF", ltemf, maxv, self.last_dtemf,
                                       self.max_dtemf_var.get())

    def _hide_overheat_popup(self):
        win = getattr(self, "overheat_win", None)
        if win is not None and win.winfo_exists():
            try:
                win.destroy()
            except Exception:
                pass
        self.overheat_win = None

    # ================================================================== #
    #  Rain Sensor – Multitask polling + control logic                    #
    # ================================================================== #

    def _fetch_rain_data(self, timeout: float = 3.0) -> dict | None:
        """GET /api/rain คืน dict หรือ None ถ้าล้มเหลว"""
        import urllib.request
        try:
            url = getattr(self, "rain_api_url", "").strip()
            if not url:
                return None
            req = urllib.request.Request(url, headers={"Accept": "application/json"})
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                raw = resp.read().decode("utf-8", errors="ignore")
                return json.loads(raw)
        except Exception:
            return None

    def _format_rain_timestamp_utc7(self, ts: object) -> str:
        """Format rain API timestamp for display in UTC+7."""
        raw = str(ts or "").strip()
        if not raw:
            return "-"
        try:
            iso = raw.replace("Z", "+00:00")
            dt = datetime.fromisoformat(iso)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=TZ)
            dt = dt.astimezone(TZ)
            return f"{dt.strftime('%Y-%m-%d %H:%M:%S')} (UTC+7)"
        except Exception:
            text = raw[:19].replace("T", " ")
            return f"{text} (UTC+7)" if text else "-"

    def _close_rain_popup(self):
        """ปิดหน้าต่าง 'Rain Detected!' ถ้ายังเปิดค้างอยู่ (main thread)"""
        win = getattr(self, "_rain_popup_win", None)
        if win is not None:
            try:
                if win.winfo_exists():
                    win.destroy()
            except Exception:
                pass
        self._rain_popup_win = None

    def _apply_rain_enabled(self, enabled: bool):
        """เปิด/ปิด Rain Sensor – เรียกได้จาก main thread เท่านั้น"""
        self.rain_enabled = enabled
        # sync ทั้งสอง checkbox (Main + Settings) ให้ตรงกัน
        try:
            self.rain_enabled_var.set(enabled)
        except Exception:
            pass

        if enabled:
            # เริ่ม poll ใหม่ถ้าหยุดอยู่
            self._rain_poll_stop = False
            self._rain_poll_inflight = False
            self._rain_last_ok_ts = None
            self._rain_fail_count = 0
            self._poll_rain_sensor()          # make sure the RainPoller thread runs
            self.log("🌧 Rain Sensor: ENABLED")
            # คืนสถานะ UI
            self._show_rain_na()
        else:
            # หยุด poll
            self._rain_poll_stop = True
            self._rain_is_raining = False
            # ปิดหน้าต่าง Rain popup ที่อาจค้างอยู่
            self._close_rain_popup()
            # แสดง UI ว่าปิดอยู่
            try:
                self.rain_status_var.set("Disabled")
                self.rain_status_lbl.configure(foreground="gray")
                self.rain_online_var.set("-")
                self.rain_online_lbl.configure(foreground="gray")
                self.rain_intensity_var.set("-")
                self.rain_total_var.set("-")
                self.rain_ts_var.set("-")
            except Exception:
                pass
            self.log("🌧 Rain Sensor: DISABLED")

    def _poll_rain_sensor(self):
        """เริ่ม RainPoller thread (ถ้ายังไม่รัน) — ไม่ผูกกับ UI thread"""
        self._ensure_safety_thread("RainPoller", self._rain_loop)

    def _rain_loop(self):
        """RainPoller thread: อ่าน rain API ทุก rain_poll_interval วินาที"""
        stop = self._safety_stop
        while not stop.is_set():
            if getattr(self, "rain_enabled", True) and not getattr(self, "_rain_poll_stop", False):
                try:
                    self._rain_poll_once()
                except Exception:
                    pass
            stop.wait(max(1, int(getattr(self, "rain_poll_interval", 1))))

    def _rain_poll_once(self):
        """อ่าน rain API หนึ่งครั้ง (บน RainPoller thread)
        เจอฝนใหม่ → สั่ง safety actions บน thread นี้ทันที (หยุดโปรแกรม/STANDBY/ปิดหลังคา)
        ไม่ต้องรอ UI thread; API ล้มเหลว → คงค่าล่าสุดไว้ใน grace period ก่อนแสดง N/A"""
        RAIN_STALE_SEC = float(getattr(self, "rain_stale_sec", 10.0))
        timeout = float(getattr(self, "rain_api_timeout", 2.5))
        data = self._fetch_rain_data(timeout=timeout)
        if data and data.get("ok"):
            api_raining = bool(data.get("is_raining", False))
            online     = bool(data.get("online", False))
            intensity  = float((data.get("intensity") or {}).get("value", 0.0))
            total      = float(((data.get("accumulation") or {}).get("total") or {}).get("value", 0.0))
            ts         = self._format_rain_timestamp_utc7(data.get("timestamp", ""))

            # final decision = API flag OR app-side intensity override
            is_raining = self._decide_raining(api_raining, intensity)

            prev_raining = getattr(self, "_rain_is_raining", False)

            # บันทึกเวลาเห็นฝนล่าสุด (รีเซ็ตตัวนับ "แห้งต่อเนื่อง" ของ auto-restart)
            if is_raining:
                self._rain_last_wet_ts = time.monotonic()

            self._rain_is_raining = is_raining
            self._rain_online     = online
            self._rain_intensity  = intensity
            self._rain_total      = total
            self._rain_last_ts    = ts
            self._rain_last_ok_ts = time.monotonic()
            self._rain_fail_count = 0

            self.after(0, lambda r=is_raining, i=intensity, t=total, s=ts, o=online:
                       self._update_rain_ui(r, i, t, s, stale=False, online=o))

            if is_raining and not prev_raining:
                self._on_rain_started()
        else:
            self._rain_fail_count = getattr(self, "_rain_fail_count", 0) + 1
            last_ok = getattr(self, "_rain_last_ok_ts", None)
            age = (time.monotonic() - last_ok) if last_ok is not None else float("inf")
            if last_ok is None or age > RAIN_STALE_SEC:
                self.after(0, self._show_rain_na)
            else:
                r = getattr(self, "_rain_is_raining", False)
                i = getattr(self, "_rain_intensity",  0.0)
                t = getattr(self, "_rain_total",       0.0)
                s_ = getattr(self, "_rain_last_ts",    "-")
                o = getattr(self, "_rain_online",     False)
                self.after(0, lambda r=r, i=i, t=t, s=s_, o=o:
                           self._update_rain_ui(r, i, t, s, stale=True, online=o))

    def _show_rain_na(self):
        """แสดง N/A เมื่อข้อมูลขาดหายเกิน grace period"""
        try:
            self.rain_status_var.set("Rain: N/A")
            self.rain_status_lbl.configure(foreground="gray")
            self.rain_online_var.set("\U0001f534 Offline")
            self.rain_online_lbl.configure(foreground="red")
            self.rain_intensity_var.set("-")
            self.rain_total_var.set("-")
            self.rain_ts_var.set("-")
        except Exception:
            pass

    def _update_rain_ui(self, is_raining: bool, intensity: float, total: float,
                        ts: str, stale: bool = False, online: bool = True):
        """อัปเดต Rain Sensor labels – เรียกจาก main thread เท่านั้น
        stale=True  → ยังแสดงค่าล่าสุด + ↻ (กำลัง retry)
        stale=False → ข้อมูลสด
        online      → สถานะ online/offline ของ sensor (จากฟิลด์ "online" ใน API)
        """
        try:
            retry_mark = " ↻" if stale else ""
            if is_raining:
                self.rain_status_var.set("\U0001f327 RAINING" + retry_mark)
                self.rain_status_lbl.configure(foreground="#2255cc" if stale else "blue")
            else:
                self.rain_status_var.set("\u2600 No Rain" + retry_mark)
                self.rain_status_lbl.configure(foreground="#448844" if stale else "green")
            # Sensor online/offline indicator (จากฟิลด์ "online" ใน API)
            try:
                if online:
                    self.rain_online_var.set("\U0001f7e2 Online" + retry_mark)
                    self.rain_online_lbl.configure(foreground="#448844" if stale else "green")
                else:
                    self.rain_online_var.set("\U0001f534 Offline" + retry_mark)
                    self.rain_online_lbl.configure(foreground="red")
            except Exception:
                pass
            self.rain_intensity_var.set(f"{intensity:.1f} mm/hr")
            self.rain_total_var.set(f"{total:.1f} mm")
            ts_text = ts + (" (retrying...)" if stale else "")
            try:
                self.rain_ts_var.set(ts_text)
            except Exception:
                pass
        except Exception:
            pass
    # ================================================================== #
    #  Temp & RH Sensor – polling + UI update                            #
    # ================================================================== #

    def _apply_sensor_enabled(self, enabled: bool):
        """เปิด/ปิด Temp & RH Sensor – เรียกจาก main thread เท่านั้น"""
        self.sensor_enabled = enabled
        try:
            self.sensor_enabled_var.set(enabled)
        except Exception:
            pass

        if enabled:
            self._sensor_poll_stop     = False
            self._sensor_poll_inflight = False
            self._sensor_last_ok_ts    = None
            interval_ms = max(1, int(getattr(self, "sensor_poll_interval", 5))) * 1000
            self.after(interval_ms, self._poll_sensor)
            self.log("🌡 Temp/RH Sensor: ENABLED")
            self._show_sensor_na()
        else:
            self._sensor_poll_stop = True
            for v in (self.sensor_in_temp_var, self.sensor_in_humi_var, self.sensor_in_dew_var,
                      self.sensor_out_temp_var, self.sensor_out_humi_var, self.sensor_out_dew_var,
                      self.sensor_ts_var):
                try: v.set("-")
                except Exception: pass
            self.log("🌡 Temp/RH Sensor: DISABLED")

    def _sensor_csv_values(self):
        """ค่าล่าสุดของ Temp & RH Sensor สำหรับเขียนลง CSV
        คืน (In_Temp, In_RH, Out_Temp, Out_RH) เป็นสตริง
        - ว่าง ("") ถ้าปิดเซ็นเซอร์ หรือข้อมูลไม่สด (stale)
        """
        empty = ("", "", "", "")
        if not getattr(self, "sensor_enabled", True):
            return empty
        ts = getattr(self, "_sensor_last_ok_ts", None)
        stale = float(getattr(self, "_sensor_stale_sec", 30.0))
        if ts is None or (time.monotonic() - ts) > stale:
            return empty
        try:
            return (
                f"{float(self._sensor_in_temp):.1f}",
                f"{float(self._sensor_in_humi):.1f}",
                f"{float(self._sensor_out_temp):.1f}",
                f"{float(self._sensor_out_humi):.1f}",
            )
        except Exception:
            return empty

    def _fetch_sensor_data(self, timeout: float = 5.0) -> dict | None:
        """GET /api/sensor คืน dict หรือ None"""
        import urllib.request
        try:
            url = getattr(self, "sensor_api_url", "").strip()
            if not url:
                return None
            req = urllib.request.Request(url, headers={"Accept": "application/json"})
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return json.loads(resp.read().decode("utf-8", errors="ignore"))
        except Exception:
            return None

    def _poll_sensor(self):
        """เรียกทุก N วินาที – ไม่บล็อก UI"""
        if not getattr(self, "sensor_enabled", True):
            return
        if getattr(self, "_sensor_poll_stop", False):
            return
        if getattr(self, "_sensor_poll_inflight", False):
            interval_ms = max(1, int(getattr(self, "sensor_poll_interval", 5))) * 1000
            self.after(interval_ms, self._poll_sensor)
            return

        self._sensor_poll_inflight = True
        stale_sec = float(getattr(self, "_sensor_stale_sec", 30.0))
        tout = float(getattr(self, "sensor_api_timeout", 5.0))

        def worker():
            data = self._fetch_sensor_data(timeout=tout)
            try:
                if data and data.get("ok"):
                    indoor  = data.get("indoor", {})  or {}
                    outdoor = data.get("outdoor", {}) or {}

                    it = float(indoor.get("temp",     0.0))
                    ih = float(indoor.get("humi",     0.0))
                    id_ = float(indoor.get("dewpoint", 0.0))
                    ot = float(outdoor.get("temp",     0.0))
                    oh = float(outdoor.get("humi",     0.0))
                    od = float(outdoor.get("dewpoint", 0.0))
                    ts = datetime.now(TZ).strftime("%Y-%m-%d %H:%M:%S")

                    self._sensor_in_temp  = it;  self._sensor_in_humi  = ih;  self._sensor_in_dew  = id_
                    self._sensor_out_temp = ot;  self._sensor_out_humi = oh;  self._sensor_out_dew = od
                    self._sensor_last_ok_ts = time.monotonic()

                    self.after(0, lambda: self._update_sensor_ui(
                        it, ih, id_, ot, oh, od, ts, stale=False))
                else:
                    age = (time.monotonic() - self._sensor_last_ok_ts)                           if self._sensor_last_ok_ts is not None else float("inf")
                    if self._sensor_last_ok_ts is None or age > stale_sec:
                        self.after(0, self._show_sensor_na)
                    else:
                        ts = datetime.now(TZ).strftime("%Y-%m-%d %H:%M:%S")
                        it  = getattr(self, "_sensor_in_temp",  0.0)
                        ih  = getattr(self, "_sensor_in_humi",  0.0)
                        id_ = getattr(self, "_sensor_in_dew",   0.0)
                        ot  = getattr(self, "_sensor_out_temp", 0.0)
                        oh  = getattr(self, "_sensor_out_humi", 0.0)
                        od  = getattr(self, "_sensor_out_dew",  0.0)
                        self.after(0, lambda: self._update_sensor_ui(
                            it, ih, id_, ot, oh, od, ts, stale=True))
            except Exception:
                pass
            finally:
                self._sensor_poll_inflight = False

        threading.Thread(target=worker, daemon=True, name="SensorPollThread").start()
        interval_ms = max(1, int(getattr(self, "sensor_poll_interval", 5))) * 1000
        self.after(interval_ms, self._poll_sensor)

    def _update_sensor_ui(self, it: float, ih: float, id_: float,
                           ot: float, oh: float, od: float,
                           ts: str, stale: bool = False):
        """อัปเดต Temp/RH labels – main thread เท่านั้น"""
        retry = " ↻" if stale else ""
        try:
            self.sensor_in_temp_var.set(f"{it:.1f}°C")
            self.sensor_in_humi_var.set(f"{ih:.1f}%")
            self.sensor_in_dew_var.set(f"{id_:.1f}°C")
            self.sensor_out_temp_var.set(f"{ot:.1f}°C")
            self.sensor_out_humi_var.set(f"{oh:.1f}%")
            self.sensor_out_dew_var.set(f"{od:.1f}°C")
            self.sensor_ts_var.set(ts + (" (retrying...)" if stale else ""))
        except Exception:
            pass

    def _show_sensor_na(self):
        """แสดง N/A เมื่อเกิน stale threshold"""
        try:
            for v in (self.sensor_in_temp_var, self.sensor_in_humi_var, self.sensor_in_dew_var,
                      self.sensor_out_temp_var, self.sensor_out_humi_var, self.sensor_out_dew_var):
                v.set("N/A")
            self.sensor_ts_var.set("N/A")
        except Exception:
            pass

    # ------------------------------------------------------------------ #
    #  Weather Station (CR300) polling                                     #
    # ------------------------------------------------------------------ #
    def _weather_url(self, path: str) -> str:
        """ประกอบ URL จาก base + stream path

        รองรับได้ทั้ง:
          - วาง base เปล่า      : http://host:8000/api/cr300  หรือ  http://host:8000
          - วาง endpoint เต็ม   : http://host:8000/live  หรือ  .../api/cr300/latest
        ถ้า base ลงท้ายด้วย /live หรือ /latest อยู่แล้ว จะตัดออกก่อนแล้วต่อ stream ที่เลือก
        จึงไม่เกิด .../live/live
        """
        base = (getattr(self, "weather_api_base", "") or "").strip().rstrip("/")
        if not base:
            return ""
        low = base.lower()
        for suf in ("/live", "/latest"):
            if low.endswith(suf):
                base = base[: -len(suf)].rstrip("/")
                break
        return f"{base}/{path.lstrip('/')}"

    @staticmethod
    def _wx_fmt(val) -> str:
        """จัดรูปค่าให้อ่านง่าย: ตัวเลข → ทศนิยม ≤2 ตำแหน่ง, อื่น ๆ → str"""
        if val is None:
            return "-"
        if isinstance(val, bool):
            return str(int(val))
        if isinstance(val, (int, float)):
            f = float(val)
            if f == int(f):
                return str(int(f))
            return f"{f:.2f}".rstrip("0").rstrip(".")
        s = str(val).strip()
        # ค่าที่มาเป็น string ตัวเลข (เช่นจาก /records)
        try:
            return App._wx_fmt(float(s))
        except Exception:
            return s if s else "-"

    def _fetch_weather(self, stream: str = "live", timeout: float = 5.0) -> dict | None:
        """GET /live หรือ /latest คืน record dict หรือ None (ไม่ raise)"""
        import urllib.request
        path = "live" if stream == "live" else "latest"
        url = self._weather_url(path)
        if not url:
            return None
        try:
            req = urllib.request.Request(url, headers={
                "Accept": "application/json",
                "User-Agent": "LaserControl-Weather",
            })
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                data = json.loads(resp.read().decode("utf-8", errors="ignore"))
            # /live, /latest คืน {station, RecNbr, time_local, fields:{...}}
            # ต้องมี fields ถึงถือว่าใช้ได้ (503 = {"ok": false, ...})
            if isinstance(data, dict) and data.get("fields") is not None:
                return data
            return None
        except Exception:
            return None

    def _poll_weather(self):
        """ดึงค่า Weather Station ทุก N วินาที — ไม่บล็อก UI (worker thread)"""
        if not getattr(self, "weather_enabled", True):
            return
        if getattr(self, "_weather_poll_stop", False):
            return
        interval_ms = max(5, int(getattr(self, "weather_poll_interval", 60))) * 1000
        if getattr(self, "_weather_poll_inflight", False):
            self.after(interval_ms, self._poll_weather)
            return

        self._weather_poll_inflight = True
        stream = (getattr(self, "weather_stream", "live") or "live")
        tout   = float(getattr(self, "weather_api_timeout", 5.0))
        stale  = float(getattr(self, "weather_stale_sec", 180.0))

        def worker():
            rec = self._fetch_weather(stream, timeout=tout)
            try:
                if rec:
                    self._weather_last_ok_ts = time.monotonic()
                    ts = datetime.now(TZ).strftime("%Y-%m-%d %H:%M:%S")
                    self.after(0, lambda r=rec, t=ts, s=stream:
                               self._update_weather_ui(r, t, s))
                else:
                    last = self._weather_last_ok_ts
                    age = (time.monotonic() - last) if last is not None else float("inf")
                    if last is None or age > stale:
                        self.after(0, self._show_weather_na)
                    # ถ้ายังไม่ stale → คงค่าเดิมไว้ (แค่ไม่มี record ใหม่รอบนี้)
            except Exception:
                pass
            finally:
                self._weather_poll_inflight = False

        threading.Thread(target=worker, daemon=True, name="WeatherPollThread").start()
        self.after(interval_ms, self._poll_weather)

    def _apply_weather_record(self, rec: dict) -> int:
        """อัปเดต self._wx_vars จาก record (main thread) คืนจำนวน field ที่เซ็ต"""
        if not isinstance(rec, dict):
            return 0
        n = 0
        recnum = rec.get("RecNbr", rec.get("RecNum"))
        if recnum is not None:
            self._wx_vars["RecNum"].set(str(recnum)); n += 1
        tstamp = rec.get("time_local") or rec.get("TimeStamp")
        if tstamp:
            self._wx_vars["TimeStamp"].set(str(tstamp)); n += 1
        fields = rec.get("fields")
        if not isinstance(fields, dict):
            skip = {"fields", "station", "RecNbr", "RecNum", "time_local", "TimeStamp", "ok", "error"}
            fields = {k: v for k, v in rec.items() if k not in skip}
        alias = getattr(self, "_WX_API_ALIAS", {})
        for k, val in fields.items():
            key = k if k in self._wx_vars else alias.get(k)
            if key and key in self._wx_vars:
                self._wx_vars[key].set(self._wx_fmt(val)); n += 1
        return n

    @staticmethod
    def _parse_wx_time(s):
        """'2026-11-30 15:11:36' (Asia/Bangkok) -> aware datetime, or None"""
        try:
            txt = str(s or "").strip().replace(" ", "T")
            if not txt:
                return None
            dt = datetime.fromisoformat(txt)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=TZ)
            return dt
        except Exception:
            return None

    def _weather_stale_threshold(self, stream: str) -> float:
        thr = max(30.0, float(getattr(self, "weather_stale_sec", 180.0)))
        if stream == "averaged":
            thr = max(thr, 7200.0)      # averaged stream is hourly
        return thr

    def _weather_check_stale(self, rec: dict, stream: str, now_dt, now_mono: float):
        """คืน (stale, reason) — ดูจากตัวข้อมูล ไม่ใช่แค่ว่า API ตอบได้
          1) RecNbr ไม่เปลี่ยนนานเกิน threshold  (ไม่ขึ้นกับนาฬิกา CR300)
          2) time_local ของ record เก่ากว่า max(threshold, 10 นาที)  (กันนาฬิกาคลาดเล็กน้อย)
        """
        thr = self._weather_stale_threshold(stream)
        recnbr = rec.get("RecNbr", rec.get("RecNum"))
        if recnbr != self._wx_last_recnbr or self._wx_recnbr_since is None:
            self._wx_last_recnbr = recnbr
            self._wx_recnbr_since = now_mono
        unchanged = now_mono - self._wx_recnbr_since
        if recnbr is not None and unchanged > thr:
            return True, f"record #{recnbr} unchanged for {int(unchanged // 60)} min"
        t = self._parse_wx_time(rec.get("time_local") or rec.get("TimeStamp"))
        if t is not None:
            age = (now_dt - t).total_seconds()
            if age > max(thr, 600.0):
                if age >= 86400:
                    age_txt = f"{age / 86400:.1f} days"
                elif age >= 3600:
                    age_txt = f"{age / 3600:.1f} h"
                else:
                    age_txt = f"{int(age // 60)} min"
                return True, f"latest record is {age_txt} old"
        return False, ""

    def _update_weather_ui(self, rec: dict, ts: str, stream: str = "live"):
        """อัปเดตการ์ด Weather Station (main thread เท่านั้น)
        API ตอบได้แต่ข้อมูลไม่อัปเดต → 'Stale' + ล้างค่า (ไม่ให้ค่าค้างดูเหมือนข้อมูลสด
        และไม่ให้ Data Logger บันทึกค่าค้างลงคอลัมน์ WX_)"""
        try:
            stale, reason = self._weather_check_stale(
                rec, stream, datetime.now(TZ), time.monotonic())
            data_time = str(rec.get("time_local") or rec.get("TimeStamp") or "").strip()
            if stale:
                for k in self._WX_FIELDS:
                    self._wx_vars[k].set("-")
                self._wx_status_var.set("Stale (no new data)")
                try:
                    self._wx_status_lbl.config(foreground="#c26100")   # ส้ม
                except Exception:
                    pass
                self._wx_ts_var.set(f"{data_time or '-'}  —  {reason}")
                if not self._weather_stale:
                    self.log(f"Weather Station: data STALE — {reason} "
                             f"(last record {data_time or '-'}); values cleared")
            else:
                self._apply_weather_record(rec)
                self._wx_status_var.set(f"Online ({stream})")
                try:
                    self._wx_status_lbl.config(foreground="#1a7f37")   # เขียว
                except Exception:
                    pass
                # แสดงเวลาของ "ข้อมูล" (ไม่ใช่เวลาที่แอปไปดึง)
                self._wx_ts_var.set(data_time or ts)
                if self._weather_stale:
                    self.log(f"Weather Station: data updating again (record {data_time})")
            self._weather_stale = stale
        except Exception:
            pass

    def _show_weather_na(self):
        """แสดงสถานะ Offline/N/A เมื่ออ่านค่าไม่ได้นานเกิน stale"""
        try:
            for k in self._WX_FIELDS:
                self._wx_vars[k].set("-")
            self._wx_status_var.set("Offline")
            try:
                self._wx_status_lbl.config(foreground="gray")
            except Exception:
                pass
            self._wx_ts_var.set("N/A")
        except Exception:
            pass

    def _apply_weather_enabled(self, enabled: bool):
        """เปิด/ปิด Weather Station polling"""
        self.weather_enabled = bool(enabled)
        if enabled:
            self._weather_poll_stop = False
            self._weather_poll_inflight = False
            self.after(200, self._poll_weather)
        else:
            self._weather_poll_stop = True
            self._show_weather_na()

    def _on_rain_started(self):
        """
        เรียกเมื่อตรวจพบฝนใหม่ (เปลี่ยนจาก False → True):
          1. STOP โปรแกรมตั้งเวลาทุกโปรแกรมที่กำลังรัน (เปลี่ยนจาก pause → stop)
             เหตุผล: pause ไม่ได้หยุด FireRestScheduler รอบปัจจุบัน มันจึงยังยิง on_fire
             ต่อ → _guard_fire_by_roof เจอหลังคาปิด(เพราะฝน) → เด้ง popup block ซ้ำๆ
             การ stop จะ set oneshot_stop ทำให้ scheduler หยุดจริง ไม่มี popup อีก
          2. ถ้าหลังคาเปิดอยู่ → ปิดหลังคาทันที
        ผู้ใช้ต้องกด Start เองอีกครั้งหลังฝนหยุด (ไม่ resume อัตโนมัติ)
        """
        # Cooldown กัน popup ซ้ำซ้อน:
        # sensor RG-15 อาจรายงาน is_raining กระตุก True→False→True ซ้ำๆ ทุกนาที
        # ทำให้ popup โผล่ทับกันจนค้าง — ใช้ time-based cooldown แทน bool flag
        now_mono = time.monotonic()
        cooldown = getattr(self, "_RAIN_POPUP_COOLDOWN", 300.0)
        last_popup = getattr(self, "_rain_popup_ts", 0.0)
        if now_mono - last_popup < cooldown:
            # อยู่ใน cooldown → ทำ safety actions ต่อ แต่ไม่แสดง popup
            self.log(f"🌧 Rain re-detected (popup suppressed, cooldown {cooldown:.0f}s)")
        else:
            self._rain_popup_ts = now_mono  # บันทึกเวลาที่จะแสดง popup

        self.log("🌧 Rain detected! Stopping all scheduled programs & closing roof if open.")

        # บันทึกเวลาที่เห็นฝน (ใช้จับ "แห้งต่อเนื่อง N min" สำหรับ auto-restart)
        self._rain_last_wet_ts = now_mono

        # 1. STOP ทุกโปรแกรมที่กำลังรัน
        # ใช้ _batch_stopping เพื่อไม่ให้ stop_program แต่ละตัวสั่งปิดหลังคาซ้ำ (ปิดเองด้านล่าง)
        stopped_now = []
        with self._ctl_lock():
            self._batch_stopping = True
            try:
                for idx, v in list(enumerate(self.programs)):
                    if v.get("runner") and v["runner"].is_alive():
                        self._sched_log(idx, "⛔ Stopped by Rain Sensor")
                        stopped_now.append(idx)
                        try:
                            self.stop_program(idx)
                        except Exception as e:
                            self._sched_log(idx, f"rain stop error: {e}")
                        try:
                            self.after(0, lambda i=idx: self._ui_update_prog(i, 0, 0, "⛔ Stopped (Rain)"))
                        except Exception:
                            pass
            finally:
                self._batch_stopping = False

        # จำโปรแกรมที่ถูกหยุดเพราะฝน (union กับที่ค้างอยู่) ไว้ให้ auto-restart
        if stopped_now:
            pend = list(getattr(self, "_rain_stopped_programs", []))
            for i in stopped_now:
                if i not in pend:
                    pend.append(i)
            self._rain_stopped_programs = pend
            if getattr(self, "auto_restart_enabled", False):
                mins = int(getattr(self, "auto_restart_delay_min", 30))
                self.log(f"🔁 Auto-restart armed: will start programs {[i+1 for i in pend]} "
                         f"if it stays dry for {mins} min")

        # ยกเลิก delayed roof close ที่ค้างอยู่ (ถ้ามี) — เดี๋ยวจะสั่งปิดเองด้านล่างแล้ว
        try:
            self._cancel_delayed_roof_close()
        except Exception:
            pass

        # หยุดเลเซอร์ถ้ากำลังยิงอยู่ (เผื่อ manual fire ที่ไม่ผูกกับโปรแกรม)
        if getattr(self, "is_firing", False):
            try:
                self.tele_pause_until = time.monotonic() + 1.5
                with self.manual_lock:
                    self.is_firing = False
                self._send("$STANDBY")
                self.log("🌧 Rain: Laser STANDBY sent")
            except Exception as e:
                self.log(f"Rain: STANDBY error: {e}")

        # 2. ปิดหลังคาถ้าเปิดอยู่
        try:
            state = self._get_roof_status_cached()
            if state == "ON":
                self.roof_close(reason="rain detected")
                self.log("🌧 Rain: Roof CLOSE commanded immediately")
        except Exception as e:
            self.log(f"Rain: Roof close error: {e}")

        # แสดง warning ผ่าน main thread (เฉพาะเมื่อไม่อยู่ใน cooldown)
        if now_mono - last_popup >= cooldown:
            now_txt = datetime.now(TZ).strftime("%Y-%m-%d %H:%M:%S")
            self.after(100, lambda t=now_txt: self._show_rain_popup(t))

    # ------------------------------------------------------------------ #
    #  Auto-restart after rain clears (optional feature)                   #
    # ------------------------------------------------------------------ #
    # ------------------------------------------------------------------ #
    #  Keep the PC awake while a scheduled program is running             #
    # ------------------------------------------------------------------ #
    def _set_keep_awake(self, on: bool) -> None:
        """กัน Windows idle-sleep (ไม่บังคับจอเปิด) — ต้องเรียกบน main thread
        (สถานะ ES_CONTINUOUS ผูกกับ thread ที่เรียก และ main thread อยู่ตลอดอายุแอป)"""
        try:
            if not sys.platform.startswith("win"):
                return
            ES_CONTINUOUS = 0x80000000
            ES_SYSTEM_REQUIRED = 0x00000001
            flags = ES_CONTINUOUS | (ES_SYSTEM_REQUIRED if on else 0)
            ctypes.windll.kernel32.SetThreadExecutionState(flags)
            if on != getattr(self, "_keep_awake_on", False):
                self.log("Keep-awake ON: PC will not idle-sleep while a program runs"
                         if on else "Keep-awake OFF: no program running")
            self._keep_awake_on = on
        except Exception:
            pass

    def _keep_awake_tick(self):
        """ทุก 30 วิ: มีโปรแกรมรันอยู่ → กัน sleep, ไม่มี → ปล่อยตามปกติ"""
        if getattr(self, "_keep_awake_stop", False):
            return
        try:
            running = any(bool(v.get("runner")) and v["runner"].is_alive()
                          for v in self.programs)
        except Exception:
            running = False
        if running != getattr(self, "_keep_awake_on", False):
            self._set_keep_awake(running)
        self._keep_awake_after_id = self.after(30000, self._keep_awake_tick)

    def _auto_restart_ready(self, now_mono: float) -> bool:
        """คืน True ถ้าเงื่อนไขพร้อม start โปรแกรมที่ถูกหยุดเพราะฝนกลับมา
        (pure function — ทดสอบได้) เงื่อนไขทั้งหมดต้องจริง:
          - ฟีเจอร์เปิด + มีโปรแกรมค้างรอ restart
          - Laser เชื่อมต่ออยู่ (ไม่งั้น start_program จะเด้ง modal)
          - Rain Sensor เปิด + online + ไม่มีฝนตอนนี้ (ต้องมั่นใจว่าแห้งจริง)
          - แห้งต่อเนื่อง >= auto_restart_delay_min min
        """
        if not getattr(self, "auto_restart_enabled", False):
            return False
        if not getattr(self, "_rain_stopped_programs", None):
            return False
        if not getattr(self, "laser", None):
            return False
        if not getattr(self, "rain_enabled", True):
            return False          # rain sensor ปิด → ยืนยันแห้งไม่ได้ → ไม่ auto start
        if not getattr(self, "_rain_online", False):
            return False          # sensor offline → ยืนยันไม่ได้
        # ❗ ต้องมีข้อมูลฝน 'สด' จริง — กัน auto-start จากค่าค้างเมื่อ rain API ล่ม
        # (ตอน API ล้มเหลว _rain_online/_rain_is_raining ไม่ถูกอัปเดต แต่ _rain_last_ok_ts จะเก่า)
        last_ok = getattr(self, "_rain_last_ok_ts", None)
        fresh = max(float(getattr(self, "rain_stale_sec", 10.0)), 5.0)
        if last_ok is None or (now_mono - last_ok) > fresh:
            return False
        if self.is_raining_now():
            return False
        wet = getattr(self, "_rain_last_wet_ts", None)
        if wet is None:
            return False
        delay_sec = max(1.0, float(getattr(self, "auto_restart_delay_min", 30)) * 60.0)
        return (now_mono - wet) >= delay_sec

    def _auto_restart_tick(self):
        """ตรวจทุก ~15 วิ ว่าควร auto-restart ไหม (main thread)"""
        if getattr(self, "_auto_restart_stop", False):
            return
        try:
            if self._auto_restart_ready(time.monotonic()):
                self._do_auto_restart()
        except Exception as e:
            try:
                self.log(f"auto-restart tick error: {e}")
            except Exception:
                pass
        if not getattr(self, "_auto_restart_stop", False):
            self._auto_restart_after_id = self.after(15000, self._auto_restart_tick)

    def _do_auto_restart(self):
        """start โปรแกรมที่ค้างรอ restart
        เก็บตัวที่ยัง start ไม่ได้ (ถูกปิด Enable / start ถูกปฏิเสธ) ไว้ลองใหม่รอบหน้า
        (ไม่ทิ้ง pending ทั้งก้อน — กันโปรแกรมหายถาวรถ้า start รอบนี้ไม่สำเร็จ)"""
        pending = list(getattr(self, "_rain_stopped_programs", []))
        if not pending:
            return
        mins = int(getattr(self, "auto_restart_delay_min", 30))
        restarted = []
        remaining = []
        self._in_auto_restart = True
        try:
            for idx in pending:
                if not (0 <= idx < len(self.programs)):
                    continue                       # index เพี้ยน → ทิ้ง
                v = self.programs[idx]
                if v.get("runner") and v["runner"].is_alive():
                    continue                       # รันอยู่แล้ว → เอาออกจาก pending
                try:
                    if not v["enabled"].get():
                        remaining.append(idx)      # ถูกปิด Enable → คงไว้ เผื่อเปิดใหม่
                        continue
                except Exception:
                    pass
                try:
                    self.start_program(idx)
                except Exception as e:
                    self._sched_log(idx, f"auto-restart error: {e}")
                    remaining.append(idx)          # start error → คงไว้ลองใหม่
                    continue
                # start_program อาจถูกปฏิเสธเงียบ ๆ (laser หลุด ฯลฯ) → เช็คว่าเริ่มจริง
                if v.get("runner") and v["runner"].is_alive():
                    restarted.append(idx + 1)
                    self._sched_log(idx, f"☀ Auto-restarted (dry for {mins} min)")
                else:
                    remaining.append(idx)          # ไม่ได้เริ่มจริง → คงไว้ลองใหม่
        finally:
            self._in_auto_restart = False
        self._rain_stopped_programs = remaining
        if restarted:
            self.log(f"☀ Stayed dry for {mins} min → auto-starting programs {restarted}")

    def _apply_auto_restart_enabled(self, enabled: bool):
        """เปิด/ปิดฟีเจอร์ auto-restart (tick รันตลอด แต่จะทำงานเฉพาะตอนเปิด)
        idempotent — ทำงาน/log เฉพาะเมื่อสถานะเปลี่ยนจริง (กัน log ซ้ำทุกครั้งที่ Apply)"""
        new = bool(enabled)
        old = bool(getattr(self, "auto_restart_enabled", False))
        self.auto_restart_enabled = new
        if new == old:
            return
        if not new:
            # ปิดฟีเจอร์ → ล้างรายการค้าง (ผู้ใช้ต้อง start เอง)
            self._rain_stopped_programs = []
            self.log("🔁 Auto-restart: disabled")
        else:
            self.log(f"🔁 Auto-restart: enabled (dry wait {int(getattr(self,'auto_restart_delay_min',30))} min)")

    def _show_rain_popup(self, now_txt: str):
        """
        Non-blocking rain warning popup — ไม่ block event loop ต่างจาก messagebox.showwarning
        - Singleton: ถ้า popup เดิมยังเปิดอยู่ → ปิดก่อนแล้วเปิดใหม่ (ไม่ stack)
        - Auto-dismiss หลัง 60 วินาที พร้อม countdown label
        """
        # ปิด popup เก่าถ้ายังมีอยู่
        old = getattr(self, "_rain_popup_win", None)
        if old is not None:
            try:
                if old.winfo_exists():
                    old.destroy()
            except Exception:
                pass
        self._rain_popup_win = None

        win = tk.Toplevel(self)
        self._rain_popup_win = win
        win.title("Rain Detected!")
        win.attributes("-topmost", True)
        win.resizable(False, False)
        win.geometry("420x280+120+120")

        frm = tk.Frame(win, bg="#003080", padx=16, pady=14)
        frm.pack(fill="both", expand=True)

        tk.Label(frm, text="🌧  Rain Detected!",
                 font=("Segoe UI", 14, "bold"), fg="white", bg="#003080"
                 ).pack(anchor="w", pady=(0, 6))

        msg = (
            "Rain sensor detected rainfall.\n"
            "All scheduled programs have been STOPPED.\n"
            "Roof has been closed (if it was open).\n\n"
            f"Detected at: {now_txt} (UTC+7)\n\n"
            "Start the programs again manually after the rain stops."
        )
        tk.Label(frm, text=msg, font=("Segoe UI", 9),
                 fg="white", bg="#003080", justify="left"
                 ).pack(anchor="w")

        _AUTODISMISS = 60  # วินาที
        countdown_var = tk.StringVar(value=f"Auto-close in {_AUTODISMISS}s")
        tk.Label(frm, textvariable=countdown_var,
                 font=("Segoe UI", 8), fg="#aaccff", bg="#003080"
                 ).pack(anchor="e", pady=(8, 0))

        def _close():
            try:
                if win.winfo_exists():
                    win.destroy()
            except Exception:
                pass
            if getattr(self, "_rain_popup_win", None) is win:
                self._rain_popup_win = None

        tk.Button(frm, text="OK", width=10, command=_close,
                  cursor="hand2").pack(anchor="e", pady=(4, 0))

        # countdown tick — ทำงานผ่าน after() ไม่ block event loop
        remaining = [_AUTODISMISS]
        def _tick():
            try:
                if not win.winfo_exists():
                    return
                remaining[0] -= 1
                if remaining[0] <= 0:
                    _close()
                    return
                countdown_var.set(f"Auto-close in {remaining[0]}s")
                win.after(1000, _tick)
            except Exception:
                pass
        win.after(1000, _tick)

        win.protocol("WM_DELETE_WINDOW", _close)

    def _decide_raining(self, api_is_raining: bool, intensity: float) -> bool:
        """ตัดสินสถานะฝนสุดท้ายที่แอปใช้ ตามโหมดที่เลือก (pure, ทดสอบได้)
          mode "api"       -> ใช้ค่า is_raining จาก API อย่างเดียว
          mode "intensity" -> ฝนตกเมื่อ intensity >= threshold (ไม่สน is_raining)
          mode "either"    -> ฝนตกเมื่อเข้าเงื่อนไขใดเงื่อนไขหนึ่ง
        threshold ต้อง > 0 จึงจะใช้เงื่อนไข intensity ได้ (0 = ปิด)
        """
        mode = str(getattr(self, "rain_decision_mode", "api") or "api")
        api_r = bool(api_is_raining)
        over_thr = False
        try:
            thr = float(getattr(self, "rain_intensity_threshold", 0.0))
            over_thr = (thr > 0.0 and float(intensity) >= thr)
        except Exception:
            over_thr = False
        if mode == "intensity":
            return over_thr
        if mode == "either":
            return api_r or over_thr
        return api_r   # default: "api"

    def is_raining_now(self) -> bool:
        """Helper – คืน True ถ้าเซ็นเซอร์รายงานว่ามีฝน และ Rain Sensor เปิดอยู่"""
        if not getattr(self, "rain_enabled", True):
            return False
        return bool(getattr(self, "_rain_is_raining", False))

    # # ---------- Roof/Limit status via API ----------
    def _fetch_limit_state(self, timeout=2.0) -> str:
        """GET limit/status แล้วคืนค่า 'ON'/'OFF' หรือ 'N/A' (ย้ายไป LimitStatusClient)"""
        try:
            return self.limit_client.fetch_state(timeout=timeout)
        except Exception:
            return "N/A"

    def _apply_roof_status(self, state: str):
        # โชว์ตรงตำแหน่ง Status: ... ในกล่อง Control Sliding Roof
        self.roof_status_var.set(state)
        # ทำสีให้อ่านง่าย
        if state == "ON":
            self.roof_status_lbl.configure(foreground="green")
        elif state == "OFF":
            self.roof_status_lbl.configure(foreground="red")
        else:
            self.roof_status_lbl.configure(foreground="gray")

    def _poll_roof_status(self):
        """เริ่ม RoofStatusPoller thread (ถ้ายังไม่รัน) — ไม่ผูกกับ UI thread"""
        self._ensure_safety_thread("RoofStatusPoller", self._roof_status_loop)

    def _roof_status_loop(self):
        """RoofStatusPoller thread: อ่าน limit/status วนไป
        (2 วินาที; fail ซ้ำ backoff 4 → 8 → สูงสุด 20 วินาที)"""
        stop = self._safety_stop
        while not stop.is_set():
            if getattr(self, "_roof_poll_stop", False):
                stop.wait(1.0)
                continue
            try:
                state = self.limit_client.fetch_state(timeout=3.0)
            except Exception:
                state = "N/A"
            self._on_roof_state(state)
            fail = int(getattr(self, "_limit_fail_count", 0))
            stop.wait(min(2.0 * (2 ** fail), 20.0))

    def _on_roof_state(self, state: str):
        self._roof_state_cached = state
        self._roof_state_ts = time.monotonic()
        self.after(0, lambda s=state: self._apply_roof_status(s))
        if state != "N/A":
            self._limit_fail_count = 0
        else:
            self._limit_fail_count = min(int(getattr(self, "_limit_fail_count", 0)) + 1, 10)

    def _check_roof_status_now(self):
        # state = self._fetch_limit_state()
        state = self._get_roof_status_cached()
        self._apply_roof_status(state)
        # ถ้ามี logger ในแอป
        if hasattr(self, "log"):
            self.log(f"SlidingRoof Status = {state}")

    def _is_safety_fire_enabled(self) -> bool:
        """แหล่งเดียวของสถานะ Safety Fire (checkbox เป็นตัวจริง) — อ่านได้ทุก thread"""
        v = self._cv("safety_fire_enabled", "safety_fire_enabled_var", None)
        if v is not None:
            try:
                return bool(v)
            except Exception:
                pass
        return bool(self.__dict__.get("safety_fire_enabled", True))

    def _guard_fire_by_roof(self, timeout=1.5) -> bool:
        """คืน True ถ้ายิงได้ (Roof = ON), คืน False ถ้ายิงไม่ได้ (เตือนผ่าน main thread)"""
        if not self._is_safety_fire_enabled():
            return True
        try:
            # state = self._fetch_limit_state(timeout=timeout)  # "ON"/"OFF"/"N/A"
            state = self._get_roof_status_cached()
        except Exception:
            state = "N/A"

        if state != "ON":
            # อัปเดต label สี/ข้อความ (ทำได้จาก thread ไหนก็ได้ แต่ให้ชัวร์เรียกผ่าน after)
            try:
                self.after(0, lambda s=state: self._apply_roof_status(s))
            except Exception:
                pass

            # ขณะฝนตก หลังคาถูกปิดโดยตั้งใจอยู่แล้ว → ไม่ต้องเด้ง popup รบกวน
            # (โปรแกรมกำลังถูกสั่งหยุดจาก _on_rain_started อยู่แล้ว)
            if self.is_raining_now():
                self.log(f"Fire blocked: Roof {state} while raining (popup suppressed)")
                return False

            # เตือนผ่าน main thread — ใช้ popup non-blocking (ไม่บล็อก event loop)
            try:
                self.after(0, lambda s=state: self._show_roof_popup(
                    "Laser firing is blocked.\nRoof status (DI1) = %s.\n\n"
                    "Please open the roof (Roof = ON)." % s))
            except Exception:
                pass

            return False

        return True
  
    def _safe_fire(self) -> bool:
        # """เรียกยิงแบบมีการ์ด ตรวจ Roof ก่อนเสมอ"""
        if not self._guard_fire_by_roof():
            return False
        try:
            self._send("$FIRE")  # ← ตรงนี้คือคำสั่งยิงเลเซอร์เดิมของคุณ
            return True
        except Exception as e:
            self._notify("Fire Error", f"Fire command failed:\n{e}")
            return False

    def _wait_roof_on(self, timeout: float = 12.0, interval: float = 0.5) -> bool:
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            state = self._get_roof_status_cached()   # ใช้ cache แทนยิง API
            last = state
            if state == "ON":
                self.after(0, lambda s=state: self._apply_roof_status(s))
                return True
            time.sleep(interval)

        self.after(0, lambda s=(last or "N/A"): self._apply_roof_status(s))
        return False

    def _monitor_roof_during_fire(self):
        """ตรวจหนึ่งรอบ — เรียกทุก 1 วินาทีจาก SafetyMonitor thread (ไม่ผูกกับ UI thread)
        หลังคาปิด หรืออ่านสถานะไม่ได้นานเกิน grace ขณะยิง → STANDBY ทันที"""
        try:
            if not getattr(self, "is_firing", False):
                return
            if not self._is_safety_fire_enabled():
                return

            # อ่านจาก cache เท่านั้น (ห้ามยิง API ตรง)
            state = self._get_roof_status_cached()

            # อ่านสถานะหลังคาไม่ได้ต่อเนื่องนานเกินกำหนด → ถือว่าไม่ปลอดภัย (fail-safe)
            grace = float(getattr(self, "roof_na_grace_sec", 0.0) or 0.0)
            if state == "N/A" and grace > 0:
                if self._roof_na_since is None:
                    self._roof_na_since = time.monotonic()
                elif (time.monotonic() - self._roof_na_since) >= grace:
                    self._roof_na_since = None
                    state = "OFF"   # บังคับให้เข้าเส้นทางหยุดเลเซอร์ด้านล่าง
                    self.log(
                        f"⚠ Roof status unreadable (N/A) for over {grace:.0f}s during firing → stopping the laser for safety"
                    )
            elif state != "N/A":
                self._roof_na_since = None

            if state == "OFF":
                try:
                    self.tele_pause_until = time.monotonic() + 1.5
                    with self.manual_lock:
                        self.is_firing = False

                    self.after(0, lambda: self._append_status_point(0))
                    self._send("$STANDBY")

                    self.log("⚠ Roof closed during firing → stopping the laser immediately")
                    self.after(
                        0,
                        lambda: self._warn_roof(
                            "Roof Closed!",
                            "Roof closed during laser firing.\nThe laser was stopped immediately for safety.",
                            force=True   # safety alert — ต้องแสดงเสมอ ไม่ติด cooldown
                        )
                    )
                except Exception as e:
                    self.log(f"Error while stopping laser: {e}")
        except Exception as e:
            self.log(f"Roof monitor error: {e}")

    def _get_roof_status_cached(self) -> str:
        """คืนสถานะจาก cache; ถ้า cache เก่าเกินไปให้คืน N/A"""
        try:
            s = str(getattr(self, "_roof_state_cached", "N/A")).strip().upper()
            age = time.monotonic() - float(getattr(self, "_roof_state_ts", 0.0))
            if not s:
                return "N/A"
            # ถ้าไม่อัปเดตเกิน 25 วินาที ให้ถือว่าอ่านไม่ได้
            # (ต้อง >= max backoff 20s + buffer เพื่อไม่ให้ cache expire ก่อน poll ถัดไป)
            if age > 25.0:
                return "N/A"
            return s
        except Exception:
            return "N/A"

    def _show_roof_popup(self, message: str, title: str = "Roof Closed",
                         cooldown_sec: float = 30.0, force: bool = False):
        """เตือนเรื่อง Roof แบบ NON-BLOCKING (singleton + auto-dismiss + cooldown)
        ❗ แทน messagebox.showwarning (modal) ที่บล็อก/ซ้อน event loop — ซึ่งทำให้
        การ poll สถานะหลังคาหยุด cache ค้าง และ prefire/guard ล้มต่อเนื่องเป็น cascade
        ต้องเรียกบน main thread (สร้าง Tk widget)
        force=True : alert ด้านความปลอดภัย (เช่น หลังคาปิดขณะยิง) — ข้าม cooldown เสมอ
        """
        if not self._is_safety_fire_enabled():
            return
        # cooldown กันเด้งถี่ (เช่น ยิงถูกบล็อกทุก 30 min — แต่กันเผื่อ burst)
        # แต่ safety alert (force=True) ต้องแสดงเสมอ ไม่ถูก cooldown ของ popup อื่นกลืน
        now_ts = time.monotonic()
        if not force:
            last = getattr(self, "_roof_popup_ts", 0.0)
            if (now_ts - last) < cooldown_sec:
                self.log("Roof warning suppressed (cooldown)")
                return
        self._roof_popup_ts = now_ts

        # singleton — ปิดอันเก่าก่อน (ไม่ stack)
        old = getattr(self, "_roof_popup_win", None)
        if old is not None:
            try:
                if old.winfo_exists():
                    old.destroy()
            except Exception:
                pass
        self._roof_popup_win = None

        ts_text = datetime.now(TZ).strftime("%Y-%m-%d %H:%M:%S") + " (UTC+7)"
        try:
            win = tk.Toplevel(self)
        except Exception:
            return
        self._roof_popup_win = win
        win.title(title)
        win.attributes("-topmost", True)
        win.resizable(False, False)
        win.geometry("420x210+140+140")

        frm = tk.Frame(win, bg="#7a1f1f", padx=16, pady=14)
        frm.pack(fill="both", expand=True)
        tk.Label(frm, text="⚠  " + title, font=("Segoe UI", 14, "bold"),
                 fg="white", bg="#7a1f1f").pack(anchor="w", pady=(0, 6))
        tk.Label(frm, text=f"{message}\n\nDetected at: {ts_text}",
                 font=("Segoe UI", 9), fg="white", bg="#7a1f1f",
                 justify="left").pack(anchor="w")

        _AUTO = 20
        cv = tk.StringVar(value=f"Auto-close in {_AUTO}s")
        tk.Label(frm, textvariable=cv, font=("Segoe UI", 8),
                 fg="#ffcccc", bg="#7a1f1f").pack(anchor="e", pady=(8, 0))

        def _close():
            try:
                if win.winfo_exists():
                    win.destroy()
            except Exception:
                pass
            if getattr(self, "_roof_popup_win", None) is win:
                self._roof_popup_win = None

        tk.Button(frm, text="OK", width=10, command=_close,
                  cursor="hand2").pack(anchor="e", pady=(4, 0))
        win.protocol("WM_DELETE_WINDOW", _close)

        rem = [_AUTO]
        def _tick():
            try:
                if not win.winfo_exists():
                    return
                rem[0] -= 1
                if rem[0] <= 0:
                    _close()
                    return
                cv.set(f"Auto-close in {rem[0]}s")
                self.after(1000, _tick)
            except Exception:
                pass
        self.after(1000, _tick)

    def _warn_roof(self, title: str, message: str, cooldown_sec: float = 10.0,
                   force: bool = False):
        """เตือนเรื่อง roof — ใช้ popup non-blocking (เดิมใช้ messagebox modal)
        force=True สำหรับ safety alert ที่ต้องแสดงเสมอ (ข้าม cooldown)"""
        self._show_roof_popup(message, title=title, cooldown_sec=cooldown_sec, force=force)

    def _patch_messagebox_with_timestamp(self):
        """Append timestamp to all messageboxes (once)."""
        import tkinter.messagebox as messagebox
        from datetime import datetime

        # กัน patch ซ้ำ
        if getattr(messagebox, "_ts_patched", False):
            return
        messagebox._ts_patched = True

        # เก็บของเดิมไว้
        messagebox._orig_showwarning = messagebox.showwarning
        messagebox._orig_showinfo = messagebox.showinfo
        messagebox._orig_showerror = messagebox.showerror

        def _now_text():
            try:
                tz = getattr(self, "TZ", None)
                dt = datetime.now(tz) if tz else datetime.now()
                s = dt.strftime("%Y-%m-%d %H:%M:%S")
                # ถ้าคุณใช้ TZ = UTC+7 อยู่แล้ว ให้แสดงท้ายด้วย
                if tz:
                    s += " (UTC+7)"
                return s
            except Exception:
                return ""

        def _append_ts(msg: str) -> str:
            # Avoid duplicates: if message already contains "Detected at", do not append.
            if not isinstance(msg, str):
                msg = str(msg)
            if "Detected at:" in msg:
                return msg
            ts = _now_text()
            if not ts:
                return msg
            return f"{msg}\n\nDetected at: {ts}"

        def showwarning(title, message, *args, **kwargs):
            return messagebox._orig_showwarning(title, _append_ts(message), *args, **kwargs)

        def showinfo(title, message, *args, **kwargs):
            return messagebox._orig_showinfo(title, _append_ts(message), *args, **kwargs)

        def showerror(title, message, *args, **kwargs):
            return messagebox._orig_showerror(title, _append_ts(message), *args, **kwargs)

        # override
        messagebox.showwarning = showwarning
        messagebox.showinfo = showinfo
        messagebox.showerror = showerror


if __name__ == "__main__":
    app = App()
    app.mainloop()
