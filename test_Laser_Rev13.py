# test_roof_safety_v4.py
"""
Tests สำหรับบั๊กความปลอดภัยเรื่องหลังคา/เลเซอร์ ใน Laser_Rev13.py

เคสจริงที่เจอ:
  1. ฝนตกระหว่างรอรอบถัดไป → โปรแกรมถูก pause
  2. prefire timer ที่ค้างอยู่พยายามเปิดหลังคา (ถูกบล็อกด้วย rain guard)
  3. ฝนหยุด → ผู้ใช้เปิดหลังคาเองและยิง manual
  4. postrest timer ที่ค้างอยู่สั่ง "ปิดหลังคา" ขณะเลเซอร์ยังยิง → เลเซอร์ไม่ตัด (อันตราย)

รันด้วย: pytest test_roof_safety_v2.py -v
ทดสอบเฉพาะ logic ไม่สร้างหน้าต่าง Tk / ไม่ต่อเลเซอร์จริง
"""
import queue
import threading
import time
import types

import pytest

import Laser_Rev13 as L

App = L.App


class FakeRoofClient:
    """จำลอง SlidingRoofClient — บันทึกว่าถูกสั่งปิด/เปิดกี่ครั้ง"""

    def __init__(self, order=None):
        self.close_calls = 0
        self.open_calls = 0
        self._order = order

    def post_close(self, on_result=None):
        self.close_calls += 1
        if self._order is not None:
            self._order.append("close")

    def post_open(self, on_result=None):
        self.open_calls += 1
        if self._order is not None:
            self._order.append("open")


class FakeLaser:
    """จำลอง LaserClient — บันทึกคำสั่งที่ถูกส่งแบบ sync"""

    def __init__(self, order=None):
        self.sent = []
        self._order = order

    def send_cmd(self, cmd: str) -> str:
        self.sent.append(cmd)
        if self._order is not None:
            self._order.append(cmd)
        return "OK"


def make_app():
    """สร้าง object ที่มีเฉพาะ attribute ที่เมธอดเหล่านี้ใช้ — ไม่เรียก App.__init__ (เลี่ยง Tk)"""
    app = App.__new__(App)
    app.order = []                      # ลำดับเหตุการณ์รวม (คำสั่งเลเซอร์ + คำสั่งหลังคา)
    app.is_firing = False
    app.manual_lock = threading.Lock()
    app.tele_pause_until = 0.0
    app.roof_client = FakeRoofClient(order=app.order)
    app.laser = FakeLaser(order=app.order)
    app.msg_q = queue.Queue()
    app.logs = []
    app._prefire_timers = {}
    app._postrest_timers = {}
    app._delayed_close_after_ids = {}
    app.roof_na_grace_sec = 10.0
    app._roof_na_since = None
    # ต้องกำหนดไว้เสมอ: App สืบทอด tk.Tk ซึ่ง __getattr__ จะวนซ้ำถ้า attribute ไม่มีจริง
    app.active_program_idx = None
    app.tele_owner_idx = None
    app._rain_stopped_programs = []     # ใช้โดย _reindex_after_remove (auto-restart)

    app.log = lambda msg: app.logs.append(str(msg))
    app._on_roof_result = lambda *a, **k: None
    # after() ในเทสต์: เรียก callback ทันที (ไม่มี event loop จริง)
    app.after = lambda ms, fn=None, *a: (fn() if callable(fn) else None)
    app.after_cancel = lambda aid: None
    app._append_status_point = lambda v: None
    return app


def wait_for(cond, timeout=2.0, interval=0.02):
    """รอจนเงื่อนไขเป็นจริง (roof_close ทำงานใน background thread)"""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if cond():
            return True
        time.sleep(interval)
    return False


# --------------------------------------------------------------------- #
#  Interlock: ปิดหลังคาขณะยิง ต้องดับเลเซอร์ก่อน
# --------------------------------------------------------------------- #
class TestRoofCloseInterlock:
    def test_close_while_firing_sends_standby_first(self):
        """บั๊กหลัก: ปิดหลังคาขณะเลเซอร์ยิงอยู่ ต้องสั่ง STANDBY ก่อนเสมอ"""
        app = make_app()
        app.is_firing = True

        app.roof_close(reason="auto postrest")

        assert app.is_firing is False, "is_firing ต้องถูกเคลียร์ทันที (synchronous)"
        assert wait_for(lambda: app.roof_client.close_calls == 1), "หลังคาต้องถูกสั่งปิด"
        assert "$STANDBY" in app.laser.sent, "ต้องสั่ง $STANDBY ก่อนปิดหลังคา"

    def test_standby_is_sent_before_close_command(self):
        """ลำดับสำคัญ: STANDBY ต้องส่งถึงเลเซอร์จริงก่อนคำสั่งปิดหลังคา"""
        app = make_app()
        app.is_firing = True

        app.roof_close()

        assert wait_for(lambda: len(app.order) >= 2)
        assert app.order[0] == "$STANDBY", f"ลำดับผิด: {app.order}"
        assert app.order[1] == "close", f"ลำดับผิด: {app.order}"

    def test_close_when_not_firing_does_not_send_standby(self):
        """ถ้าไม่ได้ยิงอยู่ ไม่ต้องยุ่งกับเลเซอร์"""
        app = make_app()
        app.is_firing = False

        app.roof_close()

        assert app.laser.sent == []
        assert app.roof_client.close_calls == 1

    def test_close_still_proceeds_when_standby_fails(self):
        """ถ้าสั่ง STANDBY ไม่สำเร็จ ยังต้องปิดหลังคาต่อ (fail-safe)"""
        app = make_app()
        app.is_firing = True

        def boom(cmd):
            raise RuntimeError("laser offline")
        app.laser.send_cmd = boom

        app.roof_close()

        assert wait_for(lambda: app.roof_client.close_calls == 1), "หลังคาต้องถูกปิดแม้ STANDBY ล้มเหลว"

    def test_external_off_goes_through_interlock(self):
        """เส้นทาง auto postrest ก็ต้องผ่าน interlock เดียวกัน"""
        app = make_app()
        app.is_firing = True

        app._external_off()

        assert app.is_firing is False
        assert wait_for(lambda: app.roof_client.close_calls == 1)
        assert "$STANDBY" in app.laser.sent

    def test_delayed_roof_close_goes_through_interlock(self):
        """เส้นทาง delayed close (หลัง FINAL REST) ก็ต้องผ่าน interlock"""
        app = make_app()
        app.is_firing = True

        app._delayed_roof_close()

        assert app.is_firing is False
        assert wait_for(lambda: app.roof_client.close_calls == 1)
        assert "$STANDBY" in app.laser.sent


# --------------------------------------------------------------------- #
#  ยกเลิก timer หลังคาที่ค้างอยู่
# --------------------------------------------------------------------- #
class TestTimerCancellation:
    def test_cancel_api_timers_cancels_both_prefire_and_postrest(self):
        app = make_app()
        fired = []
        t_pre = threading.Timer(30.0, lambda: fired.append("pre"))
        t_post = threading.Timer(30.0, lambda: fired.append("post"))
        t_pre.daemon = t_post.daemon = True
        t_pre.start()
        t_post.start()
        app._prefire_timers[0] = t_pre
        app._postrest_timers[0] = t_post

        app._cancel_api_timers_for(0)

        # cancel() หยุด callback ทันที แต่ thread ใช้เวลาสักครู่กว่าจะจบ → join ก่อนเช็ค
        t_pre.join(timeout=2.0)
        t_post.join(timeout=2.0)

        assert not t_pre.is_alive(), "prefire timer ต้องถูกยกเลิก"
        assert not t_post.is_alive(), "postrest timer ต้องถูกยกเลิก"
        assert app._prefire_timers.get(0) is None
        assert app._postrest_timers.get(0) is None
        assert fired == [], "callback ของ timer ต้องไม่ถูกเรียก"

    def test_cancel_delayed_roof_close_clears_handle(self):
        app = make_app()
        cancelled = []
        app._delayed_close_after_ids = {0: "after#123"}
        app.after_cancel = lambda aid: cancelled.append(aid)

        app._cancel_delayed_roof_close(0)

        assert cancelled == ["after#123"]
        assert app._delayed_close_after_ids == {}

    def test_cancel_delayed_roof_close_is_safe_when_nothing_scheduled(self):
        app = make_app()
        app._cancel_delayed_roof_close()  # ต้องไม่ raise
        assert app._delayed_close_after_ids == {}

    def test_cancel_one_program_does_not_cancel_another(self):
        """แยก handle ตามโปรแกรม: หยุดโปรแกรม 0 ต้องไม่ยกเลิก delayed close ของโปรแกรม 1"""
        app = make_app()
        cancelled = []
        app._delayed_close_after_ids = {0: "a0", 1: "a1"}
        app.after_cancel = lambda aid: cancelled.append(aid)

        app._cancel_delayed_roof_close(0)

        assert cancelled == ["a0"]
        assert app._delayed_close_after_ids == {1: "a1"}


# --------------------------------------------------------------------- #
#  ฝนตก → STOP โปรแกรม (ไม่ใช่ pause) + กัน popup block laser
# --------------------------------------------------------------------- #
class TestRainStopsPrograms:
    def _make_rain_app(self):
        app = make_app()
        app._RAIN_POPUP_COOLDOWN = 300.0
        app._rain_popup_ts = 0.0
        app.programs = []
        app._sched_log = lambda i, m: app.logs.append(f"[{i}] {m}")
        app._ui_update_prog = lambda *a, **k: None
        app._show_rain_popup = lambda *a, **k: None
        app._get_roof_status_cached = lambda: "OFF"
        app._batch_stopping = False
        app.stopped_idx = []
        app.stop_program = lambda i: app.stopped_idx.append(i)
        # auto-restart state (ต้องตั้งไว้ กัน tk.Tk.__getattr__ recursion บน bare object)
        app._rain_stopped_programs = []
        app._rain_last_wet_ts = None
        app.auto_restart_enabled = False
        app.auto_restart_delay_min = 30
        return app

    def test_rain_stops_running_programs(self):
        """เคสที่รายงาน: ฝนตกต้อง STOP โปรแกรม (ไม่ใช่ pause) เพื่อหยุด scheduler จริง"""
        app = self._make_rain_app()
        runner = types.SimpleNamespace(is_alive=lambda: True)
        prog = {"runner": runner}
        app.programs = [prog]

        app._on_rain_started()

        assert app.stopped_idx == [0], "ฝนตก → ต้องเรียก stop_program ของโปรแกรมที่รันอยู่"

    def test_rain_does_not_stop_already_stopped_programs(self):
        app = self._make_rain_app()
        runner = types.SimpleNamespace(is_alive=lambda: False)
        app.programs = [{"runner": runner}]

        app._on_rain_started()

        assert app.stopped_idx == []

    def test_rain_stops_laser_when_firing(self):
        app = self._make_rain_app()
        app.is_firing = True

        app._on_rain_started()

        assert app.is_firing is False
        assert wait_for(lambda: "$STANDBY" in app.laser.sent), "ฝนตกขณะยิง → ต้องสั่ง STANDBY"


class TestFireGuardSuppressedDuringRain:
    def _guard_app(self, state, raining, monkeypatch, warned):
        app = make_app()
        app._is_safety_fire_enabled = lambda: True
        app._get_roof_status_cached = lambda: state
        app.is_raining_now = lambda: raining
        app._apply_roof_status = lambda *a, **k: None
        # รัน callback ของ after ทันที เพื่อให้ popup (ถ้ามี) ถูกเรียกจริง
        app.after = lambda ms, fn=None, *a: (fn() if callable(fn) else None)
        # popup เป็น non-blocking ผ่าน _show_roof_popup → stub เพื่อตรวจว่าถูกเรียกไหม
        app._show_roof_popup = lambda *a, **k: warned.append(a)
        return app

    def test_no_popup_when_roof_closed_during_rain(self, monkeypatch):
        """บั๊กที่รายงาน: ฝนตกโปรแกรมถูกสั่งหยุด แต่ยังมี popup block laser เด้ง"""
        warned = []
        app = self._guard_app("OFF", raining=True, monkeypatch=monkeypatch, warned=warned)
        ok = app._guard_fire_by_roof()
        assert ok is False, "หลังคาปิด → ยังต้องบล็อกการยิง"
        assert warned == [], "ขณะฝนตก ต้องไม่เด้ง popup block laser"

    def test_popup_shown_when_roof_closed_without_rain(self, monkeypatch):
        """ควบคุม: ไม่มีฝน หลังคาปิด → ยังต้องเตือนตามปกติ"""
        warned = []
        app = self._guard_app("OFF", raining=False, monkeypatch=monkeypatch, warned=warned)
        ok = app._guard_fire_by_roof()
        assert ok is False
        assert len(warned) == 1, "ไม่มีฝน หลังคาปิด → ต้องเตือน 1 ครั้ง"


# --------------------------------------------------------------------- #
#  Orphan timer: prefire เปิดหลังคาเองหลังโปรแกรมหยุดแล้ว
# --------------------------------------------------------------------- #
class FakeVar:
    def __init__(self, value=True):
        self._v = value

    def get(self):
        return self._v

    def set(self, v):
        self._v = v


def make_sched_app(active=True, stopped=False):
    """app จำลองที่มีโปรแกรม 1 ตัว พร้อม state ตามที่ระบุ"""
    from datetime import timedelta

    app = make_app()
    app.roof_auto_sched_var = FakeVar(True)
    app.laser = object()          # ถือว่า connect แล้ว
    app.roof_preopen_sec = 15
    app.roof_postclose_sec = 0.05
    app._sched_log = lambda i, m: app.logs.append(f"[{i}] {m}")
    app.is_raining_now = lambda: False
    app._is_safety_fire_enabled = lambda: False   # ให้ _go จบเร็ว ไม่ต้องรอ roof
    app._wait_roof_on = lambda **k: True

    manager_stop = threading.Event()
    if stopped:
        manager_stop.set()

    runner = types.SimpleNamespace(is_alive=lambda: active)
    app.programs = [{
        "runner": runner,
        "manager_stop": manager_stop,
    }]
    app.opened = []
    app.closed = []
    app._external_on = lambda: app.opened.append("open")
    app._external_off = lambda: app.closed.append("close")
    return app


class TestProgramActiveGuard:
    def test_active_program_is_active(self):
        app = make_sched_app()
        assert app._is_program_active(0) is True

    def test_stopped_program_is_not_active(self):
        app = make_sched_app(stopped=True)
        assert app._is_program_active(0) is False

    def test_dead_runner_is_not_active(self):
        app = make_sched_app(active=False)
        assert app._is_program_active(0) is False

    def test_bad_index_is_not_active(self):
        app = make_sched_app()
        assert app._is_program_active(99) is False


class TestPrefireNotArmedWhenInactive:
    def test_prefire_not_armed_for_stopped_program(self):
        from datetime import timedelta
        app = make_sched_app(stopped=True)
        app._schedule_prefire_api(0, L.datetime.now(L.TZ) + timedelta(minutes=10))
        assert app._prefire_timers.get(0) is None

    def test_prefire_not_armed_when_fire_time_already_passed(self):
        """เวลายิงผ่านไปแล้ว → ต้องไม่ตั้ง timer delay=0 ที่เปิดหลังคาทันที"""
        from datetime import timedelta
        app = make_sched_app()
        app._schedule_prefire_api(0, L.datetime.now(L.TZ) - timedelta(minutes=5))
        assert app._prefire_timers.get(0) is None, "ไม่ควรตั้ง timer สำหรับเวลาที่ผ่านไปแล้ว"
        time.sleep(0.2)
        assert app.opened == [], "หลังคาต้องไม่ถูกเปิด"

    def test_postrest_not_armed_for_stopped_program(self):
        app = make_sched_app(stopped=True)
        app._schedule_postrest_api(0)
        assert app._postrest_timers.get(0) is None


class TestOrphanTimerDoesNotActuateRoof:
    """
    บั๊กที่รายงาน: prefire เปิดหลังคาเองตอน 14:24:56 ทั้งที่โปรแกรมหยุดไปแล้วตั้งแต่ 14:06:55
    ต่อให้ timer หลุดรอดมาได้ ตอนมันทำงานจริงต้องตรวจสถานะซ้ำแล้วไม่เปิดหลังคา
    """

    def test_prefire_go_does_not_open_roof_if_program_stopped_after_arming(self):
        from datetime import timedelta
        app = make_sched_app()
        # ตั้ง timer ให้ทำงานในอีก ~0.05s
        start = L.datetime.now(L.TZ) + timedelta(seconds=15.05)
        app._schedule_prefire_api(0, start)
        assert app._prefire_timers.get(0) is not None, "ควรตั้ง timer ได้ตอนโปรแกรมยัง active"

        # จำลอง: ผู้ใช้กด Stop Program หลังจาก timer ถูกตั้งไปแล้ว
        app.programs[0]["manager_stop"].set()

        time.sleep(0.4)
        assert app.opened == [], "โปรแกรมหยุดแล้ว → prefire ต้องไม่เปิดหลังคา"

    def test_prefire_go_does_not_open_roof_when_raining(self):
        from datetime import timedelta
        app = make_sched_app()
        start = L.datetime.now(L.TZ) + timedelta(seconds=15.05)
        app._schedule_prefire_api(0, start)
        app.is_raining_now = lambda: True

        time.sleep(0.4)
        assert app.opened == [], "ฝนตก → prefire ต้องไม่เปิดหลังคา"

    def test_prefire_go_opens_roof_when_still_active(self):
        """ควบคุม: ถ้าทุกอย่างปกติ prefire ต้องเปิดหลังคาตามเดิม"""
        from datetime import timedelta
        app = make_sched_app()
        start = L.datetime.now(L.TZ) + timedelta(seconds=15.05)
        app._schedule_prefire_api(0, start)

        time.sleep(0.4)
        assert app.opened == ["open"], "สถานะปกติ prefire ต้องเปิดหลังคา"

    def test_postrest_go_does_not_close_roof_if_program_stopped(self):
        """orphan postrest หลังกด Stop Program ต้องไม่ปิดหลังคา (stop_program จัดการเอง)"""
        app = make_sched_app()
        app._schedule_postrest_api(0)
        assert app._postrest_timers.get(0) is not None

        app.programs[0]["manager_stop"].set()

        time.sleep(0.4)
        assert app.closed == [], "โปรแกรมหยุดแล้ว → postrest ต้องไม่ปิดหลังคา"

    def test_postrest_closes_roof_when_program_active(self):
        """
        ควบคุม: postrest ทำงานระหว่างรอบพัก (โปรแกรมยัง active)
        ต้องปิดหลังคาตามปกติ (auto open/close cycle)
        """
        app = make_sched_app()
        app._schedule_postrest_api(0)
        assert app._postrest_timers.get(0) is not None

        time.sleep(0.4)
        assert app.closed == ["close"], "โปรแกรมยัง active → postrest ต้องปิดหลังคา"


# --------------------------------------------------------------------- #
#  Index shift หลังลบโปรแกรม
# --------------------------------------------------------------------- #
class TestReindexAfterRemove:
    def test_timer_keys_shift_down(self):
        """ลบโปรแกรม 0 → timer ของโปรแกรม 1,2 ต้องเลื่อนมาเป็น 0,1"""
        app = make_app()
        t0, t1, t2 = object(), object(), object()
        app._prefire_timers = {0: t0, 1: t1, 2: t2}
        app._postrest_timers = {1: t1, 2: t2}

        app._reindex_after_remove(0)

        assert app._prefire_timers == {0: t1, 1: t2}, "timer ต้องเลื่อน index ตามโปรแกรม"
        assert app._postrest_timers == {0: t1, 1: t2}

    def test_removed_program_timer_is_cancelled(self):
        app = make_app()
        fired = []
        t = threading.Timer(30.0, lambda: fired.append("x"))
        t.daemon = True
        t.start()
        app._prefire_timers = {1: t}

        app._reindex_after_remove(1)

        t.join(timeout=2.0)
        assert not t.is_alive(), "timer ของโปรแกรมที่ถูกลบต้องถูกยกเลิก"
        assert app._prefire_timers == {}
        assert fired == []

    def test_active_and_tele_owner_idx_shift(self):
        app = make_app()
        app.active_program_idx = 2
        app.tele_owner_idx = 3

        app._reindex_after_remove(1)

        assert app.active_program_idx == 1
        assert app.tele_owner_idx == 2

    def test_removed_index_clears_owner(self):
        app = make_app()
        app.active_program_idx = 1
        app.tele_owner_idx = 1

        app._reindex_after_remove(1)

        assert app.active_program_idx is None
        assert app.tele_owner_idx is None

    def test_lower_indices_unchanged(self):
        app = make_app()
        app.active_program_idx = 0
        app.tele_owner_idx = 0

        app._reindex_after_remove(2)

        assert app.active_program_idx == 0
        assert app.tele_owner_idx == 0

    def test_delayed_close_ids_shift(self):
        app = make_app()
        app._delayed_close_after_ids = {0: "a0", 2: "a2"}
        app.after_cancel = lambda aid: None

        app._reindex_after_remove(0)

        assert app._delayed_close_after_ids == {1: "a2"}


# --------------------------------------------------------------------- #
#  รวม flag การปิดหลังคาอัตโนมัติ
# --------------------------------------------------------------------- #
class TestRoofAutoCloseFlags:
    def _app(self, sched, ctrl):
        app = make_app()
        app.roof_auto_sched_var = FakeVar(sched)
        app.roof_auto_ctrl_var = FakeVar(ctrl)
        return app

    def test_enabled_when_either_flag_on(self):
        assert self._app(True, False)._is_roof_auto_close_enabled() is True
        assert self._app(False, True)._is_roof_auto_close_enabled() is True
        assert self._app(True, True)._is_roof_auto_close_enabled() is True

    def test_disabled_only_when_both_off(self):
        assert self._app(False, False)._is_roof_auto_close_enabled() is False


# --------------------------------------------------------------------- #
#  N/A grace period ขณะยิง
# --------------------------------------------------------------------- #
class TestRoofNaGracePeriod:
    def _monitor_app(self, state):
        app = make_app()
        app.is_firing = True
        app._is_safety_fire_enabled = lambda: True
        app._get_roof_status_cached = lambda: state
        app._warn_roof = lambda *a, **k: None
        app.after = lambda ms, fn=None, *a: None   # ไม่ reschedule ใน test
        return app

    def test_na_does_not_stop_laser_immediately(self):
        app = self._monitor_app("N/A")
        app._monitor_roof_during_fire()
        assert app.is_firing is True, "N/A ช่วงแรกยังไม่ตัด (กัน API กระตุก)"
        assert app._roof_na_since is not None

    def test_na_stops_laser_after_grace_expires(self):
        app = self._monitor_app("N/A")
        app.roof_na_grace_sec = 10.0
        app._roof_na_since = time.monotonic() - 11.0   # ค้างมาแล้ว 11 วินาที

        app._monitor_roof_during_fire()

        assert app.is_firing is False, "N/A เกิน grace → ต้องหยุดเลเซอร์"
        assert "$STANDBY" in app.laser.sent or any("STANDBY" in s for s in app.logs)

    def test_grace_zero_disables_na_cut(self):
        """ตั้ง roof_na_grace_sec = 0 → กลับไปพฤติกรรมเดิม (ตัดเฉพาะ OFF)"""
        app = self._monitor_app("N/A")
        app.roof_na_grace_sec = 0
        app._roof_na_since = time.monotonic() - 999

        app._monitor_roof_during_fire()

        assert app.is_firing is True, "grace=0 → N/A ต้องไม่ตัดเลเซอร์"

    def test_na_timer_resets_when_status_recovers(self):
        app = self._monitor_app("ON")
        app._roof_na_since = time.monotonic() - 5

        app._monitor_roof_during_fire()

        assert app._roof_na_since is None, "อ่านสถานะได้แล้ว → ต้อง reset ตัวจับเวลา"
        assert app.is_firing is True

    def test_off_still_stops_laser_immediately(self):
        app = self._monitor_app("OFF")
        app._monitor_roof_during_fire()
        assert app.is_firing is False, "OFF ต้องตัดทันทีเหมือนเดิม"


if __name__ == "__main__":
    import sys
    sys.exit(pytest.main([__file__, "-v"]))


# --------------------------------------------------------------------- #
#  Overnight schedule (start > end, crosses midnight) next-occurrence
# --------------------------------------------------------------------- #
class TestOvernightSchedule:
    def _app(self, start, end, mode="everyday", sel=None):
        app = make_app()
        prog = {"mode": FakeVar(mode), "start": FakeVar(start), "end": FakeVar(end)}
        if sel is not None:
            prog["sel_dates"] = sel
        app.programs = [prog]
        return app

    def test_overnight_active_next_morning(self):
        from datetime import datetime
        app = self._app("23:55", "12:40")
        now = datetime(2026, 10, 5, 9, 14, tzinfo=L.TZ)
        s, e = app.compute_next_occurrence(0, now)
        assert s == datetime(2026, 10, 4, 23, 55, tzinfo=L.TZ)
        assert e == datetime(2026, 10, 5, 12, 40, tzinfo=L.TZ)
        assert s <= now < e           # ต้องถือว่า Active ทันที

    def test_overnight_after_end_waits_tonight(self):
        from datetime import datetime
        app = self._app("23:55", "12:40")
        now = datetime(2026, 10, 5, 13, 0, tzinfo=L.TZ)
        s, _ = app.compute_next_occurrence(0, now)
        assert s == datetime(2026, 10, 5, 23, 55, tzinfo=L.TZ)

    def test_overnight_evening_before_start_waits_tonight(self):
        from datetime import datetime
        app = self._app("23:55", "12:40")
        now = datetime(2026, 10, 5, 20, 0, tzinfo=L.TZ)
        s, _ = app.compute_next_occurrence(0, now)
        assert s == datetime(2026, 10, 5, 23, 55, tzinfo=L.TZ)

    def test_same_day_window_unaffected(self):
        from datetime import datetime
        app = self._app("08:00", "17:00")
        now = datetime(2026, 10, 5, 9, 0, tzinfo=L.TZ)
        s, e = app.compute_next_occurrence(0, now)
        assert s == datetime(2026, 10, 5, 8, 0, tzinfo=L.TZ)
        assert s <= now < e

    def test_selectday_overnight_active_next_morning(self):
        from datetime import datetime, date
        app = self._app("23:55", "12:40", mode="selectday",
                        sel={date(2026, 10, 4)})
        now = datetime(2026, 10, 5, 9, 14, tzinfo=L.TZ)
        s, e = app.compute_next_occurrence(0, now)
        assert s == datetime(2026, 10, 4, 23, 55, tzinfo=L.TZ)
        assert s <= now < e


# --------------------------------------------------------------------- #
#  weekdays overnight: run if START or END day is a weekday (Option B)
# --------------------------------------------------------------------- #
class TestWeekdaysOvernight:
    def _app(self, start, end):
        app = make_app()
        app.programs = [{"mode": FakeVar("weekdays"),
                         "start": FakeVar(start), "end": FakeVar(end)}]
        return app

    def test_sunday_into_monday_is_active(self):
        # เริ่มอาทิตย์ 23:55 จบจันทร์ 12:35 — จันทร์เช้าต้อง Active (จบวันทำงาน)
        from datetime import datetime
        app = self._app("23:55", "12:35")
        now = datetime(2026, 10, 5, 9, 0, tzinfo=L.TZ)      # Monday
        s, e = app.compute_next_occurrence(0, now)
        assert s == datetime(2026, 10, 4, 23, 55, tzinfo=L.TZ)  # Sunday start
        assert s <= now < e

    def test_sunday_evening_waits_tonight(self):
        from datetime import datetime
        app = self._app("23:55", "12:35")
        now = datetime(2026, 10, 4, 20, 0, tzinfo=L.TZ)      # Sunday evening
        s, _ = app.compute_next_occurrence(0, now)
        assert s == datetime(2026, 10, 4, 23, 55, tzinfo=L.TZ)

    def test_friday_into_saturday_is_active(self):
        from datetime import datetime
        app = self._app("23:55", "12:35")
        now = datetime(2026, 10, 10, 9, 0, tzinfo=L.TZ)      # Saturday
        s, e = app.compute_next_occurrence(0, now)
        assert s == datetime(2026, 10, 9, 23, 55, tzinfo=L.TZ)   # Friday start
        assert s <= now < e

    def test_saturday_afternoon_next_is_sunday_night(self):
        # หลัง Fri->Sat จบแล้ว รอบถัดไปคืออาทิตย์คืน (จบวันจันทร์)
        from datetime import datetime
        app = self._app("23:55", "12:35")
        now = datetime(2026, 10, 10, 13, 0, tzinfo=L.TZ)     # Saturday 13:00
        s, _ = app.compute_next_occurrence(0, now)
        assert s == datetime(2026, 10, 11, 23, 55, tzinfo=L.TZ)  # Sunday night

    def test_pure_weekend_same_day_window_skipped(self):
        # หน้าต่างในวันเดียวบนเสาร์ (เริ่ม+จบเสาร์) ต้องข้ามไปจันทร์
        from datetime import datetime
        app = self._app("08:00", "17:00")
        now = datetime(2026, 10, 3, 9, 0, tzinfo=L.TZ)       # Saturday
        s, _ = app.compute_next_occurrence(0, now)
        assert s == datetime(2026, 10, 5, 8, 0, tzinfo=L.TZ)     # Monday


# --------------------------------------------------------------------- #
#  24H mode: continuous all-day window, N cycles/day (rest computed)
# --------------------------------------------------------------------- #
class Test24HMode:
    def _app(self):
        app = make_app()
        app.programs = [{"mode": FakeVar("24h"),
                         "start": FakeVar("16:30"), "end": FakeVar("16:50")}]
        return app

    def test_window_is_full_day_and_active(self):
        from datetime import datetime, timedelta
        app = self._app()
        now = datetime(2026, 10, 5, 9, 14, tzinfo=L.TZ)
        s, e = app.compute_next_occurrence(0, now)
        assert s == datetime(2026, 10, 5, 0, 0, tzinfo=L.TZ)
        assert e == s + timedelta(days=1)
        assert s <= now < e

    def test_48_cycles_fire5_rest25(self):
        from datetime import datetime, timedelta
        app = self._app()
        s, e = app.compute_next_occurrence(0, datetime(2026, 10, 5, 9, 0, tzinfo=L.TZ))
        n = L.FireRestScheduler.count_fire_cycles(
            s, e, timedelta(minutes=5), timedelta(minutes=25))
        assert n == 48


# --------------------------------------------------------------------- #
#  Prefire auto-open retry (roof takes ~8-9s; retry if it doesn't open)
# --------------------------------------------------------------------- #
class _PFVar:
    def __init__(self, v): self._v = v
    def get(self): return self._v

class TestPrefireOpenRetry:
    def _app(self, wait_seq):
        import Laser_Rev13 as _L
        app = make_app()
        app.roof_auto_sched_var = _PFVar(True)
        app._is_program_active = lambda i: True
        app.is_raining_now = lambda: False
        app._is_safety_fire_enabled = lambda: True
        app.roof_preopen_sec = 0.1
        app.roof_move_sec = 0.0
        app.roof_open_retries = 3
        app.opens = []
        app._external_on = lambda: app.opens.append(1)
        app.warns = []
        app._warn_roof = lambda *x, **k: app.warns.append(x)
        app._sched_log = lambda i, m: None
        app.schedlog_enabled = False
        seq = list(wait_seq)
        app._wait_roof_on = lambda **k: (seq.pop(0) if seq else True)
        return app

    def _run(self, app):
        from datetime import timedelta
        import Laser_Rev13 as _L
        app._schedule_prefire_api(0, _L.datetime.now(_L.TZ) + timedelta(seconds=1.0))
        wait_for(lambda: not (app._prefire_timers.get(0) and
                              app._prefire_timers[0].is_alive()), timeout=2.0)

    def test_open_succeeds_first_try(self):
        app = self._app([True])
        self._run(app)
        assert len(app.opens) == 1
        assert app.warns == []

    def test_retries_until_open(self):
        app = self._app([False, False, True])
        self._run(app)
        assert len(app.opens) == 3        # retried the POST until it opened
        assert app.warns == []

    def test_warns_after_all_retries_fail(self):
        app = self._app([False, False, False])
        self._run(app)
        assert len(app.opens) == 3        # tried roof_open_retries times
        assert len(app.warns) == 1        # then warned (non-blocking)

    def test_no_warn_if_program_stopped_during_final_wait(self):
        # กด Stop ระหว่างรอ _wait_roof_on รอบสุดท้าย → ต้องไม่เด้ง popup หลังหยุด
        app = self._app([False, False, False])
        active = [True]
        app._is_program_active = lambda i: active[0]
        calls = [0]
        def _wait(**k):
            calls[0] += 1
            if calls[0] >= 3:        # ระหว่าง wait รอบสุดท้าย ผู้ใช้กด Stop
                active[0] = False
            return False
        app._wait_roof_on = _wait
        self._run(app)
        assert app.warns == []        # ไม่เตือนเพราะโปรแกรมหยุดแล้ว

    def test_no_warn_if_raining_after_retries(self):
        # ฝนเริ่มตกช่วง retry → หลังคาปิดโดยตั้งใจ ไม่ควรเด้ง popup
        app = self._app([False, False, False])
        rain = [False]
        app.is_raining_now = lambda: rain[0]
        calls = [0]
        def _wait(**k):
            calls[0] += 1
            if calls[0] >= 3:
                rain[0] = True
            return False
        app._wait_roof_on = _wait
        self._run(app)
        assert app.warns == []


# --------------------------------------------------------------------- #
#  Event log (JSON Lines): schedule_YYYYMMDD.jsonl
# --------------------------------------------------------------------- #
class TestEventLogJson:
    def _app(self, tmpdir):
        app = make_app()
        app.schedlog_enabled = True
        app._schedlog_lock = threading.Lock()
        app._schedlog_q = queue.Queue()
        app._datalog_dir = lambda: str(tmpdir)
        return app

    def _drain(self, app):
        """จำลอง writer thread: ดึงทุก record ในคิวมาเขียนไฟล์แบบ synchronous"""
        import queue as _q
        while True:
            try:
                rec = app._schedlog_q.get_nowait()
            except _q.Empty:
                break
            if rec is None:
                break
            app._schedlog_write_record(rec)

    def _read_lines(self, tmpdir):
        import glob, os, json
        files = glob.glob(os.path.join(str(tmpdir), "schedule_*.jsonl"))
        assert len(files) == 1, f"expected 1 jsonl file, got {files}"
        with open(files[0], encoding="utf-8") as f:
            return [json.loads(x) for x in f if x.strip()]

    def test_writes_jsonl_record(self, tmp_path):
        app = self._app(tmp_path)
        app._event_log_json("sched", "fire start", program=2)
        self._drain(app)
        recs = self._read_lines(tmp_path)
        assert len(recs) == 1
        assert recs[0]["src"] == "sched"
        assert recs[0]["msg"] == "fire start"
        assert recs[0]["program"] == 2
        assert "ts" in recs[0]

    def test_appends_multiple(self, tmp_path):
        app = self._app(tmp_path)
        app._event_log_json("app", "one")
        app._event_log_json("app", "two")
        self._drain(app)
        recs = self._read_lines(tmp_path)
        assert [r["msg"] for r in recs] == ["one", "two"]
        assert "program" not in recs[0]

    def test_disabled_enqueues_nothing(self, tmp_path):
        app = self._app(tmp_path)
        app.schedlog_enabled = False
        app._event_log_json("app", "ignored")
        assert app._schedlog_q.empty()      # ไม่ถูกคิว → ไม่มีการเขียน

    def test_enqueue_never_does_io(self, tmp_path):
        import glob, os
        # ถึง _datalog_dir จะพัง ช่วง enqueue ก็ต้องไม่เรียก I/O/ไม่ raise
        app = self._app(tmp_path)
        app._datalog_dir = lambda: (_ for _ in ()).throw(RuntimeError("boom"))
        app._event_log_json("app", "x")     # enqueue only — must not touch disk/raise
        assert glob.glob(os.path.join(str(tmp_path), "schedule_*.jsonl")) == []

    def test_write_errors_are_silent(self, tmp_path):
        app = self._app(tmp_path)
        app._event_log_json("app", "x")
        app._datalog_dir = lambda: (_ for _ in ()).throw(RuntimeError("boom"))
        self._drain(app)                    # writer must swallow the error


# --------------------------------------------------------------------- #
#  Start mid fire-slot: must shift to next slot so the roof can pre-open
#  (bug: set 00:25-23:45 fire5/rest25, press Start at 12:56 -> "Roof Closed")
# --------------------------------------------------------------------- #
class TestAlignFireStartForRoof:
    FIRE_MS = 5 * 60 * 1000      # 5 min
    REST_MS = 25 * 60 * 1000     # 25 min  -> 30-min grid

    def _app(self, roof_auto=True, safety=True, roof_state="N/A", preopen=15.0):
        app = make_app()
        app.roof_auto_sched_var = _PFVar(roof_auto)
        app._is_safety_fire_enabled = lambda: safety
        app._get_roof_status_cached = lambda: roof_state
        app.roof_preopen_sec = preopen
        return app

    def _win(self, day=(2026, 10, 5)):
        from datetime import datetime
        s = datetime(*day, 0, 25, tzinfo=L.TZ)
        e = datetime(*day, 23, 45, tzinfo=L.TZ)
        return s, e

    def test_start_inside_fire_slot_shifts_to_next_slot(self):
        from datetime import datetime
        app = self._app()
        s, e = self._win()
        # สล็อตยิง 12:55-13:00; กดเริ่ม 12:56 (อยู่ในช่วง fire)
        aligned = app._next_fire_time(datetime(2026,10,5,12,56,tzinfo=L.TZ), s, e,
                                      self.FIRE_MS, self.REST_MS)
        assert aligned == datetime(2026,10,5,12,55,tzinfo=L.TZ)   # ของเดิม = อดีต
        out = app._align_fire_start_for_roof(aligned, e, self.FIRE_MS, self.REST_MS,
                                             datetime(2026,10,5,12,56,tzinfo=L.TZ))
        assert out == datetime(2026,10,5,13,25,tzinfo=L.TZ)       # เลื่อนไปสล็อตถัดไป

    def test_enough_lead_keeps_same_slot(self):
        from datetime import datetime
        app = self._app()
        s, e = self._win()
        # ยิง 13:25, now 13:00 -> เหลือ 25 นาที เปิดหลังคาทัน ไม่ต้องเลื่อน
        s_dt = datetime(2026,10,5,13,25,tzinfo=L.TZ)
        out = app._align_fire_start_for_roof(s_dt, e, self.FIRE_MS, self.REST_MS,
                                             datetime(2026,10,5,13,0,tzinfo=L.TZ))
        assert out == s_dt

    def test_roof_already_on_keeps_same_slot(self):
        from datetime import datetime
        app = self._app(roof_state="ON")
        s, e = self._win()
        s_dt = datetime(2026,10,5,12,55,tzinfo=L.TZ)
        out = app._align_fire_start_for_roof(s_dt, e, self.FIRE_MS, self.REST_MS,
                                             datetime(2026,10,5,12,56,tzinfo=L.TZ))
        assert out == s_dt        # หลังคาเปิดอยู่แล้ว ยิงรอบนี้ได้เลย

    def test_auto_roof_off_keeps_same_slot(self):
        from datetime import datetime
        app = self._app(roof_auto=False)
        s, e = self._win()
        s_dt = datetime(2026,10,5,12,55,tzinfo=L.TZ)
        out = app._align_fire_start_for_roof(s_dt, e, self.FIRE_MS, self.REST_MS,
                                             datetime(2026,10,5,12,56,tzinfo=L.TZ))
        assert out == s_dt

    def test_safety_off_keeps_same_slot(self):
        from datetime import datetime
        app = self._app(safety=False)
        s, e = self._win()
        s_dt = datetime(2026,10,5,12,55,tzinfo=L.TZ)
        out = app._align_fire_start_for_roof(s_dt, e, self.FIRE_MS, self.REST_MS,
                                             datetime(2026,10,5,12,56,tzinfo=L.TZ))
        assert out == s_dt

    def test_no_slot_left_returns_none(self):
        from datetime import datetime
        app = self._app()
        s, e = self._win()
        # กดเริ่มใกล้ปิดหน้าต่างมาก (สล็อตสุดท้าย 23:25-23:30) เปิดหลังคาไม่ทัน
        last = datetime(2026,10,5,23,25,tzinfo=L.TZ)
        out = app._align_fire_start_for_roof(last, e, self.FIRE_MS, self.REST_MS,
                                             datetime(2026,10,5,23,24,50,tzinfo=L.TZ))
        assert out is None        # เลื่อนแล้วเกิน e_dt -> ไม่มีรอบที่ทัน


# --------------------------------------------------------------------- #
#  Safety alert (roof closed during fire) must bypass the popup cooldown
# --------------------------------------------------------------------- #
class TestRoofPopupCooldownBypass:
    def _app(self):
        app = make_app()
        app._is_safety_fire_enabled = lambda: True
        app.logs = []
        app.log = lambda m: app.logs.append(str(m))
        # ต้องตั้งค่าไว้ (App สืบทอด tk.Tk → __getattr__ วนซ้ำถ้า attribute ไม่มีจริง)
        app._roof_popup_ts = 0.0
        app._roof_popup_win = None
        # Toplevel สร้างไม่ได้บน bare object -> ฟังก์ชัน except แล้ว return
        # เราวัดพฤติกรรม cooldown ก่อนถึงส่วนสร้างหน้าต่างเท่านั้น
        return app

    def _suppressed(self, app):
        return sum(1 for m in app.logs if "suppressed (cooldown)" in m)

    def test_second_normal_popup_is_suppressed(self):
        app = self._app()
        app._show_roof_popup("m1", cooldown_sec=30.0)
        app._show_roof_popup("m2", cooldown_sec=30.0)   # ภายใน cooldown
        assert self._suppressed(app) == 1

    def test_force_bypasses_cooldown(self):
        app = self._app()
        app._show_roof_popup("m1", cooldown_sec=30.0)
        app._show_roof_popup("safety", cooldown_sec=10.0, force=True)  # ต้องไม่ถูกกลืน
        assert self._suppressed(app) == 0

    def test_warn_roof_force_passes_through(self):
        app = self._app()
        app._show_roof_popup("m1", cooldown_sec=30.0)
        app._warn_roof("Roof Closed!", "during fire", force=True)
        assert self._suppressed(app) == 0


# --------------------------------------------------------------------- #
#  Weather Station (CR300) API -> UI mapping
# --------------------------------------------------------------------- #
class TestWeatherStation:
    def _app(self):
        app = make_app()
        app.weather_api_base = "http://192.168.3.150:8000/api/cr300"
        app._WX_FIELDS = L.WEATHER_FIELDS
        app._wx_vars = {k: FakeVar("-") for k in L.WEATHER_FIELDS}
        app._WX_API_ALIAS = {
            "RecNbr": "RecNum", "BattV_Min": "BattV", "WindDir_D1_WVT": "WindDir",
        }
        return app

    # ---- _wx_fmt ----
    def test_fmt_float_trims(self):
        assert L.App._wx_fmt(12.3708) == "12.37"
        assert L.App._wx_fmt(26.5) == "26.5"
        assert L.App._wx_fmt(0.0) == "0"
        assert L.App._wx_fmt(5) == "5"

    def test_fmt_numeric_string(self):
        assert L.App._wx_fmt("12.3708") == "12.37"
        assert L.App._wx_fmt("-8190") == "-8190"

    def test_fmt_nonnumeric_and_none(self):
        assert L.App._wx_fmt("ON") == "ON"
        assert L.App._wx_fmt(None) == "-"
        assert L.App._wx_fmt("") == "-"

    # ---- _weather_url ----
    def test_weather_url_join(self):
        app = self._app()
        assert app._weather_url("live") == "http://192.168.3.150:8000/api/cr300/live"
        app.weather_api_base = "http://h:8000/api/cr300/"   # trailing slash
        assert app._weather_url("/latest") == "http://h:8000/api/cr300/latest"

    def test_weather_url_root_host(self):
        # เซิร์ฟเวอร์ที่เสิร์ฟ /live ตรง root (ไม่มี /api/cr300)
        app = self._app()
        app.weather_api_base = "http://192.168.3.77:8000"
        assert app._weather_url("live") == "http://192.168.3.77:8000/live"

    def test_weather_url_full_endpoint_pasted(self):
        # ผู้ใช้วาง endpoint เต็ม .../live หรือ .../latest -> ต้องไม่ซ้ำ /live/live
        app = self._app()
        app.weather_api_base = "http://192.168.3.77:8000/live"
        assert app._weather_url("live") == "http://192.168.3.77:8000/live"
        assert app._weather_url("latest") == "http://192.168.3.77:8000/latest"  # stream เปลี่ยนได้
        app.weather_api_base = "http://h:8000/api/cr300/latest"
        assert app._weather_url("live") == "http://h:8000/api/cr300/live"

    def test_weather_url_empty_base(self):
        app = self._app()
        app.weather_api_base = ""
        assert app._weather_url("live") == ""

    # ---- _apply_weather_record ----
    def test_apply_live_record(self):
        app = self._app()
        rec = {"station": "narit_cr300", "RecNbr": 2161,
               "time_local": "2026-11-09 13:28:05",
               "fields": {"BattV": 12.3708, "PTemp_C": 26.56, "Invalid_Wind": 0}}
        n = app._apply_weather_record(rec)
        assert app._wx_vars["RecNum"].get() == "2161"
        assert app._wx_vars["TimeStamp"].get() == "2026-11-09 13:28:05"
        assert app._wx_vars["BattV"].get() == "12.37"
        assert app._wx_vars["PTemp_C"].get() == "26.56"
        assert app._wx_vars["Invalid_Wind"].get() == "0"
        assert app._wx_vars["AirT_C"].get() == "-"      # ไม่มี sensor -> คงเดิม
        assert n >= 5

    def test_apply_record_alias(self):
        app = self._app()
        rec = {"RecNbr": 1705, "time_local": "2026-11-09 13:00:00",
               "fields": {"BattV_Min": 12.36, "WindDir_D1_WVT": 123.4}}
        app._apply_weather_record(rec)
        assert app._wx_vars["BattV"].get() == "12.36"     # BattV_Min -> BattV
        assert app._wx_vars["WindDir"].get() == "123.4"   # WindDir_D1_WVT -> WindDir

    def test_apply_record_flat_fields(self):
        # record แบบ flat (ไม่มี key "fields") ก็ต้อง map ได้
        app = self._app()
        rec = {"RecNbr": 10, "TimeStamp": "2026-11-09 10:00:00",
               "AirT_C": 25.0, "RH": 60.0}
        app._apply_weather_record(rec)
        assert app._wx_vars["RecNum"].get() == "10"
        assert app._wx_vars["AirT_C"].get() == "25"
        assert app._wx_vars["RH"].get() == "60"

    def test_apply_bad_input_safe(self):
        app = self._app()
        assert app._apply_weather_record(None) == 0
        assert app._apply_weather_record("nope") == 0


# --------------------------------------------------------------------- #
#  Auto-restart after rain clears (optional feature)
# --------------------------------------------------------------------- #
class TestAutoRestartAfterRain:
    DELAY = 30            # minutes
    T0 = 1000.0          # monotonic baseline for _rain_last_wet_ts

    def _ready_app(self, **over):
        app = make_app()
        app.auto_restart_enabled = True
        app._rain_stopped_programs = [0]
        app.laser = object()
        app.rain_enabled = True
        app._rain_online = True
        app.is_raining_now = lambda: False
        app._rain_last_wet_ts = self.T0
        app._rain_last_ok_ts = self.T0     # จะถูก override ให้สดใน _ready()
        app.rain_stale_sec = 10.0
        app.auto_restart_delay_min = self.DELAY
        for k, v in over.items():
            setattr(app, k, v)
        return app

    def _now_after(self, secs):
        return self.T0 + secs

    def _ready(self, app, now):
        """จำลองว่า rain sensor อ่านค่าสำเร็จ 'สด ๆ' ที่เวลา now แล้วเช็ค ready"""
        app._rain_last_ok_ts = now
        return app._auto_restart_ready(now)

    # ---- _auto_restart_ready ----
    def test_ready_when_dry_long_enough(self):
        app = self._ready_app()
        assert self._ready(app, self._now_after(self.DELAY * 60)) is True

    def test_not_ready_before_delay(self):
        app = self._ready_app()
        assert self._ready(app, self._now_after(self.DELAY * 60 - 1)) is False

    def test_not_ready_when_feature_off(self):
        app = self._ready_app(auto_restart_enabled=False)
        assert self._ready(app, self._now_after(99999)) is False

    def test_not_ready_without_pending(self):
        app = self._ready_app(_rain_stopped_programs=[])
        assert self._ready(app, self._now_after(99999)) is False

    def test_not_ready_without_laser(self):
        app = self._ready_app(laser=None)
        assert self._ready(app, self._now_after(99999)) is False

    def test_not_ready_when_raining(self):
        app = self._ready_app()
        app.is_raining_now = lambda: True
        assert self._ready(app, self._now_after(99999)) is False

    def test_not_ready_when_sensor_offline(self):
        app = self._ready_app(_rain_online=False)
        assert self._ready(app, self._now_after(99999)) is False

    def test_not_ready_when_rain_disabled(self):
        app = self._ready_app(rain_enabled=False)
        assert self._ready(app, self._now_after(99999)) is False

    def test_not_ready_when_never_wet(self):
        app = self._ready_app(_rain_last_wet_ts=None)
        assert self._ready(app, self._now_after(99999)) is False

    def test_not_ready_when_rain_data_stale(self):
        # API ฝนล่ม → _rain_last_ok_ts เก่า แม้ _rain_online/is_raining ยังค้าง False
        app = self._ready_app()
        now = self._now_after(self.DELAY * 60)
        app._rain_last_ok_ts = now - 999          # ข้อมูลเก่ากว่า fresh window
        assert app._auto_restart_ready(now) is False

    # ---- _do_auto_restart ----
    def _started_runner(self):
        return types.SimpleNamespace(is_alive=lambda: True)

    def test_do_restart_starts_only_eligible(self):
        app = make_app()
        app.auto_restart_delay_min = self.DELAY
        app._in_auto_restart = False
        app.log = lambda m: None
        app._sched_log = lambda i, m: None
        started = []
        def fake_start(i):
            started.append(i)
            app.programs[i]["runner"] = self._started_runner()   # จำลอง start สำเร็จ
        app.start_program = fake_start
        alive = types.SimpleNamespace(is_alive=lambda: True)
        dead = types.SimpleNamespace(is_alive=lambda: False)
        app.programs = [
            {"runner": None,  "enabled": FakeVar(True)},   # 0: eligible -> start
            {"runner": alive, "enabled": FakeVar(True)},   # 1: already running -> drop
            {"runner": dead,  "enabled": FakeVar(False)},  # 2: disabled -> keep pending
        ]
        app._rain_stopped_programs = [0, 1, 2]
        app._do_auto_restart()
        assert started == [0]
        assert app._rain_stopped_programs == [2]           # disabled ยังค้างรอ

    def test_do_restart_keeps_refused_start_pending(self):
        # start_program ถูกปฏิเสธเงียบ ๆ (runner ไม่ alive) → ต้องคง idx ไว้ลองใหม่
        app = make_app()
        app._in_auto_restart = False
        app.auto_restart_delay_min = 30
        app.log = lambda m: None
        app._sched_log = lambda i, m: None
        app.start_program = lambda i: None            # ไม่ตั้ง runner → ถือว่าไม่ได้เริ่ม
        app.programs = [{"runner": None, "enabled": FakeVar(True)}]
        app._rain_stopped_programs = [0]
        app._do_auto_restart()
        assert app._rain_stopped_programs == [0]      # ยังค้างอยู่

    def test_apply_enabled_idempotent_no_clear_when_unchanged(self):
        # Apply ซ้ำโดยสถานะไม่เปลี่ยน ต้องไม่ล้าง pending และไม่ log
        app = make_app()
        app.auto_restart_enabled = True
        app._rain_stopped_programs = [0, 1]
        logs = []
        app.log = lambda m: logs.append(m)
        app._apply_auto_restart_enabled(True)          # เท่าเดิม
        assert app._rain_stopped_programs == [0, 1]
        assert logs == []

    def test_do_restart_empty_pending_noop(self):
        app = make_app()
        app._rain_stopped_programs = []
        app.start_program = lambda i: (_ for _ in ()).throw(AssertionError("should not start"))
        app._do_auto_restart()   # must not raise / not call start

    # ---- integration with _on_rain_started ----
    def test_rain_records_pending(self):
        t = TestRainStopsPrograms()
        app = t._make_rain_app()
        app.auto_restart_enabled = True
        runner = types.SimpleNamespace(is_alive=lambda: True)
        app.programs = [{"runner": runner}]
        app._on_rain_started()
        assert app._rain_stopped_programs == [0]
        assert app._rain_last_wet_ts is not None

    # ---- manual Start removes from pending ----
    def test_manual_start_removes_from_pending(self, monkeypatch):
        app = make_app()
        app._in_auto_restart = False
        app._rain_stopped_programs = [0, 1]
        app.programs = [{"enabled": FakeVar(True)}, {"enabled": FakeVar(True)}]
        app.laser = None            # start_program จะ return หลังเอา idx ออกจาก pending
        app._sched_log = lambda i, m: None
        monkeypatch.setattr(L.messagebox, "showwarning", lambda *a, **k: None)
        app.start_program(0)
        assert app._rain_stopped_programs == [1]

    def test_auto_restart_does_not_remove_from_pending(self, monkeypatch):
        # ตอน restart เอง (_in_auto_restart=True) ต้องไม่ลบ idx ใน start_program
        app = make_app()
        app._in_auto_restart = True
        app._rain_stopped_programs = [0]
        app.programs = [{"enabled": FakeVar(True)}]
        app.laser = None
        app._sched_log = lambda i, m: None
        monkeypatch.setattr(L.messagebox, "showwarning", lambda *a, **k: None)
        app.start_program(0)
        assert app._rain_stopped_programs == [0]   # ไม่ถูกลบ


class TestAutoRestartReindex:
    """index ใน _rain_stopped_programs ต้องถูก remap เมื่อมีการลบโปรแกรม"""
    def test_reindex_shifts_pending_after_remove(self):
        app = make_app()
        app._rain_stopped_programs = [0, 2, 3]
        app._reindex_after_remove(2)      # ลบโปรแกรม index 2
        assert app._rain_stopped_programs == [0, 2]   # 2 ถูกลบ, 3 -> 2

    def test_reindex_drops_removed_index(self):
        app = make_app()
        app._rain_stopped_programs = [1]
        app._reindex_after_remove(1)
        assert app._rain_stopped_programs == []

    def test_reindex_lower_index_unchanged(self):
        app = make_app()
        app._rain_stopped_programs = [0, 1]
        app._reindex_after_remove(5)      # ลบ index ที่สูงกว่าทุกตัว
        assert app._rain_stopped_programs == [0, 1]


# --------------------------------------------------------------------- #
#  App-side rain decision source (api | intensity | either)
# --------------------------------------------------------------------- #
class TestRainDecisionMode:
    def _app(self, mode="api", thr=0.2):
        app = make_app()
        app.rain_decision_mode = mode
        app.rain_intensity_threshold = thr
        return app

    # ---- mode "api": use is_raining only ----
    def test_api_mode_uses_flag(self):
        app = self._app("api", thr=0.2)
        assert app._decide_raining(True, 0.0) is True
        assert app._decide_raining(False, 5.0) is False    # ignores intensity

    # ---- mode "intensity": use threshold only ----
    def test_intensity_mode_uses_threshold(self):
        app = self._app("intensity", thr=0.2)
        assert app._decide_raining(False, 0.2) is True     # == threshold
        assert app._decide_raining(False, 0.1) is False
        assert app._decide_raining(True, 0.0) is False     # ignores API flag

    def test_intensity_mode_threshold_zero_disabled(self):
        app = self._app("intensity", thr=0.0)
        assert app._decide_raining(False, 5.0) is False
        assert app._decide_raining(True, 5.0) is False

    # ---- mode "either": API flag OR threshold ----
    def test_either_mode_any_condition(self):
        app = self._app("either", thr=0.2)
        assert app._decide_raining(True, 0.0) is True      # API flag
        assert app._decide_raining(False, 0.5) is True     # intensity
        assert app._decide_raining(False, 0.1) is False    # neither

    # ---- safety ----
    def test_bad_intensity_is_safe(self):
        app = self._app("either", thr=0.2)
        assert app._decide_raining(False, float("nan")) is False
        assert app._decide_raining(True, float("nan")) is True   # API flag still wins

    def test_unknown_mode_falls_back_to_api(self):
        app = self._app("bogus", thr=0.2)
        assert app._decide_raining(True, 0.0) is True
        assert app._decide_raining(False, 9.0) is False


# --------------------------------------------------------------------- #
#  Sleep/wake resilience
# --------------------------------------------------------------------- #
class TestLateOnRestNextPrefire:
    """on_rest called late (PC woke at 12:43 inside the 12:30-12:55 rest):
    next fire must come from the schedule grid (12:55), not now+rest (13:08)."""
    def test_grid_next_fire_after_late_rest(self):
        from datetime import datetime
        app = make_app()
        s = datetime(2026, 12, 2, 0, 25, tzinfo=L.TZ)
        e = datetime(2026, 12, 2, 23, 35, tzinfo=L.TZ)
        nf = app._next_fire_time(datetime(2026, 12, 2, 12, 43, tzinfo=L.TZ), s, e,
                                 5 * 60000, 25 * 60000)
        assert nf == datetime(2026, 12, 2, 12, 55, tzinfo=L.TZ)

    def test_grid_next_fire_on_time_rest(self):
        from datetime import datetime
        app = make_app()
        s = datetime(2026, 12, 2, 0, 25, tzinfo=L.TZ)
        e = datetime(2026, 12, 2, 23, 35, tzinfo=L.TZ)
        # on_rest normally runs right at fire end (12:30:00.2)
        nf = app._next_fire_time(datetime(2026, 12, 2, 12, 30, 0, 200000, tzinfo=L.TZ), s, e,
                                 5 * 60000, 25 * 60000)
        assert nf == datetime(2026, 12, 2, 12, 55, tzinfo=L.TZ)


class TestStalePrefireSkipped(TestPrefireOpenRetry):
    def test_late_timer_does_not_open_roof(self):
        from datetime import timedelta
        import Laser_Rev13 as _L
        app = self._app([True])
        # negative pre-open => timer fires AFTER the fire time (simulates a timer
        # that was frozen by PC sleep and runs late on wake)
        app.roof_preopen_sec = -0.3
        logs = []
        app._sched_log = lambda i, m: logs.append(m)
        app._schedule_prefire_api(0, _L.datetime.now(_L.TZ) + timedelta(seconds=0.05))
        wait_for(lambda: not (app._prefire_timers.get(0) and
                              app._prefire_timers[0].is_alive()), timeout=2.0)
        assert app.opens == []                      # roof NOT opened for a past fire
        assert any("prefire skipped" in m for m in logs)


class _FakeSock:
    def __init__(self, replies=None, closed=False):
        self.replies = list(replies or [])
        self.closed = closed
        self.sent = []
        self._pending = b""
    def sendall(self, b):
        self.sent.append(b.decode().strip())
        if self.replies:
            self._pending = (self.replies.pop(0) + "\n").encode()
    def settimeout(self, t): pass
    def recv(self, n):
        if self.closed:
            return b""
        if self._pending:
            d, self._pending = self._pending, b""
            return d
        raise socket.timeout()
    def close(self): pass


import socket  # noqa: E402  (used by _FakeSock)


class TestLaserSessionRecovery:
    def _client(self):
        return L.LaserClient("127.0.0.1", 23, login_user="VR70AB07")

    def test_peer_closed_raises(self):
        c = self._client()
        c.sock = _FakeSock(closed=True)
        with pytest.raises(ConnectionError):
            c._send_and_read_one("$STATUS ?", 0.1)

    def test_dead_connection_reconnects_and_relogins(self):
        c = self._client()
        c.sock = _FakeSock(closed=True)                 # connection died during sleep
        fresh = _FakeSock(replies=["$LOGIN OK", "$STATUS 80"])
        def fake_connect():
            c.sock = fresh
            c._login_locked()
            c.reconnect_count += 1
        c._reconnect_locked = fake_connect
        resp = c.send_cmd("$STATUS ?")
        assert resp == "$STATUS 80"
        assert fresh.sent == ["$LOGIN VR70AB07", "$STATUS ?"]
        assert c.reconnect_count == 1

    def test_login_required_reply_triggers_relogin(self):
        c = self._client()
        c.sock = _FakeSock(replies=["ERROR: PLEASE LOGIN", "$LOGIN OK", "$DTEMF 27.05"])
        resp = c.send_cmd("$DTEMF ?")
        assert resp == "$DTEMF 27.05"
        assert c.sock.sent == ["$DTEMF ?", "$LOGIN VR70AB07", "$DTEMF ?"]
        assert c.relogin_count == 1

    def test_login_command_itself_does_not_loop(self):
        assert L.LaserClient._needs_login("$LOGIN VR70AB07", "$LOGIN OK") is False
        assert L.LaserClient._needs_login("$STATUS ?", "$STATUS 80") is False
        assert L.LaserClient._needs_login("$FIRE", "Please login first") is True

    def test_explicit_disconnect_is_not_auto_reconnected(self):
        c = self._client()
        c.sock = None                                     # user pressed Disconnect
        with pytest.raises(RuntimeError):
            c.send_cmd("$STATUS ?")


class TestKeepAwake:
    def _app(self, alive):
        app = make_app()
        app.after = lambda *a, **k: None                  # don't recurse the tick
        app._keep_awake_on = False
        app._keep_awake_stop = False
        runner = types.SimpleNamespace(is_alive=lambda: alive)
        app.programs = [{"runner": runner}]
        app.calls = []
        app._set_keep_awake = lambda on: (app.calls.append(on),
                                          setattr(app, "_keep_awake_on", on))
        return app

    def test_on_when_program_running(self):
        app = self._app(alive=True)
        app._keep_awake_tick()
        assert app.calls == [True]

    def test_off_when_nothing_running(self):
        app = self._app(alive=False)
        app._keep_awake_on = True
        app._keep_awake_tick()
        assert app.calls == [False]

    def test_no_change_no_call(self):
        app = self._app(alive=True)
        app._keep_awake_on = True
        app._keep_awake_tick()
        assert app.calls == []


class TestLaserStatusInJson:
    def _app(self, tmpdir):
        app = make_app()
        app.schedlog_enabled = True
        app._schedlog_lock = threading.Lock()
        app._schedlog_q = queue.Queue()
        app._datalog_dir = lambda: str(tmpdir)
        return app

    def _recs(self, app):
        out = []
        while not app._schedlog_q.empty():
            r = app._schedlog_q.get_nowait()
            if r is not None:
                out.append(r)
        return out

    def test_every_record_has_laser_field(self, tmp_path):
        app = self._app(tmp_path)
        app._laser_state_cached = "STANDBY"
        app._event_log_json("sched", "fire start", program=1)
        r = self._recs(app)[0]
        assert r["laser"] == "STANDBY"

    def test_laser_field_default_when_unset(self, tmp_path):
        app = self._app(tmp_path)                 # bare object, no cached state
        app._event_log_json("app", "x")
        assert self._recs(app)[0]["laser"] == "-"

    def test_state_change_logged_once(self, tmp_path):
        app = self._app(tmp_path)
        app._laser_state_cached = "STANDBY"
        app._set_laser_state("STANDBY")           # no change -> no record
        assert self._recs(app) == []
        app._set_laser_state("FIRE ")             # trailing space from get_status
        recs = self._recs(app)
        assert len(recs) == 1
        assert recs[0]["src"] == "laser"
        assert recs[0]["msg"] == "Laser state: STANDBY -> FIRE"
        assert recs[0]["laser"] == "FIRE"
        assert app._laser_state_cached == "FIRE"

    def _send_all(self, app, cmds):
        for c in cmds:
            app._send(c)
            time.sleep(0.05)
        time.sleep(0.3)
        return [r["msg"] for r in self._recs(app) if r["src"] == "laser"]

    def test_send_logs_everything_except_dtemf_ltemf(self, tmp_path):
        app = self._app(tmp_path)
        app._laser_state_cached = "STANDBY"
        app.laser = types.SimpleNamespace(send_cmd=lambda c: f"R:{c.strip()}")
        msgs = self._send_all(app, ["$FIRE", "$DTEMF ?", "$LTEMF ?", "$QSDELAY ?",
                                    "$STANDBY"])
        assert msgs == [">> $FIRE | << R:$FIRE",
                        ">> $QSDELAY ? | << R:$QSDELAY ?",
                        ">> $STANDBY | << R:$STANDBY"]

    def test_dtemf_ltemf_still_shown_in_panel(self, tmp_path):
        app = self._app(tmp_path)
        app.msg_q = queue.Queue()
        app._log_laser_io("$DTEMF ?", resp="$DTEMF 26.95")
        assert app.msg_q.get_nowait() == ">> $DTEMF ?" + chr(10) + "<< $DTEMF 26.95"
        assert self._recs(app) == []                  # not in JSONL

    def test_query_float_path_logs_non_temp_queries(self, tmp_path):
        app = self._app(tmp_path)
        app.laser = types.SimpleNamespace(
            try_send_cmd=lambda c, call_timeout=None: "$DTEMF 26.95")
        app._query_float("$DTEMF ?")                  # telemetry poll -> skipped
        assert self._recs(app) == []

    def test_standby_sync_logged(self, tmp_path):
        app = self._app(tmp_path)
        app.laser = types.SimpleNamespace(send_cmd=lambda c: "OK")
        assert app._send_standby_sync() is True
        assert [r["msg"] for r in self._recs(app)] == [">> $STANDBY | << OK"]

    def test_terminal_command_logged(self, tmp_path):
        app = self._app(tmp_path)
        app._term_print = lambda *a, **k: None
        app._term_history = []
        app._term_hist_idx = -1
        app.laser = types.SimpleNamespace(send_cmd=lambda c: "$STATUS 40")
        app._term_send("$STATUS ?")
        wait_for(lambda: app._schedlog_q.qsize() >= 1, timeout=2.0)
        assert [r["msg"] for r in self._recs(app)] == [
            "[terminal] >> $STATUS ? | << $STATUS 40"]

    def test_send_error_is_logged(self, tmp_path):
        app = self._app(tmp_path)
        def boom(c): raise ConnectionError("laser closed the connection")
        app.laser = types.SimpleNamespace(send_cmd=boom)
        app._send("$STANDBY")
        wait_for(lambda: app._schedlog_q.qsize() >= 1, timeout=2.0)
        msgs = [r["msg"] for r in self._recs(app)]
        assert ">> $STANDBY | !! laser closed the connection" in msgs

    def test_client_relogin_event_reported(self):
        c = L.LaserClient("127.0.0.1", 23, login_user="VR70AB07")
        events = []
        c.on_event = events.append
        c.sock = _FakeSock(replies=["ERROR: PLEASE LOGIN", "LOGIN OK", "OK"])
        assert c.send_cmd("$FIRE") == "OK"
        assert len(events) == 1 and "re-login" in events[0]


# --------------------------------------------------------------------- #
#  Weather Station: frozen data must show Stale, not Online
# --------------------------------------------------------------------- #
class TestWeatherStale:
    def _app(self, stale_sec=180.0):
        app = make_app()
        app.weather_stale_sec = stale_sec
        app._wx_last_recnbr = None
        app._wx_recnbr_since = None
        app._weather_stale = False
        app._WX_FIELDS = L.WEATHER_FIELDS
        app._wx_vars = {k: FakeVar("-") for k in L.WEATHER_FIELDS}
        app._wx_status_var = FakeVar("Offline")
        app._wx_ts_var = FakeVar("-")
        app._wx_status_lbl = types.SimpleNamespace(config=lambda **k: None)
        app._WX_API_ALIAS = {"RecNbr": "RecNum"}
        return app

    def _rec(self, recnbr, when):
        return {"RecNbr": recnbr, "time_local": when.strftime("%Y-%m-%d %H:%M:%S"),
                "fields": {"AirT_C": 28.1, "BattV": 13.3}}

    def test_fresh_record_is_online(self):
        from datetime import datetime
        app = self._app()
        now = datetime(2026, 12, 2, 13, 34, tzinfo=L.TZ)
        stale, _ = app._weather_check_stale(self._rec(500, now), "live", now, 1000.0)
        assert stale is False

    def test_two_day_old_record_is_stale_immediately(self):
        # exactly the field case: /live still returns rec 164499 from 2026-11-30 15:11:36
        from datetime import datetime
        app = self._app()
        now = datetime(2026, 12, 2, 13, 34, tzinfo=L.TZ)
        rec = {"RecNbr": 164499, "time_local": "2026-11-30 15:11:36", "fields": {}}
        stale, reason = app._weather_check_stale(rec, "live", now, 1000.0)
        assert stale is True and "days old" in reason

    def test_recnbr_frozen_detected_even_with_clock_skew(self):
        from datetime import datetime, timedelta
        app = self._app(stale_sec=180)
        now = datetime(2026, 12, 2, 13, 0, tzinfo=L.TZ)
        rec = self._rec(700, now)
        assert app._weather_check_stale(rec, "live", now, 1000.0)[0] is False
        # same record keeps coming back; its timestamp looks fresh (clock ahead)
        later = now + timedelta(seconds=200)
        rec2 = self._rec(700, later)
        stale, reason = app._weather_check_stale(rec2, "live", later, 1200.0)
        assert stale is True and "unchanged" in reason

    def test_new_recnbr_resets(self):
        from datetime import datetime, timedelta
        app = self._app(stale_sec=180)
        now = datetime(2026, 12, 2, 13, 0, tzinfo=L.TZ)
        app._weather_check_stale(self._rec(700, now), "live", now, 1000.0)
        t2 = now + timedelta(seconds=170)
        assert app._weather_check_stale(self._rec(701, t2), "live", t2, 1170.0)[0] is False
        t3 = now + timedelta(seconds=300)
        assert app._weather_check_stale(self._rec(702, t3), "live", t3, 1300.0)[0] is False

    def test_averaged_stream_hourly_not_stale(self):
        from datetime import datetime, timedelta
        app = self._app(stale_sec=180)
        now = datetime(2026, 12, 2, 13, 50, tzinfo=L.TZ)
        rec = self._rec(465, now - timedelta(minutes=50))   # last hourly record
        assert app._weather_check_stale(rec, "averaged", now, 1000.0)[0] is False

    def test_ui_clears_values_and_shows_stale(self):
        app = self._app()
        logs = []
        app.log = logs.append
        rec = {"RecNbr": 164499, "time_local": "2026-11-30 15:11:36",
               "fields": {"AirT_C": 28.1}}
        app._update_weather_ui(rec, "2026-12-02 13:31:49", "live")
        assert app._wx_status_var.get().startswith("Stale")
        assert app._wx_vars["AirT_C"].get() == "-"            # frozen value NOT shown
        assert app._wx_ts_var.get().startswith("2026-11-30 15:11:36")
        assert len(logs) == 1 and "STALE" in logs[0]
        app._update_weather_ui(rec, "2026-12-02 13:32:19", "live")
        assert len(logs) == 1                                  # logged once per transition

    def test_ui_fresh_shows_data_time_and_recovers(self):
        from datetime import datetime
        app = self._app()
        logs = []
        app.log = logs.append
        app._weather_stale = True
        now = datetime.now(L.TZ)
        rec = self._rec(900, now)
        app._update_weather_ui(rec, "fetch-time", "live")
        assert app._wx_status_var.get() == "Online (live)"
        assert app._wx_vars["AirT_C"].get() == "28.1"
        assert app._wx_ts_var.get() == now.strftime("%Y-%m-%d %H:%M:%S")
        assert any("updating again" in m for m in logs)


class TestDatalogWriterThread:
    def test_write_enqueues_without_io_on_caller(self):
        app = make_app()
        app.datalog_enabled = True
        app._datalog_stop = threading.Event()
        app._datalog_q = queue.Queue()
        app._build_logger_row = lambda d, l: ["row", d, l]
        app._datalog_ensure_file = lambda: (_ for _ in ()).throw(AssertionError("I/O on caller"))
        app._datalog_write(1.0, 2.0)                  # main-thread side: enqueue only
        assert app._datalog_q.get_nowait() == ["row", 1.0, 2.0]

    def test_writer_io_writes_row(self, tmp_path):
        import io
        app = make_app()
        app.datalog_enabled = True
        app._datalog_stop = threading.Event()
        app._datalog_io_lock = threading.RLock()
        buf = io.StringIO()
        app._datalog_fh = buf
        app._datalog_path = str(tmp_path / "datalog_x.csv")
        app._datalog_ensure_file = lambda: None
        app._datalog_flash = lambda t, fn: None
        app._datalog_write_row_io(["a", 1, 2])
        assert buf.getvalue().strip() == "a,1,2"


# --------------------------------------------------------------------- #
#  Automation must not depend on the Tk main thread (2026-12-02 freeze)
# --------------------------------------------------------------------- #
def _real_tk_with_app_after():
    import tkinter as tk

    class T(tk.Tk):
        after = L.App.after
        after_cancel = L.App.after_cancel
        _drain_ui_q = L.App._drain_ui_q
    try:
        t = T()
    except tk.TclError:
        pytest.skip("no display")
    t.withdraw()
    t._ui_q = queue.Queue()
    t.after(30, t._drain_ui_q)
    return t


class TestWorkerAfterNonBlocking:
    def test_worker_after_returns_while_ui_blocked_and_runs_later(self):
        t = _real_tk_with_app_after()
        ran = []
        took = []

        def worker():
            t0 = time.monotonic()
            t.after(0, lambda: ran.append(1))     # the UI thread is blocked right now
            took.append(time.monotonic() - t0)
        th = threading.Thread(target=worker)
        th.start()
        time.sleep(0.5)                          # main (UI) thread "frozen": not pumping events
        th.join(timeout=2.0)
        assert not th.is_alive(), "worker must not wait for the frozen UI thread"
        assert took and took[0] < 0.1
        assert ran == []                         # not run yet: UI still blocked
        for _ in range(30):                      # UI resumes
            t.update()
            time.sleep(0.01)
        assert ran == [1]
        t.destroy()

    def test_worker_after_cancel_prevents_run(self):
        t = _real_tk_with_app_after()
        ran = []
        hs = []
        th = threading.Thread(target=lambda: hs.append(t.after(50, lambda: ran.append(1))))
        th.start()
        th.join()
        th2 = threading.Thread(target=lambda: t.after_cancel(hs[0]))
        th2.start()
        th2.join()
        for _ in range(20):
            t.update()
            time.sleep(0.01)
        assert ran == []
        t.destroy()

    def test_main_thread_after_is_plain_tk(self):
        t = _real_tk_with_app_after()
        ran = []
        aid = t.after(0, lambda: ran.append(1))
        assert isinstance(aid, str)              # normal Tk after-id
        for _ in range(10):
            t.update()
            time.sleep(0.01)
        assert ran == [1]
        t.destroy()


class _MainOnlyVar:
    """Tk-var stand-in that fails if read off the main thread"""
    def __init__(self, v):
        self.v = v

    def get(self):
        assert threading.current_thread() is threading.main_thread(), "Tk var read off main thread"
        return self.v


class TestVarCache:
    def test_worker_reads_cache_not_tk(self):
        app = make_app()
        app.safety_fire_enabled_var = _MainOnlyVar(True)
        app._var_cache = {"safety_fire_enabled": False}
        out = []
        th = threading.Thread(target=lambda: out.append(app._is_safety_fire_enabled()))
        th.start()
        th.join()
        assert out == [False]                    # cached value; the var was never touched

    def test_main_thread_reads_var(self):
        app = make_app()
        app.safety_fire_enabled_var = _MainOnlyVar(True)
        app._var_cache = {"safety_fire_enabled": False}
        assert app._is_safety_fire_enabled() is True

    def test_setup_var_cache_tracks_writes(self):
        import tkinter as tk
        try:
            root = tk.Tk()
        except tk.TclError:
            pytest.skip("no display")
        root.withdraw()
        app = make_app()
        app.roof_auto_sched_var = tk.BooleanVar(master=root, value=False)
        app._var_cache = {}
        app._setup_var_cache()
        assert app._var_cache["roof_auto_sched"] is False
        app.roof_auto_sched_var.set(True)        # user ticks the box
        out = []
        th = threading.Thread(target=lambda: out.append(app._roof_auto_on()))
        th.start()
        th.join()
        assert out == [True]
        root.destroy()


class TestRunnerSnapshot:
    def test_snapshot_matches_live_program(self):
        from datetime import datetime
        app = make_app()
        prog = {"mode": FakeVar("everyday"), "start": FakeVar("00:25"),
                "end": FakeVar("23:35"), "once_date": FakeVar(""), "sel_dates": set()}
        app.programs = [prog]
        snap = app._program_snapshot(prog)
        now = datetime(2026, 12, 2, 12, 43, tzinfo=L.TZ)
        assert app._next_occurrence_for(snap, now) == app.compute_next_occurrence(0, now)

    def test_snapshot_is_frozen(self):
        prog = {"mode": FakeVar("everyday"), "start": FakeVar("00:25"),
                "end": FakeVar("23:35"), "once_date": FakeVar(""), "sel_dates": {1}}
        snap = L.App._program_snapshot(prog)
        prog["mode"].set("once")
        prog["sel_dates"].add(2)
        assert snap["mode"].get() == "everyday"
        assert snap["sel_dates"] == {1}


class TestSafetyOffMainThread:
    def test_rain_edge_triggers_stop_on_poller_thread(self):
        app = make_app()
        app.rain_stale_sec = 10.0
        app.rain_api_timeout = 1.0
        app.rain_decision_mode = "api"
        app.rain_intensity_threshold = 0.2
        app._rain_is_raining = False
        app._fetch_rain_data = lambda timeout=2.5: {
            "ok": True, "is_raining": True, "online": True,
            "intensity": {"value": 5.0}, "accumulation": {"total": {"value": 1.0}},
            "timestamp": ""}
        app.after = lambda *a, **k: None          # UI updates queued, never run here
        called = []
        app._on_rain_started = lambda: called.append(threading.current_thread().name)
        th = threading.Thread(target=app._rain_poll_once, name="RainPoller")
        th.start()
        th.join()
        assert called == ["RainPoller"]           # safety action ran on the poller itself

    def test_safety_monitor_loop_runs_both_checks(self):
        app = make_app()
        app._safety_stop = threading.Event()
        hits = {"roof": 0, "temp": 0}
        app._monitor_roof_during_fire = lambda: hits.__setitem__("roof", hits["roof"] + 1)
        app._temp_monitor_tick = lambda: hits.__setitem__("temp", hits["temp"] + 1)
        th = threading.Thread(target=app._safety_monitor_loop)
        th.start()
        time.sleep(2.3)
        app._safety_stop.set()
        th.join(timeout=2)
        assert hits["roof"] >= 2 and hits["temp"] >= 2

    def test_delayed_roof_close_uses_thread_timer(self):
        app = make_app()
        app._is_roof_auto_close_enabled = lambda: True
        app._get_roof_status_cached = lambda: "ON"
        app._schedule_roof_close_if_open("test", 0)
        h = app._delayed_close_after_ids[0]
        assert isinstance(h, threading.Timer)
        app._cancel_delayed_roof_close(0)
        assert app._delayed_close_after_ids == {}
        h.join(timeout=1)
        assert not h.is_alive()


class TestNonBlockingAutoPopups:
    def test_auto_restart_uses_notice(self, monkeypatch):
        app = make_app()
        app._in_auto_restart = True
        boxes, notes = [], []
        monkeypatch.setattr(L.messagebox, "showwarning", lambda *a, **k: boxes.append(a))
        app._notify = lambda t, m: notes.append(t)
        app._alert("Rain Detected", "x")
        assert boxes == [] and notes == ["Rain Detected"]

    def test_worker_thread_uses_notice(self, monkeypatch):
        app = make_app()
        app._in_auto_restart = False
        boxes, notes = [], []
        monkeypatch.setattr(L.messagebox, "showwarning", lambda *a, **k: boxes.append(a))
        app._notify = lambda t, m: notes.append(t)
        th = threading.Thread(target=lambda: app._alert("Telemetry", "x"))
        th.start()
        th.join()
        assert boxes == [] and notes == ["Telemetry"]

    def test_user_action_keeps_message_box(self, monkeypatch):
        app = make_app()
        app._in_auto_restart = False
        boxes, notes = [], []
        monkeypatch.setattr(L.messagebox, "showwarning", lambda *a, **k: boxes.append(a))
        app._notify = lambda t, m: notes.append(t)
        app._alert("Laser Not Connected", "x")
        assert len(boxes) == 1 and notes == []

    def test_on_ui_from_worker_is_queued(self):
        app = make_app()
        posted, direct = [], []
        app.after = lambda ms, fn=None, *a: posted.append(fn)
        th = threading.Thread(target=lambda: app._on_ui(direct.append, 1))
        th.start()
        th.join()
        assert direct == [] and len(posted) == 1
        posted[0]()
        assert direct == [1]
