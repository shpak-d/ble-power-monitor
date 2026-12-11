import unittest
from datetime import datetime, timedelta, timezone
from hybrid_monitor import HybridPowerMonitor, HybridSettings
from power_monitor import State

class HybridTests(unittest.TestCase):
    def setUp(self):
        self.m = HybridPowerMonitor(HybridSettings(), start_mono=0)
        self.t = datetime(2026, 12, 11, tzinfo=timezone.utc)
        self.m.scanner_health(True, 0, self.t)
    def utc(self, t):
        return self.t + timedelta(seconds=t)
    def wifi(self, t, esp, router=True):
        return self.m.wifi_result(esp, router, t, self.utc(t))
    def tick(self, t):
        return self.m.tick(t, self.utc(t))
    def on(self):
        self.wifi(0, True)
        self.assertEqual(self.wifi(2, True).state, State.ON)
    def outage(self, router=True):
        self.on()
        for t in range(4, 18, 2):
            self.wifi(t, False, router)
            self.assertIsNone(self.tick(t))
        self.wifi(18, False, router)
        event = self.tick(18)
        self.assertEqual(event.state, State.OFF)
        self.assertEqual(event.effective_at, self.utc(2))
        return event
    def test_wifi_only(self):
        self.on()
        for t in range(4, 64, 2):
            self.wifi(t, True)
            self.assertIsNone(self.tick(t))
        self.assertEqual(self.m.state, State.ON)
    def test_outage_and_restore(self):
        self.outage()
        self.assertIsNone(self.wifi(20, True))
        e = self.wifi(22, True)
        self.assertEqual(e.state, State.ON)
        self.assertEqual(e.previous_seconds, 18)
    def test_router_down_counts_as_off(self):
        self.outage(False)
    def test_ble_reserve(self):
        self.on()
        for t in range(4, 40, 2):
            self.wifi(t, False, False)
            if t % 4 == 0:
                self.m.packet(t, self.utc(t), t)
            self.assertIsNone(self.tick(t))
        self.assertEqual(self.m.state, State.ON)
    def test_ble_restore(self):
        self.outage(False)
        self.assertIsNone(self.m.packet(20, self.utc(20), 1))
        self.assertIsNone(self.m.packet(22, self.utc(22), 2))
        self.assertEqual(self.m.packet(24, self.utc(24), 3).state, State.ON)
    def test_local_ping_error(self):
        self.on()
        self.wifi(18, None)
        self.assertEqual(self.tick(18).state, State.UNKNOWN)
    def test_scanner_failure_wifi_still_works(self):
        self.on()
        self.m.scanner_health(False, 3, self.utc(3))
        self.wifi(18, True)
        self.assertIsNone(self.tick(18))
        self.assertEqual(self.m.state, State.ON)
    def test_scanner_fault_with_no_wifi(self):
        self.on()
        self.m.scanner_health(False, 3, self.utc(3))
        for t in range(4, 20, 2):
            self.wifi(t, False)
        self.assertEqual(self.tick(18).state, State.UNKNOWN)
    def test_single_ping_does_not_restore(self):
        self.outage()
        self.wifi(20, True)
        self.wifi(22, False)
        self.assertEqual(self.m.state, State.OFF)

if __name__ == '__main__':
    unittest.main()
