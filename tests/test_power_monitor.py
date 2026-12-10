import unittest
from datetime import datetime, timedelta, timezone

from power_monitor import PowerMonitor, State

BASE = datetime(2026, 1, 1, tzinfo=timezone.utc)


class PowerTests(unittest.TestCase):
    def setUp(self):
        self.monitor = PowerMonitor()
        self.monitor.scanner_health(True, 0, BASE)

    def packet(self, seconds, sequence=None):
        return self.monitor.packet(seconds, BASE + timedelta(seconds=seconds),
                                   int(seconds*10)+1 if sequence is None else sequence)

    def tick(self, seconds):
        return self.monitor.tick(seconds, BASE + timedelta(seconds=seconds))

    def turn_on(self):
        self.packet(1)
        self.packet(2)
        return self.packet(3)

    def test_normal_beacon(self):
        event = self.turn_on()
        self.assertEqual(event.state, State.ON)
        self.assertEqual(event.reason, "observation")
        self.assertEqual(event.first_packet_at, BASE+timedelta(seconds=1))
        self.assertEqual(event.confirmed_at, BASE+timedelta(seconds=3))
        for seconds in range(4, 200):
            self.assertIsNone(self.packet(seconds))
            self.assertIsNone(self.tick(seconds))

    def test_13_and_30_second_gaps(self):
        self.turn_on()
        self.assertIsNone(self.tick(16))
        self.assertIsNone(self.tick(33))
        self.assertEqual(self.monitor.state, State.ON)

    def test_loss_over_45_seconds_and_no_duplicates(self):
        self.turn_on()
        self.assertIsNone(self.tick(47.9))
        event = self.tick(48)
        self.assertEqual(event.state, State.OFF)
        self.assertEqual(event.effective_at, BASE+timedelta(seconds=3))
        self.assertEqual(event.last_packet_at, event.effective_at)
        self.assertIsNone(event.previous_seconds)  # Initial true ON onset is unknown.
        self.assertIsNone(self.tick(100))

    def test_one_packet_does_not_restore(self):
        self.turn_on()
        self.tick(48)
        self.assertIsNone(self.packet(50))
        self.assertIsNone(self.tick(51))
        self.assertEqual(self.monitor.state, State.OFF)

    def test_three_packets_restore_and_keep_first_confirmation(self):
        self.turn_on()
        self.tick(48)
        self.packet(50)
        self.packet(51)
        event = self.packet(52)
        self.assertEqual(event.state, State.ON)
        self.assertEqual(event.effective_at, BASE+timedelta(seconds=50))
        self.assertEqual(event.confirmed_at, BASE+timedelta(seconds=52))
        self.assertEqual(event.previous_seconds, 47)

    def test_confirmation_window_expires(self):
        self.packet(1)
        self.packet(2)
        self.assertIsNone(self.packet(18))
        self.packet(19)
        self.assertEqual(self.packet(20).state, State.ON)

    def test_cached_sequence_is_not_fresh(self):
        self.packet(1, 1)
        self.packet(2, 1)
        self.packet(3, 1)
        self.assertEqual(self.monitor.state, State.UNKNOWN)
        self.packet(4, 2)
        self.assertEqual(self.packet(5, 3).state, State.ON)

    def test_bluetooth_failure_is_unknown(self):
        self.turn_on()
        event = self.monitor.scanner_health(False, 10, BASE+timedelta(seconds=10))
        self.assertEqual(event.state, State.UNKNOWN)
        self.assertIsNone(self.tick(1000))
        self.assertIsNone(self.packet(1001))

    def test_scanner_recovery_requires_new_observation(self):
        self.turn_on()
        self.monitor.scanner_health(False, 10, BASE+timedelta(seconds=10))
        self.monitor.scanner_health(True, 100, BASE+timedelta(seconds=100))
        self.assertIsNone(self.tick(101))
        self.packet(102)
        self.packet(103)
        self.assertEqual(self.packet(104).reason, "observation")

    def test_startup_grace(self):
        self.assertIsNone(self.tick(45))
        self.assertIsNone(self.tick(59.9))
        event = self.tick(60)
        self.assertEqual(event.state, State.OFF)
        self.assertFalse(event.boundary_known)
        self.assertEqual(event.effective_at, event.confirmed_at)
        self.assertEqual(event.reason, "observation")

    def test_wall_clock_correction_does_not_change_timeout(self):
        self.turn_on()
        event = self.monitor.tick(48, BASE-timedelta(hours=1))
        self.assertEqual(event.state, State.OFF)

    def test_silence_after_recovery_keeps_full_grace(self):
        self.turn_on()
        self.monitor.scanner_health(False, 10, BASE)
        self.monitor.scanner_health(True, 100, BASE)
        self.assertIsNone(self.tick(145))
        self.assertEqual(self.tick(160).state, State.OFF)

    def test_unknown_period_does_not_supply_duration(self):
        self.turn_on()
        self.monitor.scanner_health(False, 10, BASE)
        self.monitor.scanner_health(True, 20, BASE)
        self.packet(21)
        self.packet(22)
        self.assertIsNone(self.packet(23).previous_seconds)


if __name__ == "__main__":
    unittest.main()
