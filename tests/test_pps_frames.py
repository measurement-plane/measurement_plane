import unittest
from measurement_plane.utils.pps_frames import PPSFrameLayout, PPS_PS


class PPSFramesTests(unittest.TestCase):
    def test_default_and_long_requests_are_one_second(self):
        for duration in (1, 60, 900):
            layout = PPSFrameLayout(duration)
            self.assertEqual(layout.duration_s, 1)
            self.assertEqual(layout.label(layout.parse("1700000000")), "1700000000")

    def test_suffix_is_an_integer_index_and_round_trips(self):
        layout = PPSFrameLayout(.01)
        self.assertNotEqual(layout.parse("1700000000.1"), layout.parse("1700000000.10"))
        for slot in range(100):
            label = "1700000000.%d" % slot
            self.assertEqual(layout.label(layout.parse(label)), label)

    def test_nondivisor_has_a_short_final_frame_and_exact_boundaries(self):
        layout = PPSFrameLayout(.3)
        self.assertEqual(layout.slots, 4)
        self.assertEqual(layout.bounds(layout.parse("7.3")), (7, 900_000_000_000, PPS_PS))
        self.assertEqual(layout.next_boundary(7, PPS_PS), layout.parse("8.0"))
        self.assertEqual(layout.next_boundary(7, 950_000_000_000), layout.parse("8.0"))
        for slot in range(4):
            ordinal = layout.ordinal(7, slot)
            self.assertEqual(layout.at_time_ps(layout.start_ps(ordinal)), ordinal)

    def test_invalid_durations_and_labels_are_rejected(self):
        for duration in (0, -1, float("inf"), float("nan"), 1e-13):
            with self.assertRaises(ValueError): PPSFrameLayout(duration)
        for label in ("7.10", "7.x", "7.1.2", "7", "7.-1"):
            with self.assertRaises(ValueError): PPSFrameLayout(.1).parse(label)
