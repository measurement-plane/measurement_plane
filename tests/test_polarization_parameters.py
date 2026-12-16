import math
import unittest

from measurement_plane.utils.polarization_parameters import (
    jones_state, polarization_parameters, polarization_properties, projection_parameters,
)


class PolarizationParametersTests(unittest.TestCase):
    def test_oz_states_and_phase_convention(self):
        root = math.sqrt(.5)
        expected = {"H": (1, 0), "V": (0, 1), "D": (root, root),
                    "A": (root, -root), "R": (root, -1j * root), "L": (root, 1j * root)}
        for name, target in expected.items():
            state = jones_state(**projection_parameters(name))
            overlap = sum(complex(a).conjugate() * b for a, b in zip(target, state))
            self.assertAlmostEqual(abs(overlap) ** 2, 1)
        self.assertEqual(projection_parameters('r'), {'theta_deg':45, 'phase_deg':-90})

    def test_periods_and_invalid_values(self):
        self.assertEqual(polarization_parameters(-45, 270), {'theta_deg':135, 'phase_deg':-90})
        for value in (None, True, '45', float('nan'), float('inf')):
            for field in ('theta_deg','phase_deg'):
                with self.subTest(value=value,field=field), self.assertRaises(ValueError):
                    polarization_parameters(**{'theta_deg':0,field:value})
        with self.assertRaises(ValueError): projection_parameters('bad')
        self.assertEqual(set(polarization_properties()), {'theta_deg','phase_deg'})
