"""The storage audit permits Float64 parsing roundoff, never Float32 narrowing."""
import math
import struct

import pytest

from tests.test_webots_pipeline_live import assert_float64_values


def test_float64_boundary_accepts_one_ulp_and_rejects_two():
    value = -1.574457909119728e-8
    neighbor = math.nextafter(value, -math.inf)
    assert assert_float64_values(neighbor, value) == 1
    with pytest.raises(AssertionError):
        assert_float64_values(math.nextafter(neighbor, -math.inf), value)


def test_float32_narrowing_is_rejected():
    value = 30.0051493062403
    narrowed = struct.unpack("f", struct.pack("f", value))[0]
    with pytest.raises(AssertionError):
        assert_float64_values({"translation": [narrowed]}, {"translation": [value]})


@pytest.mark.parametrize("actual,expected", [({}, {"x": 0.0}), ([1.0], [1.0, 2.0]), (math.nan, 0.0)])
def test_missing_values_and_nonfinite_values_are_rejected(actual, expected):
    with pytest.raises(AssertionError):
        assert_float64_values(actual, expected)
