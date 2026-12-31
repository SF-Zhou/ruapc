"""Exact unit conversion for the demo's Python benchmark options.

>>> seconds("5m"), milliseconds("1.5s"), microseconds("50us"), byte_count("2MiB")
(300, 1500, 50, 2097152)
>>> seconds("1500ms")
Traceback (most recent call last):
...
argparse.ArgumentTypeError: '1500ms' cannot be represented as a whole number of seconds
"""

from argparse import ArgumentTypeError
from fractions import Fraction
import re


def _quantity(units, base, name):
    def parse(text):
        match = re.fullmatch(r"(\d+(?:\.\d+)?)\s*([A-Za-zµ]+)", text.strip())
        if not match or match[2] not in units:
            raise ArgumentTypeError(
                f"expected a number with a unit in {', '.join(units)}"
            )
        value = Fraction(match[1]) * units[match[2]] / units[base]
        if value.denominator != 1 or not 0 <= value < 1 << 64:
            raise ArgumentTypeError(
                f"{text!r} cannot be represented as a whole number of {name}"
            )
        return int(value)

    return parse


_TIME_NS = {
    "ns": 1,
    "us": 1000,
    "µs": 1000,
    "ms": 10**6,
    "s": 10**9,
    "m": 60 * 10**9,
    "h": 3600 * 10**9,
    "d": 86400 * 10**9,
}
microseconds = _quantity(_TIME_NS, "us", "microseconds")
milliseconds = _quantity(_TIME_NS, "ms", "milliseconds")
seconds = _quantity(_TIME_NS, "s", "seconds")
byte_count = _quantity(
    {"B": 1, "kB": 1000, "KB": 1000, "MB": 10**6, "KiB": 1024, "MiB": 1 << 20},
    "B",
    "bytes",
)
