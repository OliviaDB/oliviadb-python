# SPDX-License-Identifier: Apache-2.0
"""`decimal.Decimal`, which a decimal field is, against the arithmetic cases of the specification:
`conformance/decimal-arithmetic.json`, kept here as a copy with its hash pinned."""

import decimal
import hashlib
import json
import os
import unittest

FILE = os.path.join(os.path.dirname(__file__), "conformance", "decimal-arithmetic.json")
# SHA-256 of conformance/decimal-arithmetic.json in oliviadb-spec.
SHA256 = "6a6a0c12e904809486f0f45fb2e3fb45c09e24a9677369a112a1aa6b02d2d292"
ROUNDING = {
    "exact": decimal.ROUND_DOWN,
    "down": decimal.ROUND_DOWN,
    "up": decimal.ROUND_UP,
    "floor": decimal.ROUND_FLOOR,
    "ceiling": decimal.ROUND_CEILING,
    "half-up": decimal.ROUND_HALF_UP,
    "half-even": decimal.ROUND_HALF_EVEN,
}


def text(value: decimal.Decimal) -> str:
    out = format(value, "f")
    return out.lstrip("-") if value == 0 else out


class DecimalArithmetic(unittest.TestCase):
    def setUp(self) -> None:
        with open(FILE, "rb") as f:
            raw = f.read()
        self.assertEqual(hashlib.sha256(raw).hexdigest(), SHA256)
        self.cases = json.loads(raw)

    def test_multiply(self) -> None:
        for case in self.cases["multiply"]:
            product = decimal.Decimal(case["a"]) * decimal.Decimal(case["b"])
            self.assertEqual(text(product), case["product"], case)

    def test_round(self) -> None:
        for case in self.cases["round"]:
            value = decimal.Decimal(case["value"])
            out = value.quantize(decimal.Decimal(1).scaleb(-case["scale"]), rounding=ROUNDING[case["mode"]])
            if case.get("error"):
                self.assertNotEqual(out, value, case)  # an exact rounding would have dropped a digit
            else:
                self.assertEqual(text(out), case["result"], case)


if __name__ == "__main__":
    unittest.main()
