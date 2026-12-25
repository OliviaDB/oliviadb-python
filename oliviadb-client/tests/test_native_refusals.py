# SPDX-License-Identifier: Apache-2.0
"""What the decoder reads and what it refuses of a descriptor and its rows (spec
native-protocol.md section 5, "What a client refuses"). The cases are a copy of the spec's
conformance/native-refusals.json, checked by its hash (OliviaDB/oliviadb#967)."""

import hashlib
import json
import pathlib
import unittest
from decimal import Decimal

from oliviadb.native import NativeProtocolError, Rows, _describe

SPEC_SHA256 = "c6256394d389788090cf521a948e4f27a5799a09e1607bfaddec679e45be0451"
RAW = (pathlib.Path(__file__).parent / "conformance" / "native-refusals.json").read_bytes()


def read(describe: str, rows: str) -> None:
    """Everything a caller can ask of an answer."""
    i, desc = _describe(bytes.fromhex(describe))
    r = Rows(frames=[(bytes.fromhex(rows), {i: desc})])
    for node in r.nodes():
        node.key_parts()
        node.segment()
        for f in node.desc.fields:
            node.str(f), node.int(f), node.decimal(f), node.timestamp(f), node.date(f), node.json(f)
    r.to_json(False)
    r.to_json(True)


class NativeRefusals(unittest.TestCase):
    def test_the_case_file_is_the_specs(self):
        self.assertEqual(hashlib.sha256(RAW).hexdigest(), SPEC_SHA256)

    def test_each_case(self):
        for c in json.loads(RAW)["cases"]:
            with self.subTest(c["name"]):
                if c["outcome"] == "read":
                    read(c["describe"], c["rows"])
                else:
                    with self.assertRaises(NativeProtocolError):
                        read(c["describe"], c["rows"])

    def test_a_decimal_of_more_than_28_digits_keeps_its_digits(self):
        case = next(c for c in json.loads(RAW)["cases"] if c["name"] == "valid")
        i, desc = _describe(bytes.fromhex(case["describe"]))
        # 31 digits in the 16 bytes of a packed decimal, in the place of the case's balance.
        _, wide = _describe(bytes.fromhex(case["describe"]))
        digits = "1234567890123456789012345678901"
        node = Rows(frames=[(bytes.fromhex(case["rows"]), {i: desc})]).nodes()[0]
        node._data = bytes.fromhex(digits + "c")
        node._trim = []
        f = wide.field("balance")
        object.__setattr__(f, "offset", 0)
        object.__setattr__(f, "length", 16)
        object.__setattr__(f, "presence", None)
        self.assertEqual(node.decimal(f), Decimal(digits[:-2] + "." + digits[-2:]))


if __name__ == "__main__":
    unittest.main()
