# SPDX-License-Identifier: Apache-2.0
"""Property-based fuzzing (Hypothesis) of the decoders of what a server sends: DESCRIBE and ROWS
bodies of the native protocol (``native._fuzz_frames``). Arbitrary bytes, and mutations of a
well-formed DESCRIBE and ROWS pair, must decode or raise ``NativeProtocolError``, never another
exception. check.sh runs this in the tools environment, where Hypothesis is installed (its
version and hashes in requirements-lint.txt); without Hypothesis the property tests are
skipped and say so. OLIVIADB_FUZZ_EXAMPLES sets the examples per property (default 2000)."""

from __future__ import annotations

import os
import unittest

from oliviadb.native import NativeProtocolError, Rows, _describe, _fuzz_frames

try:
    from hypothesis import HealthCheck, given, settings
    from hypothesis import strategies as st
except ImportError:  # the client's test matrix runs without it; check.sh runs with it
    st = None

EXAMPLES = int(os.environ.get("OLIVIADB_FUZZ_EXAMPLES", "2000"))

# The seed of the Rust client's fuzz target (oliviadb-rust fuzz/seeds/frames/describe-rows):
# a DESCRIBE of descriptor 1 (type Acct, key id string(6), fields name, balance, opened) and a
# ROWS body with one node of it, laid out as spec native-protocol.md sections 5 and 6 say.
SEED = bytes.fromhex(
    "000096015a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a04416363740441636374"
    "000100000102696409737472696e67283629000662696e617279180301046e616d650a737472696e672831302900"
    "000a0001020762616c616e63650d646563696d616c2831382c3229000a08020103066f70656e6564046461746500"
    "12040001000001000705456e74727901002d050000000000000009044163637401000841303030303100011203416e"
    "6e000000000000303900004a38000000"
)


class Seed(unittest.TestCase):
    def test_the_seed_decodes_to_one_node(self) -> None:
        self.assertEqual(_fuzz_frames(SEED), 1)

    def test_a_node_without_a_parent_at_the_depth_above_is_a_protocol_error(self) -> None:
        # Found by the Rust client's fuzz target (its regression input
        # rows-depth-without-parent): the Python decoder raised IndexError.
        n = int.from_bytes(SEED[1:3], "big")
        i, desc = _describe(SEED[3 : 3 + n])
        rows = bytearray(SEED[3 + n + 3 :])
        # flags, version (8 bytes), base "Acct" (5 bytes), then the node: descriptor 1, depth 0.
        self.assertEqual(rows[15], 0)
        rows[15] = 2
        with self.assertRaises(NativeProtocolError):
            Rows(frames=[(bytes(rows), {i: desc})]).to_json(False)


class Regressions(unittest.TestCase):
    def test_a_date_outside_the_years_of_datetime_is_formatted(self) -> None:
        # Found by Hypothesis: the seed with byte 194 (in the date field of the node) set to 1
        # raised OverflowError from datetime. The date is formatted as the other clients do.
        b = bytearray(SEED[:201])
        b[194] = 1
        self.assertEqual(_fuzz_frames(bytes(b)), 1)
        from oliviadb.native import date_text

        self.assertEqual(date_text(-719_163), "0000-12-31")
        self.assertEqual(date_text(2_932_897), "10000-01-01")


@unittest.skipIf(st is None, "Hypothesis is not installed (check.sh runs this test with it)")
class Fuzz(unittest.TestCase):
    if st is not None:

        @settings(max_examples=EXAMPLES, deadline=None, suppress_health_check=list(HealthCheck))
        @given(st.binary(max_size=4096))
        def test_arbitrary_bytes_decode_or_are_refused(self, b: bytes) -> None:
            _fuzz_frames(b)

        @settings(max_examples=EXAMPLES, deadline=None, suppress_health_check=list(HealthCheck))
        @given(
            st.lists(st.tuples(st.integers(0, len(SEED) - 1), st.integers(0, 255)), min_size=1, max_size=8),
            st.integers(3, len(SEED)),
        )
        def test_mutations_of_a_well_formed_pair_decode_or_are_refused(
            self, edits: list[tuple[int, int]], cut: int
        ) -> None:
            b = bytearray(SEED[:cut])
            for i, v in edits:
                if i < len(b):
                    b[i] = v
            _fuzz_frames(bytes(b))


# Inputs that once failed a client's decoder (the Rust client's fuzz/regressions/frames, found by
# cargo-fuzz and Jazzer); each must decode or be refused as a protocol error here too.
REGRESSIONS = {
    "date-beyond-localdate": (
        "000096015a5a5a5a5a5a5aa6a5a5a5a5a5a5a65a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a0441636374044163"
        "6374000100000102696409737472696e67283629000662696e617279180301046e616d650a737472696e6728"
        "31302900000a0001020762616c616e63650d646563696d616c2831382c3229000a08020303066f70656e6564"
        "04646174650012050001000001000705456e74727901002d0500000000000000090441636374010008413030"
        "30303100011203416e6e00000000000000008f00000000000000"
    ),
    "length-overflows-int": ("ffffff73747269ffff0000000000000000000000000000000000000000000000ffffffff07ffff1700"),
    "overlapping-fixed-strings": (
        "000096015a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a2f5a5a5a5a5a5a5a5a2f0441636374044163"
        "6374000100000102696409737472696e67283329000662696e617279180301046e616d650a737472696e6728"
        "30352900000a0001020762616c616e63650d737472696e67282831382c322908000a020103066f703d6e6564"
        "04646174650012040001000001000705456e74727901002d0500000000000000090441636b74010008703041"
        "3020ab00011203416eee000000002e0030ffffff193900004a38000000000096015a5a5a5a5a5a5a5a5a5a5a"
        "5a5a5a5a5a5a5a5a5a5a5a5a535a5a5a5a5a5a5a5a5a04416363740441636374000100000102696409737472"
        "696e67283629000662696e617279180301046e616d650a737472696e672831302900000a0001020762616c61"
        "6e63650d646563696d616c2831382c3229000a08020303066f70656e65640464617465000096015a5a5a5a5a"
        "5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a0441636374044163637400010000010269"
        "6409737472696e67283329000662696e617279180301046e616d650a0000fc00000000780df3000d0d1d972c"
        "3229000a08020303066f70656e6564046461746500737472696e672830352900000a0001020762616c616e63"
        "650d646563696d616c2831382c0400001201000001000705456e74727901002d0500000000005d0009044163"
        "63740100084130303229000a08020103066f70656e656404646174650112040001000001000705456e747279"
        "01002d0500000000000000090441636b7412040001000001000705456e74727901002d050000000000000009"
        "044163637401000841303030303100000000000000000d353535000000000030390000353535353535353535"
        "35353535353535353535354a3800353535353535353535353535350d0d0d0d0d0d0d0d1d0d0d0d0d00050000"
        "00000000000078"
    ),
    "rows-depth-without-parent": (
        "0500000000000000780d0d0d0d0d1d973666390d0d0d0d0d0d0d0d0d0dbe0000000000000000000000000000"
        "0000000000000000000000000000000000000000000000000000000000000000000000000000000000000000"
        "000000000d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d1d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d"
        "0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d090d0d1d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d"
        "0d0d0d0d0d1d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d090d0d1d"
        "0d0d0d0d0d0d0d387374670d0d0d0d0d1d0d0d0d0d0d0d0d38737467285a3229"
    ),
    "tail-length-overflows": (
        "000096015a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a000000005a5a5a5a5a5a5a5a5a5a0441636374044163"
        "6374000100000102696409737472696e67283329000662696e617279180301046e616d650a737472696e6728"
        "31302900000a0001020762616c616e63650d646563696d616c2830392c3229010a08020103066f70656e6564"
        "04646174650012040001000001000705456e74727901002d0500000000000000090441636374010008413030"
        "30013100011203416e6e000000000000303900004a38000000000096015a5a5a5a5a5a5a5a5a5a5a5a5a5a5a"
        "5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a04416363740441636374000101010102696409737472696e672836"
        "29000662696e617279180301046e616d650a737472696e672831302900000a0001020762616c616e63650d64"
        "6563696d616c2831000096010100000b625a5a695a00000000000000010000000000002c0000000000000000"
        "00000000000000000000000000000000000000fffd005a000000000000000000000000000000000000000025"
        "0000000000000000000000000000000000000000000000000000000000000000000000000000000000000000"
        "0000000000000000000000000000000000000000000000000000000000000000000000000000000000000000"
        "000000000000010101010101010101000096015a5a5a06625a5a695a5a5a0000000000000000000000002000"
        "000000000000000000000000000000382c3229000a08020103066f70656e656404646174650012040001005a"
        "5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a000000005a5a5a5a5a5a5a5a5a5a044163637404416363740001000001"
        "02696409737472696e67283329000662696e617279180301046e616d650a737472696e672831302900000a00"
        "01020762616c616e63650d646563696d616c2831382c3229010a08020103066f70656e656404646174650012"
        "040001000001000705456e74727901002d05000000000000000904416363740100084130303001315a5a5a05"
        "00ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"
        "ffffffffffffffffffffffffffffffffffffffffffffffffffffffff001d000007fdff6a00ffffff00000000"
        "00010000000000002c0000000000000000008181818181818181818181818181818181818181818181818181"
        "8181818181818181818181818181818181818181818100000000000000000000000000000000000000000000"
        "0000000000000000000000000000000000000000000000000000000600000000000101010101010101010101"
        "0101010101010101010101010101010101010101010101010101010101010101010101010101010101010101"
        "0101010101010101010101010101010101010101010101010101010101010101010101010101010101010101"
        "01ffffff0000000200000000000000005b000001010101010101010101010101010101010001010101010101"
        "0101010101010101010101010101010101000000000000000000000101010101010101010101010101015701"
        "010101010101010101010096015a5a5a5a01010100003f00000000000000000000015a5a0001000af50a0a0a"
        "1d000007"
    ),
}


class SharedRegressions(unittest.TestCase):
    def test_every_input_decodes_or_is_refused(self) -> None:
        for name, h in REGRESSIONS.items():
            with self.subTest(name):
                _fuzz_frames(bytes.fromhex(h))


if __name__ == "__main__":
    unittest.main()
