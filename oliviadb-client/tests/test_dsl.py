# SPDX-License-Identifier: Apache-2.0
"""The typed layer's runtime without a server: values as the network API writes them
(docs/network-api.md, "Values"), paths as spec/path-keys.md encodes them, and decoding by the tables
generated code gives (a layout other than the generated one is SchemaMismatchError; a field the
answer does not show is a DecodeError naming it, never a default). The typed code against a live
server is tested in the core (tests/codegen_python.rs)."""

from __future__ import annotations

import datetime
import json
import os
import sys
import unittest
from dataclasses import dataclass, field
from decimal import Decimal
from typing import ClassVar

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from oliviadb.dsl import (
    Cut,
    DecodeError,
    F,
    ModelType,
    NodePath,
    Path,
    Ref,
    SchemaMismatchError,
    Twin,
    adapt,
    c_date,
    c_dec,
    c_ref_keyed,
    c_str,
    c_ts,
    change_of,
    compatible,
    cuts_of,
    decode,
    default_of,
    encode_fields,
    json_default,
    to_json,
)


@dataclass(frozen=True, kw_only=True)
class KindA:
    MEMBER: ClassVar[str] = "a"
    x: str


@dataclass(frozen=True, kw_only=True)
class KindB:
    MEMBER: ClassVar[str] = "b"


@dataclass(frozen=True, kw_only=True)
class Account:
    number: str
    balance: Decimal
    kind: KindA | KindB


KIND = F("kind", c_str, True, {"a": (KindA, {"x": F("x_val", c_str)}), "b": (KindB, {})})
ACCOUNT: ModelType[Account] = ModelType(
    tpath="Customer/Account",
    layout="sha256:aa",
    cls=Account,
    numbered=(
        (1, "balance", "decimal(18,2)"),
        (2, "kind", '{"enum":[{"name":"a","value":"A"},{"name":"b","value":"B"}]}'),
        (3, "x_val", "string(4)"),
        (5, "memo", "string(10)"),
    ),
    key={"number": F("number", c_str)},
    twin=False,
    fields={"balance": F("balance", c_dec), "kind": KIND},
    children={},
    decl={"balance": F("balance", c_dec), "kind": KIND},
    writable=("balance", "kind"),
)


class DslTest(unittest.TestCase):
    def test_values_as_the_network_api_writes_them(self) -> None:
        self.assertEqual(c_dec("-12.50"), Decimal("-12.50"))
        self.assertEqual(to_json(Decimal("-12.50")), "-12.50")
        self.assertEqual(to_json(Decimal("1E+2")), "100")
        self.assertIsNone(c_dec("1.2.3"))
        self.assertIsNone(c_dec("****"))
        self.assertEqual(c_date("2000-03-01"), datetime.date(2000, 3, 1))
        t = c_ts("1970-01-02T00:00:01.5Z")
        self.assertEqual(t, datetime.datetime(1970, 1, 2, 0, 0, 1, 500000, datetime.timezone.utc))
        self.assertEqual(to_json(t), "1970-01-02T00:00:01.500000Z")
        self.assertEqual(to_json(2**53), str(2**53))
        with self.assertRaises(ValueError):
            to_json(datetime.datetime(2000, 1, 1))  # not an instant: no time zone

    def test_paths_encode_key_parts(self) -> None:
        # spec/path-keys.md: parts percent-encoded and joined by ","; "~" then the ordinal.
        ts = datetime.datetime(2026, 1, 2, 3, 4, 5, tzinfo=datetime.timezone.utc)
        p = Path.root("Customer").key("C 4/x").child("Txn").key(ts, 1)
        self.assertEqual(p.text, "Customer/C%204%2Fx/Txn/2026-01-02T03:04:05.000000Z,1")
        self.assertEqual(
            Path.root("Customer").key("C1").child("Note").level("").ordinal("02").text, "Customer/C1/Note/~02"
        )
        with self.assertWarns(DeprecationWarning):  # sdk-dsl.md 3.11: no positions in typed code
            by_position = Twin(at=2)
        self.assertEqual(Twin(ord="0a").suffix() + by_position.suffix(), "~0a@2")

    def test_layouts_and_missing_fields(self) -> None:
        v = {
            "type": "Account",
            "layout": "sha256:aa",
            "key": {"number": "1"},
            "fields": {"balance": "1.00", "kind": "a", "x_val": "y"},
        }
        self.assertEqual(decode(ACCOUNT, v), Account(number="1", balance=Decimal("1.00"), kind=KindA(x="y")))
        with self.assertRaises(SchemaMismatchError):
            decode(ACCOUNT, {**v, "layout": "sha256:bb"})
        with self.assertRaisesRegex(DecodeError, "Account.balance"):
            decode(ACCOUNT, {**v, "fields": {"kind": "b"}})
        # A masked value is not of the field's type.
        with self.assertRaises(DecodeError):
            decode(ACCOUNT, {**v, "fields": {"balance": "****", "kind": "b"}})

    def test_a_patch_writes_a_discriminator_with_its_case(self) -> None:
        self.assertEqual(
            encode_fields(ACCOUNT.decl, {"kind": KindA(x="z"), "balance": Decimal("2.5")}),
            {"kind": "a", "x_val": "z", "balance": "2.5"},
        )

    def test_a_change_record_decodes_each_side(self) -> None:
        # docs/network-api.md, "Change stream": before and after are the node's fields, the
        # record names its type, node key and layout.
        v = {
            "key": "k1",
            "position": "agg_7",
            "path": "Customer/C1/Account/A1",
            "type": "Account",
            "op": "replace",
            "version": 7,
            "node_key": {"number": "A1"},
            "before": {"balance": "1.00", "kind": "b"},
            "after": {"balance": "2.00", "kind": "b"},
            "layout": "sha256:aa",
        }
        c = change_of(v, {"Account": ACCOUNT})
        self.assertEqual(
            (c.op, c.before, c.after),
            (
                "replace",
                Account(number="A1", balance=Decimal("1.00"), kind=KindB()),
                Account(number="A1", balance=Decimal("2.00"), kind=KindB()),
            ),
        )
        self.assertIsNone(change_of({**v, "op": "delete", "after": None}, {"Account": ACCOUNT}).after)
        with self.assertRaises(DecodeError):
            change_of({**v, "type": "Card"}, {"Account": ACCOUNT})


class EvolutionTest(unittest.TestCase):
    def test_a_name_numbered_elsewhere_needs_the_models_layout(self) -> None:
        # spec/sdk-dsl.md 1: a name under another number is read only when the server has the
        # model's layout; else the schema was numbered in two places (schema.md 4.22).
        model = [(number, name, ty) for number, name, ty in ACCOUNT.numbered]
        (first, second) = model[:2]
        server = [(first[0], second[1], first[2]), (second[0], first[1], second[2])]
        v = {"type": "Account", "layout": "sha256:server", "fields": {first[1]: "1", second[1]: "a"}}
        with self.assertRaisesRegex(SchemaMismatchError, f"field {first[0]} in the generated code"):
            adapt(ACCOUNT, v, lambda layout: server if layout == "sha256:server" else None)

    def test_an_older_layout_is_read_by_field_number(self) -> None:
        # Written: balance under an older name, kind with one member less, a field the model lacks;
        # the model adds field 5 (spec/schema.md 4.5: a new field reads as its type's default).
        written = (
            (1, "bal", "decimal(18,2)"),
            (2, "kind", '{"enum":[{"name":"a","value":"A"}]}'),
            (3, "x_val", "string(4)"),
            (4, "gone", "text"),
        )

        def layouts(i: str) -> tuple[tuple[int, str, str], ...] | None:
            return written if i == "sha256:old" else None

        v = {
            "type": "Account",
            "layout": "sha256:old",
            "key": {"number": "1"},
            "fields": {"bal": "1.00", "kind": "a", "x_val": "y", "gone": "z"},
        }
        self.assertEqual(
            adapt(ACCOUNT, v, layouts)["fields"], {"balance": "1.00", "kind": "a", "x_val": "y", "memo": ""}
        )
        self.assertEqual(decode(ACCOUNT, v, layouts).balance, Decimal("1.00"))
        # Unknown to the connection: a mismatch, never a guess.
        with self.assertRaises(SchemaMismatchError):
            decode(ACCOUNT, {**v, "layout": "sha256:other"}, layouts)
        with self.assertRaises(SchemaMismatchError) as e:
            decode(ACCOUNT, v, lambda _i: ((1, "balance", "decimal(18,3)"),))
        m = str(e.exception)
        self.assertTrue("balance (field 1)" in m and "decimal(18,3)" in m and "decimal(18,2)" in m, m)

    def test_code_of_v4_reads_an_optional_field_a_v3_server_lacks_as_none(self) -> None:
        # OliviaDB/oliviadb#316 (spec/schema.md 4.5): `tier` is optional and new in v4; a node
        # written with the v3 layout has no value for it: None, not "".
        @dataclass(frozen=True, kw_only=True)
        class Customer:
            id: str
            name: str
            tier: str | None = None

        v4: ModelType[Customer] = ModelType(
            tpath="Customer",
            layout="sha256:v4",
            cls=Customer,
            numbered=((1, "name", "string(80)"), (2, "tier", "string(10)")),
            key={"id": F("id", c_str)},
            twin=False,
            fields={"name": F("name", c_str), "tier": F("tier", c_str, False, None, True)},
            children={},
            decl={"name": F("name", c_str), "tier": F("tier", c_str, False, None, True)},
            writable=("name", "tier"),
        )
        v3 = ((1, "name", "string(80)"),)
        node = {"type": "Customer", "layout": "sha256:v3", "key": {"id": "C1"}, "fields": {"name": "Ann"}}
        c = decode(v4, node, lambda i: v3 if i == "sha256:v3" else None)
        self.assertEqual((c.name, c.tier), ("Ann", None))

    def test_code_a_version_behind_reads_nodes_of_a_widened_enum(self) -> None:
        # Core issue 85: `schema plan` called the change "enum widened"; the model has one member
        # less than the layout the nodes were written with.
        written = (
            (1, "balance", "decimal(18,2)"),
            (2, "kind", '{"enum":[{"name":"a","value":"A"},{"name":"b","value":"B"},{"name":"frozen","value":"F"}]}'),
            (3, "x_val", "string(4)"),
        )

        def layouts(i: str) -> tuple[tuple[int, str, str], ...] | None:
            return written if i == "sha256:new" else None

        ok = {
            "type": "Account",
            "layout": "sha256:new",
            "key": {"number": "1"},
            "fields": {"balance": "1.00", "kind": "b"},
        }
        self.assertEqual(decode(ACCOUNT, ok, layouts).kind, KindB())
        frozen = {**ok, "path": "Customer/C1/Account/A2", "fields": {"balance": "1.00", "kind": "frozen"}}
        with self.assertRaises(SchemaMismatchError) as e:
            decode(ACCOUNT, frozen, layouts)
        m = str(e.exception)
        self.assertTrue("kind (field 2)" in m and "frozen" in m, m)
        self.assertIn("node Customer/C1/Account/A2: ", m)

    def test_defaults_and_compatible_types(self) -> None:
        got = [
            default_of(t)
            for t in ("decimal(18,2)", "decimal(5,0)", "int32", "bytes(2)", "timestamp", "date", "bool", "text")
        ]
        self.assertEqual(got, ["0.00", "0", 0, "0000", "1970-01-01T00:00:00.000000Z", "1970-01-01", False, ""])
        e1 = '{"enum":[{"name":"open","value":"O"}]}'
        e2 = '{"enum":[{"name":"open","value":"O"},{"name":"closed","value":"C"}]}'
        self.assertEqual(default_of(e2), "open")
        # An enum one side widens is compatible both ways (new code reads an older node, code a
        # version behind a newer one); an enum whose members differ is not.
        self.assertTrue(compatible(e1, e2) and compatible(e2, e1))
        e3 = '{"enum":[{"name":"open","value":"X"}]}'
        self.assertFalse(compatible(e1, e3) or compatible(e3, e1))
        self.assertFalse(compatible("string(80)", "string(120)") or compatible("int32", "int64"))


@dataclass(frozen=True, kw_only=True)
class Customer:
    id: str
    accounts: list[Account] = field(default_factory=list)
    is_tree: bool = False


CUSTOMER: ModelType[Customer] = ModelType(
    tpath="Customer",
    layout="sha256:cc",
    cls=Customer,
    numbered=(),
    key={"id": F("id", c_str)},
    twin=False,
    fields={},
    children={"accounts": ("Account", lambda: ACCOUNT)},
    decl={},
    writable=(),
)


class CutTreeTest(unittest.TestCase):
    def test_a_tree_that_was_cut_is_not_a_tree(self) -> None:
        # Issue 266: the 1000 nodes of a tree stopped it before its Account listing; the answer
        # names that in `next` (docs/network-api.md, Reads), and the model must not claim that
        # its (empty) account list is complete. Without a cut the tree is complete, with an
        # empty list that is data.
        node = {
            "type": "Customer",
            "layout": "sha256:cc",
            "key": {"id": "C1"},
            "fields": {},
            "children": {"Account": []},
        }
        whole = decode(CUSTOMER, node)
        self.assertTrue(whole.is_tree)
        cut = decode(CUSTOMER, {**node, "next": {"Customer/C1/Account": ""}})
        self.assertFalse(cut.is_tree)
        self.assertEqual(cut.accounts, [])
        self.assertFalse(decode(CUSTOMER, {k: v for k, v in node.items() if k != "children"}).is_tree)

    def test_a_cut_tree_names_its_cut_listings(self) -> None:
        # docs/network-api.md, Reads: the tree node's `next` maps each cut listing's path to the
        # next of a plain listing; an empty text is a listing the 1000 nodes of a tree stopped
        # before its first child, and an empty `after` is no `after`.
        v = {"path": "Customer/C9", "next": {"Customer/C9/Note": "b~02", "Customer/C9/Card": ""}}
        got = sorted(cuts_of(v), key=lambda c: c.listing)
        self.assertEqual(got, [Cut("Customer/C9/Card", ""), Cut("Customer/C9/Note", "b~02")])
        self.assertEqual(cuts_of({"path": "Customer/C9"}), [])
        from oliviadb.dsl import _list_params

        self.assertEqual(_list_params(got[0].next, None, None, 5, None), {"limit": "5"})
        self.assertEqual(_list_params(got[1].next, None, None, None, None), {"after": "b~02"})

    def test_a_reference_is_built_from_a_typed_path_and_gives_its_key(self) -> None:
        # OliviaDB/oliviadb#344 (spec/path-keys.md: key parts percent-encoded, joined by ",").
        path = Path.root("Customer").key("S 1").child("Account").key("A/2")
        ref: Ref[Account] = Ref.to(NodePath(path, ACCOUNT))
        self.assertEqual(ref.text, "S%201/A%2F2")
        self.assertEqual(ref, Ref("S%201/A%2F2"))
        self.assertEqual(ref.key_parts, ("S 1", "A/2"))
        self.assertEqual(to_json(ref), "S%201/A%2F2")
        self.assertEqual(Ref("a%2Cb").key_parts, ("a,b",))
        self.assertEqual(Ref("a,b").key_parts, ("a", "b"))
        self.assertEqual(Ref("").key_parts, ())

    def test_ref_key_is_the_typed_key_where_there_is_one(self) -> None:
        path = NodePath(Path.root("Customer").key("S 1").child("Account").key("A1"), ACCOUNT)
        self.assertIs(Ref.to(path).key(), path)
        made = c_ref_keyed(lambda r: ("key", r.text))("S%201")
        self.assertEqual(made.key(), ("key", "S%201"))
        with self.assertRaisesRegex(ValueError, "no typed key"):
            Ref("S%201").key()


class VariantJsonTest(unittest.TestCase):
    def test_the_json_of_a_variant_says_which_case_it_is(self) -> None:
        """OliviaDB/oliviadb#262. The case is the discriminator's value, keyed by the field's own name
        (spec sdk-dsl.md 4: ``{ kind: "retail", birthDate }`` in TypeScript)."""
        for kind, want in ((KindA(x="v"), {"kind": "a", "x": "v"}), (KindB(), {"kind": "b"})):
            a = Account(number="1", balance=Decimal("2.50"), kind=kind)
            got = json.loads(json.dumps(a, default=json_default))
            self.assertEqual(got["kind"], want)
            self.assertEqual(got["balance"], "2.50")


if __name__ == "__main__":
    unittest.main()
