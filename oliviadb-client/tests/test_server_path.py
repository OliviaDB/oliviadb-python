# SPDX-License-Identifier: Apache-2.0
"""OliviaDB/oliviadb#557: the path a generated ``node()`` makes the typed path of is the one the server
named when it read the node, at every level. ``decode`` gives a model a ``ServerPath``; ``require_server_path``
(what the generated ``node()`` calls) refuses a path that is not one: replaced after the read
(``dataclasses.replace(model, path=...)``), put into a model a program built, or read back from JSON.
A copy that changes other fields keeps the path and is accepted."""

from __future__ import annotations

import copy
import dataclasses
import json
import os
import pickle
import sys
import unittest
from dataclasses import InitVar, dataclass

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from oliviadb.dsl import F, ModelType, RequestRefusedError, ServerPath, c_str, decode, require_server_path


@dataclass(frozen=True, kw_only=True)
class Account:
    number: str
    label: str
    path: str | None = None
    # As ``oliviadb codegen`` writes a model.
    _origin: InitVar[str | None] = None

    def __post_init__(self, _origin: str | None) -> None:
        object.__setattr__(self, "_origin", _origin)

    def node(self) -> None:
        require_server_path(self.path, "Account", self._origin, "Customer.key(..).account(..)")


ACCOUNT: ModelType[Account] = ModelType(
    tpath="Customer/Account",
    layout="sha256:00",
    cls=Account,
    numbered=(),
    key={"number": F("number", c_str)},
    twin=False,
    fields={"label": F("label", c_str)},
    children={},
    decl={"label": F("label", c_str)},
    writable=("label",),
)

NODE = {
    "path": "Customer/A/Account/A1",
    "version": 3,
    "type": "Account",
    "layout": "sha256:00",
    "key": {"number": "A1"},
    "fields": {"label": "x"},
}


class ServerPathTest(unittest.TestCase):
    def test_a_decoded_model_holds_the_servers_path(self) -> None:
        m = decode(ACCOUNT, NODE)
        self.assertIsInstance(m.path, ServerPath)
        require_server_path(m.path, "Account")
        require_server_path(dataclasses.replace(m, label="y").path, "Account")

    def test_a_program_cannot_make_a_server_path(self) -> None:
        with self.assertRaises(RequestRefusedError):
            ServerPath("Customer/B/Account/A1")

    def test_a_path_that_was_put_in_afterwards_is_refused_at_every_level(self) -> None:
        m = decode(ACCOUNT, NODE)
        for forged in ("Customer/B/Account/A1", "Customer/A/Account/A1~01", "Customer/A/Account/A1", ""):
            changed = dataclasses.replace(m, path=forged)
            with self.assertRaises(RequestRefusedError, msg=forged):
                require_server_path(changed.path, "Account")

    def test_the_path_of_another_node_that_was_read_is_refused(self) -> None:
        mine = decode(ACCOUNT, NODE)
        other = decode(ACCOUNT, {**NODE, "path": "Customer/V/Account/A1"})
        for wrong in (
            dataclasses.replace(mine, path=other.path),
            Account(number="A1", label="x", path=other.path),
        ):
            with self.assertRaisesRegex(RequestRefusedError, r"Customer\.key\(\.\.\)\.account\(\.\.\)"):
                wrong.node()
        mine.node()
        dataclasses.replace(mine, label="y").node()
        dataclasses.replace(dataclasses.replace(mine, label="y"), label="z").node()
        copy.deepcopy(mine).node()
        pickle.loads(pickle.dumps(mine)).node()

    def test_the_origin_stays_out_of_repr_eq_and_asdict(self) -> None:
        m = decode(ACCOUNT, NODE)
        self.assertNotIn("_origin", repr(m))
        self.assertNotIn("_origin", dataclasses.asdict(m))
        self.assertEqual(m, Account(number="A1", label="x", path="Customer/A/Account/A1"))

    def test_a_built_model_and_a_model_read_back_from_json_have_no_server_path(self) -> None:
        m = decode(ACCOUNT, NODE)
        back = Account(**json.loads(json.dumps(dataclasses.asdict(m))))
        with self.assertRaises(RequestRefusedError):
            require_server_path(back.path, "Account")
        with self.assertRaises(RequestRefusedError):
            require_server_path(Account(number="A1", label="x").path, "Account")


if __name__ == "__main__":
    unittest.main()
