# SPDX-License-Identifier: Apache-2.0
"""A profile's settings are checked when the schema is written."""

import unittest
from dataclasses import dataclass

from oliviadb import schema as olv


@olv.aggregate()
@dataclass
class Item:
    id: str = olv.key("string(8)")


def written(*settings: str) -> str:
    profile = olv.Profile("app", ["get Item/{id}"], service="app", settings=list(settings))
    return olv.Schema("shop", 1, Item, profiles=[profile]).olv()


def granted(grant: str) -> str:
    return olv.Schema("shop", 1, Item, profiles=[olv.Profile("app", [grant], service="app")]).olv()


class ProfileSettings(unittest.TestCase):
    def test_statements_of_the_schema_language_are_written(self) -> None:
        for setting in (
            'identity oidc client "support-ui"',
            "mode observe",
            "consistency follower max_lag 2s, as_of allowed",
            "txn scope cross max 100 records on (Item)",
            'purpose "support // tickets"',
            "idempotency keep 7d",
            'rows Item where id in ("a", "b")',
            "mask Item.id partial(4, fixed)",
            "pii masked on Item",
            "approve proposals of agent_a, agent_b",
            "quota 10 calls/min",
            "txn scope cross  // the default bound",
        ):
            self.assertIn(setting, written(setting))

    def test_a_slip_is_refused_by_the_program_that_declares_it(self) -> None:
        for setting, form in (
            ("txn scope cross max 100", "max N records"),
            ("txn scope cross max 1 records", "at least 2"),
            ("idempotency keep 1 day", "idempotency keep DURATION"),
            ("consistency eventual", "consistency strong|follower"),
            ("quota 10/min", "quota N calls"),
            ("isolation serializable", "a setting starts with"),
        ):
            with self.assertRaises(olv.SchemaError) as refused:
                written(setting)
            self.assertIn(form, str(refused.exception))
            self.assertIn("'app'", str(refused.exception))

    def test_a_grant_ends_with_a_key_or_a_type_as_its_verb_says(self) -> None:
        for grant in (
            "get Item/{id}/**",
            "update Item/{id}/Part/*",
            "delete Item/{id}/Part/{no}",
            "list Item limit 100",
            "insert Item/{id}/Part",
            "propose update Item/{id}",
            "insert Item/**/Note",
        ):
            self.assertIn(grant, written(grant))
        one = "names one node: end the path with a key ({name} or *)"
        many = "names a type of nodes: end the path with a type"
        for grant, verb, path, why in (
            ("update Item/{id}/Part", "update", "Item/{id}/Part", one),
            ("get Item", "get", "Item", one),
            ("delete Item  // all of them", "delete", "Item", one),
            ("propose update Item", "update", "Item", one),
            ("list Item/{id}", "list", "Item/{id}", many),
            ("insert Item/{id}/**", "insert", "Item/{id}/**", many),
        ):
            expected = f"profile app: {verb} {path}: {verb} {why}"
            for declare in (written, granted):
                with self.assertRaises(olv.SchemaError) as refused:
                    declare(grant)
                self.assertEqual(str(refused.exception), expected)


if __name__ == "__main__":
    unittest.main()
