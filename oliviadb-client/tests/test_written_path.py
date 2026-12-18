"""OliviaDB/oliviadb#275: a ``put`` names the written node. Expected values follow from the answer
shape of ``POST /v1/txn`` (network-api.md, ``TxnResult``: ``results[].path``)."""

import unittest

from oliviadb.dsl import _written


class WrittenPathTest(unittest.TestCase):
    def test_a_write_of_one_operation_has_the_path_of_its_result(self) -> None:
        w = _written({"version": 5, "results": [{"op": "insert", "path": "Note/N1"}]})
        self.assertEqual(w.path, "Note/N1")
        self.assertEqual(w.op, "insert")

    def test_a_transaction_of_several_operations_has_no_single_path(self) -> None:
        w = _written(
            {"version": 5, "results": [{"op": "insert", "path": "Note/N1"}, {"op": "update", "path": "Note/N2"}]}
        )
        self.assertIsNone(w.path)

    def test_the_answers_own_path_wins(self) -> None:
        w = _written({"version": 5, "path": "Note/N9", "results": [{"op": "insert", "path": "Note/N1"}]})
        self.assertEqual(w.path, "Note/N9")


if __name__ == "__main__":
    unittest.main()
