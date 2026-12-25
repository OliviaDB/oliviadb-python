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


class PerOperationAnswersTest(unittest.TestCase):
    """OliviaDB/oliviadb#356: what each operation of a transaction did and where (``results[]`` of
    network-api.md ``TxnResult``): the key a ``+`` insert took, as a typed op."""

    def test_each_operation_has_its_op_and_path(self) -> None:
        from oliviadb.dsl import WriteOp

        w = _written(
            {
                "version": 5,
                "results": [
                    {"op": "insert", "path": "Account/A1/Posting/7"},
                    {"op": "update", "path": "Account/A1"},
                    {"op": "frobnicate"},
                ],
            }
        )
        self.assertEqual(w.paths, ("Account/A1/Posting/7", "Account/A1", None))
        self.assertEqual(w.ops[:2], (WriteOp.INSERT, WriteOp.UPDATE))
        self.assertEqual(w.ops[0], "insert")
        self.assertEqual(w.ops[2], "frobnicate")
        self.assertIsNone(w.path)


if __name__ == "__main__":
    unittest.main()
