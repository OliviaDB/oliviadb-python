"""A label or a description with a line break or a tab is written with the schema language's
escapes: the emitted text is one the command line reads."""

import unittest
from dataclasses import dataclass

from oliviadb import schema as olv


@olv.aggregate()
@dataclass
class Thing:
    id: str = olv.key("string(4)")
    name: str = olv.field(1, "string(8)", label='two\nlines\tand "quotes" \\')


class EscapeTest(unittest.TestCase):
    def test_line_breaks_and_tabs_are_escaped(self) -> None:
        text = olv.Schema("esc", 1, Thing).olv()
        self.assertIn('"two\\nlines\\tand \\"quotes\\" \\\\"', text)


if __name__ == "__main__":
    unittest.main()
