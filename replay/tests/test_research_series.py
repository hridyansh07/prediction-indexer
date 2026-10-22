import tempfile
import unittest
from pathlib import Path

from replay.research import series
from replay.tests.research_fixtures import profile_output


class ProfileTablesTest(unittest.TestCase):
    def test_profile_tables_read_books_and_scopes(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "profile"
            profile_output(output)
            books, scopes = series.profile_tables(output)
            self.assertEqual((len(books), len(scopes)), (3, 2))


if __name__ == "__main__":
    unittest.main()
