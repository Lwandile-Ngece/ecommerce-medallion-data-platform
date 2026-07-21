import unittest

from extraction.extract import build_connection_url


class ExtractConnectionTests(unittest.TestCase):
    def test_build_connection_url_encodes_special_characters(self):
        url = build_connection_url(
            user="postgres",
            password="LuckyKunene@33",
            host="localhost",
            port="5433",
            dbname="ecommerce",
        )

        self.assertEqual(
            url,
            "postgresql+psycopg2://postgres:LuckyKunene%4033@localhost:5433/ecommerce",
        )


if __name__ == "__main__":
    unittest.main()
