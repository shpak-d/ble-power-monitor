"""SHA256 of every runtime Python blob from the verified acfb423 commit.

Only checkout line endings are normalized; any source change fails this check.
The manifest works with shallow CI checkouts without fetching the old commit.
"""
import hashlib
from pathlib import Path
import unittest


BASELINE = {
    "ble_monitor.py": "acfbe515a6af929271c4930e645bc7cd31492deab9a28c11b7b3b360e2c3aa71",
    "config.py": "581948a9f3fee5be27b651fd83295a2a8615722eaae4643b81505847f4681616",
    "database.py": "625191ca7541d154af53fd20095335c5809e59f44562d3ab9d226563d24c2b30",
    "healthcheck.py": "cf1638a5481499d721e1bf67092620d3053a41be20df3e2598f7d9dd97268c68",
    "main.py": "df1c4a7e2bff712c70414b0f4c303796dd8775cc047433942371f6ba6d506ad9",
    "power_monitor.py": "30be153f052201c4ec3c896212a0dce9abf346b3b3f3a520de37623e4148ddf3",
    "telegram_bot.py": "977b09cc8e7124f99442117b3fc863cd5c294bbfe9d84d05fdc152ae90bbba2b",
}
ROOT = Path(__file__).resolve().parents[1]


class RuntimeBaselineTests(unittest.TestCase):
    def test_every_runtime_python_file_matches_acfb423(self):
        for name, expected in BASELINE.items():
            with self.subTest(file=name):
                content = (ROOT/name).read_bytes().replace(b"\r\n", b"\n")
                self.assertEqual(hashlib.sha256(content).hexdigest(), expected)

    def test_no_additional_root_python_files(self):
        self.assertEqual({path.name for path in ROOT.glob("*.py")}, set(BASELINE))
