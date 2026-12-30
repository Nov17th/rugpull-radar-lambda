"""Live collector: only events written by the Pump.fun program are kept, and only http(s) metadata is fetched.

Needs aiohttp and websockets (requirements.txt); skipped in the Spark image, which has neither.
"""
import base64
import struct
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ingest"))
try:
    import collect_stream as cs
    import meta_fetch
except ImportError:
    cs = None

OTHER = "LanMV9sAd7wArD4vJFi2qDdfnVhFxYSUg6eADduJ3uj"
TOKEN = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"


def data(ts):
    """A Program data line with the TradeEvent discriminator and the given time."""
    payload = bytes(32) + struct.pack("<QQ?", 10 ** 9, 5, True) + bytes(32) + struct.pack("<q", ts)
    return "Program data: " + base64.b64encode(cs.D_TRADE + payload).decode()


@unittest.skipIf(cs is None, "aiohttp or websockets is not installed")
class CollectStream(unittest.TestCase):
    def times(self, logs):
        return [cs.parse_trade(p)["ts"] for _, p in cs.pump_events(logs)]

    def test_event_of_another_program_is_dropped(self):
        logs = [f"Program {OTHER} invoke [1]", data(1),
                f"Program {cs.PUMP} invoke [2]", "Program log: Instruction: Buy", data(2),
                f"Program {TOKEN} invoke [3]", data(3), f"Program {TOKEN} success", data(4),
                f"Program {cs.PUMP} success", data(5), f"Program {OTHER} success",
                f"Program {cs.PUMP} invoke [1]", data(6), f"Program {cs.PUMP} failed: custom program error: 0x1"]
        self.assertEqual(self.times(logs), [2, 4, 6])

    def test_log_text_does_not_move_the_stack(self):
        logs = [f"Program {cs.PUMP} invoke [1]", "Program log: success", f"Program log: Program {OTHER} invoke [1]",
                f"Program {cs.PUMP} consumed 5 of 10 compute units", data(1), "Program data: not base64!", data(2)]
        self.assertEqual(self.times(logs), [1, 2])

    def test_only_http_metadata_is_fetched(self):
        for uri in ("data:application/json;base64,eyJ9", "abc", "", None):
            self.assertEqual(meta_fetch.candidates(uri), [])
        self.assertEqual(meta_fetch.candidates("https://x.io/a.json"), ["https://x.io/a.json"])


if __name__ == "__main__":
    unittest.main()
