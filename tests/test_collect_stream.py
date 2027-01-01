"""Live collector: only events written by the Pump.fun program are kept, only http(s) metadata is fetched, and the time
between two runs is recorded as a gap.

Needs aiohttp and websockets (requirements.txt); skipped in the Spark image, which has neither.
"""
import asyncio
import base64
import json
import struct
import sys
import tempfile
import unittest
from collections import Counter
from pathlib import Path
from unittest import mock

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


class FakeSocket:
    """A WebSocket that gives one notification per second of the fake clock, `messages` in all, and then drops."""

    def __init__(self, clock, messages):
        self.clock, self.left = clock, messages

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    async def send(self, text):
        pass

    async def recv(self):
        if self.left == 0:
            raise ConnectionError("dropped")
        self.left -= 1
        self.clock[0] += 1
        return json.dumps({"params": {"result": {"context": {"slot": 1}, "value": {"err": None, "logs": []}}}})


@unittest.skipIf(cs is None, "aiohttp or websockets is not installed")
class GapBetweenRuns(unittest.TestCase):
    def run_reader(self, messages, stopped_at):
        """Gap records and gap_s of a run from 5000 to 5010 s on a fake clock. The connection drops after `messages`
        notifications and does not come back."""
        clock, records, st = [5000], [], Counter()

        async def sleep(seconds):
            clock[0] += seconds

        connect = mock.Mock(side_effect=[FakeSocket(clock, messages)] + [ConnectionError("down")] * 20)
        sink = mock.Mock(put=lambda kind, rec: records.append((kind, rec["from"], rec["to"], rec["rpc"])))
        with mock.patch.object(cs, "time", mock.Mock(time=lambda: clock[0])), \
                mock.patch.object(cs.asyncio, "sleep", sleep), \
                mock.patch.object(cs.websockets, "connect", connect), mock.patch("builtins.print"):
            asyncio.run(cs.rpc_reader(["wss://x"], 5010, sink, asyncio.Queue(), st, stopped_at))
        return records, st["gap_s"]

    def test_time_since_the_earlier_run_is_a_gap(self):
        gaps, gap_s = self.run_reader(3, stopped_at=1000)
        self.assertEqual(gaps, [("gaps", 1000, 5001, None), ("gaps", 5003, 5010, "wss://x")])
        self.assertEqual(gap_s, 7)                       # without the time between the runs

    def test_first_run_has_no_earlier_gap(self):
        self.assertEqual(self.run_reader(3, stopped_at=None), ([("gaps", 5003, 5010, "wss://x")], 7))

    def test_no_data_after_the_restart(self):
        self.assertEqual(self.run_reader(0, stopped_at=1000), ([("gaps", 1000, 5010, None)], 0))

    def test_last_seen(self):
        with tempfile.TemporaryDirectory() as d:
            self.assertIsNone(cs.last_seen(d))
            trade = Path(d, "trade")
            trade.mkdir()
            line = lambda t: json.dumps({"name": "x" * 500, "seen_at": t}) + "\n"
            (trade / "20261231_22.jsonl").write_text("".join(line(t) for t in range(1000)))      # longer than the tail
            self.assertEqual(cs.last_seen(d), 999)
            (trade / "20261231_23.jsonl").write_text(line(2000) + line(2001) + line(2002)[:-9])  # killed while writing
            self.assertEqual(cs.last_seen(d), 2001)
            (trade / "20270101_00.jsonl").write_text("")
            self.assertEqual(cs.last_seen(d), 2001)


if __name__ == "__main__":
    unittest.main()
