import logging, unittest
from unittest.mock import patch
import auto_trader as at
logging.disable(logging.CRITICAL)

class C:
    def __init__(s, replies, code): s.replies, s.n, s.last_error = list(replies), 0, {"code": code, "message": "m"}
    def place_stop_market_order(s, *a): s.n += 1; return s.replies.pop(0)

@patch.object(at.time, "sleep", lambda _: None)
class EntrySL(unittest.TestCase):
    def setUp(s):
        s.t = at.AutoTrader.__new__(at.AutoTrader); s.t._set_execution_status = lambda *a: None
    def test_retry_after_rejection(s):
        c = C([None, {"algoId": 1}], -2022)
        s.assertEqual(s.t._place_entry_sl(c, "X", "BUY", 1, 1), ({"algoId": 1}, "")); s.assertEqual(c.n, 2)
    def test_uncertain_is_not_resent(s):
        c = C([None], None); order, why = s.t._place_entry_sl(c, "X", "BUY", 1, 1)
        s.assertEqual((order, c.n), (None, 1)); s.assertIn("None", why)
    def test_blocked_symbol(s):
        s.t._block_symbol("X", "FUTURES")
        ok, why = s.t._can_open("X", "FUTURES"); s.assertFalse(ok); s.assertIn("pausa", why)
