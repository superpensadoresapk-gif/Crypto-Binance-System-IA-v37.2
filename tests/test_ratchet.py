import logging, unittest, tempfile
from execution.stop_controller import StopController
from types import SimpleNamespace as NS
import auto_trader as at
logging.disable(logging.CRITICAL)

class C:
    def __init__(s, ok=True): s.ok, s.calls, s.queries, s.price, s.side = ok, [], [], 0, ""
    def place_stop_market_order(s, *a, **k):
        s.calls.append("new");s.price,s.side=a[2],a[1]
        return {"orderId":2} if s.ok else None
    def get_algo_order(s,symbol,oid):
        s.queries.append(oid)
        return {"algoId":oid,"symbol":symbol,"side":s.side,"type":"STOP_MARKET","triggerPrice":s.price,"quantity":"3",
                "reduceOnly":True,"positionSide":"BOTH","status":"CANCELED" if oid==1 and "cancel" in s.calls else "NEW"}
    def get_position_mode(s):return False
    def cancel_algo_order(s, *a): s.calls.append("cancel"); return {}
    cancel_order = cancel_algo_order

def run(side, price, ok=True, **kw):
    d = 1 if side == "BUY" else -1
    t = NS(id="QA",symbol="X", side=side, market_type="FUTURES", entry_price=100, stop_loss=100 - 2*d, tp1=100 + 2*d,
           tp2=100 + 4*d, tp1_hit=False, tp2_hit=False, sl_order_id=1, quantity=3,
           qty_tp1_executed=0, qty_tp2_executed=0)
    t.__dict__.update(kw)
    o = at.AutoTrader.__new__(at.AutoTrader); o._be_buffer_for = lambda m: 0.0022
    c=C(ok)
    with tempfile.TemporaryDirectory() as directory:
        o._stop_controller=StopController(directory+"/sl.json")
        o._stop_controller.register(t)
        o._ratchet_sl(t,price,c)
    return t,c

class Ratchet(unittest.TestCase):
    def test_tp1_covers_fees_both_sides(self):
        self.assertAlmostEqual(run("BUY", 102)[0].stop_loss, 100.22)
        t, c = run("SELL", 98); self.assertAlmostEqual(t.stop_loss, 99.78)
        self.assertEqual(c.calls,["new","cancel"])
        self.assertEqual(c.queries,[2,1,2])
    def test_tp2_moves_to_tp1(self):
        self.assertEqual(run("BUY", 104, tp1_hit=True)[0].stop_loss, 102)
    def test_never_loosens(self):
        self.assertEqual(run("BUY", 104, stop_loss=103)[0].stop_loss, 103)
    def test_rejected_order_keeps_old(self):
        t, c = run("BUY", 102, ok=False); self.assertEqual((t.sl_order_id, c.calls), (1, ["new"]))
