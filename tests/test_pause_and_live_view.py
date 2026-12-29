import logging, unittest, threading, time, tempfile
from types import SimpleNamespace as NS
import auto_trader as at
from unittest.mock import patch
logging.disable(logging.CRITICAL)

class Client:
    api_key="QA_OFFLINE";api_secret="QA_OFFLINE";market_type="FUTURES";trading_mode="DEMO"
    last_error=None
    def __init__(self,status="CANCELED",done="0"):
        self.status,self.done,self.calls=status,done,[]
    def cancel_order(self,*a):self.calls.append("cancel");self.status="CANCELED"
    def get_order(self,*a):
        return None if self.status is None else {"orderId":1,"status":self.status,"executedQty":self.done,"avgPrice":"1.0"}
    def get_lot_size(self,s):return {"stepSize":".001","minQty":".001","minNotional":"0"}
    def get_price(self,s):return 1.0
    def place_market_order(self,*a,**k):self.calls.append("MARKET")
    def place_stop_market_order(self,s,side,price,qty,**k):
        self.calls.append(("SL",qty));return {"algoId":9}
    def get_algo_order(self,*a):return {"algoId":9,"status":"NEW","symbol":"XUSDT","type":"STOP_MARKET","side":"SELL",
                                        "triggerPrice":".9","quantity":"4","reduceOnly":True,"positionSide":"BOTH"}
    def enrich_order_fills(self,symbol,order):return order
    def get_position_mode(self):return False

class PauseTests(unittest.TestCase):
    def trader(self,client,enabled=False,external=False,age=0):
        folder=tempfile.TemporaryDirectory();self.addCleanup(folder.cleanup)
        with patch.object(at,"_DATA_DIR",folder.name):
            t=at.AutoTrader(futures_client=client,enabled=enabled,trading_mode="DEMO")
        t._pending_snipers={"1":dict(symbol="XUSDT",order_id=1,mtype="FUTURES",side="BUY",qty=10.0,sl=.9,tp1=1.15,tp2=1.2,tp=1.3,
                                    leverage=1,sniper_limit_px=1.0,placed_at=time.time()-age,is_external=external,usdt_amount=10)}
        return t
    def test_daily_pause_keeps_monitoring(self):
        t=self.trader(Client(),enabled=False)
        t._daily_pause_until=time.time()+3600
        seen=[]
        t._monitor_pending_snipers=lambda:seen.append(1)
        t._monitor_trades_impl();t._monitor_trades_impl()
        self.assertEqual(seen,[1,1]);self.assertFalse(t.enabled)
    def test_already_terminal_limit_is_not_cancelled_again(self):
        c=Client();t=self.trader(c,age=500);t._monitor_pending_snipers()
        self.assertEqual(c.calls,[]);self.assertEqual(t._pending_snipers,{})
    def test_blocked_partial_fill_is_registered_and_protected(self):
        c=Client(done="4");t=self.trader(c);t._monitor_pending_snipers()
        self.assertIn(("SL",4.0),c.calls);self.assertNotIn("MARKET",c.calls)
        self.assertEqual(next(iter(t.open_trades.values())).quantity,4)
        self.assertEqual(t._pending_snipers,{})
    def test_unknown_status_is_retained_without_market(self):
        c=Client(status=None);t=self.trader(c,age=500);t._monitor_pending_snipers()
        self.assertEqual(len(t._pending_snipers),1);self.assertNotIn("MARKET",c.calls)
    def test_timeout_no_implicit_market_fallback(self):
        c=Client();t=self.trader(c,enabled=True,age=500);t._monitor_pending_snipers()
        self.assertNotIn("MARKET",c.calls)


class LiveViewTests(unittest.TestCase):
    def view(self, side, entry, sl, tp1, tp3, price, **kw):
        t = NS(side=side, entry_price=entry, stop_loss=sl, take_profit=tp3, tp1=tp1, tp2=0, tp1_hit=False,
               tp2_hit=False, quantity=10, qty_tp1_executed=0, qty_tp2_executed=0,
               _live_price=price, _live_price_ts=time.time())
        t.__dict__.update(kw)
        return at.AutoTrader._live_view(t)

    def test_buy_and_sell_are_symmetric(self):
        b = self.view("BUY", 100, 98, 102, 106, 101)
        s = self.view("SELL", 100, 102, 98, 94, 99)
        for v in (b, s):
            self.assertEqual(v["open_pnl_usdt"], 10); self.assertEqual(v["next_target"], "TP1")
            self.assertEqual(v["progress"], 37.5); self.assertEqual(v["entry_mark"], 25)

    def test_partial_uses_remaining_quantity(self):
        v = self.view("BUY", 100, 100.35, 102, 106, 103, tp1_hit=True, qty_tp1_executed=4)
        self.assertEqual(v["open_pnl_usdt"], 18); self.assertEqual(v["next_target"], "TP3")

    def test_missing_and_stale_price(self):
        self.assertIsNone(self.view("BUY", 100, 98, 102, 106, 0))
        self.assertTrue(self.view("BUY", 100, 98, 102, 106, 101, _live_price_ts=time.time() - 60)["stale"])


if __name__ == "__main__":
    unittest.main()
