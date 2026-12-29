import tempfile
import unittest
from pathlib import Path

from execution.order_manager import OrderManager


class FakeFormatter:
    def format_price(self, symbol, price):
        return float(price)

    def format_quantity(self, symbol, quantity):
        return float(quantity)


class FakeFuturesClient:
    def __init__(self, cancel_old_result=None, old_status="NEW", new_status="NEW"):
        self.statuses = {11: old_status, 22: new_status}
        self.cancel_old_result = cancel_old_result
        self.place_calls = 0
        self.cancel_calls = []
        self.last_error = None

    def get_price(self, symbol):
        return 115.0

    def get_open_positions(self):
        return [{"symbol": "BTCUSDT", "positionAmt": "0.5"}]

    def place_stop_market_order(self, symbol, side, price, quantity):
        self.place_calls += 1
        self.statuses[22] = "NEW"
        return {"algoId": 22, "algoStatus": "NEW"}

    def get_algo_order(self, symbol, order_id):
        status = self.statuses.get(int(order_id))
        if status is None:
            return None
        return {"algoId": int(order_id), "algoStatus": status}

    def cancel_algo_order(self, symbol, order_id):
        self.cancel_calls.append(int(order_id))
        if int(order_id) == 11 and self.cancel_old_result:
            self.statuses[11] = "CANCELED"
        return self.cancel_old_result


class StopReplacementTests(unittest.TestCase):
    def make_manager(self, path, client):
        manager = OrderManager(None, client, reconciliation_path=str(path))
        manager._fmt_futures = FakeFormatter()
        manager.register_sl(
            entry_order_id=1001,
            symbol="BTCUSDT",
            side="BUY",
            sl_order_id=11,
            entry_price=100.0,
            initial_sl=90.0,
            market_type="FUTURES",
            quantity=0.5,
        )
        return manager

    def test_ambiguous_cancel_persists_both_active_and_blocks_retry(self):
        with tempfile.TemporaryDirectory() as tmp:
            client = FakeFuturesClient(cancel_old_result=None)
            manager = self.make_manager(Path(tmp) / "states.json", client)
            manager._check_breakeven(client, "FUTURES")

            info = manager.sl_registry[1001]
            self.assertEqual(info["sl_replacement_state"], "BOTH_ACTIVE")
            self.assertTrue(info["sl_replacement_blocked"])
            self.assertEqual(client.cancel_calls, [11])
            self.assertEqual(client.place_calls, 1)

            # Repetir el ciclo no crea otro stop ni cancela a ciegas.
            manager._check_breakeven(client, "FUTURES")
            self.assertEqual(client.place_calls, 1)
            self.assertEqual(client.cancel_calls, [11])

            manager2 = OrderManager(None, client, reconciliation_path=str(Path(tmp) / "states.json"))
            manager2.register_sl(1001, "BTCUSDT", "BUY", 11, 100.0, 90.0,
                                 market_type="FUTURES", quantity=0.5)
            self.assertTrue(manager2.sl_registry[1001]["sl_replacement_blocked"])
            self.assertEqual(manager2.sl_registry[1001]["sl_replacement_state"], "BOTH_ACTIVE")

    def test_confirmed_old_cancel_adopts_new_sl(self):
        with tempfile.TemporaryDirectory() as tmp:
            client = FakeFuturesClient(cancel_old_result={"algoStatus": "CANCELED"})
            manager = self.make_manager(Path(tmp) / "states.json", client)
            manager._check_breakeven(client, "FUTURES")

            info = manager.sl_registry[1001]
            self.assertEqual(info["sl_replacement_state"], "NEW_ACTIVE")
            self.assertFalse(info["sl_replacement_blocked"])
            self.assertTrue(info["breakeven_set"])
            self.assertEqual(info["sl_order_id"], 22)
            self.assertEqual(info["initial_sl"], 100.0)
            self.assertEqual(client.cancel_calls, [11])

    def test_reconcile_is_read_only_and_classifies_states(self):
        with tempfile.TemporaryDirectory() as tmp:
            client = FakeFuturesClient(old_status="NEW", new_status="NEW")
            manager = self.make_manager(Path(tmp) / "states.json", client)
            manager._persist_replacement(
                1001, "REPLACING", symbol="BTCUSDT", side="BUY", market_type="FUTURES",
                old_sl_id="11", new_sl_id="22",
            )

            state = manager.reconcile_stop_replacement(1001, client, "FUTURES")
            self.assertEqual(state, "BOTH_ACTIVE")
            self.assertEqual(client.place_calls, 0)
            self.assertEqual(client.cancel_calls, [])

            # Reconciliar de nuevo consulta estado; nunca emite mutaciones.
            self.assertEqual(manager.reconcile_stop_replacement(1001, client, "FUTURES"), "BOTH_ACTIVE")
            self.assertEqual(client.place_calls, 0)
            self.assertEqual(client.cancel_calls, [])

    def test_unknown_query_is_fail_closed(self):
        with tempfile.TemporaryDirectory() as tmp:
            client = FakeFuturesClient(old_status="NEW", new_status="UNKNOWN")
            manager = self.make_manager(Path(tmp) / "states.json", client)
            manager._persist_replacement(
                1001, "REPLACING", symbol="BTCUSDT", side="BUY", market_type="FUTURES",
                old_sl_id="11", new_sl_id="22",
            )
            state = manager.reconcile_stop_replacement(1001, client, "FUTURES")
            self.assertEqual(state, "UNKNOWN")
            self.assertTrue(manager.sl_registry[1001]["sl_replacement_blocked"])


if __name__ == "__main__":
    unittest.main()
