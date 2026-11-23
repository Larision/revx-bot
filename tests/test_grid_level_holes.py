import sys
import types
import unittest
from decimal import Decimal
from unittest.mock import patch

api_stub = types.ModuleType("api")


def _price_key(price: Decimal) -> str:
    return format(Decimal(str(price)).quantize(Decimal("0.01")), "f")


def _parse_balances(_balances_resp):
    return Decimal("0"), Decimal("0")


setattr(api_stub, "_parse_balances", _parse_balances)
setattr(api_stub, "_price_key", _price_key)
setattr(api_stub, "cancel_all_orders", lambda: ({}, []))
setattr(api_stub, "cancel_order", lambda _order_id: ({"status_code": 204}, []))
setattr(api_stub, "check_balances_for_grid", lambda *_args, **_kwargs: (True, []))
setattr(
    api_stub,
    "fmt_amount",
    lambda value: format(Decimal(str(value)).normalize(), "f").rstrip("0").rstrip(".") or "0",
)
setattr(api_stub, "get_active_orders", lambda: ({}, []))
setattr(api_stub, "get_all_balances", lambda: ({"balances": []}, []))
setattr(api_stub, "get_current_price", lambda: (Decimal("100"), []))
setattr(api_stub, "get_historical_orders", lambda *_args, **_kwargs: ({}, []))
setattr(api_stub, "get_order_by_id", lambda _order_id: ({}, []))
setattr(api_stub, "place_order", lambda *_args, **_kwargs: (None, []))
setattr(api_stub, "replace_order", lambda *_args, **_kwargs: (None, []))
sys.modules.setdefault("api", api_stub)

http_client_stub = types.ModuleType("http_client")
setattr(http_client_stub, "send_request", lambda *_args, **_kwargs: ({}, []))
sys.modules.setdefault("http_client", http_client_stub)

tax_fifo_stub = types.ModuleType("tax_fifo")
setattr(tax_fifo_stub, "record_tax_fill", lambda **_kwargs: None)
sys.modules.setdefault("tax_fifo", tax_fifo_stub)

from engine import GridEngine


class GridLevelHoleTests(unittest.TestCase):
    def _engine(self) -> GridEngine:
        engine = GridEngine(
            levels_below=1,
            levels_above=1,
            step_percent=Decimal("0.10"),
            base_size=Decimal("0.01"),
            initial_price=Decimal("100"),
        )
        with engine._state_lock:
            engine.center_price = Decimal("100")
            engine.step = Decimal("10")
            engine.base_step = Decimal("10")
            engine.levels = [Decimal("90"), Decimal("100"), Decimal("110")]
            engine.active_orders = {}
        return engine

    def test_cancel_plan_marks_real_edges_for_grid_removal(self) -> None:
        engine = self._engine()
        with engine._state_lock:
            engine.active_orders["90.00"] = {
                "side": "buy",
                "order_id": "order-90",
                "price": Decimal("90"),
                "placed_at": 1.0,
                "size": Decimal("0.01"),
            }
            engine.active_orders["100.00"] = {
                "side": "buy",
                "order_id": "order-100",
                "price": Decimal("100"),
                "placed_at": 1.0,
                "size": Decimal("0.01"),
            }

        edge_plan = engine.get_price_cancel_plan("90.00")
        middle_plan = engine.get_price_cancel_plan("100.00")

        self.assertIsNotNone(edge_plan)
        self.assertIsNotNone(middle_plan)
        self.assertTrue(edge_plan["is_real_order"])
        self.assertTrue(edge_plan["is_edge"])
        self.assertTrue(edge_plan["remove_level"])
        self.assertFalse(middle_plan["is_edge"])
        self.assertFalse(middle_plan["remove_level"])

    def test_cancel_order_by_key_keeps_interior_level_empty_by_default(self) -> None:
        engine = self._engine()
        with engine._state_lock:
            engine.active_orders["100.00"] = {
                "side": "buy",
                "order_id": "order-100",
                "price": Decimal("100"),
                "placed_at": 1.0,
                "size": Decimal("0.01"),
            }

        with patch.object(engine, "save_state", return_value=True):
            ok, _logs, error_msg = engine.cancel_order_by_key("100.00", expected_order_id="order-100")

        self.assertTrue(ok)
        self.assertIsNone(error_msg)
        self.assertNotIn("100.00", engine.active_orders)
        self.assertIn(Decimal("100"), engine.levels)

    def test_cancel_real_edge_order_removes_grid_level_when_requested(self) -> None:
        engine = self._engine()
        with engine._state_lock:
            engine.active_orders["90.00"] = {
                "side": "buy",
                "order_id": "order-90",
                "price": Decimal("90"),
                "placed_at": 1.0,
                "size": Decimal("0.01"),
            }

        with patch.object(engine, "save_state", return_value=True):
            ok, _logs, error_msg = engine.cancel_order_by_key(
                "90.00",
                expected_order_id="order-90",
                remove_level=True,
            )

        self.assertTrue(ok)
        self.assertIsNone(error_msg)
        self.assertNotIn("90.00", engine.active_orders)
        self.assertNotIn(Decimal("90"), engine.levels)

    def test_cancel_top_real_sell_with_virtual_above_removes_both_levels(self) -> None:
        engine = self._engine()
        with engine._state_lock:
            engine.levels = [Decimal("90"), Decimal("100"), Decimal("110"), Decimal("120")]
            engine.active_orders["110.00"] = {
                "side": "sell",
                "order_id": "order-110",
                "price": Decimal("110"),
                "placed_at": 1.0,
                "size": Decimal("0.01"),
            }
            engine.active_orders["120.00"] = {
                "side": "sell",
                "order_id": "virtual",
                "price": Decimal("120"),
                "placed_at": 1.0,
                "size": Decimal("0.01"),
            }

        plan = engine.get_price_cancel_plan("110.00")

        self.assertIsNotNone(plan)
        self.assertTrue(plan["is_edge"])
        self.assertTrue(plan["remove_level"])

        with patch.object(engine, "save_state", return_value=True):
            ok, logs, error_msg = engine.cancel_order_by_key(
                "110.00",
                expected_order_id="order-110",
                remove_level=True,
            )

        self.assertTrue(ok)
        self.assertIsNone(error_msg)
        self.assertNotIn("110.00", engine.active_orders)
        self.assertNotIn("120.00", engine.active_orders)
        self.assertNotIn(Decimal("110"), engine.levels)
        self.assertNotIn(Decimal("120"), engine.levels)
        self.assertTrue(any("Orden virtual SELL en 120.00 eliminada" in log["msg"] for log in logs))

    def test_cancel_state_only_order_keeps_grid_level_empty(self) -> None:
        engine = self._engine()
        with engine._state_lock:
            engine.active_orders["90.00"] = {
                "side": "buy",
                "order_id": "pending_manual",
                "price": Decimal("90"),
                "placed_at": 1.0,
                "size": Decimal("0.01"),
            }

        plan = engine.get_price_cancel_plan("90.00")

        self.assertIsNotNone(plan)
        self.assertTrue(plan["is_state_only"])
        self.assertFalse(plan["remove_level"])

        with patch.object(engine, "save_state", return_value=True):
            ok, _logs, error_msg = engine.cancel_order_by_key("90.00", expected_order_id="pending_manual")

        self.assertTrue(ok)
        self.assertIsNone(error_msg)
        self.assertNotIn("90.00", engine.active_orders)
        self.assertIn(Decimal("90"), engine.levels)

    def test_manual_order_at_new_price_adds_visible_grid_level(self) -> None:
        engine = self._engine()

        with (
            patch("engine.api_place_order", return_value=("order-120", [])),
            patch.object(engine, "save_state", return_value=True),
        ):
            order_id, _logs, error_msg = engine.place_manual_order(
                Decimal("120"),
                "sell",
                Decimal("0.01"),
            )

        self.assertEqual(order_id, "order-120")
        self.assertIsNone(error_msg)
        self.assertIn("120.00", engine.active_orders)
        self.assertIn(Decimal("120"), engine.levels)

    def test_add_empty_level_adds_persisted_grid_level_without_order(self) -> None:
        engine = self._engine()

        with patch.object(engine, "save_state", return_value=True):
            added, error_msg = engine.add_empty_level(Decimal("120"))

        self.assertTrue(added)
        self.assertIsNone(error_msg)
        self.assertIn(Decimal("120"), engine.levels)
        self.assertNotIn("120.00", engine.active_orders)

    def test_add_empty_level_rejects_an_existing_grid_level(self) -> None:
        engine = self._engine()

        with patch.object(engine, "save_state", return_value=True) as save_state:
            added, error_msg = engine.add_empty_level(Decimal("100"))

        self.assertFalse(added)
        self.assertEqual(error_msg, "El nivel 100.00 ya existe en el grid.")
        save_state.assert_not_called()

    def test_fill_empty_auto_toggle_is_saved_and_exposed_in_snapshot(self) -> None:
        engine = self._engine()

        with patch.object(engine, "save_state", return_value=True) as save_state:
            engine.set_fill_empty_enabled(False)

        self.assertFalse(engine.get_runtime_snapshot()["fill_empty_enabled"])
        self.assertFalse(engine._build_state_snapshot_locked()["fill_empty_enabled"])
        save_state.assert_called_once()

    def test_whitelisted_ip_error_pauses_fill_detection_and_notifies_once(self) -> None:
        engine = self._engine()
        blocked = {
            "error": True,
            "status_code": 401,
            "body": {"message": "API key can only be used for authentication from whitelisted IP"},
        }
        with patch("engine.get_historical_orders", return_value=(blocked, [])), patch(
            "engine.get_active_orders"
        ) as active_orders, patch("engine._notify") as notify:
            filled, _logs = engine.detect_fills(Decimal("100"))
            self.assertEqual(filled, [])
            self.assertTrue(engine.get_runtime_snapshot()["fills_paused_for_whitelisted_ip"])
            active_orders.assert_not_called()
            notify.assert_called_once()

            engine.detect_fills(Decimal("100"))
            notify.assert_called_once()

    def test_ip_pause_is_not_triggered_by_an_unrelated_401(self) -> None:
        engine = self._engine()
        response = {
            "error": True,
            "status_code": 401,
            "body": {"message": "Invalid API key"},
        }
        self.assertFalse(engine._is_whitelisted_ip_error(response))
        self.assertFalse(engine.get_runtime_snapshot()["fills_paused_for_whitelisted_ip"])

    def test_fill_empty_preview_lists_all_empty_sides_when_center_is_active(self) -> None:
        engine = self._engine()
        with engine._state_lock:
            engine.active_orders["100.00"] = {
                "side": "buy",
                "order_id": "order-100",
                "price": Decimal("100"),
                "placed_at": 1.0,
                "size": Decimal("0.01"),
            }

        preview = engine.preview_fill_empty_levels(Decimal("100"))

        self.assertEqual(
            [(item["side"], item["price"]) for item in preview["to_place"]],
            [("sell", Decimal("110")), ("buy", Decimal("90"))],
        )
        self.assertEqual(preview["skipped"], [])

    def test_fill_empty_uses_preview_plan(self) -> None:
        engine = self._engine()
        with engine._state_lock:
            engine.active_orders["100.00"] = {
                "side": "buy",
                "order_id": "order-100",
                "price": Decimal("100"),
                "placed_at": 1.0,
                "size": Decimal("0.01"),
            }

        with patch.object(engine, "_place_order_safe", return_value=True) as place_order:
            engine.fill_empty_levels(Decimal("100"))

        self.assertEqual(
            [(call.args[0], call.args[1]) for call in place_order.call_args_list],
            [(Decimal("110"), "sell"), (Decimal("90"), "buy")],
        )


if __name__ == "__main__":
    unittest.main()
