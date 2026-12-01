"""
@pyne
"""
import asyncio
import logging
import sqlite3
import time
from dataclasses import replace
from types import SimpleNamespace

import pytest

from pynecore import lib
from pynecore.core.broker.exceptions import (
    BrokerManualInterventionError,
    ExchangeConnectionError,
    ExchangeOrderRejectedError,
    JournalWriteError,
    OrderDispositionUnknownError,
    OrderSkippedByPlugin,
    UnexpectedCancelError,
    VenueWritesQuarantinedError,
)
from pynecore.core.broker.idempotency import KIND_CANCEL, KIND_CLOSE, KIND_ENTRY
from pynecore.core.broker.models import (
    CANCEL_REASON_VENUE_REJECTED,
    OrderExecution,
    OrderStatus,
    VENUE_DRIVEN_CANCEL_REASONS,
    BracketAttachRejectContext,
    CancelDispositionOutcome,
    CancelIntent,
    CapabilityLevel,
    CloseIntent,
    DispatchEnvelope,
    EntryIntent,
    ExitIntent,
    LegType,
    OrderType,
    QuarantineKind,
)
from pynecore.core.broker.native_failsafe_manager import NativeBracketSnapshot
from pynecore.core.broker.parked_dispatch import (
    ParkedDispatchResolver,
    ParkedOutcome,
    ParkedVerdict,
)
from pynecore.core.broker.one_way_emulator import (
    OneWayEmulator,
    close_leg_attempt_client_order_id,
)
from pynecore.core.broker.protection_guard import ProtectionLevels, rebaseline_after_resume
from pynecore.core.broker.run_identity import RunIdentity
from pynecore.core.broker.storage import (
    ENTRY_FILL_EVIDENCE_HOLD_EVENT_KIND,
    HELD_EXECUTION_CLOSE_EVENT_KIND,
    BrokerStore,
    RunContext,
)
from pynecore.core.broker.store_helpers import (
    CLOSE_ENDED_PARTIALLY_EVENT,
    CLOSE_ENDED_UNFILLED_EVENT,
    CLOSE_EXECUTED_QTY_KEY,
    ENTRY_KIND_POSITION,
    ENTRY_KIND_WORKING,
    create_bracket_ownership_row,
    create_close_leg_row,
    create_entry_order_row,
    is_proven_refusal,
    mark_disposition_unknown,
)
from pynecore.core.broker.position import BrokerPosition
from pynecore.core.broker.sync_engine import OrderSyncEngine
from pynecore.types.strategy import ADOPTED_STARTUP_ENTRY_ID

from pynecore_ctrader import CTrader, CTraderConfig
from pynecore_ctrader import recovery as ctrader_recovery
from pynecore_ctrader.exceptions import CTraderProtocolError, map_error_code
from pynecore_ctrader.helpers import (
    money_value,
    quantize_volume,
    round_price,
    volume_to_units,
)
from pynecore_ctrader.messages import OpenApiMessages_pb2 as _oa
from pynecore_ctrader.messages import OpenApiModelMessages_pb2 as _model
from pynecore_ctrader.models import _SymbolRules
from pynecore_ctrader.protection import _FILL_DELIVERY_EVENT, _ClaimedFill, _PositionDeal
from pynecore_ctrader.reconcile import _DealBridgeResult
from pynecore_ctrader.wire import WireClient

_RULES = _SymbolRules(
    symbol_id=1, digits=5, min_volume=1000, step_volume=1000, max_volume=10_000_000,
)


class _FakeBroker(CTrader):
    """cTrader broker with the wire layer stubbed out.

    Records every dispatched order request and returns a canned execution
    event, so the ``execute_*`` request-building and conversion logic can be
    exercised without a live connection.
    """

    def __init__(self, *, reconcile=None):
        super().__init__(symbol=None, config=_make_config())
        self._live_account_id = 999
        self._symbols_by_name = {'EURUSD': 1}
        self._symbols_by_id = {1: 'EURUSD'}
        self._symbol_rules = {'EURUSD': _RULES}
        self.sent: list = []
        self._canned_event: _oa.ProtoOAExecutionEvent | None = None
        self._reconcile_res = reconcile
        self._raise_on_dispatch: Exception | None = None
        self.coid_at_dispatch: str | None = None
        self.state_at_dispatch: str | None = None

    async def _get_symbol_rules(self, symbol: str) -> _SymbolRules:
        return _RULES

    async def _dispatch_order(
            self, req, *, coid, context, predecessor_cancel_ids=None,
    ):
        self.sent.append(req)
        self.coid_at_dispatch = coid
        if self.store_ctx is not None:
            row = self.store_ctx.get_order(coid)
            self.state_at_dispatch = row.state if row is not None else None
        if self._raise_on_dispatch is not None:
            raise self._raise_on_dispatch
        if self._canned_event is not None:
            return self._canned_event
        return _exec_event(_model.ProtoOAExecutionType.ORDER_ACCEPTED)

    async def _reconcile(self):
        return self._reconcile_res


def _make_config(**overrides) -> CTraderConfig:
    defaults = dict(demo=True, client_id="cid", client_secret="sec", account_id="999")
    defaults.update(overrides)
    return CTraderConfig(**defaults)


def _make_order(*, order_id=111, volume=1000, side=_model.ProtoOATradeSide.BUY,
                executed=0, price=0.0, order_type=_model.ProtoOAOrderType.MARKET,
                status=_model.ProtoOAOrderStatus.ORDER_STATUS_ACCEPTED,
                position_id=0, closing=False, limit=0.0, stop=0.0):
    return _model.ProtoOAOrder(
        orderId=order_id, orderType=order_type, orderStatus=status,
        executedVolume=executed, executionPrice=price, positionId=position_id,
        closingOrder=closing, limitPrice=limit, stopPrice=stop,
        tradeData=_model.ProtoOATradeData(symbolId=1, volume=volume, tradeSide=side),
    )


def _exec_event(exec_type, *, order=None, deal=None):
    ev = _oa.ProtoOAExecutionEvent(executionType=exec_type)
    ev.order.CopyFrom(order if order is not None else _make_order())
    if deal is not None:
        ev.deal.CopyFrom(deal)
    return ev


def _envelope(intent, run_tag="ab12"):
    return DispatchEnvelope(
        intent=intent, run_tag=run_tag, bar_ts_ms=1_700_000_000_000, retry_seq=0,
    )


# === Unit conversions =====================================================

def __test_quantize_volume_snaps_to_step__():
    # 10 units * 100 = 1000 centi-units, already on a 1000 step.
    assert quantize_volume(10.0, 1000) == 1000
    # 12.3 units -> 1230 centi, snapped to nearest 1000 -> 1000.
    assert quantize_volume(12.3, 1000) == 1000
    # 15.0 units -> 1500 centi, snapped to nearest 1000 -> 2000.
    assert quantize_volume(15.0, 1000) == 2000
    # Zero step falls back to a plain round of the centi value.
    assert quantize_volume(7.0, 0) == 700


def __test_quantize_volume_never_rounds_nonzero_to_zero__():
    """A nonzero request below step/2 snaps UP to one step, never to 0.

    Reachable only on a venue quoting ``minVolume < stepVolume / 2`` (the
    min/max gate runs on the raw centi-units before quantization); a
    zero-volume ``ProtoOANewOrderReq`` must never be emitted.
    """
    # 4 units -> 400 centi, below step/2 of 1000 -> snapped up, not to 0.
    assert quantize_volume(4.0, 1000) == 1000
    # A genuinely zero request stays zero.
    assert quantize_volume(0.0, 1000) == 0


def __test_volume_round_trip__():
    assert volume_to_units(1000) == 10.0
    assert volume_to_units(2500) == 25.0


def __test_round_price_uses_digits__():
    assert round_price(1.234567, 5) == 1.23457
    assert round_price(1.2, 3) == 1.2


def __test_money_value_uses_money_digits__():
    assert money_value(123456, 2) == 1234.56
    assert money_value(5_000_000, 5) == 50.0


# === Capabilities =========================================================

def __test_capabilities_native_where_expected__():
    caps = _FakeBroker().get_capabilities()
    assert caps.watch_orders is CapabilityLevel.NATIVE
    assert caps.fetch_position is CapabilityLevel.NATIVE
    assert caps.tp_sl_bracket is CapabilityLevel.NATIVE
    assert caps.stop_order is CapabilityLevel.NATIVE
    assert caps.trailing_stop is CapabilityLevel.NATIVE
    # Conservative until live verification (M2 open questions).
    assert caps.amend_order is CapabilityLevel.PARTIAL_NATIVE
    assert caps.idempotency is CapabilityLevel.PARTIAL_NATIVE
    # Software-upheld semantics.
    assert caps.reduce_only is CapabilityLevel.SOFTWARE
    assert caps.partial_qty_bracket_exit is CapabilityLevel.SOFTWARE
    assert caps.oca_cancel is CapabilityLevel.SOFTWARE


# === execute_entry: order mapping =========================================

def __test_entry_market_request__():
    broker = _FakeBroker()
    intent = EntryIntent(pine_id="Long", symbol="EURUSD", side="buy",
                         qty=10.0, order_type=OrderType.MARKET)
    orders = asyncio.run(broker.execute_entry(_envelope(intent)))
    req = broker.sent[0]
    assert isinstance(req, _oa.ProtoOANewOrderReq)
    assert req.orderType == _model.ProtoOAOrderType.MARKET
    assert req.tradeSide == _model.ProtoOATradeSide.BUY
    assert req.volume == 1000
    assert req.clientOrderId  # non-empty deterministic id
    assert len(orders) == 1 and orders[0].order_type is OrderType.MARKET


def __test_entry_limit_request_rounds_price__():
    broker = _FakeBroker()
    intent = EntryIntent(pine_id="Long", symbol="EURUSD", side="buy", qty=10.0,
                         order_type=OrderType.LIMIT, limit=1.234567)
    asyncio.run(broker.execute_entry(_envelope(intent)))
    req = broker.sent[0]
    assert req.orderType == _model.ProtoOAOrderType.LIMIT
    assert req.limitPrice == 1.23457
    assert req.timeInForce == _model.ProtoOATimeInForce.GOOD_TILL_CANCEL


def __test_entry_stop_request__():
    broker = _FakeBroker()
    intent = EntryIntent(pine_id="Short", symbol="EURUSD", side="sell", qty=10.0,
                         order_type=OrderType.STOP, stop=1.5)
    asyncio.run(broker.execute_entry(_envelope(intent)))
    req = broker.sent[0]
    assert req.orderType == _model.ProtoOAOrderType.STOP
    assert req.tradeSide == _model.ProtoOATradeSide.SELL
    assert req.stopPrice == 1.5


def __test_entry_below_min_volume_skipped__():
    broker = _FakeBroker()
    intent = EntryIntent(pine_id="Long", symbol="EURUSD", side="buy", qty=1.0,
                         order_type=OrderType.MARKET)
    with pytest.raises(OrderSkippedByPlugin):
        asyncio.run(broker.execute_entry(_envelope(intent)))
    assert broker.sent == []  # nothing reached the wire


def __test_entry_above_max_volume_skipped__():
    broker = _FakeBroker()
    intent = EntryIntent(pine_id="Long", symbol="EURUSD", side="buy",
                         qty=1_000_000.0, order_type=OrderType.MARKET)
    with pytest.raises(OrderSkippedByPlugin):
        asyncio.run(broker.execute_entry(_envelope(intent)))
    assert broker.sent == []


# === execute_entry: persist-first dispatch rows ===========================

def _open_store(tmp_path, broker) -> None:
    """Attach an in-memory-backed BrokerStore run context to ``broker``."""
    store = BrokerStore(tmp_path / "broker.sqlite", plugin_name=broker.plugin_name)
    identity = RunIdentity(
        strategy_id="persist", symbol="EURUSD", timeframe="60",
        account_id="persist-account",
    )
    broker.store_ctx = store.open_run(identity, script_source="// persist")


def _only_live_order(broker):
    rows = list(broker.store_ctx.iter_live_orders())
    assert len(rows) == 1
    return rows[0]


def __test_entry_persists_submitted_before_wire_send__(tmp_path):
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    intent = EntryIntent(pine_id="Long", symbol="EURUSD", side="buy",
                         qty=10.0, order_type=OrderType.MARKET)
    asyncio.run(broker.execute_entry(_envelope(intent)))
    # The dispatch row already existed in ``submitted`` at the instant the
    # wire send ran — persist-first ordering, not persist-after-ack.
    assert broker.state_at_dispatch == 'submitted'
    # ... and the ack promoted that same row to ``confirmed``.
    assert _only_live_order(broker).state == 'confirmed'


def __test_entry_timeout_marks_disposition_unknown__(tmp_path):
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    broker._raise_on_dispatch = OrderDispositionUnknownError(
        "cTrader entry timed out; disposition unknown", client_order_id="x",
    )
    intent = EntryIntent(pine_id="Long", symbol="EURUSD", side="buy",
                         qty=10.0, order_type=OrderType.MARKET)
    with pytest.raises(OrderDispositionUnknownError):
        asyncio.run(broker.execute_entry(_envelope(intent)))
    # The order may have reached the broker — keep the row for recovery.
    assert _only_live_order(broker).state == 'disposition_unknown'


def __test_entry_reject_marks_rejected__(tmp_path):
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    broker._raise_on_dispatch = ExchangeOrderRejectedError("cTrader rejected the order")
    intent = EntryIntent(pine_id="Long", symbol="EURUSD", side="buy",
                         qty=10.0, order_type=OrderType.MARKET)
    with pytest.raises(ExchangeOrderRejectedError):
        asyncio.run(broker.execute_entry(_envelope(intent)))
    # Definitive reject — the persist-first row lands terminal and closed:
    # nothing of it can reach the venue, so the run owns no live order.
    assert list(broker.store_ctx.iter_live_orders()) == []
    rows = broker.store_ctx._store._conn.execute(
        "SELECT state, closed_ts_ms FROM orders",
    ).fetchall()
    assert [(row['state'], row['closed_ts_ms'] is not None) for row in rows] == [
        ('rejected', True),
    ]


# === execute_exit / close: bracket + position close =======================

def __test_pre_write_guard_with_connection_down_raises_engine_connection_error__():
    # Regression (ctrader cycle 60, post-sleep offline window): with the live
    # connection down (_wire = None) the dispatch pre-write reads — symbol
    # rules, the open-position lookup via _reconcile, the state symbol-id
    # resolve and get_balance — used to raise the raw
    # CTraderConnectionError("live connection not established"). Escaping an
    # order dispatch untranslated, the sync engine's write bridge classified it
    # as an unrecoverable fault and quarantined the run with
    # BrokerManualInterventionError. No request was sent at these guards, so
    # they must surface the parkable ExchangeConnectionError instead.
    broker = CTrader(symbol=None, config=_make_config())
    broker._wire = None
    broker._live_account_id = None
    intent = ExitIntent(pine_id="Exit", from_entry="Long", symbol="EURUSD",
                        side="sell", qty=10.0, tp_price=1.30, sl_price=1.10)
    with pytest.raises(ExchangeConnectionError):
        asyncio.run(broker.execute_exit(_envelope(intent)))
    with pytest.raises(ExchangeConnectionError):
        asyncio.run(broker._reconcile())
    with pytest.raises(ExchangeConnectionError):
        asyncio.run(broker._resolve_state_symbol_id("EURUSD"))
    with pytest.raises(ExchangeConnectionError):
        asyncio.run(broker.get_balance())


def __test_exit_amends_position_sltp__():
    res = _oa.ProtoOAReconcileRes()
    res.position.append(_model.ProtoOAPosition(
        positionId=555,
        positionStatus=_model.ProtoOAPositionStatus.POSITION_STATUS_OPEN,
        tradeData=_model.ProtoOATradeData(symbolId=1, volume=1000,
                                          tradeSide=_model.ProtoOATradeSide.BUY),
    ))
    broker = _FakeBroker(reconcile=res)
    intent = ExitIntent(pine_id="Exit", from_entry="Long", symbol="EURUSD",
                        side="sell", qty=10.0, tp_price=1.30, sl_price=1.10)
    legs = asyncio.run(broker.execute_exit(_envelope(intent)))
    req = broker.sent[0]
    assert isinstance(req, _oa.ProtoOAAmendPositionSLTPReq)
    assert req.positionId == 555
    assert req.stopLoss == 1.1 and req.takeProfit == 1.3
    leg_ids = {leg.id for leg in legs}
    assert leg_ids == {"555:tp", "555:sl"}


def __test_close_request_uses_position_and_volume__():
    res = _oa.ProtoOAReconcileRes()
    res.position.append(_model.ProtoOAPosition(
        positionId=777,
        positionStatus=_model.ProtoOAPositionStatus.POSITION_STATUS_OPEN,
        tradeData=_model.ProtoOATradeData(symbolId=1, volume=1000,
                                          tradeSide=_model.ProtoOATradeSide.BUY),
    ))
    broker = _FakeBroker(reconcile=res)
    broker._canned_event = _exec_event(
        _model.ProtoOAExecutionType.ORDER_FILLED,
        order=_make_order(order_id=888, executed=1000, price=1.25,
                          status=_model.ProtoOAOrderStatus.ORDER_STATUS_FILLED),
    )
    intent = CloseIntent(pine_id="Long", symbol="EURUSD", side="sell", qty=10.0)
    order = asyncio.run(broker.execute_close(_envelope(intent)))
    req = broker.sent[0]
    assert isinstance(req, _oa.ProtoOAClosePositionReq)
    assert req.positionId == 777 and req.volume == 1000
    assert order.reduce_only is True


def _open_eurusd_position(position_id=777, volume=1000):
    res = _oa.ProtoOAReconcileRes()
    res.position.append(_model.ProtoOAPosition(
        positionId=position_id,
        positionStatus=_model.ProtoOAPositionStatus.POSITION_STATUS_OPEN,
        tradeData=_model.ProtoOATradeData(symbolId=1, volume=volume,
                                          tradeSide=_model.ProtoOATradeSide.BUY),
    ))
    return res


def _position_not_found_reject() -> ExchangeOrderRejectedError:
    reject = ExchangeOrderRejectedError(
        "cTrader rejected the order (POSITION_NOT_FOUND)")
    reject.__cause__ = CTraderProtocolError('POSITION_NOT_FOUND', '')
    return reject


def __test_close_racing_the_native_failsafe_is_a_skip__():
    # The native fail-safe SL took the whole position in the same tick the
    # software SL-partial close dispatched: the venue answers the close with
    # POSITION_NOT_FOUND. The book is flat there — surface "nothing to close"
    # instead of the fatal close reject (measured live, ctrader cycle 103).
    broker = _FakeBroker(reconcile=_open_eurusd_position())
    broker._raise_on_dispatch = _position_not_found_reject()
    intent = CloseIntent(
        pine_id="__pyne_partial_trigger__L-X1\0L\0sl_partial", symbol="EURUSD",
        side="sell", qty=5.0, synthetic_kind='partial_trigger', target_entry_id='L',
    )
    with pytest.raises(OrderSkippedByPlugin) as exc:
        asyncio.run(broker.execute_close(_envelope(intent)))
    assert exc.value.reason == 'nothing_to_close'
    assert 'POSITION_NOT_FOUND' in str(exc.value)
    assert isinstance(broker.sent[0], _oa.ProtoOAClosePositionReq)


def _position_locked_reject() -> ExchangeOrderRejectedError:
    reject = ExchangeOrderRejectedError(
        "cTrader rejected the order (POSITION_LOCKED)")
    reject.__cause__ = CTraderProtocolError('POSITION_LOCKED', '')
    return reject


def __test_close_racing_the_native_failsafe_fill_in_flight_is_a_skip__():
    # The same race one step earlier: the fail-safe fill is still executing,
    # so the venue answers POSITION_LOCKED rather than not-found (measured
    # live, ctrader cycle 116). The position may still hold size — surface a
    # distinct skip so the leg re-arms against the next snapshot.
    broker = _FakeBroker(reconcile=_open_eurusd_position())
    broker._raise_on_dispatch = _position_locked_reject()
    intent = CloseIntent(
        pine_id="__pyne_partial_trigger__L-X1\0L\0sl_partial", symbol="EURUSD",
        side="sell", qty=5.0, synthetic_kind='partial_trigger', target_entry_id='L',
    )
    with pytest.raises(OrderSkippedByPlugin) as exc:
        asyncio.run(broker.execute_close(_envelope(intent)))
    assert exc.value.reason == 'position_locked'
    assert 'POSITION_LOCKED' in str(exc.value)
    assert isinstance(broker.sent[0], _oa.ProtoOAClosePositionReq)
    broker = _FakeBroker(reconcile=_open_eurusd_position())
    broker._raise_on_dispatch = _position_locked_reject()
    intent = CloseIntent(pine_id="Long", symbol="EURUSD", side="sell", qty=10.0)
    with pytest.raises(OrderSkippedByPlugin) as exc:
        asyncio.run(broker.execute_close(_envelope(intent)))
    assert exc.value.reason == 'position_locked'


def __test_defensive_close_on_locked_position_keeps_the_reject__():
    broker = _FakeBroker(reconcile=_open_eurusd_position())
    broker._raise_on_dispatch = _position_locked_reject()
    intent = CloseIntent(
        pine_id="__pyne_defensive_close__L", symbol="EURUSD", side="sell",
        qty=10.0, synthetic_kind='defensive_close', target_position_coid='coid-L',
    )
    with pytest.raises(ExchangeOrderRejectedError):
        asyncio.run(broker.execute_close(_envelope(intent)))


def __test_script_close_on_vanished_position_is_a_skip__():
    broker = _FakeBroker(reconcile=_open_eurusd_position())
    broker._raise_on_dispatch = _position_not_found_reject()
    intent = CloseIntent(pine_id="Long", symbol="EURUSD", side="sell", qty=10.0)
    with pytest.raises(OrderSkippedByPlugin) as exc:
        asyncio.run(broker.execute_close(_envelope(intent)))
    assert exc.value.reason == 'nothing_to_close'


def __test_script_close_without_open_position_is_a_skip__():
    # No open position on the symbol at lookup time: same "already satisfied"
    # outcome, no request goes to the wire.
    broker = _FakeBroker(reconcile=_oa.ProtoOAReconcileRes())
    intent = CloseIntent(pine_id="Long", symbol="EURUSD", side="sell", qty=10.0)
    with pytest.raises(OrderSkippedByPlugin) as exc:
        asyncio.run(broker.execute_close(_envelope(intent)))
    assert exc.value.reason == 'nothing_to_close'
    assert broker.sent == []


def __test_defensive_close_on_vanished_position_keeps_the_reject__():
    # Defensive / reversal closes have their own recovery contracts in the
    # engine — the not-found race stays a loud reject for them.
    broker = _FakeBroker(reconcile=_open_eurusd_position())
    broker._raise_on_dispatch = _position_not_found_reject()
    intent = CloseIntent(
        pine_id="__pyne_defensive_close__L", symbol="EURUSD", side="sell",
        qty=10.0, synthetic_kind='defensive_close', target_position_coid='coid-L',
    )
    with pytest.raises(ExchangeOrderRejectedError):
        asyncio.run(broker.execute_close(_envelope(intent)))
    broker = _FakeBroker(reconcile=_oa.ProtoOAReconcileRes())
    with pytest.raises(ExchangeOrderRejectedError):
        asyncio.run(broker.execute_close(_envelope(intent)))


def __test_close_reject_for_another_reason_propagates__():
    broker = _FakeBroker(reconcile=_open_eurusd_position())
    reject = ExchangeOrderRejectedError("cTrader rejected the order (SOMETHING_ELSE)")
    reject.__cause__ = CTraderProtocolError('SOMETHING_ELSE', '')
    broker._raise_on_dispatch = reject
    intent = CloseIntent(pine_id="Long", symbol="EURUSD", side="sell", qty=10.0)
    with pytest.raises(ExchangeOrderRejectedError):
        asyncio.run(broker.execute_close(_envelope(intent)))


# === watch_orders: execution-event translation ============================

def __test_translate_entry_fill__():
    broker = _FakeBroker()
    deal = _model.ProtoOADeal(dealId=5, filledVolume=1000, executionPrice=1.2345,
                              commission=12, moneyDigits=2)
    ev = _exec_event(
        _model.ProtoOAExecutionType.ORDER_FILLED,
        order=_make_order(executed=1000, price=1.2345,
                          status=_model.ProtoOAOrderStatus.ORDER_STATUS_FILLED),
        deal=deal,
    )
    out = broker._translate_exec_event(ev)
    assert out is not None
    assert out.event_type == 'filled'
    assert out.fill_price == 1.2345
    assert out.fill_qty == 10.0
    assert out.fee == 0.12
    # The broker-native dealId is stamped as the canonical fill_id so the
    # engine's duplicate-fill gate can drop a redelivered copy of this fill.
    assert out.fill_id == "5"


@pytest.mark.parametrize("exec_type,expected", [
    (_model.ProtoOAExecutionType.ORDER_ACCEPTED, 'created'),
    (_model.ProtoOAExecutionType.ORDER_PARTIAL_FILL, 'partial'),
    (_model.ProtoOAExecutionType.ORDER_CANCELLED, 'cancelled'),
    (_model.ProtoOAExecutionType.ORDER_REJECTED, 'rejected'),
    (_model.ProtoOAExecutionType.ORDER_EXPIRED, 'cancelled'),
])
def __test_translate_event_types__(exec_type, expected):
    broker = _FakeBroker()
    out = broker._translate_exec_event(_exec_event(exec_type))
    assert out is not None and out.event_type == expected


def __test_translate_skips_non_lifecycle__():
    broker = _FakeBroker()
    out = broker._translate_exec_event(_exec_event(_model.ProtoOAExecutionType.SWAP))
    assert out is None


# === Venue-driven cancels of the bot's pending entries ====================

_FOREIGN_EXPIRY_MS = 1_700_000_900_000


def _entry_cancel_push(exec_type, *, server_event=False, expiry=None):
    """The bot's pending LIMIT entry (order 111) ended by ``exec_type``."""
    status = (_model.ProtoOAOrderStatus.ORDER_STATUS_EXPIRED
              if exec_type == _model.ProtoOAExecutionType.ORDER_EXPIRED
              else _model.ProtoOAOrderStatus.ORDER_STATUS_CANCELLED)
    order = _make_order(order_id=111, order_type=_model.ProtoOAOrderType.LIMIT,
                        status=status, limit=1.2)
    if expiry is not None:
        order.expirationTimestamp = expiry
    event = _exec_event(exec_type, order=order)
    event.isServerEvent = server_event
    return event


@pytest.mark.parametrize('exec_type, server_event', [
    (_model.ProtoOAExecutionType.ORDER_EXPIRED, False),
    (_model.ProtoOAExecutionType.ORDER_EXPIRED, True),
    (_model.ProtoOAExecutionType.ORDER_CANCELLED, True),
], ids=['expired', 'expired-server-event', 'server-cancelled'])
def __test_entry_cancel_the_venue_caused_carries_its_reason__(tmp_path, exec_type, server_event):
    """The venue expired or cancelled the bot's pending entry on its own: the
    event names the venue's reason, so the engine never runs the
    unexpected-cancel policy for it, and the retired row's audit keeps it."""
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    _dispatch_limit_entry(broker, order_id=111)
    coid = _only_live_order(broker).client_order_id

    out = broker._translate_exec_event(_entry_cancel_push(exec_type, server_event=server_event))

    assert out is not None and out.event_type == 'cancelled' and out.pine_id == 'Long'
    assert out.cancel_reason == CANCEL_REASON_VENUE_REJECTED
    assert out.cancel_reason in VENUE_DRIVEN_CANCEL_REASONS
    assert broker.store_ctx.get_order(coid).closed_ts_ms is not None
    assert _store_events(broker, 'cancelled')[-1] == {'cancel_reason': 'venue_rejected'}


@pytest.mark.parametrize('push', ['manual_cancel', 'foreign_expiry'])
def __test_entry_cancel_nothing_proves_the_venue_caused_has_no_reason__(tmp_path, push):
    """A cancel the venue does not flag as its own, or an expiry at a time the
    bot never set (someone else's edit of its order), stays unexplained: the
    engine's unexpected-cancel policy decides."""
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    _dispatch_limit_entry(broker, order_id=111)
    event = (_entry_cancel_push(_model.ProtoOAExecutionType.ORDER_CANCELLED)
             if push == 'manual_cancel'
             else _entry_cancel_push(_model.ProtoOAExecutionType.ORDER_EXPIRED,
                                     expiry=_FOREIGN_EXPIRY_MS))

    out = broker._translate_exec_event(event)

    assert out is not None and out.event_type == 'cancelled'
    assert out.cancel_reason is None


def __test_entry_expiry_the_venue_answer_showed_is_the_bots__(tmp_path):
    """An expiry the venue's answer to the bot's own write showed is the bot's,
    so the order expiring at it is the venue's mechanics."""
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    _dispatch_limit_entry(broker, order_id=111)
    answered = _make_order(order_id=111, order_type=_model.ProtoOAOrderType.LIMIT, limit=1.2)
    answered.expirationTimestamp = _FOREIGN_EXPIRY_MS
    broker._remember_own_order_attrs(_only_live_order(broker).client_order_id, answered)

    out = broker._translate_exec_event(_entry_cancel_push(
        _model.ProtoOAExecutionType.ORDER_EXPIRED, expiry=_FOREIGN_EXPIRY_MS))

    assert out is not None and out.cancel_reason == CANCEL_REASON_VENUE_REJECTED


# === Parked-entry fill recovery by clientOrderId echo =====================

def __test_translate_recovers_parked_entry_fill_by_coid__(tmp_path):
    # A MARKET entry that PARKED on an ambiguous timeout (disposition_unknown, no
    # order_id/position_id ref recorded) but in fact FILLED: the PUSH fill echoes
    # our coid, so it must be attributed to THIS entry — not mis-dropped as
    # external, which would strand an unmanaged open position until the next
    # restart's recovery re-entry.
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    create_entry_order_row(
        broker.store_ctx, coid='c1', symbol='EURUSD', side='buy', qty=10.0,
        intent_key='pine1', pine_entry_id='pine1',
        kind=ENTRY_KIND_POSITION, order_type='market',
    )
    mark_disposition_unknown(broker.store_ctx, coid='c1')
    broker.store_ctx.record_park('c1', 'pine1')
    assert 'c1' in broker.store_ctx.replay()[1]

    order = _make_order(order_id=111, executed=1000, position_id=222,
                        status=_model.ProtoOAOrderStatus.ORDER_STATUS_FILLED)
    order.clientOrderId = 'c1'
    deal = _model.ProtoOADeal(dealId=5, filledVolume=1000, executionPrice=1.2345)
    out = broker._translate_exec_event(
        _exec_event(_model.ProtoOAExecutionType.ORDER_FILLED, order=order, deal=deal))

    # Recovered (not dropped) and attributed to the parked entry.
    assert out is not None
    assert out.event_type == 'filled'
    assert out.pine_id == 'pine1'
    assert out.leg_type is LegType.ENTRY
    # Broker refs backfilled so every LATER event + the reconcile snapshot can
    # reverse-map, and the durable fill cursor advanced.
    assert broker.store_ctx.find_by_ref('order_id', '111') is not None
    assert broker.store_ctx.find_by_ref('position_id', '222') is not None
    row = broker.store_ctx.get_order('c1')
    assert row.state == 'confirmed'
    assert row.filled_qty == 10.0
    # The now-resolved park is dropped (a filled MARKET never re-surfaces in
    # get_open_orders, so it would otherwise be replayed forever).
    assert 'c1' not in broker.store_ctx.replay()[1]


def __test_translate_parked_entry_fill_whose_journal_write_failed_is_taken_again__(tmp_path):
    """The push fill of a parked MARKET entry (coid echo) fails at its journal
    write. Nothing of it stays done: the row keeps its parked state and
    unraised cursor, the deal is not taken as seen, and the same fill
    delivered again is recovered and booked."""
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    create_entry_order_row(
        broker.store_ctx, coid='c1', symbol='EURUSD', side='buy', qty=10.0,
        intent_key='pine1', pine_entry_id='pine1',
        kind=ENTRY_KIND_POSITION, order_type='market',
    )
    mark_disposition_unknown(broker.store_ctx, coid='c1')
    broker.store_ctx.record_park('c1', 'pine1')
    order = _make_order(order_id=111, executed=1000, position_id=222,
                        status=_model.ProtoOAOrderStatus.ORDER_STATUS_FILLED)
    order.clientOrderId = 'c1'
    deal = _model.ProtoOADeal(dealId=5, filledVolume=1000, executionPrice=1.2345)
    push = _exec_event(_model.ProtoOAExecutionType.ORDER_FILLED, order=order, deal=deal)

    def write_fails(*_args, **_kwargs):
        raise RuntimeError('journal write failed')

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(broker, '_journal_fill_delivery', write_fails)
        with pytest.raises(RuntimeError, match='journal write failed'):
            broker._translate_exec_event(push)

    row = broker.store_ctx.get_order('c1')
    assert row.state == 'disposition_unknown'
    assert row.filled_qty == 0.0
    assert broker.store_ctx.find_by_ref('order_id', '111') is None
    assert 'c1' in broker.store_ctx.replay()[1]
    assert 5 not in broker._seen_deal_ids

    out = broker._translate_exec_event(push)

    assert out is not None
    assert (out.event_type, out.pine_id, out.fill_id, out.fill_qty) == (
        'filled', 'pine1', '5', pytest.approx(10.0))
    assert broker.store_ctx.get_order('c1').filled_qty == 10.0


def __test_translate_never_resurrects_a_closed_row_by_coid__(tmp_path):
    """A coid echo on a row the journal already CLOSED is external, not a recovery.

    The reported rotation incident: a predecessor instance's resting STOP entry
    kept working at the venue under a coid whose journal row had since been
    reused, filled and closed by a later entry cycle. When the STOP finally
    fired, the coid matched the closed row, the recovery re-confirmed it and the
    engine booked the fill onto a position it no longer managed. A closed row
    proves the cycle is over: the row stays closed and the fill is never booked
    as that cycle's entry. The execution is the bot's own exposure all the
    same, so it is adopted on a row of its own under the synthetic adopted
    entry id.
    """
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    create_entry_order_row(
        broker.store_ctx, coid='c1', symbol='EURUSD', side='buy', qty=10.0,
        intent_key='pine1', pine_entry_id='pine1',
        kind=ENTRY_KIND_POSITION, order_type='market',
    )
    broker.store_ctx.upsert_order('c1', state='confirmed', filled_qty=10.0)
    broker.store_ctx.close_order('c1')

    order = _make_order(order_id=111, executed=1000, position_id=222,
                        status=_model.ProtoOAOrderStatus.ORDER_STATUS_FILLED)
    order.clientOrderId = 'c1'
    deal = _model.ProtoOADeal(dealId=5, filledVolume=1000, executionPrice=1.2345)
    out = broker._translate_exec_event(
        _exec_event(_model.ProtoOAExecutionType.ORDER_FILLED, order=order, deal=deal))

    assert out is not None
    assert out.pine_id == ADOPTED_STARTUP_ENTRY_ID
    assert out.order.client_order_id != 'c1'
    assert _ignored_external(broker) == []
    # The closed row stays closed: no ref backfill, no state rewrite.
    assert broker.store_ctx.find_by_ref('order_id', '111').client_order_id != 'c1'
    closed = broker.store_ctx.get_order('c1')
    assert closed.closed_ts_ms is not None
    assert closed.filled_qty == 10.0


def __test_translate_suppresses_push_already_counted_by_reconcile__(tmp_path):
    """A PUSH entry fill whose cumulative the reconcile working-row path already
    counted (durable cursor ahead) is suppressed — not re-applied — while later
    genuine progress still emits.

    The reconcile working-row path advances the filled_qty cursor from
    order.executedVolume but cannot enumerate deals, so it never seeds
    _seen_deal_ids; a delayed PUSH for that same slice would otherwise double-
    apply in record_fill. The cursor snapshot at event entry catches it.
    """
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    create_entry_order_row(
        broker.store_ctx, coid='c1', symbol='EURUSD', side='buy', qty=10.0,
        intent_key='pine1', pine_entry_id='pine1',
        kind=ENTRY_KIND_POSITION, order_type='market',
    )
    # Reconcile already counted 6 units of the entry: order_id ref + cursor at 6.
    broker.store_ctx.add_ref('c1', 'order_id', '111')
    broker.store_ctx.set_filled('c1', 6.0)

    # Delayed PUSH for that same 6-unit progress (executedVolume=600 == cursor).
    order = _make_order(order_id=111, executed=600, position_id=222,
                        status=_model.ProtoOAOrderStatus.ORDER_STATUS_ACCEPTED)
    deal = _model.ProtoOADeal(dealId=7, filledVolume=600, executionPrice=1.2345)
    out = broker._translate_exec_event(
        _exec_event(_model.ProtoOAExecutionType.ORDER_PARTIAL_FILL, order=order, deal=deal))
    assert out is None  # suppressed — reconcile already counted this cumulative
    assert 7 in broker._seen_deal_ids  # recorded so a later PUSH replay is caught too

    # A genuinely new slice (cumulative 6 -> 10) still emits its delta.
    order2 = _make_order(order_id=111, executed=1000, position_id=222,
                         status=_model.ProtoOAOrderStatus.ORDER_STATUS_FILLED)
    deal2 = _model.ProtoOADeal(dealId=8, filledVolume=400, executionPrice=1.2360)
    out2 = broker._translate_exec_event(
        _exec_event(_model.ProtoOAExecutionType.ORDER_FILLED, order=order2, deal=deal2))
    assert out2 is not None
    assert out2.event_type == 'filled'
    assert out2.fill_qty == 4.0
    assert out2.fill_id == "8"


def __test_translate_malformed_push_does_not_burn_dealid__(tmp_path):
    """A malformed PUSH (no executionPrice, which record_fill ignores) must not
    burn its dealId or advance the cursor, so a corrected redelivery carrying the
    same dealId still applies.

    The plugin records a dealId and touches the fill cursor only for a fill it
    will actually apply (mirrors the engine's _is_duplicate_fill gate).
    """
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    create_entry_order_row(
        broker.store_ctx, coid='c1', symbol='EURUSD', side='buy', qty=10.0,
        intent_key='pine1', pine_entry_id='pine1',
        kind=ENTRY_KIND_POSITION, order_type='market',
    )
    broker.store_ctx.add_ref('c1', 'order_id', '111')

    order = _make_order(order_id=111, executed=1000, position_id=222,
                        status=_model.ProtoOAOrderStatus.ORDER_STATUS_FILLED)
    # Malformed: dealId present but no execution price -> record_fill ignores it.
    bad_deal = _model.ProtoOADeal(dealId=9, filledVolume=1000, executionPrice=0.0)
    broker._translate_exec_event(
        _exec_event(_model.ProtoOAExecutionType.ORDER_FILLED, order=order, deal=bad_deal))
    assert 9 not in broker._seen_deal_ids
    assert broker.store_ctx.get_order('c1').filled_qty == 0.0  # cursor not advanced

    # Corrected redelivery with the SAME dealId -> applied (not dropped/suppressed).
    good_deal = _model.ProtoOADeal(dealId=9, filledVolume=1000, executionPrice=1.2345)
    out = broker._translate_exec_event(
        _exec_event(_model.ProtoOAExecutionType.ORDER_FILLED, order=order, deal=good_deal))
    assert out is not None
    assert out.event_type == 'filled'
    assert out.fill_qty == 10.0
    assert out.fill_id == "9"


def __test_translate_external_fill_without_coid_still_dropped__(tmp_path):
    # A fill that reverse-maps to no row this run placed (no coid echo, no ref)
    # stays external — the coid fallback must not weaken the external-drop policy.
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    order = _make_order(order_id=999, executed=1000, position_id=888,
                        status=_model.ProtoOAOrderStatus.ORDER_STATUS_FILLED)
    out = broker._translate_exec_event(
        _exec_event(_model.ProtoOAExecutionType.ORDER_FILLED, order=order))
    assert out is None


def __test_translate_closing_fill_with_coid_not_recovered_as_entry__(tmp_path):
    # The closingOrder guard keeps a coid match from ever reclassifying a close
    # fill as an entry (a close carries no ProtoOAClosePositionReq clientOrderId,
    # but lock the guard regardless).
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    create_entry_order_row(
        broker.store_ctx, coid='c2', symbol='EURUSD', side='buy', qty=10.0,
        intent_key='pine2', pine_entry_id='pine2',
        kind=ENTRY_KIND_POSITION, order_type='market',
    )
    mark_disposition_unknown(broker.store_ctx, coid='c2')
    order = _make_order(order_id=222, executed=1000, position_id=333,
                        status=_model.ProtoOAOrderStatus.ORDER_STATUS_FILLED,
                        closing=True)
    order.clientOrderId = 'c2'
    out = broker._translate_exec_event(
        _exec_event(_model.ProtoOAExecutionType.ORDER_FILLED, order=order))
    assert out is None
    assert broker.store_ctx.find_by_ref('order_id', '222') is None


def __test_translate_partial_close_fill_foreign_coid_persists_no_row__(tmp_path):
    """A partial-close fill with a venue-supplied foreign coid must not upsert a row.

    The venue's close order carries its own ``clientOrderId`` (observed live as
    ``'27'``) that is not one of ours. The position-linking step used to pass it
    to ``upsert_order``, which raised ``ValueError`` on the under-specified new
    row and killed ``watch_orders`` mid-campaign. Linking is entry-row-only:
    the close fill must translate to a CLOSE leg for its entry and leave the
    store without a foreign row.
    """
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    create_entry_order_row(
        broker.store_ctx, coid='c1', symbol='EURUSD', side='buy', qty=20.0,
        intent_key='pineL', pine_entry_id='pineL',
        kind=ENTRY_KIND_POSITION, order_type='market',
    )
    broker.store_ctx.add_ref('c1', 'order_id', '111')
    broker.store_ctx.add_ref('c1', 'position_id', '52695200')
    # A self-close always registers the dispatch record (execute_close /
    # close_leg). This is the run-owned handle that attributes the close fill;
    # the shared ``position_id`` ref alone is deliberately NOT enough (it is
    # present in every run that entered the netted position — see
    # ``_resolve_identity`` run-ownership isolation). The own-close record
    # marks the fill as this run's, not a manual close.
    broker._close_dispatch_pine_by_position[52695200] = 'pineL'
    broker._settle_own_close(broker._open_own_close(52695200), 777)

    order = _make_order(order_id=777, executed=1000, position_id=52695200,
                        closing=True,
                        status=_model.ProtoOAOrderStatus.ORDER_STATUS_FILLED)
    order.clientOrderId = '27'
    deal = _model.ProtoOADeal(dealId=42, filledVolume=1000, executionPrice=1.1)
    ev = _exec_event(_model.ProtoOAExecutionType.ORDER_FILLED, order=order,
                     deal=deal)
    # The post-execution snapshot reports the position still OPEN (partial
    # close: 20-unit entry reduced by 10).
    ev.position.CopyFrom(_model.ProtoOAPosition(
        positionId=52695200,
        positionStatus=_model.ProtoOAPositionStatus.POSITION_STATUS_OPEN,
        tradeData=_model.ProtoOATradeData(symbolId=1, volume=1000,
                                          tradeSide=_model.ProtoOATradeSide.BUY),
    ))

    out = broker._translate_exec_event(ev)

    assert out is not None
    assert out.event_type == 'filled'
    assert out.leg_type is LegType.CLOSE
    assert out.from_entry == 'pineL'
    assert out.fill_qty == 10.0
    # The foreign coid never became a store row, and the entry row survived.
    assert broker.store_ctx.get_order('27') is None
    assert broker.store_ctx.get_order('c1') is not None
    assert broker._deferred_interventions == []


def __test_translate_close_fill_on_adopted_position_maps_via_dispatch_record__(tmp_path):
    """A close fill on a startup-adopted position maps through the dispatch record.

    No entry row of this run links the ``positionId`` (the position was opened
    by a prior process and adopted), so the ref index misses and the fill of
    our OWN close used to be dropped as external activity — the strategy never
    observed its flatten. ``execute_close`` records the position's Pine id so
    ``_resolve_identity`` can attribute the fill as a CLOSE leg.
    """
    res = _oa.ProtoOAReconcileRes()
    res.position.append(_model.ProtoOAPosition(
        positionId=777,
        positionStatus=_model.ProtoOAPositionStatus.POSITION_STATUS_OPEN,
        tradeData=_model.ProtoOATradeData(symbolId=1, volume=1000,
                                          tradeSide=_model.ProtoOATradeSide.BUY),
    ))
    broker = _FakeBroker(reconcile=res)
    _open_store(tmp_path, broker)
    broker._canned_event = _exec_event(
        _model.ProtoOAExecutionType.ORDER_FILLED,
        order=_make_order(order_id=888, executed=1000, price=1.25,
                          status=_model.ProtoOAOrderStatus.ORDER_STATUS_FILLED),
    )
    intent = CloseIntent(pine_id="Long", symbol="EURUSD", side="sell", qty=10.0)
    asyncio.run(broker.execute_close(_envelope(intent)))

    # The PUSH copy of the close fill: closingOrder, no refs for its ids.
    order = _make_order(order_id=888, executed=1000, position_id=777,
                        closing=True,
                        status=_model.ProtoOAOrderStatus.ORDER_STATUS_FILLED)
    deal = _model.ProtoOADeal(dealId=77, filledVolume=1000, executionPrice=1.25)
    out = broker._translate_exec_event(
        _exec_event(_model.ProtoOAExecutionType.ORDER_FILLED, order=order,
                    deal=deal))

    assert out is not None
    assert out.event_type == 'filled'
    assert out.leg_type is LegType.CLOSE
    assert out.from_entry == 'Long'
    assert out.fill_qty == 10.0


def __test_translate_foreign_run_entry_fill_on_shared_position_dropped__(tmp_path):
    """A concurrent run's entry fill on the SHARED netted positionId is dropped.

    On a one-way account both runs attach their entries to the same venue
    ``positionId`` and each records a ``position_id`` ref for it. This run's
    PUSH stream also sees the OTHER run's entry fill (a different, un-journaled
    ``orderId`` but the same shared ``positionId``). Attributing it through the
    shared ``position_id`` ref would grow this run's position past its own
    slice. Only the run-unique ``order_id`` may attribute an entry, so the
    foreign fill is dropped as external activity.
    """
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    create_entry_order_row(
        broker.store_ctx, coid='c1', symbol='EURUSD', side='buy', qty=10.0,
        intent_key='pineL', pine_entry_id='pineL',
        kind=ENTRY_KIND_POSITION, order_type='market',
    )
    # This run's own entry: order 111 -> shared position 999.
    broker.store_ctx.add_ref('c1', 'order_id', '111')
    broker.store_ctx.add_ref('c1', 'position_id', '999')

    # The other run's entry fill: a DIFFERENT orderId, the SAME shared position.
    order = _make_order(order_id=222, executed=1000, position_id=999,
                        status=_model.ProtoOAOrderStatus.ORDER_STATUS_FILLED)
    deal = _model.ProtoOADeal(dealId=7, filledVolume=1000, executionPrice=1.2)
    out = broker._translate_exec_event(
        _exec_event(_model.ProtoOAExecutionType.ORDER_FILLED, order=order,
                    deal=deal))
    assert out is None


def __test_translate_foreign_run_close_fill_on_shared_position_dropped__(tmp_path):
    """A concurrent run's close fill on the SHARED netted positionId is dropped.

    This run entered the netted position (so it holds a ``position_id`` ref) but
    did NOT dispatch this close. The other run's close of the shared net reaches
    this run's PUSH stream as a ``closingOrder`` fill on the shared
    ``positionId``. Booking it through the shared ``position_id`` ref would
    record a phantom exit against this run's still-open slice; only a close THIS
    run dispatched (``_close_dispatch_pine_by_position``) is ours.
    """
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    create_entry_order_row(
        broker.store_ctx, coid='c1', symbol='EURUSD', side='buy', qty=10.0,
        intent_key='pineL', pine_entry_id='pineL',
        kind=ENTRY_KIND_POSITION, order_type='market',
    )
    broker.store_ctx.add_ref('c1', 'order_id', '111')
    broker.store_ctx.add_ref('c1', 'position_id', '999')
    # This run dispatched NO close -> _close_dispatch_pine_by_position is empty.

    order = _make_order(order_id=888, executed=1000, position_id=999,
                        closing=True,
                        status=_model.ProtoOAOrderStatus.ORDER_STATUS_FILLED)
    deal = _model.ProtoOADeal(dealId=8, filledVolume=1000, executionPrice=1.2)
    out = broker._translate_exec_event(
        _exec_event(_model.ProtoOAExecutionType.ORDER_FILLED, order=order,
                    deal=deal))
    assert out is None
    # This run's own entry row is untouched by the foreign close.
    assert broker.store_ctx.get_order('c1') is not None


def _seed_owned_entry(broker, *, coid='c1', pine_id='L', position_id=54302872,
                      order_id='70211174'):
    """Seed a filled entry row of this run holding ``position_id``."""
    create_entry_order_row(
        broker.store_ctx, coid=coid, symbol='EURUSD', side='buy', qty=10.0,
        intent_key=pine_id, pine_entry_id=pine_id,
        kind=ENTRY_KIND_POSITION, order_type='market',
    )
    broker.store_ctx.upsert_order(
        coid, state='confirmed', filled_qty=10.0,
        exchange_order_id=str(position_id),
        extras={'kind': 'position', 'order_type': 'market',
                'order_id': order_id, 'position_id': position_id},
    )
    broker.store_ctx.add_ref(coid, 'order_id', order_id)


def _venue_bracket_close_event(*, position_id, order_id=70215164):
    """A filled closing execution fired by the venue's own SL/TP bracket."""
    order = _make_order(order_id=order_id, executed=1000,
                        position_id=position_id, closing=True,
                        order_type=_model.ProtoOAOrderType.STOP_LOSS_TAKE_PROFIT,
                        status=_model.ProtoOAOrderStatus.ORDER_STATUS_FILLED)
    deal = _model.ProtoOADeal(dealId=60775467, filledVolume=1000,
                             executionPrice=1.1)
    return _exec_event(_model.ProtoOAExecutionType.ORDER_FILLED, order=order,
                       deal=deal)


def _ignored_external(broker) -> list:
    return list(broker.store_ctx.iter_events_by_kind_since(
        'external_activity_ignored', 0))


def _own_untracked_fill(broker, *, by='coid', order_id=555, deal_id=4242, executed=1000,
                        volume=1000, status=_model.ProtoOAOrderStatus.ORDER_STATUS_FILLED,
                        position_id=58367450,
                        exec_type=_model.ProtoOAExecutionType.ORDER_FILLED):
    """A fill of an order of ``broker``'s run (``by`` its coid or label) no row tracks."""
    run_tag = broker.store_ctx.run_tag
    order = _make_order(order_id=order_id, volume=volume, executed=executed,
                        position_id=position_id, status=status)
    if by == 'coid':
        order.clientOrderId = f"{run_tag}-7rxpdapr-0mv9ub05c-e0"
    elif by == 'label':
        order.tradeData.label = run_tag
    else:
        order.clientOrderId = 'intruder-1'
    return _exec_event(exec_type, order=order,
                       deal=_model.ProtoOADeal(dealId=deal_id, filledVolume=1000,
                                               executionPrice=1.1))


@pytest.mark.parametrize('by', ['coid', 'label'])
def __test_fill_of_an_own_order_without_a_row_is_adopted_in_run__(tmp_path, by):
    """A fill of an order carrying the run's tag that no journal row tracks is
    the bot's own exposure: it is journalled on a row of its own under the
    synthetic adopted entry id and booked now, not left for a restart."""
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    run_tag = broker.store_ctx.run_tag

    event = broker._translate_exec_event(_own_untracked_fill(broker, by=by))

    coid = f"{run_tag}-own-555"
    assert event is not None
    assert event.leg_type is LegType.ENTRY
    assert event.pine_id == ADOPTED_STARTUP_ENTRY_ID
    assert event.fill_qty == pytest.approx(10.0)
    assert event.fill_id == '4242'
    assert event.order.client_order_id == coid
    row = broker.store_ctx.get_order(coid)
    assert row.closed_ts_ms is None
    assert row.filled_qty == pytest.approx(10.0)
    assert row.exchange_order_id == '58367450'
    assert (row.extras or {}).get('kind') == ENTRY_KIND_POSITION
    assert broker.store_ctx.find_by_ref('order_id', '555').client_order_id == coid
    assert len(_store_events(broker, 'ctrader_own_fill_adopted')) == 1
    assert _store_events(broker, 'ctrader_own_fill_untracked') == []
    assert _ignored_external(broker) == []


def __test_fill_of_a_foreign_order_without_a_row_is_ignored__(tmp_path):
    broker = _FakeBroker()
    _open_store(tmp_path, broker)

    assert broker._translate_exec_event(_own_untracked_fill(broker, by='foreign')) is None

    assert _store_events(broker, 'ctrader_own_fill_adopted') == []
    assert _store_events(broker, 'ctrader_own_fill_untracked') == []
    assert len(_ignored_external(broker)) == 1


def __test_an_own_fill_adopted_in_run_reaches_the_engine_s_book__(tmp_path, monkeypatch):
    """The engine books the adopted fill and the next fill of the same order
    through the adopted row; the book equals the venue while the run goes on."""
    monkeypatch.setattr(lib, '_script', SimpleNamespace(initial_capital=1_000_000.0))
    broker = _FakeBroker(reconcile=__test_helper_venue(0))
    _open_store(tmp_path, broker)
    engine = __test_helper_engine(broker)
    engine.reconcile()
    first = _own_untracked_fill(broker, executed=1000, volume=2000, position_id=54302872,
                                status=_model.ProtoOAOrderStatus.ORDER_STATUS_ACCEPTED,
                                exec_type=_model.ProtoOAExecutionType.ORDER_PARTIAL_FILL)

    __test_helper_book(engine, _deliver(broker, [first]))

    assert engine._position.size == pytest.approx(10.0)
    coid = f"{broker.store_ctx.run_tag}-own-555"
    row = broker.store_ctx.get_order(coid)
    assert row.exchange_order_id == '555'
    assert (row.extras or {}).get('kind') == ENTRY_KIND_WORKING
    second = _own_untracked_fill(broker, executed=2000, volume=2000, deal_id=4243,
                                 position_id=54302872)

    __test_helper_book(engine, _deliver(broker, [second]))

    assert engine._position.size == pytest.approx(20.0)
    assert broker.store_ctx.get_order(coid).filled_qty == pytest.approx(20.0)
    assert len(_store_events(broker, 'ctrader_own_fill_adopted')) == 1
    assert {trade.entry_id for trade in engine._position.open_trades} == {
        ADOPTED_STARTUP_ENTRY_ID}
    broker._reconcile_res = __test_helper_venue(2000)
    engine.reconcile()
    assert engine._position.size == pytest.approx(20.0)


def __test_an_own_fill_the_engine_holds_is_left_to_the_hold_s_recovery__(tmp_path):
    """The engine holds the order for its execution evidence: its recovery
    books the execution, so adopting it as well would book it twice."""
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    broker.store_ctx.held_execution_order_ids = lambda: frozenset({'555'})

    assert broker._translate_exec_event(_own_untracked_fill(broker)) is None

    assert broker.store_ctx.get_order(f"{broker.store_ctx.run_tag}-own-555") is None
    assert _store_events(broker, 'ctrader_own_fill_adopted') == []
    assert len(_store_events(broker, 'ctrader_own_fill_untracked')) == 1


def __test_an_own_closing_fill_without_a_row_is_not_adopted__(tmp_path):
    """A closing fill reduces a position no row of the run holds: nothing to adopt."""
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    event = _own_untracked_fill(broker)
    event.order.closingOrder = True

    assert broker._translate_exec_event(event) is None

    assert broker.store_ctx.get_order(f"{broker.store_ctx.run_tag}-own-555") is None
    assert len(_store_events(broker, 'ctrader_own_fill_untracked')) == 1


def __test_venue_bracket_close_attributes_to_owning_entry__(tmp_path):
    """The venue's own SL/TP fill on a run-owned position is NOT external.

    Neither run-unique handle matches: the closing order's ``orderId`` is the
    venue's (never journaled) and this run dispatched no close, so the fill used
    to be dropped as external activity while the engine's book kept the stale
    open size for the rest of the cycle. The live bracket-ownership row (and the
    entry row's own ``position_id`` mirror) proves the protection that fired is
    ours, so the fill must surface as that entry's CLOSE leg.
    """
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    _seed_owned_entry(broker)
    create_bracket_ownership_row(
        broker.store_ctx, coid='bo:L\0L:54302872', symbol='EURUSD',
        side='sell', qty=10.0, intent_key='L\0L', pine_entry_id='exitL',
        from_entry='L', leg_id='54302872', attach_coid='attach-1',
        tp_price=None, sl_price=1.05, trail_price=None, trail_offset=None,
    )

    out = broker._translate_exec_event(
        _venue_bracket_close_event(position_id=54302872))

    assert out is not None
    assert out.event_type == 'filled'
    assert out.leg_type is LegType.CLOSE
    assert out.from_entry == 'L'
    assert out.pine_id is None
    assert out.fill_qty == 10.0
    assert _ignored_external(broker) == []


def __test_venue_bracket_close_attributes_via_entry_position_mirror__(tmp_path):
    """A NETTING account has no ownership row — the entry mirror attributes it.

    cTrader protective levels are position attributes, so a netting run never
    writes a per-leg ownership row (those come from the core one-way emulator on
    a hedging account). The live entry row's ``extras['position_id']`` is then
    the run's exposure proof.
    """
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    _seed_owned_entry(broker)

    out = broker._translate_exec_event(
        _venue_bracket_close_event(position_id=54302872))

    assert out is not None
    assert out.leg_type is LegType.CLOSE
    assert out.from_entry == 'L'
    assert _ignored_external(broker) == []


def __test_venue_close_on_unowned_position_stays_external__(tmp_path):
    """A closing fill on a position this run does not own is still external.

    Same shape as the attributed case, but the ``positionId`` matches neither an
    ownership row nor any live entry row of this run (a manual trade or another
    bot on the account). Attributing it would corrupt this strategy's position,
    so it must be dropped and audited.
    """
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    _seed_owned_entry(broker)

    out = broker._translate_exec_event(
        _venue_bracket_close_event(position_id=99999999))

    assert out is None
    ignored = _ignored_external(broker)
    assert len(ignored) == 1
    assert ignored[0]['position_id'] == 99999999


def _co_own_leg(broker, *, from_entry, intent_key, position_id=54302872) -> None:
    create_bracket_ownership_row(
        broker.store_ctx, coid=f'bo:{intent_key}:{position_id}', symbol='EURUSD',
        side='sell', qty=10.0, intent_key=intent_key, pine_entry_id='exit',
        from_entry=from_entry, leg_id=str(position_id), attach_coid='attach-1',
        tp_price=None, sl_price=1.05, trail_price=None, trail_offset=None,
    )


def __test_venue_close_on_a_hedged_leg_goes_to_the_entry_that_opened_it__(tmp_path):
    """Several exits own one leg (the core merges their levels into its one
    protection), but the leg's own entry row proves which entry it holds:
    that proof wins over the ownership rows, whichever of them comes first."""
    broker = _FakeBroker()
    broker._hedging_enabled = True
    _open_store(tmp_path, broker)
    _seed_owned_entry(broker, pine_id='L2')
    _co_own_leg(broker, from_entry='L1', intent_key='X1\0L1')
    _co_own_leg(broker, from_entry='L2', intent_key='X2\0L2')

    out = broker._translate_exec_event(
        _venue_bracket_close_event(position_id=54302872))

    assert out is not None
    assert out.leg_type is LegType.CLOSE
    assert out.from_entry == 'L2'
    [audit] = _store_events(broker, 'venue_close_attributed_to_entry')
    assert audit['owner_entries'] == ['L2']


@pytest.mark.parametrize('hedged', [True, False])
def __test_venue_close_of_a_leg_several_entries_own_names_no_entry__(tmp_path, hedged):
    """No entry row proves the leg's entry (a netting position, or a hedged
    leg the journal cannot attribute) and the ownership rows name two
    entries: the close is not given to either, but it is still the run's
    close and is booked as a reduction of the position."""
    broker = _FakeBroker()
    broker._hedging_enabled = hedged
    _open_store(tmp_path, broker)
    _seed_owned_entry(broker, pine_id='L1')
    _seed_owned_entry(broker, coid='c2', pine_id='L2', order_id='70211175')
    _co_own_leg(broker, from_entry='L2', intent_key='X2\0L2')
    _co_own_leg(broker, from_entry='L1', intent_key='X1\0L1')

    out = broker._translate_exec_event(
        _venue_bracket_close_event(position_id=54302872))

    assert out is not None
    assert out.event_type == 'filled'
    assert out.leg_type is LegType.CLOSE
    assert out.from_entry is None and out.pine_id is None
    assert out.fill_qty == pytest.approx(10.0)
    assert _ignored_external(broker) == []
    [audit] = _store_events(broker, 'venue_close_attributed_to_entry')
    assert audit['from_entry'] is None
    assert audit['owner_entries'] == ['L1', 'L2']


def __test_venue_close_of_a_netted_position_names_no_entry_when_others_hold_it_too__(tmp_path):
    """One exit owns the netted position's protection, but an older entry
    holds exposure in it too. The journal retires the close from the oldest
    rows, so naming the protection's owner would settle a different entry's
    bindings in the engine than in the journal it restores them from: the
    close is booked as a reduction without an entry."""
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    _seed_owned_entry(broker, pine_id='L1')
    _seed_owned_entry(broker, coid='c2', pine_id='L2', order_id='70211175')
    _co_own_leg(broker, from_entry='L2', intent_key='X2\0L2')

    out = broker._translate_exec_event(
        _venue_bracket_close_event(position_id=54302872))

    assert out is not None
    assert out.leg_type is LegType.CLOSE
    assert out.from_entry is None
    assert _ignored_external(broker) == []
    [audit] = _store_events(broker, 'venue_close_attributed_to_entry')
    assert audit['from_entry'] is None
    assert audit['owner_entries'] == ['L1', 'L2']


def __test_venue_close_of_a_netted_position_two_entries_hold_names_no_entry__(tmp_path):
    """Without ownership rows the entry rows decide; two entries holding the
    netted position cannot tell which one the protective close served."""
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    _seed_owned_entry(broker, pine_id='L1')
    _seed_owned_entry(broker, coid='c2', pine_id='L2', order_id='70211175')

    out = broker._translate_exec_event(
        _venue_bracket_close_event(position_id=54302872))

    assert out is not None
    assert out.leg_type is LegType.CLOSE
    assert out.from_entry is None
    assert _ignored_external(broker) == []


def _partial_close_event(*, position_id, deal_id, closed_cents, remaining_cents,
                         order_id=70215164):
    """A run-owned close fill that leaves the position OPEN with a remainder."""
    order = _make_order(order_id=order_id, executed=closed_cents,
                        position_id=position_id, closing=True,
                        order_type=_model.ProtoOAOrderType.STOP_LOSS_TAKE_PROFIT,
                        status=_model.ProtoOAOrderStatus.ORDER_STATUS_FILLED)
    deal = _model.ProtoOADeal(dealId=deal_id, filledVolume=closed_cents,
                              executionPrice=1.1)
    ev = _exec_event(_model.ProtoOAExecutionType.ORDER_FILLED, order=order,
                     deal=deal)
    ev.position.CopyFrom(_model.ProtoOAPosition(
        positionId=position_id,
        positionStatus=_model.ProtoOAPositionStatus.POSITION_STATUS_OPEN,
        tradeData=_model.ProtoOATradeData(
            symbolId=1, volume=remaining_cents,
            tradeSide=_model.ProtoOATradeSide.BUY),
    ))
    return ev


def __test_partial_close_fill_retires_exposure_not_the_watermark__(tmp_path):
    """A run-owned partial close books its quantity as retired exposure.

    The close executes under the venue's close ``orderId`` (never a journal
    row of ours), so before the fix NOTHING in the durable book recorded that
    the position shrank: the entry row kept its full ``filled_qty`` and the
    cycle-end venue-vs-journal audit read 10.0 owned against a 6.0 venue
    remainder. The ``filled_qty`` watermark must stay untouched (it is the
    de-dup cursor the PUSH / reconcile paths diff ``executedVolume`` against);
    the shrink lands in the ``journal_exposure_retired`` extras counter, and
    consecutive partials accumulate it.
    """
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    _seed_owned_entry(broker)

    out = broker._translate_exec_event(_partial_close_event(
        position_id=54302872, deal_id=61, closed_cents=400,
        remaining_cents=600))

    assert out is not None
    assert out.leg_type is LegType.CLOSE
    assert out.fill_qty == 4.0
    row = broker.store_ctx.get_order('c1')
    assert row is not None
    assert row.closed_ts_ms is None, "a partial close must keep the entry live"
    assert row.filled_qty == 10.0, "the execution watermark must not move"
    assert (row.extras or {})['journal_exposure_retired'] == pytest.approx(4.0)

    # A second partial (its own deal) accumulates onto the same counter.
    out = broker._translate_exec_event(_partial_close_event(
        position_id=54302872, deal_id=62, closed_cents=300,
        remaining_cents=300, order_id=70215165))
    assert out is not None
    row = broker.store_ctx.get_order('c1')
    assert row.filled_qty == 10.0
    assert (row.extras or {})['journal_exposure_retired'] == pytest.approx(7.0)


def __test_partial_close_retire_caps_at_the_rows_filled_exposure__(tmp_path):
    """An overshooting retire clamps the counter at the row's own fill.

    The quantity to retire can exceed what the journal attributes to this run.
    The counter must saturate at ``filled_qty`` — a negative owned
    contribution would flip the row's sign in the ownership sum.
    """
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    _seed_owned_entry(broker)

    broker._retire_partial_close_exposure(54302872, 15.0)

    row = broker.store_ctx.get_order('c1')
    assert (row.extras or {})['journal_exposure_retired'] == pytest.approx(10.0)


def __test_venue_close_of_a_merged_position_books_what_it_took_of_the_share__(tmp_path):
    """A NETTING SL / TP closing part of a merged position takes the bot's
    share only where it left the venue below that share.

    The bot holds 10 of a 20-unit merged position; the venue's protection
    closes 15 and leaves 5. At most 5 can still be the bot's, so 5 of its 10
    were closed: the event books 5 and the journal retires 5, not the 15 the
    venue closed for everyone.
    """
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    _seed_owned_entry(broker)
    calls = _spy_quarantine(broker)

    out = broker._translate_exec_event(_partial_close_event(
        position_id=54302872, deal_id=63, closed_cents=1500,
        remaining_cents=500))
    broker._flush_external_interventions()

    assert out is not None and out.leg_type is LegType.CLOSE
    assert out.fill_qty == pytest.approx(5.0)
    row = broker.store_ctx.get_order('c1')
    assert (row.extras or {})['journal_exposure_retired'] == pytest.approx(5.0)
    assert calls == []


def __test_partial_close_retire_reduces_pyramid_rows_fifo__(tmp_path):
    """With pyramid rows on one netted position the oldest absorbs first."""
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    _seed_owned_entry(broker, coid='c1', pine_id='L1')
    _seed_owned_entry(broker, coid='c2', pine_id='L2', order_id='70211175')
    broker.store_ctx.upsert_order('c1', filled_qty=4.0)
    broker.store_ctx.upsert_order('c2', filled_qty=6.0)

    out = broker._translate_exec_event(_partial_close_event(
        position_id=54302872, deal_id=64, closed_cents=500,
        remaining_cents=500))

    assert out is not None
    first = broker.store_ctx.get_order('c1')
    second = broker.store_ctx.get_order('c2')
    assert (first.extras or {})['journal_exposure_retired'] == pytest.approx(4.0)
    assert (second.extras or {})['journal_exposure_retired'] == pytest.approx(1.0)
    assert first.filled_qty == 4.0 and second.filled_qty == 6.0


def __test_partial_close_naming_an_entry_retires_that_entrys_rows_first__(tmp_path):
    """A partial close of one entry of a netted pyramid retires that entry's row.

    The core settles a close the event names an entry for against that entry's
    bindings first. Retiring the oldest row instead would leave the restart
    journal holding the closed entry's exposure under the other entry.
    """
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    _seed_owned_entry(broker, coid='c1', pine_id='L1')
    _seed_owned_entry(broker, coid='c2', pine_id='L2', order_id='70211175')
    broker.store_ctx.upsert_order('c1', filled_qty=4.0)
    broker.store_ctx.upsert_order('c2', filled_qty=6.0)
    # The run's close of L2, which the venue named order 70215164.
    broker._close_dispatch_pine_by_position[54302872] = 'L2'
    broker._close_settle_entry_by_position[54302872] = 'L2'
    broker._settle_own_close(broker._open_own_close(54302872), 70215164)

    out = broker._translate_exec_event(_partial_close_event(
        position_id=54302872, deal_id=65, closed_cents=500,
        remaining_cents=500))

    assert out is not None
    assert out.leg_type is LegType.CLOSE
    assert out.from_entry == 'L2'
    first = broker.store_ctx.get_order('c1')
    second = broker.store_ctx.get_order('c2')
    assert 'journal_exposure_retired' not in (first.extras or {})
    assert (second.extras or {})['journal_exposure_retired'] == pytest.approx(5.0)


def __test_partial_close_naming_an_entry_spills_the_rest_oldest_first__(tmp_path):
    """What the named entry's rows cannot absorb goes to the other rows FIFO."""
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    _seed_owned_entry(broker, coid='c1', pine_id='L1')
    _seed_owned_entry(broker, coid='c2', pine_id='L2', order_id='70211175')
    broker.store_ctx.upsert_order('c1', filled_qty=4.0)
    broker.store_ctx.upsert_order('c2', filled_qty=6.0)

    broker._retire_partial_close_exposure(54302872, 8.0, entry_id='L2')

    first = broker.store_ctx.get_order('c1')
    second = broker.store_ctx.get_order('c2')
    assert (second.extras or {})['journal_exposure_retired'] == pytest.approx(6.0)
    assert (first.extras or {})['journal_exposure_retired'] == pytest.approx(2.0)


def _seed_unfilled_entry(broker, *, coid, pine_id, order_id, position_id=54302872):
    """Seed an entry row of this run on ``position_id`` whose order has not filled yet."""
    create_entry_order_row(
        broker.store_ctx, coid=coid, symbol='EURUSD', side='buy', qty=10.0,
        intent_key=pine_id, pine_entry_id=pine_id,
        kind=ENTRY_KIND_POSITION, order_type='market',
    )
    broker.store_ctx.upsert_order(
        coid, state='confirmed', exchange_order_id=str(position_id),
        extras={'kind': 'position', 'order_type': 'market',
                'order_id': order_id, 'position_id': position_id},
    )
    broker.store_ctx.add_ref(coid, 'order_id', order_id)


def _entry_fill_event(*, order_id, deal_id, position_id=54302872, cents=1000):
    """A PUSH fill of the run's own entry order on a NETTING position."""
    order = _make_order(order_id=order_id, volume=cents, executed=cents, price=1.1,
                        position_id=position_id,
                        status=_model.ProtoOAOrderStatus.ORDER_STATUS_FILLED)
    deal = _model.ProtoOADeal(dealId=deal_id, filledVolume=cents, executionPrice=1.1)
    return _exec_event(_model.ProtoOAExecutionType.ORDER_FILLED, order=order, deal=deal)


def _deliver(broker, messages) -> list:
    """Run ``messages`` through :meth:`watch_orders`; return the events it yields."""
    async def run():
        broker._exec_events = asyncio.Queue()
        for message in messages:
            broker._exec_events.put_nowait(message)
        stream = broker.watch_orders()
        events = []
        try:
            while broker._exec_events.qsize() or broker._released_close_events:
                events.append(await asyncio.wait_for(stream.__anext__(), timeout=5.0))
        finally:
            await stream.aclose()
        return events
    return asyncio.run(run())


def __test_unbound_close_debits_the_entry_that_filled_first__(tmp_path):
    """An unbound close of a netted position debits the entries in fill order.

    L1 is journaled first, but L2's order fills first. The core binds each
    entry order on its first fill and settles a close that names no entry
    against the oldest binding (``BrokerPosition._settle_bindings``), so the
    venue's 5-unit close comes off L2. The journal must agree, or a restart
    rebuilds L1 at 5 and L2 at 10 while the engine held L1 at 10 and L2 at 5.
    """
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    _seed_unfilled_entry(broker, coid='c1', pine_id='L1', order_id='70211174')
    _seed_unfilled_entry(broker, coid='c2', pine_id='L2', order_id='70211175')

    events = _deliver(broker, [
        _entry_fill_event(order_id=70211175, deal_id=81),
        _entry_fill_event(order_id=70211174, deal_id=82),
        _partial_close_event(position_id=54302872, deal_id=83, closed_cents=500,
                             remaining_cents=1500),
    ])

    assert [(e.leg_type, e.pine_id, e.from_entry) for e in events] == [
        (LegType.ENTRY, 'L2', None), (LegType.ENTRY, 'L1', None),
        (LegType.CLOSE, None, None)]
    first = broker.store_ctx.get_order('c1')
    second = broker.store_ctx.get_order('c2')
    assert 'journal_exposure_retired' not in (first.extras or {})
    assert (second.extras or {})['journal_exposure_retired'] == pytest.approx(5.0)


def __test_unbound_close_after_a_restart_keeps_the_fill_order__(tmp_path):
    """The fill order is journaled: a later process debits in the same order."""
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    _seed_unfilled_entry(broker, coid='c1', pine_id='L1', order_id='70211174')
    _seed_unfilled_entry(broker, coid='c2', pine_id='L2', order_id='70211175')
    _deliver(broker, [
        _entry_fill_event(order_id=70211175, deal_id=81),
        _entry_fill_event(order_id=70211174, deal_id=82),
    ])
    restarted = _FakeBroker()
    restarted.store_ctx = broker.store_ctx

    restarted._retire_partial_close_exposure(54302872, 12.0, source='position_shrink')

    first = restarted.store_ctx.get_order('c1')
    second = restarted.store_ctx.get_order('c2')
    assert (second.extras or {})['journal_exposure_retired'] == pytest.approx(10.0)
    assert (first.extras or {})['journal_exposure_retired'] == pytest.approx(2.0)


def __test_helper_venue(volume_cents: int) -> _oa.ProtoOAReconcileRes:
    """The venue's snapshot: the long NETTING position 54302872, or nothing."""
    res = _oa.ProtoOAReconcileRes()
    if volume_cents:
        res.position.append(_model.ProtoOAPosition(
            positionId=54302872, price=1.1,
            positionStatus=_model.ProtoOAPositionStatus.POSITION_STATUS_OPEN,
            tradeData=_model.ProtoOATradeData(symbolId=1, volume=volume_cents,
                                              tradeSide=_model.ProtoOATradeSide.BUY)))
    return res


def __test_helper_bracket_close(*, deal_id, closed_cents, remaining_cents):
    """The position's own SL / TP closing ``closed_cents`` of the long position."""
    order = _make_order(order_id=70215164, volume=closed_cents, executed=closed_cents,
                        position_id=54302872, closing=True,
                        side=_model.ProtoOATradeSide.SELL,
                        order_type=_model.ProtoOAOrderType.STOP_LOSS_TAKE_PROFIT,
                        status=_model.ProtoOAOrderStatus.ORDER_STATUS_FILLED)
    deal = _model.ProtoOADeal(dealId=deal_id, filledVolume=closed_cents, executionPrice=1.2,
                              commission=40, moneyDigits=2)
    event = _exec_event(_model.ProtoOAExecutionType.ORDER_FILLED, order=order, deal=deal)
    event.position.CopyFrom(_model.ProtoOAPosition(
        positionId=54302872,
        positionStatus=(_model.ProtoOAPositionStatus.POSITION_STATUS_OPEN if remaining_cents
                        else _model.ProtoOAPositionStatus.POSITION_STATUS_CLOSED),
        tradeData=_model.ProtoOATradeData(symbolId=1, volume=remaining_cents,
                                          tradeSide=_model.ProtoOATradeSide.BUY)))
    return event


def __test_helper_engine(broker) -> OrderSyncEngine:
    """A sync engine of ``broker``'s run on its journal, as a process builds it."""
    return OrderSyncEngine(broker=broker, position=BrokerPosition(), symbol='EURUSD',
                           run_tag=broker.store_ctx.run_tag, mintick=0.00001,
                           store_ctx=broker.store_ctx)


def __test_helper_book(engine: OrderSyncEngine, events) -> None:
    """Hand ``events`` to the engine and book them, as the next bar does."""
    for event in events:
        engine.on_order_event(event)
    engine.apply_async_events()


def __test_helper_stream_start(broker) -> list:
    """Start ``broker``'s event stream with nothing queued; the events it delivers first."""
    async def run():
        broker._exec_events = asyncio.Queue()
        stream = broker.watch_orders()
        events = []
        try:
            while True:
                events.append(await asyncio.wait_for(stream.__anext__(), timeout=0.05))
        except asyncio.TimeoutError:
            return events
        finally:
            await stream.aclose()
    return asyncio.run(run())


def __test_helper_delivery_records(broker) -> dict:
    return broker.store_ctx.keyed_events_for_run_id(_FILL_DELIVERY_EVENT)


#: What the first process got done before it died in the push crash-window
#: tests: ``kind`` -> (venue volume left in cents, the fill id the engine never
#: took, the position the restart must hold).
__test_helper_PUSH_CRASHES = {
    'entry': (1000, '81', 10.0),
    'partial_close': (600, '83', 6.0),
    'full_close': (0, '83', 0.0),
}


@pytest.mark.parametrize('kind', list(__test_helper_PUSH_CRASHES))
def __test_push_fill_journaled_before_the_engine_took_it_is_received_once_after_a_restart__(
        tmp_path, monkeypatch, kind):
    """The process journaled a push fill (the entry's raised cursor, the close
    judged and debited or its rows retired) and died before its engine booked
    the event. The restart adopts the position from the venue and the journal,
    which already hold the fill; the next process delivers the fill again
    marked as journaled before the restart, and the engine records its
    receipt: an entry fill books nothing more, a close closes the restored
    trade once, at the close's own price and fee, without moving the position
    the restart adopted. The delivery record goes once the receipt shows, and
    neither a further reconcile nor another stream books it again."""
    monkeypatch.setattr(lib, '_script', SimpleNamespace(initial_capital=1_000_000.0))
    venue_cents, fill_id, expected = __test_helper_PUSH_CRASHES[kind]
    broker = _FakeBroker(reconcile=__test_helper_venue(0))
    _open_store(tmp_path, broker)
    _seed_unfilled_entry(broker, coid='c1', pine_id='L', order_id='70211174')
    engine = __test_helper_engine(broker)
    engine.reconcile()
    pushed = _deliver(broker, [_entry_fill_event(order_id=70211174, deal_id=81)])
    if kind != 'entry':
        broker._reconcile_res = __test_helper_venue(1000)
        __test_helper_book(engine, pushed)
        assert engine._position.size == pytest.approx(10.0)
        pushed = _deliver(broker, [__test_helper_bracket_close(
            deal_id=83, closed_cents=1000 - venue_cents, remaining_cents=venue_cents)])
    assert [event.fill_id for event in pushed] == [fill_id]
    assert set(__test_helper_delivery_records(broker)) == {'fill:81', f'fill:{fill_id}'}
    # The process dies here: its engine never books the pushed fill.
    process = _FakeBroker(reconcile=__test_helper_venue(venue_cents))
    process.store_ctx = broker.store_ctx
    restarted = __test_helper_engine(process)
    restarted.reconcile()
    assert restarted._position.size == pytest.approx(expected)
    closed_before = len(restarted._position.closed_trades)

    redelivered = __test_helper_stream_start(process)
    __test_helper_book(restarted, redelivered)

    assert [(event.fill_id, event.journaled_before_restart) for event in redelivered] == [
        (fill_id, True)]
    assert restarted._position.size == pytest.approx(expected)
    closed = list(restarted._position.closed_trades)[closed_before:]
    if kind == 'entry':
        assert closed == []
    else:
        # The bracket close of deal 83: (1000 - venue_cents) cents at 1.2 with
        # its 40-cent commission (moneyDigits 2), against the 1.1 entry.
        closed_units = volume_to_units(1000 - venue_cents)
        assert [(trade.entry_id, trade.size, trade.entry_price, trade.exit_price,
                 trade.commission, trade.profit) for trade in closed] == [
            ('L', pytest.approx(closed_units), pytest.approx(1.1), pytest.approx(1.2),
             pytest.approx(0.4), pytest.approx(closed_units * (1.2 - 1.1) - 0.4))]
    assert process.store_ctx.fill_delivered(fill_id)
    assert process._settle_deliveries() == []
    assert __test_helper_delivery_records(process) == {}
    restarted.reconcile()
    __test_helper_book(restarted, __test_helper_stream_start(process))
    assert restarted._position.size == pytest.approx(expected)
    assert len(restarted._position.closed_trades) == closed_before + len(closed)
    later = _FakeBroker(reconcile=__test_helper_venue(venue_cents))
    later.store_ctx = broker.store_ctx
    assert __test_helper_stream_start(later) == []


def __test_push_fill_yielded_twice_in_one_process_is_booked_once__(tmp_path, monkeypatch):
    """A fill the engine is handed twice within one process (a stream that
    delivered it, then a reopened stream) is booked once; its record goes once
    the receipt shows."""
    monkeypatch.setattr(lib, '_script', SimpleNamespace(initial_capital=1_000_000.0))
    broker = _FakeBroker(reconcile=__test_helper_venue(0))
    _open_store(tmp_path, broker)
    _seed_unfilled_entry(broker, coid='c1', pine_id='L', order_id='70211174')
    engine = __test_helper_engine(broker)
    engine.reconcile()
    entry = _deliver(broker, [_entry_fill_event(order_id=70211174, deal_id=81)])
    broker._reconcile_res = __test_helper_venue(1000)
    __test_helper_book(engine, entry)
    close = _deliver(broker, [__test_helper_bracket_close(
        deal_id=83, closed_cents=400, remaining_cents=600)])
    broker._reconcile_res = __test_helper_venue(600)

    __test_helper_book(engine, close + close + entry)

    assert engine._position.size == pytest.approx(6.0)
    assert len(engine._position.closed_trades) == 1
    assert broker.store_ctx.fill_delivered('81') and broker.store_ctx.fill_delivered('83')
    assert set(__test_helper_delivery_records(broker)) == {'fill:81', 'fill:83'}
    assert broker._settle_deliveries() == []
    assert __test_helper_delivery_records(broker) == {}


def __test_push_close_interrupted_at_its_debit_leaves_nothing_durable__(tmp_path):
    """The process stops while the push close's debit is written: the close
    judged, the debit and the delivery record go together or not at all, so
    the deal is neither judged nor delivered for a later process and the
    process keeps no memory of judging it."""
    broker = _FakeBroker(reconcile=__test_helper_venue(1000))
    _open_store(tmp_path, broker)
    _seed_unfilled_entry(broker, coid='c1', pine_id='L', order_id='70211174')
    _deliver(broker, [_entry_fill_event(order_id=70211174, deal_id=81)])
    judged_before = list(broker.store_ctx.iter_events_by_kind_since('ctrader_close_judged', 0))

    def stop_at_debit(*_args, **_kwargs):
        raise RuntimeError('process stopped')

    broker._retire_partial_close_exposure = stop_at_debit
    with pytest.raises(RuntimeError, match='process stopped'):
        broker._translate_exec_event(__test_helper_bracket_close(
            deal_id=83, closed_cents=400, remaining_cents=600))

    assert list(broker.store_ctx.iter_events_by_kind_since(
        'ctrader_close_judged', 0)) == judged_before
    assert 83 not in broker._judged_close_deals
    assert set(__test_helper_delivery_records(broker)) == {'fill:81'}
    row = broker.store_ctx.get_order('c1')
    assert row is not None and 'journal_exposure_retired' not in (row.extras or {})


def __test_named_close_spills_the_rest_in_fill_order__(tmp_path):
    """What the named entry cannot absorb goes to the others in fill order."""
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    _seed_unfilled_entry(broker, coid='c1', pine_id='L1', order_id='70211174')
    _seed_unfilled_entry(broker, coid='c2', pine_id='L2', order_id='70211175')
    _seed_unfilled_entry(broker, coid='c3', pine_id='L3', order_id='70211176')
    _deliver(broker, [
        _entry_fill_event(order_id=70211176, deal_id=81),
        _entry_fill_event(order_id=70211175, deal_id=82),
        _entry_fill_event(order_id=70211174, deal_id=83),
    ])

    broker._retire_partial_close_exposure(54302872, 15.0, entry_id='L1')

    retired = {coid: (broker.store_ctx.get_order(coid).extras or {}).get(
        'journal_exposure_retired', 0.0) for coid in ('c1', 'c2', 'c3')}
    assert retired == pytest.approx({'c1': 10.0, 'c2': 0.0, 'c3': 5.0})


def __test_entry_refilled_after_its_exposure_was_spent_goes_last__(tmp_path):
    """A slice of an entry whose exposure a close spent opens a new binding.

    The core spends L2's binding when a close takes all of it, and binds the
    next slice of the same order anew, behind L1. The journal moves L2 behind
    L1 as well.
    """
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    _seed_unfilled_entry(broker, coid='c1', pine_id='L1', order_id='70211174')
    _seed_unfilled_entry(broker, coid='c2', pine_id='L2', order_id='70211175')
    partial = _entry_fill_event(order_id=70211175, deal_id=81, cents=1000)
    partial.executionType = _model.ProtoOAExecutionType.ORDER_PARTIAL_FILL
    partial.order.tradeData.volume = 2000
    broker.store_ctx.upsert_order('c2', qty=20.0)
    rest = _entry_fill_event(order_id=70211175, deal_id=84, cents=2000)
    rest.deal.filledVolume = 1000
    _deliver(broker, [partial, _entry_fill_event(order_id=70211174, deal_id=82)])
    broker._retire_partial_close_exposure(54302872, 10.0)
    assert (broker.store_ctx.get_order('c2').extras or {})[
        'journal_exposure_retired'] == pytest.approx(10.0)
    _deliver(broker, [rest])

    broker._retire_partial_close_exposure(54302872, 4.0)

    first = broker.store_ctx.get_order('c1')
    second = broker.store_ctx.get_order('c2')
    assert (first.extras or {})['journal_exposure_retired'] == pytest.approx(4.0)
    assert (second.extras or {})['journal_exposure_retired'] == pytest.approx(10.0)


def __test_full_close_still_retires_the_rows_wholesale__(tmp_path):
    """A flat close keeps taking the ``_mark_position_closed`` branch."""
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    _seed_owned_entry(broker)

    out = broker._translate_exec_event(
        _venue_bracket_close_event(position_id=54302872))

    assert out is not None
    row = broker.store_ctx.get_order('c1')
    assert row.closed_ts_ms is not None, "a flat close must retire the row"
    assert 'journal_exposure_retired' not in (row.extras or {})


def __test_watch_orders_survives_translation_failure__():
    """One poisonous PUSH message must not terminate the order-event stream.

    A translation error strands the live strategy on an open position if it
    tears ``watch_orders`` down; the stream must log, drop the message and
    keep serving later events (the reconcile pass gap-fills the dropped one).
    """
    broker = _FakeBroker()
    poison = _exec_event(_model.ProtoOAExecutionType.ORDER_ACCEPTED)
    good = _exec_event(_model.ProtoOAExecutionType.ORDER_ACCEPTED)

    orig = broker._translate_exec_event

    def flaky(message):
        if message is poison:
            raise RuntimeError("translation boom")
        return orig(message)

    broker._translate_exec_event = flaky

    async def run():
        broker._exec_events = asyncio.Queue()
        broker._exec_events.put_nowait(poison)
        broker._exec_events.put_nowait(good)
        agen = broker.watch_orders()
        try:
            return await asyncio.wait_for(agen.__anext__(), timeout=5.0)
        finally:
            await agen.aclose()

    event = asyncio.run(run())
    # The poison message was skipped; the following event still surfaced.
    assert event is not None
    assert event.event_type == 'created'


# === state mapping ========================================================

def __test_get_open_orders_maps_working_order__():
    res = _oa.ProtoOAReconcileRes()
    res.order.append(_make_order(order_id=42, order_type=_model.ProtoOAOrderType.LIMIT,
                                 limit=1.2345, volume=2000))
    broker = _FakeBroker(reconcile=res)
    orders = asyncio.run(broker.get_open_orders())
    assert len(orders) == 1
    o = orders[0]
    assert o.id == "42" and o.symbol == "EURUSD"
    assert o.order_type is OrderType.LIMIT and o.price == 1.2345
    assert o.qty == 20.0


def __test_get_position_returns_single_netting_row__():
    res = _oa.ProtoOAReconcileRes()
    res.position.append(_model.ProtoOAPosition(
        positionId=9, price=1.2,
        positionStatus=_model.ProtoOAPositionStatus.POSITION_STATUS_OPEN,
        tradeData=_model.ProtoOATradeData(symbolId=1, volume=3000,
                                          tradeSide=_model.ProtoOATradeSide.SELL),
    ))
    broker = _FakeBroker(reconcile=res)
    pos = asyncio.run(broker.get_position("EURUSD"))
    assert pos is not None
    assert pos.side == "short" and pos.size == 30.0 and pos.entry_price == 1.2


def __test_get_position_flat_returns_none__():
    broker = _FakeBroker(reconcile=_oa.ProtoOAReconcileRes())
    assert asyncio.run(broker.get_position("EURUSD")) is None


# === HEDGED one-way emulation =============================================

def _position(*, position_id, volume, side=_model.ProtoOATradeSide.BUY,
              price=1.20, open_ts=1000):
    return _model.ProtoOAPosition(
        positionId=position_id, price=price,
        positionStatus=_model.ProtoOAPositionStatus.POSITION_STATUS_OPEN,
        tradeData=_model.ProtoOATradeData(
            symbolId=1, volume=volume, tradeSide=side, openTimestamp=open_ts,
        ),
    )


def _hedged_broker(*positions):
    res = _oa.ProtoOAReconcileRes()
    for pos in positions:
        res.position.append(pos)
    broker = _FakeBroker(reconcile=res)
    broker._hedging_enabled = True
    return broker


def __test_hedging_get_position_aggregates_legs__():
    broker = _hedged_broker(
        _position(position_id=1, volume=1000, price=1.10, open_ts=1000),
        _position(position_id=2, volume=3000, price=1.20, open_ts=2000),
    )
    pos = asyncio.run(broker.get_position("EURUSD"))
    assert pos is not None
    assert pos.side == "long" and pos.size == 40.0
    # Volume-weighted: (10*1.10 + 30*1.20) / 40 = 1.175.
    assert pos.entry_price == 1.175


def __test_fetch_raw_positions_returns_legs_oldest_first__():
    # Raw legs (no aggregation), oldest open_time first — the surface the core
    # one-way emulator nets / FIFO-selects over.
    broker = _hedged_broker(
        _position(position_id=2, volume=1000, open_ts=2000),  # newer
        _position(position_id=1, volume=3000, open_ts=1000),  # older
    )
    legs = asyncio.run(broker.fetch_raw_positions("EURUSD"))
    assert [leg.leg_id for leg in legs] == ["1", "2"]
    assert legs[0].qty == 30.0 and legs[1].qty == 10.0
    assert all(leg.side == "buy" for leg in legs)


def _own_entry_row(broker, *, coid, position_id, qty=10.0):
    """Seed a live entry row owning ``position_id`` (as a fill would)."""
    create_entry_order_row(
        broker.store_ctx, coid=coid, symbol='EURUSD', side='buy', qty=qty,
        intent_key=coid, pine_entry_id=coid,
        kind=ENTRY_KIND_POSITION, order_type='market',
    )
    broker.store_ctx.upsert_order(
        coid, state='confirmed', filled_qty=qty,
        exchange_order_id=str(position_id),
        extras={'kind': 'position', 'order_type': 'market',
                'position_id': position_id},
    )


def __test_fetch_raw_positions_excludes_foreign_run_leg__(tmp_path):
    # On a shared account+symbol scope the reconcile snapshot carries every
    # run's leg. The one-way emulator's leg source must return ONLY the leg this
    # run's journal owns, or a close / reversal would plan over another run's leg.
    broker = _hedged_broker(
        _position(position_id=1, volume=1000, open_ts=1000),  # this run's
        _position(position_id=2, volume=1000, open_ts=2000),  # another run's
    )
    _open_store(tmp_path, broker)
    _own_entry_row(broker, coid='c1', position_id=1)
    legs = asyncio.run(broker.fetch_raw_positions("EURUSD"))
    assert [leg.leg_id for leg in legs] == ["1"]


def _entry_row(broker, *, coid, pine_id, position_id=None, exchange_order_id=None,
               qty=10.0, **extras):
    """Seed a live, filled entry row of ``pine_id`` linked as a fill would link it."""
    create_entry_order_row(
        broker.store_ctx, coid=coid, symbol='EURUSD', side='buy', qty=qty,
        intent_key=coid, pine_entry_id=pine_id,
        kind=ENTRY_KIND_POSITION, order_type='market',
    )
    row_extras = {'kind': 'position', 'order_type': 'market', **extras}
    if position_id is not None:
        row_extras['position_id'] = position_id
    broker.store_ctx.upsert_order(
        coid, state='confirmed', filled_qty=qty,
        exchange_order_id=exchange_order_id or (
            str(position_id) if position_id is not None else None),
        extras=row_extras,
    )


def __test_fetch_raw_positions_attributes_hedged_legs_to_their_entries__(tmp_path):
    # HEDGED: every entry order opens its own position, and the entry row
    # records the positionId its order opened. Each leg names its own entry,
    # also when the same Pine id was pyramided into several orders.
    broker = _hedged_broker(
        _position(position_id=1, volume=1000, open_ts=1000),
        _position(position_id=2, volume=1000, open_ts=2000),
        _position(position_id=3, volume=1000, open_ts=3000),
    )
    _open_store(tmp_path, broker)
    _entry_row(broker, coid='c1', pine_id='L1', position_id=1)
    _entry_row(broker, coid='c2', pine_id='L2', position_id=2)
    _entry_row(broker, coid='c3', pine_id='L2', position_id=3)
    legs = asyncio.run(broker.fetch_raw_positions("EURUSD"))
    assert [(leg.leg_id, leg.entry_id) for leg in legs] == [
        ("1", "L1"), ("2", "L2"), ("3", "L2")]


def __test_fetch_raw_positions_attribution_survives_a_partial_close__(tmp_path):
    # A partial close keeps the entry row live (its retired exposure is
    # counted on the row), so the reduced leg still names its entry.
    broker = _hedged_broker(_position(position_id=1, volume=400, open_ts=1000))
    _open_store(tmp_path, broker)
    _entry_row(broker, coid='c1', pine_id='L1', position_id=1,
               journal_exposure_retired=6.0)
    legs = asyncio.run(broker.fetch_raw_positions("EURUSD"))
    assert [(leg.leg_id, leg.qty, leg.entry_id) for leg in legs] == [("1", 4.0, "L1")]


def __test_fetch_raw_positions_leaves_uncertain_legs_unattributed__(tmp_path):
    broker = _hedged_broker(
        _position(position_id=1, volume=1000, open_ts=1000),
        _position(position_id=2, volume=1000, open_ts=2000),
        _position(position_id=3, volume=1000, open_ts=3000),
        _position(position_id=4, volume=1000, open_ts=4000),
        _position(position_id=5, volume=1000, open_ts=5000),
        _position(position_id=6, volume=1000, open_ts=6000),
    )
    _open_store(tmp_path, broker)
    # Two different entries linked to one position.
    _entry_row(broker, coid='c1a', pine_id='L1', position_id=1)
    _entry_row(broker, coid='c1b', pine_id='L3', position_id=1)
    # A startup-adopted own leg: the records of the order that opened it are gone.
    _entry_row(broker, coid='c2', pine_id='__adopted_startup__', position_id=2,
               recovered_own_leg=True)
    # A row of the entry next to the adopted leg's row on the same position.
    _entry_row(broker, coid='c3a', pine_id='L3', position_id=3)
    _entry_row(broker, coid='c3b', pine_id='__adopted_startup__', position_id=3,
               recovered_own_leg=True)
    # Linked only through the ``exchange_order_id`` fallback.
    _entry_row(broker, coid='c4', pine_id='L4', exchange_order_id='4')
    # An entry row naming no Pine id.
    _entry_row(broker, coid='c5', pine_id=None, position_id=5)
    # Owned only through a pending own close, with no entry row.
    broker._close_dispatch_pine_by_position[6] = 'X'
    legs = asyncio.run(broker.fetch_raw_positions("EURUSD"))
    assert [(leg.leg_id, leg.entry_id) for leg in legs] == [
        ("1", None), ("2", None), ("3", None), ("4", None), ("5", None), ("6", None)]


def __test_fetch_raw_positions_never_attributes_a_netting_position__(tmp_path):
    # A netting position merges every entry (and any foreign or adopted
    # exposure of the symbol), so it never names one entry.
    res = _oa.ProtoOAReconcileRes()
    res.position.append(_position(position_id=1, volume=1000))
    broker = _FakeBroker(reconcile=res)
    _open_store(tmp_path, broker)
    _entry_row(broker, coid='c1', pine_id='L1', position_id=1)
    legs = asyncio.run(broker.fetch_raw_positions("EURUSD"))
    assert [(leg.leg_id, leg.entry_id) for leg in legs] == [("1", None)]


def _exit_envelope(pine_id, from_entry, *, tp=None, sl=None):
    intent = ExitIntent(pine_id=pine_id, from_entry=from_entry, symbol="EURUSD",
                        side="sell", qty=10.0, tp_price=tp, sl_price=sl)
    return _envelope(intent)


def _last_amend_by_position(broker) -> dict[int, tuple[float | None, float | None]]:
    """The (take-profit, stop-loss) each position's latest amend left on it."""
    levels: dict[int, tuple[float | None, float | None]] = {}
    for req in broker.sent:
        if isinstance(req, _oa.ProtoOAAmendPositionSLTPReq):
            levels[req.positionId] = (
                req.takeProfit if req.HasField('takeProfit') else None,
                req.stopLoss if req.HasField('stopLoss') else None,
            )
    return levels


def __test_pyramided_entries_keep_their_own_exit_levels_per_leg__(tmp_path):
    # Three pyramided entries, each on its own HEDGED leg with its own exit.
    # The core emulator targets every exit at its entry's leg through the
    # attribution, so each leg carries only its own exit's levels.
    broker = _hedged_broker(
        _position(position_id=1, volume=1000, open_ts=1000),
        _position(position_id=2, volume=1000, open_ts=2000),
        _position(position_id=3, volume=1000, open_ts=3000),
    )
    _open_store(tmp_path, broker)
    for index in (1, 2, 3):
        _entry_row(broker, coid=f'c{index}', pine_id=f'L{index}', position_id=index)
    emulator = OneWayEmulator(broker.store_ctx, mintick=0.00001)
    for index in (1, 2, 3):
        result = asyncio.run(emulator.run_exit_bracket(
            _exit_envelope(f'X{index}', f'L{index}', tp=1.30 + index / 100,
                           sl=1.10 + index / 100), broker))
        assert result.legs == (str(index),)
    assert _last_amend_by_position(broker) == {
        1: (1.31, 1.11), 2: (1.32, 1.12), 3: (1.33, 1.13)}

    # Retiring the second entry's exit clears only its own leg.
    broker.sent.clear()
    cleared = asyncio.run(emulator.run_exit_bracket_clear(
        _envelope(CancelIntent(pine_id='X2', symbol='EURUSD', from_entry='L2')), broker))
    assert cleared.legs == ("2",)
    assert _last_amend_by_position(broker) == {2: (None, None)}


def __test_retiring_a_co_owning_exit_reasserts_the_remaining_levels__(tmp_path):
    # Each leg carries its entry's exit plus a stop of an exit without a
    # ``from_entry`` that covers every leg. Retiring that exit re-amends every
    # leg to its remaining owner's levels under the cancel's coid: a clear that
    # carries levels is a full-replacement amend, not a clear of the leg.
    broker = _hedged_broker(
        _position(position_id=1, volume=1000, open_ts=1000),
        _position(position_id=2, volume=1000, open_ts=2000),
    )
    _open_store(tmp_path, broker)
    for index in (1, 2):
        _entry_row(broker, coid=f'c{index}', pine_id=f'L{index}', position_id=index)
    emulator = OneWayEmulator(broker.store_ctx, mintick=0.00001)
    for index in (1, 2):
        asyncio.run(emulator.run_exit_bracket(
            _exit_envelope(f'X{index}', f'L{index}', tp=1.30 + index / 100), broker))
    asyncio.run(emulator.run_exit_bracket(_exit_envelope('S', '', sl=1.15), broker))
    assert _last_amend_by_position(broker) == {1: (1.31, 1.15), 2: (1.32, 1.15)}

    broker.sent.clear()
    cancel = _envelope(CancelIntent(pine_id='S', symbol='EURUSD'))
    cleared = asyncio.run(emulator.run_exit_bracket_clear(cancel, broker))
    assert sorted(cleared.legs) == ["1", "2"]
    assert _last_amend_by_position(broker) == {1: (1.31, None), 2: (1.32, None)}
    assert len(broker.sent) == 2
    assert broker.coid_at_dispatch == cancel.client_order_id(KIND_CANCEL)


def __test_get_position_excludes_foreign_run_leg_netting__(tmp_path):
    # Netting single-position read: a fresh run whose journal owns nothing must
    # NOT adopt a concurrent run's open position on the same account+symbol.
    res = _oa.ProtoOAReconcileRes()
    res.position.append(_position(position_id=2, volume=1000))
    broker = _FakeBroker(reconcile=res)
    _open_store(tmp_path, broker)
    # This run's journal is empty (owns no positionId) -> flat, not adoption.
    assert asyncio.run(broker.get_position("EURUSD")) is None
    # Once it owns position 2, the same read returns it (genuine restart).
    _own_entry_row(broker, coid='c1', position_id=2, qty=10.0)
    pos = asyncio.run(broker.get_position("EURUSD"))
    assert pos is not None and pos.size == 10.0


def __test_get_open_orders_excludes_foreign_run_working_order__(tmp_path):
    # A concurrent run's resting working order on the shared scope must not be
    # returned as one the engine should verify / track.
    res = _oa.ProtoOAReconcileRes()
    res.order.append(_make_order(order_id=42, order_type=_model.ProtoOAOrderType.LIMIT,
                                 limit=1.2345, volume=2000))
    res.order.append(_make_order(order_id=99, order_type=_model.ProtoOAOrderType.LIMIT,
                                 limit=1.2000, volume=1000))
    broker = _FakeBroker(reconcile=res)
    _open_store(tmp_path, broker)
    # This run journaled only order 42 (order_id ref).
    create_entry_order_row(
        broker.store_ctx, coid='c1', symbol='EURUSD', side='buy', qty=20.0,
        intent_key='c1', pine_entry_id='c1',
        kind=ENTRY_KIND_WORKING, order_type='limit',
    )
    broker.store_ctx.add_ref('c1', 'order_id', '42')
    orders = asyncio.run(broker.get_open_orders("EURUSD"))
    assert [o.id for o in orders] == ["42"]


# === PositionPort transport primitives (one-way emulation) ================
#
# The FIFO / reversal / bracket-replication LOGIC lives in core
# (``OneWayEmulator``, test_039); these verify only the plugin's per-entity
# cTrader wire shapes — the primitive bodies the core emulator drives through
# the ``PositionPort`` once a HEDGED account opts in.


def __test_close_leg_builds_close_request__():
    broker = _FakeBroker()
    asyncio.run(broker.close_leg("EURUSD", "7", 2000, "coid-c"))
    closes = [r for r in broker.sent if isinstance(r, _oa.ProtoOAClosePositionReq)]
    assert len(closes) == 1
    assert closes[0].positionId == 7 and closes[0].volume == 2000


def __test_close_leg_racing_the_native_failsafe_fill_is_a_plugin_skip__():
    # The one-way fan path of the cycle-116 race (measured live, ctrader cycle
    # 121): the fail-safe fill is still executing on the leg the engine-trigger
    # partial close targets, so the venue answers POSITION_LOCKED. The leg
    # must surface as a plugin skip the core emulator can route, never as a
    # raw reject.
    broker = _FakeBroker()
    broker._raise_on_dispatch = _position_locked_reject()
    with pytest.raises(OrderSkippedByPlugin) as info:
        asyncio.run(broker.close_leg("EURUSD", "7", 2000, "coid-c"))
    assert info.value.reason == 'position_locked'
    assert info.value.intent_key == "coid-c"
    assert info.value.context == {'symbol': "EURUSD", 'leg_id': "7"}
    assert isinstance(info.value.__cause__, ExchangeOrderRejectedError)


def __test_close_leg_on_a_vanished_position_is_a_nothing_to_close_skip__():
    broker = _FakeBroker()
    broker._raise_on_dispatch = _position_not_found_reject()
    with pytest.raises(OrderSkippedByPlugin) as info:
        asyncio.run(broker.close_leg("EURUSD", "7", 2000, "coid-c"))
    assert info.value.reason == 'nothing_to_close'


def __test_close_leg_other_rejects_propagate__():
    broker = _FakeBroker()
    reject = ExchangeOrderRejectedError("cTrader rejected the order (TRADING_DISABLED)")
    reject.__cause__ = CTraderProtocolError('TRADING_DISABLED', '')
    broker._raise_on_dispatch = reject
    with pytest.raises(ExchangeOrderRejectedError):
        asyncio.run(broker.close_leg("EURUSD", "7", 2000, "coid-c"))


def _close_leg_store(tmp_path, name="close-leg.sqlite"):
    """A journal for the leg-close probe, and a function opening a process instance of it."""
    store = BrokerStore(tmp_path / name, plugin_name="ctrader")
    identity = RunIdentity(strategy_id="s", symbol="EURUSD", timeframe="60", account_id="999")
    return store, lambda: store.open_run(identity, script_source="// t")


def _close_leg_history(monkeypatch, broker, history):
    """Answer ``broker``'s deal-history reads with ``history()``; returns the asks."""
    asked: list[tuple[int, int, int | None]] = []

    async def find_fill_deal(order_id, from_ms, *, close_position_id=None, deadline=None):
        asked.append((order_id, from_ms, close_position_id))
        return history()

    monkeypatch.setattr(broker, '_find_fill_deal', find_fill_deal)
    return asked


def __test_close_leg_executed_sums_the_positions_closing_deals__(monkeypatch, tmp_path):
    """A lost-answer leg close's executed volume is what the position's closing deals took.

    A ``ProtoOAClosePositionReq`` carries no client id, so once the close's
    answer is lost every closing deal on the position since the close counts
    (an over-count only leaves the leg less reduced), deals before the window
    do not, and no answer is given while a closing order is still working,
    the history is incomplete, or the deals do not cover what the close could
    have closed (cTrader's deal-history publication lag is not measured: a
    closing deal can still be missing).
    """
    since_ms = 1_700_000_000_000

    def deal(deal_id: int, executed_ms: int, closed: int) -> _PositionDeal:
        return _PositionDeal(deal_id=deal_id, order_id=deal_id + 1, executed_ms=executed_ms,
                             filled=closed, closed=closed, side='sell', price=1.1, fee=0.0)

    current = _DealBridgeResult(
        None, 0, None, True,
        position_deals=(deal(1, since_ms - 120_000, 500), deal(2, since_ms + 50, 1000),
                        deal(3, since_ms + 900, 300)),
    )
    broker = _FakeBroker(reconcile=_oa.ProtoOAReconcileRes(ctidTraderAccountId=999))
    store, open_instance = _close_leg_store(tmp_path)
    broker.store_ctx = open_instance()
    broker._settle_own_close(
        broker._open_own_close(7, 10.0, coid="coid-c", volume_cents=1000), None)
    asked = _close_leg_history(monkeypatch, broker, lambda: current)

    def executed() -> int | None:
        return asyncio.run(broker.close_leg_executed("EURUSD", "7", ["coid-c"], since_ms))

    assert executed() == 1300
    assert asked[0][0] == -7 and asked[0][2] == 7 and asked[0][1] < since_ms
    current = _DealBridgeResult(None, 0, None, False)
    assert executed() is None
    broker._reconcile_res = _oa.ProtoOAReconcileRes(
        ctidTraderAccountId=999, order=[_make_order(position_id=7, closing=True)])
    assert executed() is None
    store.close()


def __test_close_leg_executed_waits_while_the_history_shows_no_closing_deal__(
        monkeypatch, tmp_path):
    """A conclusive history read without the close's deal is not proof it never executed.

    The close's answer was lost, so only the deal history can show what it
    did, and how late cTrader publishes a closing deal there is not measured.
    Answering 0 from a read that does not show the deal yet would let the
    replay close the leg a second time.
    """
    since_ms = 1_700_000_000_000
    current = _DealBridgeResult(None, 0, None, True)
    broker = _FakeBroker(reconcile=_oa.ProtoOAReconcileRes(ctidTraderAccountId=999))
    store, open_instance = _close_leg_store(tmp_path)
    broker.store_ctx = open_instance()
    broker._settle_own_close(
        broker._open_own_close(7, 10.0, coid="coid-c", volume_cents=1000), None)
    _close_leg_history(monkeypatch, broker, lambda: current)

    def executed() -> int | None:
        return asyncio.run(broker.close_leg_executed("EURUSD", "7", ["coid-c"], since_ms))

    assert executed() is None
    current = _DealBridgeResult(None, 0, None, True, position_deals=(_PositionDeal(
        deal_id=5, order_id=6, executed_ms=since_ms + 10, filled=400, closed=400,
        side='sell', price=1.1, fee=0.0),))
    assert executed() is None
    current = _DealBridgeResult(None, 0, None, True, position_deals=(_PositionDeal(
        deal_id=5, order_id=6, executed_ms=since_ms + 10, filled=1000, closed=1000,
        side='sell', price=1.1, fee=0.0),))
    assert executed() == 1000
    store.close()


def __test_close_leg_executed_is_zero_for_a_send_that_never_reached_the_wire__(
        monkeypatch, tmp_path):
    """A close row persisted before a crash that came before the send is decidable.

    The own-close record is journalled before the request is written, so a
    coid without one never reached the venue: it executed nothing, and the
    replay may send the close, without waiting on any venue read.
    """
    broker = _FakeBroker(reconcile=_oa.ProtoOAReconcileRes(ctidTraderAccountId=999))
    store, open_instance = _close_leg_store(tmp_path)
    broker.store_ctx = open_instance()
    asked = _close_leg_history(monkeypatch, broker, lambda: _DealBridgeResult(None, 0, None, False))
    assert asyncio.run(broker.close_leg_executed(
        "EURUSD", "7", ["coid-c"], 1_700_000_000_000)) == 0
    assert asked == []
    store.close()


def __test_close_leg_executed_reads_a_send_an_earlier_process_made__(monkeypatch, tmp_path):
    """A send journalled by an earlier process instance of the run counts.

    The earlier process lost the close's answer; the restarted one must not
    take its coid for one that never reached the wire.
    """
    store, open_instance = _close_leg_store(tmp_path)
    first = _FakeBroker(reconcile=_oa.ProtoOAReconcileRes(ctidTraderAccountId=999))
    first.store_ctx = open_instance()
    first._settle_own_close(
        first._open_own_close(7, 10.0, coid="coid-c", volume_cents=1000), None)
    first_instance = first.store_ctx.run_instance_id
    first.store_ctx.close()
    restarted = _FakeBroker(reconcile=_oa.ProtoOAReconcileRes(ctidTraderAccountId=999))
    restarted.store_ctx = open_instance()
    assert restarted.store_ctx.run_instance_id != first_instance
    _close_leg_history(monkeypatch, restarted, lambda: _DealBridgeResult(None, 0, None, True))
    assert asyncio.run(restarted.close_leg_executed(
        "EURUSD", "7", ["coid-c"], 1_700_000_000_000)) is None
    store.close()


def __test_close_leg_executed_settles_an_answered_send_by_its_order__(monkeypatch, tmp_path):
    """A send whose answer named its close order is settled by that order's status.

    A refused send executed nothing; an ended order executed its
    ``executedVolume`` whatever the deal history shows yet; one still accepted,
    or a lookup that fails, leaves the answer open.
    """
    broker = _FakeBroker(reconcile=_oa.ProtoOAReconcileRes(ctidTraderAccountId=999))
    store, open_instance = _close_leg_store(tmp_path)
    broker.store_ctx = open_instance()
    broker._settle_own_close(
        broker._open_own_close(7, 10.0, coid="coid-c", volume_cents=1000), 4242)
    broker._drop_own_close(broker._open_own_close(7, 10.0, coid="coid-c#1", volume_cents=1000))
    asked = _close_leg_history(monkeypatch, broker, lambda: _DealBridgeResult(None, 0, None, True))
    status = {'value': _model.ProtoOAOrderStatus.ORDER_STATUS_FILLED, 'executed': 600}
    lookups: list[int] = []

    async def account_request(req):
        assert isinstance(req, _oa.ProtoOAOrderDetailsReq)
        lookups.append(req.orderId)
        if status['value'] is None:
            raise CTraderProtocolError('ORDER_NOT_FOUND', '')
        return _oa.ProtoOAOrderDetailsRes(
            ctidTraderAccountId=999,
            order=_make_order(order_id=req.orderId, status=status['value'],
                              executed=status['executed'], position_id=7, closing=True))

    monkeypatch.setattr(broker, '_account_request', account_request)

    def executed() -> int | None:
        return asyncio.run(broker.close_leg_executed(
            "EURUSD", "7", ["coid-c", "coid-c#1"], 1_700_000_000_000))

    assert executed() == 600
    assert lookups == [4242] and asked == []
    status['value'] = _model.ProtoOAOrderStatus.ORDER_STATUS_CANCELLED
    status['executed'] = 0
    assert executed() == 0
    status['value'] = _model.ProtoOAOrderStatus.ORDER_STATUS_ACCEPTED
    assert executed() is None
    status['value'] = None
    assert executed() is None
    store.close()


def __test_close_leg_resend_keeps_the_close_s_pine_identity__(tmp_path):
    """A replay re-send of a leg close is labelled with the close's own Pine id."""
    broker = _FakeBroker()
    store = BrokerStore(tmp_path / "resend.sqlite", plugin_name="ctrader")
    broker.store_ctx = store.open_run(RunIdentity(
        strategy_id="s", symbol="EURUSD", timeframe="60", account_id="999"), script_source="// t")
    create_close_leg_row(
        broker.store_ctx, coid="pc:7", symbol="EURUSD", side="sell", qty=2.0,
        intent_key="Long", pine_entry_id="Long", parent_close_coid="pc", leg_id="7",
        leg_volume=2000, leg_pre_volume=5000,
    )
    asyncio.run(broker.close_leg("EURUSD", "7", 1000, close_leg_attempt_client_order_id("pc:7", 1)))
    assert broker._close_dispatch_pine_by_position[7] == "Long"
    store.close()


def __test_place_leg_builds_new_order_request__():
    broker = _FakeBroker()
    intent = EntryIntent(pine_id="L", symbol="EURUSD", side="buy", qty=10.0,
                         order_type=OrderType.MARKET)
    orders = asyncio.run(broker.place_leg(_envelope(intent), 10.0))
    opens = [r for r in broker.sent if isinstance(r, _oa.ProtoOANewOrderReq)]
    assert len(opens) == 1
    assert opens[0].tradeSide == _model.ProtoOATradeSide.BUY
    assert opens[0].volume == 1000
    assert len(orders) == 1


def __test_amend_bracket_builds_sltp_request__():
    broker = _FakeBroker()
    asyncio.run(broker.amend_bracket(
        "EURUSD", "3", side="sell", tp_price=1.30, sl_price=1.10,
        trail_offset=None, qty=1.0, coid="coid-b",
    ))
    amends = [r for r in broker.sent if isinstance(r, _oa.ProtoOAAmendPositionSLTPReq)]
    assert len(amends) == 1
    assert amends[0].positionId == 3
    assert amends[0].stopLoss == 1.1 and amends[0].takeProfit == 1.3


def __test_amend_bracket_all_none_clears_protection__():
    # cTrader retains an omitted trailing flag but rejects explicit False
    # without a Stop Loss. Disable with the authenticated anchor, then clear.
    position = _model.ProtoOAPosition(
        positionId=3,
        positionStatus=_model.ProtoOAPositionStatus.POSITION_STATUS_OPEN,
        stopLoss=1.1,
        trailingStopLoss=True,
        tradeData=_model.ProtoOATradeData(
            symbolId=1,
            volume=1000,
            tradeSide=_model.ProtoOATradeSide.BUY,
        ),
    )
    broker = _FakeBroker(reconcile=_oa.ProtoOAReconcileRes(position=[position]))
    asyncio.run(broker.amend_bracket(
        "EURUSD", "3", side="sell", tp_price=None, sl_price=None,
        trail_offset=None, qty=1.0, coid="coid-clear",
    ))
    amends = [r for r in broker.sent if isinstance(r, _oa.ProtoOAAmendPositionSLTPReq)]
    assert len(amends) == 2
    assert amends[0].stopLoss == 1.1
    assert amends[0].HasField("trailingStopLoss")
    assert amends[0].trailingStopLoss is False
    set_fields = {f.name for f, _ in amends[1].ListFields()}
    assert set_fields.isdisjoint({"stopLoss", "takeProfit", "trailingStopLoss"})


def __test_bracket_matches_reads_the_protection_the_position_holds__():
    """The fate of an amend without an answer is read from the position itself."""
    def matches(*, held: dict, status=_model.ProtoOAPositionStatus.POSITION_STATUS_OPEN,
                **levels) -> bool | None:
        position = _model.ProtoOAPosition(
            positionId=3, positionStatus=status,
            tradeData=_model.ProtoOATradeData(
                symbolId=1, volume=1000, tradeSide=_model.ProtoOATradeSide.BUY),
            **held,
        )
        broker = _FakeBroker(reconcile=_oa.ProtoOAReconcileRes(position=[position]))
        wanted = dict(tp_price=None, sl_price=None, trail_offset=None)
        wanted.update(levels)
        return asyncio.run(broker.bracket_matches(
            "EURUSD", "3", side="sell", qty=1.0, **wanted))

    fixed = dict(stopLoss=1.1, takeProfit=1.3)
    assert matches(held=fixed, tp_price=1.30, sl_price=1.10)
    assert not matches(held=fixed, tp_price=1.30, sl_price=1.12)
    assert not matches(held=fixed, sl_price=1.10)  # the position holds a take-profit too
    assert not matches(held=fixed)  # a clear did not take effect
    assert matches(held={}) and not matches(held={}, sl_price=1.10)
    # A trailing stop has moved since it was written, and the position does not
    # report its distance: an earlier trailing stop looks the same, so the read
    # cannot tell (None), never a guessed match.
    trailing = dict(stopLoss=1.17, trailingStopLoss=True)
    assert matches(held=trailing, sl_price=1.10, trail_offset=0.05) is None
    assert matches(held=trailing, trail_offset=0.05) is None
    assert matches(held=dict(trailing, takeProfit=1.3), sl_price=1.10, trail_offset=0.05,
                   tp_price=1.30) is None
    # A level the position does report still decides.
    assert matches(held=dict(trailing, takeProfit=1.3), trail_offset=0.05) is False
    assert matches(held={}, trail_offset=0.05) is False
    assert not matches(held=trailing, sl_price=1.17)
    assert not matches(held=dict(stopLoss=1.1), sl_price=1.10, trail_offset=0.05)
    # A closed position holds nothing and matches no write.
    assert not matches(
        held={}, status=_model.ProtoOAPositionStatus.POSITION_STATUS_CLOSED)


def __test_amend_bracket_on_a_vanished_position_reports_nothing_written__():
    """An amend the venue answers ``POSITION_NOT_FOUND`` wrote nothing: it
    returns ``False``, so the core records no protection on the leg id."""
    broker = _FakeBroker()
    broker._raise_on_dispatch = _position_not_found_reject()
    written = asyncio.run(broker.amend_bracket(
        "EURUSD", "3", side="sell", tp_price=1.30, sl_price=1.10,
        trail_offset=None, qty=1.0, coid="coid-gone",
    ))
    assert written is False


def __test_amend_bracket_clear_of_a_vanished_position_reports_nothing_written__():
    """A clear of a position the snapshot no longer lists, or one the clear
    amend answers ``POSITION_NOT_FOUND``, wrote nothing: ``False``."""
    absent = _FakeBroker(reconcile=_oa.ProtoOAReconcileRes(position=[]))
    assert asyncio.run(absent.amend_bracket(
        "EURUSD", "3", side="sell", tp_price=None, sl_price=None,
        trail_offset=None, qty=1.0, coid="coid-clear-absent",
    )) is False
    position = _model.ProtoOAPosition(
        positionId=3,
        positionStatus=_model.ProtoOAPositionStatus.POSITION_STATUS_OPEN,
        stopLoss=1.1,
        tradeData=_model.ProtoOATradeData(
            symbolId=1,
            volume=1000,
            tradeSide=_model.ProtoOATradeSide.BUY,
        ),
    )
    racing = _FakeBroker(reconcile=_oa.ProtoOAReconcileRes(position=[position]))
    racing._raise_on_dispatch = _position_not_found_reject()
    assert asyncio.run(racing.amend_bracket(
        "EURUSD", "3", side="sell", tp_price=None, sl_price=None,
        trail_offset=None, qty=1.0, coid="coid-clear-racing",
    )) is False


def __test_amend_bracket_confirmed_write_reports_written__():
    """A landed amend or clear is a plain confirmation (``None``), never ``False``."""
    broker = _FakeBroker()
    assert asyncio.run(broker.amend_bracket(
        "EURUSD", "3", side="sell", tp_price=1.30, sl_price=1.10,
        trail_offset=None, qty=1.0, coid="coid-b",
    )) is None
    position = _model.ProtoOAPosition(
        positionId=3,
        positionStatus=_model.ProtoOAPositionStatus.POSITION_STATUS_OPEN,
        stopLoss=1.1,
        tradeData=_model.ProtoOATradeData(
            symbolId=1,
            volume=1000,
            tradeSide=_model.ProtoOATradeSide.BUY,
        ),
    )
    clearing = _FakeBroker(reconcile=_oa.ProtoOAReconcileRes(position=[position]))
    assert asyncio.run(clearing.amend_bracket(
        "EURUSD", "3", side="sell", tp_price=None, sl_price=None,
        trail_offset=None, qty=1.0, coid="coid-clear",
    )) is None


def __test_amend_bracket_trail_only_before_the_first_quote_is_written_once_quoted__():
    """Before the first quote a position already carrying trail-only
    protection is left untouched, but the snapshot does not prove the
    requested trailing distance: the amend reports ``False`` (nothing
    confirmed) without a write, every time it is asked. Once a quote is known
    the same amend writes the anchored trailing stop and confirms it."""
    position = _model.ProtoOAPosition(
        positionId=3,
        positionStatus=_model.ProtoOAPositionStatus.POSITION_STATUS_OPEN,
        stopLoss=1.1,
        trailingStopLoss=True,
        tradeData=_model.ProtoOATradeData(
            symbolId=1,
            volume=1000,
            tradeSide=_model.ProtoOATradeSide.BUY,
        ),
    )
    broker = _FakeBroker(reconcile=_oa.ProtoOAReconcileRes(position=[position]))
    broker._last_bid = None

    def amend():
        return asyncio.run(broker.amend_bracket(
            "EURUSD", "3", side="sell", tp_price=None, sl_price=None,
            trail_offset=0.002, qty=1.0, coid="coid-trail",
        ))

    assert amend() is False
    assert amend() is False
    assert broker.sent == []

    broker._last_bid = 1.2
    assert amend() is None
    assert len(broker.sent) == 1
    req = broker.sent[0]
    assert req.trailingStopLoss is True
    assert req.stopLoss == pytest.approx(1.198)


def _trailing_position(stop: float, *, side, tp: float | None = None):
    position = _model.ProtoOAPosition(
        positionId=3,
        positionStatus=_model.ProtoOAPositionStatus.POSITION_STATUS_OPEN,
        stopLoss=stop,
        trailingStopLoss=True,
        tradeData=_model.ProtoOATradeData(symbolId=1, volume=1000, tradeSide=side),
    )
    if tp is not None:
        position.takeProfit = tp
    return position


def __test_amend_bracket_never_loosens_a_ratcheted_trailing_stop__():
    """A trail-only re-assertion on a long whose trailing stop the venue has
    already ratcheted above ``bid - trail_offset`` writes nothing and confirms
    nothing (``False``): re-anchoring at the bid would give back protection.
    Once the bid makes the anchor reach the held stop, the write goes out."""
    position = _trailing_position(1.1990, side=_model.ProtoOATradeSide.BUY)
    broker = _FakeBroker(reconcile=_oa.ProtoOAReconcileRes(position=[position]))

    def amend():
        return asyncio.run(broker.amend_bracket(
            "EURUSD", "3", side="sell", tp_price=None, sl_price=None,
            trail_offset=0.002, qty=1.0, coid="coid-trail",
        ))

    broker._last_bid = 1.2000
    assert amend() is False
    assert broker.sent == []

    broker._last_bid = 1.2015
    assert amend() is None
    assert len(broker.sent) == 1
    assert broker.sent[0].stopLoss == pytest.approx(1.1995)
    assert broker.sent[0].trailingStopLoss is True


def __test_amend_bracket_never_loosens_a_ratcheted_short_trailing_stop__():
    """The short mirror: a buy-exit trailing stop already ratcheted below
    ``ask + trail_offset`` is kept without a write."""
    position = _trailing_position(1.2010, side=_model.ProtoOATradeSide.SELL)
    broker = _FakeBroker(reconcile=_oa.ProtoOAReconcileRes(position=[position]))
    broker._last_bid = 1.1998
    broker._ask_bar = (1.2000, 1.2000, 1.2000, 1.2000)

    assert asyncio.run(broker.amend_bracket(
        "EURUSD", "3", side="buy", tp_price=None, sl_price=None,
        trail_offset=0.002, qty=1.0, coid="coid-trail",
    )) is False
    assert broker.sent == []


def __test_amend_bracket_with_a_new_take_profit_keeps_a_ratcheted_trailing_stop__():
    """A changed take-profit is written, but over a trailing stop the venue
    has ratcheted past ``bid - trail_offset`` the write carries the held stop
    instead of the looser anchor. The requested trailing distance is not
    established by that write, so it confirms nothing (``False``)."""
    position = _trailing_position(1.1990, side=_model.ProtoOATradeSide.BUY, tp=1.3)
    broker = _FakeBroker(reconcile=_oa.ProtoOAReconcileRes(position=[position]))
    broker._last_bid = 1.2000

    assert asyncio.run(broker.amend_bracket(
        "EURUSD", "3", side="sell", tp_price=1.4, sl_price=None,
        trail_offset=0.002, qty=1.0, coid="coid-trail-tp",
    )) is False
    assert len(broker.sent) == 1
    req = broker.sent[0]
    assert req.takeProfit == pytest.approx(1.4)
    assert req.stopLoss == pytest.approx(1.1990)
    assert req.trailingStopLoss is True


def __test_amend_bracket_removing_the_take_profit_keeps_a_ratcheted_trailing_stop__():
    """A removed take-profit is a changed one too: the held trailing stop is
    carried, and the write confirms nothing."""
    position = _trailing_position(1.1990, side=_model.ProtoOATradeSide.BUY, tp=1.3)
    broker = _FakeBroker(reconcile=_oa.ProtoOAReconcileRes(position=[position]))
    broker._last_bid = 1.2000

    assert asyncio.run(broker.amend_bracket(
        "EURUSD", "3", side="sell", tp_price=None, sl_price=None,
        trail_offset=0.002, qty=1.0, coid="coid-trail-no-tp",
    )) is False
    assert len(broker.sent) == 1
    req = broker.sent[0]
    assert not req.HasField('takeProfit')
    assert req.stopLoss == pytest.approx(1.1990)
    assert req.trailingStopLoss is True


def __test_amend_bracket_new_take_profit_before_the_first_quote_keeps_the_trailing_stop__():
    """Without a quote there is no anchor: a take-profit change over a held
    trailing stop carries that stop rather than send a trailing flag with no
    stop, and confirms nothing."""
    position = _trailing_position(1.1990, side=_model.ProtoOATradeSide.BUY, tp=1.3)
    broker = _FakeBroker(reconcile=_oa.ProtoOAReconcileRes(position=[position]))
    broker._last_bid = None

    assert asyncio.run(broker.amend_bracket(
        "EURUSD", "3", side="sell", tp_price=1.4, sl_price=None,
        trail_offset=0.002, qty=1.0, coid="coid-trail-tp-unquoted",
    )) is False
    assert len(broker.sent) == 1
    assert broker.sent[0].stopLoss == pytest.approx(1.1990)
    assert broker.sent[0].takeProfit == pytest.approx(1.4)


def __test_amend_bracket_with_a_new_take_profit_and_a_tighter_anchor_is_confirmed__():
    """An anchor at or past the held trailing stop is written as asked with
    the new take-profit: the write establishes the requested distance."""
    position = _trailing_position(1.1990, side=_model.ProtoOATradeSide.BUY, tp=1.3)
    broker = _FakeBroker(reconcile=_oa.ProtoOAReconcileRes(position=[position]))
    broker._last_bid = 1.2015

    assert asyncio.run(broker.amend_bracket(
        "EURUSD", "3", side="sell", tp_price=1.4, sl_price=None,
        trail_offset=0.002, qty=1.0, coid="coid-trail-tp-tight",
    )) is None
    assert len(broker.sent) == 1
    assert broker.sent[0].stopLoss == pytest.approx(1.1995)
    assert broker.sent[0].takeProfit == pytest.approx(1.4)


class _QuoteMovingBroker(_FakeBroker):
    """A fake whose quote changes while the reconcile request is in flight."""

    def __init__(self, *, reconcile, bid_during_reconcile):
        super().__init__(reconcile=reconcile)
        self._bid_during_reconcile = bid_during_reconcile

    async def _reconcile(self):
        self._last_bid = self._bid_during_reconcile
        return await super()._reconcile()


def __test_amend_bracket_checks_the_anchor_it_sends_when_the_bid_drops_mid_reconcile__():
    """The quote can move while the held stop is read. The anchor checked
    against the held trailing stop is the one written: a bid that drops
    during the read makes the anchor looser than the held stop, so it is not
    sent and nothing is confirmed."""
    position = _trailing_position(1.1990, side=_model.ProtoOATradeSide.BUY)
    broker = _QuoteMovingBroker(
        reconcile=_oa.ProtoOAReconcileRes(position=[position]), bid_during_reconcile=1.2000)
    broker._last_bid = 1.2020

    assert asyncio.run(broker.amend_bracket(
        "EURUSD", "3", side="sell", tp_price=None, sl_price=None,
        trail_offset=0.002, qty=1.0, coid="coid-trail-moving",
    )) is False
    assert broker.sent == []


def __test_amend_bracket_keeps_the_held_stop_when_the_bid_resets_mid_reconcile__():
    """A bar boundary that resets the bid during the held-stop read leaves no
    anchor: a take-profit change carries the held trailing stop instead of a
    trailing flag with no level, and confirms nothing."""
    position = _trailing_position(1.1990, side=_model.ProtoOATradeSide.BUY, tp=1.3)
    broker = _QuoteMovingBroker(
        reconcile=_oa.ProtoOAReconcileRes(position=[position]), bid_during_reconcile=None)
    broker._last_bid = 1.2020

    assert asyncio.run(broker.amend_bracket(
        "EURUSD", "3", side="sell", tp_price=1.4, sl_price=None,
        trail_offset=0.002, qty=1.0, coid="coid-trail-reset",
    )) is False
    assert len(broker.sent) == 1
    assert broker.sent[0].stopLoss == pytest.approx(1.1990)
    assert broker.sent[0].takeProfit == pytest.approx(1.4)
    assert broker.sent[0].trailingStopLoss is True


def __test_amend_bracket_short_trail_over_a_fixed_stop_waits_for_the_ask__():
    """A bar boundary resets both quote accumulators, and a spot event can
    carry the bid alone. A short (buy-exit) trail-only write over a fixed
    stop without a known ask has no anchor: it is not sent (the stop would
    be dropped for a trailing flag with no level) and confirms nothing.
    Once the ask is known, the anchored write goes out and is confirmed."""
    position = _model.ProtoOAPosition(
        positionId=3,
        positionStatus=_model.ProtoOAPositionStatus.POSITION_STATUS_OPEN,
        stopLoss=1.2050,
        tradeData=_model.ProtoOATradeData(
            symbolId=1, volume=1000, tradeSide=_model.ProtoOATradeSide.SELL),
    )
    broker = _FakeBroker(reconcile=_oa.ProtoOAReconcileRes(position=[position]))
    broker._last_bid = 1.2000
    broker._ask_bar = None

    def amend():
        return asyncio.run(broker.amend_bracket(
            "EURUSD", "3", side="buy", tp_price=None, sl_price=None,
            trail_offset=0.002, qty=1.0, coid="coid-short-trail-fixed",
        ))

    assert amend() is False
    assert broker.sent == []

    broker._ask_bar = (1.2003, 1.2003, 1.2003, 1.2003)
    assert amend() is None
    assert len(broker.sent) == 1
    assert broker.sent[0].stopLoss == pytest.approx(1.2023)
    assert broker.sent[0].trailingStopLoss is True


def __test_amend_bracket_unanchored_trail_on_a_bare_position_confirms_nothing__():
    """A position without a stop gets the bare trailing flag at once (the
    venue seeds its stop), but the requested distance was never sent: the
    write confirms nothing, so the core writes the leg again once quoted."""
    position = _model.ProtoOAPosition(
        positionId=3,
        positionStatus=_model.ProtoOAPositionStatus.POSITION_STATUS_OPEN,
        tradeData=_model.ProtoOATradeData(
            symbolId=1, volume=1000, tradeSide=_model.ProtoOATradeSide.SELL),
    )
    broker = _FakeBroker(reconcile=_oa.ProtoOAReconcileRes(position=[position]))
    broker._last_bid = 1.2000
    broker._ask_bar = None

    assert asyncio.run(broker.amend_bracket(
        "EURUSD", "3", side="buy", tp_price=None, sl_price=None,
        trail_offset=0.002, qty=1.0, coid="coid-short-trail-bare",
    )) is False
    assert len(broker.sent) == 1
    assert broker.sent[0].trailingStopLoss is True
    assert not broker.sent[0].HasField('stopLoss')


def __test_short_trailing_anchor_is_taken_from_the_ask__():
    """A buy-exit (short) trailing stop triggers on the ask, so its anchor is
    ``ask + trail_offset``; a bid-based anchor would shrink the distance by
    the spread."""
    broker = _FakeBroker(reconcile=_oa.ProtoOAReconcileRes(position=[]))
    broker._last_bid = 1.2000
    broker._ask_bar = (1.2003, 1.2003, 1.2003, 1.2003)

    asyncio.run(broker.amend_bracket(
        "EURUSD", "3", side="buy", tp_price=None, sl_price=None,
        trail_offset=0.002, qty=1.0, coid="coid-short-trail",
    ))

    assert len(broker.sent) == 1
    assert broker.sent[0].stopLoss == pytest.approx(1.2023)


def __test_netting_take_profit_change_without_the_ask_keeps_the_short_trailing_stop__():
    """NETTING writes the exit straight through ``modify_exit``. A bar
    boundary can leave the bid known and the ask not: a take-profit change of
    a short trailing exit carries the held trailing stop instead of a
    trailing flag with no level, which would drop that stop."""
    position = _trailing_position(1.2010, side=_model.ProtoOATradeSide.SELL, tp=1.1)
    broker = _FakeBroker(reconcile=_oa.ProtoOAReconcileRes(position=[position]))
    broker._last_bid = 1.2000
    broker._ask_bar = None
    old = ExitIntent(pine_id="Exit", from_entry="S", symbol="EURUSD", side="buy",
                     qty=10.0, tp_price=1.1, trail_offset=0.002)
    new = replace(old, tp_price=1.05)

    asyncio.run(broker.modify_exit(_envelope(old), _envelope(new, run_tag="cd34")))

    assert len(broker.sent) == 1
    req = broker.sent[0]
    assert req.stopLoss == pytest.approx(1.2010)
    assert req.takeProfit == pytest.approx(1.05)
    assert req.trailingStopLoss is True


def __test_netting_trailing_modify_never_loosens_a_ratcheted_trailing_stop__():
    """A NETTING trail write over a trailing stop the venue has ratcheted
    past ``bid - trail_offset`` carries the held stop, never the looser
    anchor."""
    position = _trailing_position(1.1990, side=_model.ProtoOATradeSide.BUY, tp=1.3)
    broker = _FakeBroker(reconcile=_oa.ProtoOAReconcileRes(position=[position]))
    broker._last_bid = 1.2000
    old = ExitIntent(pine_id="Exit", from_entry="L", symbol="EURUSD", side="sell",
                     qty=10.0, tp_price=1.3, trail_offset=0.002)
    new = replace(old, tp_price=1.4)

    asyncio.run(broker.modify_exit(_envelope(old), _envelope(new, run_tag="cd34")))

    assert len(broker.sent) == 1
    assert broker.sent[0].stopLoss == pytest.approx(1.1990)
    assert broker.sent[0].takeProfit == pytest.approx(1.4)


def __test_netting_trailing_modify_with_a_tighter_anchor_writes_the_anchor__():
    """An anchor at or past the held trailing stop goes out as asked."""
    position = _trailing_position(1.1990, side=_model.ProtoOATradeSide.BUY, tp=1.3)
    broker = _FakeBroker(reconcile=_oa.ProtoOAReconcileRes(position=[position]))
    broker._last_bid = 1.2015
    old = ExitIntent(pine_id="Exit", from_entry="L", symbol="EURUSD", side="sell",
                     qty=10.0, tp_price=1.3, trail_offset=0.002)
    new = replace(old, tp_price=1.4)

    asyncio.run(broker.modify_exit(_envelope(old), _envelope(new, run_tag="cd34")))

    assert len(broker.sent) == 1
    assert broker.sent[0].stopLoss == pytest.approx(1.1995)


def __test_netting_trailing_attach_without_a_quote_keeps_the_held_stop__():
    """A NETTING trail-only attach over a position that already holds a stop
    (the fail-safe's, say) anchors at that stop when the exit side's quote is
    unknown, rather than replace it with a trailing flag with no level."""
    position = _model.ProtoOAPosition(
        positionId=3,
        positionStatus=_model.ProtoOAPositionStatus.POSITION_STATUS_OPEN,
        stopLoss=1.2050,
        tradeData=_model.ProtoOATradeData(
            symbolId=1, volume=1000, tradeSide=_model.ProtoOATradeSide.SELL),
    )
    broker = _FakeBroker(reconcile=_oa.ProtoOAReconcileRes(position=[position]))
    broker._last_bid = 1.2000
    broker._ask_bar = None

    asyncio.run(broker.execute_exit(_envelope(ExitIntent(
        pine_id="Exit", from_entry="S", symbol="EURUSD", side="buy", qty=10.0,
        trail_offset=0.002))))

    assert len(broker.sent) == 1
    assert broker.sent[0].stopLoss == pytest.approx(1.2050)
    assert broker.sent[0].trailingStopLoss is True


def __test_amend_bracket_clear_of_a_bare_position_is_an_idempotent_noop__():
    """``INVALID_REQUEST: Nothing to amend.`` on a clear must not raise.

    Live incident (pyramid cycle): the reversal pre-clear raced the
    close-leg fills — the first clear had already stripped the shared
    bracket, and the engine's forced-cancel retry re-drove the clear on
    the now-bare position. The venue rejects an amend with no fields on
    a position with no protection, but that IS the clear's goal state;
    the raw ``ExchangeOrderRejectedError`` escaped the retry loop and
    crashed the run.
    """
    position = _model.ProtoOAPosition(
        positionId=3,
        positionStatus=_model.ProtoOAPositionStatus.POSITION_STATUS_OPEN,
        tradeData=_model.ProtoOATradeData(
            symbolId=1,
            volume=1000,
            tradeSide=_model.ProtoOATradeSide.BUY,
        ),
    )
    broker = _FakeBroker(reconcile=_oa.ProtoOAReconcileRes(position=[position]))
    reject = ExchangeOrderRejectedError(
        "cTrader rejected the order: Nothing to amend.",
    )
    reject.__cause__ = CTraderProtocolError("INVALID_REQUEST", "Nothing to amend.")
    broker._raise_on_dispatch = reject
    asyncio.run(broker.amend_bracket(
        "EURUSD", "3", side="sell", tp_price=None, sl_price=None,
        trail_offset=None, qty=1.0, coid="coid-clear-bare",
    ))
    amends = [r for r in broker.sent if isinstance(r, _oa.ProtoOAAmendPositionSLTPReq)]
    assert len(amends) == 1


def __test_amend_bracket_clear_of_a_stale_trailing_flag_without_a_stop__():
    """An empty amend removes the stop but leaves the venue's trailing flag
    ``True``: a flag without a stop protects nothing. A clear of such a
    position confirms it bare (or removes its take-profit) with the plain
    empty amend instead of refusing for want of a stop to disable."""
    def position(**held):
        return _model.ProtoOAPosition(
            positionId=3,
            positionStatus=_model.ProtoOAPositionStatus.POSITION_STATUS_OPEN,
            trailingStopLoss=True,
            tradeData=_model.ProtoOATradeData(
                symbolId=1, volume=1000, tradeSide=_model.ProtoOATradeSide.BUY),
            **held,
        )

    bare = _FakeBroker(reconcile=_oa.ProtoOAReconcileRes(position=[position()]))
    reject = ExchangeOrderRejectedError("cTrader rejected the order: Nothing to amend.")
    reject.__cause__ = CTraderProtocolError("INVALID_REQUEST", "Nothing to amend.")
    bare._raise_on_dispatch = reject
    assert asyncio.run(bare.amend_bracket(
        "EURUSD", "3", side="sell", tp_price=None, sl_price=None,
        trail_offset=None, qty=1.0, coid="coid-clear-stale-flag",
    )) is None
    amends = [r for r in bare.sent if isinstance(r, _oa.ProtoOAAmendPositionSLTPReq)]
    assert len(amends) == 1
    assert not amends[0].HasField("trailingStopLoss")

    with_tp = _FakeBroker(reconcile=_oa.ProtoOAReconcileRes(
        position=[position(takeProfit=1.3)]))
    assert asyncio.run(with_tp.amend_bracket(
        "EURUSD", "3", side="sell", tp_price=None, sl_price=None,
        trail_offset=None, qty=1.0, coid="coid-clear-stale-flag-tp",
    )) is None
    amends = [r for r in with_tp.sent if isinstance(r, _oa.ProtoOAAmendPositionSLTPReq)]
    assert len(amends) == 1
    set_fields = {f.name for f, _ in amends[0].ListFields()}
    assert set_fields.isdisjoint({"stopLoss", "takeProfit", "trailingStopLoss"})
    assert with_tp._is_bare(3)


class _FirstAmendNothingToAmendBroker(_FakeBroker):
    """Answers only the first SL/TP amend with ``Nothing to amend``."""

    async def _dispatch_order(self, req, *, coid, context, predecessor_cancel_ids=None):
        first = not any(isinstance(r, _oa.ProtoOAAmendPositionSLTPReq) for r in self.sent)
        self._raise_on_dispatch = None
        if first and isinstance(req, _oa.ProtoOAAmendPositionSLTPReq):
            reject = ExchangeOrderRejectedError("cTrader rejected the order: Nothing to amend.")
            reject.__cause__ = CTraderProtocolError("INVALID_REQUEST", "Nothing to amend.")
            self._raise_on_dispatch = reject
        return await super()._dispatch_order(
            req, coid=coid, context=context, predecessor_cancel_ids=predecessor_cancel_ids)


def __test_amend_bracket_clear_continues_when_the_trailing_disable_has_nothing_to_amend__():
    """The trailing-disable step of a clear answering ``Nothing to amend`` (the
    flag was already off) leaves the stop armed: the clear itself must still
    be sent, and the position is bare only once it landed."""
    position = _model.ProtoOAPosition(
        positionId=3,
        positionStatus=_model.ProtoOAPositionStatus.POSITION_STATUS_OPEN,
        stopLoss=1.1,
        trailingStopLoss=True,
        tradeData=_model.ProtoOATradeData(
            symbolId=1,
            volume=1000,
            tradeSide=_model.ProtoOATradeSide.BUY,
        ),
    )
    broker = _FirstAmendNothingToAmendBroker(
        reconcile=_oa.ProtoOAReconcileRes(position=[position]))
    asyncio.run(broker.amend_bracket(
        "EURUSD", "3", side="sell", tp_price=None, sl_price=None,
        trail_offset=None, qty=1.0, coid="coid-clear-trailing",
    ))
    amends = [r for r in broker.sent if isinstance(r, _oa.ProtoOAAmendPositionSLTPReq)]
    assert len(amends) == 2
    assert amends[0].trailingStopLoss is False
    set_fields = {f.name for f, _ in amends[1].ListFields()}
    assert set_fields.isdisjoint({"stopLoss", "takeProfit", "trailingStopLoss"})
    assert broker._is_bare(3)


def __test_reject_out_of_range_below_min_skips__():
    # 5 units -> 500 centi, below the 1000 minVolume -> a skip, the run goes on.
    broker = _FakeBroker()
    intent = EntryIntent(pine_id="L", symbol="EURUSD", side="buy", qty=5.0,
                         order_type=OrderType.MARKET)
    with pytest.raises(OrderSkippedByPlugin):
        asyncio.run(broker.reject_out_of_range(_envelope(intent), 5.0))


def __test_get_volume_quantizer_snaps_to_step__():
    broker = _FakeBroker()
    quantize = asyncio.run(broker.get_volume_quantizer("EURUSD"))
    assert quantize(10.0) == 1000  # 1000 centi already on the 1000 step
    assert quantize(15.0) == 2000  # 1500 centi snapped up to 2000


# === error taxonomy =======================================================

def __test_map_error_code_margin__():
    from pynecore.core.broker.exceptions import InsufficientMarginError
    assert isinstance(map_error_code('NOT_ENOUGH_MONEY'), InsufficientMarginError)


def __test_map_error_code_rate_limit__():
    from pynecore.core.broker.exceptions import ExchangeRateLimitError
    assert isinstance(map_error_code('REQUEST_FREQUENCY_EXCEEDED'),
                      ExchangeRateLimitError)
    assert isinstance(map_error_code('BLOCKED_PAYLOAD_TYPE'),
                      ExchangeRateLimitError)


def __test_map_error_code_market_closed__():
    """Session-pause and holiday codes map to the typed market-closed reject."""
    from pynecore.core.broker.exceptions import MarketClosedError
    err = map_error_code('MARKET_CLOSED', 'Trading is not available: Market is closed.')
    assert isinstance(err, MarketClosedError)
    assert 'MARKET_CLOSED' in str(err)
    assert isinstance(map_error_code('SYMBOL_HAS_HOLIDAY'), MarketClosedError)


def __test_map_error_code_generic_reject__():
    """A generic rejection names the venue reason code and its description."""
    from pynecore.core.broker.exceptions import ExchangeOrderRejectedError
    err = map_error_code('SOMETHING_ELSE', 'bad order')
    assert isinstance(err, ExchangeOrderRejectedError)
    assert str(err) == "cTrader rejected the order (SOMETHING_ELSE: bad order)"


def __test_map_error_code_bare_code_reject_still_names_the_reason__():
    """``ProtoOAExecutionEvent`` rejections carry only a code — it must survive
    into the message, otherwise the live log shows a reasonless rejection."""
    err = map_error_code('POSITION_NOT_FOUND', '')
    assert str(err) == "cTrader rejected the order (POSITION_NOT_FOUND)"
    assert str(map_error_code('', '')) == "cTrader rejected the order"


def __test_protocol_error_connection_class_is_retryable__():
    """Server-side connectivity/maintenance codes mark the error transient."""
    from pynecore.core.plugin import is_retryable_provider_error
    for code in ('CANT_ROUTE_REQUEST', 'SERVER_IS_UNDER_MAINTENANCE',
                 'CH_SERVER_NOT_REACHABLE', 'TIMEOUT_ERROR'):
        err = CTraderProtocolError(code, 'broker maintenance')
        assert err.retryable is True, code
        assert is_retryable_provider_error(err) is True, code


def __test_protocol_error_permanent_codes_not_retryable__():
    """Symbol / auth / business rejections stay permanent: no retry."""
    from pynecore.core.plugin import is_retryable_provider_error
    for code in ('SYMBOL_NOT_FOUND', 'CH_CLIENT_AUTH_FAILURE', 'NOT_ENOUGH_MONEY'):
        err = CTraderProtocolError(code)
        assert err.retryable is False, code
        assert is_retryable_provider_error(err) is False, code


def __test_connection_and_timeout_errors_are_retryable__():
    """Wire-level connection drops and timeouts are always transient."""
    from pynecore.core.plugin import is_retryable_provider_error
    from pynecore_ctrader.wire import CTraderConnectionError, CTraderTimeoutError
    assert is_retryable_provider_error(CTraderConnectionError("lost")) is True
    assert is_retryable_provider_error(CTraderTimeoutError("no reply")) is True


def __test_protocol_error_retryable_survives_provider_error_wrap__():
    """A wrapped CANT_ROUTE_REQUEST is still recognised as retryable."""
    from pynecore.core.plugin import ProviderError, is_retryable_provider_error
    try:
        try:
            raise CTraderProtocolError('CANT_ROUTE_REQUEST', 'maintenance')
        except CTraderProtocolError as inner:
            raise ProviderError("warmup download failed") from inner
    except ProviderError as outer:
        assert is_retryable_provider_error(outer) is True


# === Cancel disposition idempotency (2.6) =================================
# The engine's cancel-tentative state machine drives a working order's cancel
# to resolution by RE-invoking execute_cancel_with_outcome each reconcile
# cycle. Its M3 plugin contract is idempotency: re-cancelling an already
# gone / already filled order must be a benign UNKNOWN (keep the tentative
# armed), never an exception and never a false confirmed no-fill cancel.

def _seed_working_entry(broker, *, pine_id='Long', order_id=111):
    broker.store_ctx.upsert_order(
        f'coid-{order_id}', symbol='EURUSD', side='buy', qty=10.0, filled_qty=0.0,
        state='confirmed', pine_entry_id=pine_id, exchange_order_id=str(order_id),
        extras={'order_id': str(order_id), 'position_id': None},
    )
    broker.store_ctx.add_ref(f'coid-{order_id}', 'order_id', str(order_id))


def _cancel(broker, *, pine_id='Long'):
    intent = CancelIntent(pine_id=pine_id, symbol='EURUSD')
    return asyncio.run(broker.execute_cancel_with_outcome(_envelope(intent)))


def __test_cancel_confirmed_when_broker_cancels__(tmp_path):
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    _seed_working_entry(broker)
    broker._canned_event = _exec_event(_model.ProtoOAExecutionType.ORDER_CANCELLED)
    assert _cancel(broker) is CancelDispositionOutcome.CANCEL_CONFIRMED


def __test_cancel_already_filled_when_broker_fills__(tmp_path):
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    _seed_working_entry(broker)
    broker._canned_event = _exec_event(_model.ProtoOAExecutionType.ORDER_FILLED)
    assert _cancel(broker) is CancelDispositionOutcome.ALREADY_FILLED


def __test_cancel_rejected_race_is_unknown_not_too_late__(tmp_path):
    # ORDER_CANCEL_REJECTED is a cancel/modify race: the order may still be
    # live or may have filled, so it maps to UNKNOWN (the cancel-tentative
    # stays armed) — never a confirmed no-fill cancel that could double-open.
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    _seed_working_entry(broker)
    broker._canned_event = _exec_event(
        _model.ProtoOAExecutionType.ORDER_CANCEL_REJECTED)
    assert _cancel(broker) is CancelDispositionOutcome.UNKNOWN


def __test_cancel_not_found_is_unknown_not_raise__(tmp_path):
    # Re-cancelling an already-gone order: a NOT_FOUND reject is a benign
    # idempotent no-op (UNKNOWN keeps the tentative armed for a later fill /
    # cancel signal), NOT an exception that would end the retry loop.
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    _seed_working_entry(broker)
    err = ExchangeOrderRejectedError("order gone")
    err.__cause__ = CTraderProtocolError('ORDER_NOT_FOUND', '')
    broker._raise_on_dispatch = err
    assert _cancel(broker) is CancelDispositionOutcome.UNKNOWN


def __test_cancel_no_live_order_is_unknown_without_dispatch__(tmp_path):
    # No live working row for the pine id (already cancelled / filled): the
    # cancel is a no-op UNKNOWN and no cancel request is sent.
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    assert _cancel(broker) is CancelDispositionOutcome.UNKNOWN
    assert broker.sent == []


def __test_cancel_confirmed_closes_broker_store_row__(tmp_path):
    # A synchronous ORDER_CANCELLED is consumed by the dispatch path, so no
    # PUSH cancelled event retires the row — the confirmed-cancel path must
    # itself close the working row, or a graceful shutdown before the reconcile
    # grace window leaves a venue-cancelled order live in the store.
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    _seed_working_entry(broker)
    broker._canned_event = _exec_event(_model.ProtoOAExecutionType.ORDER_CANCELLED)
    assert _cancel(broker) is CancelDispositionOutcome.CANCEL_CONFIRMED
    assert list(broker.store_ctx.iter_live_orders()) == []
    row = broker.store_ctx.get_order('coid-111')
    assert row is not None and row.closed_ts_ms is not None
    # Refs are dropped by close_order, so a duplicate signal is a benign no-op.
    assert broker.store_ctx.find_by_ref('order_id', '111') is None


def __test_execute_cancel_bool_confirmed_closes_broker_store_row__(tmp_path):
    # The bool-only execute_cancel path (diff drop / OCA cascade / forced
    # cancel) must also retire the working row on a confirmed ORDER_CANCELLED.
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    _seed_working_entry(broker)
    broker._canned_event = _exec_event(_model.ProtoOAExecutionType.ORDER_CANCELLED)
    intent = CancelIntent(pine_id='Long', symbol='EURUSD')
    assert asyncio.run(broker.execute_cancel(_envelope(intent))) is True
    assert list(broker.store_ctx.iter_live_orders()) == []


@pytest.mark.parametrize('answer', ['cancelled-zero', 'not-found'])
def __test_execute_cancel_bool_keeps_an_entry_with_an_unbooked_execution_floor__(
        tmp_path, monkeypatch, answer):
    """``True`` lets the core tear the entry's tracking and fail-safe down.
    An earlier read recorded 10 units executed (``executed_cents``) that the
    cursor does not count yet, so neither a cancel answer reporting zero nor a
    not-found answer returns it: the row stays live, the cursor unmoved. Once
    the fill is booked, the not-found answer is a settled end when the order's
    final status names the executed volume the journal booked."""
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    _seed_working_entry(broker)
    row = broker.store_ctx.get_order('coid-111')
    broker.store_ctx.upsert_order('coid-111', extras={**row.extras, 'executed_cents': 1000})
    if answer == 'cancelled-zero':
        broker._canned_event = _exec_event(_model.ProtoOAExecutionType.ORDER_CANCELLED,
                                           order=_make_order(order_id=111, executed=0))
    else:
        err = ExchangeOrderRejectedError("order gone")
        err.__cause__ = CTraderProtocolError('ORDER_NOT_FOUND', '')
        broker._raise_on_dispatch = err
    intent = CancelIntent(pine_id='Long', symbol='EURUSD')

    assert asyncio.run(broker.execute_cancel(_envelope(intent))) is False

    assert [r.client_order_id for r in broker.store_ctx.iter_live_orders()] == ['coid-111']
    assert broker.store_ctx.get_order('coid-111').filled_qty == 0.0
    broker.store_ctx.set_filled('coid-111', 10.0)
    err = ExchangeOrderRejectedError("order gone")
    err.__cause__ = CTraderProtocolError('ORDER_NOT_FOUND', '')
    broker._raise_on_dispatch = err

    async def ended_close_order(_order_id):
        return int(_model.ProtoOAOrderStatus.ORDER_STATUS_CANCELLED), 1000

    monkeypatch.setattr(broker, '_ended_close_order', ended_close_order)
    assert asyncio.run(broker.execute_cancel(_envelope(intent))) is True


def __test_execute_cancel_bool_not_found_after_a_booked_partial_needs_the_final_volume__(
        tmp_path, monkeypatch):
    """A not-found answer after one booked partial fill names no final executed
    volume: another slice may still wait in the event stream. Without the
    order's final status the cancel is not reported as landed; a final volume
    above the booked cursor keeps it pending too, until that slice is booked."""
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    _seed_working_entry(broker)
    broker.store_ctx.set_filled('coid-111', 4.0)
    final: list[tuple[int, int | None] | None] = [None]

    async def ended_close_order(_order_id):
        return final[0]

    monkeypatch.setattr(broker, '_ended_close_order', ended_close_order)
    intent = CancelIntent(pine_id='Long', symbol='EURUSD')

    def cancel() -> bool:
        err = ExchangeOrderRejectedError("order gone")
        err.__cause__ = CTraderProtocolError('ORDER_NOT_FOUND', '')
        broker._raise_on_dispatch = err
        return asyncio.run(broker.execute_cancel(_envelope(intent)))

    assert cancel() is False
    final[0] = (int(_model.ProtoOAOrderStatus.ORDER_STATUS_FILLED), 1000)
    assert cancel() is False
    broker.store_ctx.set_filled('coid-111', 10.0)
    assert cancel() is True


@pytest.mark.parametrize('exec_type', ['ORDER_FILLED', 'ORDER_PARTIAL_FILL'])
def __test_execute_cancel_bool_answered_with_a_fill_is_no_landed_cancel__(tmp_path, exec_type):
    """A cancel answered with the order's fill only queues that fill for the
    event stream: ``True`` would let the core drop the entry's mapping before
    the fill routes, so the cancel is reported as not landed."""
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    _seed_working_entry(broker)
    broker._canned_event = _exec_event(getattr(_model.ProtoOAExecutionType, exec_type),
                                       order=_make_order(order_id=111, executed=1000))
    intent = CancelIntent(pine_id='Long', symbol='EURUSD')

    assert asyncio.run(broker.execute_cancel(_envelope(intent))) is False
    assert [r.client_order_id for r in broker.store_ctx.iter_live_orders()] == ['coid-111']


def __test_execute_cancel_bool_not_found_proves_no_end_of_an_unfilled_entry__(tmp_path):
    """A not-found answer for an entry nothing of which is booked names no
    executed volume: the order may have filled, so the cancel is not reported
    as landed and the row stays live for the reconcile pass."""
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    _seed_working_entry(broker)
    err = ExchangeOrderRejectedError("order gone")
    err.__cause__ = CTraderProtocolError('ORDER_NOT_FOUND', '')
    broker._raise_on_dispatch = err
    intent = CancelIntent(pine_id='Long', symbol='EURUSD')

    assert asyncio.run(broker.execute_cancel(_envelope(intent))) is False
    assert [r.client_order_id for r in broker.store_ctx.iter_live_orders()] == ['coid-111']


def __test_entry_answered_with_an_unexpected_response_is_no_refusal__(tmp_path):
    """The entry request was written and the venue answered with a message that
    is no verdict on it: the order may have landed, so the send's disposition
    is unknown and its row is never journalled as refused."""
    broker = _GatedBroker()
    broker.venue_writes_blocked = lambda: False
    _open_store(tmp_path, broker)
    entry = EntryIntent(pine_id="Long", symbol="EURUSD", side="buy",
                        qty=10.0, order_type=OrderType.LIMIT, limit=1.05)
    envelope = _envelope(entry)

    with pytest.raises(OrderDispositionUnknownError):
        asyncio.run(broker.execute_entry(envelope))

    row = broker.store_ctx.get_order(envelope.client_order_id(KIND_ENTRY))
    assert row is not None and row.closed_ts_ms is None
    assert row.state == 'disposition_unknown'
    assert _store_events(broker, 'rejected') == []


def _seed_adopted_working_entry(broker, *, pine_id='Long', order_id=111,
                                position_id=52709805):
    """Seed the restart-adoption shape of a working-order row.

    Mirrors the live adopted row: ``extras`` carries the venue ``order_id``
    AND a linked ``position_id`` (cTrader assigns one to pending orders), the
    ``exchange_order_id`` column holds the position id, and the ``order_id``
    ref exists (BrokerStore adoption migrates refs across run instances).
    """
    coid = f'coid-{order_id}'
    broker.store_ctx.upsert_order(
        coid, symbol='EURUSD', side='buy', qty=10.0, filled_qty=0.0,
        state='confirmed', pine_entry_id=pine_id,
        exchange_order_id=str(position_id),
        extras={'order_id': str(order_id), 'position_id': position_id,
                'kind': 'working', 'order_type': 'stop'},
    )
    broker.store_ctx.add_ref(coid, 'order_id', str(order_id))
    return coid


def _store_event_kinds(tmp_path, coid):
    import sqlite3
    conn = sqlite3.connect(tmp_path / 'broker.sqlite')
    try:
        rows = conn.execute(
            "SELECT kind FROM events WHERE client_order_id = ? ORDER BY id",
            (coid,),
        ).fetchall()
    finally:
        conn.close()
    return [kind for (kind,) in rows]


def __test_sync_cancel_ack_reinjects_cancelled_event_and_logs_terminal__(tmp_path):
    # LIVE sequence (2026-07-21 restart-adoption repro): phase B adopts the
    # venue STOP order, strategy.cancel lands, the ONLY ORDER_CANCELLED
    # terminal comes back as the correlated dispatch response and is consumed
    # by send_request — nothing ever reaches watch_orders, so no
    # strategy-visible cancelled OrderEvent and no durable cancellation
    # terminal exist: the local runner never terminalizes the cancel. The
    # confirmed sync ack must (a) re-inject the consumed execution event onto
    # the order-event stream (like correlated fills) and (b) write a durable
    # 'cancelled' audit event alongside the row close.
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    coid = _seed_adopted_working_entry(broker)
    cancelled = _exec_event(
        _model.ProtoOAExecutionType.ORDER_CANCELLED,
        order=_make_order(order_id=111, order_type=_model.ProtoOAOrderType.STOP,
                          stop=1.30, position_id=52709805))
    broker._canned_event = cancelled

    async def run():
        broker._exec_events = asyncio.Queue()
        intent = CancelIntent(pine_id='Long', symbol='EURUSD')
        assert await broker.execute_cancel(_envelope(intent)) is True
        # The consumed ack is back on the stream for watch_orders to emit.
        assert broker._exec_events.qsize() == 1
        agen = broker.watch_orders()
        try:
            return await asyncio.wait_for(agen.__anext__(), timeout=5.0)
        finally:
            await agen.aclose()

    event = asyncio.run(run())
    # Strategy-visible cancellation terminal, keyed by the broker order id the
    # engine registered as strategy-cancel-expected.
    assert event is not None and event.event_type == 'cancelled'
    assert event.order.id == '111'
    # Durable terminal: the row is closed AND the close is identifiable as a
    # cancellation (generic order_closed alone is not terminal progress).
    row = broker.store_ctx.get_order(coid)
    assert row is not None and row.closed_ts_ms is not None
    assert 'cancelled' in _store_event_kinds(tmp_path, coid)


def __test_cancel_with_outcome_reinjects_cancelled_event__(tmp_path):
    # The outcome-based cancel path (cancel-tentative retry loop) consumes the
    # same correlated ORDER_CANCELLED — it must surface the terminal on the
    # stream too, or a tentative resolved by return value still leaves no
    # strategy-visible / durable cancellation terminal.
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    coid = _seed_adopted_working_entry(broker)
    broker._canned_event = _exec_event(_model.ProtoOAExecutionType.ORDER_CANCELLED)

    async def run():
        broker._exec_events = asyncio.Queue()
        intent = CancelIntent(pine_id='Long', symbol='EURUSD')
        outcome = await broker.execute_cancel_with_outcome(_envelope(intent))
        assert outcome is CancelDispositionOutcome.CANCEL_CONFIRMED
        return broker._exec_events.qsize()

    assert asyncio.run(run()) == 1
    assert 'cancelled' in _store_event_kinds(tmp_path, coid)


def __test_reinjected_cancel_translation_survives_dropped_refs__(tmp_path):
    # By the time watch_orders drains the re-injected ack, close_order has
    # already deleted the order_id refs — identity resolution misses. A
    # cancelled event must still be emitted (identity-less), never dropped as
    # external activity; the duplicate retire must be a benign no-op.
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    _seed_adopted_working_entry(broker)
    cancelled = _exec_event(_model.ProtoOAExecutionType.ORDER_CANCELLED)
    broker._retire_cancelled_working_order(111, executed=0.0)  # refs now gone
    event = broker._translate_exec_event(cancelled)
    assert event is not None and event.event_type == 'cancelled'
    assert event.order.id == '111'


def __test_cancel_retirement_keeps_a_row_whose_floor_shows_execution__(tmp_path):
    """The cancel answer reports nothing executed, but an earlier read recorded
    the order executed 10 units (the row's ``executed_cents`` floor) that the
    cursor does not count yet: the row is no zero-fill cancel and stays live
    for the reconcile pass."""
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    _seed_working_entry(broker)
    row = broker.store_ctx.get_order('coid-111')
    broker.store_ctx.upsert_order('coid-111', extras={**row.extras, 'executed_cents': 1000})

    broker._retire_cancelled_working_order(111, executed=0.0)

    assert broker.store_ctx.get_order('coid-111').closed_ts_ms is None


def __test_cancel_answer_of_zero_against_a_reported_execution_floor_keeps_the_parent__(
        tmp_path):
    """The cancel answer reports nothing executed, but an earlier read recorded
    the order executed 10 units (the ``executed_cents`` floor) the cursor does
    not count yet: the disposition is no confirmed cancel, the surfaced cancel
    event carries the 10 units, and the fill cursor stays for the fill to book."""
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    _seed_working_entry(broker)
    row = broker.store_ctx.get_order('coid-111')
    broker.store_ctx.upsert_order('coid-111', extras={**row.extras, 'executed_cents': 1000})
    broker._canned_event = _exec_event(_model.ProtoOAExecutionType.ORDER_CANCELLED,
                                       order=_make_order(order_id=111, executed=0))
    broker._exec_events = asyncio.Queue()

    assert _cancel(broker) is CancelDispositionOutcome.ALREADY_FILLED

    assert [r.client_order_id for r in broker.store_ctx.iter_live_orders()] == ['coid-111']
    surfaced = broker._translate_exec_event(broker._exec_events.get_nowait())
    assert surfaced is not None and surfaced.event_type == 'cancelled'
    assert surfaced.order.filled_qty == pytest.approx(10.0)
    assert not surfaced.order.proven_unexecuted
    assert broker.store_ctx.get_order('coid-111').filled_qty == 0.0


@pytest.mark.parametrize('exec_type', [
    _model.ProtoOAExecutionType.ORDER_CANCELLED,
    _model.ProtoOAExecutionType.ORDER_EXPIRED,
    _model.ProtoOAExecutionType.ORDER_REJECTED,
], ids=['cancelled', 'expired', 'rejected'])
def __test_terminal_push_never_reports_less_than_the_execution_floor__(tmp_path, exec_type):
    """A terminal push reporting zero for an entry whose journal holds a
    reported executed volume of 4 units (cursor still zero) carries those
    4 units and never proves the order unexecuted; the cursor is not moved."""
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    _seed_working_entry(broker)
    row = broker.store_ctx.get_order('coid-111')
    broker.store_ctx.upsert_order('coid-111', extras={**row.extras, 'executed_cents': 400})
    event = broker._translate_exec_event(
        _exec_event(exec_type, order=_make_order(order_id=111, executed=0)))
    assert event is not None and event.event_type in ('cancelled', 'rejected')
    assert event.order.filled_qty == pytest.approx(4.0)
    assert event.order.remaining_qty == pytest.approx(6.0)
    assert not event.order.proven_unexecuted
    assert broker.store_ctx.get_order('coid-111').filled_qty == 0.0


def __test_ended_order_with_a_reported_execution_floor_is_no_confirmed_cancel__(tmp_path):
    """A closed row with nothing on the fill cursor and a journalled cancel is
    no confirmed cancel while its ``executed_cents`` floor shows execution."""
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    _seed_working_entry(broker)
    row = broker.store_ctx.get_order('coid-111')
    broker.store_ctx.upsert_order('coid-111', extras={**row.extras, 'executed_cents': 1000})
    broker.store_ctx.log_event('cancelled', client_order_id='coid-111')
    broker.store_ctx.close_order('coid-111')
    closed = broker.store_ctx.get_order('coid-111')

    assert (asyncio.run(broker._ended_order_cancel_outcome(closed))
            is CancelDispositionOutcome.UNKNOWN)


def __test_cancel_confirmed_keeps_partially_filled_row_live__(tmp_path):
    # A cancelled UNFILLED residual of a partially filled entry leaves a live
    # position under the row — retiring it would strand that exposure. The
    # confirmed-cancel close must skip a row carrying fills, and the outcome
    # keeps the parent: its executed part is an open position to protect.
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    _seed_working_entry(broker)
    broker.store_ctx.set_filled('coid-111', 4.0)
    broker._canned_event = _exec_event(_model.ProtoOAExecutionType.ORDER_CANCELLED)
    assert _cancel(broker) is CancelDispositionOutcome.ALREADY_FILLED
    assert [r.client_order_id for r in broker.store_ctx.iter_live_orders()] == ['coid-111']


@pytest.mark.parametrize('answer', ['executed-in-answer', 'volume-omitted'])
def __test_cancel_answer_showing_execution_the_cursor_missed_keeps_the_parent__(
        tmp_path, monkeypatch, answer):
    """The cancel answer overtakes the fill push: its executed volume (or the
    order's final status, when the answer omits it) proves the entry executed,
    so the parent and its row stay, and the cancel event carries that part."""
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    _seed_working_entry(broker)
    cancelled = _exec_event(_model.ProtoOAExecutionType.ORDER_CANCELLED,
                            order=_make_order(order_id=111, executed=400))
    if answer == 'volume-omitted':
        cancelled.order.ClearField('executedVolume')
    broker._canned_event = cancelled
    broker._exec_events = asyncio.Queue()
    lookups: list[int] = []

    async def ended_close_order(order_id):
        lookups.append(order_id)
        return int(_model.ProtoOAOrderStatus.ORDER_STATUS_CANCELLED), 400

    monkeypatch.setattr(broker, '_ended_close_order', ended_close_order)
    assert _cancel(broker) is CancelDispositionOutcome.ALREADY_FILLED
    assert lookups == ([] if answer == 'executed-in-answer' else [111])
    assert [r.client_order_id for r in broker.store_ctx.iter_live_orders()] == ['coid-111']
    surfaced = broker._translate_exec_event(broker._exec_events.get_nowait())
    assert surfaced is not None and surfaced.event_type == 'cancelled'
    assert surfaced.order.filled_qty == pytest.approx(4.0)


def __test_cancel_answer_proving_nothing_stays_unknown__(tmp_path, monkeypatch):
    """An answer without the executed volume, whose order status does not
    carry it either, proves no disposition: the row stays and the probe asks again."""
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    _seed_working_entry(broker)
    cancelled = _exec_event(_model.ProtoOAExecutionType.ORDER_CANCELLED,
                            order=_make_order(order_id=111))
    cancelled.order.ClearField('executedVolume')
    broker._canned_event = cancelled

    async def ended_close_order(_order_id):
        return None

    monkeypatch.setattr(broker, '_ended_close_order', ended_close_order)
    assert _cancel(broker) is CancelDispositionOutcome.UNKNOWN
    assert [r.client_order_id for r in broker.store_ctx.iter_live_orders()] == ['coid-111']


def __test_push_cancel_after_a_known_fill_carries_the_executed_part__(tmp_path):
    """A cancel push that omits the executed volume, after the journal counted
    a partial fill, reports that fill and leaves the row live."""
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    _seed_working_entry(broker)
    broker.store_ctx.set_filled('coid-111', 4.0)
    cancelled = _exec_event(_model.ProtoOAExecutionType.ORDER_CANCELLED,
                            order=_make_order(order_id=111))
    cancelled.order.ClearField('executedVolume')
    event = broker._translate_exec_event(cancelled)
    assert event is not None and event.event_type == 'cancelled'
    assert event.order.filled_qty == pytest.approx(4.0)
    assert event.order.remaining_qty == pytest.approx(6.0)
    assert [r.client_order_id for r in broker.store_ctx.iter_live_orders()] == ['coid-111']


@pytest.mark.parametrize('exec_type', [
    _model.ProtoOAExecutionType.ORDER_CANCELLED,
    _model.ProtoOAExecutionType.ORDER_EXPIRED,
    _model.ProtoOAExecutionType.ORDER_REJECTED,
], ids=['cancelled', 'expired', 'rejected'])
def __test_terminal_push_never_reports_less_than_the_journal_s_fill__(tmp_path, exec_type):
    """A terminal push of an entry whose journal counted a partial fill
    reports at least that fill, even when the message says zero executed: it
    never proves the order unexecuted."""
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    _seed_working_entry(broker)
    broker.store_ctx.set_filled('coid-111', 4.0)
    event = broker._translate_exec_event(
        _exec_event(exec_type, order=_make_order(order_id=111, executed=0)))
    assert event is not None and event.event_type in ('cancelled', 'rejected')
    assert event.order.filled_qty == pytest.approx(4.0)
    assert event.order.remaining_qty == pytest.approx(6.0)
    assert not event.order.proven_unexecuted


def __test_push_cancelled_closes_broker_store_row__(tmp_path):
    # An external / expiry cancel that reaches the PUSH stream (not consumed by
    # the dispatch path) must also retire its working-order row.
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    _seed_working_entry(broker)
    event = broker._translate_exec_event(
        _exec_event(_model.ProtoOAExecutionType.ORDER_CANCELLED,
                    order=_make_order(order_id=111)))
    assert event is not None and event.event_type == 'cancelled'
    assert list(broker.store_ctx.iter_live_orders()) == []


# === Bracket-attach-reject residual cleanup ================================
# A rejected ProtoOAAmendPositionSLTPReq references only the positionId, so
# the unfilled remainder of a partially filled parent LIMIT/STOP stays live
# on the broker — without enumeration + cancel it could fill into an
# unmanaged position after the defensive close.

def _reject_context(*, from_entry: str | None = 'Long', symbol='EURUSD'):
    return BracketAttachRejectContext(
        intent_key='exit-key', position_coid='coid-parent',
        position_side='buy', qty=10.0, symbol=symbol, from_entry=from_entry,
    )


def _dispatch_limit_entry(broker, *, pine_id='Long', order_id=111):
    broker._canned_event = _exec_event(
        _model.ProtoOAExecutionType.ORDER_ACCEPTED,
        order=_make_order(order_id=order_id,
                          order_type=_model.ProtoOAOrderType.LIMIT),
    )
    intent = EntryIntent(pine_id=pine_id, symbol='EURUSD', side='buy',
                         qty=10.0, order_type=OrderType.LIMIT, limit=1.20)
    asyncio.run(broker.execute_entry(_envelope(intent)))


def __test_persist_entry_preserves_kind_in_extras__(tmp_path):
    # upsert_order REPLACES the extras blob — the confirm-time persist must
    # merge, or the working/position discriminator written by the
    # persist-first row is lost.
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    _dispatch_limit_entry(broker)
    row = _only_live_order(broker)
    assert row.extras['kind'] == ENTRY_KIND_WORKING
    assert row.extras['order_id'] == '111'


def __test_residual_enumerates_partial_filled_working_parent__(tmp_path):
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    _dispatch_limit_entry(broker, order_id=111)
    coid = broker.coid_at_dispatch
    assert coid is not None
    # Partial-fill progress recorded — the row stays live and working-kind.
    broker.store_ctx.set_filled(coid, 4.0)
    refs = broker.get_residual_orders_after_bracket_attach_reject(
        _reject_context())
    assert refs == ['111']
    # Repeated enumeration with the same context is stable (idempotency).
    assert broker.get_residual_orders_after_bracket_attach_reject(
        _reject_context()) == ['111']


def __test_residual_skips_market_entry_and_other_pine_ids__(tmp_path):
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    # MARKET parent -> position kind, nothing cancellable.
    broker._canned_event = _exec_event(
        _model.ProtoOAExecutionType.ORDER_FILLED,
        order=_make_order(order_id=222, executed=1000, position_id=555),
    )
    intent = EntryIntent(pine_id='Long', symbol='EURUSD', side='buy',
                         qty=10.0, order_type=OrderType.MARKET)
    asyncio.run(broker.execute_entry(_envelope(intent)))
    # A live working order under a DIFFERENT pine id is a managed sibling the
    # engine owns — the residual sweep must not touch it.
    _dispatch_limit_entry(broker, pine_id='Other', order_id=333)
    assert broker.get_residual_orders_after_bracket_attach_reject(
        _reject_context()) == []


def __test_residual_empty_without_store_or_from_entry__(tmp_path):
    broker = _FakeBroker()
    assert broker.get_residual_orders_after_bracket_attach_reject(
        _reject_context()) == []
    _open_store(tmp_path, broker)
    _dispatch_limit_entry(broker)
    assert broker.get_residual_orders_after_bracket_attach_reject(
        _reject_context(from_entry=None)) == []


def __test_cancel_broker_order_ref_sends_cancel_request__():
    broker = _FakeBroker()
    broker._canned_event = _exec_event(
        _model.ProtoOAExecutionType.ORDER_CANCELLED)
    asyncio.run(broker.cancel_broker_order_ref('111'))
    cancels = [r for r in broker.sent
               if isinstance(r, _oa.ProtoOACancelOrderReq)]
    assert len(cancels) == 1
    assert cancels[0].orderId == 111


def __test_cancel_broker_order_ref_not_found_is_noop__():
    # Already filled / cancelled residual: the base idempotency contract
    # requires a silent no-op, never an exception.
    broker = _FakeBroker()
    err = ExchangeOrderRejectedError("order gone")
    err.__cause__ = CTraderProtocolError('ORDER_NOT_FOUND', '')
    broker._raise_on_dispatch = err
    asyncio.run(broker.cancel_broker_order_ref('111'))


def __test_cancel_broker_order_ref_cancel_rejected_raises_unknown__():
    # ORDER_CANCEL_REJECTED is a non-error execution event: the order is
    # still live and may fill — raise disposition-unknown so the engine's
    # residual loop retries instead of declaring the recovery complete.
    broker = _FakeBroker()
    broker._canned_event = _exec_event(
        _model.ProtoOAExecutionType.ORDER_CANCEL_REJECTED)
    with pytest.raises(OrderDispositionUnknownError):
        asyncio.run(broker.cancel_broker_order_ref('111'))


# === Venue-write quarantine gate ==========================================

_WRITE_REQUEST_TYPES = (
    _oa.ProtoOANewOrderReq,
    _oa.ProtoOACancelOrderReq,
    _oa.ProtoOAAmendOrderReq,
    _oa.ProtoOAAmendPositionSLTPReq,
    _oa.ProtoOAClosePositionReq,
)


class _GateWire:
    """Recording wire that answers every request with the canned reconcile snapshot."""

    def __init__(self, reconcile):
        self._reconcile = reconcile
        self.requests: list = []

    async def send_request(self, req, *, write_gate=None):
        if write_gate is not None:
            write_gate()
        self.requests.append(req)
        return self._reconcile


class _GatedBroker(CTrader):
    """cTrader broker with the REAL ``_dispatch_order`` over a recording wire.

    The venue-write hook reports a latched external-intervention quarantine, and
    the snapshot holds one open EURUSD position (555) without protection.
    """

    def __init__(self):
        super().__init__(symbol=None, config=_make_config())
        self._live_account_id = 999
        self._symbols_by_name = {'EURUSD': 1}
        self._symbols_by_id = {1: 'EURUSD'}
        self._symbol_rules = {'EURUSD': _RULES}
        res = _oa.ProtoOAReconcileRes()
        res.position.append(_model.ProtoOAPosition(
            positionId=555,
            positionStatus=_model.ProtoOAPositionStatus.POSITION_STATUS_OPEN,
            tradeData=_model.ProtoOATradeData(symbolId=1, volume=1000,
                                              tradeSide=_model.ProtoOATradeSide.BUY),
        ))
        self.wire = _GateWire(res)
        self._wire = self.wire
        self.venue_writes_blocked = lambda: True


def _sent_writes(broker: _GatedBroker) -> list:
    return [r for r in broker.wire.requests if isinstance(r, _WRITE_REQUEST_TYPES)]


@pytest.mark.parametrize('req', [
    _oa.ProtoOANewOrderReq(ctidTraderAccountId=999, symbolId=1, volume=1000),
    _oa.ProtoOACancelOrderReq(ctidTraderAccountId=999, orderId=111),
    _oa.ProtoOAAmendOrderReq(ctidTraderAccountId=999, orderId=111, volume=1000),
    _oa.ProtoOAAmendPositionSLTPReq(ctidTraderAccountId=999, positionId=555),
    _oa.ProtoOAClosePositionReq(ctidTraderAccountId=999, positionId=555, volume=1000),
], ids=lambda r: type(r).__name__)
def __test_dispatch_order_refuses_every_write_while_quarantined__(req):
    broker = _GatedBroker()
    with pytest.raises(VenueWritesQuarantinedError) as info:
        asyncio.run(broker._dispatch_order(req, coid='coid-q', context='gate'))
    assert type(req).__name__ in str(info.value)
    assert broker.wire.requests == []


class _RecordingWriter:
    """``StreamWriter`` stand-in that records every frame written to it."""

    def __init__(self):
        self.writes: list[bytes] = []

    @staticmethod
    def is_closing() -> bool:
        return False

    def write(self, data: bytes) -> None:
        self.writes.append(data)

    async def drain(self) -> None:
        return None


class _SignallingLock(asyncio.Lock):
    """Send lock that signals once a second sender starts waiting for it."""

    def __init__(self):
        super().__init__()
        self.contended = asyncio.Event()

    async def acquire(self):
        if self.locked():
            self.contended.set()
        return await super().acquire()


def __test_quarantine_latched_while_waiting_for_the_send_lock_writes_nothing__():
    # The gate runs inside the REAL wire's send lock: an order request queued
    # behind another write (or a heartbeat drain) must not reach the socket if
    # the quarantine latches before it gets the lock.
    async def scenario() -> None:
        broker = CTrader(symbol=None, config=_make_config())
        broker._live_account_id = 999
        quarantined = [False]
        broker.venue_writes_blocked = lambda: quarantined[0]
        wire = WireClient('127.0.0.1', 1)
        writer = _RecordingWriter()
        wire._writer = writer  # type: ignore[assignment]
        lock = _SignallingLock()
        wire._send_lock = lock
        broker._wire = wire
        req = _oa.ProtoOACancelOrderReq(ctidTraderAccountId=999, orderId=111)

        async with lock:
            task = asyncio.create_task(
                broker._dispatch_order(req, coid='coid-q', context='cancel'))
            await lock.contended.wait()
            quarantined[0] = True
        with pytest.raises(VenueWritesQuarantinedError):
            await task
        assert writer.writes == []
        assert wire._pending == {}

    asyncio.run(asyncio.wait_for(scenario(), timeout=5.0))


def __test_dispatch_order_sends_once_the_quarantine_lifts__():
    broker = _GatedBroker()
    broker.venue_writes_blocked = lambda: False
    req = _oa.ProtoOACancelOrderReq(ctidTraderAccountId=999, orderId=111)
    with pytest.raises(OrderDispositionUnknownError):
        # The canned reconcile snapshot is not an execution event (a written
        # request with no verdict); what matters is that the request reached
        # the wire.
        asyncio.run(broker._dispatch_order(req, coid='coid-q', context='gate'))
    assert broker.wire.requests == [req]


def __test_quarantine_refuses_every_write_path_but_reads_still_go_out__(tmp_path):
    broker = _GatedBroker()
    _open_store(tmp_path, broker)
    _seed_working_entry(broker)
    _seed_owned_entry(broker, coid='parent', pine_id='P', position_id=555)
    entry = EntryIntent(pine_id="Long", symbol="EURUSD", side="buy",
                        qty=10.0, order_type=OrderType.LIMIT, limit=1.05)
    exit_intent = ExitIntent(pine_id="Exit", from_entry="Long", symbol="EURUSD",
                             side="sell", qty=10.0, tp_price=1.30, sl_price=1.10)
    writes = {
        'execute_entry': lambda: broker.execute_entry(_envelope(entry)),
        'place_leg': lambda: broker.place_leg(_envelope(entry, run_tag="cd34"), 10.0),
        'execute_exit': lambda: broker.execute_exit(_envelope(exit_intent)),
        'modify_exit': lambda: broker.modify_exit(
            _envelope(exit_intent), _envelope(exit_intent, run_tag="cd34")),
        'modify_entry': lambda: broker.modify_entry(
            _envelope(entry), _envelope(entry, run_tag="cd34")),
        'execute_close': lambda: broker.execute_close(_envelope(CloseIntent(
            pine_id="Long", symbol="EURUSD", side="sell", qty=10.0))),
        'execute_cancel': lambda: broker.execute_cancel(_envelope(CancelIntent(
            pine_id='Long', symbol='EURUSD'))),
        'execute_cancel_with_outcome': lambda: broker.execute_cancel_with_outcome(
            _envelope(CancelIntent(pine_id='Long', symbol='EURUSD'))),
        'cancel_broker_order_ref': lambda: broker.cancel_broker_order_ref('111'),
        'close_leg': lambda: broker.close_leg("EURUSD", "555", 1000, "coid-c"),
        'amend_bracket': lambda: broker.amend_bracket(
            "EURUSD", "555", side="sell", tp_price=1.30, sl_price=1.10,
            trail_offset=None, qty=1.0, coid="coid-b"),
        'clear_bracket': lambda: broker.amend_bracket(
            "EURUSD", "555", side="sell", tp_price=None, sl_price=None,
            trail_offset=None, qty=1.0, coid="coid-clear"),
        'publish_native_failsafe_sl': lambda: broker.publish_native_failsafe_sl(
            NativeBracketSnapshot(
                parent_entry_dispatch_ref='parent', symbol='EURUSD',
                parent_side='long', stop_level=1.10, profit_level=None,
                trailing_stop=None, generation=1)),
    }
    for name, write in writes.items():
        with pytest.raises(VenueWritesQuarantinedError):
            asyncio.run(write())
        assert _sent_writes(broker) == [], name

    # Nothing was sent, so no journal row moved as if a write had happened: the
    # working order and the parent stay live, the entries stay ``submitted``.
    working = broker.store_ctx.get_order('coid-111')
    assert working is not None and working.closed_ts_ms is None
    assert working.state == 'confirmed'
    parent = broker.store_ctx.get_order('parent')
    assert parent is not None and parent.closed_ts_ms is None
    submitted = [r for r in broker.store_ctx.iter_live_orders()
                 if r.client_order_id not in ('coid-111', 'parent')]
    assert submitted and all(r.state == 'submitted' for r in submitted)

    # Reads are not venue writes: the snapshot read still goes out.
    res = asyncio.run(broker._reconcile())
    assert [p.positionId for p in res.position] == [555]
    assert isinstance(broker.wire.requests[-1], _oa.ProtoOAReconcileReq)


# === External intervention: moved SL/TP, manual close =====================

_PID = 54302872


def _spy_quarantine(broker) -> list:
    """Capture every external-intervention quarantine request of ``broker``."""
    calls: list = []
    broker.quarantine_sink = lambda reason, context, *, kind: calls.append(
        (reason, context, kind))
    return calls


def _protected_position(*, sl=None, tp=None, trailing=None, volume=1000,
                        position_id=_PID):
    position = _model.ProtoOAPosition(
        positionId=position_id,
        positionStatus=_model.ProtoOAPositionStatus.POSITION_STATUS_OPEN,
        tradeData=_model.ProtoOATradeData(symbolId=1, volume=volume,
                                          tradeSide=_model.ProtoOATradeSide.BUY),
    )
    if sl is not None:
        position.stopLoss = sl
    if tp is not None:
        position.takeProfit = tp
    if trailing is not None:
        position.trailingStopLoss = trailing
    return position


def _set_venue(broker, **levels) -> None:
    """Make the canned reconcile snapshot carry one position with ``levels``."""
    res = _oa.ProtoOAReconcileRes()
    res.position.append(_protected_position(**levels))
    broker._reconcile_res = res


def _guarded_broker(tmp_path, *, sl=1.1, tp=1.3, trail_offset=None):
    """A broker owning position ``_PID`` whose bracket it attached itself."""
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    _seed_owned_entry(broker)
    broker._wire = object()
    _set_venue(broker)
    intent = ExitIntent(pine_id="Exit", from_entry="L", symbol="EURUSD",
                        side="sell", qty=10.0, tp_price=tp, sl_price=sl,
                        trail_offset=trail_offset)
    asyncio.run(broker.execute_exit(_envelope(intent)))
    return broker


def _snapshot_pass(broker) -> list:
    async def collect():
        return [event async for event in broker._reconcile_snapshot()]
    return asyncio.run(collect())


def _replaced_push(**levels):
    sltp = _make_order(order_id=70300000, position_id=_PID, volume=0,
                       order_type=_model.ProtoOAOrderType.STOP_LOSS_TAKE_PROFIT)
    event = _exec_event(_model.ProtoOAExecutionType.ORDER_REPLACED, order=sltp)
    event.position.CopyFrom(_protected_position(**levels))
    return event


def __test_moved_stop_via_replaced_push_reports_once__(tmp_path):
    """Someone else moving the SL is quarantined once two pushes agree.

    ORDER_REPLACED reaches no engine event; its position snapshot feeds the
    guard. One push alone is never judged: the bot's own amend responses
    arrive the same way, and a push may describe an earlier state.
    """
    broker = _guarded_broker(tmp_path)
    calls = _spy_quarantine(broker)

    assert broker._translate_exec_event(_replaced_push(sl=1.05, tp=1.3)) is None
    assert calls == []
    assert broker._translate_exec_event(_replaced_push(sl=1.05, tp=1.3)) is None
    assert len(calls) == 1
    _reason, context, kind = calls[0]
    assert kind is QuarantineKind.EXTERNAL_INTERVENTION
    assert context['protection_key'] == f"position:{_PID}"
    assert context['client_order_id'] == 'c1'
    assert context['observed'][0] == pytest.approx(1.05)

    broker._translate_exec_event(_replaced_push(sl=1.05, tp=1.3))
    assert len(calls) == 1


def __test_moved_take_profit_via_snapshot_reports_once__(tmp_path):
    broker = _guarded_broker(tmp_path)
    calls = _spy_quarantine(broker)

    _snapshot_pass(broker)
    assert calls == [], "the venue carries the bot's own levels"
    _set_venue(broker, sl=1.1, tp=1.35)
    _snapshot_pass(broker)
    assert calls == []
    _snapshot_pass(broker)
    assert len(calls) == 1
    _snapshot_pass(broker)
    assert len(calls) == 1


def __test_removed_stop_via_snapshot_reports__(tmp_path):
    broker = _guarded_broker(tmp_path)
    calls = _spy_quarantine(broker)
    _set_venue(broker, sl=1.1, tp=1.3)
    _snapshot_pass(broker)

    _set_venue(broker, tp=1.3)
    _snapshot_pass(broker)
    _snapshot_pass(broker)

    assert len(calls) == 1


class _HookedBroker(_FakeBroker):
    """Runs ``on_dispatch`` while a request is in flight."""

    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self.on_dispatch = None
        self.on_reconcile = None

    async def _dispatch_order(self, req, *, coid, context, predecessor_cancel_ids=None):
        if self.on_dispatch is not None:
            await self.on_dispatch(req)
        return await super()._dispatch_order(
            req, coid=coid, context=context,
            predecessor_cancel_ids=predecessor_cancel_ids)

    async def _reconcile(self):
        if self.on_reconcile is not None:
            await self.on_reconcile()
        return await super()._reconcile()


def __test_own_modify_exit_never_reports__(tmp_path):
    """The bot's own amend is never an intervention, before, during or after it.

    Snapshot passes while the amend is in flight (old or new levels) are not
    judged; a snapshot read that started before the write is skipped; once
    settled, the venue carrying the new levels matches.
    """
    broker = _HookedBroker()
    _open_store(tmp_path, broker)
    _seed_owned_entry(broker)
    broker._wire = object()
    _set_venue(broker, sl=1.1, tp=1.3)
    old = ExitIntent(pine_id="Exit", from_entry="L", symbol="EURUSD",
                     side="sell", qty=10.0, tp_price=1.3, sl_price=1.1)
    new = ExitIntent(pine_id="Exit", from_entry="L", symbol="EURUSD",
                     side="sell", qty=10.0, tp_price=1.4, sl_price=1.15)
    asyncio.run(broker.execute_exit(_envelope(old)))
    calls = _spy_quarantine(broker)
    stale_read_started_at = time.time() - 1.0

    async def reconcile_in_flight(_req):
        _set_venue(broker, sl=1.1, tp=1.3)
        _ = [e async for e in broker._reconcile_snapshot()]
        _ = [e async for e in broker._reconcile_snapshot()]
        _set_venue(broker, sl=1.15, tp=1.4)
        _ = [e async for e in broker._reconcile_snapshot()]

    broker.on_dispatch = reconcile_in_flight
    asyncio.run(broker.modify_exit(_envelope(old), _envelope(new, run_tag="cd34")))
    broker.on_dispatch = None
    assert calls == []

    # A snapshot whose read started before the amend shows the old levels.
    stale = {_PID: _protected_position(sl=1.1, tp=1.3)}
    for _ in range(2):
        asyncio.run(broker._observe_protection_snapshot(
            stale, read_started_at=stale_read_started_at, filled_positions=set()))
    assert calls == []

    for _ in range(3):
        _snapshot_pass(broker)
    assert calls == []

    # A late push of the replaced own levels next to fresh snapshots.
    broker._translate_exec_event(_replaced_push(sl=1.1, tp=1.3))
    _snapshot_pass(broker)
    assert calls == []


def __test_sub_tick_noise_never_reports__(tmp_path):
    broker = _guarded_broker(tmp_path)
    calls = _spy_quarantine(broker)
    _set_venue(broker, sl=1.100004, tp=1.299996)

    for _ in range(3):
        _snapshot_pass(broker)
        broker._translate_exec_event(_replaced_push(sl=1.100004, tp=1.299996))

    assert calls == []


def __test_trailing_stop_moving_never_reports__(tmp_path):
    """The venue ratchets a trailing stop by itself: never an intervention."""
    broker = _FakeBroker()
    broker._last_bid = 1.2
    _open_store(tmp_path, broker)
    _seed_owned_entry(broker)
    broker._wire = object()
    _set_venue(broker)
    intent = ExitIntent(pine_id="Exit", from_entry="L", symbol="EURUSD",
                        side="sell", qty=10.0, trail_offset=0.01)
    asyncio.run(broker.execute_exit(_envelope(intent)))
    assert broker.sent[-1].trailingStopLoss is True
    calls = _spy_quarantine(broker)

    for stop in (1.19, 1.193, 1.196, 1.199):
        _set_venue(broker, sl=stop, trailing=True)
        _snapshot_pass(broker)
        broker._translate_exec_event(_replaced_push(sl=stop, trailing=True))

    assert calls == []


def __test_trailing_switched_off_externally_reports__(tmp_path):
    broker = _FakeBroker()
    broker._last_bid = 1.2
    _open_store(tmp_path, broker)
    _seed_owned_entry(broker)
    broker._wire = object()
    _set_venue(broker)
    intent = ExitIntent(pine_id="Exit", from_entry="L", symbol="EURUSD",
                        side="sell", qty=10.0, trail_offset=0.01)
    asyncio.run(broker.execute_exit(_envelope(intent)))
    calls = _spy_quarantine(broker)

    _set_venue(broker, sl=1.195, trailing=False)
    _snapshot_pass(broker)
    _snapshot_pass(broker)

    assert len(calls) == 1


def __test_restart_restores_levels_without_a_false_report__(tmp_path):
    """The accepted levels persist on the entry row and survive a restart."""
    first = _guarded_broker(tmp_path)
    _set_venue(first, sl=1.1, tp=1.3)
    _snapshot_pass(first)

    restarted = _FakeBroker()
    restarted.store_ctx = first.store_ctx
    restarted._wire = object()
    calls = _spy_quarantine(restarted)
    _set_venue(restarted, sl=1.1, tp=1.3)
    for _ in range(3):
        _snapshot_pass(restarted)
    assert calls == []

    _set_venue(restarted, sl=1.0, tp=1.3)
    _snapshot_pass(restarted)
    _snapshot_pass(restarted)
    assert len(calls) == 1


def __test_failsafe_owned_position_is_left_to_the_core_manager__(tmp_path):
    """A position whose SL the native fail-safe wrote is not guarded here.

    The core fail-safe manager compares its own levels and quarantines on an
    external edit; a second report from the plugin guard would be a duplicate.
    """
    broker = _guarded_broker(tmp_path)
    broker.store_ctx.upsert_order('c1', exchange_order_id=str(_PID))
    calls = _spy_quarantine(broker)
    asyncio.run(broker.publish_native_failsafe_sl(NativeBracketSnapshot(
        parent_entry_dispatch_ref='c1', symbol='EURUSD', parent_side='long',
        stop_level=1.08, profit_level=None, trailing_stop=None, generation=1)))

    _set_venue(broker, sl=1.02)
    for _ in range(3):
        _snapshot_pass(broker)

    assert calls == []
    row = broker.store_ctx.get_order('c1')
    assert 'protection_levels' not in (row.extras or {})


# === Bare positions: protection someone adds is an edit ===================

def _clear_bracket(broker) -> None:
    asyncio.run(broker.execute_cancel(_envelope(CancelIntent(
        pine_id='Exit', symbol='EURUSD', from_entry='L'))))


def __test_protection_added_to_a_cleared_position_is_reported__(tmp_path):
    """The bot cleared its bracket: no protection is its choice, so a stop
    someone else adds to the position changes the bot's protection."""
    broker = _guarded_broker(tmp_path)
    calls = _spy_quarantine(broker)
    _set_venue(broker, sl=1.1, tp=1.3)
    _clear_bracket(broker)

    _set_venue(broker, sl=1.0)
    _snapshot_pass(broker)
    assert calls == []
    _snapshot_pass(broker)
    _snapshot_pass(broker)

    assert len(calls) == 1
    _reason, context, kind = calls[0]
    assert kind is QuarantineKind.EXTERNAL_INTERVENTION
    assert context['protection_key'] == f"position:{_PID}"
    assert context['expected'] == [None, None, False, None]
    assert context['observed'][0] == pytest.approx(1.0)


def __test_late_view_of_a_cleared_bracket_is_no_edit_until_the_venue_shows_it_gone__(
        tmp_path):
    """A view of the levels the bot itself just cleared may arrive late; once
    the venue was seen without them, the same levels showing again were set by
    someone else."""
    broker = _guarded_broker(tmp_path)
    calls = _spy_quarantine(broker)
    _set_venue(broker, sl=1.1, tp=1.3)
    _clear_bracket(broker)

    for _ in range(2):
        broker._translate_exec_event(_replaced_push(sl=1.1, tp=1.3))
    assert calls == []

    _set_venue(broker)
    _snapshot_pass(broker)
    for _ in range(2):
        broker._translate_exec_event(_replaced_push(sl=1.1, tp=1.3))
    assert len(calls) == 1


def __test_protection_added_after_clearing_an_anchorless_trailing_stop_is_reported__(
        tmp_path):
    """The bot's trailing stop was written outside the guard; its two-step
    clear leaves the position bare. Late views of the trailing stop and of the
    clear's own first step are the bot's; a stop added afterwards is an edit."""
    broker = _owned_broker(tmp_path)
    broker._wire = object()
    _set_venue(broker)
    asyncio.run(broker.execute_exit(_envelope(ExitIntent(
        pine_id="Exit", from_entry="L", symbol="EURUSD", side="sell", qty=10.0,
        trail_offset=0.01))))
    assert not broker.sent[-1].HasField('stopLoss')
    _set_venue(broker, sl=1.19, trailing=True)
    _clear_bracket(broker)
    assert [req.HasField('stopLoss') for req in broker.sent[-2:]] == [True, False]
    calls = _spy_quarantine(broker)

    for push in (_replaced_push(sl=1.192, trailing=True), _replaced_push(sl=1.195, trailing=True),
                 _replaced_push(sl=1.19), _replaced_push(sl=1.19)):
        broker._translate_exec_event(push)
    assert calls == []

    _set_venue(broker)
    _snapshot_pass(broker)
    _set_venue(broker, sl=1.0)
    _snapshot_pass(broker)
    _snapshot_pass(broker)
    assert len(calls) == 1


def _written_outside_the_guard(tmp_path, writer) -> tuple[_FakeBroker, float]:
    """A process wrote the trailing protection of position ``_PID`` outside
    the guard; returns the broker and the stop the venue carries."""
    broker = _owned_broker(tmp_path)
    broker._wire = object()
    _set_venue(broker)
    if writer == 'native_failsafe':
        _failsafe(broker, stop=1.08, trailing=0.01)
        return broker, 1.08
    asyncio.run(broker.execute_exit(_envelope(ExitIntent(
        pine_id="Exit", from_entry="L", symbol="EURUSD", side="sell", qty=10.0,
        trail_offset=0.01))))
    assert not broker.sent[-1].HasField('stopLoss')
    return broker, 1.19


@pytest.mark.parametrize('writer', ['anchorless_trailing', 'native_failsafe'])
def __test_late_view_of_protection_an_earlier_process_wrote_is_no_edit_after_its_clear__(
        tmp_path, writer):
    """An earlier process wrote the trailing stop outside the guard; the
    restarted bot clears it. What the clear removed, as its own snapshot read
    showed it, is the bot's: late views of the trailing stop are no edit, a
    stop added after the venue showed the position bare is."""
    first, stop = _written_outside_the_guard(tmp_path, writer)
    broker = _restart(first)
    _set_venue(broker, sl=stop, trailing=True)
    _snapshot_pass(broker)
    _clear_bracket(broker)
    calls = _spy_quarantine(broker)

    for push in (_replaced_push(sl=stop + 0.002, trailing=True),
                 _replaced_push(sl=stop + 0.005, trailing=True)):
        broker._translate_exec_event(push)
    assert calls == []

    _set_venue(broker)
    _snapshot_pass(broker)
    _set_venue(broker, sl=1.0)
    _snapshot_pass(broker)
    _snapshot_pass(broker)
    assert len(calls) == 1


def _own_second_entry_fill(broker, *, volume=2000, closed_cents=0, order_id=70211175,
                           deal_id=5252, **levels):
    """The bot's own second entry (``c2``, 10 units) fills on position
    ``_PID``; its view shows the position with ``levels``. With
    ``closed_cents`` the entry is a sell that closed that much of the long
    position (a NETTING reduce)."""
    side = 'sell' if closed_cents else 'buy'
    create_entry_order_row(
        broker.store_ctx, coid='c2', symbol='EURUSD', side=side, qty=10.0,
        intent_key='L2', pine_entry_id='L2', kind=ENTRY_KIND_POSITION, order_type='market')
    broker.store_ctx.upsert_order(
        'c2', state='confirmed', filled_qty=0.0,
        extras={'kind': 'position', 'order_type': 'market', 'order_id': str(order_id)})
    broker.store_ctx.add_ref('c2', 'order_id', str(order_id))
    deal = _model.ProtoOADeal(dealId=deal_id, filledVolume=1000, executionPrice=1.2)
    if closed_cents:
        deal.closePositionDetail.CopyFrom(_model.ProtoOAClosePositionDetail(
            entryPrice=1.1, closedVolume=closed_cents, balance=0, moneyDigits=2))
    entry = _exec_event(
        _model.ProtoOAExecutionType.ORDER_FILLED,
        order=_make_order(order_id=order_id, executed=1000, position_id=_PID,
                          side=(_model.ProtoOATradeSide.SELL if closed_cents
                                else _model.ProtoOATradeSide.BUY),
                          status=_model.ProtoOAOrderStatus.ORDER_STATUS_FILLED),
        deal=deal)
    entry.position.CopyFrom(_protected_position(volume=volume, **levels))
    out = broker._translate_exec_event(entry)
    assert out is not None and out.leg_type is LegType.ENTRY and out.fill_qty == 10.0


def __test_own_fill_during_a_clear_of_protection_written_outside_the_guard_is_no_edit__(
        tmp_path):
    """After a restart the guard holds nothing for a position an earlier process
    protected outside it. The bot's own add fills while the bot clears that
    protection: the fill's view is not taken as the position's protection, the
    clear is the bot's newest write, so the venue bare afterwards is no edit
    and a stop added later is."""
    first, _stop = _written_outside_the_guard(tmp_path, 'anchorless_trailing')
    broker = _HookedBroker()
    broker.store_ctx = first.store_ctx
    broker._wire = object()
    _set_venue(broker, sl=1.19, trailing=True)
    _snapshot_pass(broker)
    calls = _spy_quarantine(broker)
    fired: list = []

    async def fill_meanwhile(_req):
        if not fired:
            fired.append(True)
            _own_second_entry_fill(broker, sl=1.19, trailing=True)

    broker.on_dispatch = fill_meanwhile
    _clear_bracket(broker)
    broker.on_dispatch = None
    assert fired and _PID in broker._bare_positions

    _set_venue(broker, volume=2000)
    for _ in range(3):
        _snapshot_pass(broker)
    assert calls == []

    _set_venue(broker, volume=2000, sl=1.0)
    _snapshot_pass(broker)
    _snapshot_pass(broker)
    assert len(calls) == 1
    assert calls[0][1]['expected'] == [None, None, False, None]


def __test_own_fill_during_the_snapshot_read_of_a_clear_outside_the_guard_is_no_edit__(
        tmp_path):
    """As above, but the bot's own add fill is translated while the clear still
    reads its snapshot: the fill's view is not taken as the position's
    protection either, so the clear leaves the position bare as the bot's own
    choice."""
    first, _stop = _written_outside_the_guard(tmp_path, 'anchorless_trailing')
    broker = _HookedBroker()
    broker.store_ctx = first.store_ctx
    broker._wire = object()
    _set_venue(broker, sl=1.19, trailing=True)
    _snapshot_pass(broker)
    calls = _spy_quarantine(broker)
    reads: list = []
    fired: list = []

    async def fill_meanwhile():
        # The first read finds the position, the second is the clear's own.
        reads.append(True)
        if len(reads) == 2:
            fired.append(True)
            _own_second_entry_fill(broker, sl=1.19, trailing=True)

    broker.on_reconcile = fill_meanwhile
    _clear_bracket(broker)
    broker.on_reconcile = None
    assert fired and _PID in broker._bare_positions

    _set_venue(broker, volume=2000)
    for _ in range(3):
        _snapshot_pass(broker)
    assert calls == []

    _set_venue(broker, volume=2000, sl=1.0)
    _snapshot_pass(broker)
    _snapshot_pass(broker)
    assert len(calls) == 1
    assert calls[0][1]['expected'] == [None, None, False, None]


def _own_fill_opened(tmp_path, *, hedged=False, volume=1000, **levels) -> _FakeBroker:
    """The bot's own 10-unit entry fill opened (or merged into) position
    ``_PID``; the fill shows the position with ``levels``."""
    broker = _owned_broker(tmp_path)
    broker._hedging_enabled = hedged
    broker._wire = object()
    broker.store_ctx.upsert_order('c1', filled_qty=0.0)
    entry = _exec_event(
        _model.ProtoOAExecutionType.ORDER_FILLED,
        order=_make_order(order_id=70211174, executed=1000, position_id=_PID,
                          status=_model.ProtoOAOrderStatus.ORDER_STATUS_FILLED),
        deal=_model.ProtoOADeal(dealId=5151, filledVolume=1000, executionPrice=1.2))
    entry.position.CopyFrom(_protected_position(volume=volume, **levels))
    assert broker._translate_exec_event(entry) is not None
    _set_venue(broker, volume=volume, **levels)
    return broker


def _opened_bare(tmp_path, *, hedged=False) -> _FakeBroker:
    """The bot's own entry fill opened position ``_PID`` without protection."""
    broker = _own_fill_opened(tmp_path, hedged=hedged)
    assert _PID in broker._bare_positions
    return broker


@pytest.mark.parametrize('hedged', [False, True])
def __test_stop_pushed_onto_a_position_the_bot_opened_bare_is_reported__(tmp_path, hedged):
    broker = _opened_bare(tmp_path, hedged=hedged)
    calls = _spy_quarantine(broker)

    broker._translate_exec_event(_replaced_push(sl=1.0))
    assert calls == []
    broker._translate_exec_event(_replaced_push(sl=1.0))

    assert len(calls) == 1
    assert calls[0][1]['expected'] == [None, None, False, None]
    assert calls[0][1]['observed'][0] == pytest.approx(1.0)


@pytest.mark.parametrize('hedged', [False, True])
@pytest.mark.parametrize('levels', [
    {'sl': 1.0}, {'tp': 1.4}, {'sl': 1.15, 'trailing': True},
], ids=['stop-loss', 'take-profit', 'trailing-stop'])
def __test_protection_added_to_a_position_the_bot_opened_bare_is_reported__(
        tmp_path, hedged, levels):
    """A stop-loss, take-profit or trailing stop added while the stream was
    down reaches the bot through the snapshots."""
    broker = _opened_bare(tmp_path, hedged=hedged)
    calls = _spy_quarantine(broker)
    _snapshot_pass(broker)
    assert calls == []

    _set_venue(broker, **levels)
    _snapshot_pass(broker)
    assert calls == []
    _snapshot_pass(broker)

    assert len(calls) == 1


def __test_stop_the_bot_s_own_add_fill_first_shows_on_its_bare_position_is_reported__(
        tmp_path):
    """Someone stops the bare NETTING position and the first view showing it
    is the bot's own add fill. An add fill leaves the protection as it was and
    the bot sends none with its orders, so the stop is someone else's: the
    view is judged like any other, not accepted as the bot's."""
    broker = _opened_bare(tmp_path)
    calls = _spy_quarantine(broker)
    _snapshot_pass(broker)
    _snapshot_pass(broker)

    _own_second_entry_fill(broker, volume=2000, sl=1.0)
    assert calls == []
    _set_venue(broker, volume=2000, sl=1.0)
    for _ in range(3):
        _snapshot_pass(broker)

    assert len(calls) == 1
    assert calls[0][1]['expected'] == [None, None, False, None]
    assert calls[0][1]['observed'][0] == pytest.approx(1.0)
    assert _store_events(broker, 'ctrader_fill_protection_unexplained') == []


def __test_own_bracket_on_a_position_the_bot_opened_bare_is_no_edit__(tmp_path):
    """The bot attaches its own bracket to the bare position: a late view of
    the bare position and every later view of its own levels are the bot's."""
    broker = _opened_bare(tmp_path)
    calls = _spy_quarantine(broker)
    _snapshot_pass(broker)

    asyncio.run(broker.execute_exit(_envelope(ExitIntent(
        pine_id="Exit", from_entry="L", symbol="EURUSD", side="sell", qty=10.0,
        tp_price=1.3, sl_price=1.1))))
    for push in (_replaced_push(), _replaced_push(), _replaced_push(sl=1.1, tp=1.3)):
        broker._translate_exec_event(push)
    _set_venue(broker, sl=1.1, tp=1.3)
    for _ in range(3):
        _snapshot_pass(broker)

    assert calls == []
    assert _PID not in broker._bare_positions


def __test_protection_added_to_a_bare_position_after_a_restart_is_reported__(tmp_path):
    """The bot's empty protection is kept on the journal row: a restarted
    process judges the venue against it."""
    restarted = _restart(_opened_bare(tmp_path))
    calls = _spy_quarantine(restarted)
    _snapshot_pass(restarted)
    assert calls == []

    _set_venue(restarted, tp=1.4)
    _snapshot_pass(restarted)
    _snapshot_pass(restarted)

    assert len(calls) == 1


def __test_failsafe_protection_of_a_position_the_bot_opened_bare_is_left_to_the_core__(
        tmp_path):
    """The native fail-safe protects the bare position: its levels are the core
    fail-safe manager's to judge, not the plugin guard's."""
    broker = _opened_bare(tmp_path)
    _failsafe(broker)
    calls = _spy_quarantine(broker)

    _set_venue(broker, sl=1.02)
    for _ in range(3):
        _snapshot_pass(broker)

    assert calls == []


def _bad_stops_reject() -> ExchangeOrderRejectedError:
    reject = ExchangeOrderRejectedError("cTrader rejected the order (TRADING_BAD_STOPS)")
    reject.__cause__ = CTraderProtocolError('TRADING_BAD_STOPS', '')
    return reject


def _failsafe_failed_on_bare(tmp_path, failure: Exception, *, hedged: bool) -> _FakeBroker:
    """The bot opened position ``_PID`` bare; the native fail-safe write of
    SL 1.08 then failed with ``failure``."""
    broker = _opened_bare(tmp_path, hedged=hedged)
    broker._raise_on_dispatch = failure
    with pytest.raises(type(failure)):
        _failsafe(broker)
    broker._raise_on_dispatch = None
    return broker


@pytest.mark.parametrize('hedged', [False, True])
def __test_stop_firing_on_a_bare_position_after_a_refused_failsafe_is_reported__(
        tmp_path, hedged):
    """The venue refused the fail-safe write, so the position stayed bare:
    a stop firing on it was set by someone else."""
    broker = _failsafe_failed_on_bare(tmp_path, _bad_stops_reject(), hedged=hedged)
    assert _PID in broker._bare_positions
    calls = _spy_quarantine(broker)

    out = broker._translate_exec_event(_sltp_fill(stop=1.19))
    broker._flush_external_interventions()

    assert out is not None and out.fill_qty == pytest.approx(10.0)
    assert len(calls) == 1


@pytest.mark.parametrize('hedged', [False, True])
def __test_stop_added_to_a_bare_position_after_a_refused_failsafe_is_reported__(
        tmp_path, hedged):
    """The refused fail-safe left the bot's empty protection in place: a stop
    someone adds is an edit, even one at the refused fail-safe level."""
    broker = _failsafe_failed_on_bare(tmp_path, _bad_stops_reject(), hedged=hedged)
    calls = _spy_quarantine(broker)
    _snapshot_pass(broker)
    assert calls == []

    _set_venue(broker, sl=1.08)
    _snapshot_pass(broker)
    _snapshot_pass(broker)

    assert len(calls) == 1


@pytest.mark.parametrize('hedged', [False, True])
@pytest.mark.parametrize(('stop', 'reported'), [(1.08, 0), (1.19, 1)],
                         ids=['failsafe-level', 'foreign-level'])
def __test_stop_firing_after_an_unknown_failsafe_on_a_bare_position_is_judged__(
        tmp_path, hedged, stop, reported):
    """The fail-safe write's outcome is unknown, so the bare position carries
    either nothing or the fail-safe stop: only the fail-safe level firing is
    the bot's."""
    broker = _failsafe_failed_on_bare(tmp_path, _unknown_amend(), hedged=hedged)
    calls = _spy_quarantine(broker)

    broker._translate_exec_event(_sltp_fill(stop=stop))
    broker._flush_external_interventions()

    assert len(calls) == reported


def __test_protection_added_after_the_bot_closed_its_whole_bare_share_is_not_reported__(
        tmp_path):
    """The bot opened bare, someone else added 5 and the bot closed its own 10:
    a stop on the remainder protects only the other party's exposure."""
    broker = _opened_bare(tmp_path)
    calls = _spy_quarantine(broker)
    broker._canned_event = _exec_event(
        _model.ProtoOAExecutionType.ORDER_ACCEPTED,
        order=_make_order(order_id=888, position_id=_PID, closing=True))
    _close(broker, qty=10.0)
    own = broker._translate_exec_event(_closing_fill(
        order_id=888, closed_cents=1000, remaining_cents=500))
    assert own is not None and own.fill_qty == pytest.approx(10.0)

    for _ in range(2):
        broker._translate_exec_event(_replaced_push(sl=1.0, volume=500))
    _set_venue(broker, sl=1.0, volume=500)
    for _ in range(3):
        _snapshot_pass(broker)

    assert calls == []


# === Protection the bot's own fill found on its position ==================

def _merged_into_protected(tmp_path, *, hedged=False) -> _FakeBroker:
    """The bot's 10-unit entry merged into a 5-unit position someone else had
    protected with SL 1.05 / TP 1.25."""
    broker = _own_fill_opened(tmp_path, hedged=hedged, volume=1500, sl=1.05, tp=1.25)
    assert _PID not in broker._bare_positions
    return broker


@pytest.mark.parametrize('hedged', [False, True])
def __test_moved_protection_the_bot_s_fill_found_on_its_position_is_reported__(
        tmp_path, hedged):
    """That protection covers the bot's position from the fill on: moving it
    changes the bot's protection."""
    broker = _merged_into_protected(tmp_path, hedged=hedged)
    calls = _spy_quarantine(broker)
    _snapshot_pass(broker)
    assert calls == []

    _set_venue(broker, volume=1500, sl=1.0, tp=1.25)
    _snapshot_pass(broker)
    _snapshot_pass(broker)

    assert len(calls) == 1
    assert calls[0][1]['expected'][:2] == pytest.approx([1.05, 1.25])


@pytest.mark.parametrize('hedged', [False, True])
def __test_protection_the_bot_s_fill_found_is_audited_only_where_no_merge_explains_it__(
        tmp_path, hedged):
    """On a HEDGED account the bot's entry opens a position of its own and
    sends no protection with it, so protection its fill view shows is
    explained by no merge: it is still taken as the venue truth, with an ERROR
    and an audit event. On NETTING the entry merged into a position someone
    else protected, which explains it."""
    broker = _merged_into_protected(tmp_path, hedged=hedged)

    audits = _store_events(broker, 'ctrader_fill_protection_unexplained')
    if hedged:
        assert len(audits) == 1
        assert audits[0]['levels'][:2] == pytest.approx([1.05, 1.25])
        assert audits[0]['hedged'] is True
    else:
        assert audits == []


def __test_protection_on_a_netting_fill_no_other_volume_explains_is_audited__(tmp_path):
    """The NETTING position the bot's fill shows holds only the bot's own 10
    units, so no merge into someone else's protected position explains its
    SL / TP (someone may have attached them to the bot's working entry): it is
    taken as the venue truth, with an ERROR and an audit event."""
    broker = _own_fill_opened(tmp_path, volume=1000, sl=1.05, tp=1.25)

    assert broker._protection_guard().known(f"position:{_PID}")
    audits = _store_events(broker, 'ctrader_fill_protection_unexplained')
    assert len(audits) == 1
    assert audits[0]['levels'][:2] == pytest.approx([1.05, 1.25])
    assert audits[0]['hedged'] is False


def __test_protection_an_earlier_own_write_explains_on_a_hedged_fill_is_not_audited__(
        tmp_path):
    """The fill's view shows the protection the bot itself wrote outside the
    guard: nothing to audit."""
    broker = _owned_broker(tmp_path)
    broker._hedging_enabled = True
    broker._remember_own_levels(f"position:{_PID}", ProtectionLevels(stop=1.05, limit=1.25))
    broker._wire = object()
    broker.store_ctx.upsert_order('c1', filled_qty=0.0)
    entry = _exec_event(
        _model.ProtoOAExecutionType.ORDER_FILLED,
        order=_make_order(order_id=70211174, executed=1000, position_id=_PID,
                          status=_model.ProtoOAOrderStatus.ORDER_STATUS_FILLED),
        deal=_model.ProtoOADeal(dealId=5151, filledVolume=1000, executionPrice=1.2))
    entry.position.CopyFrom(_protected_position(sl=1.05, tp=1.25))
    assert broker._translate_exec_event(entry) is not None

    assert broker._protection_guard().known(f"position:{_PID}")
    assert _store_events(broker, 'ctrader_fill_protection_unexplained') == []


def __test_removed_protection_the_bot_s_fill_found_on_its_position_is_reported__(tmp_path):
    broker = _merged_into_protected(tmp_path)
    calls = _spy_quarantine(broker)

    for _ in range(2):
        broker._translate_exec_event(_replaced_push(volume=1500, tp=1.25))

    assert len(calls) == 1


def __test_protection_the_bot_s_fill_found_firing_at_its_level_is_not_reported__(tmp_path):
    """The protection covering the bot's position fired where it stood: venue
    mechanics."""
    broker = _merged_into_protected(tmp_path)
    calls = _spy_quarantine(broker)

    out = broker._translate_exec_event(_sltp_fill(stop=1.05))
    broker._flush_external_interventions()

    assert out is not None and calls == []


def __test_own_bracket_over_protection_the_bot_s_fill_found_is_no_edit__(tmp_path):
    """The bot replaces the protection it found with its own bracket: a late
    view of the protection it found and the views of its own are the bot's."""
    broker = _merged_into_protected(tmp_path)
    calls = _spy_quarantine(broker)

    asyncio.run(broker.execute_exit(_envelope(ExitIntent(
        pine_id="Exit", from_entry="L", symbol="EURUSD", side="sell", qty=10.0,
        tp_price=1.3, sl_price=1.1))))
    for push in (_replaced_push(volume=1500, sl=1.05, tp=1.25),
                 _replaced_push(volume=1500, sl=1.05, tp=1.25),
                 _replaced_push(volume=1500, sl=1.1, tp=1.3)):
        broker._translate_exec_event(push)
    _set_venue(broker, volume=1500, sl=1.1, tp=1.3)
    for _ in range(3):
        _snapshot_pass(broker)

    assert calls == []


def __test_failed_first_protection_write_never_reports__(tmp_path):
    """A first amend that never reached the venue leaves nothing to judge.

    The position still carries the protection it had before the write, which
    the guard never knew; judging it against the unsent levels would
    quarantine the bot for its own failed request.
    """
    broker = _HookedBroker()
    _open_store(tmp_path, broker)
    _seed_owned_entry(broker)
    broker._wire = object()
    _set_venue(broker)
    calls = _spy_quarantine(broker)

    async def drop(_req):
        raise ExchangeConnectionError("connection lost")

    broker.on_dispatch = drop
    intent = ExitIntent(pine_id="Exit", from_entry="L", symbol="EURUSD",
                        side="sell", qty=10.0, tp_price=1.3, sl_price=1.1)
    with pytest.raises(ExchangeConnectionError):
        asyncio.run(broker.execute_exit(_envelope(intent)))
    broker.on_dispatch = None

    for _ in range(3):
        _snapshot_pass(broker)
    assert calls == []
    assert not broker._protection_guard().known(f"position:{_PID}")


def __test_unknown_first_protection_write_never_reports__(tmp_path):
    """A first amend whose outcome is unknown leaves nothing to judge either.

    The venue may never have received it; the protection it would then still
    carry was never known to the guard.
    """
    broker = _HookedBroker()
    _open_store(tmp_path, broker)
    _seed_owned_entry(broker)
    broker._wire = object()
    _set_venue(broker)
    calls = _spy_quarantine(broker)

    async def timeout(_req):
        raise OrderDispositionUnknownError(
            "cTrader bracket attach timed out; disposition unknown",
            client_order_id='c1')

    broker.on_dispatch = timeout
    intent = ExitIntent(pine_id="Exit", from_entry="L", symbol="EURUSD",
                        side="sell", qty=10.0, tp_price=1.3, sl_price=1.1)
    with pytest.raises(OrderDispositionUnknownError):
        asyncio.run(broker.execute_exit(_envelope(intent)))
    broker.on_dispatch = None

    for _ in range(3):
        _snapshot_pass(broker)
    assert calls == []
    assert not broker._protection_guard().known(f"position:{_PID}")


def _modify_with_failure(tmp_path, failure: BaseException):
    """A guarded broker whose amend from 1.1 / 1.3 to 1.15 / 1.4 failed with ``failure``."""
    broker = _HookedBroker()
    _open_store(tmp_path, broker)
    _seed_owned_entry(broker)
    broker._wire = object()
    _set_venue(broker, sl=1.1, tp=1.3)
    old = ExitIntent(pine_id="Exit", from_entry="L", symbol="EURUSD",
                     side="sell", qty=10.0, tp_price=1.3, sl_price=1.1)
    new = ExitIntent(pine_id="Exit", from_entry="L", symbol="EURUSD",
                     side="sell", qty=10.0, tp_price=1.4, sl_price=1.15)
    asyncio.run(broker.execute_exit(_envelope(old)))
    _snapshot_pass(broker)

    async def fail(_req):
        raise failure

    broker.on_dispatch = fail
    with pytest.raises(type(failure)):
        asyncio.run(broker.modify_exit(_envelope(old), _envelope(new, run_tag="cd34")))
    broker.on_dispatch = None
    return broker


def __test_refused_protection_amend_stops_being_acceptable__(tmp_path):
    """The venue refused the amend: its levels showing up later are someone else's."""
    reject = ExchangeOrderRejectedError("cTrader rejected the order (TRADING_BAD_STOPS)")
    reject.__cause__ = CTraderProtocolError('TRADING_BAD_STOPS', '')
    broker = _modify_with_failure(tmp_path, reject)
    calls = _spy_quarantine(broker)

    _snapshot_pass(broker)
    assert calls == [], "the venue still carries the bot's previous levels"
    _set_venue(broker, sl=1.15, tp=1.4)
    _snapshot_pass(broker)
    _snapshot_pass(broker)
    assert len(calls) == 1


def __test_unknown_protection_amend_stays_acceptable__(tmp_path):
    """An amend whose outcome is unknown may have landed: its levels are the bot's."""
    broker = _modify_with_failure(tmp_path, OrderDispositionUnknownError(
        "cTrader amend bracket timed out; disposition unknown", client_order_id='c1'))
    calls = _spy_quarantine(broker)

    _set_venue(broker, sl=1.15, tp=1.4)
    for _ in range(3):
        _snapshot_pass(broker)
    assert calls == []


def _overlapping_protection_writes(tmp_path, levels, answers, *, baseline=True):
    """Send one amend per ``levels`` at once; answer them in ``answers`` order.

    :param levels: ``(stop, take_profit)`` of each write, in write order.
    :param answers: ``(write index, failure or None)`` in answer order.
    :param baseline: Guard ``_PID`` from 1.1 / 1.3 before the writes;
        otherwise they are the position's first protection writes.
    :return: The broker.
    """
    broker = _HookedBroker()
    _open_store(tmp_path, broker)
    _seed_owned_entry(broker)
    broker._wire = object()
    _set_venue(broker, sl=1.1, tp=1.3)
    if baseline:
        asyncio.run(broker.execute_exit(_envelope(ExitIntent(
            pine_id="Exit", from_entry="L", symbol="EURUSD", side="sell", qty=10.0,
            tp_price=1.3, sl_price=1.1))))
        _snapshot_pass(broker)

    async def scenario():
        gates = [asyncio.Event() for _ in levels]
        failures: dict[int, BaseException | None] = {}
        arrived: list[int] = []
        all_arrived = asyncio.Event()

        async def hold(_req):
            index = len(arrived)
            arrived.append(index)
            if len(arrived) == len(levels):
                all_arrived.set()
            await gates[index].wait()
            failure = failures[index]
            if failure is not None:
                raise failure

        broker.on_dispatch = hold
        tasks = [
            asyncio.create_task(broker._write_protection(
                _oa.ProtoOAAmendPositionSLTPReq(
                    ctidTraderAccountId=999, positionId=_PID, stopLoss=stop,
                    takeProfit=take_profit),
                position_id=_PID, row_coid='c1', coid=f'w{index}', context='amend'))
            for index, (stop, take_profit) in enumerate(levels)
        ]
        await all_arrived.wait()
        for index, failure in answers:
            failures[index] = failure
            gates[index].set()
            await asyncio.gather(tasks[index], return_exceptions=True)
        broker.on_dispatch = None

    asyncio.run(scenario())
    return broker


def _refused_amend() -> ExchangeOrderRejectedError:
    reject = ExchangeOrderRejectedError("cTrader rejected the order (TRADING_BAD_STOPS)")
    reject.__cause__ = CTraderProtocolError('TRADING_BAD_STOPS', '')
    return reject


def __test_overlapping_same_level_refusals_settle_their_own_write__(tmp_path):
    """Two writes of the same levels, both refused, answered out of order.

    Each answer closes its own write, so the refused levels stop being the
    bot's at once; someone setting them later is an edit.
    """
    broker = _overlapping_protection_writes(
        tmp_path, [(1.04, 1.2), (1.04, 1.2)],
        [(1, _refused_amend()), (0, _refused_amend())])
    calls = _spy_quarantine(broker)

    _snapshot_pass(broker)
    assert calls == [], "the venue still carries the bot's previous levels"
    _set_venue(broker, sl=1.04, tp=1.2)
    _snapshot_pass(broker)
    _snapshot_pass(broker)
    assert len(calls) == 1


def _unknown_amend() -> OrderDispositionUnknownError:
    return OrderDispositionUnknownError(
        "cTrader amend bracket timed out; disposition unknown", client_order_id='c1')


@pytest.mark.parametrize('answers', [
    [(1, None), (0, 'unknown')],
    [(0, 'unknown'), (1, None)],
], ids=['second-confirmed-first', 'first-failed-first'])
def __test_unknown_first_write_keeps_an_overlapping_confirmed_write__(tmp_path, answers):
    """The position's first write fails with an unknown outcome while a second
    write of it is confirmed: the confirmed write stays guarded."""
    broker = _overlapping_protection_writes(
        tmp_path, [(1.04, 1.2), (1.03, 1.2)],
        [(index, _unknown_amend() if failure else None) for index, failure in answers],
        baseline=False)
    calls = _spy_quarantine(broker)
    assert broker._protection_guard().known(f"position:{_PID}")

    _set_venue(broker, sl=1.04, tp=1.2)
    _snapshot_pass(broker)
    _set_venue(broker, sl=1.03, tp=1.2)
    _snapshot_pass(broker)
    _snapshot_pass(broker)
    assert calls == [], "both writes are the bot's"
    _set_venue(broker, sl=1.0, tp=1.2)
    _snapshot_pass(broker)
    _snapshot_pass(broker)
    assert len(calls) == 1


def __test_overlapping_first_writes_all_unknown_leave_nothing_to_judge__(tmp_path):
    broker = _overlapping_protection_writes(
        tmp_path, [(1.04, 1.2), (1.03, 1.2)],
        [(1, _unknown_amend()), (0, _unknown_amend())], baseline=False)
    calls = _spy_quarantine(broker)

    assert not broker._protection_guard().known(f"position:{_PID}")
    for _ in range(3):
        _snapshot_pass(broker)
    assert calls == []


def __test_overlapping_writes_answered_out_of_order_never_report__(tmp_path):
    """Writes A, B, A again; the first A refused, the last A and then B accepted.

    The late answer to B, written before the last A, never outranks it: the
    venue showing B before it settles on A is the bot's own history.
    """
    broker = _overlapping_protection_writes(
        tmp_path, [(1.04, 1.2), (1.03, 1.2), (1.04, 1.2)],
        [(0, _refused_amend()), (2, None), (1, None)])
    calls = _spy_quarantine(broker)

    _set_venue(broker, sl=1.03, tp=1.2)
    _snapshot_pass(broker)
    _set_venue(broker, sl=1.04, tp=1.2)
    _snapshot_pass(broker)
    _snapshot_pass(broker)
    assert calls == []


def __test_failed_bracket_clear_keeps_the_guard__(tmp_path):
    """A clear that fails before it changed anything leaves the levels guarded."""
    broker = _guarded_broker(tmp_path)
    calls = _spy_quarantine(broker)
    _set_venue(broker, sl=1.1, tp=1.3)
    canned = broker._reconcile_res

    async def failed_read():
        raise ExchangeConnectionError("snapshot read failed")

    broker._reconcile = failed_read
    with pytest.raises(ExchangeConnectionError):
        asyncio.run(broker._clear_position_bracket(_PID, coid='clear', context='clear'))
    del broker._reconcile
    broker._reconcile_res = canned
    assert broker._protection_guard().known(f"position:{_PID}")

    _snapshot_pass(broker)
    assert calls == []
    _set_venue(broker, sl=1.0, tp=1.3)
    _snapshot_pass(broker)
    _snapshot_pass(broker)
    assert len(calls) == 1


def _closing_fill(*, order_id, closed_cents=1000, remaining_cents=0,
                  order_type=_model.ProtoOAOrderType.MARKET, deal_id=None,
                  stop_out=False, server_event=False, partial=False,
                  position_side=_model.ProtoOATradeSide.BUY):
    closing_side = (_model.ProtoOATradeSide.SELL
                    if position_side == _model.ProtoOATradeSide.BUY
                    else _model.ProtoOATradeSide.BUY)
    order = _make_order(order_id=order_id, executed=closed_cents,
                        volume=closed_cents, position_id=_PID, closing=True,
                        order_type=order_type, side=closing_side,
                        status=_model.ProtoOAOrderStatus.ORDER_STATUS_FILLED)
    if stop_out:
        order.isStopOut = True
    deal = _model.ProtoOADeal(dealId=deal_id or order_id + 1,
                              filledVolume=closed_cents, executionPrice=1.1)
    exec_type = (_model.ProtoOAExecutionType.ORDER_PARTIAL_FILL if partial
                 else _model.ProtoOAExecutionType.ORDER_FILLED)
    event = _exec_event(exec_type, order=order, deal=deal)
    if server_event:
        event.isServerEvent = True
    status = (_model.ProtoOAPositionStatus.POSITION_STATUS_OPEN if remaining_cents
              else _model.ProtoOAPositionStatus.POSITION_STATUS_CLOSED)
    event.position.CopyFrom(_model.ProtoOAPosition(
        positionId=_PID, positionStatus=status,
        tradeData=_model.ProtoOATradeData(symbolId=1, volume=remaining_cents,
                                          tradeSide=position_side),
    ))
    return event


def _owned_broker(tmp_path):
    broker = _FakeBroker(reconcile=_open_eurusd_position(position_id=_PID))
    _open_store(tmp_path, broker)
    _seed_owned_entry(broker)
    return broker


@pytest.mark.parametrize('remaining_cents', [0, 600])
def __test_manual_close_is_booked_and_reported__(tmp_path, remaining_cents):
    """A MARKET close of the bot's position nobody of the bot sent.

    The fill is booked exactly like a close of the run's position, so the
    engine sees the true size; the report follows the delivered event.
    """
    broker = _owned_broker(tmp_path)
    calls = _spy_quarantine(broker)

    out = broker._translate_exec_event(_closing_fill(
        order_id=70400000, closed_cents=1000 - remaining_cents,
        remaining_cents=remaining_cents))

    assert out is not None
    assert out.leg_type is LegType.CLOSE and out.from_entry == 'L'
    assert out.fill_qty == pytest.approx((1000 - remaining_cents) / 100)
    assert calls == [], "reported only after the stream yielded the fill"
    broker._flush_external_interventions()
    assert len(calls) == 1
    _reason, context, kind = calls[0]
    assert kind is QuarantineKind.EXTERNAL_INTERVENTION
    assert context['position_id'] == _PID and context['order_id'] == 70400000


def __test_manual_close_report_lost_with_its_process_is_replayed__(tmp_path):
    """The fill was judged external, but the process died before the report."""
    broker = _owned_broker(tmp_path)
    calls = _spy_quarantine(broker)
    assert broker._translate_exec_event(_closing_fill(order_id=70400000)) is not None
    assert calls == []
    broker.store_ctx.close()

    restarted = _FakeBroker(reconcile=_open_eurusd_position(position_id=_PID))
    _open_store(tmp_path, restarted)
    restarted_calls = _spy_quarantine(restarted)
    restarted._flush_external_interventions()
    assert len(restarted_calls) == 1
    assert restarted_calls[0][1]['order_id'] == 70400000
    restarted._flush_external_interventions()
    assert len(restarted_calls) == 1


def __test_no_venue_write_leaves_before_a_replayed_report_is_handled__(tmp_path):
    """A restarted process must not trade before the lost report is handled."""
    broker = _owned_broker(tmp_path)
    _spy_quarantine(broker)
    assert broker._translate_exec_event(_closing_fill(order_id=70400000)) is not None
    broker.store_ctx.close()

    restarted = _GatedBroker()
    restarted.venue_writes_blocked = lambda: False
    _open_store(tmp_path, restarted)
    calls = _spy_quarantine(restarted)
    req = _oa.ProtoOANewOrderReq(ctidTraderAccountId=999, symbolId=1, volume=1000)
    with pytest.raises(VenueWritesQuarantinedError):
        asyncio.run(restarted._dispatch_order(req, coid='coid-r', context='entry'))
    assert _sent_writes(restarted) == [] and calls == []

    async def start_stream():
        restarted._exec_events = asyncio.Queue()
        agen = restarted.watch_orders()
        try:
            # The close fill the dead process journaled, and no engine took,
            # is delivered first, marked as already in the restart's position.
            inherited = await asyncio.wait_for(agen.__anext__(), timeout=0.05)
            assert inherited.journaled_before_restart
            assert inherited.fill_id == '70400001'
            with pytest.raises(asyncio.TimeoutError):
                await asyncio.wait_for(agen.__anext__(), timeout=0.05)
        finally:
            await agen.aclose()

    asyncio.run(start_stream())
    assert len(calls) == 1 and calls[0][1]['order_id'] == 70400000
    with pytest.raises(OrderDispositionUnknownError):
        # The canned reconcile snapshot is no verdict on the written request.
        asyncio.run(restarted._dispatch_order(req, coid='coid-r', context='entry'))
    assert _sent_writes(restarted) == [req]


def __test_manual_close_report_follows_the_fill_through_watch_orders__(tmp_path):
    """The fill leaves the stream first, then the report: ``stop`` without a
    wired quarantine sink raises the fail-safe signal the engine latches the
    external-intervention quarantine on."""
    broker = _owned_broker(tmp_path)
    broker.on_unexpected_cancel = 'stop'
    broker.quarantine_sink = None

    async def run():
        broker._exec_events = asyncio.Queue()
        broker._exec_events.put_nowait(_closing_fill(order_id=70400000))
        agen = broker.watch_orders()
        try:
            first = await asyncio.wait_for(agen.__anext__(), timeout=5.0)
            with pytest.raises(UnexpectedCancelError):
                await asyncio.wait_for(agen.__anext__(), timeout=5.0)
            return first
        finally:
            await agen.aclose()

    event = asyncio.run(run())
    assert event.leg_type is LegType.CLOSE and event.fill_qty == 10.0


@pytest.mark.parametrize('kind', ['sltp', 'stop_out', 'server_event'])
def __test_venue_closes_are_never_reported__(tmp_path, kind):
    broker = _owned_broker(tmp_path)
    calls = _spy_quarantine(broker)

    out = broker._translate_exec_event(_closing_fill(
        order_id=70400000,
        order_type=(_model.ProtoOAOrderType.STOP_LOSS_TAKE_PROFIT if kind == 'sltp'
                    else _model.ProtoOAOrderType.MARKET),
        stop_out=kind == 'stop_out', server_event=kind == 'server_event'))
    broker._flush_external_interventions()

    assert out is not None and out.leg_type is LegType.CLOSE
    assert calls == []


def _close(broker, qty=10.0):
    intent = CloseIntent(pine_id="L", symbol="EURUSD", side="sell", qty=qty)
    return asyncio.run(broker.execute_close(_envelope(intent)))


def _released(broker) -> list:
    """The events of the close fills an own close's answer released, in order."""
    events = list(broker._released_close_events)
    broker._released_close_events.clear()
    return events


def __test_own_close_correlated_by_order_id_is_not_reported__(tmp_path):
    broker = _owned_broker(tmp_path)
    calls = _spy_quarantine(broker)
    broker._canned_event = _exec_event(
        _model.ProtoOAExecutionType.ORDER_ACCEPTED,
        order=_make_order(order_id=888, position_id=_PID, closing=True))
    _close(broker)

    out = broker._translate_exec_event(_closing_fill(order_id=888))
    broker._flush_external_interventions()

    assert out is not None and out.leg_type is LegType.CLOSE
    assert calls == []
    assert broker._own_closes == []


def __test_own_close_fill_before_the_response_is_not_reported__(tmp_path):
    """The fill push can overtake the close response that names its order."""
    broker = _HookedBroker(reconcile=_open_eurusd_position(position_id=_PID))
    _open_store(tmp_path, broker)
    _seed_owned_entry(broker)
    calls = _spy_quarantine(broker)
    seen: list = []

    async def fill_overtakes_response(_req):
        seen.append(broker._translate_exec_event(_closing_fill(
            order_id=889, closed_cents=400, remaining_cents=600, partial=True)))

    broker.on_dispatch = fill_overtakes_response
    broker._canned_event = _exec_event(
        _model.ProtoOAExecutionType.ORDER_ACCEPTED,
        order=_make_order(order_id=889, position_id=_PID, closing=True))
    _close(broker)
    broker.on_dispatch = None
    assert seen == [None], "held until the close is answered"
    seen = _released(broker)
    seen.append(broker._translate_exec_event(_closing_fill(
        order_id=889, closed_cents=1000, deal_id=9001)))
    broker._flush_external_interventions()

    assert len(seen) == 2
    assert all(out is not None and out.leg_type is LegType.CLOSE for out in seen)
    assert calls == []
    assert broker._own_closes == []


_LEG_COID = f"pc:{_PID}"


def _send_close(broker, path: str) -> str:
    """Send the run's close of ``_PID`` by ``path``; returns the coid it went under."""
    if path == 'close_leg':
        asyncio.run(broker.close_leg("EURUSD", str(_PID), 1000, _LEG_COID))
        return _LEG_COID
    _close(broker)
    coid = broker._own_close_history[-1].coid
    assert coid
    return coid


@pytest.mark.parametrize('path', ['close_leg', 'execute_close'])
def __test_own_close_fill_carries_the_close_s_client_order_id__(tmp_path, path):
    """The close request carries no client order id: its fill names the one
    the close was sent under, in this process and after a restart."""
    broker = _owned_broker(tmp_path)
    broker._canned_event = _exec_event(
        _model.ProtoOAExecutionType.ORDER_ACCEPTED,
        order=_make_order(order_id=888, position_id=_PID, closing=True))
    coid = _send_close(broker, path)

    out = broker._translate_exec_event(_closing_fill(
        order_id=888, closed_cents=400, remaining_cents=600, partial=True))
    assert out is not None and out.leg_type is LegType.CLOSE
    assert out.order.client_order_id == coid
    broker.store_ctx.close()

    restarted = _FakeBroker(reconcile=_open_eurusd_position(position_id=_PID))
    _open_store(tmp_path, restarted)
    late = restarted._translate_exec_event(_closing_fill(
        order_id=888, closed_cents=600, deal_id=9001))
    assert late is not None and late.leg_type is LegType.CLOSE
    assert late.order.client_order_id == coid
    foreign = restarted._translate_exec_event(_closing_fill(
        order_id=70400000, closed_cents=100, deal_id=9002))
    assert foreign is None or foreign.order.client_order_id is None


@pytest.mark.parametrize('answer_order', [889, 900], ids=['own', 'other'])
def __test_held_close_fill_takes_the_client_order_id_its_answer_proves__(
        tmp_path, answer_order):
    """A fill taken for a close in flight carries no client order id until the
    answer proves the close's order is the fill's: the close's own id then,
    none when the answer names another order."""
    broker = _HookedBroker(reconcile=_open_eurusd_position(position_id=_PID))
    _open_store(tmp_path, broker)
    _seed_owned_entry(broker)
    seen: list = []

    async def fill_overtakes_response(_req):
        seen.append(broker._own_close_fill_coid(889, _PID) is None)
        seen.append(broker._translate_exec_event(_closing_fill(
            order_id=889, closed_cents=400, remaining_cents=600, partial=True)))

    broker.on_dispatch = fill_overtakes_response
    broker._canned_event = _exec_event(
        _model.ProtoOAExecutionType.ORDER_ACCEPTED,
        order=_make_order(order_id=answer_order, position_id=_PID, closing=True))
    asyncio.run(broker.close_leg("EURUSD", str(_PID), 1000, _LEG_COID))
    broker.on_dispatch = None
    assert seen == [True, None], "held until the close is answered"
    released = _released(broker)
    assert len(released) == 1
    expected = _LEG_COID if answer_order == 889 else None
    assert released[0].order.client_order_id == expected
    record = __test_helper_delivery_records(broker).get(f"fill:{released[0].fill_id}")
    assert record is not None and record['order']['client_order_id'] == expected


@pytest.mark.parametrize('answer_order', [889, 900], ids=['own', 'other'])
def __test_held_close_fill_replayed_after_restart_takes_the_proven_client_order_id__(
        tmp_path, monkeypatch, answer_order):
    """The process stops after the close's answer journaled its order id and
    before the held fill was released: the restarted process delivers the
    fill again with the id the journal proves (the close's own when the venue
    named its order the fill's, none when another order filled it)."""
    broker = _HookedBroker(reconcile=_open_eurusd_position(position_id=_PID))
    _open_store(tmp_path, broker)
    _seed_owned_entry(broker)
    held: list = []

    async def fill_overtakes_response(_req):
        held.append(broker._translate_exec_event(_closing_fill(
            order_id=889, closed_cents=400, remaining_cents=600, partial=True)))

    broker.on_dispatch = fill_overtakes_response
    monkeypatch.setattr(broker, '_release_held_claims', lambda *_args, **_kwargs: None)
    broker._canned_event = _exec_event(
        _model.ProtoOAExecutionType.ORDER_ACCEPTED,
        order=_make_order(order_id=answer_order, position_id=_PID, closing=True))
    asyncio.run(broker.close_leg("EURUSD", str(_PID), 1000, _LEG_COID))
    assert held == [None], "held until the close is answered"
    records = __test_helper_delivery_records(broker)
    assert [record['order']['client_order_id'] for record in records.values()] == [None]
    broker.store_ctx.close()

    restarted = _FakeBroker(reconcile=_open_eurusd_position(position_id=_PID))
    _open_store(tmp_path, restarted)
    replayed = [event for event in restarted._take_inherited_deliveries()
                if event.event_type in ('filled', 'partial')]
    assert len(replayed) == 1 and replayed[0].journaled_before_restart
    assert replayed[0].leg_type is LegType.CLOSE
    assert replayed[0].order.client_order_id == (_LEG_COID if answer_order == 889 else None)


def __test_recovered_close_fill_carries_the_close_s_client_order_id__(tmp_path):
    """A closing deal the history recovers names the run's close whose order
    the venue named the deal's, also in a restarted process; a deal of
    another order gets none."""
    broker = _owned_broker(tmp_path)
    broker._settle_own_close(
        broker._open_own_close(_PID, 10.0, coid=_LEG_COID, volume_cents=1000), 888)
    row = broker.store_ctx.get_order('c1')
    own = _PositionDeal(deal_id=5001, order_id=888, executed_ms=1_700_000_000_000,
                        filled=1000, closed=1000, side='sell', price=1.1, fee=0.0)
    other = replace(own, deal_id=5002, order_id=70400000)
    broker.store_ctx.close()

    restarted = _FakeBroker(reconcile=_open_eurusd_position(position_id=_PID))
    _open_store(tmp_path, restarted)
    event = restarted._recovered_close_event(row, own, 1000, from_entry='L')
    assert event.order.client_order_id == _LEG_COID
    assert restarted._recovered_close_event(
        row, other, 1000, from_entry='L').order.client_order_id is None


def __test_own_close_with_unknown_outcome_claims_its_fill__(tmp_path):
    broker = _owned_broker(tmp_path)
    calls = _spy_quarantine(broker)
    broker._raise_on_dispatch = OrderDispositionUnknownError(
        "timed out", client_order_id="x")
    with pytest.raises(OrderDispositionUnknownError):
        _close(broker)
    broker._raise_on_dispatch = None

    broker._translate_exec_event(_closing_fill(order_id=890))
    broker._flush_external_interventions()

    assert calls == []


def __test_rejected_own_close_does_not_mask_a_manual_close__(tmp_path):
    broker = _owned_broker(tmp_path)
    calls = _spy_quarantine(broker)
    broker._raise_on_dispatch = _position_locked_reject()
    with pytest.raises(OrderSkippedByPlugin):
        _close(broker)
    broker._raise_on_dispatch = None

    broker._translate_exec_event(_closing_fill(order_id=891))
    broker._flush_external_interventions()

    assert len(calls) == 1


def __test_manual_close_after_an_own_partial_close_is_reported__(tmp_path):
    """Regression: one own close must not make every later close look own."""
    broker = _owned_broker(tmp_path)
    calls = _spy_quarantine(broker)
    broker._canned_event = _exec_event(
        _model.ProtoOAExecutionType.ORDER_ACCEPTED,
        order=_make_order(order_id=888, position_id=_PID, closing=True))
    _close(broker, qty=4.0)
    broker._translate_exec_event(_closing_fill(
        order_id=888, closed_cents=400, remaining_cents=600))
    broker._flush_external_interventions()
    assert calls == []

    out = broker._translate_exec_event(_closing_fill(
        order_id=70400000, closed_cents=600))
    broker._flush_external_interventions()

    assert out is not None and out.leg_type is LegType.CLOSE
    assert len(calls) == 1


def __test_close_by_an_own_entry_order_is_not_reported__(tmp_path):
    """A netting reversal entry closing the position echoes our coid."""
    broker = _owned_broker(tmp_path)
    calls = _spy_quarantine(broker)
    create_entry_order_row(
        broker.store_ctx, coid='rev', symbol='EURUSD', side='sell', qty=20.0,
        intent_key='S', pine_entry_id='S',
        kind=ENTRY_KIND_POSITION, order_type='market',
    )
    fill = _closing_fill(order_id=70500000)
    fill.order.clientOrderId = 'rev'

    broker._translate_exec_event(fill)
    broker._flush_external_interventions()

    assert calls == []


def __test_pyramid_exits_persist_on_one_row_across_a_restart__(tmp_path):
    """Exits of two pyramid entries write one netted position's protection.

    The levels must live on one row: a stale copy on the first entry's row
    would be restored after a restart and flag the current levels as edited.
    """
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    _seed_owned_entry(broker, coid='c1', pine_id='L1')
    _seed_owned_entry(broker, coid='c2', pine_id='L2', order_id='70211175')
    _set_venue(broker)
    for from_entry, sl in (('L1', 1.1), ('L2', 1.12)):
        intent = ExitIntent(pine_id="Exit", from_entry=from_entry, symbol="EURUSD",
                            side="sell", qty=10.0, tp_price=1.3, sl_price=sl)
        asyncio.run(broker.execute_exit(_envelope(intent)))

    restarted = _FakeBroker()
    restarted.store_ctx = broker.store_ctx
    restarted._wire = object()
    calls = _spy_quarantine(restarted)
    _set_venue(restarted, sl=1.12, tp=1.3)
    for _ in range(3):
        _snapshot_pass(restarted)

    assert calls == []


def __test_bracket_removal_the_bot_s_own_add_fill_is_the_first_to_show_is_reported__(
        tmp_path):
    """The bot's bracket is gone and the first view showing it is the bot's own
    add fill. An add fill leaves the protection as it was and no own write
    explains the bare view, so someone else removed the bracket: the view is
    judged, not accepted as the bot's, and the snapshot confirming it
    reports."""
    broker = _guarded_broker(tmp_path)
    calls = _spy_quarantine(broker)
    order = _make_order(order_id=70211174, executed=1000, position_id=_PID,
                        status=_model.ProtoOAOrderStatus.ORDER_STATUS_FILLED)
    fill = _exec_event(_model.ProtoOAExecutionType.ORDER_FILLED, order=order,
                       deal=_model.ProtoOADeal(dealId=5150, filledVolume=1000,
                                               executionPrice=1.2))
    fill.position.CopyFrom(_protected_position(volume=2000))
    broker.store_ctx.upsert_order('c1', filled_qty=0.0)

    out = broker._translate_exec_event(fill)
    _set_venue(broker, volume=2000)
    for _ in range(3):
        _snapshot_pass(broker)

    assert out is not None and out.leg_type is LegType.ENTRY
    assert len(calls) == 1
    assert calls[0][1]['expected'][:2] == [pytest.approx(1.1), pytest.approx(1.3)]
    assert calls[0][1]['observed'] == [None, None, False, None]
    assert _store_events(broker, 'ctrader_fill_protection_unexplained') == []


def _stale_own_fill_view(broker) -> None:
    """A reconcile pass read the position bare before the bot's last protection
    write and booked an own fill on it."""
    asyncio.run(broker._observe_protection_snapshot(
        {_PID: _protected_position()}, read_started_at=time.time() - 5.0,
        filled_positions={_PID}))


def __test_own_fill_view_read_before_an_own_protection_write_is_not_accepted__(tmp_path):
    """The pass read the position bare, the engine attached the bracket while
    the pass went on, then the pass reached the stale view: it is not the
    bot's, so someone removing the stop later is reported."""
    broker = _guarded_broker(tmp_path, sl=1.1, tp=None)
    calls = _spy_quarantine(broker)
    _stale_own_fill_view(broker)

    _set_venue(broker, sl=1.1)
    for _ in range(2):
        _snapshot_pass(broker)
    assert calls == []

    _set_venue(broker)
    for _ in range(3):
        _snapshot_pass(broker)
    assert len(calls) == 1


@pytest.mark.parametrize('pushes', [0, 2])
def __test_own_fill_view_read_before_an_own_protection_write_is_taken_from_the_next_read__(
        tmp_path, pushes):
    """What the fill did to the protection is the bot's: the first view read
    after the bot's write stands in for the stale one, and pushes showing it
    before that read are not judged."""
    broker = _guarded_broker(tmp_path, sl=1.1, tp=None)
    calls = _spy_quarantine(broker)
    _stale_own_fill_view(broker)

    for _ in range(pushes):
        broker._translate_exec_event(_replaced_push(sl=1.1, tp=1.3))
    _set_venue(broker, sl=1.1, tp=1.3)
    for _ in range(3):
        _snapshot_pass(broker)
        broker._translate_exec_event(_replaced_push(sl=1.1, tp=1.3))

    assert calls == []


def __test_stale_own_fill_view_never_makes_a_possibly_landed_protection_bare__(tmp_path):
    """The bot's stop write got no answer, so the guard knows nothing; a fill
    view read before that write does not prove the position bare, and the
    stop that landed firing later is the bot's."""
    broker = _owned_broker(tmp_path)
    broker._wire = object()
    _set_venue(broker)
    broker._raise_on_dispatch = _unknown_amend()
    with pytest.raises(OrderDispositionUnknownError):
        asyncio.run(broker.execute_exit(_envelope(ExitIntent(
            pine_id="Exit", from_entry="L", symbol="EURUSD", side="sell", qty=10.0,
            sl_price=1.08))))
    broker._raise_on_dispatch = None
    calls = _spy_quarantine(broker)
    _stale_own_fill_view(broker)

    _set_venue(broker, sl=1.08)
    _snapshot_pass(broker)
    broker._translate_exec_event(_sltp_fill(stop=1.08))
    broker._flush_external_interventions()

    assert calls == []


@pytest.mark.parametrize('position', ['bare', 'guarded'])
def __test_protection_change_seen_before_the_bot_s_own_add_fill_is_reported__(
        tmp_path, position):
    """Someone adds a stop to the bot's bare position, or moves the bot's stop;
    the bot's own add fills before a second view. The bot sends no protection
    with its orders, so the add does not explain the change the venue showed
    before it: the fill's view is the second observation of an edit."""
    if position == 'bare':
        broker = _opened_bare(tmp_path)
        _snapshot_pass(broker)
        foreign = {'sl': 1.0}
    else:
        broker = _guarded_broker(tmp_path)
        _set_venue(broker, sl=1.1, tp=1.3)
        _snapshot_pass(broker)
        foreign = {'sl': 1.0, 'tp': 1.3}
    calls = _spy_quarantine(broker)
    broker._translate_exec_event(_replaced_push(**foreign))
    assert calls == []

    _own_second_entry_fill(broker, **foreign)

    assert len(calls) == 1
    assert calls[0][1]['observed'][0] == pytest.approx(1.0)
    assert _store_events(broker, 'ctrader_fill_protection_unexplained') == []


def __test_stale_own_fill_view_never_hides_a_later_removal_of_the_bot_s_bracket__(tmp_path):
    """An own add fill's view predates the bot's bracket: the view proves
    nothing, and once the venue was seen carrying the bracket for two
    snapshots the view is dropped, so someone removing the bracket much later
    is reported."""
    broker = _guarded_broker(tmp_path)
    _set_venue(broker, sl=1.1, tp=1.3)
    _snapshot_pass(broker)
    calls = _spy_quarantine(broker)
    _own_second_entry_fill(broker)

    _set_venue(broker, volume=2000, sl=1.1, tp=1.3)
    for _ in range(5):
        _snapshot_pass(broker)
    assert calls == []

    _set_venue(broker, volume=2000)
    for _ in range(3):
        _snapshot_pass(broker)
    assert len(calls) == 1
    assert calls[0][1]['observed'] == [None, None, False, None]


def __test_stale_own_fill_view_of_an_earlier_own_bracket_is_no_edit__(tmp_path):
    """The bot moved its stop; a fill that executed before the move shows the
    old stop. That is the bot's own earlier level: no ERROR, no report, and it
    stops being acceptable once the venue showed the new stop."""
    broker = _guarded_broker(tmp_path, sl=1.1, tp=None)
    _set_venue(broker, sl=1.1)
    _snapshot_pass(broker)
    asyncio.run(broker.execute_exit(_envelope(ExitIntent(
        pine_id="Exit", from_entry="L", symbol="EURUSD", side="sell", qty=10.0,
        sl_price=1.12))))
    _set_venue(broker, sl=1.12)
    _snapshot_pass(broker)
    calls = _spy_quarantine(broker)

    _own_second_entry_fill(broker, sl=1.1)
    _set_venue(broker, volume=2000, sl=1.12)
    for _ in range(3):
        _snapshot_pass(broker)
    assert calls == []
    assert _store_events(broker, 'ctrader_fill_protection_unexplained') == []

    _set_venue(broker, volume=2000, sl=1.1)
    for _ in range(2):
        _snapshot_pass(broker)
    assert len(calls) == 1


def __test_protection_a_reducing_own_fill_changed_is_accepted_with_an_audit__(tmp_path):
    """On a NETTING account the bot's own opposite entry reduced its position,
    and the venue showed the position without its bracket, possibly before
    the fill event arrived. Whether the venue dropped the bracket with the
    bot's fill is not measured: nothing is reported, the ERROR and the audit
    event record it, and the venue's levels are the bot's from then on."""
    broker = _guarded_broker(tmp_path)
    broker.store_ctx.upsert_order('c1', qty=20.0, filled_qty=20.0)
    _set_venue(broker, volume=2000, sl=1.1, tp=1.3)
    _snapshot_pass(broker)
    calls = _spy_quarantine(broker)
    broker._translate_exec_event(_replaced_push(volume=2000))

    _own_second_entry_fill(broker, volume=1000, closed_cents=1000)
    _set_venue(broker, volume=1000)
    for _ in range(3):
        _snapshot_pass(broker)

    assert calls == []
    audits = _store_events(broker, 'ctrader_fill_protection_unexplained')
    assert len(audits) == 1 and audits[0]['may_have_changed'] is True

    _set_venue(broker, volume=1000, sl=1.0)
    for _ in range(2):
        _snapshot_pass(broker)
    assert len(calls) == 1


# === NETTING: only the bot's share of a merged position is the bot's ======

def _store_events(broker, kind) -> list:
    return list(broker.store_ctx.iter_events_by_kind_since(kind, 0))


def _retired(broker, coid='c1') -> float:
    return (broker.store_ctx.get_order(coid).extras or {}).get('journal_exposure_retired', 0.0)


def __test_netting_close_of_only_another_party_s_exposure_is_ignored__(tmp_path):
    """The bot holds 10 of a 15-unit merged position; someone closes 5 and
    leaves 10: the bot's share is intact, so nothing is booked or reported."""
    broker = _owned_broker(tmp_path)
    calls = _spy_quarantine(broker)

    out = broker._translate_exec_event(_closing_fill(
        order_id=70400000, closed_cents=500, remaining_cents=1000))
    broker._flush_external_interventions()

    assert out is None
    assert calls == []
    assert _retired(broker) == 0.0
    assert broker.store_ctx.get_order('c1').closed_ts_ms is None
    assert _ignored_external(broker)[-1]['reason'] == 'foreign_exposure_only'


def __test_netting_close_below_the_share_books_and_reports_the_shortfall__(tmp_path):
    """Someone closes 10 of a 15-unit merged position the bot holds 10 of:
    5 of the bot's share went, booked and reported."""
    broker = _owned_broker(tmp_path)
    calls = _spy_quarantine(broker)

    out = broker._translate_exec_event(_closing_fill(
        order_id=70400000, closed_cents=1000, remaining_cents=500))
    broker._flush_external_interventions()

    assert out is not None and out.fill_qty == pytest.approx(5.0)
    assert _retired(broker) == pytest.approx(5.0)
    assert len(calls) == 1
    context = calls[0][1]
    assert context['booked_qty'] == pytest.approx(5.0)
    assert context['share'] == pytest.approx(10.0)
    assert context['venue_after'] == pytest.approx(5.0)


def __test_netting_venue_stop_on_a_merged_position_books_the_bot_s_share__(tmp_path):
    broker = _owned_broker(tmp_path)
    calls = _spy_quarantine(broker)

    out = broker._translate_exec_event(_closing_fill(
        order_id=70400000, closed_cents=1500,
        order_type=_model.ProtoOAOrderType.STOP_LOSS_TAKE_PROFIT))
    broker._flush_external_interventions()

    assert out is not None and out.fill_qty == pytest.approx(10.0)
    assert broker.store_ctx.get_order('c1').closed_ts_ms is not None
    assert calls == []


def __test_netting_full_share_own_close_leaves_the_remainder_to_its_owner__(tmp_path):
    """The bot closes its whole share of a merged position someone else still
    holds part of; their later close of the remainder is theirs alone."""
    broker = _owned_broker(tmp_path)
    calls = _spy_quarantine(broker)
    broker._canned_event = _exec_event(
        _model.ProtoOAExecutionType.ORDER_ACCEPTED,
        order=_make_order(order_id=888, position_id=_PID, closing=True))
    _close(broker, qty=15.0)

    own = broker._translate_exec_event(_closing_fill(
        order_id=888, closed_cents=1500, remaining_cents=500))
    assert own is not None and own.fill_qty == pytest.approx(10.0)
    assert _retired(broker) == pytest.approx(10.0)
    assert _PID not in broker._close_dispatch_pine_by_position

    foreign = broker._translate_exec_event(_closing_fill(
        order_id=70400000, closed_cents=500))
    broker._flush_external_interventions()

    assert foreign is None
    assert calls == []
    assert broker.store_ctx.get_order('c1').closed_ts_ms is not None


def __test_netting_opposite_order_of_someone_else_is_a_close_of_the_bot__(tmp_path):
    """An opposite market order that is not a closing order still closes the
    merged position: it is attributed, booked by its closed volume, reported."""
    broker = _owned_broker(tmp_path)
    calls = _spy_quarantine(broker)
    order = _make_order(order_id=70450000, executed=1500, volume=1500,
                        side=_model.ProtoOATradeSide.SELL, position_id=_PID,
                        status=_model.ProtoOAOrderStatus.ORDER_STATUS_FILLED)
    deal = _model.ProtoOADeal(
        dealId=70450001, filledVolume=1500, executionPrice=1.1,
        closePositionDetail=_model.ProtoOAClosePositionDetail(closedVolume=1000))
    event = _exec_event(_model.ProtoOAExecutionType.ORDER_FILLED, order=order, deal=deal)
    event.position.CopyFrom(_model.ProtoOAPosition(
        positionId=_PID, positionStatus=_model.ProtoOAPositionStatus.POSITION_STATUS_OPEN,
        tradeData=_model.ProtoOATradeData(symbolId=1, volume=500,
                                          tradeSide=_model.ProtoOATradeSide.SELL)))

    out = broker._translate_exec_event(event)
    broker._flush_external_interventions()

    assert out is not None and out.leg_type is LegType.CLOSE
    assert out.fill_qty == pytest.approx(10.0)
    assert broker.store_ctx.get_order('c1').closed_ts_ms is not None
    assert len(calls) == 1


def __test_netting_share_counts_an_own_fill_only_from_its_execution__(tmp_path):
    """The journal counts the bot's add from its dispatch answer before an
    earlier foreign close is translated; that close is judged against the
    share the bot held when it executed."""
    broker = _owned_broker(tmp_path)
    calls = _spy_quarantine(broker)
    broker._canned_event = _exec_event(
        _model.ProtoOAExecutionType.ORDER_FILLED,
        order=_make_order(order_id=70211180, executed=1000, volume=1000, position_id=_PID,
                          status=_model.ProtoOAOrderStatus.ORDER_STATUS_FILLED),
        deal=_model.ProtoOADeal(dealId=70211181, filledVolume=1000, executionPrice=1.1,
                                executionTimestamp=2_000))
    asyncio.run(broker.execute_entry(_envelope(EntryIntent(
        pine_id="L2", symbol="EURUSD", side="buy", qty=10.0,
        order_type=OrderType.MARKET))))
    assert broker._own_share(_PID) == pytest.approx(20.0)

    foreign = _closing_fill(order_id=70400000, closed_cents=1000, remaining_cents=500)
    foreign.deal.executionTimestamp = 1_000
    out = broker._translate_exec_event(foreign)
    broker._flush_external_interventions()

    assert out is not None and out.fill_qty == pytest.approx(5.0)
    assert calls[0][1]['booked_qty'] == pytest.approx(5.0)


def __test_netting_share_takes_off_an_own_close_executed_first__(tmp_path):
    """The bot's own close executed before a foreign close but is translated
    after it: the foreign close is judged against the reduced share."""
    broker = _owned_broker(tmp_path)
    calls = _spy_quarantine(broker)
    own_order = _make_order(order_id=888, executed=500, volume=500, position_id=_PID,
                            closing=True,
                            status=_model.ProtoOAOrderStatus.ORDER_STATUS_FILLED)
    own_deal = _model.ProtoOADeal(
        dealId=8881, filledVolume=500, executionPrice=1.1, executionTimestamp=1_000,
        closePositionDetail=_model.ProtoOAClosePositionDetail(closedVolume=500))
    broker._canned_event = _exec_event(
        _model.ProtoOAExecutionType.ORDER_FILLED, order=own_order, deal=own_deal)
    broker._canned_event.position.CopyFrom(_protected_position(volume=1500))
    _close(broker, qty=5.0)

    foreign = _closing_fill(order_id=70400000, closed_cents=1000, remaining_cents=500)
    foreign.deal.executionTimestamp = 2_000
    assert broker._translate_exec_event(foreign) is None
    own = broker._translate_exec_event(broker._canned_event)
    broker._flush_external_interventions()

    assert own is not None and own.fill_qty == pytest.approx(5.0)
    assert calls == []
    assert broker._own_share(_PID) == pytest.approx(5.0)


def _entry_answer(*, executed_ms=None, side=_model.ProtoOATradeSide.BUY):
    """The venue's answer to an own MARKET entry of 10 that filled on ``_PID``."""
    deal = _model.ProtoOADeal(dealId=81000001, filledVolume=1000, executionPrice=1.2)
    if executed_ms is not None:
        deal.executionTimestamp = executed_ms
    return _exec_event(
        _model.ProtoOAExecutionType.ORDER_FILLED,
        order=_make_order(order_id=81000000, executed=1000, price=1.2, position_id=_PID,
                          side=side, status=_model.ProtoOAOrderStatus.ORDER_STATUS_FILLED),
        deal=deal)


def _refused_entry() -> ExchangeOrderRejectedError:
    reject = ExchangeOrderRejectedError("cTrader rejected the order (TRADING_DISABLED)")
    reject.__cause__ = CTraderProtocolError('TRADING_DISABLED', '')
    return reject


def _close_during_entry(tmp_path, *, close, side, answer=None, failure=None,
                        order_type=OrderType.MARKET):
    """Translate ``close`` while an own NETTING entry of 10 is in flight."""
    broker = _HookedBroker(reconcile=_open_eurusd_position(position_id=_PID))
    _open_store(tmp_path, broker)
    _seed_owned_entry(broker)
    calls = _spy_quarantine(broker)
    seen: list = []

    async def close_in_flight(_req):
        seen.append(broker._translate_exec_event(close))

    broker.on_dispatch = close_in_flight
    broker._canned_event = answer
    broker._raise_on_dispatch = failure
    try:
        asyncio.run(broker.execute_entry(_envelope(EntryIntent(
            pine_id="E", symbol="EURUSD", side=side, qty=10.0, order_type=order_type,
            limit=1.3 if order_type is OrderType.LIMIT else None))))
    except (OrderDispositionUnknownError, ExchangeOrderRejectedError):
        pass
    broker._flush_external_interventions()
    return broker, seen[0], calls


def _foreign_close(*, closed_cents, remaining_cents, executed_ms=2_000):
    fill = _closing_fill(order_id=70400000, closed_cents=closed_cents,
                         remaining_cents=remaining_cents)
    fill.deal.executionTimestamp = executed_ms
    return fill


@pytest.mark.parametrize('answer, failure, reported, ambiguous', [
    # The add had not executed when the venue answered.
    (None, None, False, False),
    # The add executed on the position before the close: the bot held 20.
    (_entry_answer(executed_ms=1_000), None, True, False),
    # The add executed after the close.
    (_entry_answer(executed_ms=3_000), None, False, False),
    # The add's fill carries no time: the order against the close is unknown.
    (_entry_answer(), None, False, True),
    # The add may have landed: its effect is unknown.
    (None, OrderDispositionUnknownError("entry timed out", client_order_id="x"), False, True),
    # The add was provably refused.
    (None, _refused_entry(), False, False),
])
def __test_netting_close_during_an_own_add_is_judged_on_the_add_s_answer__(
        tmp_path, answer, failure, reported, ambiguous):
    """The bot's add may already have executed when another party closed 5 of
    the merged position and left 10: the close took the bot's share only if
    the add came first. The verdict waits for the add's answer; while the
    evidence still cannot decide, an ERROR and an audit event, no report."""
    broker, out, calls = _close_during_entry(
        tmp_path, close=_foreign_close(closed_cents=500, remaining_cents=1000),
        side="buy", answer=answer, failure=failure)

    assert out is None, "booked as if the add came later: nothing of the bot's 10 was taken"
    assert len(calls) == (1 if reported else 0)
    audits = _store_events(broker, 'ctrader_close_share_ambiguous')
    assert len(audits) == (1 if ambiguous else 0)
    if ambiguous:
        assert audits[0]['high'] == pytest.approx(5.0)
    assert broker._held_close_verdicts == []


def _own_add_fill(*, executed_cents, deal_id, filled_cents, venue_cents, partial):
    """A fill of the bot's NETTING add of 10 on ``_PID``, executed at 1_000."""
    order = _make_order(order_id=81000000, executed=executed_cents, price=1.2,
                        position_id=_PID)
    deal = _model.ProtoOADeal(dealId=deal_id, filledVolume=filled_cents, executionPrice=1.2,
                              executionTimestamp=1_000)
    event = _exec_event(_model.ProtoOAExecutionType.ORDER_PARTIAL_FILL if partial
                        else _model.ProtoOAExecutionType.ORDER_FILLED, order=order, deal=deal)
    event.position.CopyFrom(_model.ProtoOAPosition(
        positionId=_PID, positionStatus=_model.ProtoOAPositionStatus.POSITION_STATUS_OPEN,
        tradeData=_model.ProtoOATradeData(symbolId=1, volume=venue_cents,
                                          tradeSide=_model.ProtoOATradeSide.BUY)))
    return event


@pytest.mark.parametrize('pushed_cents, answer_cents, closed_cents, venue_after, share', [
    # The whole add was pushed before its answer (bot 20, other party 5): the
    # other party closed its own 5, and the answer repeats the pushed deal.
    (1000, 1000, 500, 2000, None),
    # 4 of the add pushed, the rest executed too (bot 20): closing 4 of the
    # other party's 5 left the bot's 20.
    (400, 1000, 400, 2100, None),
    # 4 pushed, the answer shows 7 executed in all (bot 17): closing 6 left
    # 16, one unit of the bot's share.
    (400, 700, 600, 1600, 17.0),
])
def __test_netting_add_fill_pushed_before_its_answer_is_counted_once__(
        tmp_path, pushed_cents, answer_cents, closed_cents, venue_after, share):
    """Bot 10 + other party 5. The bot's add of 10 executes before another
    party's close, and its fill push overtakes the dispatch answer: the journal
    counts the pushed part already, so the close is judged against it once,
    never again from the answer."""
    broker = _merged_broker(tmp_path, venue_cents=1500, share=10.0)
    calls = _spy_quarantine(broker)
    venue_before = 1500 + answer_cents

    async def push_and_close_in_flight(req):
        push = _own_add_fill(executed_cents=pushed_cents, deal_id=81000001,
                             filled_cents=pushed_cents, venue_cents=1500 + pushed_cents,
                             partial=pushed_cents < 1000)
        push.order.clientOrderId = req.clientOrderId
        broker._translate_exec_event(push)
        broker._translate_exec_event(_foreign_close(
            closed_cents=closed_cents, remaining_cents=venue_before - closed_cents))

    broker.on_dispatch = push_and_close_in_flight
    answer_deal = 81000001 if answer_cents == pushed_cents else 81000002
    broker._canned_event = _own_add_fill(
        executed_cents=answer_cents, deal_id=answer_deal,
        filled_cents=answer_cents - (0 if answer_deal == 81000001 else pushed_cents),
        venue_cents=venue_before, partial=answer_cents < 1000)
    assert venue_before - closed_cents == venue_after
    asyncio.run(broker.execute_entry(_envelope(EntryIntent(
        pine_id="E", symbol="EURUSD", side="buy", qty=10.0, order_type=OrderType.MARKET))))
    broker._flush_external_interventions()

    assert broker._held_close_verdicts == []
    assert _store_events(broker, 'ctrader_close_share_ambiguous') == []
    if share is None:
        assert calls == []
    else:
        assert len(calls) == 1
        assert calls[0][1]['share'] == pytest.approx(share)


@pytest.mark.parametrize('order_type', [OrderType.LIMIT, OrderType.MARKET])
def __test_netting_own_sl_during_an_opposite_entry_books_the_whole_share__(
        tmp_path, order_type):
    """The bot's own SL closes its whole position while an opposite own entry
    is in flight. The close is booked as if the entry came later, so the
    engine never ends below the venue; the row is retired."""
    sl = _closing_fill(order_id=70600000, closed_cents=1000, remaining_cents=0,
                       order_type=_model.ProtoOAOrderType.STOP_LOSS_TAKE_PROFIT)
    broker, out, calls = _close_during_entry(tmp_path, close=sl, side="sell",
                                             order_type=order_type)

    assert out is not None and out.leg_type is LegType.CLOSE
    assert out.fill_qty == pytest.approx(10.0)
    assert broker.store_ctx.get_order('c1').closed_ts_ms is not None
    assert calls == []


@pytest.mark.parametrize('answer, reported', [
    # The entry had not executed: the close took the bot's 10.
    (None, True),
    # The entry executed first and flattened the bot's share: the close took
    # only another party's 10.
    (_entry_answer(executed_ms=1_000, side=_model.ProtoOATradeSide.SELL), False),
])
def __test_netting_foreign_full_close_during_an_opposite_entry_is_judged_on_its_answer__(
        tmp_path, answer, reported):
    """Another party closes the whole position while an opposite own entry is
    in flight: the event books the bot's share, and the report follows the
    entry's answer, never lost with the retired row."""
    broker, out, calls = _close_during_entry(
        tmp_path, close=_foreign_close(closed_cents=1000, remaining_cents=0),
        side="sell", answer=answer)

    assert out is not None and out.fill_qty == pytest.approx(10.0)
    assert len(calls) == (1 if reported else 0)
    assert _store_events(broker, 'ctrader_close_share_ambiguous') == []
    assert 70400001 in broker._judged_close_deals


@pytest.mark.parametrize('order_type, closed, reported', [
    (_model.ProtoOAOrderType.STOP_LOSS_TAKE_PROFIT, 1000, False),
    (_model.ProtoOAOrderType.MARKET, 400, True),
])
def __test_hedged_closes_of_the_bot_s_own_leg_are_booked_whole__(
        tmp_path, order_type, closed, reported):
    """A HEDGED leg the bot alone holds: its share is the whole leg, so every
    close takes the bot's volume, and someone else's is reported."""
    broker = _owned_broker(tmp_path)
    broker._hedging_enabled = True
    calls = _spy_quarantine(broker)

    out = broker._translate_exec_event(_closing_fill(
        order_id=70400000, closed_cents=closed, remaining_cents=1000 - closed,
        order_type=order_type))
    broker._flush_external_interventions()

    assert out is not None and out.fill_qty == pytest.approx(closed / 100)
    assert len(calls) == (1 if reported else 0)


@pytest.mark.parametrize('closed, remaining, booked', [(500, 1000, None), (1000, 500, 5.0)])
def __test_hedged_close_follows_the_bot_s_share_of_its_leg__(
        tmp_path, closed, remaining, booked):
    """Another client's order added 5 to the bot's 10-unit leg. Its close of
    exactly that add leaves the bot's share and is no intervention; a close
    below the share is booked for the shortfall and reported."""
    broker = _owned_broker(tmp_path)
    broker._hedging_enabled = True
    calls = _spy_quarantine(broker)

    out = broker._translate_exec_event(_closing_fill(
        order_id=70400000, closed_cents=closed, remaining_cents=remaining))
    broker._flush_external_interventions()

    if booked is None:
        assert out is None
        assert calls == []
        assert _retired(broker) == 0.0
    else:
        assert out is not None and out.fill_qty == pytest.approx(booked)
        assert len(calls) == 1 and calls[0][1]['booked_qty'] == pytest.approx(booked)


# === Protection that fired: the bot's own levels only =====================

def _sltp_fill(*, stop=None, limit=None, order_id=70600000):
    fill = _closing_fill(order_id=order_id,
                         order_type=_model.ProtoOAOrderType.STOP_LOSS_TAKE_PROFIT)
    if stop is not None:
        fill.order.stopPrice = stop
    if limit is not None:
        fill.order.limitPrice = limit
    return fill


def __test_protection_moved_and_fired_before_any_observation_is_reported__(tmp_path):
    """Someone moves the bot's SL into the market: it fires before the bot
    could observe the move. The fill is venue truth; the level was not the
    bot's."""
    broker = _guarded_broker(tmp_path)
    calls = _spy_quarantine(broker)

    out = broker._translate_exec_event(_sltp_fill(stop=1.05))
    assert out is not None and out.fill_qty == pytest.approx(10.0)
    assert calls == []
    broker._flush_external_interventions()

    assert len(calls) == 1
    assert calls[0][1]['fired_stop'] == pytest.approx(1.05)


@pytest.mark.parametrize('levels', [{'stop': 1.1}, {'limit': 1.3}, {'stop': 1.1, 'limit': 1.3}])
def __test_own_protection_firing_is_not_reported__(tmp_path, levels):
    broker = _guarded_broker(tmp_path)
    calls = _spy_quarantine(broker)

    broker._translate_exec_event(_sltp_fill(**levels))
    broker._flush_external_interventions()

    assert calls == []


def __test_own_protection_moved_by_the_bot_fires_at_an_earlier_own_level__(tmp_path):
    """A level the bot set earlier on the position is still the bot's."""
    broker = _guarded_broker(tmp_path)
    new = ExitIntent(pine_id="Exit", from_entry="L", symbol="EURUSD",
                     side="sell", qty=10.0, tp_price=1.4, sl_price=1.15)
    old = ExitIntent(pine_id="Exit", from_entry="L", symbol="EURUSD",
                     side="sell", qty=10.0, tp_price=1.3, sl_price=1.1)
    asyncio.run(broker.modify_exit(_envelope(old), _envelope(new, run_tag="cd34")))
    calls = _spy_quarantine(broker)

    broker._translate_exec_event(_sltp_fill(stop=1.1))
    broker._flush_external_interventions()

    assert calls == []


def __test_own_trailing_stop_firing_where_it_trailed_to_is_not_reported__(tmp_path):
    broker = _FakeBroker()
    broker._last_bid = 1.2
    _open_store(tmp_path, broker)
    _seed_owned_entry(broker)
    broker._wire = object()
    _set_venue(broker)
    asyncio.run(broker.execute_exit(_envelope(ExitIntent(
        pine_id="Exit", from_entry="L", symbol="EURUSD", side="sell", qty=10.0,
        trail_offset=0.01))))
    calls = _spy_quarantine(broker)

    broker._translate_exec_event(_sltp_fill(stop=1.234))
    broker._flush_external_interventions()

    assert calls == []


def __test_protection_firing_on_a_position_the_bot_left_bare_is_reported__(tmp_path):
    broker = _guarded_broker(tmp_path)
    _set_venue(broker, sl=1.1, tp=1.3)
    asyncio.run(broker.execute_cancel(_envelope(CancelIntent(
        pine_id='Exit', symbol='EURUSD', from_entry='L'))))
    calls = _spy_quarantine(broker)

    broker._translate_exec_event(_sltp_fill(stop=1.0))
    broker._flush_external_interventions()

    assert len(calls) == 1
    assert calls[0][1]['bare'] is True


def __test_protection_firing_on_a_position_the_bot_opened_bare_is_reported__(tmp_path):
    broker = _owned_broker(tmp_path)
    broker.store_ctx.upsert_order('c1', filled_qty=0.0)
    entry = _exec_event(
        _model.ProtoOAExecutionType.ORDER_FILLED,
        order=_make_order(order_id=70211174, executed=1000, position_id=_PID,
                          status=_model.ProtoOAOrderStatus.ORDER_STATUS_FILLED),
        deal=_model.ProtoOADeal(dealId=5151, filledVolume=1000, executionPrice=1.2))
    entry.position.CopyFrom(_protected_position(volume=1000))
    assert broker._translate_exec_event(entry) is not None
    calls = _spy_quarantine(broker)

    broker._translate_exec_event(_sltp_fill(limit=1.25))
    broker._flush_external_interventions()

    assert len(calls) == 1


def __test_protection_firing_unreported_levels_after_a_foreign_view_is_audited__(tmp_path):
    broker = _guarded_broker(tmp_path)
    calls = _spy_quarantine(broker)
    broker._translate_exec_event(_replaced_push(sl=1.05, tp=1.3))

    fill = _sltp_fill()
    fill.ClearField('position')
    broker._translate_exec_event(fill)
    broker._flush_external_interventions()

    assert calls == []
    assert len(_store_events(broker, 'ctrader_protection_fired_unconfirmed')) == 1


def _resumed_after_an_operator_move(tmp_path, reassert_failure):
    """The operator moved the bot's SL (1.1 -> 1.05), the bot quarantined and
    the operator resumed it. The restarted bot re-asserts its own exit once;
    ``reassert_failure`` (if any) is how that write failed."""
    broker = _guarded_broker(tmp_path, sl=1.1, tp=1.3)
    rebaseline_after_resume(broker.store_ctx)
    restarted = _FakeBroker()
    restarted.store_ctx = broker.store_ctx
    restarted._wire = object()
    _set_venue(restarted, sl=1.05, tp=1.3)
    calls = _spy_quarantine(restarted)
    restarted._raise_on_dispatch = reassert_failure
    intent = ExitIntent(pine_id="Exit", from_entry="L", symbol="EURUSD",
                        side="sell", qty=10.0, tp_price=1.3, sl_price=1.1)
    if reassert_failure is None:
        asyncio.run(restarted.modify_exit(_envelope(intent), _envelope(intent, run_tag="cd34")))
    else:
        with pytest.raises(type(reassert_failure)):
            asyncio.run(restarted.modify_exit(_envelope(intent),
                                              _envelope(intent, run_tag="cd34")))
    restarted._raise_on_dispatch = None
    return restarted, calls


@pytest.mark.parametrize('failure', ['refused', 'unknown'])
def __test_operator_accepted_stop_firing_after_a_failed_reassert_is_not_reported__(
        tmp_path, failure):
    """The re-assert never landed, and the stop the operator left (accepted
    by the resume) fires before any venue view was taken as the baseline."""
    restarted, calls = _resumed_after_an_operator_move(
        tmp_path, _refused_amend() if failure == 'refused' else _unknown_amend())

    out = restarted._translate_exec_event(_sltp_fill(stop=1.05, limit=1.3))
    restarted._flush_external_interventions()

    assert out is not None and out.fill_qty == pytest.approx(10.0)
    assert calls == []
    assert len(_store_events(restarted, 'ctrader_protection_fired_after_resume')) == 1


def __test_foreign_stop_firing_after_a_confirmed_reassert_is_still_reported__(tmp_path):
    """Once the bot's re-assert is confirmed, the venue carried the bot's own
    levels: a stop it never set firing after that is someone else's."""
    restarted, calls = _resumed_after_an_operator_move(tmp_path, None)

    restarted._translate_exec_event(_sltp_fill(stop=1.05, limit=1.3))
    restarted._flush_external_interventions()

    assert len(calls) == 1
    assert calls[0][1]['fired_stop'] == pytest.approx(1.05)


# === Own closes: claims settled by the venue's answer =====================

def __test_fill_taken_for_an_own_close_but_of_another_order_is_reported__(tmp_path):
    """A foreign close fills while the bot's close is in flight; the answer
    names the bot's close order, so the taken fill was someone else's."""
    broker = _HookedBroker(reconcile=_open_eurusd_position(position_id=_PID))
    _open_store(tmp_path, broker)
    _seed_owned_entry(broker)
    calls = _spy_quarantine(broker)

    async def foreign_fill_in_flight(_req):
        out = broker._translate_exec_event(_closing_fill(
            order_id=70700000, closed_cents=400, remaining_cents=600))
        assert out is None, "held until the close is answered"

    broker.on_dispatch = foreign_fill_in_flight
    broker._canned_event = _exec_event(
        _model.ProtoOAExecutionType.ORDER_ACCEPTED,
        order=_make_order(order_id=889, position_id=_PID, closing=True))
    _close(broker, qty=4.0)
    released = _released(broker)
    broker._flush_external_interventions()

    assert len(released) == 1 and released[0].leg_type is LegType.CLOSE
    assert released[0].fill_qty == pytest.approx(4.0)
    assert len(calls) == 1
    assert calls[0][1]['order_id'] == 70700000
    assert calls[0][1]['claimed_as_own'] is True


def __test_fill_taken_for_a_refused_own_close_is_reported__(tmp_path):
    broker = _HookedBroker(reconcile=_open_eurusd_position(position_id=_PID))
    _open_store(tmp_path, broker)
    _seed_owned_entry(broker)
    calls = _spy_quarantine(broker)

    async def foreign_fill_in_flight(_req):
        broker._translate_exec_event(_closing_fill(order_id=70700000))
        broker._raise_on_dispatch = _position_locked_reject()

    broker.on_dispatch = foreign_fill_in_flight
    with pytest.raises(OrderSkippedByPlugin):
        _close(broker)
    broker._flush_external_interventions()

    assert len(calls) == 1 and calls[0][1]['order_id'] == 70700000


def __test_fill_taken_for_an_own_close_of_unknown_outcome_is_audited__(tmp_path):
    broker = _owned_broker(tmp_path)
    calls = _spy_quarantine(broker)
    broker._raise_on_dispatch = OrderDispositionUnknownError("timed out", client_order_id="x")
    with pytest.raises(OrderDispositionUnknownError):
        _close(broker)
    broker._raise_on_dispatch = None

    out = broker._translate_exec_event(_closing_fill(order_id=890))
    broker._flush_external_interventions()

    assert out is not None and out.leg_type is LegType.CLOSE
    assert calls == []
    audits = _store_events(broker, 'ctrader_close_claim_ambiguous')
    assert len(audits) == 1 and audits[0]['order_id'] == 890
    assert _PID in broker._ambiguous_closes


def __test_own_close_fill_after_the_grace_is_still_the_bot_s__(tmp_path):
    """A close the venue named stays the bot's at any age: a fill pushed after
    a long reconnect is never a manual close."""
    broker = _owned_broker(tmp_path)
    calls = _spy_quarantine(broker)
    broker._canned_event = _exec_event(
        _model.ProtoOAExecutionType.ORDER_ACCEPTED,
        order=_make_order(order_id=888, position_id=_PID, closing=True))
    _close(broker)
    for record in broker._own_closes:
        record.expires_at = time.monotonic() - 1.0

    broker._translate_exec_event(_closing_fill(order_id=888))
    broker._flush_external_interventions()

    assert calls == []


def __test_server_initiated_close_is_booked_and_audited__(tmp_path):
    broker = _owned_broker(tmp_path)
    calls = _spy_quarantine(broker)

    out = broker._translate_exec_event(_closing_fill(order_id=70800000, server_event=True))
    broker._flush_external_interventions()

    assert out is not None and out.fill_qty == pytest.approx(10.0)
    assert calls == []
    assert len(_store_events(broker, 'ctrader_server_close')) == 1


# === Pending entry orders: someone else's amend ===========================

def _replaced_entry(*, limit, volume=1000, order_id=111):
    order = _make_order(order_id=order_id, volume=volume, limit=limit,
                        order_type=_model.ProtoOAOrderType.LIMIT)
    return _exec_event(_model.ProtoOAExecutionType.ORDER_REPLACED, order=order)


@pytest.mark.parametrize('limit, volume', [(1.15, 1000), (1.2, 2000)])
def __test_foreign_amend_of_a_working_entry_is_reported_at_once__(tmp_path, limit, volume):
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    _dispatch_limit_entry(broker)
    calls = _spy_quarantine(broker)

    assert broker._translate_exec_event(_replaced_entry(limit=limit, volume=volume)) is None

    assert len(calls) == 1
    assert calls[0][1]['order_id'] == 111
    broker._translate_exec_event(_replaced_entry(limit=limit, volume=volume))
    assert len(calls) == 1


def __test_own_amend_of_a_working_entry_and_its_echoes_are_not_reported__(tmp_path):
    broker = _HookedBroker()
    _open_store(tmp_path, broker)
    _dispatch_limit_entry(broker)
    calls = _spy_quarantine(broker)

    async def echo_in_flight(_req):
        broker._translate_exec_event(_replaced_entry(limit=1.18))

    broker.on_dispatch = echo_in_flight
    old = EntryIntent(pine_id='Long', symbol='EURUSD', side='buy', qty=10.0,
                      order_type=OrderType.LIMIT, limit=1.20)
    new = EntryIntent(pine_id='Long', symbol='EURUSD', side='buy', qty=10.0,
                      order_type=OrderType.LIMIT, limit=1.18)
    asyncio.run(broker.modify_entry(_envelope(old), _envelope(new, run_tag='cd34')))
    broker.on_dispatch = None
    broker._translate_exec_event(_replaced_entry(limit=1.18))
    broker._translate_exec_event(_replaced_entry(limit=1.2))

    assert calls == []


def __test_no_venue_write_leaves_while_a_queued_report_waits__(tmp_path):
    """The report of a manual close follows its fill event; until the policy
    ran, the intervention may require the quarantine, so no write leaves."""
    broker = _GatedBroker()
    broker.venue_writes_blocked = lambda: False
    _open_store(tmp_path, broker)
    _seed_owned_entry(broker)
    calls = _spy_quarantine(broker)
    assert broker._translate_exec_event(_closing_fill(order_id=70400000)) is not None

    req = _oa.ProtoOANewOrderReq(ctidTraderAccountId=999, symbolId=1, volume=1000)
    with pytest.raises(VenueWritesQuarantinedError):
        asyncio.run(broker._dispatch_order(req, coid='coid-q', context='entry'))
    assert _sent_writes(broker) == [] and calls == []

    broker._flush_external_interventions()
    assert len(calls) == 1
    assert broker._unhandled_close_reports == set()


# === NETTING: a position whose share the bot gave up is not the bot's ====

def __test_foreign_protection_firing_after_the_bot_closed_its_whole_share_is_not_reported__(
        tmp_path):
    """The bot opened bare, someone else added 5 and the bot closed its own 10:
    the other party's own SL closing its 5 touches nothing of the bot's."""
    broker = _owned_broker(tmp_path)
    broker.store_ctx.upsert_order('c1', filled_qty=0.0)
    entry = _exec_event(
        _model.ProtoOAExecutionType.ORDER_FILLED,
        order=_make_order(order_id=70211174, executed=1000, position_id=_PID,
                          status=_model.ProtoOAOrderStatus.ORDER_STATUS_FILLED),
        deal=_model.ProtoOADeal(dealId=5151, filledVolume=1000, executionPrice=1.2))
    entry.position.CopyFrom(_protected_position(volume=1000))
    assert broker._translate_exec_event(entry) is not None
    assert _PID in broker._bare_positions
    calls = _spy_quarantine(broker)
    broker._canned_event = _exec_event(
        _model.ProtoOAExecutionType.ORDER_ACCEPTED,
        order=_make_order(order_id=888, position_id=_PID, closing=True))
    _close(broker, qty=10.0)
    own = broker._translate_exec_event(_closing_fill(
        order_id=888, closed_cents=1000, remaining_cents=500))
    assert own is not None and own.fill_qty == pytest.approx(10.0)

    foreign_stop = _closing_fill(
        order_id=70600000, closed_cents=500,
        order_type=_model.ProtoOAOrderType.STOP_LOSS_TAKE_PROFIT)
    foreign_stop.order.stopPrice = 1.0
    out = broker._translate_exec_event(foreign_stop)
    broker._flush_external_interventions()

    assert out is None
    assert calls == []


def __test_foreign_protection_edit_after_the_bot_closed_its_whole_share_is_not_reported__(
        tmp_path):
    """The bot's guarded bracket sat on a merged position; once the bot closed
    its whole share, moving the SL protects only the other party's remainder."""
    broker = _guarded_broker(tmp_path)
    calls = _spy_quarantine(broker)
    broker._canned_event = _exec_event(
        _model.ProtoOAExecutionType.ORDER_ACCEPTED,
        order=_make_order(order_id=888, position_id=_PID, closing=True))
    _close(broker, qty=10.0)
    own = broker._translate_exec_event(_closing_fill(
        order_id=888, closed_cents=1000, remaining_cents=500))
    assert own is not None and own.fill_qty == pytest.approx(10.0)

    for _ in range(2):
        broker._translate_exec_event(_replaced_push(sl=1.05, tp=1.3, volume=500))
    _set_venue(broker, sl=1.05, tp=1.3, volume=500)
    for _ in range(3):
        _snapshot_pass(broker)
    broker._flush_external_interventions()

    assert calls == []


# === Protection the bot wrote outside the guard is never "bare" ===========

@pytest.mark.parametrize('writer', ['native_failsafe', 'anchorless_trailing'])
def __test_a_stale_own_fill_view_never_makes_unguarded_protection_bare__(tmp_path, writer):
    """An own fill executed before the bot's unguarded protection landed shows
    the position without it; that protection firing later is the bot's own."""
    broker = _owned_broker(tmp_path)
    broker._wire = object()
    _set_venue(broker)
    if writer == 'native_failsafe':
        asyncio.run(broker.publish_native_failsafe_sl(NativeBracketSnapshot(
            parent_entry_dispatch_ref='c1', symbol='EURUSD', parent_side='long',
            stop_level=1.08, profit_level=None, trailing_stop=None, generation=1)))
    else:
        asyncio.run(broker.execute_exit(_envelope(ExitIntent(
            pine_id="Exit", from_entry="L", symbol="EURUSD", side="sell", qty=10.0,
            trail_offset=0.01))))
        assert not broker.sent[-1].HasField('stopLoss')
    calls = _spy_quarantine(broker)
    broker.store_ctx.upsert_order('c1', filled_qty=5.0)
    stale = _exec_event(
        _model.ProtoOAExecutionType.ORDER_FILLED,
        order=_make_order(order_id=70211174, executed=1000, position_id=_PID,
                          status=_model.ProtoOAOrderStatus.ORDER_STATUS_FILLED),
        deal=_model.ProtoOADeal(dealId=5152, filledVolume=500, executionPrice=1.2))
    stale.position.CopyFrom(_protected_position(volume=1000))
    assert broker._translate_exec_event(stale) is not None

    broker._translate_exec_event(_sltp_fill(stop=1.08))
    broker._flush_external_interventions()

    assert calls == []


def _failsafe(broker, *, stop=1.08, profit=None, trailing=None, generation=1):
    asyncio.run(broker.publish_native_failsafe_sl(NativeBracketSnapshot(
        parent_entry_dispatch_ref='c1', symbol='EURUSD', parent_side='long',
        stop_level=stop, profit_level=profit, trailing_stop=trailing,
        generation=generation)))


def _failsafe_broker(tmp_path, *, hedged=False, broker=None):
    """A broker owning position ``_PID`` that the native fail-safe protects."""
    broker = broker if broker is not None else _owned_broker(tmp_path)
    if broker.store_ctx is None:
        _open_store(tmp_path, broker)
        _seed_owned_entry(broker)
    broker._wire = object()
    broker._hedging_enabled = hedged
    _set_venue(broker)
    return broker


@pytest.mark.parametrize('hedged', [False, True])
def __test_moved_native_failsafe_stop_that_fires_is_reported__(tmp_path, hedged):
    """Someone moves the fail-safe stop into the market and it fires before
    the core fail-safe manager observes the edit: the fill is venue truth,
    the level was not the bot's."""
    broker = _failsafe_broker(tmp_path, hedged=hedged)
    _failsafe(broker)
    calls = _spy_quarantine(broker)

    out = broker._translate_exec_event(_sltp_fill(stop=1.19))
    broker._flush_external_interventions()

    assert out is not None and out.fill_qty == pytest.approx(10.0)
    assert len(calls) == 1
    assert calls[0][1]['fired_stop'] == pytest.approx(1.19)
    assert calls[0][1]['own_levels'] == [[1.08, None, False, None]]


def __test_take_profit_someone_added_to_a_native_failsafe_leg_is_reported__(tmp_path):
    broker = _failsafe_broker(tmp_path, hedged=True)
    _failsafe(broker)
    calls = _spy_quarantine(broker)

    broker._translate_exec_event(_sltp_fill(stop=1.08, limit=1.12))
    broker._flush_external_interventions()

    assert len(calls) == 1


@pytest.mark.parametrize('writes, fired', [
    # The fail-safe's own stop.
    ([{}], {'stop': 1.08}),
    # Its own take-profit, as either field.
    ([{'profit': 1.3}], {'limit': 1.3}),
    ([{'profit': 1.3}], {'stop': 1.3}),
    # A trailing fail-safe stop fires where it trailed to.
    ([{'trailing': 0.01}], {'stop': 1.12}),
    # An earlier fail-safe level of the bot, before a republish landed.
    ([{}, {'stop': 1.09, 'generation': 2}], {'stop': 1.08}),
])
def __test_native_failsafe_own_level_firing_is_not_reported__(tmp_path, writes, fired):
    broker = _failsafe_broker(tmp_path, hedged=True)
    for write in writes:
        _failsafe(broker, **write)
    calls = _spy_quarantine(broker)

    broker._translate_exec_event(_sltp_fill(**fired))
    broker._flush_external_interventions()

    assert calls == []


def __test_bracket_level_still_on_the_venue_after_a_failsafe_write_is_the_bot_s__(tmp_path):
    """The bot's own bracket was on the position when the fail-safe took over;
    a TP of that bracket firing is the bot's, whichever write the venue held."""
    broker = _guarded_broker(tmp_path)
    _failsafe(broker)
    calls = _spy_quarantine(broker)

    broker._translate_exec_event(_sltp_fill(limit=1.3))
    broker._flush_external_interventions()

    assert calls == []


def __test_native_failsafe_leg_is_not_judged_before_a_write_landed__(tmp_path):
    """Before any fail-safe write of this process landed, the venue may carry
    protection this process never wrote: nothing firing is judged; once one
    landed, a level the bot never set is."""
    broker = _failsafe_broker(tmp_path, hedged=True)
    reject = ExchangeOrderRejectedError("cTrader rejected the order (TRADING_BAD_STOPS)")
    reject.__cause__ = CTraderProtocolError('TRADING_BAD_STOPS', '')
    broker._raise_on_dispatch = reject
    with pytest.raises(ExchangeOrderRejectedError):
        _failsafe(broker)
    calls = _spy_quarantine(broker)

    broker._translate_exec_event(_sltp_fill(stop=1.19))
    broker._flush_external_interventions()
    assert calls == []


def __test_native_failsafe_leg_is_not_judged_while_a_write_is_in_flight__(tmp_path):
    broker = _failsafe_broker(tmp_path, hedged=True,
                              broker=_HookedBroker(reconcile=_open_eurusd_position(_PID)))
    _failsafe(broker)
    calls = _spy_quarantine(broker)
    seen: list = []

    async def fires_in_flight(_req):
        seen.append(broker._translate_exec_event(_sltp_fill(stop=1.19)))

    broker.on_dispatch = fires_in_flight
    _failsafe(broker, stop=1.09, generation=2)
    broker._flush_external_interventions()

    assert seen[0] is not None and calls == []


# === Native fail-safe write over the bot's own bracket ====================

def _failsafe_failed_over_bracket(broker, failure: Exception):
    """The native fail-safe write of SL 1.08 over the bot's SL 1.1 / TP 1.3
    bracket fails with ``failure``."""
    broker._raise_on_dispatch = failure
    with pytest.raises(type(failure)):
        _failsafe(broker)
    broker._raise_on_dispatch = None
    return broker


@pytest.mark.parametrize('restart', [False, True], ids=['same-process', 'restarted'])
def __test_stop_moved_after_a_refused_failsafe_over_the_bot_s_bracket_is_reported__(
        tmp_path, restart):
    """The venue refused the fail-safe write, so the bot's bracket stayed on
    the position and stays guarded, across a restart too."""
    broker = _failsafe_failed_over_bracket(_guarded_broker(tmp_path), _bad_stops_reject())
    if restart:
        broker = _restart(broker)
    calls = _spy_quarantine(broker)

    _set_venue(broker, sl=1.05, tp=1.3)
    _snapshot_pass(broker)
    _snapshot_pass(broker)

    assert len(calls) == 1
    assert calls[0][1]['observed'][0] == pytest.approx(1.05)


@pytest.mark.parametrize('restart', [False, True], ids=['same-process', 'restarted'])
def __test_moved_stop_firing_after_a_refused_failsafe_over_the_bot_s_bracket_is_reported__(
        tmp_path, restart):
    broker = _failsafe_failed_over_bracket(_guarded_broker(tmp_path), _bad_stops_reject())
    if restart:
        broker = _restart(broker)
    calls = _spy_quarantine(broker)

    out = broker._translate_exec_event(_sltp_fill(stop=1.05))
    broker._flush_external_interventions()

    assert out is not None and out.fill_qty == pytest.approx(10.0)
    assert len(calls) == 1


@pytest.mark.parametrize('restart_first', [False, True], ids=['same-process', 'restarted'])
@pytest.mark.parametrize(('fired', 'reported'), [
    ({'stop': 1.1}, 0),
    ({'limit': 1.3}, 0),
    ({'stop': 1.08}, 0),
    ({'stop': 1.05}, 1),
], ids=['bracket-stop', 'bracket-take-profit', 'failsafe-stop', 'foreign-stop'])
def __test_protection_firing_after_an_unknown_failsafe_over_the_bot_s_bracket_is_judged__(
        tmp_path, restart_first, fired, reported):
    """The fail-safe write's outcome is unknown, so the venue carries either
    the bot's bracket (known only from the journal after a restart) or the
    fail-safe stop: a level of either firing is the bot's, any other is not."""
    broker = _guarded_broker(tmp_path)
    if restart_first:
        broker = _restart(broker)
    _failsafe_failed_over_bracket(broker, _unknown_amend())
    calls = _spy_quarantine(broker)

    broker._translate_exec_event(_sltp_fill(**fired))
    broker._flush_external_interventions()

    assert len(calls) == reported


def __test_failsafe_levels_seen_while_its_write_is_in_flight_are_no_edit__(tmp_path):
    """The fail-safe write lands before its answer arrives: snapshots and a
    push showing its levels meanwhile are not judged against the bracket."""
    broker = _HookedBroker()
    _open_store(tmp_path, broker)
    _seed_owned_entry(broker)
    broker._wire = object()
    _set_venue(broker)
    asyncio.run(broker.execute_exit(_envelope(ExitIntent(
        pine_id="Exit", from_entry="L", symbol="EURUSD", side="sell", qty=10.0,
        tp_price=1.3, sl_price=1.1))))
    calls = _spy_quarantine(broker)

    async def landed_before_the_answer(_req):
        _set_venue(broker, sl=1.08)
        for _ in range(3):
            _ = [e async for e in broker._reconcile_snapshot()]
        broker._translate_exec_event(_replaced_push(sl=1.08))

    broker.on_dispatch = landed_before_the_answer
    _failsafe(broker)
    broker.on_dispatch = None
    for _ in range(3):
        _snapshot_pass(broker)

    assert calls == []


# === NETTING: the bot's share follows the side of its own net =============

_SELL = _model.ProtoOATradeSide.SELL


def _own_opposite_fill(broker, *, order_id, cents, closed_cents, venue_cents, venue_side,
                       pine_id='S', side='sell'):
    """Dispatch the bot's own opposite MARKET entry; its fill PUSH follows the answer."""
    trade_side = _SELL if side == 'sell' else _model.ProtoOATradeSide.BUY
    broker._canned_event = _exec_event(
        _model.ProtoOAExecutionType.ORDER_ACCEPTED,
        order=_make_order(order_id=order_id, volume=cents, side=trade_side, position_id=_PID))
    asyncio.run(broker.execute_entry(_envelope(EntryIntent(
        pine_id=pine_id, symbol="EURUSD", side=side, qty=cents / 100,
        order_type=OrderType.MARKET))))
    order = _make_order(order_id=order_id, executed=cents, volume=cents, side=trade_side,
                        position_id=_PID,
                        status=_model.ProtoOAOrderStatus.ORDER_STATUS_FILLED)
    deal = _model.ProtoOADeal(
        dealId=order_id + 1, filledVolume=cents, executionPrice=1.1,
        closePositionDetail=_model.ProtoOAClosePositionDetail(closedVolume=closed_cents))
    event = _exec_event(_model.ProtoOAExecutionType.ORDER_FILLED, order=order, deal=deal)
    event.position.CopyFrom(_model.ProtoOAPosition(
        positionId=_PID, positionStatus=_model.ProtoOAPositionStatus.POSITION_STATUS_OPEN,
        tradeData=_model.ProtoOATradeData(symbolId=1, volume=venue_cents,
                                          tradeSide=venue_side)))
    out = broker._translate_exec_event(event)
    assert out is not None and out.leg_type is LegType.ENTRY and out.pine_id == pine_id
    return out


def __test_netting_share_after_an_own_flip_is_the_net_on_the_new_side__(tmp_path):
    """The bot flips its long 10 with a sell 20 that keeps the positionId; someone
    else adds a short 5 and later closes only that 5: nothing of the bot's."""
    broker = _owned_broker(tmp_path)
    calls = _spy_quarantine(broker)
    _own_opposite_fill(broker, order_id=70211190, cents=2000, closed_cents=1000,
                       venue_cents=1000, venue_side=_SELL)
    assert broker._own_share(_PID) == pytest.approx(10.0)
    assert broker._share_side(_PID) == 'sell'

    out = broker._translate_exec_event(_closing_fill(
        order_id=70400000, closed_cents=500, remaining_cents=1000, position_side=_SELL))
    broker._flush_external_interventions()

    assert out is None
    assert calls == []
    assert broker._own_share(_PID) == pytest.approx(10.0)
    assert broker.store_ctx.get_order('c1').closed_ts_ms is None


def __test_netting_shrink_watch_reads_an_own_flip_as_no_shortfall__(tmp_path):
    broker = _owned_broker(tmp_path)
    calls = _spy_quarantine(broker)
    _own_opposite_fill(broker, order_id=70211190, cents=2000, closed_cents=1000,
                       venue_cents=1000, venue_side=_SELL)
    broker._share_effects = []
    res = _oa.ProtoOAReconcileRes()
    res.position.append(_model.ProtoOAPosition(
        positionId=_PID, positionStatus=_model.ProtoOAPositionStatus.POSITION_STATUS_OPEN,
        tradeData=_model.ProtoOATradeData(symbolId=1, volume=1000, tradeSide=_SELL)))
    broker._reconcile_res = res

    for _ in range(3):
        _snapshot_pass(broker)
    broker._flush_external_interventions()

    assert calls == []
    assert _retired(broker) == 0.0
    assert broker._own_share(_PID) == pytest.approx(10.0)


def __test_netting_close_of_foreign_exposure_after_an_own_reduction_is_ignored__(tmp_path):
    """The bot reduced its long 30 by an opposite order of 10 (net 20) while
    someone else held 10; their close of exactly their 10 leaves the bot's 20."""
    broker = _owned_broker(tmp_path)
    broker.store_ctx.upsert_order('c1', qty=30.0, filled_qty=30.0)
    calls = _spy_quarantine(broker)
    _own_opposite_fill(broker, order_id=70211192, cents=1000, closed_cents=1000,
                       venue_cents=3000, venue_side=_model.ProtoOATradeSide.BUY,
                       pine_id='R')
    assert broker._own_share(_PID) == pytest.approx(20.0)

    out = broker._translate_exec_event(_closing_fill(
        order_id=70400000, closed_cents=1000, remaining_cents=2000))
    broker._flush_external_interventions()

    assert out is None
    assert calls == []


def __test_netting_partial_close_retires_only_the_net_side__(tmp_path):
    """A close of the bot's net long retires the long rows, never the bot's
    own opposite row: that would grow the net instead of shrinking it."""
    broker = _owned_broker(tmp_path)
    broker.store_ctx.upsert_order('c1', qty=30.0, filled_qty=30.0)
    _own_opposite_fill(broker, order_id=70211192, cents=1000, closed_cents=1000,
                       venue_cents=2000, venue_side=_model.ProtoOATradeSide.BUY,
                       pine_id='R')
    reduce_row = next(row for row in broker.store_ctx.iter_live_orders()
                      if row.pine_entry_id == 'R')

    broker._retire_partial_close_exposure(_PID, 5.0)

    assert _retired(broker) == pytest.approx(5.0)
    assert _retired(broker, reduce_row.client_order_id) == 0.0
    assert broker._own_share(_PID) == pytest.approx(15.0)


def __test_own_flip_fill_pushed_before_its_dispatch_answer_is_the_entry__(tmp_path):
    """The bot's own opposite entry closes the old side, but its fill is the
    entry the bot sent, never a close of the old entry."""
    broker = _HookedBroker(reconcile=_open_eurusd_position(position_id=_PID))
    _open_store(tmp_path, broker)
    _seed_owned_entry(broker)
    calls = _spy_quarantine(broker)
    order = _make_order(order_id=70211190, executed=2000, volume=2000, side=_SELL,
                        position_id=_PID,
                        status=_model.ProtoOAOrderStatus.ORDER_STATUS_FILLED)
    deal = _model.ProtoOADeal(
        dealId=70211191, filledVolume=2000, executionPrice=1.1,
        closePositionDetail=_model.ProtoOAClosePositionDetail(closedVolume=1000))
    fill = _exec_event(_model.ProtoOAExecutionType.ORDER_FILLED, order=order, deal=deal)
    fill.position.CopyFrom(_model.ProtoOAPosition(
        positionId=_PID, positionStatus=_model.ProtoOAPositionStatus.POSITION_STATUS_OPEN,
        tradeData=_model.ProtoOATradeData(symbolId=1, volume=1000, tradeSide=_SELL)))
    seen: list = []

    async def push_overtakes_the_answer(req):
        fill.order.clientOrderId = req.clientOrderId
        seen.append(broker._translate_exec_event(fill))

    broker.on_dispatch = push_overtakes_the_answer
    broker._canned_event = _exec_event(
        _model.ProtoOAExecutionType.ORDER_ACCEPTED,
        order=_make_order(order_id=70211190, volume=2000, side=_SELL, position_id=_PID))
    asyncio.run(broker.execute_entry(_envelope(EntryIntent(
        pine_id="S", symbol="EURUSD", side="sell", qty=20.0,
        order_type=OrderType.MARKET))))
    broker._flush_external_interventions()

    assert len(seen) == 1 and seen[0] is not None
    assert seen[0].leg_type is LegType.ENTRY and seen[0].pine_id == 'S'
    assert seen[0].fill_qty == pytest.approx(20.0)
    assert broker.store_ctx.get_order('c1').closed_ts_ms is None
    assert broker._own_share(_PID) == pytest.approx(10.0)
    assert broker._share_side(_PID) == 'sell'
    assert calls == []


# === NETTING: a fill an own close took that was another order's ==========

def __test_netting_foreign_close_taken_for_an_own_close_is_not_booked_as_the_bot_s__(
        tmp_path):
    """The bot holds 20 of 40 and closes 10; meanwhile the other party closes
    exactly its own 20. The engine must end with 10 closed, the journal with 10."""
    broker = _HookedBroker(reconcile=_open_eurusd_position(position_id=_PID, volume=4000))
    _open_store(tmp_path, broker)
    _seed_owned_entry(broker)
    broker.store_ctx.upsert_order('c1', qty=20.0, filled_qty=20.0)
    calls = _spy_quarantine(broker)
    seen: list = []

    async def foreign_fill_in_flight(_req):
        seen.append(broker._translate_exec_event(_closing_fill(
            order_id=70700000, closed_cents=2000, remaining_cents=2000)))

    broker.on_dispatch = foreign_fill_in_flight
    broker._canned_event = _exec_event(
        _model.ProtoOAExecutionType.ORDER_ACCEPTED,
        order=_make_order(order_id=889, position_id=_PID, closing=True))
    _close(broker, qty=10.0)
    broker.on_dispatch = None
    seen.append(broker._translate_exec_event(_closing_fill(
        order_id=889, closed_cents=1000, remaining_cents=1000, deal_id=8891)))
    broker._flush_external_interventions()

    booked = sum(event.fill_qty for event in seen if event is not None)
    assert booked == pytest.approx(10.0)
    assert broker._own_share(_PID) == pytest.approx(10.0)
    assert calls == []
    assert _store_events(broker, 'ctrader_close_claim_misbooked') == []


@pytest.mark.parametrize(('closed_cents', 'released'), [(2000, None), (2500, 5.0)],
                         ids=['given-back-whole', 'cut-in-part'])
def __test_netting_released_claim_s_delivery_record_holds_what_is_delivered__(
        tmp_path, closed_cents, released):
    """The bot holds 20 of 40 and closes 10; meanwhile the other party closes
    20 or 25, taken for the bot's close. A fill given back whole keeps no
    delivery record; one cut in part keeps the record of exactly the event
    delivered, so a restart before the engine takes it redelivers that."""
    broker = _merged_broker(tmp_path, venue_cents=4000, share=20.0)

    async def foreign_fill_in_flight(_req):
        assert broker._translate_exec_event(_closing_fill(
            order_id=70700000, closed_cents=closed_cents,
            remaining_cents=4000 - closed_cents)) is None

    broker.on_dispatch = foreign_fill_in_flight
    broker._canned_event = _exec_event(
        _model.ProtoOAExecutionType.ORDER_ACCEPTED,
        order=_make_order(order_id=889, position_id=_PID, closing=True))
    _close(broker, qty=10.0)
    broker.on_dispatch = None
    events = _released(broker)

    records = __test_helper_delivery_records(broker)
    if released is None:
        assert events == [] and records == {}
    else:
        assert [(event.fill_id, event.fill_qty) for event in events] == [
            ('70700001', pytest.approx(released))]
        assert events[0].journal_fill_qty == pytest.approx(released)
        assert set(records) == {'fill:70700001'}
        assert records['fill:70700001']['fill_qty'] == pytest.approx(released)
        assert records['fill:70700001']['journal_fill_qty'] == pytest.approx(released)
        assert records['fill:70700001']['from_entry'] == events[0].from_entry


def __test_helper_release_run(tmp_path, monkeypatch, *, fail: bool):
    """The bot holds 20 of 40 and closes 10; meanwhile the other party closes
    25, taken for the bot's close. With ``fail`` the release's first delivery
    record write fails."""
    broker = _merged_broker(tmp_path, venue_cents=4000, share=20.0)
    failures: list[int] = []

    async def foreign_fill_in_flight(_req):
        assert broker._translate_exec_event(_closing_fill(
            order_id=70700000, closed_cents=2500, remaining_cents=1500)) is None
        if fail:
            failures.append(1)

    original = RunContext.replace_keyed_events

    def failing(self, kind, *args, **kwargs):
        if kind == _FILL_DELIVERY_EVENT and failures:
            failures.pop()
            raise sqlite3.OperationalError("disk I/O error")
        return original(self, kind, *args, **kwargs)

    monkeypatch.setattr(RunContext, 'replace_keyed_events', failing)
    broker.on_dispatch = foreign_fill_in_flight
    broker._canned_event = _exec_event(
        _model.ProtoOAExecutionType.ORDER_ACCEPTED,
        order=_make_order(order_id=889, position_id=_PID, closing=True))
    _close(broker, qty=10.0)
    broker.on_dispatch = None
    return broker


def __test_netting_release_whose_journal_write_fails_is_delivered_once_on_retry__(
        tmp_path, monkeypatch):
    """The release's journal writes fail once: they roll back, the fill stays
    held as it was, its record still holds the provisional fill, and the retry
    delivers the corrected fill exactly once, with the debits and the record a
    release that never failed leaves."""
    baseline = __test_helper_release_run(tmp_path / 'baseline', monkeypatch, fail=False)
    expected = _released(baseline)
    assert [(event.fill_id, event.fill_qty) for event in expected] == [
        ('70700001', pytest.approx(5.0))]
    broker = __test_helper_release_run(tmp_path / 'failing', monkeypatch, fail=True)

    assert _released(broker) == []
    assert len(broker._failed_releases) == 1
    held = __test_helper_delivery_records(broker)['fill:70700001']
    assert held['fill_qty'] == pytest.approx(10.0)

    broker._retry_failed_releases()
    broker._retry_failed_releases()

    def terms(event):
        return (event.fill_id, event.fill_qty, event.journal_fill_qty, event.from_entry,
                event.leg_type)

    assert [terms(event) for event in _released(broker)] == [
        terms(event) for event in expected]
    assert broker._failed_releases == []
    assert broker._own_share(_PID) == pytest.approx(baseline._own_share(_PID))
    records = __test_helper_delivery_records(broker)
    assert set(records) == set(__test_helper_delivery_records(baseline)) == {'fill:70700001'}
    assert records['fill:70700001']['fill_qty'] == pytest.approx(5.0)
    assert records['fill:70700001']['journal_fill_qty'] == pytest.approx(5.0)


def __test_netting_release_failing_again_holds_later_messages_back__(tmp_path, monkeypatch):
    """The release's journal writes fail three times: when the close is
    answered, when the stream starts, and when the next message arrives. The
    stream translates no later message and runs no reconcile pass while the
    release is pending; once the retry lands, the corrected held fill is
    delivered before any later message is judged."""
    broker = __test_helper_release_run(tmp_path, monkeypatch, fail=True)
    broker.on_unexpected_cancel = 'ignore'
    assert len(broker._failed_releases) == 1
    original = RunContext.replace_keyed_events
    failures = [1, 1]

    def failing(self, kind, *args, **kwargs):
        if kind == _FILL_DELIVERY_EVENT and failures:
            failures.pop()
            raise sqlite3.OperationalError("disk I/O error")
        return original(self, kind, *args, **kwargs)

    monkeypatch.setattr(RunContext, 'replace_keyed_events', failing)
    steps: list[tuple] = []
    translate = broker._translate_exec_event

    def spy(message):
        steps.append(('translated', len(broker._failed_releases)))
        return translate(message)

    monkeypatch.setattr(broker, '_translate_exec_event', spy)

    async def reconcile_pass():
        raise AssertionError("no reconcile pass while a release is pending")
        yield  # pragma: no cover

    monkeypatch.setattr(broker, '_run_reconcile_pass', reconcile_pass)

    async def run():
        broker._exec_events = asyncio.Queue()
        broker._exec_events.put_nowait(_closing_fill(
            order_id=70800000, closed_cents=500, remaining_cents=1000))
        # The next message: its arrival retries the release a third time.
        broker._exec_events.put_nowait(object())
        agen = broker.watch_orders()
        try:
            first = await asyncio.wait_for(agen.__anext__(), timeout=5.0)
            steps.append(('delivered', first.fill_id, first.fill_qty))
            # The later fill is not the bot's to book: nothing more comes.
            with pytest.raises(asyncio.TimeoutError):
                await asyncio.wait_for(agen.__anext__(), timeout=0.2)
        finally:
            await agen.aclose()

    asyncio.run(run())
    assert failures == [] and broker._failed_releases == []
    # The fill, the message after it and the release's own wake-up.
    assert steps == [('delivered', '70700001', pytest.approx(5.0)),
                     ('translated', 0), ('translated', 0), ('translated', 0)]


def __test_netting_later_release_never_overtakes_a_failing_earlier_one__(
        tmp_path, monkeypatch):
    """A release judged while an earlier one is pending waits behind it; when
    the earlier one fails again on retry, the later one (whose own writes would
    succeed) is not delivered either, and once the earlier one lands both go
    out in the order they were judged."""
    baseline = __test_helper_release_run(tmp_path / 'baseline', monkeypatch, fail=False)
    (template,) = _released(baseline)
    broker = __test_helper_release_run(tmp_path / 'failing', monkeypatch, fail=True)
    assert len(broker._failed_releases) == 1
    later = broker._open_own_close(_PID, 1.0, coid='later', volume_cents=100)
    claim = _ClaimedFill(
        order_id=990, deal_id=99901, fill_qty=1.0, order_type=1, client_order_id='',
        from_entry='L', terminal=True, executed_ms=None, share_before=None,
        share_high=None, venue_after=0.0, booked=1.0,
        event=replace(template, fill_id='99901', fill_qty=1.0, journal_fill_qty=1.0))
    later.claims.append(claim)

    broker._release_held_claims(later, [claim])
    assert _released(broker) == []
    assert [record for record, _claims, _cuts in broker._failed_releases][1] is later

    original = RunContext.replace_keyed_events
    failures = [1]

    def failing(self, kind, *args, **kwargs):
        if kind == _FILL_DELIVERY_EVENT and failures:
            failures.pop()
            raise sqlite3.OperationalError("disk I/O error")
        return original(self, kind, *args, **kwargs)

    monkeypatch.setattr(RunContext, 'replace_keyed_events', failing)
    broker._retry_failed_releases()
    assert failures == [] and _released(broker) == []
    assert [record for record, _claims, _cuts in broker._failed_releases][1] is later

    broker._retry_failed_releases()
    assert broker._failed_releases == []
    assert [event.fill_id for event in _released(broker)] == ['70700001', '99901']


@pytest.mark.parametrize('sink', ['working', 'missing', 'failing'])
def __test_netting_foreign_close_taken_for_a_refused_own_close_is_rebooked__(tmp_path, sink):
    """The bot holds 20 of 40 and closes 10; meanwhile the other party closes
    exactly its own 20, and the bot's close is refused. That fill was the other
    party's own business: the engine never books it, the journal keeps the
    bot's 20, a WARNING and an audit event — no quarantine and no fail-safe signal, with or
    without a working sink."""
    broker = _merged_broker(tmp_path, venue_cents=4000, share=20.0)
    calls = _spy_quarantine(broker)
    if sink == 'missing':
        broker.quarantine_sink = None
    elif sink == 'failing':
        def failing_sink(_reason, _context, *, kind):
            raise RuntimeError(f"sink down ({kind})")

        broker.quarantine_sink = failing_sink
    seen: list = []

    async def foreign_fill_in_flight(_req):
        seen.append(broker._translate_exec_event(_closing_fill(
            order_id=70700000, closed_cents=2000, remaining_cents=2000)))
        broker._raise_on_dispatch = _position_locked_reject()

    broker.on_dispatch = foreign_fill_in_flight
    broker.on_unexpected_cancel = 'ignore'
    with pytest.raises(OrderSkippedByPlugin):
        _close(broker, qty=10.0)
    seen.extend(_released(broker))
    broker._flush_external_interventions()

    assert seen == [None]
    assert calls == []
    assert broker._own_share(_PID) == pytest.approx(20.0)
    audits = _store_events(broker, 'ctrader_close_claim_rebooked')
    assert len(audits) == 1 and audits[0]['volume'] == pytest.approx(10.0)
    assert audits[0]['restored'] == pytest.approx(10.0)


def __test_netting_rebooked_claim_gives_back_its_own_entry_s_debit__(tmp_path):
    """L1 and L2 hold 10 each; L2 already closed 5 of its own. The bot closes 5
    of L1; meanwhile the other party closes its own 15, that fill is taken for
    the bot's close and debited from L1, and the bot's close is refused. The
    give-back must undo L1's debit, never L2's earlier one: the totals agree
    either way, but a restart would rebuild the entries the wrong way round."""
    broker = _merged_broker(tmp_path, venue_cents=3000, share=10.0)
    _seed_owned_entry(broker, coid='c2', pine_id='L2', order_id='70211175')
    extras = dict(broker.store_ctx.get_order('c2').extras or {})
    extras['journal_exposure_retired'] = 5.0
    broker.store_ctx.upsert_order('c2', extras=extras)
    assert broker._own_share(_PID) == pytest.approx(15.0)
    calls = _spy_quarantine(broker)
    seen: list = []

    async def foreign_fill_in_flight(_req):
        seen.append(broker._translate_exec_event(_closing_fill(
            order_id=70700000, closed_cents=1500, remaining_cents=1500)))
        broker._raise_on_dispatch = _position_locked_reject()

    broker.on_dispatch = foreign_fill_in_flight
    broker.on_unexpected_cancel = 'ignore'
    with pytest.raises(OrderSkippedByPlugin):
        asyncio.run(broker.execute_close(_envelope(CloseIntent(
            pine_id="L1", symbol="EURUSD", side="sell", qty=5.0))))
    seen.extend(_released(broker))
    broker._flush_external_interventions()

    assert seen == [None]
    assert calls == []
    assert _retired(broker, 'c1') == pytest.approx(0.0)
    assert _retired(broker, 'c2') == pytest.approx(5.0)
    assert broker._own_share(_PID) == pytest.approx(15.0)


def __test_netting_partial_trigger_close_retires_its_target_entry_first__(tmp_path):
    """An engine-made partial close carries a synthetic label; the core settles
    it against its ``target_entry_id``, so the journal must debit that entry's
    row, not the oldest one."""
    broker = _HookedBroker(reconcile=_open_eurusd_position(position_id=_PID, volume=2000))
    _open_store(tmp_path, broker)
    _seed_owned_entry(broker, coid='c1', pine_id='L1')
    _seed_owned_entry(broker, coid='c2', pine_id='L2', order_id='70211175')
    broker._canned_event = _exec_event(
        _model.ProtoOAExecutionType.ORDER_ACCEPTED,
        order=_make_order(order_id=889, position_id=_PID, closing=True))
    asyncio.run(broker.execute_close(_envelope(CloseIntent(
        pine_id="__pyne_partial__L2", symbol="EURUSD", side="sell", qty=5.0,
        synthetic_kind='partial_trigger', target_entry_id='L2'))))

    out = broker._translate_exec_event(_closing_fill(
        order_id=889, closed_cents=500, remaining_cents=1500, deal_id=8891))

    assert out is not None and out.leg_type is LegType.CLOSE
    assert out.from_entry == '__pyne_partial__L2'
    assert _retired(broker, 'c1') == pytest.approx(0.0)
    assert _retired(broker, 'c2') == pytest.approx(5.0)


@pytest.mark.parametrize(('first', 'second', 'debited', 'kept'), [
    (CloseIntent(pine_id="L1", symbol="EURUSD", side="sell", qty=5.0),
     CloseIntent(pine_id="__pyne_partial__L2", symbol="EURUSD", side="sell", qty=5.0,
                 synthetic_kind='partial_trigger', target_entry_id='L2'),
     'c1', 'c2'),
    (CloseIntent(pine_id="__pyne_partial__L2", symbol="EURUSD", side="sell", qty=5.0,
                 synthetic_kind='partial_trigger', target_entry_id='L2'),
     CloseIntent(pine_id="__pyne_partial__L1", symbol="EURUSD", side="sell", qty=5.0,
                 synthetic_kind='partial_trigger', target_entry_id='L1'),
     'c2', 'c1'),
])
def __test_netting_delayed_fill_settles_its_own_close_s_entry__(
        tmp_path, first, second, debited, kept):
    """The bot sends a close (order 889), then another close of a different
    entry (order 890) on the same position; the fill of 889 arrives only after
    that. It is still the first close's: its event carries that close's label
    and the journal debits the entry it settles, never the later close's."""
    broker = _HookedBroker(reconcile=_open_eurusd_position(position_id=_PID, volume=2000))
    _open_store(tmp_path, broker)
    _seed_owned_entry(broker, coid='c1', pine_id='L1')
    _seed_owned_entry(broker, coid='c2', pine_id='L2', order_id='70211175')
    broker._canned_event = _exec_event(
        _model.ProtoOAExecutionType.ORDER_ACCEPTED,
        order=_make_order(order_id=889, position_id=_PID, closing=True))
    asyncio.run(broker.execute_close(_envelope(first)))
    broker._canned_event = _exec_event(
        _model.ProtoOAExecutionType.ORDER_ACCEPTED,
        order=_make_order(order_id=890, position_id=_PID, closing=True))
    asyncio.run(broker.execute_close(_envelope(second)))

    out = broker._translate_exec_event(_closing_fill(
        order_id=889, closed_cents=500, remaining_cents=1500, deal_id=8891))

    assert out is not None and out.leg_type is LegType.CLOSE
    assert out.from_entry == first.pine_id
    assert _retired(broker, debited) == pytest.approx(5.0)
    assert _retired(broker, kept) == pytest.approx(0.0)


def __test_netting_refused_close_lends_no_target_to_a_later_fill__(tmp_path):
    """The bot's engine-made close of L2 is refused; later another party's
    order closes 5 units of the position. Nothing of the refused close is
    left to claim that fill: its event does not carry the refused close's
    label, and the journal debits the oldest entry, as the core settles a
    close that names no entry, never the refused close's target."""
    broker = _HookedBroker(reconcile=_open_eurusd_position(position_id=_PID, volume=2000))
    _open_store(tmp_path, broker)
    _seed_owned_entry(broker, coid='c1', pine_id='L1')
    _seed_owned_entry(broker, coid='c2', pine_id='L2', order_id='70211175')
    broker._raise_on_dispatch = _position_locked_reject()
    broker.on_unexpected_cancel = 'ignore'
    with pytest.raises(OrderSkippedByPlugin):
        asyncio.run(broker.execute_close(_envelope(CloseIntent(
            pine_id="__pyne_partial__L2", symbol="EURUSD", side="sell", qty=5.0,
            synthetic_kind='partial_trigger', target_entry_id='L2'))))
    broker._raise_on_dispatch = None

    out = broker._translate_exec_event(_closing_fill(
        order_id=70700000, closed_cents=500, remaining_cents=1500, deal_id=7071))

    assert out is not None and out.leg_type is LegType.CLOSE
    assert out.from_entry is None
    assert _retired(broker, 'c1') == pytest.approx(5.0)
    assert _retired(broker, 'c2') == pytest.approx(0.0)


@pytest.mark.parametrize('answer', ['refused', 'other_order'])
def __test_netting_foreign_fill_taken_for_an_own_close_loses_its_label__(tmp_path, answer):
    """The bot's engine-made close of L2 is in flight when another party's
    order closes 5 units of the position; the close takes that fill as its
    own, labelled and debited for L2. Its answer (a refusal, or a different
    order id) shows the fill was not the bot's: the held event is delivered
    without the close's label, and the journal debit moves to the oldest
    entry, as for a close the run did not send."""
    broker = _HookedBroker(reconcile=_open_eurusd_position(position_id=_PID, volume=2000))
    _open_store(tmp_path, broker)
    _seed_owned_entry(broker, coid='c1', pine_id='L1')
    _seed_owned_entry(broker, coid='c2', pine_id='L2', order_id='70211175')
    broker.on_unexpected_cancel = 'ignore'
    seen: list = []

    async def foreign_fill_in_flight(_req):
        seen.append(broker._translate_exec_event(_closing_fill(
            order_id=70700000, closed_cents=500, remaining_cents=1500, deal_id=7071)))
        assert _retired(broker, 'c2') == pytest.approx(5.0)
        if answer == 'refused':
            broker._raise_on_dispatch = _position_locked_reject()

    broker.on_dispatch = foreign_fill_in_flight
    broker._canned_event = _exec_event(
        _model.ProtoOAExecutionType.ORDER_ACCEPTED,
        order=_make_order(order_id=889, position_id=_PID, closing=True))
    intent = CloseIntent(
        pine_id="__pyne_partial__L2", symbol="EURUSD", side="sell", qty=5.0,
        synthetic_kind='partial_trigger', target_entry_id='L2')
    if answer == 'refused':
        with pytest.raises(OrderSkippedByPlugin):
            asyncio.run(broker.execute_close(_envelope(intent)))
    else:
        asyncio.run(broker.execute_close(_envelope(intent)))
    broker.on_dispatch = None
    broker._raise_on_dispatch = None
    seen.extend(_released(broker))

    assert seen[0] is None
    delivered = [event for event in seen[1:] if event is not None]
    assert len(delivered) == 1 and delivered[0].leg_type is LegType.CLOSE
    assert delivered[0].from_entry is None
    assert _retired(broker, 'c1') == pytest.approx(5.0)
    assert _retired(broker, 'c2') == pytest.approx(0.0)


def __test_netting_reattributed_fill_replays_the_held_debits_in_release_order__(tmp_path):
    """L1 and L2 hold 10 each. The bot's engine-made close of L2 (20 units)
    is in flight when another party's order closes 8 and the bot's own close
    order then fills 5; both fills are held and debited for L2 first. The
    answer shows the 8 were not the bot's: the core settles them against the
    oldest entry and the bot's 5 against L2, so the journal must end with 8
    off L1 and 5 off L2, not the provisional order's allocation."""
    broker = _HookedBroker(reconcile=_open_eurusd_position(position_id=_PID, volume=2000))
    _open_store(tmp_path, broker)
    _seed_owned_entry(broker, coid='c1', pine_id='L1')
    _seed_owned_entry(broker, coid='c2', pine_id='L2', order_id='70211175')
    broker.on_unexpected_cancel = 'ignore'
    seen: list = []

    async def fills_in_flight(_req):
        seen.append(broker._translate_exec_event(_closing_fill(
            order_id=70700000, closed_cents=800, remaining_cents=1200, deal_id=7071)))
        seen.append(broker._translate_exec_event(_closing_fill(
            order_id=889, closed_cents=500, remaining_cents=700, deal_id=8891,
            partial=True)))

    broker.on_dispatch = fills_in_flight
    broker._canned_event = _exec_event(
        _model.ProtoOAExecutionType.ORDER_ACCEPTED,
        order=_make_order(order_id=889, position_id=_PID, closing=True))
    asyncio.run(broker.execute_close(_envelope(CloseIntent(
        pine_id="__pyne_partial__L2", symbol="EURUSD", side="sell", qty=20.0,
        synthetic_kind='partial_trigger', target_entry_id='L2'))))
    broker.on_dispatch = None
    seen.extend(_released(broker))

    assert seen[:2] == [None, None]
    delivered = [(event.from_entry, event.fill_qty) for event in seen[2:] if event is not None]
    assert delivered == [(None, pytest.approx(8.0)), ('__pyne_partial__L2', pytest.approx(5.0))]
    assert _retired(broker, 'c1') == pytest.approx(8.0)
    assert _retired(broker, 'c2') == pytest.approx(5.0)


def __test_netting_venue_close_during_an_own_close_takes_no_label_from_it__(tmp_path):
    """The bot's engine-made close of L2 is in flight when the position's
    SL / TP fires for 5 units. The venue's close is never the bot's close:
    it does not carry that close's label, and the journal debits the oldest
    entry, as for any venue close of a position two entries hold."""
    broker = _HookedBroker(reconcile=_open_eurusd_position(position_id=_PID, volume=2000))
    _open_store(tmp_path, broker)
    _seed_owned_entry(broker, coid='c1', pine_id='L1')
    _seed_owned_entry(broker, coid='c2', pine_id='L2', order_id='70211175')
    broker.on_unexpected_cancel = 'ignore'
    seen: list = []

    async def venue_fill_in_flight(_req):
        seen.append(broker._translate_exec_event(_closing_fill(
            order_id=70700000, closed_cents=500, remaining_cents=1500, deal_id=7071,
            order_type=_model.ProtoOAOrderType.STOP_LOSS_TAKE_PROFIT)))

    broker.on_dispatch = venue_fill_in_flight
    broker._canned_event = _exec_event(
        _model.ProtoOAExecutionType.ORDER_ACCEPTED,
        order=_make_order(order_id=889, position_id=_PID, closing=True))
    asyncio.run(broker.execute_close(_envelope(CloseIntent(
        pine_id="__pyne_partial__L2", symbol="EURUSD", side="sell", qty=5.0,
        synthetic_kind='partial_trigger', target_entry_id='L2'))))
    broker.on_dispatch = None
    seen.extend(_released(broker))

    delivered = [event for event in seen if event is not None]
    assert len(delivered) == 1 and delivered[0].leg_type is LegType.CLOSE
    assert delivered[0].from_entry is None
    assert _retired(broker, 'c1') == pytest.approx(5.0)
    assert _retired(broker, 'c2') == pytest.approx(0.0)


def __test_netting_foreign_close_taken_for_a_cancelled_own_close_is_rebooked__(tmp_path):
    """The bot holds 20 of 40 and closes 10; meanwhile the other party closes
    exactly its own 20, the venue accepts the bot's close and later cancels
    it. Nothing of the bot's was closed: the engine never books the taken
    fill, the journal keeps the bot's 20, and nothing is reported."""
    broker = _merged_broker(tmp_path, venue_cents=4000, share=20.0)
    calls = _spy_quarantine(broker)
    seen: list = []

    async def foreign_fill_in_flight(_req):
        seen.append(broker._translate_exec_event(_closing_fill(
            order_id=70700000, closed_cents=2000, remaining_cents=2000)))

    broker.on_dispatch = foreign_fill_in_flight
    broker._canned_event = _exec_event(
        _model.ProtoOAExecutionType.ORDER_ACCEPTED,
        order=_make_order(order_id=889, position_id=_PID, closing=True))
    _close(broker, qty=10.0)
    broker.on_dispatch = None
    seen.extend(_released(broker))
    seen.append(broker._translate_exec_event(_exec_event(
        _model.ProtoOAExecutionType.ORDER_CANCELLED,
        order=_make_order(order_id=889, position_id=_PID, closing=True))))
    broker._flush_external_interventions()

    assert sum(event.fill_qty or 0.0 for event in seen if event is not None) == 0.0
    assert calls == []
    assert broker._own_share(_PID) == pytest.approx(20.0)
    audits = _store_events(broker, 'ctrader_close_claim_rebooked')
    assert len(audits) == 1 and audits[0]['volume'] == pytest.approx(10.0)


def __test_netting_refused_close_of_the_whole_share_keeps_the_position_guarded__(tmp_path):
    """The bot holds 10 of 20 under its own bracket and closes its 10; the other
    party closes its own 10 meanwhile and the bot's close is refused. The bot
    still holds its 10: the fill taken for the close must not have vacated the
    position, so its protection stays guarded and a foreign stop move is
    reported."""
    broker = _merged_broker(tmp_path, venue_cents=2000, share=10.0)
    broker._wire = object()
    asyncio.run(broker.execute_exit(_envelope(ExitIntent(
        pine_id="Exit", from_entry="L", symbol="EURUSD", side="sell", qty=10.0,
        tp_price=1.3, sl_price=1.1))))
    broker._reconcile_res = _open_eurusd_position(position_id=_PID, volume=2000)
    calls = _spy_quarantine(broker)

    async def foreign_fill_in_flight(_req):
        broker._translate_exec_event(_closing_fill(
            order_id=70700000, closed_cents=1000, remaining_cents=1000))
        broker._raise_on_dispatch = _position_locked_reject()

    broker.on_dispatch = foreign_fill_in_flight
    with pytest.raises(OrderSkippedByPlugin):
        _close(broker, qty=10.0)
    broker.on_dispatch = None
    broker._raise_on_dispatch = None
    assert _released(broker) == []
    broker._flush_external_interventions()

    assert calls == []
    assert broker._own_share(_PID) == pytest.approx(10.0)
    assert broker._protection_guard().known(f"position:{_PID}")
    broker._translate_exec_event(_replaced_push(sl=1.05, tp=1.3))
    broker._translate_exec_event(_replaced_push(sl=1.05, tp=1.3))
    assert len(calls) == 1 and 'protection_key' in calls[0][1]


def __test_released_close_fill_is_yielded_before_the_next_message_and_its_report__(tmp_path):
    """A foreign close takes 4 of the bot's 10 while the bot's close is in
    flight. Once the answer names the bot's order, the held fill is yielded
    first, ahead of the close's own fill already queued, and only then is the
    report handled."""
    broker = _HookedBroker(reconcile=_open_eurusd_position(position_id=_PID))
    _open_store(tmp_path, broker)
    _seed_owned_entry(broker)
    # ``stop`` without a wired quarantine sink: the report leaves the stream as
    # the fail-safe signal, after the fills.
    broker.on_unexpected_cancel = 'stop'
    broker.quarantine_sink = None
    broker._exec_events = asyncio.Queue()
    own_fill = _closing_fill(order_id=889, closed_cents=400, remaining_cents=200)

    async def foreign_fill_in_flight(_req):
        assert broker._translate_exec_event(_closing_fill(
            order_id=70700000, closed_cents=400, remaining_cents=600)) is None
        broker._exec_events.put_nowait(own_fill)

    broker.on_dispatch = foreign_fill_in_flight
    broker._canned_event = _exec_event(
        _model.ProtoOAExecutionType.ORDER_ACCEPTED,
        order=_make_order(order_id=889, position_id=_PID, closing=True))
    _close(broker, qty=4.0)

    async def run():
        agen = broker.watch_orders()
        try:
            first = await asyncio.wait_for(agen.__anext__(), timeout=5.0)
            with pytest.raises(UnexpectedCancelError):
                await asyncio.wait_for(agen.__anext__(), timeout=5.0)
            return first
        finally:
            await agen.aclose()

    first = asyncio.run(run())
    assert first.order.id == '70700000' and first.fill_qty == pytest.approx(4.0)


def __test_own_close_failing_on_an_unexpected_response_has_an_unknown_outcome__(tmp_path):
    """An unexpected response is no proof the close was refused: it may have
    executed, so a closing fill that follows is claimed and audited, never
    reported as a manual close."""
    broker = _owned_broker(tmp_path)
    calls = _spy_quarantine(broker)
    broker._raise_on_dispatch = ExchangeOrderRejectedError(
        "cTrader close: unexpected response ProtoOAErrorRes")
    with pytest.raises(ExchangeOrderRejectedError):
        _close(broker)
    broker._raise_on_dispatch = None

    out = broker._translate_exec_event(_closing_fill(order_id=892))
    broker._flush_external_interventions()

    assert out is not None and out.leg_type is LegType.CLOSE
    assert calls == []
    assert len(_store_events(broker, 'ctrader_close_claim_ambiguous')) == 1


@pytest.mark.parametrize('own_fill_before_answer', [False, True])
def __test_netting_own_full_close_with_a_foreign_close_taken_for_it_books_the_share__(
        tmp_path, own_fill_before_answer):
    """The bot holds 10 of a 15-unit merged position and closes its 10; while
    that close is in flight the other party closes only its own 5. The fill
    taken for the close lowered the journal share, which caps the bot's own
    fill: its credit must not come off that fill a second time."""
    broker = _HookedBroker(reconcile=_open_eurusd_position(position_id=_PID, volume=1500))
    _open_store(tmp_path, broker)
    _seed_owned_entry(broker)
    calls = _spy_quarantine(broker)
    seen: list = []

    def own_fill():
        seen.append(broker._translate_exec_event(_closing_fill(
            order_id=888, closed_cents=1000, remaining_cents=0, deal_id=8881)))

    async def foreign_fill_in_flight(_req):
        seen.append(broker._translate_exec_event(_closing_fill(
            order_id=70700000, closed_cents=500, remaining_cents=1000)))
        if own_fill_before_answer:
            own_fill()

    broker.on_dispatch = foreign_fill_in_flight
    broker._canned_event = _exec_event(
        _model.ProtoOAExecutionType.ORDER_ACCEPTED,
        order=_make_order(order_id=888, position_id=_PID, closing=True))
    _close(broker, qty=10.0)
    broker.on_dispatch = None
    seen.extend(_released(broker))
    if not own_fill_before_answer:
        own_fill()
    broker._flush_external_interventions()

    assert sum(event.fill_qty for event in seen if event is not None) == pytest.approx(10.0)
    assert calls == []
    assert _store_events(broker, 'ctrader_close_claim_misbooked') == []
    assert broker.store_ctx.get_order('c1').closed_ts_ms is not None


def _own_close_answer(*, cents, executed_ms, remaining_cents, order_id=888):
    """The bot's close answered by its own fill (a correlated ``ORDER_FILLED``)."""
    order = _make_order(order_id=order_id, executed=cents, volume=cents, position_id=_PID,
                        closing=True, status=_model.ProtoOAOrderStatus.ORDER_STATUS_FILLED)
    deal = _model.ProtoOADeal(
        dealId=order_id * 10 + 1, filledVolume=cents, executionPrice=1.1,
        executionTimestamp=executed_ms,
        closePositionDetail=_model.ProtoOAClosePositionDetail(closedVolume=cents))
    event = _exec_event(_model.ProtoOAExecutionType.ORDER_FILLED, order=order, deal=deal)
    event.position.CopyFrom(_protected_position(volume=remaining_cents))
    return event


def _close_with_a_foreign_push_first(broker, *, own_cents, own_ms, own_remaining,
                                     foreign_cents, foreign_ms, foreign_remaining) -> list:
    """The bot closes ``own_cents``; its answer is its own fill. Another party's
    close push is translated while that answer is still being processed, and
    the answer's fill is translated after it, as its re-injected copy is."""
    seen: list = []

    async def foreign_push_first(_req):
        foreign = _closing_fill(order_id=70700000, closed_cents=foreign_cents,
                                remaining_cents=foreign_remaining)
        foreign.deal.executionTimestamp = foreign_ms
        seen.append(broker._translate_exec_event(foreign))

    broker.on_dispatch = foreign_push_first
    broker._canned_event = _own_close_answer(
        cents=own_cents, executed_ms=own_ms, remaining_cents=own_remaining)
    _close(broker, qty=own_cents / 100)
    broker.on_dispatch = None
    seen.extend(_released(broker))
    seen.append(broker._translate_exec_event(broker._canned_event))
    broker._flush_external_interventions()
    return seen


def _merged_broker(tmp_path, *, venue_cents, share):
    broker = _HookedBroker(reconcile=_open_eurusd_position(position_id=_PID,
                                                           volume=venue_cents))
    _open_store(tmp_path, broker)
    _seed_owned_entry(broker)
    broker.store_ctx.upsert_order('c1', qty=share, filled_qty=share)
    return broker


def __test_netting_foreign_close_taken_after_an_own_partial_close_executed_is_not_reported__(
        tmp_path):
    """Bot 20 + other party 10. The bot's close of 10 executes first
    (30 -> 20), then the other party closes its own 10 (20 -> 10); that push is
    taken for the bot's close before the answer is processed. Judged against
    the share the bot's close had already reduced, it took nothing of the
    bot's."""
    broker = _merged_broker(tmp_path, venue_cents=3000, share=20.0)
    calls = _spy_quarantine(broker)

    seen = _close_with_a_foreign_push_first(
        broker, own_cents=1000, own_ms=1_000, own_remaining=2000,
        foreign_cents=1000, foreign_ms=2_000, foreign_remaining=1000)

    assert calls == []
    assert sum(event.fill_qty for event in seen if event is not None) == pytest.approx(10.0)
    assert broker._own_share(_PID) == pytest.approx(10.0)
    assert _store_events(broker, 'ctrader_close_claim_misbooked') == []


def __test_netting_foreign_close_taken_after_an_own_full_close_executed_is_not_reported__(
        tmp_path):
    """Bot 10 + other party 5. The bot's close of its 10 executes first
    (15 -> 5), then the other party closes its own 5 (5 -> 0) and that push,
    taken for the bot's close, flattens the journal. The answer's own fill is
    still the bot's close: the engine ends with exactly the bot's 10 closed."""
    broker = _merged_broker(tmp_path, venue_cents=1500, share=10.0)
    calls = _spy_quarantine(broker)

    seen = _close_with_a_foreign_push_first(
        broker, own_cents=1000, own_ms=1_000, own_remaining=500,
        foreign_cents=500, foreign_ms=2_000, foreign_remaining=0)

    assert calls == []
    assert len(seen) == 2 and seen[1] is not None and seen[1].leg_type is LegType.CLOSE
    assert sum(event.fill_qty for event in seen if event is not None) == pytest.approx(10.0)
    assert broker.store_ctx.get_order('c1').closed_ts_ms is not None
    assert _store_events(broker, 'ctrader_close_claim_misbooked') == []


def __test_netting_venue_stop_after_an_own_full_close_executed_books_only_the_share__(
        tmp_path):
    """Bot 10 + other party 5. The bot's close of its 10 executes first
    (15 -> 5), then the position's stop closes the remaining 5 (5 -> 0) and
    its push is translated before the answer's own fill. The stop took nothing
    of the bot's: the engine ends with exactly the bot's 10 closed."""
    broker = _merged_broker(tmp_path, venue_cents=1500, share=10.0)
    calls = _spy_quarantine(broker)
    seen: list = []

    async def stop_push_first(_req):
        stop = _closing_fill(order_id=70600000, closed_cents=500, remaining_cents=0,
                             order_type=_model.ProtoOAOrderType.STOP_LOSS_TAKE_PROFIT)
        stop.deal.executionTimestamp = 2_000
        seen.append(broker._translate_exec_event(stop))

    broker.on_dispatch = stop_push_first
    broker._canned_event = _own_close_answer(
        cents=1000, executed_ms=1_000, remaining_cents=500)
    _close(broker, qty=10.0)
    broker.on_dispatch = None
    seen.extend(_released(broker))
    seen.append(broker._translate_exec_event(broker._canned_event))
    broker._flush_external_interventions()

    assert calls == []
    assert sum(event.fill_qty for event in seen if event is not None) == pytest.approx(10.0)
    assert _store_events(broker, 'ctrader_close_claim_misbooked') == []


def __test_netting_close_before_the_own_answer_fill_is_translated_sees_the_true_share__(
        tmp_path):
    """Bot 20 + other party 10. The bot's close of 10 executes first
    (30 -> 20), the other party closes its own 10 (20 -> 10) and that push is
    taken for the bot's close. Before the answer's own fill is translated,
    someone closes 5 more (10 -> 5): that took the bot's share, which the
    claim's credit and the pending own fill must not reduce twice."""
    broker = _merged_broker(tmp_path, venue_cents=3000, share=20.0)
    calls = _spy_quarantine(broker)
    seen: list = []

    async def foreign_push_first(_req):
        foreign = _closing_fill(order_id=70700000, closed_cents=1000, remaining_cents=1000)
        foreign.deal.executionTimestamp = 2_000
        seen.append(broker._translate_exec_event(foreign))

    broker.on_dispatch = foreign_push_first
    broker._canned_event = _own_close_answer(
        cents=1000, executed_ms=1_000, remaining_cents=2000)
    _close(broker, qty=10.0)
    broker.on_dispatch = None
    seen.extend(_released(broker))
    later = _closing_fill(order_id=70800000, closed_cents=500, remaining_cents=500)
    later.deal.executionTimestamp = 3_000
    seen.append(broker._translate_exec_event(later))
    seen.append(broker._translate_exec_event(broker._canned_event))
    broker._flush_external_interventions()

    assert len(calls) == 1 and calls[0][1]['order_id'] == 70800000
    assert calls[0][1]['booked_qty'] == pytest.approx(5.0)
    assert sum(event.fill_qty for event in seen if event is not None) == pytest.approx(15.0)
    assert broker._own_share(_PID) == pytest.approx(5.0)


def __test_netting_close_taken_before_an_own_close_executed_is_still_reported__(tmp_path):
    """The bot holds the whole 20. Someone closes 5 (20 -> 15) before the bot's
    close of 10 executes (15 -> 5): that close took the bot's share."""
    broker = _merged_broker(tmp_path, venue_cents=2000, share=20.0)
    calls = _spy_quarantine(broker)

    seen = _close_with_a_foreign_push_first(
        broker, own_cents=1000, own_ms=2_000, own_remaining=500,
        foreign_cents=500, foreign_ms=1_000, foreign_remaining=1500)

    assert len(calls) == 1
    assert calls[0][1]['order_id'] == 70700000
    assert calls[0][1]['booked_qty'] == pytest.approx(5.0)
    assert sum(event.fill_qty for event in seen if event is not None) == pytest.approx(15.0)
    assert broker._own_share(_PID) == pytest.approx(5.0)


def __test_netting_close_taken_in_the_same_ms_as_an_own_close_is_audited__(tmp_path):
    """The bot's close and another party's close executed in the same
    millisecond: whether that close took any of the bot's share depends on
    their order, which nothing tells. ERROR and an audit event, no report."""
    broker = _merged_broker(tmp_path, venue_cents=3000, share=20.0)
    calls = _spy_quarantine(broker)

    _close_with_a_foreign_push_first(
        broker, own_cents=1000, own_ms=1_000, own_remaining=2000,
        foreign_cents=1000, foreign_ms=1_000, foreign_remaining=1000)

    assert calls == []
    audits = _store_events(broker, 'ctrader_close_share_ambiguous')
    assert len(audits) == 1
    assert audits[0]['low'] == pytest.approx(0.0) and audits[0]['high'] == pytest.approx(10.0)


def _own_close_fill_lost(tmp_path, *, answer_lost):
    """Bot 20 + other party 12. The bot's close of 10 executes (32 -> 22), but
    its fill never reaches the bot: the answer is lost (and the close's claim
    grace ran out), or the close was accepted and its fill push lost."""
    broker = _merged_broker(tmp_path, venue_cents=3200, share=20.0)
    calls = _spy_quarantine(broker)
    if answer_lost:
        broker._raise_on_dispatch = OrderDispositionUnknownError(
            "close timed out", client_order_id="x")
        with pytest.raises(OrderDispositionUnknownError):
            _close(broker, qty=10.0)
        broker._raise_on_dispatch = None
        for record in broker._own_closes:
            record.expires_at = time.monotonic() - 1.0
    else:
        broker._canned_event = _exec_event(
            _model.ProtoOAExecutionType.ORDER_ACCEPTED,
            order=_make_order(order_id=888, position_id=_PID, closing=True))
        _close(broker, qty=10.0)
        broker._canned_event = None
    return broker, calls


@pytest.mark.parametrize('answer_lost', [True, False])
def __test_netting_foreign_close_after_an_own_close_s_fill_was_lost_is_audited__(
        tmp_path, answer_lost):
    """The journal still counts the bot's 20, while the bot holds only 10 if
    its close executed. The other party then closes its own 12 (22 -> 10):
    the evidence cannot tell that it took any of the bot's share. ERROR and
    an audit event, no report."""
    broker, calls = _own_close_fill_lost(tmp_path, answer_lost=answer_lost)

    out = broker._translate_exec_event(_closing_fill(
        order_id=70400000, closed_cents=1200, remaining_cents=1000))
    broker._flush_external_interventions()

    assert calls == []
    assert out is None, "booked as if the bot's close executed: none of its 10 was taken"
    audits = _store_events(broker, 'ctrader_close_share_ambiguous')
    assert len(audits) == 1
    assert audits[0]['low'] == pytest.approx(0.0) and audits[0]['high'] == pytest.approx(10.0)


@pytest.mark.parametrize('answer_lost', [True, False])
def __test_netting_foreign_close_beyond_an_own_close_s_lost_fill_is_reported__(
        tmp_path, answer_lost):
    """Same, but the other party closes 16 (22 -> 6): even if the bot's close
    executed, 4 of the bot's 10 were taken."""
    broker, calls = _own_close_fill_lost(tmp_path, answer_lost=answer_lost)

    out = broker._translate_exec_event(_closing_fill(
        order_id=70400000, closed_cents=1600, remaining_cents=600))
    broker._flush_external_interventions()

    assert len(calls) == 1 and calls[0][1]['order_id'] == 70400000
    assert out is not None and out.fill_qty == pytest.approx(4.0)


def __test_netting_own_close_fill_delivered_late_ends_its_uncertainty__(tmp_path):
    """The accepted close's fill arrives after all: the journal holds the bot's
    10, and a later foreign close of 14 (22 -> 8) took 2 of them."""
    broker, calls = _own_close_fill_lost(tmp_path, answer_lost=False)
    own = broker._translate_exec_event(_closing_fill(
        order_id=888, closed_cents=1000, remaining_cents=2200))
    assert own is not None and own.fill_qty == pytest.approx(10.0)
    assert broker._unresolved_own_close(_PID) == pytest.approx(0.0)

    out = broker._translate_exec_event(_closing_fill(
        order_id=70400000, closed_cents=1400, remaining_cents=800))
    broker._flush_external_interventions()

    assert len(calls) == 1 and calls[0][1]['booked_qty'] == pytest.approx(2.0)
    assert out is not None and out.fill_qty == pytest.approx(2.0)


@pytest.mark.parametrize('exec_type', [_model.ProtoOAExecutionType.ORDER_CANCELLED,
                                       _model.ProtoOAExecutionType.ORDER_REJECTED])
def __test_netting_own_close_the_venue_ended_unfilled_runs_unseen_no_more__(
        tmp_path, exec_type):
    broker, _calls = _own_close_fill_lost(tmp_path, answer_lost=False)
    assert broker._unresolved_own_close(_PID) == pytest.approx(10.0)

    broker._translate_exec_event(_exec_event(
        exec_type, order=_make_order(order_id=888, position_id=_PID, closing=True)))

    assert broker._unresolved_own_close(_PID) == pytest.approx(0.0)


# === Report delivery: a second report on the same position ===============

def __test_second_report_on_a_position_lost_with_its_process_is_replayed__(tmp_path):
    """A part close was reported and handled; after a restart a full close of
    the same position is queued, but the process dies before delivering it."""
    broker = _owned_broker(tmp_path)
    broker._hedging_enabled = True
    calls = _spy_quarantine(broker)
    assert broker._translate_exec_event(_closing_fill(
        order_id=70400000, closed_cents=400, remaining_cents=600)) is not None
    broker._flush_external_interventions()
    assert len(calls) == 1
    broker.store_ctx.close()

    restarted = _FakeBroker(reconcile=_open_eurusd_position(position_id=_PID))
    _open_store(tmp_path, restarted)
    restarted._hedging_enabled = True
    restarted_calls = _spy_quarantine(restarted)
    restarted._flush_external_interventions()
    assert restarted_calls == []
    assert restarted._translate_exec_event(_closing_fill(
        order_id=70400001, closed_cents=600, deal_id=70400002)) is not None
    restarted.store_ctx.close()

    third = _FakeBroker(reconcile=_open_eurusd_position(position_id=_PID))
    _open_store(tmp_path, third)
    third_calls = _spy_quarantine(third)
    third._flush_external_interventions()

    assert len(third_calls) == 1
    assert third_calls[0][1]['order_id'] == 70400001


# === NETTING: a position whose bot share is not known ======================

def _unknown_share_broker(tmp_path, broker_cls=_FakeBroker, *, hedged=False):
    """The bot closes a startup-adopted 15-unit position no entry row of the
    run links: only its dispatch record attributes closing fills to it."""
    broker = broker_cls(reconcile=_open_eurusd_position(position_id=_PID, volume=1500))
    _open_store(tmp_path, broker)
    broker._hedging_enabled = hedged
    broker._close_dispatch_pine_by_position[_PID] = 'L'
    return broker


@pytest.mark.parametrize('hedged', [False, True])
def __test_close_of_a_position_whose_bot_share_is_not_known__(tmp_path, hedged):
    """NETTING: nothing proves someone's close of 5 took the bot's part, so it
    is booked as the venue shows it with an ERROR and an audit, never
    reported. A HEDGED position has one owner: reported."""
    broker = _unknown_share_broker(tmp_path, hedged=hedged)
    calls = _spy_quarantine(broker)

    out = broker._translate_exec_event(_closing_fill(
        order_id=70400000, closed_cents=500, remaining_cents=1000))
    broker._flush_external_interventions()

    assert out is not None and out.fill_qty == pytest.approx(5.0)
    audits = _store_events(broker, 'ctrader_close_share_unknown')
    if hedged:
        assert len(calls) == 1 and audits == []
    else:
        assert calls == []
        assert len(audits) == 1
        assert audits[0]['order_id'] == 70400000
        assert audits[0]['booked_qty'] == pytest.approx(5.0)


def __test_netting_close_taken_for_an_own_close_of_an_unknown_share_is_audited__(tmp_path):
    """A foreign close fills while the bot's close of the adopted position is
    in flight; the answer names the bot's order, so the taken fill was someone
    else's — but with the share unknown it is audited, not reported."""
    broker = _unknown_share_broker(tmp_path, _HookedBroker)
    calls = _spy_quarantine(broker)

    async def foreign_fill_in_flight(_req):
        out = broker._translate_exec_event(_closing_fill(
            order_id=70700000, closed_cents=400, remaining_cents=1100))
        assert out is None, "held until the close is answered"

    broker.on_dispatch = foreign_fill_in_flight
    broker._canned_event = _exec_event(
        _model.ProtoOAExecutionType.ORDER_ACCEPTED,
        order=_make_order(order_id=889, position_id=_PID, closing=True))
    _close(broker, qty=4.0)
    released = _released(broker)
    broker._flush_external_interventions()

    assert len(released) == 1 and released[0].leg_type is LegType.CLOSE
    assert calls == []
    audits = _store_events(broker, 'ctrader_close_share_unknown')
    assert len(audits) == 1 and audits[0]['order_id'] == 70700000


# === Fired protection: the field carrying a level is not trusted ==========

@pytest.mark.parametrize('stop, limit', [(1.3, None), (None, 1.1), (1.3, 1.1)])
def __test_own_protection_firing_is_not_reported_whichever_field_carries_it__(
        tmp_path, stop, limit):
    """The bot's own SL 1.1 / TP 1.3 fire; the fill push reports them in the
    other order field. Which field carries which level is not measured."""
    broker = _guarded_broker(tmp_path)
    calls = _spy_quarantine(broker)

    out = broker._translate_exec_event(_sltp_fill(stop=stop, limit=limit))
    broker._flush_external_interventions()

    assert out is not None and out.fill_qty == pytest.approx(10.0)
    assert calls == []


@pytest.mark.parametrize('stop, limit', [(1.3, 1.05), (1.05, 1.3)])
def __test_foreign_level_firing_beside_an_own_one_is_reported_in_either_field__(
        tmp_path, stop, limit):
    broker = _guarded_broker(tmp_path)
    calls = _spy_quarantine(broker)

    broker._translate_exec_event(_sltp_fill(stop=stop, limit=limit))
    broker._flush_external_interventions()

    assert len(calls) == 1


def __test_foreign_take_profit_firing_beside_an_own_trailing_stop_is_reported__(tmp_path):
    """Under the bot's own trailing stop one fired price may be where the stop
    trailed to, never two."""
    broker = _FakeBroker()
    broker._last_bid = 1.2
    _open_store(tmp_path, broker)
    _seed_owned_entry(broker)
    broker._wire = object()
    _set_venue(broker)
    asyncio.run(broker.execute_exit(_envelope(ExitIntent(
        pine_id="Exit", from_entry="L", symbol="EURUSD", side="sell", qty=10.0,
        trail_offset=0.01))))
    calls = _spy_quarantine(broker)

    broker._translate_exec_event(_sltp_fill(stop=1.234, limit=1.35))
    broker._flush_external_interventions()

    assert len(calls) == 1


@pytest.mark.parametrize('static_confirmed, reported', [
    # The venue confirmed the static stop: no trailing stop of the bot's is
    # on the position any more, so the moved stop cannot be one that trailed.
    (True, True),
    # The static write's outcome is unknown: the trailing stop may still be
    # the position's, so one fired price may be where it trailed to.
    (False, False),
])
def __test_stop_moved_and_fired_after_the_bot_left_its_trailing_stop_is_judged_static__(
        tmp_path, static_confirmed, reported):
    """The bot trailed its stop, then switched to a static SL 1.1 / TP 1.3.
    Someone moves the SL to 1.05 and it fires before any observation."""
    broker = _FakeBroker()
    broker._last_bid = 1.2
    _open_store(tmp_path, broker)
    _seed_owned_entry(broker)
    broker._wire = object()
    _set_venue(broker)
    trailing = ExitIntent(pine_id="Exit", from_entry="L", symbol="EURUSD", side="sell",
                          qty=10.0, tp_price=1.3, trail_offset=0.01)
    asyncio.run(broker.execute_exit(_envelope(trailing)))
    if not static_confirmed:
        broker._raise_on_dispatch = _unknown_amend()
    try:
        asyncio.run(broker.modify_exit(
            _envelope(trailing),
            _envelope(ExitIntent(pine_id="Exit", from_entry="L", symbol="EURUSD",
                                 side="sell", qty=10.0, tp_price=1.3, sl_price=1.1),
                      run_tag='cd34')))
    except OrderDispositionUnknownError:
        pass
    broker._raise_on_dispatch = None
    calls = _spy_quarantine(broker)

    broker._translate_exec_event(_sltp_fill(stop=1.05, limit=1.3))
    broker._flush_external_interventions()

    assert len(calls) == (1 if reported else 0)


# === Share bounds: only entries that can add to the position ==============

def __test_netting_close_below_the_share_during_an_entry_on_another_symbol_is_reported__(
        tmp_path):
    """An own entry in flight on another symbol cannot change the share of
    this position: a close that provably took the bot's volume is reported."""
    broker = _HookedBroker(reconcile=_open_eurusd_position(position_id=_PID))
    _open_store(tmp_path, broker)
    _seed_owned_entry(broker)
    calls = _spy_quarantine(broker)
    seen: list = []

    async def close_in_flight(_req):
        seen.append(broker._translate_exec_event(_closing_fill(
            order_id=70400000, closed_cents=500, remaining_cents=500)))

    broker.on_dispatch = close_in_flight
    asyncio.run(broker.execute_entry(_envelope(EntryIntent(
        pine_id="G", symbol="GBPUSD", side="sell", qty=10.0,
        order_type=OrderType.MARKET))))
    broker._flush_external_interventions()

    assert seen[0] is not None and seen[0].fill_qty == pytest.approx(5.0)
    assert len(calls) == 1
    assert _store_events(broker, 'ctrader_close_share_ambiguous') == []


def __test_hedged_close_below_the_share_during_an_own_entry_is_reported__(tmp_path):
    """A HEDGED entry always opens a position of its own: it never widens the
    share of the leg someone closes meanwhile."""
    broker = _HookedBroker(reconcile=_open_eurusd_position(position_id=_PID))
    _open_store(tmp_path, broker)
    _seed_owned_entry(broker)
    broker._hedging_enabled = True
    calls = _spy_quarantine(broker)
    seen: list = []

    async def close_in_flight(_req):
        seen.append(broker._translate_exec_event(_closing_fill(
            order_id=70400000, closed_cents=500, remaining_cents=500)))

    broker.on_dispatch = close_in_flight
    asyncio.run(broker.execute_entry(_envelope(EntryIntent(
        pine_id="S", symbol="EURUSD", side="sell", qty=10.0,
        order_type=OrderType.MARKET))))
    broker._flush_external_interventions()

    assert seen[0] is not None and seen[0].fill_qty == pytest.approx(5.0)
    assert len(calls) == 1


# === Bare positions: the mark survives a restart ==========================

def _bare_after_clear(tmp_path):
    """The bot attached SL 1.1 / TP 1.3, then cleared the bracket."""
    broker = _guarded_broker(tmp_path)
    _set_venue(broker, sl=1.1, tp=1.3)
    asyncio.run(broker.execute_cancel(_envelope(CancelIntent(
        pine_id='Exit', symbol='EURUSD', from_entry='L'))))
    return broker


def _restart(broker) -> _FakeBroker:
    restarted = _FakeBroker(reconcile=broker._reconcile_res)
    restarted.store_ctx = broker.store_ctx
    restarted._wire = object()
    return restarted


def _apply_resume(broker, resume_ts_ms: int) -> None:
    """Apply an operator resume to a fresh process the way the engine does:
    the persisted protection baselines are voided before the plugin first
    uses its guard."""
    rebaseline_after_resume(broker.store_ctx)
    broker.operator_resume_ts_ms = resume_ts_ms


def __test_foreign_edit_pushed_before_the_first_pass_after_a_resume_is_reported__(tmp_path):
    """After an operator resume the venue as it stands is the new baseline.
    Someone moves the stop right after the stream starts: the pushes of that
    edit, queued before any reconcile pass, are judged against the snapshot
    the stream took first, never taken as the baseline themselves."""
    broker = _guarded_broker(tmp_path, sl=1.1, tp=1.3)
    restarted = _restart(broker)
    _set_venue(restarted, sl=1.1, tp=1.3)
    _apply_resume(restarted, int(time.time() * 1000) - 1)
    calls = _spy_quarantine(restarted)

    async def start_stream():
        restarted._exec_events = asyncio.Queue()
        restarted._exec_events.put_nowait(_replaced_push(sl=1.05, tp=1.3))
        restarted._exec_events.put_nowait(_replaced_push(sl=1.05, tp=1.3))
        agen = restarted.watch_orders()
        try:
            with pytest.raises(asyncio.TimeoutError):
                await asyncio.wait_for(agen.__anext__(), timeout=0.05)
        finally:
            await agen.aclose()

    asyncio.run(start_stream())

    assert len(calls) == 1
    assert calls[0][1]['expected'][:2] == pytest.approx([1.1, 1.3])
    assert calls[0][1]['observed'][:2] == pytest.approx([1.05, 1.3])


def __test_protection_firing_on_a_bare_position_after_a_restart_is_reported__(tmp_path):
    restarted = _restart(_bare_after_clear(tmp_path))
    calls = _spy_quarantine(restarted)

    out = restarted._translate_exec_event(_sltp_fill(stop=1.0))
    restarted._flush_external_interventions()

    assert out is not None and out.fill_qty == pytest.approx(10.0)
    assert len(calls) == 1 and calls[0][1]['bare'] is True


def _nothing_to_amend() -> ExchangeOrderRejectedError:
    reject = ExchangeOrderRejectedError("cTrader rejected the order: Nothing to amend.")
    reject.__cause__ = CTraderProtocolError("INVALID_REQUEST", "Nothing to amend.")
    return reject


def __test_foreign_removal_the_bot_s_own_clear_finds_bare_is_reported__(tmp_path):
    """Someone removes the bot's bracket and the bot then clears it itself:
    the venue answers ``Nothing to amend``. No own write removed the bracket,
    so the clear does not make the bot's protection empty: the guard keeps
    the bracket and the next snapshots report the removal."""
    broker = _guarded_broker(tmp_path)
    calls = _spy_quarantine(broker)
    _set_venue(broker)
    _snapshot_pass(broker)
    assert calls == []

    broker._raise_on_dispatch = _nothing_to_amend()
    _clear_bracket(broker)
    broker._raise_on_dispatch = None
    for _ in range(3):
        _snapshot_pass(broker)

    assert len(calls) == 1
    assert calls[0][1]['expected'][:2] == pytest.approx([1.1, 1.3])
    assert calls[0][1]['observed'][:2] == [None, None]
    assert _PID not in broker._bare_positions


def __test_own_clear_repeated_on_a_position_its_first_clear_left_bare_is_no_edit__(
        tmp_path):
    """Live incident: the bot's first clear already stripped the bracket and a
    retry clears again; ``Nothing to amend`` is the clear's goal state."""
    broker = _guarded_broker(tmp_path)
    calls = _spy_quarantine(broker)
    _clear_bracket(broker)
    _set_venue(broker)

    broker._raise_on_dispatch = _nothing_to_amend()
    _clear_bracket(broker)
    broker._raise_on_dispatch = None
    for _ in range(3):
        _snapshot_pass(broker)

    assert calls == []
    assert _PID in broker._bare_positions
    _set_venue(broker, sl=1.0)
    for _ in range(2):
        _snapshot_pass(broker)
    assert len(calls) == 1


def _guard_state(broker) -> tuple:
    """The protection bookkeeping one amend of position ``_PID`` leaves behind."""
    key = f"position:{_PID}"
    saved = dict((broker.store_ctx.get_order('c1').extras or {})['protection_levels'])
    saved.pop('written_at', None)
    return (saved, key in broker._protection_baselined, _PID in broker._bare_positions,
            _PID in broker._unguarded_protection, broker._protection_in_flight.get(key),
            broker._own_protection_levels.get(key))


def _merged_amend(broker, *, sl, tp, trail_offset=None) -> None:
    asyncio.run(broker.amend_bracket(
        "EURUSD", str(_PID), side="sell", tp_price=tp, sl_price=sl,
        trail_offset=trail_offset, qty=1.0, coid="coid-merged"))


@pytest.mark.parametrize('levels', [(1.1, 1.3), (1.1, None), (1.05, 1.3)])
def __test_amend_the_venue_has_nothing_to_amend_for_settles_like_a_landed_one__(
        tmp_path, levels):
    """The core re-sends a leg's merged protection: a co-owner's unchanged
    level, or the leg's whole current protection. ``Nothing to amend`` says the
    leg already carries exactly the requested levels: no reject (which would
    flatten the position on an attach), and the guard ends where a landed
    amend of the same levels leaves it."""
    sl, tp = levels
    landed = _guarded_broker(tmp_path / 'landed')
    _merged_amend(landed, sl=sl, tp=tp)
    answered = _guarded_broker(tmp_path / 'answered')
    calls = _spy_quarantine(answered)

    answered._raise_on_dispatch = _nothing_to_amend()
    _merged_amend(answered, sl=sl, tp=tp)
    answered._raise_on_dispatch = None

    assert _guard_state(answered) == _guard_state(landed)
    _set_venue(answered, sl=sl, tp=tp)
    for _ in range(3):
        _snapshot_pass(answered)
    assert calls == []


def __test_attach_the_venue_has_nothing_to_amend_for_is_no_attach_reject__(tmp_path):
    """The attach path writes through the same guard: ``Nothing to amend``
    returns the bracket legs instead of a reject that flattens the position."""
    broker = _guarded_broker(tmp_path)
    broker._raise_on_dispatch = _nothing_to_amend()
    intent = ExitIntent(pine_id="Exit", from_entry="L", symbol="EURUSD",
                        side="sell", qty=10.0, tp_price=1.3, sl_price=1.1)

    legs = asyncio.run(broker.execute_exit(_envelope(intent)))

    assert legs


def __test_other_invalid_request_on_a_levelled_amend_still_rejects__(tmp_path):
    """Only the ``Nothing to amend`` answer is benign: any other
    ``INVALID_REQUEST`` stays a reject, and its levels are not the bot's."""
    broker = _guarded_broker(tmp_path)
    before = _guard_state(broker)[0]['writes']
    reject = ExchangeOrderRejectedError("cTrader rejected the order: bad stop")
    reject.__cause__ = CTraderProtocolError("INVALID_REQUEST", "Stop loss is invalid.")
    broker._raise_on_dispatch = reject

    with pytest.raises(ExchangeOrderRejectedError):
        _merged_amend(broker, sl=1.05, tp=1.3)

    assert _guard_state(broker)[0]['writes'] == before


def __test_unguarded_write_the_venue_has_nothing_to_amend_for_counts_as_landed__(
        tmp_path):
    """A write outside the guard (a trailing stop without an anchor) answered
    ``Nothing to amend`` is no reject either: it counts as landed."""
    broker = _guarded_broker(tmp_path)
    broker._last_bid = None
    broker._raise_on_dispatch = _nothing_to_amend()

    _merged_amend(broker, sl=None, tp=1.3, trail_offset=0.002)

    assert _PID in broker._unguarded_baseline
    assert not broker._protection_guard().known(f"position:{_PID}")


def __test_bare_mark_from_before_an_operator_resume_is_accepted__(tmp_path):
    """The operator resumed the run: whatever protection the bare position
    carried then is accepted, so it firing later is not reported."""
    restarted = _restart(_bare_after_clear(tmp_path))
    _apply_resume(restarted, int(time.time() * 1000) + 1)
    calls = _spy_quarantine(restarted)

    restarted._translate_exec_event(_sltp_fill(stop=1.0))
    restarted._flush_external_interventions()

    assert calls == []


def _bare_mark(broker, coid='c1') -> dict:
    return (broker.store_ctx.get_order(coid).extras or {})['protection_bare']


def _resumed(broker) -> _FakeBroker:
    """A restart that applied an operator resume right after the bare mark."""
    resumed = _restart(broker)
    _apply_resume(resumed, _bare_mark(broker)['at_ms'])
    resumed._apply_adoption_baseline(resumed._reconcile_res)
    return resumed


def __test_bare_mark_an_operator_resume_voided_stays_void_after_a_later_restart__(tmp_path):
    """Someone protected the bare position while the bot was quarantined and
    the operator resumed: the process that applied the resume drops the mark,
    so the accepted protection firing after a later plain restart is the
    venue's."""
    broker = _bare_after_clear(tmp_path)
    _set_venue(broker, sl=1.0)
    resumed = _resumed(broker)
    assert 'protection_bare' not in (resumed.store_ctx.get_order('c1').extras or {})
    later = _restart(resumed)
    calls = _spy_quarantine(later)

    out = later._translate_exec_event(_sltp_fill(stop=1.0))
    later._flush_external_interventions()

    assert out is not None and calls == []


@pytest.mark.parametrize('later_restart', [False, True])
def __test_position_still_bare_at_an_operator_resume_is_marked_again__(
        tmp_path, later_restart):
    """The venue the operator accepted shows the position without protection:
    it stays bare, so a protection someone adds later and that fires is
    reported, in the resumed process and after a later restart alike."""
    broker = _bare_after_clear(tmp_path)
    _set_venue(broker)
    process = _resumed(broker)
    if later_restart:
        process = _restart(process)
    calls = _spy_quarantine(process)

    process._translate_exec_event(_sltp_fill(stop=1.0))
    process._flush_external_interventions()

    assert len(calls) == 1 and calls[0][1]['bare'] is True


@pytest.mark.parametrize('later_restart', [False, True])
def __test_protection_added_to_a_position_still_bare_at_an_operator_resume_is_reported__(
        tmp_path, later_restart):
    """The operator accepted the position without protection: a stop someone
    adds after the resume changes the bot's protection."""
    broker = _bare_after_clear(tmp_path)
    _set_venue(broker)
    process = _resumed(broker)
    if later_restart:
        process = _restart(process)
    calls = _spy_quarantine(process)
    _snapshot_pass(process)
    assert calls == []

    _set_venue(process, sl=1.0)
    _snapshot_pass(process)
    _snapshot_pass(process)

    assert len(calls) == 1


def __test_bare_mark_of_a_working_entry_fill_survives_a_restart__(tmp_path):
    """The bot's LIMIT entry filled into a position without protection: the
    mark lands on the entry row the fill links, so a restarted process still
    reports a protection someone else adds and that fires."""
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    _dispatch_limit_entry(broker, order_id=111)
    fill = _exec_event(
        _model.ProtoOAExecutionType.ORDER_FILLED,
        order=_make_order(order_id=111, executed=1000, position_id=_PID,
                          order_type=_model.ProtoOAOrderType.LIMIT,
                          status=_model.ProtoOAOrderStatus.ORDER_STATUS_FILLED),
        deal=_model.ProtoOADeal(dealId=5151, filledVolume=1000, executionPrice=1.2))
    fill.position.CopyFrom(_protected_position(volume=1000))
    assert broker._translate_exec_event(fill) is not None
    restarted = _restart(broker)
    calls = _spy_quarantine(restarted)

    restarted._translate_exec_event(_sltp_fill(limit=1.25))
    restarted._flush_external_interventions()

    assert len(calls) == 1 and calls[0][1]['bare'] is True


def __test_native_failsafe_on_a_bare_position_is_never_foreign_after_a_restart__(tmp_path):
    broker = _bare_after_clear(tmp_path)
    broker.store_ctx.upsert_order('c1', exchange_order_id=str(_PID))
    asyncio.run(broker.publish_native_failsafe_sl(NativeBracketSnapshot(
        parent_entry_dispatch_ref='c1', symbol='EURUSD', parent_side='long',
        stop_level=1.08, profit_level=None, trailing_stop=None, generation=1)))
    restarted = _restart(broker)
    calls = _spy_quarantine(restarted)

    restarted._translate_exec_event(_sltp_fill(stop=1.08))
    restarted._flush_external_interventions()

    assert calls == []


def __test_own_bracket_on_a_bare_position_ends_the_mark_across_a_restart__(tmp_path):
    broker = _bare_after_clear(tmp_path)
    asyncio.run(broker.execute_exit(_envelope(ExitIntent(
        pine_id="Exit2", from_entry="L", symbol="EURUSD", side="sell", qty=10.0,
        tp_price=1.4, sl_price=1.05))))
    restarted = _restart(broker)
    calls = _spy_quarantine(restarted)

    restarted._translate_exec_event(_sltp_fill(stop=1.05))
    restarted._flush_external_interventions()

    assert calls == []


def __test_protection_firing_on_a_position_a_recovered_fill_opened_bare_is_reported__(
        tmp_path):
    """The stream missed the bot's working entry's fill; the reconcile pass
    recovered it on a position that carries no protection."""
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    _dispatch_limit_entry(broker, order_id=70211174)
    broker._wire = object()
    res = _oa.ProtoOAReconcileRes()
    # The snapshot prices the fill (``executionPrice``): an unpriced one is
    # not bookable and is not recovered from the snapshot alone.
    res.order.append(_make_order(order_id=70211174, volume=1000, executed=500,
                                 position_id=_PID, limit=1.2, price=1.2,
                                 order_type=_model.ProtoOAOrderType.LIMIT))
    res.position.append(_protected_position(volume=500))
    broker._reconcile_res = res
    assert len(_snapshot_pass(broker)) == 1
    calls = _spy_quarantine(broker)

    broker._translate_exec_event(_sltp_fill(stop=1.0))
    broker._flush_external_interventions()

    assert len(calls) == 1 and calls[0][1]['bare'] is True


# === Pending entries: overlapping amends, missed edits, other attributes ==

def _modify_long(broker, *, limit, on_dispatch=None):
    broker.on_dispatch = on_dispatch
    old = EntryIntent(pine_id='Long', symbol='EURUSD', side='buy', qty=10.0,
                      order_type=OrderType.LIMIT, limit=1.20)
    new = EntryIntent(pine_id='Long', symbol='EURUSD', side='buy', qty=10.0,
                      order_type=OrderType.LIMIT, limit=limit)
    asyncio.run(broker.modify_entry(_envelope(old), _envelope(new, run_tag='cd34')))
    broker.on_dispatch = None


def __test_foreign_amend_pushed_while_an_own_amend_is_in_flight_is_reported_after_it__(
        tmp_path):
    broker = _HookedBroker()
    _open_store(tmp_path, broker)
    _dispatch_limit_entry(broker)
    calls = _spy_quarantine(broker)

    async def foreign_in_flight(_req):
        broker._translate_exec_event(_replaced_entry(limit=1.15))

    _modify_long(broker, limit=1.18, on_dispatch=foreign_in_flight)
    assert calls == []
    broker._flush_external_interventions()

    assert len(calls) == 1
    assert calls[0][1]['observed'][0] == pytest.approx(1.15)


@pytest.mark.parametrize('refused', [True, False])
def __test_terms_of_a_refused_own_amend_are_not_the_bot_s__(tmp_path, refused):
    """The venue refused the amend: the order never carried its terms by the
    bot's hand, so someone else's edit to exactly them is reported. An amend
    of unknown outcome may have applied: its terms stay the bot's."""
    broker = _HookedBroker()
    _open_store(tmp_path, broker)
    _dispatch_limit_entry(broker)
    calls = _spy_quarantine(broker)
    broker._raise_on_dispatch = (_position_locked_reject() if refused else
                                 OrderDispositionUnknownError("timed out", client_order_id="x"))
    with pytest.raises((ExchangeOrderRejectedError, OrderDispositionUnknownError)):
        _modify_long(broker, limit=1.18)
    broker._raise_on_dispatch = None

    broker._translate_exec_event(_replaced_entry(limit=1.18))
    broker._flush_external_interventions()

    assert len(calls) == (1 if refused else 0)
    broker._translate_exec_event(_replaced_entry(limit=1.2))
    assert len(calls) == (1 if refused else 0)


def __test_own_amend_echo_pushed_while_it_is_in_flight_is_never_reported__(tmp_path):
    broker = _HookedBroker()
    _open_store(tmp_path, broker)
    _dispatch_limit_entry(broker)
    calls = _spy_quarantine(broker)

    async def echo_in_flight(_req):
        broker._translate_exec_event(_replaced_entry(limit=1.18))

    _modify_long(broker, limit=1.18, on_dispatch=echo_in_flight)
    broker._flush_external_interventions()

    assert calls == []
    assert broker._replaced_during_amend == {}


def _amend_answer(**fields):
    """The venue's answer to the bot's amend of its LIMIT entry to 1.18."""
    answer = _make_order(order_id=111, order_type=_model.ProtoOAOrderType.LIMIT, limit=1.18)
    for name, value in fields.items():
        setattr(answer, name, value)
    return _exec_event(_model.ProtoOAExecutionType.ORDER_REPLACED, order=answer)


def __test_foreign_attribute_pushed_during_an_own_amend_is_not_taken_from_its_answer__(
        tmp_path):
    """Someone adds a stop-loss to the bot's working entry; its push arrives
    while the bot's own price amend is in flight, and the amend's answer shows
    the stop-loss the venue kept. It was there before the amend: someone
    else's, reported once the amend is answered."""
    broker = _HookedBroker()
    _open_store(tmp_path, broker)
    _dispatch_limit_entry(broker)
    calls = _spy_quarantine(broker)
    broker._canned_event = _amend_answer(stopLoss=1.1)

    async def foreign_in_flight(_req):
        push = _replaced_entry(limit=1.2)
        push.order.stopLoss = 1.1
        broker._translate_exec_event(push)

    _modify_long(broker, limit=1.18, on_dispatch=foreign_in_flight)
    broker._flush_external_interventions()

    assert len(calls) == 1
    assert calls[0][1]['observed_attrs'][0] == pytest.approx(1.1)


def __test_foreign_attribute_a_snapshot_saw_before_an_own_amend_is_still_reported__(
        tmp_path):
    """The stream is down: someone adds an expiry to the bot's working entry,
    one snapshot sees it, then the bot amends the price and the answer shows
    the expiry. Later snapshots confirm someone else's edit."""
    broker = _HookedBroker()
    _open_store(tmp_path, broker)
    _dispatch_limit_entry(broker)
    broker._wire = object()
    calls = _spy_quarantine(broker)
    expiry = 1_900_000_000_000
    _working_entry_snapshot(broker, expirationTimestamp=expiry)
    _snapshot_pass(broker)
    broker._canned_event = _amend_answer(expirationTimestamp=expiry)
    _modify_long(broker, limit=1.18)
    broker._own_amend_settled_at[111] -= 1.0

    _working_entry_snapshot(broker, limitPrice=1.18, expirationTimestamp=expiry)
    for _ in range(3):
        _snapshot_pass(broker)

    assert len(calls) == 1
    assert _store_events(broker, 'ctrader_order_attrs_unexplained') == []


def __test_attribute_first_shown_by_an_own_amend_s_answer_is_audited_not_reported__(
        tmp_path):
    """No view before the amend showed the expiry its answer shows: the venue
    may have set it, or someone else just before. ERROR and an audit event;
    later views carrying it are not reported."""
    broker = _HookedBroker()
    _open_store(tmp_path, broker)
    _dispatch_limit_entry(broker)
    calls = _spy_quarantine(broker)
    expiry = 1_900_000_000_000
    broker._canned_event = _amend_answer(expirationTimestamp=expiry)

    _modify_long(broker, limit=1.18)
    echo = _replaced_entry(limit=1.18)
    echo.order.expirationTimestamp = expiry
    broker._translate_exec_event(echo)
    broker._flush_external_interventions()

    assert calls == []
    audits = _store_events(broker, 'ctrader_order_attrs_unexplained')
    assert len(audits) == 1 and audits[0]['order_id'] == 111


def _working_entry_snapshot(broker, **fields):
    res = _oa.ProtoOAReconcileRes()
    order = _make_order(order_id=111, volume=1000, limit=1.20,
                        order_type=_model.ProtoOAOrderType.LIMIT)
    for name, value in fields.items():
        setattr(order, name, value)
    res.order.append(order)
    broker._reconcile_res = res


def __test_foreign_amend_of_a_working_entry_missed_by_the_stream_is_reported__(tmp_path):
    """An edit made while the stream was down shows only in the snapshot:
    two consecutive passes must agree, then it is reported once."""
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    _dispatch_limit_entry(broker)
    broker._wire = object()
    calls = _spy_quarantine(broker)
    _working_entry_snapshot(broker)
    for _ in range(2):
        _snapshot_pass(broker)
    assert calls == []

    _working_entry_snapshot(broker, limitPrice=1.15)
    _snapshot_pass(broker)
    assert calls == []
    _snapshot_pass(broker)
    assert len(calls) == 1
    _snapshot_pass(broker)
    assert len(calls) == 1


def __test_snapshots_around_an_own_amend_are_never_reported__(tmp_path):
    broker = _HookedBroker()
    _open_store(tmp_path, broker)
    _dispatch_limit_entry(broker)
    broker._wire = object()
    calls = _spy_quarantine(broker)
    stale_read_started_at = time.time() - 1.0

    async def snapshots_in_flight(_req):
        _working_entry_snapshot(broker, limitPrice=1.18)
        _ = [e async for e in broker._reconcile_snapshot()]
        _ = [e async for e in broker._reconcile_snapshot()]

    _modify_long(broker, limit=1.18, on_dispatch=snapshots_in_flight)
    stale = _make_order(order_id=111, volume=1000, limit=1.25,
                        order_type=_model.ProtoOAOrderType.LIMIT)
    for _ in range(2):
        broker._observe_working_order(stale, read_started_at=stale_read_started_at)
    for limit in (1.18, 1.20):
        _working_entry_snapshot(broker, limitPrice=limit)
        for _ in range(2):
            _snapshot_pass(broker)

    assert calls == []


def __test_partly_filled_working_entry_reporting_its_remainder_is_not_reported__(tmp_path):
    """Whether the venue reports a partly filled order's whole volume or its
    remainder is not measured: both are the bot's own volume."""
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    _dispatch_limit_entry(broker)
    calls = _spy_quarantine(broker)

    for volume in (600, 1000):
        push = _replaced_entry(limit=1.2, volume=volume)
        push.order.executedVolume = 400
        broker._translate_exec_event(push)

    assert calls == []


def _entry_partial_fill(*, volume, executed):
    """A partial fill push of the bot's LIMIT entry 111 (10 lots at 1.2)."""
    order = _make_order(order_id=111, volume=volume, executed=executed, limit=1.2,
                        order_type=_model.ProtoOAOrderType.LIMIT, position_id=_PID,
                        status=_model.ProtoOAOrderStatus.ORDER_STATUS_ACCEPTED)
    deal = _model.ProtoOADeal(dealId=91000001, filledVolume=executed, executionPrice=1.2)
    return _exec_event(_model.ProtoOAExecutionType.ORDER_PARTIAL_FILL, order=order, deal=deal)


@pytest.mark.parametrize('fill_volume, replaced_volume, reported', [
    # The venue reports the whole volume: the fill left it at 10 lots, so a
    # view of 7 lots is someone cutting the order by exactly what executed.
    (1000, 700, True),
    (1000, 1000, False),
    # The venue reports the remainder: the fill left 7 lots, so a view of
    # 10 lots is someone raising the remainder by exactly what executed.
    (700, 1000, True),
    (700, 700, False),
])
def __test_volume_edit_of_a_partly_filled_entry_by_its_executed_volume_is_reported__(
        tmp_path, fill_volume, replaced_volume, reported):
    """The bot's LIMIT of 10 lots filled 3; its fill push teaches what the
    venue's volume of a partly filled order means, and a later view is judged
    by that alone."""
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    _dispatch_limit_entry(broker)
    calls = _spy_quarantine(broker)
    fill = broker._translate_exec_event(_entry_partial_fill(volume=fill_volume, executed=300))
    assert fill is not None and fill.fill_qty == pytest.approx(3.0)

    push = _replaced_entry(limit=1.2, volume=replaced_volume)
    push.order.executedVolume = 300
    broker._translate_exec_event(push)

    assert len(calls) == (1 if reported else 0)


def __test_partial_fill_contradicting_the_learned_volume_meaning_accepts_both_again__(
        tmp_path):
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    _dispatch_limit_entry(broker)
    broker._translate_exec_event(_entry_partial_fill(volume=1000, executed=300))
    assert broker._order_volume_semantics == 'whole'
    later = _entry_partial_fill(volume=500, executed=500)
    later.deal.dealId = 91000002
    later.deal.filledVolume = 200

    broker._translate_exec_event(later)

    assert broker._order_volume_semantics is None


@pytest.mark.parametrize('replaced_volume, reported', [(1300, False), (1000, True)])
def __test_partly_filled_entry_amended_by_the_bot_is_judged_by_the_amend_s_answer__(
        tmp_path, replaced_volume, reported):
    """The venue reports whole volumes and took the bot's amend of the partly
    filled order to 10 lots as its remainder: the answer shows 13 lots in
    all. A later view of 10 lots is someone cutting it."""
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    _dispatch_limit_entry(broker)
    broker._translate_exec_event(_entry_partial_fill(volume=1000, executed=300))
    calls = _spy_quarantine(broker)
    broker._canned_event = _amend_answer()
    broker._canned_event.order.tradeData.volume = 1300
    broker._canned_event.order.executedVolume = 300
    _modify_long(broker, limit=1.18)

    push = _replaced_entry(limit=1.18, volume=replaced_volume)
    push.order.executedVolume = 300
    broker._translate_exec_event(push)

    assert len(calls) == (1 if reported else 0)


@pytest.mark.parametrize('field, value', [
    ('stopLoss', 1.1), ('takeProfit', 1.3), ('relativeStopLoss', 500),
    ('expirationTimestamp', 1_900_000_000_000),
    ('timeInForce', _model.ProtoOATimeInForce.GOOD_TILL_DATE),
])
def __test_foreign_attribute_on_a_working_entry_is_reported__(tmp_path, field, value):
    """Price and volume are the bot's, but someone added a stop-loss, a
    take-profit or an expiry the bot never sets."""
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    _dispatch_limit_entry(broker)
    calls = _spy_quarantine(broker)
    push = _replaced_entry(limit=1.2)
    setattr(push.order, field, value)

    broker._translate_exec_event(push)

    assert len(calls) == 1
    assert calls[0][1]['observed_attrs'] != calls[0][1]['own_attrs'][0]


def __test_attributes_the_venue_answered_for_the_bot_s_order_are_the_bot_s__(tmp_path):
    """Whatever the venue fills in on the bot's order by itself is not an edit;
    a later change of it is."""
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    answer = _make_order(order_id=111, order_type=_model.ProtoOAOrderType.LIMIT,
                         limit=1.2)
    answer.timeInForce = _model.ProtoOATimeInForce.GOOD_TILL_CANCEL
    answer.expirationTimestamp = 1_800_000_000_000
    broker._canned_event = _exec_event(_model.ProtoOAExecutionType.ORDER_ACCEPTED, order=answer)
    asyncio.run(broker.execute_entry(_envelope(EntryIntent(
        pine_id='Long', symbol='EURUSD', side='buy', qty=10.0,
        order_type=OrderType.LIMIT, limit=1.20))))
    calls = _spy_quarantine(broker)

    echo = _replaced_entry(limit=1.2)
    echo.order.expirationTimestamp = 1_800_000_000_000
    broker._translate_exec_event(echo)
    assert calls == []

    changed = _replaced_entry(limit=1.2)
    changed.order.expirationTimestamp = 1_700_000_000_000
    broker._translate_exec_event(changed)
    assert len(calls) == 1


# === HEDGED: the leg's protection written through amend_bracket ===========

def _hedged_guarded_broker(tmp_path, *, sl=1.1, tp=1.3, trail_offset=None):
    """A HEDGED broker whose one-way emulator replicated the exit's bracket
    onto the bot's leg ``_PID``."""
    broker = _FakeBroker()
    broker._hedging_enabled = True
    broker._last_bid = 1.2
    _open_store(tmp_path, broker)
    _seed_owned_entry(broker)
    broker._wire = object()
    _set_venue(broker)
    asyncio.run(broker.amend_bracket(
        'EURUSD', str(_PID), side='sell', tp_price=tp, sl_price=sl,
        trail_offset=trail_offset, qty=1.0, coid='bo-attach'))
    return broker


@pytest.mark.parametrize('venue', [
    {'tp': 1.3}, {'sl': 1.1}, {'sl': 1.1, 'tp': 1.3, 'trailing': True}, {'sl': 1.05, 'tp': 1.3},
])
def __test_hedged_leg_protection_changed_by_someone_else_is_reported_once__(tmp_path, venue):
    """Stop removed, take-profit removed, trailing switched on, stop moved."""
    broker = _hedged_guarded_broker(tmp_path)
    calls = _spy_quarantine(broker)
    _set_venue(broker, sl=1.1, tp=1.3)
    _snapshot_pass(broker)
    assert calls == []

    _set_venue(broker, **venue)
    for _ in range(3):
        _snapshot_pass(broker)

    assert len(calls) == 1
    assert calls[0][2] is QuarantineKind.EXTERNAL_INTERVENTION


def __test_hedged_leg_trailing_switched_off_by_someone_else_is_reported__(tmp_path):
    broker = _hedged_guarded_broker(tmp_path, sl=None, tp=None, trail_offset=0.01)
    calls = _spy_quarantine(broker)

    _set_venue(broker, sl=1.195, trailing=False)
    for _ in range(3):
        _snapshot_pass(broker)

    assert len(calls) == 1


def __test_hedged_leg_own_amend_and_clear_and_their_echoes_are_never_reported__(tmp_path):
    broker = _hedged_guarded_broker(tmp_path)
    calls = _spy_quarantine(broker)
    _set_venue(broker, sl=1.1, tp=1.3)
    asyncio.run(broker.amend_bracket(
        'EURUSD', str(_PID), side='sell', tp_price=1.4, sl_price=1.15,
        trail_offset=None, qty=1.0, coid='bo-amend'))
    for levels in ({'sl': 1.1, 'tp': 1.3}, {'sl': 1.15, 'tp': 1.4}):
        broker._translate_exec_event(_replaced_push(**levels))
    _set_venue(broker, sl=1.15, tp=1.4)
    for _ in range(3):
        _snapshot_pass(broker)

    asyncio.run(broker.amend_bracket(
        'EURUSD', str(_PID), side='sell', tp_price=None, sl_price=None,
        trail_offset=None, qty=1.0, coid='bo-clear'))
    broker._translate_exec_event(_replaced_push(sl=1.15, tp=1.4))
    _set_venue(broker)
    for _ in range(3):
        _snapshot_pass(broker)
    broker._flush_external_interventions()

    assert calls == []


def __test_working_entry_edited_before_an_operator_resume_is_accepted__(tmp_path):
    """The operator amended the quarantined bot's pending entry, then resumed
    it: the first view is the venue the operator accepted; a later edit is
    reported."""
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    _dispatch_limit_entry(broker)
    broker._wire = object()
    broker.operator_resume_ts_ms = int(time.time() * 1000)
    calls = _spy_quarantine(broker)
    _working_entry_snapshot(broker, limitPrice=1.15)

    for _ in range(3):
        _snapshot_pass(broker)
    assert calls == []
    assert len(_store_events(broker, 'ctrader_order_accepted_by_resume')) == 1

    _working_entry_snapshot(broker, limitPrice=1.10)
    for _ in range(2):
        _snapshot_pass(broker)
    assert len(calls) == 1


@pytest.mark.parametrize('baseline_limit', [1.15, 1.20], ids=['operator-edit', 'own-terms'])
def __test_working_entry_edited_before_a_reapplied_operator_resume_is_reported__(
        tmp_path, baseline_limit):
    """The process that applied the resume took the first view of the order as
    the baseline and stopped before completing the resume. Someone edited the
    order while no process ran: the process applying the same resume again
    judges the edit against that baseline instead of accepting it."""
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    _dispatch_limit_entry(broker)
    broker._wire = object()
    broker.operator_resume_ts_ms = int(time.time() * 1000)
    _working_entry_snapshot(broker, limitPrice=baseline_limit)
    _snapshot_pass(broker)
    accepted = _store_events(broker, 'ctrader_order_accepted_by_resume')

    again = _restart(broker)
    again.operator_resume_ts_ms = broker.operator_resume_ts_ms
    calls = _spy_quarantine(again)
    _working_entry_snapshot(again, limitPrice=1.10)
    for _ in range(2):
        _snapshot_pass(again)

    assert len(calls) == 1
    assert _store_events(again, 'ctrader_order_accepted_by_resume') == accepted


def __test_working_entry_placed_after_an_operator_resume_is_judged__(tmp_path):
    """An order the bot placed after the resume was never part of what the
    operator accepted: someone else's edit of it is reported, even when the
    first snapshot view already shows it."""
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    broker.operator_resume_ts_ms = int(time.time() * 1000) - 1
    _dispatch_limit_entry(broker)
    broker._wire = object()
    calls = _spy_quarantine(broker)
    _working_entry_snapshot(broker, limitPrice=1.15)

    for _ in range(2):
        _snapshot_pass(broker)

    assert len(calls) == 1
    assert _store_events(broker, 'ctrader_order_accepted_by_resume') == []


# === Close journal: what a held partial-bracket close settles from ========
# ``execute_close`` journals the close persist-first under its client order id
# and ends that row with what the evidence proves. The core settles a held
# partial-bracket close from that row alone
# (``OrderSyncEngine._held_trigger_close_outcome``): 'sent', 'refused',
# 'pending' (hold) or 'unknown' (hold + quarantine).

_TRIGGER_CLOSE = CloseIntent(
    pine_id="__pyne_partial_trigger__L-X1\0L\0sl_partial", symbol="EURUSD",
    side="sell", qty=5.0, synthetic_kind='partial_trigger', target_entry_id='L',
)
_CLOSE_COID = _envelope(_TRIGGER_CLOSE).client_order_id(KIND_CLOSE)


def _close_journal_broker(tmp_path) -> _FakeBroker:
    broker = _FakeBroker(reconcile=_open_eurusd_position())
    _open_store(tmp_path, broker)
    return broker


def _held_outcome(broker) -> str:
    """The core's verdict on the held close, read from the real store."""
    engine = SimpleNamespace(_store_ctx=broker.store_ctx, _broker=SimpleNamespace())
    engine._held_order_close_outcome = (
        lambda close_coid: OrderSyncEngine._held_order_close_outcome(engine, close_coid))
    # The journal alone: the venue's order history cannot tell yet (its own
    # read, ``fetch_order_execution``, is tested on its own).
    engine._venue_close_outcome = lambda close_coid: None
    return OrderSyncEngine._held_trigger_close_outcome(engine, _CLOSE_COID).outcome


def _left_no_record(broker) -> bool:
    return OrderSyncEngine._close_attempt_left_no_record(
        SimpleNamespace(_store_ctx=broker.store_ctx), _CLOSE_COID)


def _close_answer(exec_type, *, executed=0, order_id=888):
    status = (_model.ProtoOAOrderStatus.ORDER_STATUS_FILLED if executed
              else _model.ProtoOAOrderStatus.ORDER_STATUS_ACCEPTED)
    order = _make_order(order_id=order_id, volume=500, executed=executed, price=1.25,
                        status=status, position_id=777, closing=True,
                        side=_model.ProtoOATradeSide.SELL)
    deal = None
    if executed:
        deal = _model.ProtoOADeal(
            dealId=9001, orderId=order_id, positionId=777, filledVolume=executed,
            executionPrice=1.25, executionTimestamp=int(time.time() * 1000),
            closePositionDetail=_model.ProtoOAClosePositionDetail(closedVolume=executed))
    return _exec_event(exec_type, order=order, deal=deal)


def _send_trigger_close(broker) -> None:
    asyncio.run(broker.execute_close(_envelope(_TRIGGER_CLOSE)))


def _order_status_lookup(broker, status, *, executed=0, fail=False) -> list:
    """Serve ``ProtoOAOrderDetailsReq`` for the close order with ``status``."""
    requests: list = []

    async def answer(req):
        requests.append(req)
        if fail:
            raise TimeoutError("order details timed out")
        return _oa.ProtoOAOrderDetailsRes(order=_make_order(
            order_id=req.orderId, volume=500, executed=executed, status=status,
            position_id=777, closing=True, side=_model.ProtoOATradeSide.SELL))

    broker._account_request = answer
    return requests


def _resolve(broker) -> None:
    asyncio.run(broker._resolve_close_rows())


def _restart_close_journal(tmp_path, broker) -> _FakeBroker:
    """A new process of the same run: the journal survives, the memory does not."""
    broker.store_ctx.close()
    restarted = _FakeBroker(reconcile=_open_eurusd_position())
    _open_store(tmp_path, restarted)
    return restarted


def __test_close_row_is_written_before_the_close_goes_out__(tmp_path):
    broker = _close_journal_broker(tmp_path)
    broker._canned_event = _close_answer(_model.ProtoOAExecutionType.ORDER_ACCEPTED)

    _send_trigger_close(broker)

    assert broker.coid_at_dispatch == _CLOSE_COID
    assert broker.state_at_dispatch == 'ctrader_close'
    assert _left_no_record(broker) is False


def __test_close_the_answer_shows_filled_settles_as_sent__(tmp_path):
    broker = _close_journal_broker(tmp_path)
    broker._canned_event = _close_answer(
        _model.ProtoOAExecutionType.ORDER_FILLED, executed=500)

    _send_trigger_close(broker)

    assert _held_outcome(broker) == 'sent'
    row = broker.store_ctx.get_order(_CLOSE_COID)
    assert row is not None and row.closed_ts_ms is not None
    # The row never carries the fill: no journal walk may read it as exposure.
    assert row.filled_qty == 0.0
    assert [payload['executed'] for _i, coid, _r, payload
            in broker.store_ctx.iter_events_by_kind_for_run_id('confirmed')
            if coid == _CLOSE_COID] == [pytest.approx(5.0)]


def __test_close_accepted_and_still_working_holds__(tmp_path):
    broker = _close_journal_broker(tmp_path)
    broker._canned_event = _close_answer(_model.ProtoOAExecutionType.ORDER_ACCEPTED)
    _send_trigger_close(broker)
    _order_status_lookup(broker, _model.ProtoOAOrderStatus.ORDER_STATUS_ACCEPTED)

    _resolve(broker)

    assert _held_outcome(broker) == 'pending'


def __test_close_whose_order_fill_is_pushed_later_settles_as_sent__(tmp_path):
    broker = _close_journal_broker(tmp_path)
    broker._canned_event = _close_answer(_model.ProtoOAExecutionType.ORDER_ACCEPTED)
    _send_trigger_close(broker)
    assert _held_outcome(broker) == 'pending'

    broker._translate_exec_event(
        _close_answer(_model.ProtoOAExecutionType.ORDER_FILLED, executed=500))

    assert _held_outcome(broker) == 'sent'


def __test_close_the_venue_refused_settles_as_refused__(tmp_path):
    broker = _close_journal_broker(tmp_path)
    reject = ExchangeOrderRejectedError("cTrader rejected the order (TRADING_BAD_VOLUME)")
    reject.__cause__ = CTraderProtocolError('TRADING_BAD_VOLUME', '')
    broker._raise_on_dispatch = reject

    with pytest.raises(ExchangeOrderRejectedError):
        _send_trigger_close(broker)

    assert _held_outcome(broker) == 'refused'


def __test_close_whose_answer_was_lost_has_no_record_of_its_outcome__(tmp_path):
    broker = _close_journal_broker(tmp_path)
    broker._raise_on_dispatch = OrderDispositionUnknownError(
        "close timed out", client_order_id=_CLOSE_COID)

    with pytest.raises(OrderDispositionUnknownError):
        _send_trigger_close(broker)

    assert _held_outcome(broker) == 'unknown'
    assert [payload['reason'] for _i, coid, _r, payload
            in broker.store_ctx.iter_events_by_kind_for_run_id('ctrader_close_unresolved')
            if coid == _CLOSE_COID] == ['answer_lost']


@pytest.mark.parametrize(('status', 'executed', 'fail', 'expected'), [
    (_model.ProtoOAOrderStatus.ORDER_STATUS_FILLED, 500, False, 'sent'),
    (_model.ProtoOAOrderStatus.ORDER_STATUS_CANCELLED, 200, False, 'partial'),
    (_model.ProtoOAOrderStatus.ORDER_STATUS_CANCELLED, 1000, False, 'sent'),
    (_model.ProtoOAOrderStatus.ORDER_STATUS_REJECTED, 0, False, 'refused'),
    (_model.ProtoOAOrderStatus.ORDER_STATUS_CANCELLED, 0, False, 'refused'),
    (_model.ProtoOAOrderStatus.ORDER_STATUS_EXPIRED, 0, False, 'refused'),
    (_model.ProtoOAOrderStatus.ORDER_STATUS_ACCEPTED, 0, False, 'pending'),
    (_model.ProtoOAOrderStatus.ORDER_STATUS_FILLED, 500, True, 'pending'),
], ids=['filled', 'cancelled-after-a-fill', 'cancelled-after-a-full-fill', 'rejected',
        'cancelled-unfilled', 'expired-unfilled', 'still-accepted', 'lookup-failed'])
@pytest.mark.parametrize('restart', [False, True], ids=['running', 'restart'])
def __test_answered_close_settles_from_its_order_status__(
        tmp_path, status, executed, fail, expected, restart):
    """The answer named the close order without a fill; its venue status,
    read by the reconcile pass of this process or of a restarted one, decides.

    A cancelled or expired order with nothing executed carries the core's
    ended-unfilled mark (the leg re-arms, no quarantine); one that executed
    part of the close carries the ended-partially mark with the executed
    units, the row's quantity unit."""
    broker = _close_journal_broker(tmp_path)
    broker._canned_event = _close_answer(_model.ProtoOAExecutionType.ORDER_ACCEPTED)
    _send_trigger_close(broker)
    if restart:
        broker = _restart_close_journal(tmp_path, broker)
        assert _held_outcome(broker) == 'pending', "the re-homed row holds"
    requests = _order_status_lookup(broker, status, executed=executed, fail=fail)

    _resolve(broker)

    assert _held_outcome(broker) == expected
    assert [req.orderId for req in requests] == [888]
    marks = {kind: [payload for _i, coid, _r, payload
                    in broker.store_ctx.iter_events_by_kind_for_run_id(kind)
                    if coid == _CLOSE_COID]
             for kind in (CLOSE_ENDED_UNFILLED_EVENT, CLOSE_ENDED_PARTIALLY_EVENT,
                          'ctrader_close_unresolved')}
    assert len(marks[CLOSE_ENDED_UNFILLED_EVENT]) == (
        1 if expected == 'refused' and executed == 0
        and status != _model.ProtoOAOrderStatus.ORDER_STATUS_REJECTED else 0)
    assert [payload[CLOSE_EXECUTED_QTY_KEY] for payload in marks[CLOSE_ENDED_PARTIALLY_EVENT]] == (
        [pytest.approx(2.0)] if expected == 'partial' else [])
    assert marks['ctrader_close_unresolved'] == []


def __test_close_interrupted_mid_send_has_no_record_of_its_outcome_after_a_restart__(
        tmp_path):
    """The process stopped between the persist-first write and the answer."""
    broker = _close_journal_broker(tmp_path)
    broker._open_own_close(777, 5.0, coid=_CLOSE_COID, volume_cents=500,
                           row=('EURUSD', 'sell'))
    _resolve(broker)
    assert _held_outcome(broker) == 'pending', "in flight in this process"

    broker = _restart_close_journal(tmp_path, broker)
    _resolve(broker)

    assert _held_outcome(broker) == 'unknown'


def __test_reconcile_pass_ends_a_settled_close_row__(tmp_path):
    broker = _close_journal_broker(tmp_path)
    broker._canned_event = _close_answer(_model.ProtoOAExecutionType.ORDER_ACCEPTED)
    _send_trigger_close(broker)
    _order_status_lookup(broker, _model.ProtoOAOrderStatus.ORDER_STATUS_FILLED, executed=500)
    broker._wire = object()

    _snapshot_pass(broker)

    assert _held_outcome(broker) == 'sent'


def __test_close_row_is_not_an_entry_of_the_bot_s__(tmp_path):
    """A live close row carries no venue order id, position link, fill or Pine
    identity: the cancel probe, the entry-row walks and the working-order
    lookup pass it by."""
    broker = _close_journal_broker(tmp_path)
    broker._canned_event = _close_answer(_model.ProtoOAExecutionType.ORDER_ACCEPTED)
    _send_trigger_close(broker)
    row = broker.store_ctx.get_order(_CLOSE_COID)
    assert row is not None and row.closed_ts_ms is None

    assert row.exchange_order_id is None and row.pine_entry_id is None
    assert row.from_entry is None and row.intent_key is None and row.filled_qty == 0.0
    assert set(row.extras or {}) == {'ctrader_close'}
    assert broker._find_working_order_id(_TRIGGER_CLOSE.pine_id) is None
    assert broker._cancel_target_row(_TRIGGER_CLOSE.pine_id) is None


def _failing_store_write(monkeypatch, method, *, kind=None):
    """Make one store write of the close's persist-first transaction fail."""
    original = getattr(RunContext, method)

    def failing(self, *args, **kwargs):
        if method == 'upsert_order' and args and args[0] == _CLOSE_COID:
            raise sqlite3.OperationalError("disk I/O error")
        if method == 'log_event' and args and args[0] == kind:
            raise sqlite3.OperationalError("disk I/O error")
        return original(self, *args, **kwargs)

    monkeypatch.setattr(RunContext, method, failing)


@pytest.mark.parametrize(('method', 'kind'), [
    ('upsert_order', None), ('log_event', 'ctrader_own_close'),
], ids=['row-write-fails', 'record-write-fails'])
def __test_failed_persist_first_close_write_sends_nothing_and_leaves_no_row__(
        tmp_path, monkeypatch, method, kind):
    """The row and the record share one transaction: either failing rolls both
    back, nothing is sent, the process tracks no close, and the core sees no
    record of a send (it re-arms the leg with the unused id)."""
    broker = _close_journal_broker(tmp_path)
    _failing_store_write(monkeypatch, method, kind=kind)

    with pytest.raises(JournalWriteError):
        _send_trigger_close(broker)

    assert broker.sent == []
    assert broker.store_ctx.get_order(_CLOSE_COID) is None
    assert _left_no_record(broker) is True
    assert broker._own_closes == [] and broker._own_close_history == []
    assert list(broker.store_ctx.iter_events_by_kind_for_run_id('ctrader_own_close')) == []


def __test_close_resent_under_the_id_a_refused_send_spent_is_journalled_afresh__(tmp_path):
    """A second send under the same id after the venue refused the first one
    starts a fresh lifecycle of the row: its own answer decides it."""
    broker = _close_journal_broker(tmp_path)
    reject = ExchangeOrderRejectedError("cTrader rejected the order (TRADING_BAD_VOLUME)")
    reject.__cause__ = CTraderProtocolError('TRADING_BAD_VOLUME', '')
    broker._raise_on_dispatch = reject
    with pytest.raises(ExchangeOrderRejectedError):
        _send_trigger_close(broker)
    assert _held_outcome(broker) == 'refused'
    broker._raise_on_dispatch = None
    broker._canned_event = _close_answer(_model.ProtoOAExecutionType.ORDER_ACCEPTED)

    _send_trigger_close(broker)

    assert broker.state_at_dispatch == 'ctrader_close'
    assert _held_outcome(broker) == 'pending'


@pytest.mark.parametrize('restart', [False, True], ids=['running', 'restart'])
@pytest.mark.parametrize(('status', 'executed', 'expected'), [
    (_model.ProtoOAOrderStatus.ORDER_STATUS_CANCELLED, 200, 'partial'),
    (_model.ProtoOAOrderStatus.ORDER_STATUS_EXPIRED, 200, 'partial'),
    (_model.ProtoOAOrderStatus.ORDER_STATUS_FILLED, 500, 'sent'),
], ids=['cancelled-rest', 'expired-rest', 'filled-rest'])
def __test_close_answered_with_a_partial_fill_holds_until_its_order_ends__(
        tmp_path, status, executed, expected, restart):
    """The answer reports part of the close executed while its order still
    works: the row stays live, the held close is not settled as sent, and the
    order's final status decides how much of it executed."""
    broker = _close_journal_broker(tmp_path)
    broker._canned_event = _close_answer(
        _model.ProtoOAExecutionType.ORDER_PARTIAL_FILL, executed=200)

    _send_trigger_close(broker)

    row = broker.store_ctx.get_order(_CLOSE_COID)
    assert row is not None and row.closed_ts_ms is None
    assert _held_outcome(broker) in ('working', 'pending')
    if restart:
        broker = _restart_close_journal(tmp_path, broker)
    _order_status_lookup(broker, _model.ProtoOAOrderStatus.ORDER_STATUS_ACCEPTED, executed=200)
    _resolve(broker)
    assert _held_outcome(broker) != 'sent', "the order still works"
    _order_status_lookup(broker, status, executed=executed)

    _resolve(broker)

    assert _held_outcome(broker) == expected
    partial = [payload[CLOSE_EXECUTED_QTY_KEY] for _i, coid, _r, payload
               in broker.store_ctx.iter_events_by_kind_for_run_id(CLOSE_ENDED_PARTIALLY_EVENT)
               if coid == _CLOSE_COID]
    assert partial == ([pytest.approx(2.0)] if expected == 'partial' else [])


@pytest.mark.parametrize(('executed', 'expected'), [(200, 'partial'), (0, 'refused')],
                         ids=['after-a-part', 'nothing-executed'])
def __test_close_order_the_venue_cancels_ends_its_row_from_its_final_volume__(
        tmp_path, executed, expected):
    """A pushed cancel of the close order, after part of it executed or none,
    ends the row with the order's own final executed volume: never as a close
    that executed in whole."""
    broker = _close_journal_broker(tmp_path)
    broker._canned_event = _close_answer(
        _model.ProtoOAExecutionType.ORDER_PARTIAL_FILL if executed
        else _model.ProtoOAExecutionType.ORDER_ACCEPTED, executed=executed)
    _send_trigger_close(broker)
    assert _held_outcome(broker) in ('working', 'pending')

    broker._translate_exec_event(_exec_event(
        _model.ProtoOAExecutionType.ORDER_CANCELLED,
        order=_make_order(order_id=888, volume=1000, executed=executed,
                          status=_model.ProtoOAOrderStatus.ORDER_STATUS_CANCELLED,
                          position_id=777, closing=True, side=_model.ProtoOATradeSide.SELL)))

    assert _held_outcome(broker) == expected
    row = broker.store_ctx.get_order(_CLOSE_COID)
    assert row is not None and row.closed_ts_ms is not None


def _pushed_close_cancel(*, executed: int | None):
    """A pushed cancel of close order 888; ``executed=None`` omits its executed volume."""
    order = _make_order(order_id=888, volume=1000, executed=executed or 0,
                        status=_model.ProtoOAOrderStatus.ORDER_STATUS_CANCELLED,
                        position_id=777, closing=True, side=_model.ProtoOATradeSide.SELL)
    if executed is None:
        order.ClearField('executedVolume')
    return _exec_event(_model.ProtoOAExecutionType.ORDER_CANCELLED, order=order)


def _close_partial_events(broker) -> list:
    return [payload[CLOSE_EXECUTED_QTY_KEY] for _i, coid, _r, payload
            in broker.store_ctx.iter_events_by_kind_for_run_id(CLOSE_ENDED_PARTIALLY_EVENT)
            if coid == _CLOSE_COID]


@pytest.mark.parametrize('executed', [None, 100], ids=['volume-omitted', 'volume-below-proof'])
def __test_close_cancel_never_ends_below_the_part_its_own_fills_proved__(tmp_path, executed):
    """Part of the close executed (its own fill, 2 units) before the venue
    cancelled the order. A cancel that omits the executed volume, or reports
    less than the fill proved, never ends the close as executing less than
    that part: without the volume the row waits for the order's status, and a
    lower volume is read as the proven part."""
    broker = _close_journal_broker(tmp_path)
    broker._canned_event = _close_answer(
        _model.ProtoOAExecutionType.ORDER_PARTIAL_FILL, executed=200)
    _send_trigger_close(broker)

    broker._translate_exec_event(_pushed_close_cancel(executed=executed))

    row = broker.store_ctx.get_order(_CLOSE_COID)
    assert row is not None
    if executed is None:
        assert row.closed_ts_ms is None
        assert _held_outcome(broker) not in ('sent', 'partial', 'refused')
        _order_status_lookup(broker, _model.ProtoOAOrderStatus.ORDER_STATUS_CANCELLED,
                             executed=200)
        _resolve(broker)
    assert _held_outcome(broker) == 'partial'
    assert _close_partial_events(broker) == [pytest.approx(2.0)]


def __test_close_cancel_without_volume_or_proof_ends_nothing__(tmp_path):
    """A cancel of a close order that carries no executed volume, of a close
    no own fill was seen for, proves nothing: the row stays live until the
    order's status shows the volume, and an order-details answer without it
    proves nothing either."""
    broker = _close_journal_broker(tmp_path)
    broker._canned_event = _close_answer(_model.ProtoOAExecutionType.ORDER_ACCEPTED)
    _send_trigger_close(broker)

    broker._translate_exec_event(_pushed_close_cancel(executed=None))
    row = broker.store_ctx.get_order(_CLOSE_COID)
    assert row is not None and row.closed_ts_ms is None

    async def omitted(_req):
        order = _make_order(order_id=888, volume=500,
                            status=_model.ProtoOAOrderStatus.ORDER_STATUS_CANCELLED,
                            position_id=777, closing=True, side=_model.ProtoOATradeSide.SELL)
        order.ClearField('executedVolume')
        return _oa.ProtoOAOrderDetailsRes(order=order)

    broker._account_request = omitted
    _resolve(broker)
    row = broker.store_ctx.get_order(_CLOSE_COID)
    assert row is not None and row.closed_ts_ms is None
    assert _held_outcome(broker) not in ('sent', 'partial', 'refused')

    _order_status_lookup(broker, _model.ProtoOAOrderStatus.ORDER_STATUS_CANCELLED, executed=0)
    _resolve(broker)
    row = broker.store_ctx.get_order(_CLOSE_COID)
    assert row is not None and row.closed_ts_ms is not None
    assert _close_partial_events(broker) == []


def __test_cancel_retirement_lands_with_its_cancelled_evidence_or_not_at_all__(
        tmp_path, monkeypatch):
    """A failed ``cancelled`` write leaves the row live: the row is never
    closed without the evidence the restart cancel probe settles it from."""
    broker = _FakeBroker(reconcile=_probe_position_open())
    _open_store(tmp_path, broker)
    _probe_working(broker)
    coid = _only_live_order(broker).client_order_id
    original = RunContext.log_event

    def failing(self, kind, *args, **kwargs):
        if kind == 'cancelled':
            raise sqlite3.OperationalError("disk I/O error")
        return original(self, kind, *args, **kwargs)

    monkeypatch.setattr(RunContext, 'log_event', failing)
    with pytest.raises(sqlite3.OperationalError):
        broker._retire_cancelled_working_order(111, executed=0.0)
    monkeypatch.setattr(RunContext, 'log_event', original)

    row = broker.store_ctx.get_order(coid)
    assert row is not None and row.closed_ts_ms is None
    broker._retire_cancelled_working_order(111, executed=0.0)
    row = broker.store_ctx.get_order(coid)
    assert row is not None and row.closed_ts_ms is not None
    assert [event_coid for _i, event_coid, _r, _p
            in broker.store_ctx.iter_events_by_kind_for_run_id('cancelled')] == [coid]


# === Cancel probe: the outcome of an order no cancel reaches ==============
# The cancel-tentative retry asks the plugin again, in the process that placed
# the order and after a restart that re-armed it from the journal. Only what
# the journal and the venue prove is an answer; anything else is UNKNOWN.

_PROBE_POSITION = 777


def _probe_position_open() -> _oa.ProtoOAReconcileRes:
    return _open_eurusd_position(position_id=_PROBE_POSITION)


def _probe_working(broker) -> None:
    """A LIMIT entry the venue accepted: its row holds the order working."""
    _dispatch_limit_entry(broker)


def _probe_filled(broker, filled: float) -> str:
    """The working LIMIT of :func:`_probe_working` with ``filled`` units journalled."""
    _probe_working(broker)
    row = _only_live_order(broker)
    extras = dict(row.extras or {})
    extras['position_id'] = _PROBE_POSITION
    broker.store_ctx.upsert_order(row.client_order_id, filled_qty=filled, extras=extras)
    return row.client_order_id


def _probe_state(state: str, broker) -> None:
    """Drive the entry ``Long`` into ``state`` through the plugin's own paths."""
    if state == 'working':
        _probe_working(broker)
    elif state == 'cancelled-zero-fill':
        _probe_working(broker)
        broker._retire_cancelled_working_order(111, executed=0.0)
    elif state == 'cancelled-after-partial-fill':
        _probe_filled(broker, 4.0)
        # The venue cancelled the unfilled rest: the row keeps the position.
        broker._retire_cancelled_working_order(111, executed=0.0)
    elif state == 'rejected':
        reject = ExchangeOrderRejectedError("cTrader rejected the order (NOT_ENOUGH_MONEY)")
        reject.__cause__ = CTraderProtocolError('NOT_ENOUGH_MONEY', '')
        broker._raise_on_dispatch = reject
        with pytest.raises(ExchangeOrderRejectedError):
            _probe_working(broker)
        broker._raise_on_dispatch = None
    elif state == 'filled-open':
        _probe_filled(broker, 10.0)
    elif state == 'filled-closed':
        _probe_filled(broker, 10.0)
        broker._mark_position_closed(_PROBE_POSITION)
    elif state == 'filled-position-gone-unjudged':
        _probe_filled(broker, 10.0)
    elif state == 'filled-then-closed-while-down':
        # The deal history showed the order's fill and the close of its
        # position: the pass retired the row with its cursor still at zero.
        _probe_working(broker)
        broker._retire_filled_then_closed(
            _only_live_order(broker), None, _PROBE_POSITION, 1000)
    elif state == 'closed-without-a-recorded-end':
        _probe_working(broker)
        broker.store_ctx.close_order(_only_live_order(broker).client_order_id)
    elif state == 'never-reached-venue':
        broker._raise_on_dispatch = ExchangeConnectionError("not written")
        with pytest.raises(ExchangeConnectionError):
            _probe_working(broker)
        broker._raise_on_dispatch = None
    elif state == 'rejected-on-absence':
        _probe_unknown_disposition(broker)
        coid = _only_live_order(broker).client_order_id
        resolver = ParkedDispatchResolver(
            venue='cTrader', log=logging.getLogger(__name__), grace_s=0.0,
            misses_to_reject=1)
        assert asyncio.run(resolver.resolve(broker.store_ctx, _probe_absent)) == [coid]
    elif state == 'abandoned-unknown':
        _probe_unknown_disposition(broker)
        with pytest.MonkeyPatch.context() as patch:
            patch.setattr(ctrader_recovery, '_ABANDON_TTL_S', -1.0)
            broker._maybe_abandon_unknown(_only_live_order(broker))
    else:
        raise AssertionError(state)


def _probe_unknown_disposition(broker) -> None:
    """A LIMIT entry whose send timed out: its row waits with an unknown disposition."""
    broker._raise_on_dispatch = OrderDispositionUnknownError(
        "cTrader entry timed out; disposition unknown", client_order_id="x")
    with pytest.raises(OrderDispositionUnknownError):
        _probe_working(broker)
    broker._raise_on_dispatch = None


async def _probe_absent(_row) -> ParkedVerdict:
    """A complete venue read that does not know the order."""
    return ParkedVerdict(ParkedOutcome.ABSENT)


#: order state -> (venue positions at the probe, the venue's answer to a cancel
#: sent, the expected outcome). One table for the running process and for the
#: restart: the probe reads the journal across processes and the venue alike.
_CANCEL_PROBE_MATRIX = {
    'working': (
        _oa.ProtoOAReconcileRes(), _model.ProtoOAExecutionType.ORDER_CANCELLED,
        CancelDispositionOutcome.CANCEL_CONFIRMED),
    'cancelled-zero-fill': (
        _oa.ProtoOAReconcileRes(), None, CancelDispositionOutcome.CANCEL_CONFIRMED),
    'cancelled-after-partial-fill': (
        _probe_position_open(), 'not-found', CancelDispositionOutcome.ALREADY_FILLED),
    'rejected': (
        _oa.ProtoOAReconcileRes(), None, CancelDispositionOutcome.CANCEL_CONFIRMED),
    'filled-open': (
        _probe_position_open(), None, CancelDispositionOutcome.ALREADY_FILLED),
    'filled-closed': (
        _oa.ProtoOAReconcileRes(), None, CancelDispositionOutcome.FILLED_AND_CLOSED),
    'filled-position-gone-unjudged': (
        _oa.ProtoOAReconcileRes(), None, CancelDispositionOutcome.UNKNOWN),
    'filled-then-closed-while-down': (
        _oa.ProtoOAReconcileRes(), None, CancelDispositionOutcome.FILLED_AND_CLOSED),
    'closed-without-a-recorded-end': (
        _oa.ProtoOAReconcileRes(), None, CancelDispositionOutcome.UNKNOWN),
    'never-reached-venue': (
        _oa.ProtoOAReconcileRes(), None, CancelDispositionOutcome.UNKNOWN),
    # Rejected only because the venue did not show the order: it may still
    # have landed and filled.
    'rejected-on-absence': (
        _oa.ProtoOAReconcileRes(), None, CancelDispositionOutcome.UNKNOWN),
    'abandoned-unknown': (
        _oa.ProtoOAReconcileRes(), None, CancelDispositionOutcome.UNKNOWN),
}


@pytest.mark.parametrize('state', list(_CANCEL_PROBE_MATRIX))
@pytest.mark.parametrize('restart', [False, True], ids=['running', 'restart'])
def __test_cancel_probe_answers_only_what_the_evidence_proves__(tmp_path, state, restart):
    positions, answer, expected = _CANCEL_PROBE_MATRIX[state]
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    _probe_state(state, broker)
    if restart:
        broker.store_ctx.close()
        broker = _FakeBroker()
        _open_store(tmp_path, broker)
    broker._reconcile_res = positions
    broker.sent = []
    if answer == 'not-found':
        gone = ExchangeOrderRejectedError("order gone")
        gone.__cause__ = CTraderProtocolError('ORDER_NOT_FOUND', '')
        broker._raise_on_dispatch = gone
    elif answer is not None:
        broker._canned_event = _exec_event(answer, order=_make_order(
            order_id=111, order_type=_model.ProtoOAOrderType.LIMIT))

    outcome = _cancel(broker)

    assert outcome is expected
    # A cancel goes out only to an order the journal holds working.
    assert [type(req) for req in broker.sent] == (
        [_oa.ProtoOACancelOrderReq] if answer is not None else [])


@pytest.mark.parametrize('state', ['rejected', 'rejected-on-absence', 'abandoned-unknown'])
def __test_only_a_rejection_the_venue_answered_proves_a_refusal__(tmp_path, state):
    """A ``rejected`` row the venue refused proves that nothing of it
    executed; one rejected because the order was not found, by the core's
    resolver or by the startup recovery's TTL, does not: the order may still
    show up executed."""
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    _probe_state(state, broker)

    [row] = [row for row in broker.store_ctx.iter_orders_closed_since_for_run_id(0)
             if row.pine_entry_id == 'Long']

    assert row.state == 'rejected'
    assert is_proven_refusal(row) is (state == 'rejected')


def __test_cancel_probe_of_a_filled_entry_without_a_snapshot_gets_no_answer__(tmp_path):
    """The positions snapshot could not be read: the probe raises the unknown
    disposition (no venue answer) instead of guessing either way."""
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    _probe_filled(broker, 10.0)

    async def unreadable():
        raise TimeoutError("reconcile timed out")

    broker._reconcile = unreadable

    with pytest.raises(OrderDispositionUnknownError):
        _cancel(broker)


def __test_fill_taken_by_a_close_with_lost_answer_carries_no_client_order_id__(tmp_path):
    """A close whose answer is lost proves no fill its order: a fill it takes
    by its window keeps the close's label but never its id, neither on the
    event nor in the delivery record a restart replays."""
    broker = _owned_broker(tmp_path)
    broker._raise_on_dispatch = OrderDispositionUnknownError(
        "timed out", client_order_id=_LEG_COID)
    with pytest.raises(OrderDispositionUnknownError):
        asyncio.run(broker.close_leg("EURUSD", str(_PID), 1000, _LEG_COID))
    broker._raise_on_dispatch = None
    assert broker._own_close_fill_coid(70400000, _PID) is None

    out = broker._translate_exec_event(_closing_fill(
        order_id=70400000, closed_cents=400, remaining_cents=600, partial=True,
        deal_id=9100))
    released = [out] if out is not None else _released(broker)
    assert len(released) == 1 and released[0].leg_type is LegType.CLOSE
    assert released[0].order.client_order_id is None
    record = __test_helper_delivery_records(broker).get(f"fill:{released[0].fill_id}")
    assert record is not None and record['order']['client_order_id'] is None


def __test_cancel_disposition_counts_a_fill_booked_while_the_cancel_was_in_flight__(
        tmp_path):
    """The fill push books part of the entry while its cancel is awaited and
    the answer reports nothing executed (as of its own state): the journal
    after the await decides, so the parent is kept as executed."""
    broker = _HookedBroker()
    _open_store(tmp_path, broker)
    _seed_working_entry(broker)

    async def fill_lands_meanwhile(_req):
        broker.store_ctx.set_filled('coid-111', 4.0)

    broker.on_dispatch = fill_lands_meanwhile
    broker._canned_event = _exec_event(_model.ProtoOAExecutionType.ORDER_CANCELLED,
                                       order=_make_order(order_id=111, executed=0))
    assert _cancel(broker) is CancelDispositionOutcome.ALREADY_FILLED
    assert [r.client_order_id for r in broker.store_ctx.iter_live_orders()] == ['coid-111']


@pytest.mark.parametrize('exec_type', [
    _model.ProtoOAExecutionType.ORDER_CANCELLED,
    _model.ProtoOAExecutionType.ORDER_EXPIRED,
    _model.ProtoOAExecutionType.ORDER_REJECTED,
], ids=['cancelled', 'expired', 'rejected'])
@pytest.mark.parametrize('volume', ['reported-zero', 'omitted'])
def __test_terminal_push_reports_its_executed_quantity_as_known_only_from_the_venue__(
        tmp_path, exec_type, volume):
    """A terminal push of an entry proves nothing executed only with the
    order's executed volume: without it the event's quantity is a lower bound
    (filled_qty_known False) and the row stays live for the reconcile pass."""
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    _seed_working_entry(broker)
    message = _exec_event(exec_type, order=_make_order(order_id=111, executed=0))
    if volume == 'omitted':
        message.order.ClearField('executedVolume')
    event = broker._translate_exec_event(message)
    assert event is not None and event.event_type in ('cancelled', 'rejected')
    assert event.order.filled_qty == 0.0
    assert event.order.filled_qty_known is (volume == 'reported-zero')
    assert event.order.proven_unexecuted is (volume == 'reported-zero')
    if volume == 'omitted' or exec_type == _model.ProtoOAExecutionType.ORDER_REJECTED:
        assert [r.client_order_id for r in broker.store_ctx.iter_live_orders()] == [
            'coid-111']


def __test_order_error_event_never_proves_the_order_unexecuted__(tmp_path):
    """An order error names no executed volume: its rejected event carries
    the journal's cursor as a lower bound, and the row stays live."""
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    _seed_working_entry(broker)
    event = broker._translate_exec_event(_oa.ProtoOAOrderErrorEvent(
        ctidTraderAccountId=999, errorCode='TRADING_BAD_VOLUME', orderId=111))
    assert event is not None and event.event_type == 'rejected'
    assert event.order.filled_qty_known is False
    assert not event.order.proven_unexecuted
    assert [r.client_order_id for r in broker.store_ctx.iter_live_orders()] == ['coid-111']


def __test_order_error_event_carries_the_execution_floor__(tmp_path):
    """An earlier read recorded that the venue reported 1 unit executed
    (``executed_cents``) though the cursor counts none: the order error's
    rejected event carries that unit, never less than the evidence proves."""
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    _seed_working_entry(broker)
    row = broker.store_ctx.get_order('coid-111')
    broker.store_ctx.upsert_order('coid-111', extras={**(row.extras or {}), 'executed_cents': 100})
    event = broker._translate_exec_event(_oa.ProtoOAOrderErrorEvent(
        ctidTraderAccountId=999, errorCode='TRADING_BAD_VOLUME', orderId=111))
    assert event is not None and event.event_type == 'rejected'
    assert event.order.filled_qty == pytest.approx(1.0)
    assert event.order.filled_qty_known is False
    assert broker.store_ctx.get_order('coid-111').filled_qty == 0.0


# === held_execution_close: closing an execution the book never took in ====
# An entry's execution evidence never arrived and the strategy asked to close
# the exposure: the core reads the venue position and closes it
# (``CloseIntent(synthetic_kind='held_execution_close')``). Netting accounts
# close the symbol's one position through ``execute_close``; hedged accounts
# close the venue legs through the core's one-way emulator, which needs the leg
# the held entry's order opened to be listed by ``fetch_raw_positions``.

_HELD_CLOSE = CloseIntent(
    pine_id="__pyne_held_execution_close__0", symbol="EURUSD", side="sell", qty=10.0,
    immediately=True, synthetic_kind='held_execution_close',
)
_HELD_CLOSE_COID = _envelope(_HELD_CLOSE).client_order_id(KIND_CLOSE)
_HELD_ORDER = 70299001


def _hold_entry(broker, *order_ids, key='L2') -> None:
    """Store the engine's fill-evidence hold of ``key`` naming ``order_ids``."""
    broker.store_ctx.replace_keyed_events(ENTRY_FILL_EVIDENCE_HOLD_EVENT_KIND, {
        key: {'order_ids': [str(order_id) for order_id in order_ids], 'since_ms': 1,
              'expired': True}})


def _release_hold(broker, key='L2') -> None:
    broker.store_ctx.replace_keyed_events(ENTRY_FILL_EVIDENCE_HOLD_EVENT_KIND, {},
                                          removed=[key])


def _order_details(order_id, *, deals=(), executed=None, order_position=0, closing=False,
                   deal_filled=1000,
                   deal_status=_model.ProtoOADealStatus.FILLED) -> _oa.ProtoOAOrderDetailsRes:
    """The venue's details of a held entry order whose deals executed into ``deals``."""
    res = _oa.ProtoOAOrderDetailsRes(ctidTraderAccountId=999, order=_make_order(
        order_id=order_id, position_id=order_position, closing=closing,
        executed=executed if executed is not None else deal_filled * len(deals),
        status=_model.ProtoOAOrderStatus.ORDER_STATUS_CANCELLED))
    for index, position_id in enumerate(deals):
        res.deal.append(_model.ProtoOADeal(
            dealId=80000 + index, orderId=order_id, positionId=position_id, volume=1000,
            filledVolume=deal_filled, symbolId=1, createTimestamp=1, executionTimestamp=1,
            executionPrice=1.2, tradeSide=_model.ProtoOATradeSide.BUY, dealStatus=deal_status))
    return res


def _serve_order_details(broker, answer) -> list[int]:
    """Answer ``broker``'s ``ProtoOAOrderDetailsReq`` with ``answer(order_id)``.

    :return: The order ids asked for.
    """
    asked: list[int] = []

    async def account_request(req):
        assert isinstance(req, _oa.ProtoOAOrderDetailsReq)
        asked.append(req.orderId)
        return answer(req.orderId)

    broker._account_request = account_request
    return asked


def _leg_ids(broker) -> list[str]:
    return [leg.leg_id for leg in asyncio.run(broker.fetch_raw_positions("EURUSD"))]


def __test_held_execution_close_is_declared_supported__():
    assert CTrader.supports_held_execution_close is True
    assert _FakeBroker().supports_held_execution_close is True


@pytest.mark.parametrize(('position_volume', 'expected_volume'), [
    (1000, 1000), (600, 600), (3000, 1000),
], ids=['as-read', 'shrank-since-the-read', 'grew-since-the-read'])
def __test_netted_held_execution_close_is_sized_by_the_venue_position__(
        tmp_path, position_volume, expected_volume):
    """The close targets the symbol's one netting position, which the journal
    owns no row of, by the engine's quantity and never by more than the
    position holds."""
    broker = _FakeBroker(reconcile=_open_eurusd_position(position_id=_PID,
                                                         volume=position_volume))
    _open_store(tmp_path, broker)
    broker._canned_event = _exec_event(
        _model.ProtoOAExecutionType.ORDER_ACCEPTED,
        order=_make_order(order_id=888, position_id=_PID, closing=True,
                          side=_model.ProtoOATradeSide.SELL))

    order = asyncio.run(broker.execute_close(_envelope(_HELD_CLOSE)))

    assert len(broker.sent) == 1
    req = broker.sent[0]
    assert isinstance(req, _oa.ProtoOAClosePositionReq)
    assert (req.positionId, req.volume) == (_PID, expected_volume)
    assert order.client_order_id == _HELD_CLOSE_COID and order.reduce_only is True
    assert order.qty == volume_to_units(expected_volume)
    # Journalled persist-first under the close's own client order id.
    assert broker.coid_at_dispatch == _HELD_CLOSE_COID
    assert broker.state_at_dispatch == 'ctrader_close'
    record = broker._own_close_history[-1]
    assert (record.coid, record.from_entry, record.settle_entry) == (
        _HELD_CLOSE_COID, _HELD_CLOSE.pine_id, None)


def __test_netted_held_execution_close_fill_names_the_close__(tmp_path):
    """The close's fill is a ``LegType.CLOSE`` fill of the close's order,
    labelled with the intent's pine id: the core books it up to the book."""
    broker = _FakeBroker(reconcile=_open_eurusd_position(position_id=_PID))
    _open_store(tmp_path, broker)
    broker._canned_event = _exec_event(
        _model.ProtoOAExecutionType.ORDER_ACCEPTED,
        order=_make_order(order_id=888, position_id=_PID, closing=True,
                          side=_model.ProtoOATradeSide.SELL))
    asyncio.run(broker.execute_close(_envelope(_HELD_CLOSE)))

    fill = broker._translate_exec_event(_closing_fill(order_id=888, deal_id=9001))

    assert fill is not None and fill.leg_type is LegType.CLOSE
    assert fill.order.client_order_id == _HELD_CLOSE_COID
    assert fill.from_entry == _HELD_CLOSE.pine_id
    assert fill.fill_qty == 10.0 and fill.journal_fill_qty == 10.0


def __test_netted_held_execution_close_never_closes_the_other_side__(tmp_path):
    """A position on the other side than the close reduces is not the exposure
    the strategy asked to close: nothing is journalled or sent."""
    res = _oa.ProtoOAReconcileRes()
    res.position.append(_position(position_id=_PID, volume=1000,
                                  side=_model.ProtoOATradeSide.SELL))
    broker = _FakeBroker(reconcile=res)
    _open_store(tmp_path, broker)

    with pytest.raises(OrderSkippedByPlugin) as exc:
        asyncio.run(broker.execute_close(_envelope(_HELD_CLOSE)))

    assert exc.value.reason == 'nothing_to_close'
    assert broker.sent == []
    assert broker.store_ctx.get_order(_HELD_CLOSE_COID) is None


def __test_netted_held_execution_close_on_a_flat_venue_is_a_skip__(tmp_path):
    broker = _FakeBroker(reconcile=_oa.ProtoOAReconcileRes())
    _open_store(tmp_path, broker)

    with pytest.raises(OrderSkippedByPlugin) as exc:
        asyncio.run(broker.execute_close(_envelope(_HELD_CLOSE)))

    assert exc.value.reason == 'nothing_to_close'
    assert broker.sent == []


@pytest.mark.parametrize(('reject', 'reason'), [
    (_position_not_found_reject, 'nothing_to_close'),
    (_position_locked_reject, 'position_locked'),
], ids=['position-gone', 'position-busy'])
def __test_netted_held_execution_close_racing_the_venue_is_a_skip__(tmp_path, reject, reason):
    """The engine reads the venue again before it sends another close."""
    broker = _FakeBroker(reconcile=_open_eurusd_position(position_id=_PID))
    _open_store(tmp_path, broker)
    broker._raise_on_dispatch = reject()

    with pytest.raises(OrderSkippedByPlugin) as exc:
        asyncio.run(broker.execute_close(_envelope(_HELD_CLOSE)))

    assert exc.value.reason == reason
    row = broker.store_ctx.get_order(_HELD_CLOSE_COID)
    assert row is not None and row.closed_ts_ms is not None


def __test_netted_held_execution_close_reject_propagates__(tmp_path):
    broker = _FakeBroker(reconcile=_open_eurusd_position(position_id=_PID))
    _open_store(tmp_path, broker)
    reject = ExchangeOrderRejectedError("cTrader rejected the order (TRADING_BAD_VOLUME)")
    reject.__cause__ = CTraderProtocolError('TRADING_BAD_VOLUME', '')
    broker._raise_on_dispatch = reject

    with pytest.raises(ExchangeOrderRejectedError):
        asyncio.run(broker.execute_close(_envelope(_HELD_CLOSE)))

    row = broker.store_ctx.get_order(_HELD_CLOSE_COID)
    assert row is not None and row.closed_ts_ms is not None
    assert broker._own_closes == []


def __test_netted_held_execution_close_with_an_unknown_outcome_keeps_claiming_its_fill__(
        tmp_path):
    """A lost answer ends the close's row without evidence of its outcome
    (``answer_lost``), and a closing fill on the position is still the
    close's, under its label."""
    broker = _FakeBroker(reconcile=_open_eurusd_position(position_id=_PID))
    _open_store(tmp_path, broker)
    broker._raise_on_dispatch = OrderDispositionUnknownError(
        "close timed out", client_order_id=_HELD_CLOSE_COID)

    with pytest.raises(OrderDispositionUnknownError):
        asyncio.run(broker.execute_close(_envelope(_HELD_CLOSE)))

    row = broker.store_ctx.get_order(_HELD_CLOSE_COID)
    assert row is not None and (row.extras or {})['ctrader_close']['outcome'] == 'answer_lost'
    assert [payload['reason'] for _i, coid, _r, payload
            in broker.store_ctx.iter_events_by_kind_for_run_id('ctrader_close_unresolved')
            if coid == _HELD_CLOSE_COID] == ['answer_lost']
    fill = broker._translate_exec_event(_closing_fill(order_id=888, deal_id=9001))
    assert fill is not None and fill.leg_type is LegType.CLOSE
    assert fill.from_entry == _HELD_CLOSE.pine_id


def __test_netted_held_execution_close_fill_after_a_restart_names_the_close__(tmp_path):
    """The close's record is journalled before the send: a restarted process
    still labels its fill with the close's id and pine id."""
    broker = _FakeBroker(reconcile=_open_eurusd_position(position_id=_PID))
    _open_store(tmp_path, broker)
    broker._canned_event = _exec_event(
        _model.ProtoOAExecutionType.ORDER_ACCEPTED,
        order=_make_order(order_id=888, position_id=_PID, closing=True,
                          side=_model.ProtoOATradeSide.SELL))
    asyncio.run(broker.execute_close(_envelope(_HELD_CLOSE)))
    broker.store_ctx.close()

    restarted = _FakeBroker(reconcile=_open_eurusd_position(position_id=_PID))
    _open_store(tmp_path, restarted)
    fill = restarted._translate_exec_event(_closing_fill(order_id=888, deal_id=9001))

    assert fill is not None and fill.leg_type is LegType.CLOSE
    assert fill.order.client_order_id == _HELD_CLOSE_COID
    assert fill.from_entry == _HELD_CLOSE.pine_id


def __test_netted_position_of_a_held_entry_order_is_the_run_s__(tmp_path):
    """The engine sizes the close from ``get_position``: a netting position
    the held entry's order executed into is the run's while the hold stands,
    though its journal row recorded no position."""
    broker = _FakeBroker(reconcile=_open_eurusd_position(position_id=_PID))
    _open_store(tmp_path, broker)
    asked = _serve_order_details(
        broker, lambda order_id: _order_details(order_id, deals=(_PID,)))
    assert asyncio.run(broker.get_position("EURUSD")) is None
    assert asked == []

    _hold_entry(broker, _HELD_ORDER)
    position = asyncio.run(broker.get_position("EURUSD"))

    assert position is not None and (position.side, position.size) == ('long', 10.0)
    assert asked == [_HELD_ORDER]
    _release_hold(broker)
    assert asyncio.run(broker.get_position("EURUSD")) is None


def __test_hedged_leg_of_a_held_entry_order_is_the_run_s__(tmp_path):
    """The leg the held entry's order opened is listed (unattributed) beside
    the journal's legs while the hold stands; another run's leg is not."""
    broker = _hedged_broker(
        _position(position_id=1, volume=1000, open_ts=1000),
        _position(position_id=_PID, volume=1000, open_ts=2000),
        _position(position_id=99, volume=1000, open_ts=3000),
    )
    _open_store(tmp_path, broker)
    _entry_row(broker, coid='c1', pine_id='L1', position_id=1)
    asked = _serve_order_details(
        broker, lambda order_id: _order_details(order_id, deals=(_PID,)))
    assert _leg_ids(broker) == ['1']
    assert asked == []

    _hold_entry(broker, _HELD_ORDER, 'not-an-order-id')
    legs = asyncio.run(broker.fetch_raw_positions("EURUSD"))
    position = asyncio.run(broker.get_position("EURUSD"))

    assert [(leg.leg_id, leg.entry_id) for leg in legs] == [('1', 'L1'), (str(_PID), None)]
    assert position is not None and (position.side, position.size) == ('long', 20.0)
    assert asked == [_HELD_ORDER], "the venue's link is read once and kept"
    _release_hold(broker)
    assert _leg_ids(broker) == ['1']
    assert broker._held_order_positions == {}


@pytest.mark.parametrize(('details', 'linked'), [
    (lambda oid: _order_details(oid, deals=(_PID,)), True),
    (lambda oid: _order_details(oid, executed=1000, order_position=_PID), True),
    (lambda oid: _order_details(oid, executed=0, order_position=_PID), False),
    (lambda oid: _order_details(oid, deals=(_PID,), executed=0, deal_filled=0), False),
    (lambda oid: _order_details(oid, deals=(_PID,), executed=0,
                                deal_status=_model.ProtoOADealStatus.REJECTED), False),
    (lambda oid: _order_details(oid, deals=(_PID,), order_position=_PID, closing=True), False),
], ids=['executed-deal', 'executed-order', 'order-executed-nothing', 'deal-filled-nothing',
        'deal-rejected', 'closing-order'])
def __test_hedged_leg_of_a_held_entry_order_is_linked_only_by_an_execution__(
        tmp_path, details, linked):
    """Only the venue's own linkage of an execution makes the leg the run's: a
    deal that executed volume into it, or the order's linked position once the
    order executed; a closing order opens nothing."""
    broker = _hedged_broker(_position(position_id=_PID, volume=1000))
    _open_store(tmp_path, broker)
    _serve_order_details(broker, details)
    _hold_entry(broker, _HELD_ORDER)

    assert _leg_ids(broker) == ([str(_PID)] if linked else [])


def __test_hedged_leg_link_read_failure_is_asked_again_later__(tmp_path):
    """A failed read links nothing (never a guess) and is asked again only
    after the recheck window."""
    broker = _hedged_broker(_position(position_id=_PID, volume=1000))
    _open_store(tmp_path, broker)
    _hold_entry(broker, _HELD_ORDER)
    answers = {'fail': True}

    def details(order_id):
        if answers['fail']:
            raise CTraderProtocolError('ORDER_NOT_FOUND', '')
        return _order_details(order_id, deals=(_PID,))

    asked = _serve_order_details(broker, details)
    assert _leg_ids(broker) == []
    assert _leg_ids(broker) == []
    assert asked == [_HELD_ORDER], "throttled inside the recheck window"

    answers['fail'] = False
    broker._held_order_link_read[_HELD_ORDER] -= 10.0
    assert _leg_ids(broker) == [str(_PID)]
    assert asked == [_HELD_ORDER, _HELD_ORDER]


def __test_hedged_leg_of_a_held_entry_order_is_listed_again_after_a_restart__(tmp_path):
    """The hold survives a restart, and so does the leg's visibility: the new
    process reads the venue's link again."""
    broker = _hedged_broker(_position(position_id=_PID, volume=1000))
    _open_store(tmp_path, broker)
    _hold_entry(broker, _HELD_ORDER)
    _serve_order_details(broker, lambda order_id: _order_details(order_id, deals=(_PID,)))
    assert _leg_ids(broker) == [str(_PID)]
    broker.store_ctx.close()

    restarted = _hedged_broker(_position(position_id=_PID, volume=1000))
    _open_store(tmp_path, restarted)
    asked = _serve_order_details(
        restarted, lambda order_id: _order_details(order_id, deals=(_PID,)))

    assert _leg_ids(restarted) == [str(_PID)]
    assert asked == [_HELD_ORDER]


@pytest.mark.parametrize('held', [True, False], ids=['hold-stands', 'no-hold'])
def __test_hedged_held_execution_close_closes_the_held_entry_s_leg__(tmp_path, held):
    """The core's one-way emulator fans the close out over the listed legs: the
    held entry's leg is closed with the booked one; without the hold the venue
    read misses it, and the close is short by exactly that leg."""
    broker = _hedged_broker(
        _position(position_id=1, volume=1000, open_ts=1000),
        _position(position_id=_PID, volume=1000, open_ts=2000),
    )
    _open_store(tmp_path, broker)
    _entry_row(broker, coid='c1', pine_id='L1', position_id=1)
    _serve_order_details(broker, lambda order_id: _order_details(order_id, deals=(_PID,)))
    if held:
        _hold_entry(broker, _HELD_ORDER)
    emulator = OneWayEmulator(broker.store_ctx, mintick=0.00001)
    intent = replace(_HELD_CLOSE, qty=20.0)

    result = asyncio.run(emulator.run_close(_envelope(intent), broker))

    closes = [(req.positionId, req.volume) for req in broker.sent
              if isinstance(req, _oa.ProtoOAClosePositionReq)]
    if held:
        assert closes == [(1, 1000), (_PID, 1000)]
        assert result.shortfall == 0.0
    else:
        assert closes == [(1, 1000)]
        assert result.shortfall == pytest.approx(10.0)


def __test_held_leg_stays_the_run_s_while_the_held_execution_close_covers_it__(tmp_path):
    """The store names the order until the venue close that took its execution
    is retired, also once the entry's own hold is gone."""
    broker = _hedged_broker(_position(position_id=_PID, volume=1000))
    _open_store(tmp_path, broker)
    _serve_order_details(broker, lambda order_id: _order_details(order_id, deals=(_PID,)))
    broker.store_ctx.replace_keyed_events(HELD_EXECUTION_CLOSE_EVENT_KIND, {
        'close': {'order_ids': [str(_HELD_ORDER)]}})

    assert _leg_ids(broker) == [str(_PID)]
    broker.store_ctx.replace_keyed_events(HELD_EXECUTION_CLOSE_EVENT_KIND, {},
                                          removed=['close'])
    assert _leg_ids(broker) == []


# === Startup recovery: a held order's leg is the engine's to recover =====

def _labelled_position(broker, position_id, *, open_ts=1000):
    position = _position(position_id=position_id, volume=1000, open_ts=open_ts)
    position.tradeData.label = broker.store_ctx.run_tag
    return position


def _recovered_legs(broker) -> list[str]:
    return sorted(str((row.extras or {}).get('position_id'))
                  for row in broker.store_ctx.iter_live_orders()
                  if (row.extras or {}).get('recovered_own_leg'))


def __test_startup_adopts_no_leg_of_a_held_order__(tmp_path):
    """An untracked leg with the run's label that a held order executed into is
    booked by the engine's recovery of that order, so the startup recovery
    does not adopt it (a second booking); another lost own leg it adopts."""
    broker = _hedged_broker()
    _open_store(tmp_path, broker)
    res = _oa.ProtoOAReconcileRes()
    res.position.append(_labelled_position(broker, _PID))
    res.position.append(_labelled_position(broker, 4242, open_ts=2000))
    _serve_order_details(broker, lambda order_id: _order_details(order_id, deals=(_PID,)))
    _hold_entry(broker, _HELD_ORDER)

    asyncio.run(broker._recover_untracked_venue_state(res))

    assert _recovered_legs(broker) == ['4242']


def __test_startup_adopts_no_untracked_leg_while_a_held_order_cannot_be_read__(tmp_path):
    """While the venue cannot be asked what a held order executed into, any
    untracked leg of the run may be its: none is adopted."""
    broker = _hedged_broker()
    _open_store(tmp_path, broker)
    res = _oa.ProtoOAReconcileRes()
    res.position.append(_labelled_position(broker, _PID))

    def unreadable(order_id):
        raise CTraderProtocolError('ORDER_NOT_FOUND', '')

    _serve_order_details(broker, unreadable)
    _hold_entry(broker, _HELD_ORDER)
    asyncio.run(broker._recover_untracked_venue_state(res))
    assert _recovered_legs(broker) == []

    _release_hold(broker)
    asyncio.run(broker._recover_untracked_venue_state(res))
    assert _recovered_legs(broker) == [str(_PID)]


# === fetch_order_execution: the bot's own read of a lost execution =======

def _executed_deal(*, deal_id, order_id=_HELD_ORDER, volume=1000, price=1.2,
                   executed_ms=1_700_000_000_000, commission=None):
    deal = _model.ProtoOADeal(
        dealId=deal_id, orderId=order_id, positionId=_PID, volume=volume,
        filledVolume=volume, symbolId=1, createTimestamp=executed_ms,
        executionTimestamp=executed_ms, executionPrice=price,
        tradeSide=_model.ProtoOATradeSide.BUY, dealStatus=_model.ProtoOADealStatus.FILLED)
    if commission is not None:
        deal.commission = commission
        deal.moneyDigits = 2
    return deal


def _filled_order_details(*deals, executed=None,
                          status=_model.ProtoOAOrderStatus.ORDER_STATUS_FILLED,
                          coid='coid-held'):
    order = _make_order(order_id=_HELD_ORDER, volume=2000, position_id=_PID, status=status,
                        executed=executed if executed is not None
                        else sum(deal.filledVolume for deal in deals),
                        order_type=_model.ProtoOAOrderType.LIMIT, limit=1.25)
    order.clientOrderId = coid
    return _oa.ProtoOAOrderDetailsRes(ctidTraderAccountId=999, order=order, deal=list(deals))


def _held_entry_row(broker, *, filled=0.0, order_id=_HELD_ORDER, **extras):
    """The live working-entry row of the held order, linked to no position."""
    create_entry_order_row(
        broker.store_ctx, coid='coid-held', symbol='EURUSD', side='buy', qty=20.0,
        intent_key='L2', pine_entry_id='L2', kind=ENTRY_KIND_WORKING, order_type='limit')
    row_extras = {'kind': ENTRY_KIND_WORKING, 'order_type': 'limit', **extras}
    if order_id is not None:
        row_extras['order_id'] = str(order_id)
    broker.store_ctx.upsert_order('coid-held', state='confirmed', filled_qty=filled,
                                  extras=row_extras)
    if order_id is not None:
        broker.store_ctx.add_ref('coid-held', 'order_id', str(order_id))


def _fetch(broker, order_id=str(_HELD_ORDER), coid=None):
    return asyncio.run(broker.fetch_order_execution(order_id, coid))


def __test_fetch_order_execution_returns_the_deals_as_the_stream_s_fills__(tmp_path):
    """Each deal is a fill under its ``dealId`` (the stream's fill id), at its
    own price and commission; the totals are the venue's; the row is linked to
    the position the deals executed into."""
    broker = _FakeBroker(reconcile=_open_eurusd_position(position_id=_PID))
    _open_store(tmp_path, broker)
    _held_entry_row(broker)
    asked = _serve_order_details(broker, lambda order_id: _filled_order_details(
        _executed_deal(deal_id=91, price=1.2, commission=150),
        _executed_deal(deal_id=92, price=1.3, executed_ms=1_700_000_001_000, commission=250)))

    execution = _fetch(broker)

    assert asked == [_HELD_ORDER]
    assert isinstance(execution, OrderExecution) and execution.fee_reported is True
    order = execution.order
    assert order is not None
    assert (order.id, order.status, order.filled_qty, order.filled_qty_known) == (
        str(_HELD_ORDER), OrderStatus.FILLED, 20.0, True)
    assert order.client_order_id == 'coid-held' and order.fee == pytest.approx(4.0)
    assert [(f.fill_id, f.fill_qty, f.journal_fill_qty, f.fill_price, f.fee, f.pine_id,
             f.leg_type) for f in execution.fills] == [
        ('91', 10.0, 10.0, 1.2, pytest.approx(1.5), 'L2', LegType.ENTRY),
        ('92', 10.0, 10.0, 1.3, pytest.approx(2.5), 'L2', LegType.ENTRY)]
    assert broker.store_ctx.get_order('coid-held').extras['position_id'] == _PID
    assert broker._owned_position_ids() == {_PID}


@pytest.mark.parametrize(('cursor', 'expected'), [
    (10.0, [('92', 10.0)]),
    (5.0, [('91', 5.0), ('92', 10.0)]),
    (20.0, []),
], ids=['first-deal-booked', 'deal-straddles-the-cursor', 'all-booked'])
def __test_fetch_order_execution_returns_only_what_the_row_has_not_counted__(
        tmp_path, cursor, expected):
    """The row's cursor may count a booking from the order's totals under a
    fill id of its own: only the executions beyond it are returned, cut as the
    reconcile pass cuts them, so nothing is booked twice."""
    broker = _FakeBroker(reconcile=_open_eurusd_position(position_id=_PID))
    _open_store(tmp_path, broker)
    _held_entry_row(broker, filled=cursor)
    _serve_order_details(broker, lambda order_id: _filled_order_details(
        _executed_deal(deal_id=91, commission=100),
        _executed_deal(deal_id=92, executed_ms=1_700_000_001_000, commission=100)))

    execution = _fetch(broker)

    assert execution is not None and execution.order is not None
    assert execution.order.filled_qty == 20.0
    assert [(f.fill_id, f.fill_qty) for f in execution.fills] == expected


def __test_fetch_order_execution_says_when_the_commission_is_not_reported__(tmp_path):
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    _held_entry_row(broker)
    _serve_order_details(broker, lambda order_id: _filled_order_details(
        _executed_deal(deal_id=91, commission=100), _executed_deal(deal_id=92)))

    execution = _fetch(broker)

    assert execution is not None and execution.fee_reported is False


def __test_fetch_order_execution_of_an_order_that_executed_nothing__(tmp_path):
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    _held_entry_row(broker)
    _serve_order_details(broker, lambda order_id: _filled_order_details(
        status=_model.ProtoOAOrderStatus.ORDER_STATUS_CANCELLED))

    execution = _fetch(broker)

    assert execution is not None and execution.order is not None
    assert (execution.order.status, execution.order.filled_qty) == (OrderStatus.CANCELLED, 0.0)
    assert execution.fills == ()
    assert (broker.store_ctx.get_order('coid-held').extras or {}).get('position_id') is None


def __test_fetch_order_execution_proves_nothing_from_an_order_the_venue_does_not_find__(
        tmp_path):
    """The order reached the venue (it has an order id): a not-found answer
    proves nothing, the engine asks again."""
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    _held_entry_row(broker)

    def not_found(order_id):
        raise CTraderProtocolError('ORDER_NOT_FOUND', '')

    _serve_order_details(broker, not_found)
    assert _fetch(broker) is None


def __test_fetch_order_execution_reports_a_failed_read__(tmp_path):
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    _held_entry_row(broker)

    def failing(order_id):
        raise CTraderProtocolError('SERVER_ERROR', '')

    _serve_order_details(broker, failing)
    with pytest.raises(CTraderProtocolError):
        _fetch(broker)


@pytest.mark.parametrize(('found', 'conclusive', 'age_s', 'expected'), [
    (True, True, 0.0, 'read'),
    (False, True, 700.0, 'absent'),
    (False, True, 60.0, None),
    (False, False, 700.0, None),
], ids=['found-by-its-echo', 'proven-absent', 'absent-but-too-young', 'search-incomplete'])
def __test_fetch_order_execution_finds_an_entry_by_its_client_order_id__(
        tmp_path, monkeypatch, found, conclusive, age_s, expected):
    """An entry whose row recorded no order id is searched for by the venue's
    ``clientOrderId`` echo; a complete search finding nothing proves it never
    reached the venue once the indexing bound passed since its dispatch."""
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    _held_entry_row(broker, order_id=None)
    row = broker.store_ctx.get_order('coid-held')
    created = row.created_ts_ms
    monkeypatch.setattr(ctrader_recovery, 'epoch_time', lambda: created / 1000.0 + age_s)
    searched: list = []

    async def find_order_by_coid(coid, from_ms):
        searched.append(coid)
        order = _filled_order_details(_executed_deal(deal_id=91)).order if found else None
        return ctrader_recovery._OrderLookupResult(order, conclusive)

    monkeypatch.setattr(broker, '_find_order_by_coid', find_order_by_coid)
    asked = _serve_order_details(
        broker, lambda order_id: _filled_order_details(_executed_deal(deal_id=91)))

    execution = asyncio.run(broker.fetch_order_execution(None, 'coid-held'))

    assert searched == ['coid-held']
    if expected == 'read':
        assert asked == [_HELD_ORDER] and execution is not None
        assert execution.order is not None and execution.order.filled_qty == 10.0
    elif expected == 'absent':
        assert asked == [] and execution == OrderExecution(order=None)
    else:
        assert asked == [] and execution is None


def __test_fetch_order_execution_of_a_close_by_its_client_order_id__(tmp_path, monkeypatch):
    """A close carries no client order id on the venue: its journalled own-close
    records name its position and send time, and what it executed is judged as
    for a leg close. The figures are totals without the commission."""
    broker = _close_journal_broker(tmp_path)
    broker._canned_event = _close_answer(_model.ProtoOAExecutionType.ORDER_ACCEPTED)
    _send_trigger_close(broker)
    asked: list = []
    answer = {'executed': 300}

    async def close_leg_executed(symbol, leg_id, coids, since_ms):
        asked.append((symbol, leg_id, list(coids), since_ms))
        return answer['executed']

    monkeypatch.setattr(broker, 'close_leg_executed', close_leg_executed)
    sent_ms = broker._own_close_history[-1].sent_ms

    partial = asyncio.run(broker.fetch_order_execution(None, _CLOSE_COID))
    answer['executed'] = 1000
    full = asyncio.run(broker.fetch_order_execution(None, _CLOSE_COID))
    answer['executed'] = None
    open_ = asyncio.run(broker.fetch_order_execution(None, _CLOSE_COID))

    assert asked[0] == ('EURUSD', '777', [_CLOSE_COID], sent_ms)
    assert partial is not None and partial.order is not None
    # The close went out on the volume grid: 10 units (the row's quantity).
    assert (partial.order.status, partial.order.qty, partial.order.filled_qty) == (
        OrderStatus.CANCELLED, 10.0, 3.0)
    assert partial.fills is None and partial.fee_reported is False
    assert partial.order.client_order_id == _CLOSE_COID and partial.order.id == '888'
    assert full is not None and full.order is not None
    assert (full.order.status, full.order.filled_qty) == (OrderStatus.FILLED, 10.0)
    assert open_ is None


def __test_fetch_order_execution_of_a_close_the_venue_refused__(tmp_path):
    broker = _close_journal_broker(tmp_path)
    reject = ExchangeOrderRejectedError("cTrader rejected the order (TRADING_BAD_VOLUME)")
    reject.__cause__ = CTraderProtocolError('TRADING_BAD_VOLUME', '')
    broker._raise_on_dispatch = reject
    with pytest.raises(ExchangeOrderRejectedError):
        _send_trigger_close(broker)

    execution = asyncio.run(broker.fetch_order_execution(None, _CLOSE_COID))

    assert execution is not None and execution.order is not None
    assert (execution.order.status, execution.order.filled_qty) == (OrderStatus.REJECTED, 0.0)


def __test_fetch_order_execution_of_an_unknown_client_order_id_cannot_tell__(tmp_path):
    broker = _FakeBroker()
    _open_store(tmp_path, broker)
    assert asyncio.run(broker.fetch_order_execution(None, 'nobody-s-coid')) is None
