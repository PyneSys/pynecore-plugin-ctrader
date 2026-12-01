"""Order-execution mix-in for the cTrader Open API plugin.

Implements the write side of :class:`~pynecore.core.plugin.broker.BrokerPlugin`
on top of :class:`~pynecore_ctrader._base._CTraderBase`: every ``execute_*`` and
``modify_*`` path, plus the order-sizing rules cache and the unit conversions.

cTrader uses position-attribute protective levels, so the exit bracket is a
single ``ProtoOAAmendPositionSLTPReq`` (``tp_sl_bracket = NATIVE``) and
``modify_exit`` amends the live position in place without a protection gap. Order
prices are absolute ``double`` values rounded to the symbol's ``digits``; order
``volume`` is the INT64 centi-unit quantity (see :mod:`~pynecore_ctrader.helpers`).

NETTING accounts merge same-symbol entries into one position, so the position
the exit / close / fail-safe paths target is found by symbol from a fresh
``ProtoOAReconcileReq`` snapshot rather than threaded through per-entry state.

M2 scope: this is the forward dispatch path. Persist-first crash recovery,
reconcile-driven disappearance detection and the cancel-tentative state machine
are M3 — the ``store_ctx`` writes here are a best-effort audit + ref-mapping
trail, guarded so the plugin still runs without persistence (test paths).
"""
import asyncio
from abc import ABC
from collections.abc import Callable
from time import time as epoch_time
from typing import TYPE_CHECKING, NoReturn, cast

from pynecore.core.broker.exceptions import (
    BracketAttachAfterFillRejectedError,
    BrokerError,
    ExchangeConnectionError,
    ExchangeOrderRejectedError,
    ExchangeRateLimitError,
    OrderDispositionUnknownError,
    OrderSkippedByPlugin,
)
from pynecore.core.broker.emulator import aggregate_positions
from pynecore.core.broker.idempotency import (
    KIND_CANCEL,
    KIND_CLOSE,
    KIND_ENTRY,
    KIND_ENTRY_TRIGGERED,
    KIND_EXIT_SL,
    KIND_EXIT_TP,
    KIND_MODIFY_ENTRY,
    KIND_MODIFY_EXIT,
)
from pynecore.core.broker.models import (
    BracketAttachRejectContext,
    CancelDispositionOutcome,
    CancelIntent,
    CloseIntent,
    DispatchEnvelope,
    EntryIntent,
    ExchangeOrder,
    ExitIntent,
    OrderStatus,
    OrderType,
)
from pynecore.core.broker.one_way_emulator import close_leg_row_client_order_id
from pynecore.core.broker.store_helpers import (
    ENTRY_KIND_POSITION,
    ENTRY_KIND_WORKING,
    LEDGER_ROW_STATES,
    STATE_REJECTED,
    create_entry_order_row,
    mark_disposition_unknown,
    mark_rejected,
)
from pynecore.core.plugin import override
from pynecore.types.strategy import ADOPTED_STARTUP_EXTRA_KEY

from .exceptions import (
    CTraderBrokerError,
    is_not_found,
    is_position_locked,
    map_error_code,
    map_protocol_error,
)
from .helpers import (
    ExecutionEvidence,
    parse_protocol_id,
    quantize_volume,
    raw_volume,
    reported_executed,
    round_price,
    volume_to_units,
)
from .messages import OpenApiMessages_pb2 as OpenApiMessages
from .messages import OpenApiModelMessages_pb2 as OpenApiModelMessages
from .models import _SymbolRules
from .protection import (
    _CLOSE_ROW_STATE,
    _FILLED_THEN_CLOSED_EVENT,
    _OWN_ORDER_TERMS_EXTRA,
    _VOLUME_TOL,
    _AnswerFill,
    _ProtectionMixin,
    _nothing_to_amend,
    _write_refused,
    protection_key,
)
from .wire import (
    CTraderConnectionError,
    CTraderProtocolError,
    CTraderRequestSentConnectionError,
    CTraderTimeoutError,
    CTraderWireError,
)

if TYPE_CHECKING:
    from pynecore.core.broker.native_failsafe_manager import NativeBracketSnapshot
    from pynecore.core.broker.storage import OrderRow

_SIDE_TO_TRADE_SIDE = {
    'buy': OpenApiModelMessages.ProtoOATradeSide.BUY,
    'sell': OpenApiModelMessages.ProtoOATradeSide.SELL,
}

#: Close kinds for which a position gone or busy on the venue is an
#: :class:`~pynecore.core.broker.exceptions.OrderSkippedByPlugin` skip, after
#: which the run goes on: a script
#: close and an engine-trigger partial close re-evaluate against the settled
#: book, and the engine reads the venue again before it sends another
#: ``held_execution_close``. Defensive and reversal closes keep the reject.
_SKIPPABLE_CLOSE_KINDS = frozenset({None, 'partial_trigger', 'held_execution_close'})


class _ExecutionMixin(_ProtectionMixin, ABC):
    """Order execution mix-in: every ``execute_*`` and ``modify_*`` path."""

    # --- order-sizing rules + position discovery --------------------------

    async def _get_symbol_rules(self, symbol: str) -> _SymbolRules:
        """Resolve and cache the order-sizing + precision rules for ``symbol``.

        Sourced from the full ``ProtoOASymbolByIdRes`` detail record. Cached
        for the session (the rules are effectively static during a trading
        day); a missing symbol surfaces as an :class:`ExchangeOrderRejectedError`.
        """
        cached = self._symbol_rules.get(symbol)
        if cached is not None:
            return cached
        wire = self._wire
        if wire is None or self._live_account_id is None:
            # Pre-write guard on a dispatch path: no request was (or can be)
            # sent, so this must surface as the recoverable
            # ``ExchangeConnectionError`` the engine parks — a raw
            # ``CTraderConnectionError`` escaping an order dispatch is an
            # untranslated fault the sync engine quarantines the run on
            # (measured live: ctrader cycle 60, post-sleep offline window).
            raise ExchangeConnectionError("cTrader live connection not established")
        if symbol not in self._symbols_by_name:
            await self._fetch_light_symbols(
                wire, self._live_account_id, recover=True,
            )
        symbol_id = self._symbols_by_name.get(symbol)
        if symbol_id is None:
            raise ExchangeOrderRejectedError(f"cTrader: unknown symbol {symbol!r}")
        detail_res = cast(OpenApiMessages.ProtoOASymbolByIdRes, await self._account_request(
            OpenApiMessages.ProtoOASymbolByIdReq(
                ctidTraderAccountId=self._live_account_id, symbolId=[symbol_id],
            )
        ))
        if not detail_res.symbol:
            raise ExchangeOrderRejectedError(
                f"cTrader has no symbol detail for {symbol!r}"
            )
        detail = detail_res.symbol[0]
        rules = _SymbolRules(
            symbol_id=symbol_id,
            digits=detail.digits,
            min_volume=detail.minVolume,
            step_volume=detail.stepVolume,
            max_volume=detail.maxVolume,
        )
        self._symbol_rules[symbol] = rules
        return rules

    async def _find_open_position_id(self, symbol: str) -> int | None:
        """Return the ``positionId`` of the open position for ``symbol``.

        NETTING merges same-symbol entries into one position, so the exit /
        close / fail-safe paths all target the single open position found by
        symbol. ``None`` when the symbol is flat.
        """
        position = await self._find_open_position(symbol)
        return position.positionId if position is not None else None

    async def _find_open_position(
            self, symbol: str,
    ) -> OpenApiModelMessages.ProtoOAPosition | None:
        """Return the open position for ``symbol`` from a fresh snapshot (NETTING).

        The one position :meth:`_find_open_position_id` targets, with its own
        volume and side. ``None`` when the symbol is flat.
        """
        want_id = await self._resolve_state_symbol_id(symbol)
        if want_id is None:
            # Never fall back to a symbol-agnostic match: the exit / close /
            # fail-safe paths would otherwise amend or close an unrelated
            # symbol's position on a multi-symbol account.
            return None
        res = await self._reconcile()
        # NETTING single-position path: the account merges same-symbol entries
        # (and every concurrent run's exposure) into ONE position, so the sole
        # open position IS this run's slice — no ownership filter applies here
        # (that would break closing a startup-adopted own position that carries
        # no entry row). Cross-run leg selection is a HEDGING concern and lives
        # in the emulator's ``fetch_raw_positions`` (owned-scoped there).
        for position in res.position:
            if position.positionStatus != OpenApiModelMessages.ProtoOAPositionStatus.POSITION_STATUS_OPEN:
                continue
            if position.tradeData.symbolId != want_id:
                continue
            return position
        return None

    def _find_working_order_id(self, pine_id: str) -> int | None:
        """Find the live working-order id for a Pine entry id (BrokerStore).

        Returns the broker ``orderId`` the entry was persisted under, or
        ``None`` when no live row matches (already filled / cancelled, or no
        persistence). Used by the cancel / amend-entry paths.
        """
        if self.store_ctx is None:
            return None
        for row in self.store_ctx.iter_live_orders():
            if row.pine_entry_id != pine_id:
                continue
            order_id = (row.extras or {}).get('order_id')
            if order_id is not None:
                return parse_protocol_id(order_id, field='order_id')
        return None

    # --- dispatch helper --------------------------------------------------

    async def _dispatch_order(
            self, req, *, coid: str, context: str,
            predecessor_cancel_ids: tuple[str, ...] | None = None,
    ) -> OpenApiMessages.ProtoOAExecutionEvent:
        """Send an order request and return its acknowledging execution event.

        Every order-mutating request (new / cancel / amend order, amend position
        SL/TP, close position) leaves the client through here, and the wire
        refuses one sent around the venue-write gate. While an
        external-intervention quarantine is latched,
        :meth:`ensure_venue_writes_allowed` refuses the request with
        :class:`VenueWritesQuarantinedError` (an :class:`ExchangeConnectionError`:
        nothing was sent, the caller keeps its state and retries after resume).
        :meth:`_account_request_raw` runs the gate inside the wire's send lock
        right before every physical write, so a quarantine latched while the
        request waits for the lock or for an auth-loss recovery also stops it.

        Translates the wire failure modes into the broker taxonomy: a protocol
        error → mapped reject; a rate-limit rejection → a locally paced,
        pre-write-retryable connection outcome; a timeout →
        :class:`OrderDispositionUnknownError`
        (the dispatch may have landed); a drop *after* the request was written
        (:class:`CTraderRequestSentConnectionError`) → likewise
        :class:`OrderDispositionUnknownError`, since the server may have accepted
        the order; only a pre-write drop (plain :class:`CTraderConnectionError`)
        is a clean :class:`ExchangeConnectionError`. A returned
        ``ProtoOAOrderErrorEvent`` or an ``ORDER_REJECTED`` execution event is
        raised as a mapped reject.

        :param req: The concrete order request message.
        :param coid: The client-order-id, for disposition-unknown correlation.
        :param context: Short label for the ambiguous-timeout message.
        :param predecessor_cancel_ids: Modify-shape declaration forwarded onto
            the :class:`OrderDispositionUnknownError` raises — atomic amend
            call sites pass ``()`` so the engine's parked-modify handling
            treats a CANCELLED push as a genuine external cancel.
        :return: The acknowledging ``ProtoOAExecutionEvent``.
        :raises VenueWritesQuarantinedError: While the venue-write quarantine is
            latched; nothing is sent.
        """
        remaining = self._order_rate_limit_until - asyncio.get_running_loop().time()
        if remaining > 0.0:
            raise ExchangeConnectionError(
                f"cTrader order requests rate-limited for another {remaining:.1f}s"
            )
        self._order_rate_limit_until = 0.0
        try:
            # ``_account_request_raw`` transparently re-authorizes a mid-session
            # account de-auth and re-sends once. That is safe here: an
            # auth-loss error is a definitive server *rejection* (the response
            # proves the order never executed), so re-sending the same
            # ``client_order_id`` cannot duplicate. A failed recovery surfaces
            # as ``ExchangeConnectionError`` (the reconnect path), not a reject.
            # The ``_raw`` variant is used so a wire connection loss / timeout
            # reaches the disposition-unknown classifiers below unconverted —
            # the converting ``_account_request`` would mask the post-write
            # ambiguity and risk the engine duplicating an accepted order.
            message = await self._account_request_raw(req)
        except CTraderProtocolError as exc:
            mapped = map_protocol_error(exc)
            if isinstance(mapped, ExchangeRateLimitError):
                self._order_rate_limit_until = (
                        asyncio.get_running_loop().time() + max(0.0, mapped.retry_after)
                )
                raise ExchangeConnectionError(str(mapped)) from exc
            raise mapped from exc
        except CTraderTimeoutError as exc:
            raise OrderDispositionUnknownError(
                f"cTrader {context} timed out; disposition unknown",
                client_order_id=coid, cause=exc,
                predecessor_cancel_ids=predecessor_cancel_ids,
            ) from exc
        except CTraderRequestSentConnectionError as exc:
            # The request bytes reached (or may have reached) the wire before the
            # link dropped, so the server may already hold the order. Park it as
            # disposition-unknown — a clean ``ExchangeConnectionError`` would let
            # the engine retry and duplicate an entry / close cTrader accepted.
            raise OrderDispositionUnknownError(
                f"cTrader {context} connection lost after send; disposition unknown",
                client_order_id=coid, cause=exc,
                predecessor_cancel_ids=predecessor_cancel_ids,
            ) from exc
        except CTraderConnectionError as exc:
            raise ExchangeConnectionError(str(exc) or "connection lost") from exc

        if isinstance(message, OpenApiMessages.ProtoOAOrderErrorEvent):
            # Chain the raw code as a ``CTraderProtocolError`` cause so the
            # cancel paths can still recognise a not-found race
            # (``ORDER_NOT_FOUND`` / ``POSITION_NOT_FOUND``) when the server
            # reports it as an error EVENT rather than an error RESPONSE.
            cause = CTraderProtocolError(message.errorCode, message.description)
            mapped = map_error_code(message.errorCode, message.description)
            if isinstance(mapped, ExchangeRateLimitError):
                self._order_rate_limit_until = (
                        asyncio.get_running_loop().time() + max(0.0, mapped.retry_after)
                )
                raise ExchangeConnectionError(str(mapped)) from cause
            raise mapped from cause
        if isinstance(message, OpenApiMessages.ProtoOAExecutionEvent):
            if (message.executionType == OpenApiModelMessages.ProtoOAExecutionType.ORDER_REJECTED
                    or message.errorCode):
                cause = CTraderProtocolError(message.errorCode, "")
                mapped = map_error_code(message.errorCode, "")
                if isinstance(mapped, ExchangeRateLimitError):
                    self._order_rate_limit_until = (
                            asyncio.get_running_loop().time()
                            + max(0.0, mapped.retry_after)
                    )
                    raise ExchangeConnectionError(str(mapped)) from cause
                raise mapped from cause
            self._surface_correlated_fill(message)
            return message
        # The request was written and the answer is no verdict on it: the
        # venue may hold the order.
        raise OrderDispositionUnknownError(
            f"cTrader {context}: unexpected response {type(message).__name__}; "
            f"disposition unknown",
            client_order_id=coid, predecessor_cancel_ids=predecessor_cancel_ids,
        )

    def _surface_correlated_fill(self, message: OpenApiMessages.ProtoOAExecutionEvent) -> None:
        """Re-inject a correlated fill onto the order-event stream.

        ``send_request`` consumes the correlated ``ProtoOAExecutionEvent`` off
        the wire (the dispatch future takes it), so a MARKET entry / close that
        fills immediately and comes back as the *response* never reaches
        ``watch_orders``. The sync engine learns fills ONLY from that stream — it
        reads just ``.id`` off the ``execute_*`` return value, never its
        ``status`` / ``filled_qty`` — so without this the position would stay
        stale after a market fill and the strategy could re-enter. Put a terminal
        fill back on the execution queue so ``watch_orders`` emits it.
        ``watch_orders`` de-duplicates by ``dealId``, so if cTrader ALSO pushes
        an uncorrelated copy of the same fill only one ``record_fill`` results —
        correct whether or not the server sends that copy.
        """
        execq = self._exec_events
        if execq is None:
            return
        if message.executionType in (
                OpenApiModelMessages.ProtoOAExecutionType.ORDER_FILLED,
                OpenApiModelMessages.ProtoOAExecutionType.ORDER_PARTIAL_FILL):
            execq.put_nowait(message)

    def _surface_correlated_cancel(
            self, message: OpenApiMessages.ProtoOAExecutionEvent,
    ) -> None:
        """Re-inject a correlated ``ORDER_CANCELLED`` onto the order-event stream.

        Same mechanics as :meth:`_surface_correlated_fill`, for the cancel
        paths: ``send_request`` consumes the correlated ``ORDER_CANCELLED``
        acknowledgement, so cTrader's ONLY cancellation terminal never reaches
        ``watch_orders`` — the sync engine tears its mapping down from the
        ``execute_cancel`` return value alone and no strategy-visible
        ``cancelled`` :class:`OrderEvent` is ever routed. The engine keys the
        cancelled broker order ids as strategy-cancel-expected before this
        message can be drained (same engine thread), so the re-injected event
        lands in the log-as-own-cancel branch — terminal progress the runner
        can observe — and resolves a cancel-tentative key if one is armed.
        A duplicated uncorrelated venue push routes as a key-less external
        cancel observation (log-only), so re-injection cannot double-apply.
        Called AFTER :meth:`_retire_cancelled_working_order`; identity
        resolution on the drained copy may therefore miss (refs are dropped on
        close), which is fine — cancelled events are never gated on identity.
        """
        execq = self._exec_events
        if execq is None:
            return
        execq.put_nowait(message)

    # --- BrokerPlugin: execute path ---------------------------------------

    @override
    async def execute_entry(
            self, envelope: DispatchEnvelope,
    ) -> list[ExchangeOrder]:
        """Open a position (MARKET) or place a working order (LIMIT / STOP).

        The sync engine only ever dispatches plain MARKET / LIMIT / STOP here
        (a Pine stop-limit order is watched upstream and arrives as its LIMIT
        once triggered). Size below
        ``minVolume`` or above ``maxVolume`` is declined with
        :class:`OrderSkippedByPlugin` (never silently clamped) so a single
        out-of-range order never stops the bot's trading. A protective bracket is NOT
        attached here — it arrives as a separate ``strategy.exit`` →
        :meth:`execute_exit`.

        On a HEDGED account the Order Sync Engine routes entries through the core
        one-way emulator (via the PositionPort), so reversal decomposition lives
        there; this path is the netting / single-position placement.
        """
        intent = envelope.intent
        assert isinstance(intent, EntryIntent)
        rules = await self._get_symbol_rules(intent.symbol)
        return await self._place_entry_order(envelope, intent, rules, intent.qty)

    @staticmethod
    def _reject_out_of_range_entry(
            intent: EntryIntent, rules: _SymbolRules, qty: float,
    ) -> None:
        """Skip the entry when ``qty`` falls outside cTrader's volume bounds.

        Compares the *requested* raw centi-units (pre-step rounding, see
        :func:`raw_volume`) against ``minVolume`` / ``maxVolume`` and raises
        :class:`OrderSkippedByPlugin` rather than clamping. Callable as a
        pre-flight so the reversal path can decline before its FIFO closes run.
        """
        requested = raw_volume(qty)
        if requested < rules.min_volume:
            min_units = volume_to_units(rules.min_volume)
            raise OrderSkippedByPlugin(
                f"Skipping {intent.symbol} {intent.side.upper()} entry "
                f"id={intent.pine_id!r}: size {qty} below cTrader minimum "
                f"{min_units}. No order sent.",
                intent_key=intent.intent_key, reason="below_min_volume",
                context={'symbol': intent.symbol, 'qty': qty, 'min_qty': min_units},
            )
        if 0 < rules.max_volume < requested:
            max_units = volume_to_units(rules.max_volume)
            raise OrderSkippedByPlugin(
                f"Skipping {intent.symbol} {intent.side.upper()} entry "
                f"id={intent.pine_id!r}: size {qty} above cTrader maximum "
                f"{max_units}. No order sent.",
                intent_key=intent.intent_key, reason="above_max_volume",
                context={'symbol': intent.symbol, 'qty': qty, 'max_qty': max_units},
            )

    async def _place_entry_order(
            self, envelope: DispatchEnvelope, intent: EntryIntent,
            rules: _SymbolRules, qty: float,
    ) -> list[ExchangeOrder]:
        """Place one MARKET / LIMIT / STOP order of ``qty`` for ``intent``."""
        coid = envelope.client_order_id(
            KIND_ENTRY_TRIGGERED if intent.triggered_entry else KIND_ENTRY,
        )
        self._reject_out_of_range_entry(intent, rules, qty)
        volume = quantize_volume(qty, rules.step_volume)
        qty_units = volume_to_units(volume)
        entry_kind = (ENTRY_KIND_POSITION
                      if intent.order_type == OrderType.MARKET
                      else ENTRY_KIND_WORKING)

        req = OpenApiMessages.ProtoOANewOrderReq(
            ctidTraderAccountId=self._live_account_id,
            symbolId=rules.symbol_id,
            tradeSide=_SIDE_TO_TRADE_SIDE[intent.side],
            volume=volume,
            clientOrderId=coid,
            label=envelope.run_tag,
        )
        if intent.comment:
            req.comment = intent.comment
        if intent.order_type == OrderType.MARKET:
            req.orderType = OpenApiModelMessages.ProtoOAOrderType.MARKET
        elif intent.order_type == OrderType.LIMIT:
            if intent.limit is None:
                raise ExchangeOrderRejectedError(
                    f"cTrader LIMIT entry needs a limit price (id={intent.pine_id!r})"
                )
            req.orderType = OpenApiModelMessages.ProtoOAOrderType.LIMIT
            req.limitPrice = round_price(intent.limit, rules.digits)
            req.timeInForce = OpenApiModelMessages.ProtoOATimeInForce.GOOD_TILL_CANCEL
        else:  # STOP
            if intent.stop is None:
                raise ExchangeOrderRejectedError(
                    f"cTrader STOP entry needs a stop price (id={intent.pine_id!r})"
                )
            req.orderType = OpenApiModelMessages.ProtoOAOrderType.STOP
            req.stopPrice = round_price(intent.stop, rules.digits)
            req.timeInForce = OpenApiModelMessages.ProtoOATimeInForce.GOOD_TILL_CANCEL

        sent_terms = [req.limitPrice if req.HasField('limitPrice') else None,
                      req.stopPrice if req.HasField('stopPrice') else None, volume]
        # Persist-first: write the ``submitted`` row + audit BEFORE the wire send,
        # so a crash between send and ack leaves a recoverable dispatch row keyed
        # on the deterministic coid. ``_dispatch_order`` maps the wire failure
        # modes to the broker taxonomy; the two terminal/pending classes advance
        # the row in lock-step with the journal contract — a timeout / post-send
        # drop is ``OrderDispositionUnknownError`` -> ``disposition_unknown`` for
        # recovery, a definitive reject (incl. margin) is
        # ``ExchangeOrderRejectedError`` -> ``rejected``. A pre-send
        # ``ExchangeConnectionError`` / rate-limit propagates with the row left
        # ``submitted`` (the order never reached the wire) for the next sync.
        if self.store_ctx is not None:
            create_entry_order_row(
                self.store_ctx,
                coid=coid,
                symbol=intent.symbol,
                side=intent.side,
                qty=qty_units,
                intent_key=intent.intent_key,
                pine_entry_id=intent.pine_id,
                kind=entry_kind,
                order_type=intent.order_type.value,
            )
            if intent.order_type is not OrderType.MARKET:
                self._remember_own_order_terms(coid, limit=sent_terms[0], stop=sent_terms[1],
                                               volume=volume)
            self.store_ctx.log_event(
                'dispatch_submitted', client_order_id=coid,
                intent_key=intent.intent_key,
                payload={'kind': entry_kind, 'order_type': intent.order_type.value},
            )

        # Until the venue answers, the order may already have executed: the
        # share bounds of a close judged meanwhile allow for it, and the
        # answer decides the closes whose verdict waited for it.
        self._entry_dispatches_in_flight[coid] = (
            intent.symbol, qty_units if intent.side == 'buy' else -qty_units)
        answer: OpenApiMessages.ProtoOAExecutionEvent | None = None
        refused = False
        try:
            event = answer = await self._dispatch_order(req, coid=coid, context="entry")
        except OrderDispositionUnknownError as exc:
            if self.store_ctx is not None:
                mark_disposition_unknown(self.store_ctx, coid=coid)
                self.store_ctx.log_event(
                    'disposition_unknown', client_order_id=coid,
                    intent_key=intent.intent_key,
                    payload={'phase': 'submit', 'reason': str(exc)},
                )
            raise
        except ExchangeOrderRejectedError as exc:
            refused = _write_refused(exc)
            if self.store_ctx is not None:
                mark_rejected(self.store_ctx, coid=coid)
                self.store_ctx.log_event(
                    'rejected', client_order_id=coid,
                    intent_key=intent.intent_key,
                    payload={'phase': 'submit', 'reason': str(exc)},
                )
            raise
        except ExchangeConnectionError:
            refused = True
            raise
        finally:
            self._entry_dispatches_in_flight.pop(coid, None)
            self._settle_entry_answer(coid, answer, refused=refused)
        order = event.order
        filled = volume_to_units(order.executedVolume)
        self._persist_entry(coid, intent, order, qty_units, filled)
        if intent.order_type is not OrderType.MARKET:
            self._remember_own_order_answer(coid, sent_terms, order)
            self._remember_own_order_attrs(coid, order)
        if filled > 0.0 and event.HasField('deal'):
            # The journal counts this fill before its event is translated.
            self._record_share_effect(
                order.positionId, filled if intent.side == 'buy' else -filled, counted=True,
                executed_ms=event.deal.executionTimestamp, deal_id=event.deal.dealId,
                order_id=order.orderId)

        status = (OrderStatus.FILLED
                  if event.executionType == OpenApiModelMessages.ProtoOAExecutionType.ORDER_FILLED
                  else OrderStatus.OPEN)
        return [ExchangeOrder(
            id=str(order.orderId),
            symbol=intent.symbol,
            side=intent.side,
            order_type=intent.order_type,
            qty=qty_units,
            filled_qty=filled,
            remaining_qty=max(0.0, qty_units - filled),
            price=(round_price(intent.limit, rules.digits)
                   if intent.order_type is OrderType.LIMIT and intent.limit is not None
                   else None),
            stop_price=(round_price(intent.stop, rules.digits)
                        if intent.order_type is OrderType.STOP and intent.stop is not None
                        else None),
            average_fill_price=order.executionPrice or None,
            status=status,
            timestamp=epoch_time(),
            fee=0.0,
            fee_currency='',
            reduce_only=False,
            client_order_id=coid,
        )]

    def _persist_entry(
            self, coid: str, intent: EntryIntent, order, qty_units: float,
            filled: float,
    ) -> None:
        """Best-effort BrokerStore persist + ref-mapping for a new entry.

        Records the entry row keyed by ``pine_entry_id`` and the broker
        ``orderId`` / ``positionId`` aliases so the cancel / amend paths and
        ``watch_orders`` can reverse-map back to Pine identity. Guarded for
        the no-persistence test path.
        """
        if self.store_ctx is None:
            return
        order_id = str(order.orderId)
        position_id = order.positionId or 0
        # Per-order since-anchor for the M3 deal-history bridge: the earliest
        # timestamp a fill of this order could carry. ``utcLastUpdateTimestamp``
        # is the broker-clock order-creation time (a fill is never earlier), so
        # it avoids client-skew; fall back to the client clock when the ack
        # carried no timestamp. The bridge subtracts its own safety skew.
        submitted_at_ms = order.utcLastUpdateTimestamp or int(epoch_time() * 1000)
        # ``upsert_order`` REPLACES the extras blob, so merge on top of the
        # persist-first row's extras — losing ``kind`` there would blind the
        # working-row discriminator in
        # :meth:`get_residual_orders_after_bracket_attach_reject`.
        existing = self.store_ctx.get_order(coid)
        extras = dict(existing.extras or {}) if existing is not None else {}
        extras.update({'order_id': order_id,
                       'position_id': position_id or None,
                       'submitted_at_ms': submitted_at_ms})
        self.store_ctx.upsert_order(
            coid,
            symbol=intent.symbol,
            side=intent.side,
            qty=qty_units,
            # The fill cursor only grows: a fill PUSH that overtook this answer
            # already advanced it past what the answer reports.
            filled_qty=max(filled, existing.filled_qty) if existing is not None else filled,
            state='confirmed',
            intent_key=intent.intent_key,
            pine_entry_id=intent.pine_id,
            exchange_order_id=(str(position_id) if position_id else order_id),
            extras=extras,
        )
        self.store_ctx.add_ref(coid, 'order_id', order_id)
        # FIFO-pin the shared netted position alias (NETTING merges pyramid
        # entries onto one positionId); the per-entry ``extras['position_id']``
        # above keeps every row flattenable on a full close.
        self._link_position_ref(coid, position_id)
        self.store_ctx.log_event(
            'entry_dispatched', client_order_id=coid,
            exchange_order_id=order_id, intent_key=intent.intent_key,
        )

    @override
    async def execute_exit(
            self, envelope: DispatchEnvelope,
    ) -> list[ExchangeOrder]:
        """Attach a TP / SL / trailing bracket to the open position (NATIVE).

        cTrader's protective levels are position attributes, so the full-row
        bracket is one ``ProtoOAAmendPositionSLTPReq`` (no separate exit
        order). The partial-qty bracket (``partial_qty_bracket_exit = SOFTWARE``)
        is engine-driven through :meth:`execute_close`; this path attaches the
        SL/TP to the whole position. The two returned legs carry synthetic
        ``{positionId}:tp`` / ``:sl`` ids so the sync engine's leg accounting
        still works.
        """
        intent = envelope.intent
        assert isinstance(intent, ExitIntent)
        rules = await self._get_symbol_rules(intent.symbol)
        position = await self._find_open_position(intent.symbol)
        if position is None:
            raise ExchangeOrderRejectedError(
                f"cTrader execute_exit: no open position for symbol "
                f"{intent.symbol!r} (from_entry={intent.from_entry!r})"
            )
        position_id = position.positionId

        req = OpenApiMessages.ProtoOAAmendPositionSLTPReq(
            ctidTraderAccountId=self._live_account_id,
            positionId=position_id,
        )
        self._apply_bracket_levels(
            req, stop_price=self._bracket_stop(
                position, intent.side, intent.sl_price, intent.trail_offset, rules),
            tp_price=intent.tp_price, trail_offset=intent.trail_offset,
            rules=rules,
        )

        try:
            await self._write_protection(
                req, position_id=position_id,
                row_coid=self._protection_row(position_id),
                coid=envelope.client_order_id(KIND_EXIT_SL), context="bracket attach",
            )
        except ExchangeOrderRejectedError as exc:
            # The parent entry already filled (the position is OPEN — this amend
            # only attaches its protective levels), so a reject here leaves the
            # position open and UNPROTECTED. Surface it distinctly so the sync
            # engine flattens it with a defensive market close (a plain reject
            # is treated as a no-fill, non-terminal condition and would strand
            # the unprotected position).
            raise self._bracket_attach_reject(intent, position_id, exc) from exc

        if self.store_ctx is not None:
            self.store_ctx.log_event(
                'bracket_attached', intent_key=intent.intent_key,
                exchange_order_id=str(position_id),
                payload={'tp': intent.tp_price, 'sl': intent.sl_price,
                         'trail_offset': intent.trail_offset},
            )
        return self._build_bracket_legs(intent, envelope, position_id, rules)

    def _bracket_stop(
            self, position: OpenApiModelMessages.ProtoOAPosition, side: str,
            sl_price: float | None, trail_offset: float | None, rules: _SymbolRules,
    ) -> float | None:
        """The absolute stop a NETTING bracket write on ``position`` sends.

        An explicit ``sl_price`` anchors the (possibly trailing) stop; a
        trail-only exit (``trail_offset`` set, ``sl_price`` None) gets the
        current-price-derived :meth:`_trailing_anchor`. The anchor never
        replaces a stop the position holds when that would lose protection:
        without the exit side's quote there is no anchor, and the write would
        swap the stop for a trailing flag with no level; an anchor looser than
        a trailing stop the venue has ratcheted would give back protection
        already locked in. The held stop then anchors the trail. ``None``
        only for a position without a stop while the quote is unknown: the
        write goes out as the bare trailing flag the venue seeds.

        Call it after the snapshot ``position`` comes from: the quote read
        here is the one the request carries.
        """
        if sl_price is not None or trail_offset is None:
            return sl_price
        anchor = self._trailing_anchor(side, trail_offset, rules)
        held = self._stop_held_by(position)
        if held is not None:
            held_stop, trailing, _ = held
            if anchor is None or (
                    trailing and self._looser_than_held(side, anchor, held_stop, rules)):
                return held_stop
        return anchor

    @staticmethod
    def _apply_bracket_levels(
            req, *, stop_price: float | None, tp_price: float | None,
            trail_offset: float | None, rules: _SymbolRules,
    ) -> None:
        """Set the SL / TP / trailing fields on a bracket amend request.

        Shared by :meth:`execute_exit`, :meth:`modify_exit` and the
        :meth:`amend_bracket` PositionPort primitive. Levels are in Pine units
        (absolute prices for ``stop_price`` / ``tp_price``, a price distance
        for ``trail_offset``). ``stop_price`` is the stop the write sends, as
        the caller resolved it (:meth:`_bracket_stop` on the NETTING paths,
        :meth:`amend_bracket` itself on a leg): the request carries exactly
        that level, so a caller that checked it sends what it checked. A
        trailing write without a stop goes out as the bare trailing flag the
        venue seeds.
        """
        if stop_price is not None:
            req.stopLoss = round_price(stop_price, rules.digits)
        if tp_price is not None:
            req.takeProfit = round_price(tp_price, rules.digits)
        if trail_offset is not None:
            req.trailingStopLoss = True
        elif stop_price is not None:
            # cTrader requires a Stop Loss in any request that explicitly
            # changes the trailing flag. A static SL can therefore disable a
            # previously trailing stop atomically; TP-only requests must omit
            # this field.
            req.trailingStopLoss = False

    def _trailing_anchor(
            self, side: str, trail_offset: float, rules: _SymbolRules,
    ) -> float | None:
        """Best-effort initial absolute ``stopLoss`` for a trail-only exit.

        cTrader trails from the supplied absolute ``stopLoss`` — the server
        derives the distance as ``|currentPrice - stopLoss|`` and ratchets it in
        the favourable direction. A Pine trailing exit with no explicit stop
        (``trail_offset`` set, ``sl_price`` None) carries no anchor, so seed one
        ``trail_offset`` away from the current price on the exit side: a
        ``'sell'`` exit (flattening a long) trails below, a ``'buy'`` exit
        (flattening a short) above. ``trail_offset`` is in price units, so no
        tick scaling is needed. cTrader has no activation-delay field, so the
        Pine ``trail_price`` activation level cannot be expressed (the trail is
        live immediately); the exact anchor convention is live-verified on the
        Pepperstone demo (§9.18). Under cTrader's default trigger method a
        long's stop triggers on the bid and a short's on the ask, so the
        ``'sell'`` anchor is taken from the bid and the ``'buy'`` anchor from
        the ask: a bid-based short anchor would shrink the distance by the
        spread. Returns ``None`` when the side's current quote is not known
        yet, leaving a bare ``trailingStopLoss=True`` for the server to seed.
        """
        if side == 'sell':
            ref = self._last_bid
        else:
            ref = self._ask_bar[3] if self._ask_bar is not None else None
        if ref is None:
            return None
        anchor = (ref - trail_offset if side == 'sell'
                  else ref + trail_offset)
        return round_price(anchor, rules.digits)

    @staticmethod
    def _build_bracket_legs(
            intent: ExitIntent, envelope: DispatchEnvelope,
            position_id: int, rules: _SymbolRules,
    ) -> list[ExchangeOrder]:
        """Synthesise the TP / SL :class:`ExchangeOrder` legs for a bracket."""
        now_ts = epoch_time()
        legs: list[ExchangeOrder] = []
        if intent.tp_price is not None:
            legs.append(ExchangeOrder(
                id=f"{position_id}:tp",
                symbol=intent.symbol, side=intent.side,
                order_type=OrderType.LIMIT, qty=intent.qty,
                filled_qty=0.0, remaining_qty=intent.qty,
                price=round_price(intent.tp_price, rules.digits), stop_price=None,
                average_fill_price=None, status=OrderStatus.OPEN, timestamp=now_ts,
                fee=0.0, fee_currency='', reduce_only=True,
                client_order_id=envelope.client_order_id(KIND_EXIT_TP),
            ))
        if intent.sl_price is not None or intent.trail_offset is not None:
            legs.append(ExchangeOrder(
                id=f"{position_id}:sl",
                symbol=intent.symbol, side=intent.side,
                order_type=(OrderType.TRAILING_STOP
                            if intent.trail_offset is not None else OrderType.STOP),
                qty=intent.qty, filled_qty=0.0, remaining_qty=intent.qty,
                price=None,
                stop_price=(round_price(intent.sl_price, rules.digits)
                            if intent.sl_price is not None else None),
                average_fill_price=None, status=OrderStatus.OPEN, timestamp=now_ts,
                fee=0.0, fee_currency='', reduce_only=True,
                client_order_id=envelope.client_order_id(KIND_EXIT_SL),
            ))
        return legs

    @staticmethod
    def _bracket_attach_reject(
            intent: ExitIntent, position_id: int,
            cause: ExchangeOrderRejectedError,
    ) -> BracketAttachAfterFillRejectedError:
        """Build the defensive-close error for a rejected bracket amend.

        The open position's side is the inverse of the exit side (a ``"sell"``
        exit flattens a long, a ``"buy"`` exit flattens a short). cTrader's
        NETTING position has no single entry client-order-id, so a stable
        surrogate (symbol + ``from_entry``) keys the defensive ``CloseIntent``
        across retries. Protective levels are position attributes, so no
        residual TP/SL order entities are left behind; the unfilled remainder
        of a partially filled parent LIMIT / STOP working order DOES survive
        the reject, though — see
        :meth:`get_residual_orders_after_bracket_attach_reject`.
        """
        position_side = 'buy' if intent.side == 'sell' else 'sell'
        surrogate_coid = f"__pyne_orphan__{intent.symbol}__{intent.from_entry}"
        code = (cause.__cause__.error_code
                if isinstance(cause.__cause__, CTraderProtocolError) else None)
        return BracketAttachAfterFillRejectedError(
            f"cTrader bracket attach rejected after entry fill "
            f"(positionId={position_id}, from_entry={intent.from_entry!r}): {cause}",
            position_coid=surrogate_coid,
            position_deal_id=str(position_id),
            symbol=intent.symbol,
            position_side=position_side,
            qty=intent.qty,
            from_entry=intent.from_entry,
            exit_id=intent.pine_id,
            error_code=code,
        )

    @override
    def get_residual_orders_after_bracket_attach_reject(
            self, context: BracketAttachRejectContext,
    ) -> list[str]:
        """Enumerate the partial-fill remainder of the parent working order.

        cTrader protective levels are position attributes, so a rejected
        bracket attach leaves no separate TP/SL order entities behind. The one
        residual class is the unfilled remainder of a partially filled parent
        LIMIT / STOP entry: the rejected ``ProtoOAAmendPositionSLTPReq``
        references only the ``positionId`` and does not touch the order, so
        cTrader keeps the working order live — after the defensive close its
        remainder could fill into an unmanaged position.

        Enumeration is keyed on the parent Pine entry id: every live
        BrokerStore row for ``context.from_entry`` still in the ``working``
        kind yields its broker ``orderId``. Safe to call repeatedly — a
        promoted / terminal row drops out of the live set between calls, and a
        stale row is harmless because :meth:`cancel_broker_order_ref`
        normalizes an already-gone order to a no-op. Store-only (no wire
        round-trip): the engine calls this synchronously from the recovery
        path.
        """
        if self.store_ctx is None or context.from_entry is None:
            return []
        refs: list[str] = []
        for row in self.store_ctx.iter_live_orders():
            if row.pine_entry_id != context.from_entry:
                continue
            extras = row.extras or {}
            if extras.get('kind') != ENTRY_KIND_WORKING:
                continue
            order_id = extras.get('order_id')
            if order_id is not None:
                refs.append(str(parse_protocol_id(order_id, field='order_id')))
        return refs

    @override
    async def cancel_broker_order_ref(self, ref: str) -> None:
        """Cancel a residual working order by its raw cTrader ``orderId``.

        Honours the base idempotency contract: an already filled / cancelled
        order (``*_NOT_FOUND``) is a benign no-op; wire trouble surfaces from
        :meth:`_dispatch_order` as :class:`ExchangeConnectionError` /
        :class:`OrderDispositionUnknownError` for the engine's retry loop; any
        other reject propagates as the genuine rejection it is. ``ORDER_CANCEL_REJECTED`` arrives
        as a non-error execution event (a cancel/fill race — the order is
        still live and may yet fill), so it is raised as
        :class:`OrderDispositionUnknownError` to keep the engine retrying
        instead of declaring the recovery complete.
        """
        coid = f"__pyne_residual_cancel__{ref}"
        try:
            event = await self._dispatch_order(
                OpenApiMessages.ProtoOACancelOrderReq(
                    ctidTraderAccountId=self._live_account_id, orderId=int(ref),
                ),
                coid=coid, context="residual cancel",
            )
        except ExchangeOrderRejectedError as exc:
            if isinstance(exc.__cause__, CTraderProtocolError) and is_not_found(
                    exc.__cause__.error_code):
                return
            raise
        if (event.executionType
                == OpenApiModelMessages.ProtoOAExecutionType.ORDER_CANCEL_REJECTED):
            raise OrderDispositionUnknownError(
                f"cTrader residual cancel for order {ref} was rejected by a "
                f"cancel/fill race; the order may still be live",
                client_order_id=coid,
            )

    # --- PositionPort transport surface (core one-way emulation) -----------
    #
    # On a HEDGED account the plugin sets ``self.position_port = self`` and the
    # core ``OneWayEmulator`` drives one-way close / reversal / bracket through
    # these primitives — each sends or reads exactly ONE broker entity; all
    # netting / FIFO / crash-replay lives in core. Netting accounts leave
    # ``position_port`` ``None`` and keep the cheaper single-position
    # ``execute_*`` path. (``fetch_raw_positions`` — the sixth primitive — lives
    # on the state mix-in.)

    async def get_volume_quantizer(self, symbol: str) -> Callable[[float], int]:
        """Return a sync Pine-units -> cTrader centi-grid quantizer for ``symbol``.

        A closure capturing the symbol's immutable ``stepVolume`` so the
        emulator can snap per-leg volumes in a tight loop without an await per
        call.
        """
        rules = await self._get_symbol_rules(symbol)
        step = rules.step_volume
        return lambda units: quantize_volume(units, step)

    async def close_leg(
            self, symbol: str, leg_id: str, volume: int, coid: str,
    ) -> None:
        """Reduce ONE broker leg by ``volume`` centi-units under ``coid``."""
        # Remember which Pine id this leg's close serves BEFORE dispatching:
        # the fill's PUSH copy carries only the venue close ``orderId`` +
        # ``positionId``, so ``_resolve_identity`` labels it from the own-close
        # record ``_send_own_close`` opens with this id; on a startup-adopted
        # position no entry row links, the map also keeps it the run's. The core
        # emulator persists the leg row under the deterministic ``coid``
        # (``{parent}:{leg_id}``) with the close's ``pine_entry_id``.
        pine_id: str | None = None
        intent_key = coid
        if self.store_ctx is not None:
            row = self.store_ctx.get_order(close_leg_row_client_order_id(coid))
            if row is not None:
                pine_id = row.pine_entry_id
                intent_key = row.intent_key or coid
        self._close_dispatch_pine_by_position[int(leg_id)] = pine_id
        self._close_settle_entry_by_position[int(leg_id)] = pine_id
        try:
            await self._send_own_close(
                OpenApiMessages.ProtoOAClosePositionReq(
                    ctidTraderAccountId=self._live_account_id,
                    positionId=int(leg_id), volume=volume,
                ),
                coid=coid, context="close leg",
            )
        except ExchangeOrderRejectedError as exc:
            # The same races ``execute_close`` handles, on the one-way fan
            # path (measured live: ctrader cycle 121, the native fail-safe
            # fill locking the leg the engine-trigger partial close targeted).
            # The core emulator decides whether this close kind is skipped
            # (the run goes on) or must stay a definitive reject.
            cause = exc.__cause__
            if not isinstance(cause, CTraderProtocolError):
                raise
            if is_not_found(cause.error_code):
                raise OrderSkippedByPlugin(
                    f"cTrader close leg {leg_id} for symbol {symbol!r}: the "
                    f"position closed before the close landed "
                    f"({cause.error_code}); nothing to close",
                    intent_key=intent_key,
                    reason='nothing_to_close',
                    context={'symbol': symbol, 'leg_id': leg_id},
                ) from exc
            if is_position_locked(cause.error_code):
                raise OrderSkippedByPlugin(
                    f"cTrader close leg {leg_id} for symbol {symbol!r}: the "
                    f"position is busy with another venue operation "
                    f"({cause.error_code}); re-evaluating next tick",
                    intent_key=intent_key,
                    reason='position_locked',
                    context={'symbol': symbol, 'leg_id': leg_id},
                ) from exc
            raise

    async def reject_out_of_range(
            self, envelope: DispatchEnvelope, qty: float,
    ) -> None:
        """Raise the volume-bounds skip (the run goes on) when ``qty`` is out of range.

        Core's reversal pre-flights the residual size through this before any
        leg close lands, so an out-of-range reversal skips while still true.
        """
        intent = envelope.intent
        assert isinstance(intent, EntryIntent)
        rules = await self._get_symbol_rules(intent.symbol)
        self._reject_out_of_range_entry(intent, rules, qty)

    async def place_leg(
            self, envelope: DispatchEnvelope, qty: float,
    ) -> list[ExchangeOrder]:
        """Open ONE order of ``qty`` for the envelope's entry intent.

        The residual leg of a reversal or a plain add — a MARKET / LIMIT / STOP
        order built from the envelope's :class:`EntryIntent`.
        """
        intent = envelope.intent
        assert isinstance(intent, EntryIntent)
        rules = await self._get_symbol_rules(intent.symbol)
        return await self._place_entry_order(envelope, intent, rules, qty)

    async def amend_bracket(
            self, symbol: str, leg_id: str, *,
            side: str,
            tp_price: float | None,
            sl_price: float | None,
            trail_offset: float | None,
            qty: float,
            coid: str,
    ) -> bool | None:
        """Replicate (or, all-None, clear) a protective bracket on ONE leg.

        cTrader protection is a single position attribute an amend overwrites
        wholesale, so an all-None amend clears it. A leg that vanished between
        the emulator's leg fetch and this amend surfaces as a ``*_NOT_FOUND``
        reject (or, for a clear, as a position its snapshot no longer lists) —
        a benign ``False`` return: nothing was written, so the core records no
        protection on the leg id. A trail-only amend returns ``False`` as well
        whenever its write cannot establish the requested trailing distance:
        without a quote for the exit's side it keeps a stop the position
        already holds (no write), and gives a stopless position the bare
        trailing flag the venue seeds; an anchor looser than a trailing stop
        the venue has ratcheted keeps that stop (written beside a changed
        take-profit, otherwise not written). A ``Nothing to amend``
        answer says the leg already carries exactly the requested protection (the
        core re-sends a co-owner's unchanged level with every merged amend): it is
        a success, and the requested levels are the leg's protection
        (:meth:`~_ProtectionMixin._write_protection`). Any other reject
        propagates as :class:`ExchangeOrderRejectedError`; on the attach path the
        core emulator wraps it into a
        :class:`BracketAttachAfterFillRejectedError` so the open, now-unprotected
        position is flattened defensively instead of staying unprotected.

        ``qty`` is unused: a position's SL/TP covers the whole position, which
        is all the core ever asks of this port (``sized_leg_bracket`` is
        declared ``SOFTWARE``).
        """
        del qty
        position_id = int(leg_id)
        if tp_price is None and sl_price is None and trail_offset is None:
            if not await self._clear_position_bracket(
                    position_id, coid=coid, context="clear bracket",
            ):
                return False
            return None
        rules = await self._get_symbol_rules(symbol)
        established = True
        if sl_price is None and trail_offset is not None:
            held = await self._held_stop(position_id)
            # Read once, after the snapshot: the quote can move or reset while
            # the snapshot is in flight, and the stop checked below is the one
            # the request carries.
            anchor = self._trailing_anchor(side, trail_offset, rules)
            stop_price = anchor
            if held is None:
                # A bare trailing flag lets the venue seed the stop, at a
                # distance this write never sent.
                established = anchor is not None
            else:
                held_stop, trailing, held_tp = held
                tolerance = 0.5 * 10.0 ** -rules.digits
                if (anchor is None
                        or (trailing
                            and self._looser_than_held(side, anchor, held_stop, rules))):
                    # Without an anchor (before a quote, or a bar boundary
                    # that reset the side's quote) the write would replace
                    # the held stop with a trailing flag and no level, and on
                    # a trailing stop the venue has ratcheted past the anchor
                    # it would give back protection already locked in. The
                    # held stop is kept: a changed take-profit of a trailing
                    # position is written with it, anything else waits. The
                    # snapshot cannot show the trailing distance, so nothing
                    # is confirmed: the core writes the leg again on a later
                    # settle, which goes out as asked once a quote is known
                    # and the anchor reaches the held stop.
                    tp_held = (held_tp is None if tp_price is None else (
                        held_tp is not None
                        and abs(held_tp - round_price(tp_price, rules.digits)) <= tolerance))
                    if not trailing or tp_held:
                        return False
                    stop_price = held_stop
                    established = False
        else:
            stop_price = sl_price
        req = OpenApiMessages.ProtoOAAmendPositionSLTPReq(
            ctidTraderAccountId=self._live_account_id, positionId=position_id,
        )
        self._apply_bracket_levels(
            req, stop_price=stop_price, tp_price=tp_price,
            trail_offset=trail_offset, rules=rules,
        )
        try:
            await self._write_protection(
                req, position_id=position_id,
                row_coid=self._protection_row(position_id),
                coid=coid, context="amend bracket",
            )
        except ExchangeOrderRejectedError as exc:
            cause = exc.__cause__
            if isinstance(cause, CTraderProtocolError) and is_not_found(cause.error_code):
                return False
            raise
        return None if established else False

    async def bracket_matches(
            self, symbol: str, leg_id: str, *,
            side: str,
            tp_price: float | None,
            sl_price: float | None,
            trail_offset: float | None,
            qty: float,
    ) -> bool | None:
        """Whether position ``leg_id`` holds exactly the protection this amend writes.

        Reads the position from a fresh reconcile snapshot and compares its
        ``takeProfit`` and trailing flag with the amend's levels after the
        symbol's price rounding. The ``stopLoss`` is compared too unless the
        amend asks for a trailing stop: cTrader then moves the stop itself.
        The position does not report the trailing distance either, so a
        trailing position whose take-profit matches a trailing write cannot
        tell whether this write or an earlier trailing stop is in force (the
        amend from one trailing stop to another with the take-profit kept):
        the answer is ``None``, "cannot tell", never a guessed match. A
        position that is not open holds nothing and matches no write.
        """
        del side, qty
        position_id = int(leg_id)
        rules = await self._get_symbol_rules(symbol)
        snapshot = await self._reconcile()
        position = next(
            (position for position in snapshot.position
             if position.positionId == position_id
             and position.positionStatus
             == OpenApiModelMessages.ProtoOAPositionStatus.POSITION_STATUS_OPEN),
            None,
        )
        if position is None:
            return False
        tolerance = 0.5 * 10.0 ** -rules.digits

        def same(held: float | None, wanted: float | None) -> bool:
            if held is None or wanted is None:
                return held is wanted
            return abs(held - round_price(wanted, rules.digits)) <= tolerance

        held_tp = position.takeProfit if position.HasField('takeProfit') else None
        held_sl = position.stopLoss if position.HasField('stopLoss') else None
        trailing = position.HasField('trailingStopLoss') and position.trailingStopLoss
        if not same(held_tp, tp_price):
            return False
        if trail_offset is not None:
            if not trailing or held_sl is None:
                return False
            return None
        return not trailing and same(held_sl, sl_price)

    async def _send_own_close(
            self, req: OpenApiMessages.ProtoOAClosePositionReq, *,
            coid: str, context: str, row: tuple[str, str] | None = None,
    ) -> OpenApiMessages.ProtoOAExecutionEvent:
        """Send one position close, recording it as this run's own close.

        The record lets :meth:`_close_fill_origin` tell this close's fills from
        a manual close: it claims fills of the close ``orderId`` the response
        names, and any closing fill on the position while the response is
        outstanding or its outcome unknown. A definitive reject or a pre-write
        failure the venue provably refused (:func:`_write_refused`) drops it;
        nothing was executed. Any other failure — a timeout, a drop after the
        write, an unexpected response, a cancellation — may have executed the
        close: its outcome is unknown.

        :param row: ``(symbol, side)`` of the close's journal row, written with
            the record before the request (:meth:`_open_own_close`); the record
            ends it once its outcome is proven.
        :raises JournalWriteError: When the record could not be journalled:
            the close was not sent.
        """
        record = self._open_own_close(req.positionId, volume_to_units(req.volume),
                                      coid=coid, volume_cents=req.volume, row=row)
        try:
            event = await self._dispatch_order(req, coid=coid, context=context)
        except BaseException as exc:
            if _write_refused(exc):
                self._drop_own_close(record)
            else:
                self._settle_own_close(record, None)
            raise
        answer_fill: _AnswerFill | None = None
        if event.HasField('deal') and event.deal.filledVolume > 0:
            deal = event.deal
            answer_fill = _AnswerFill(
                deal_id=deal.dealId, executed_ms=deal.executionTimestamp or None,
                closed=volume_to_units(deal.closePositionDetail.closedVolume
                                       if deal.HasField('closePositionDetail')
                                       else deal.filledVolume))
        self._settle_own_close(
            record, event.order.orderId, answer_fill=answer_fill,
            complete=(event.executionType
                      == OpenApiModelMessages.ProtoOAExecutionType.ORDER_FILLED))
        net = self._signed_share(req.positionId)
        if answer_fill is not None and net:
            # The journal retires this close only once its event is
            # translated; the close takes the bot's net toward zero.
            closed = answer_fill.closed
            self._record_share_effect(
                req.positionId, -closed if net > 0.0 else closed, counted=False,
                executed_ms=answer_fill.executed_ms, deal_id=answer_fill.deal_id,
                order_id=event.order.orderId)
        return event

    async def _clear_position_bracket(
            self, position_id: int, *, coid: str, context: str,
    ) -> bool:
        """Clear one position's protection using cTrader's valid sequence.

        Pepperstone DEMO retains an omitted trailing flag, rejects explicit
        ``False`` without a Stop Loss, and accepts disabling trailing while the
        current Stop Loss is repeated. Clear therefore disables trailing with
        the authenticated current anchor first, then clears SL/TP in a second
        amend that omits the trailing field. A trailing flag left without a
        stop (by an earlier empty amend) arms nothing: only the empty amend
        is sent.

        A guarded position stays guarded while the clear runs: each amend is
        recorded as the bot's own write, so neither the intermediate state nor
        a clear that fails half-way is mistaken for an external edit. A
        position the guard does not hold (its protection was written outside
        the guard, possibly by an earlier process) is cleared as an own write
        in flight from its snapshot read on
        (``_ProtectionMixin._begin_unguarded_write``): an own fill's view of it
        meanwhile is not taken as its protection. The protection
        the clear's own snapshot shows, and each step's levels, are the bot's
        own from then on, so a late view of any of them is no edit. Once the
        clear is done the position is bare: the guard holds no levels as the
        bot's protection (``_ProtectionMixin._mark_bare``), so protection
        someone adds to it later is an edit, and any protection that fires on
        it was set by someone else (``_ProtectionMixin._judge_fired_protection``).

        A guarded position the venue already shows without protection
        (``Nothing to amend``) is the clear's goal state when an own write
        removed it (an earlier clear of the bot's). Otherwise the clear did not
        make the bot's protection empty: the guard keeps the bot's levels, so
        the snapshots that follow judge the removal
        (``_ProtectionMixin._bare_explained_by_own_write``).

        :return: ``False`` when the position is gone (its snapshot no longer
            lists it, or an amend answers ``*_NOT_FOUND``): nothing was
            cleared. ``True`` otherwise.
        """
        key = protection_key(position_id)
        guarded = self._protection_guard().known(key)
        # Read before the clear's own writes join the accepted levels.
        bare_explained = guarded and self._bare_explained_by_own_write(key, position_id)
        if not guarded:
            # In flight from the snapshot read on: an own fill's view taken
            # while the clear reads it would otherwise guard the levels the
            # clear removes as the bot's.
            self._begin_unguarded_write(position_id)
        gone = already_bare = False
        try:
            snapshot = await self._reconcile()
            position = next(
                (item for item in snapshot.position if item.positionId == position_id),
                None,
            )
            if position is None:
                self._release_protection(position_id)
                return False
            # An empty amend leaves the venue's trailing flag set with no stop:
            # such a flag protects nothing, and the plain empty amend below
            # clears whatever else the position holds.
            trailing = self._venue_protection(position).trailing
            requests: list[OpenApiMessages.ProtoOAAmendPositionSLTPReq] = []
            if trailing:
                requests.append(OpenApiMessages.ProtoOAAmendPositionSLTPReq(
                    ctidTraderAccountId=self._live_account_id,
                    positionId=position_id,
                    stopLoss=position.stopLoss,
                    trailingStopLoss=False,
                ))
            requests.append(OpenApiMessages.ProtoOAAmendPositionSLTPReq(
                ctidTraderAccountId=self._live_account_id,
                positionId=position_id,
            ))
            if not guarded:
                # Still the bot's own levels for the bare position's guard
                # (``_ProtectionMixin._guard_bare``): what the clear removes, as
                # its own snapshot shows it, and each step it sends.
                self._remember_own_levels(key, self._venue_protection(position))
            for index, request in enumerate(requests, start=1):
                step_context = f"{context} ({index}/{len(requests)})"
                try:
                    if guarded:
                        await self._write_protection(
                            request, position_id=position_id, row_coid=None,
                            coid=coid, context=step_context,
                            nothing_to_amend_lands=False,
                        )
                    else:
                        levels = self._requested_protection(request)
                        if levels is not None:
                            self._remember_own_levels(key, levels)
                        await self._dispatch_order(request, coid=coid, context=step_context)
                except ExchangeOrderRejectedError as exc:
                    cause = exc.__cause__
                    if isinstance(cause, CTraderProtocolError) and is_not_found(
                            cause.error_code):
                        gone = True
                        break
                    # An amend on a position that already carries no protection
                    # rejects with ``INVALID_REQUEST: Nothing to amend.`` (live
                    # incident: reversal pre-clear raced the close-leg fills — the
                    # first clear had already stripped the shared bracket, and the
                    # forced-cancel retry re-drove the clear on the bare position,
                    # crashing the run). Nothing to amend IS the clear's goal
                    # state, so treat it as an idempotent success. Only the last
                    # step clears: an earlier one answering so (the trailing
                    # flag was already off) leaves the stop armed, so the clear
                    # still follows.
                    if _nothing_to_amend(exc):
                        if index < len(requests):
                            continue
                        already_bare = True
                        break
                    raise
        finally:
            if not guarded:
                self._end_unguarded_write(position_id)
        if already_bare and guarded and not bare_explained:
            # No own write removed the bot's protection: the venue being
            # without it is not the clear's doing, so the guard keeps the
            # bot's levels and the next snapshots judge the removal.
            self._note_clear_found_bare(position_id)
            return True
        if gone or already_bare:
            self._release_protection(position_id)
        if gone:
            return False
        self._unguarded_protection.discard(position_id)
        self._mark_bare(position_id)
        return True

    async def _held_stop(self, position_id: int) -> tuple[float, bool, float | None] | None:
        """The Stop Loss an open position holds, with its trailing flag and take-profit.

        Reads a fresh reconcile snapshot. ``None`` when the position is not
        open or has no Stop Loss.

        :return: ``(stop, trailing, take_profit)``; ``take_profit`` is ``None``
            when the position has none.
        """
        snapshot = await self._reconcile()
        position = next(
            (position for position in snapshot.position
             if position.positionId == position_id
             and position.positionStatus
             == OpenApiModelMessages.ProtoOAPositionStatus.POSITION_STATUS_OPEN),
            None,
        )
        if position is None:
            return None
        return self._stop_held_by(position)

    @staticmethod
    def _stop_held_by(
            position: OpenApiModelMessages.ProtoOAPosition,
    ) -> tuple[float, bool, float | None] | None:
        """The Stop Loss ``position`` holds, with its trailing flag and take-profit.

        :return: ``(stop, trailing, take_profit)``, ``None`` when the position
            has no Stop Loss; ``take_profit`` is ``None`` when it has none.
        """
        if not position.HasField('stopLoss'):
            return None
        trailing = position.HasField('trailingStopLoss') and position.trailingStopLoss
        held_tp = position.takeProfit if position.HasField('takeProfit') else None
        return position.stopLoss, trailing, held_tp

    @staticmethod
    def _looser_than_held(
            side: str, anchor: float, held_stop: float, rules: _SymbolRules,
    ) -> bool:
        """Whether a trailing ``anchor`` sits farther from the price than ``held_stop``.

        A ``'sell'`` exit's stop is below the price and a ``'buy'`` exit's
        above it; levels within half a price step are the same level.
        """
        tolerance = 0.5 * 10.0 ** -rules.digits
        if side == 'sell':
            return anchor < held_stop - tolerance
        return anchor > held_stop + tolerance

    def _close_settle_entry(self, intent: CloseIntent) -> str | None:
        """The Pine entry the core settles a close's fills against.

        Mirrors the core's close-fill binding: a script close settles the
        entry it names (``None`` for ``strategy.close_all``), an engine-made
        close aimed at one entry (``partial_trigger``, ``marketable_exit``)
        its ``target_entry_id``, a ``defensive_close`` the entry of the
        position row it targets, a ``reversal_close`` and a
        ``held_execution_close`` (both symbol-wide) no entry.

        :param intent: The close being dispatched.
        """
        if intent.synthetic_kind is None:
            return intent.pine_id or None
        if intent.synthetic_kind in ('partial_trigger', 'marketable_exit'):
            return intent.target_entry_id
        if (intent.synthetic_kind == 'defensive_close' and self.store_ctx is not None
                and intent.target_position_coid):
            row = self.store_ctx.get_order(intent.target_position_coid)
            return row.pine_entry_id if row is not None else None
        return None

    @staticmethod
    def _raise_nothing_to_close(
            intent: CloseIntent, why: str, *, cause: BaseException | None = None,
    ) -> NoReturn:
        """Surface a close whose position is already gone.

        :param intent: The close intent being dispatched.
        :param why: Own-worded reason, e.g. ``"no open position"``.
        :param cause: The venue reject to chain, when the venue answered.
        :raises OrderSkippedByPlugin: For script and engine-trigger partial
            closes — the book is flat on that side, nothing to close — and for
            a ``held_execution_close``: the venue holds nothing it could close,
            and the engine reads the venue again before it sends another.
        :raises ExchangeOrderRejectedError: For defensive / reversal closes.
        """
        if intent.synthetic_kind in _SKIPPABLE_CLOSE_KINDS:
            raise OrderSkippedByPlugin(
                f"cTrader execute_close: {why} for symbol {intent.symbol!r}; "
                f"nothing to close",
                intent_key=intent.intent_key,
                reason='nothing_to_close',
                context={'symbol': intent.symbol, 'side': intent.side,
                         'synthetic_kind': intent.synthetic_kind},
            ) from cause
        raise ExchangeOrderRejectedError(
            f"cTrader execute_close: {why} for symbol {intent.symbol!r}"
        ) from cause

    @staticmethod
    def _held_execution_close_volume(
            intent: CloseIntent, position: OpenApiModelMessages.ProtoOAPosition, volume: int,
    ) -> int:
        """The volume of a netting ``held_execution_close``, never more than the position holds.

        The engine sized the close from the venue position it read right
        before (``intent.qty``), which includes an execution no journal row
        of the run may own. The close is a ``ProtoOAClosePositionReq`` of the
        symbol's one position, a request for "closing or partially closing of
        an existing position", and its volume is capped at that position's
        own ``tradeData.volume`` in this snapshot: a position that shrank since
        the engine's read is closed by what it still holds, so the close never
        asks the venue for more than the position (what the venue does with a
        larger volume is not documented). A position on the other side than
        the close reduces is not the exposure the strategy asked to close:
        nothing is sent.

        :param intent: The ``held_execution_close``.
        :param position: The symbol's open position in the snapshot the close
            targets.
        :param volume: ``intent.qty`` on the symbol's volume grid.
        :return: The volume to send, in centi-units.
        :raises OrderSkippedByPlugin: When the position is on the other side
            (reason ``nothing_to_close``).
        """
        holds_long = position.tradeData.tradeSide == OpenApiModelMessages.ProtoOATradeSide.BUY
        if holds_long != (intent.side == 'sell'):
            raise OrderSkippedByPlugin(
                f"cTrader execute_close: the open position of {intent.symbol!r} is on the "
                f"other side than the {intent.side} close reduces; nothing to close",
                intent_key=intent.intent_key,
                reason='nothing_to_close',
                context={'symbol': intent.symbol, 'side': intent.side,
                         'synthetic_kind': intent.synthetic_kind,
                         'position_id': position.positionId},
            )
        return min(volume, int(position.tradeData.volume))

    @override
    async def execute_close(
            self, envelope: DispatchEnvelope,
    ) -> ExchangeOrder:
        """Close (or partially reduce) the open position with a market close.

        ``ProtoOAClosePositionReq(positionId, volume)`` reduces by ``volume``
        centi-units (the full position ``volume`` for a full close, a slice for
        a partial). The realized PnL settles on the ``watch_orders`` fill via
        ``deal.closePositionDetail``.

        A close that finds the position already gone — no open position on the
        symbol, or the venue answering the close with a not-found code — is
        already satisfied: the book is flat there and the settling fill arrives
        on the event stream. Script closes and engine-trigger partial closes
        surface that as an :class:`OrderSkippedByPlugin` skip, the run going
        on, so the engine re-evaluates against the settled book; defensive and reversal
        closes keep the loud reject, their producers own dedicated recovery
        contracts. A close the venue refuses because the position is busy
        (``POSITION_LOCKED``: another operation is executing on it) gets the
        same skip with its own reason — the position may
        still hold size, so the engine re-evaluates against the next
        snapshot instead of retiring the close.

        A ``held_execution_close`` (the engine's close of the venue position
        over an entry whose execution evidence never arrived; netting
        accounts, :attr:`~_CTraderBase.supports_held_execution_close`) closes
        the symbol's one position by ``intent.qty``, capped at the volume that
        position holds and refused when it is on the other side
        (:meth:`_held_execution_close_volume`). A position that is gone or
        busy is the same skip as a script close's: the engine
        reads the venue again before it sends another. Its journal row, its
        own-close record and its fills carry the close's client order id and
        label like any close of the run.

        The close is journalled persist-first: a row under its client order id
        (:data:`~pynecore_ctrader.protection._CLOSE_ROW_STATE`) is written with
        its own-close record before the request goes out, and ends with what
        the evidence proves — ``confirmed`` with a ``confirmed`` event once the
        close's own fills cover its whole volume or its order's final status
        shows it executed, ``rejected`` once the
        venue refused it, the core's ended-unfilled or ended-partially mark
        once the venue ended the order with nothing or only part of it
        executed, closed without any of them when nothing ever will show
        whether it executed. That row is what the engine settles a held
        partial-bracket close from after an unknown outcome or a restart. A
        failed persist-first write raises
        :class:`~pynecore.core.broker.exceptions.JournalWriteError` with
        nothing sent and no row left.
        """
        intent = envelope.intent
        assert isinstance(intent, CloseIntent)
        coid = envelope.client_order_id(KIND_CLOSE)
        rules = await self._get_symbol_rules(intent.symbol)
        position = await self._find_open_position(intent.symbol)
        if position is None:
            self._raise_nothing_to_close(intent, "no open position")
        position_id = position.positionId
        volume = quantize_volume(intent.qty, rules.step_volume)
        if intent.synthetic_kind == 'held_execution_close':
            volume = self._held_execution_close_volume(intent, position, volume)
        # Same identity as ``close_leg``: the own-close record
        # ``_send_own_close`` opens takes this label and settlement entry, and
        # a startup-adopted position no entry row carries the ``position_id``
        # ref of stays the run's through this map.
        self._close_dispatch_pine_by_position[position_id] = (
                intent.pine_id or None
        )
        self._close_settle_entry_by_position[position_id] = self._close_settle_entry(intent)
        try:
            event = await self._send_own_close(
                OpenApiMessages.ProtoOAClosePositionReq(
                    ctidTraderAccountId=self._live_account_id,
                    positionId=position_id, volume=volume,
                ),
                coid=coid, context="close", row=(intent.symbol, intent.side),
            )
        except ExchangeOrderRejectedError as exc:
            # The position closed between the lookup and the close landing
            # (measured live: the native fail-safe SL took the whole position
            # in the same tick the software SL-partial closes dispatched).
            cause = exc.__cause__
            if isinstance(cause, CTraderProtocolError) and is_not_found(cause.error_code):
                self._raise_nothing_to_close(
                    intent, f"the position closed before the close landed "
                            f"({cause.error_code})", cause=exc,
                )
            # The same race one step earlier: the native fail-safe fill is
            # still executing, so the venue answers POSITION_LOCKED instead
            # of not-found (measured live: ctrader cycle 116). The fill
            # settles the book on the event stream; the leg re-arms and
            # re-evaluates against the fresh snapshot.
            if (isinstance(cause, CTraderProtocolError)
                    and is_position_locked(cause.error_code)
                    and intent.synthetic_kind in _SKIPPABLE_CLOSE_KINDS):
                raise OrderSkippedByPlugin(
                    f"cTrader execute_close: the position is busy with another "
                    f"venue operation for symbol {intent.symbol!r} "
                    f"({cause.error_code}); re-evaluating next tick",
                    intent_key=intent.intent_key,
                    reason='position_locked',
                    context={'symbol': intent.symbol, 'side': intent.side,
                             'synthetic_kind': intent.synthetic_kind},
                ) from exc
            raise
        if self.store_ctx is not None:
            self.store_ctx.log_event(
                'close_dispatched', client_order_id=coid,
                exchange_order_id=str(position_id), intent_key=intent.intent_key,
            )
        order = event.order
        qty_units = volume_to_units(volume)
        filled = volume_to_units(order.executedVolume)
        return ExchangeOrder(
            id=str(order.orderId) if order.orderId else str(position_id),
            symbol=intent.symbol, side=intent.side, order_type=OrderType.MARKET,
            qty=qty_units, filled_qty=filled,
            remaining_qty=max(0.0, qty_units - filled),
            price=None, stop_price=None,
            average_fill_price=order.executionPrice or None,
            status=(OrderStatus.FILLED
                    if event.executionType == OpenApiModelMessages.ProtoOAExecutionType.ORDER_FILLED
                    else OrderStatus.OPEN),
            timestamp=epoch_time(), fee=0.0, fee_currency='',
            reduce_only=True, client_order_id=coid,
        )

    @override
    async def execute_cancel(self, envelope: DispatchEnvelope) -> bool:
        """Cancel the pending working order / native exit bracket for the intent.

        Two namespaces map to one ``CancelIntent`` here. An entry cancel targets
        a working order, looked up by Pine id. An exit cancel (``from_entry``
        set) targets the position's native SL/TP/trailing bracket, which
        :meth:`execute_exit` attached as a *position attribute* — there is no
        working order keyed by the exit id, so clearing it is a fresh
        ``ProtoOAAmendPositionSLTPReq`` with no protective fields set (cTrader
        treats the amend as a full overwrite, so an empty one removes the
        bracket). A trailing bracket needs the venue's two-step disable-then-clear
        sequence. Without this an exit the script cancels / stops emitting would
        leave the old broker-side bracket live to close the position later
        against Pine's state.

        Idempotent: a missing live row or no open position is a benign no-op
        returning ``True``. ``True`` lets the core tear the entry's tracking
        down, so an entry cancel answered as cancelled, or with ``*_NOT_FOUND``
        (already filled / cancelled; the order's final status then supplies
        its executed volume), returns it only once
        :meth:`~_CTraderBase._execution_evidence` has the venue's word on the
        order's final executed volume and shows all of it booked (or proves
        none): an execution the journal has not booked yet, or a final volume
        the venue did not name, returns ``False`` (still pending), and the
        core asks again once the event that carries it was booked or the
        reconcile pass ended the row. Any other answer (filled, partly
        filled) is no landed cancel and returns ``False`` too.
        """
        intent = envelope.intent
        assert isinstance(intent, CancelIntent)
        # An exit cancel (``from_entry`` set) always targets the position's
        # native bracket, never a working order — the exit id can collide with
        # a still-live entry id (the common ``strategy.exit("Long",
        # from_entry="Long")`` reuse), so the working-order lookup must not run
        # first or it would cancel the entry order and leave the bracket live.
        if intent.from_entry is not None:
            return await self._clear_exit_bracket(intent, envelope)
        order_id = self._find_working_order_id(intent.pine_id)
        if order_id is None:
            return True
        row = (self.store_ctx.find_by_ref('order_id', str(order_id))
               if self.store_ctx is not None else None)
        try:
            event = await self._dispatch_order(
                OpenApiMessages.ProtoOACancelOrderReq(
                    ctidTraderAccountId=self._live_account_id, orderId=order_id,
                ),
                coid=envelope.client_order_id(KIND_CANCEL), context="cancel",
            )
        except ExchangeOrderRejectedError as exc:
            if isinstance(exc.__cause__, CTraderProtocolError) and is_not_found(
                    exc.__cause__.error_code):
                # The order is gone, but the answer names nothing it
                # executed: the order's final status supplies the venue's
                # word, and the journal must have booked all of it.
                if row is None or self.store_ctx is None:
                    return True
                ended = await self._ended_close_order(order_id)
                fresh = self.store_ctx.get_order(row.client_order_id)
                return not self._execution_evidence(
                    fresh if fresh is not None else row,
                    reported=(volume_to_units(ended[1])
                              if ended is not None and ended[1] is not None else None),
                    cursor=row.filled_qty,
                ).awaits_execution
            raise
        # ``ORDER_CANCEL_REJECTED`` (a cancel/modify race where the working
        # order was not cancelled) is reported as a non-error execution event,
        # so ``_dispatch_order`` returns it instead of raising. Reporting it as
        # a confirmed cancel would let the sync engine drop its mapping while
        # the order is still live and may later fill; ``False`` keeps it pending
        # so reconcile retries.
        if (event.executionType
                == OpenApiModelMessages.ProtoOAExecutionType.ORDER_CANCEL_REJECTED):
            return False
        if event.executionType == OpenApiModelMessages.ProtoOAExecutionType.ORDER_CANCELLED:
            evidence = await self._cancelled_answer_evidence(order_id, event, row)
            self._retire_cancelled_working_order(
                order_id, executed=reported_executed(event.order))
            self._surface_correlated_cancel(event)
            # ``True`` lets the core tear the entry's tracking down; an
            # execution the journal has not booked yet, or one nothing rules
            # out, keeps it (``False``) until the event that carries it is
            # booked (:attr:`~pynecore_ctrader.helpers.ExecutionEvidence.awaits_execution`).
            return not evidence.awaits_execution
        # Any other answer (the order filled, partly filled, or changed) is no
        # landed cancel: a fill it carries was only queued for the event
        # stream (:meth:`_surface_correlated_fill`), and the entry's tracking
        # must still route it. The core asks again once the order ended.
        return False

    async def _clear_exit_bracket(
            self, intent: CancelIntent, envelope: DispatchEnvelope,
    ) -> bool:
        """Remove the position's native SL/TP/trailing bracket (exit cancel).

        Uses the venue-valid clear sequence: disable an active trailing flag
        while repeating its authenticated current Stop Loss, then clear SL/TP
        with an empty amend. A flat symbol (no open position) or a
        ``*_NOT_FOUND`` race is a benign no-op. On a HEDGED account the Order
        Sync Engine clears the per-leg brackets through the core one-way emulator
        (ownership-scoped, so it strips only the legs the cancelled exit owns);
        this path is the netting / single-position clear.
        """
        position_id = await self._find_open_position_id(intent.symbol)
        if position_id is None:
            return True
        await self._clear_position_bracket(
            position_id,
            coid=envelope.client_order_id(KIND_CANCEL),
            context="clear bracket",
        )
        return True

    @override
    async def execute_cancel_with_outcome(
            self, envelope: DispatchEnvelope,
    ) -> CancelDispositionOutcome:
        """Cancel a working order and classify the precise disposition.

        cTrader's execution events disambiguate the four terminal cancel
        dispositions that the bool-only :meth:`execute_cancel` cannot, so this
        override drives the sync engine's cancel-tentative state machine
        precisely.

        The cancel aims at the entry's latest order (:meth:`_cancel_target_row`).
        Only one the journal still holds working — a live row with its venue
        order id and volume left unfilled — is sent a cancel. Its answer
        decides: cancelled with nothing executed, executed (filled, or its rest
        cancelled after the answer or the journal shows part of it executed),
        or, on a venue that no longer knows the
        order, the journal verdict of an ended order. Any
        other target, a probe after a restart included, is answered from the
        journal and the venue's positions alone
        (:meth:`_ended_order_cancel_outcome`), never by a guess.
        """
        intent = envelope.intent
        assert isinstance(intent, CancelIntent)
        target = self._cancel_target_row(intent.pine_id)
        if target is None:
            return CancelDispositionOutcome.UNKNOWN
        order_id_raw = (target.extras or {}).get('order_id')
        if (target.closed_ts_ms is not None or order_id_raw is None
                or target.filled_qty >= target.qty - _VOLUME_TOL):
            return await self._ended_order_cancel_outcome(target)
        order_id = parse_protocol_id(order_id_raw, field='order_id')
        try:
            event = await self._dispatch_order(
                OpenApiMessages.ProtoOACancelOrderReq(
                    ctidTraderAccountId=self._live_account_id, orderId=order_id,
                ),
                coid=envelope.client_order_id(KIND_CANCEL), context="cancel",
            )
        except ExchangeOrderRejectedError as exc:
            cause = exc.__cause__
            if isinstance(cause, CTraderProtocolError) and is_not_found(cause.error_code):
                # The order is gone: only what the journal and the venue's
                # positions prove decides; anything else keeps the tentative
                # armed until the event channel or a reconcile pass shows it.
                return await self._ended_order_cancel_outcome(target)
            raise
        exec_type = event.executionType
        if exec_type == OpenApiModelMessages.ProtoOAExecutionType.ORDER_CANCELLED:
            # A confirmed cancel is one that executed nothing: the core then
            # drops the entry's protection. Execution the answer or the journal
            # proves keeps the parent (its executed part is an open position
            # to protect). An answer without the executed volume is completed
            # from the order's final status; one that proves neither leaves
            # the probe to ask again (the venue no longer knowing the order
            # hands it to the journal and position verdict).
            evidence = await self._cancelled_answer_evidence(order_id, event, target)
            if not evidence.known and evidence.executed <= _VOLUME_TOL:
                return CancelDispositionOutcome.UNKNOWN
            self._retire_cancelled_working_order(
                order_id, executed=reported_executed(event.order))
            self._surface_correlated_cancel(event)
            if evidence.proven_unexecuted:
                return CancelDispositionOutcome.CANCEL_CONFIRMED
            return CancelDispositionOutcome.ALREADY_FILLED
        if exec_type == OpenApiModelMessages.ProtoOAExecutionType.ORDER_FILLED:
            return CancelDispositionOutcome.ALREADY_FILLED
        # ``ORDER_CANCEL_REJECTED`` says only that the cancel request was
        # refused — a cancel/modify race. It does NOT carry the no-fill
        # guarantee that ``TOO_LATE_TO_CANCEL`` encodes, so the working order
        # may still be live or may have filled. Reporting it as
        # ``TOO_LATE_TO_CANCEL`` (treated like a confirmed no-fill cancel) would
        # let a resolver that sends a replacement order once the cancel landed
        # act on a LIMIT that is still live and can double-open. Map it to ``UNKNOWN``
        # so the cancel-tentative stays armed and a later fill / cancel signal
        # resolves the disposition.
        return CancelDispositionOutcome.UNKNOWN

    async def _cancelled_answer_evidence(
            self, order_id: int, event: OpenApiMessages.ProtoOAExecutionEvent,
            row: 'OrderRow | None',
    ) -> ExecutionEvidence:
        """The execution an ``ORDER_CANCELLED`` answer to a cancel proves.

        An answer without the order's executed volume is completed from the
        order's final status (the cancel event the stream delivers then
        carries it too). The journal is read as it stands after the awaits: a
        fill the stream booked while the cancel was in flight counts as
        execution, and so does the executed volume the venue reported
        earlier (:meth:`~_CTraderBase._execution_evidence`).

        :param order_id: The cancelled order.
        :param event: The cancel's answer.
        :param row: The order's journal row as read before the cancel was
            sent; ``None`` when no row tracks it.
        """
        if not event.order.HasField('executedVolume'):
            ended = await self._ended_close_order(order_id)
            if ended is not None and ended[1] is not None:
                event.order.executedVolume = ended[1]
        fresh = (self.store_ctx.get_order(row.client_order_id)
                 if self.store_ctx is not None and row is not None else None)
        return self._execution_evidence(
            fresh if fresh is not None else row, reported=reported_executed(event.order),
            cursor=row.filled_qty if row is not None else 0.0)

    def _cancel_target_row(self, pine_id: str) -> 'OrderRow | None':
        """The journal row of the order a cancel of entry ``pine_id`` aims at.

        The entry's latest order the journal holds working (a live row with its
        venue order id and volume left unfilled), which the cancel must reach;
        without one, the entry's most recently created order row across every
        process of the run: a live row of this process (a restart re-homes the
        live rows) or a row closed by any process. Rows that hold no entry
        order of the entry's are left out: the engine's ledger rows, close
        rows, exit-side rows (``from_entry`` set) and startup-adopted
        positions.

        :param pine_id: The cancelled entry's Pine id.
        :return: The row, or ``None`` when the journal holds no order of the
            entry.
        """
        store = self.store_ctx
        if store is None:
            return None
        target: 'OrderRow | None' = None
        working: 'OrderRow | None' = None
        for row in [*store.iter_orders_closed_since_for_run_id(0), *store.iter_live_orders()]:
            if (row.pine_entry_id != pine_id or row.from_entry is not None
                    or row.state in LEDGER_ROW_STATES or row.state == _CLOSE_ROW_STATE
                    or (row.extras or {}).get(ADOPTED_STARTUP_EXTRA_KEY)):
                continue
            if target is None or row.created_ts_ms >= target.created_ts_ms:
                target = row
            if (row.closed_ts_ms is None and (row.extras or {}).get('order_id') is not None
                    and row.filled_qty < row.qty - _VOLUME_TOL
                    and (working is None or row.created_ts_ms >= working.created_ts_ms)):
                working = row
        return working if working is not None else target

    async def _ended_order_cancel_outcome(self, row: 'OrderRow') -> CancelDispositionOutcome:
        """The cancel outcome the evidence proves for an entry order no cancel is sent to.

        The one verdict for an order that is not working any more as far as
        the journal knows, or that the venue no longer knows, whether the
        process probing it placed the order or a restart re-armed the cancel:

        * filled, and its row closed — the order filled and the position it
          opened has closed since: the journal closes a filled entry row only
          once its exposure is gone (:attr:`CancelDispositionOutcome.FILLED_AND_CLOSED`).
          So does a row a reconcile pass or the startup recovery retired as
          filled then closed while the stream was down
          (:meth:`_filled_then_closed_on_record`), whose fill cursor the
          retirement leaves as it was;
        * filled, row live — :meth:`_filled_entry_outcome`;
        * closed with nothing filled, the venue's end of it journalled (a
          cancel, or a reject) and no executed volume the venue reported
          earlier (:meth:`~_CTraderBase._execution_evidence`) — the order
          ended without a fill (:attr:`CancelDispositionOutcome.CANCEL_CONFIRMED`);
        * anything else — a live row with nothing filled (still working, or
          ended in a way no record shows yet, or a send whose outcome is
          unknown), or a row closed without a recorded end — proves nothing
          (:attr:`CancelDispositionOutcome.UNKNOWN`).

        :param row: The order's row (:meth:`_cancel_target_row`).
        """
        filled = row.filled_qty > _VOLUME_TOL
        if row.closed_ts_ms is not None:
            if filled or self._filled_then_closed_on_record(row):
                return CancelDispositionOutcome.FILLED_AND_CLOSED
            # The journalled end is the venue's word that nothing executed.
            if self._execution_evidence(
                    row, reported=0.0 if self._ended_unfilled_on_record(row) else None,
            ).proven_unexecuted:
                return CancelDispositionOutcome.CANCEL_CONFIRMED
            return CancelDispositionOutcome.UNKNOWN
        if not filled:
            return CancelDispositionOutcome.UNKNOWN
        return await self._filled_entry_outcome(row)

    def _filled_then_closed_on_record(self, row: 'OrderRow') -> bool:
        """Whether the journal records a row retired as filled then closed.

        The ``reconcile_filled_then_closed_retired`` event under the row's
        client order id, written with the retirement once the deal history
        showed the order's fill and the close of the position it opened
        (:meth:`~pynecore_ctrader.reconcile._ReconcileMixin._retire_filled_then_closed`).
        """
        store = self.store_ctx
        assert store is not None
        coid = row.client_order_id
        return any(
            event_coid == coid
            for _intent, event_coid, _ref, _payload in store.iter_events_by_kind_for_run_id(
                _FILLED_THEN_CLOSED_EVENT))

    def _ended_unfilled_on_record(self, row: 'OrderRow') -> bool:
        """Whether the journal records the venue ending a row's order without a fill.

        A ``cancelled`` event (the venue's cancel of the order, answered or
        pushed), a ``rejected`` event of a row the venue refused, or the
        recovery's ``recovered_in_flight_rejected`` (the venue reported the
        order rejected, cancelled or expired) under the row's client order id.
        A row closed any other way, an abandoned dispatch whose absence was
        only inferred among them, proves no end.
        """
        store = self.store_ctx
        assert store is not None
        coid = row.client_order_id
        kinds = ['cancelled']
        if row.state == STATE_REJECTED:
            kinds += ['rejected', 'recovered_in_flight_rejected']
        return any(
            event_coid == coid
            for kind in kinds
            for _intent, event_coid, _ref, _payload in store.iter_events_by_kind_for_run_id(kind))

    async def _filled_entry_outcome(self, row: 'OrderRow') -> CancelDispositionOutcome:
        """The cancel outcome of an entry order that filled while its row is live.

        The position the fill opened must show on the venue for the order to
        count as filled with its position open
        (:attr:`CancelDispositionOutcome.ALREADY_FILLED`); a position the
        snapshot no longer lists closed in a way the journal has not judged
        yet, which only the reconcile pass decides
        (:attr:`CancelDispositionOutcome.UNKNOWN`), and so does a row that
        links no position.

        :param row: The entry order's live row.
        :raises OrderDispositionUnknownError: When the venue snapshot could not
            be read: the probe got no answer.
        """
        raw = (row.extras or {}).get('position_id')
        if raw is None:
            return CancelDispositionOutcome.UNKNOWN
        position_id = parse_protocol_id(raw, field='position_id')
        try:
            snapshot = await self._reconcile()
        except (BrokerError, CTraderWireError, TimeoutError) as exc:
            raise OrderDispositionUnknownError(
                f"cTrader cancel probe of {row.client_order_id}: the positions "
                f"snapshot could not be read ({exc})",
                client_order_id=row.client_order_id, cause=exc,
            ) from exc
        open_position = any(
            position.positionId == position_id and position.positionStatus
            == OpenApiModelMessages.ProtoOAPositionStatus.POSITION_STATUS_OPEN
            for position in snapshot.position)
        return (CancelDispositionOutcome.ALREADY_FILLED if open_position
                else CancelDispositionOutcome.UNKNOWN)

    # --- modify (atomic amend) --------------------------------------------

    @override
    async def modify_entry(
            self, old: DispatchEnvelope, new: DispatchEnvelope,
    ) -> list[ExchangeOrder]:
        """Atomically amend a pending working order (price and/or size).

        ``ProtoOAAmendOrderReq`` amends ``volume`` as well as the price, so the
        default cancel+recreate is replaced by an in-place amend. Falls back to
        the base cancel+recreate when the working order id cannot be resolved
        (already filled / no persistence).
        """
        intent = new.intent
        assert isinstance(intent, EntryIntent)
        order_id = self._find_working_order_id(intent.pine_id)
        if order_id is None:
            return await super().modify_entry(old, new)
        rules = await self._get_symbol_rules(intent.symbol)
        volume = quantize_volume(intent.qty, rules.step_volume)
        coid = new.client_order_id(KIND_MODIFY_ENTRY)
        req = OpenApiMessages.ProtoOAAmendOrderReq(
            ctidTraderAccountId=self._live_account_id,
            orderId=order_id, volume=volume,
        )
        if intent.order_type is OrderType.LIMIT and intent.limit is not None:
            req.limitPrice = round_price(intent.limit, rules.digits)
        elif intent.order_type is OrderType.STOP and intent.stop is not None:
            req.stopPrice = round_price(intent.stop, rules.digits)
        terms_before = self._own_order_terms(order_id)
        sent = self._remember_amended_terms(order_id, req)
        self._begin_own_amend(order_id)
        try:
            answer = await self._dispatch_order(req, coid=coid, context="amend entry",
                                                predecessor_cancel_ids=())
        except BaseException as exc:
            if sent is not None and _write_refused(exc):
                self._withdraw_own_order_terms(order_id, sent, terms_before)
            self._end_own_amend(order_id, None)
            raise
        self._end_own_amend(order_id, answer, sent=sent)
        qty_units = volume_to_units(volume)
        return [ExchangeOrder(
            id=str(order_id), symbol=intent.symbol, side=intent.side,
            order_type=intent.order_type, qty=qty_units, filled_qty=0.0,
            remaining_qty=qty_units,
            price=(round_price(intent.limit, rules.digits)
                   if intent.order_type is OrderType.LIMIT and intent.limit is not None
                   else None),
            stop_price=(round_price(intent.stop, rules.digits)
                        if intent.order_type is OrderType.STOP and intent.stop is not None
                        else None),
            average_fill_price=None, status=OrderStatus.OPEN, timestamp=epoch_time(),
            fee=0.0, fee_currency='', reduce_only=False, client_order_id=coid,
        )]

    def _remember_amended_terms(
            self, order_id: int, req: OpenApiMessages.ProtoOAAmendOrderReq,
    ) -> list | None:
        """Record the terms an own amend leaves on a working entry order.

        A price the amend omits stays what the bot sent last.

        :return: The recorded ``[limit, stop, volume]``; ``None`` when the
            order has no journal row.
        """
        if self.store_ctx is None:
            return None
        row = self.store_ctx.find_by_ref('order_id', str(order_id))
        if row is None:
            return None
        terms = (row.extras or {}).get(_OWN_ORDER_TERMS_EXTRA)
        last = terms[-1] if isinstance(terms, list) and terms else [None, None, None]
        sent = [req.limitPrice if req.HasField('limitPrice') else last[0],
                req.stopPrice if req.HasField('stopPrice') else last[1],
                req.volume]
        self._remember_own_order_terms(
            row.client_order_id, limit=sent[0], stop=sent[1], volume=sent[2])
        return sent

    @override
    async def modify_exit(
            self, old: DispatchEnvelope, new: DispatchEnvelope,
    ) -> list[ExchangeOrder]:
        """Atomically amend the position's TP / SL in place (no protection gap).

        cTrader's protective levels are position attributes, so a fresh
        ``ProtoOAAmendPositionSLTPReq`` overwrites them with no cancel+recreate
        window — the clean win over a separate-order venue. Falls back to the
        base cancel+new path when the position cannot be found.
        """
        intent = new.intent
        assert isinstance(intent, ExitIntent)
        rules = await self._get_symbol_rules(intent.symbol)
        position = await self._find_open_position(intent.symbol)
        if position is None:
            return await super().modify_exit(old, new)
        position_id = position.positionId
        req = OpenApiMessages.ProtoOAAmendPositionSLTPReq(
            ctidTraderAccountId=self._live_account_id, positionId=position_id,
        )
        self._apply_bracket_levels(
            req, stop_price=self._bracket_stop(
                position, intent.side, intent.sl_price, intent.trail_offset, rules),
            tp_price=intent.tp_price, trail_offset=intent.trail_offset,
            rules=rules,
        )
        await self._write_protection(
            req, position_id=position_id,
            row_coid=self._protection_row(position_id),
            coid=new.client_order_id(KIND_MODIFY_EXIT), context="amend bracket",
            predecessor_cancel_ids=(),
        )
        return self._build_bracket_legs(intent, new, position_id, rules)

    # --- native fail-safe actuator + observed feed (§2.6.7) ----------------

    async def publish_native_failsafe_sl(
            self, snapshot: "NativeBracketSnapshot",
    ) -> None:
        """Push the engine's worst-case SL onto the netted position (fail-safe).

        The §2.6.7 actuator the runner wires through
        ``set_native_bracket_dispatcher``: the partial-qty bracket
        (``partial_qty_bracket_exit = SOFTWARE``) is engine-driven, so the
        broker-side protective stop behind it is placed here, distinct from
        :meth:`execute_exit`'s whole-row bracket. cTrader's protective levels
        are position attributes, so this is one ``ProtoOAAmendPositionSLTPReq``
        overwriting the whole set — the same amend path :meth:`execute_exit`
        uses. Raises (rather than returning) on an unresolved position or a
        rejected amend, so the engine records a PUT failure and degrades the
        fail-safe instead of believing the stop landed.

        On a HEDGED account the parent one-way position can span several broker
        legs (pyramided entries each open their own leg), so the worst-case SL
        is replicated onto EVERY leg on the position side — the same per-leg
        fan-out :meth:`_emulated_exit` uses. Amending only the parent entry's
        own leg would leave the other legs without the downtime stop and report
        the fail-safe healthy while part of the exposure is unprotected.

        The fail-safe ``DEGRADING -> HEALTHY`` confirmation is NOT done here:
        the independent reconcile pass observes the broker's actually-carried
        levels (:meth:`_feed_native_failsafe_observed`) and feeds the engine's
        observed sink. Keeping the actuator out of the confirm path means the
        PUT and its confirmation never race on the same thread, and an external
        edit of the broker stop is detected (``-> UNKNOWN``) rather than masked
        by the actuator echoing back its own desired levels.

        :param snapshot: Desired bracket triple + parent COID + generation.
        """
        if self.store_ctx is None:
            raise CTraderBrokerError(
                "native fail-safe SL refused: no store_ctx to resolve the "
                f"positionId for parent {snapshot.parent_entry_dispatch_ref!r}"
            )
        rules = await self._get_symbol_rules(snapshot.symbol)
        if self.hedging_enabled:
            position_ids = await self._failsafe_leg_ids(snapshot)
        else:
            single = self._position_id_for_ref(snapshot.parent_entry_dispatch_ref)
            if not single:
                raise CTraderBrokerError(
                    "native fail-safe SL refused: unresolved positionId for parent "
                    f"{snapshot.parent_entry_dispatch_ref!r} — refusing to amend a "
                    "guessed position."
                )
            position_ids = [single]
        for position_id in position_ids:
            req = OpenApiMessages.ProtoOAAmendPositionSLTPReq(
                ctidTraderAccountId=self._live_account_id, positionId=position_id,
            )
            if snapshot.stop_level is not None:
                req.stopLoss = round_price(snapshot.stop_level, rules.digits)
            if snapshot.profit_level is not None:
                req.takeProfit = round_price(snapshot.profit_level, rules.digits)
            if snapshot.trailing_stop is not None:
                req.trailingStopLoss = True
            # The core fail-safe manager judges this position's levels and
            # quarantines on an external edit itself; the plugin guard judges
            # no view of it while the write is in flight and lets it go once
            # the write landed or its outcome is unknown, a concurrent exit
            # amend's levels included. A stale view of an own fill must not
            # make the position bare meanwhile. A protection firing before
            # the manager saw an edit is judged against the levels sent here.
            # A refused write left the venue as it was: the guard holding the
            # position (its bare guard restored) keeps judging it.
            await self._write_unguarded_protection(
                req, position_id=position_id,
                coid=snapshot.parent_entry_dispatch_ref,
                context="native fail-safe SL",
            )
        self.store_ctx.log_event(
            'native_failsafe_sl_put',
            client_order_id=snapshot.parent_entry_dispatch_ref,
            exchange_order_id=','.join(str(pid) for pid in position_ids),
            payload={'stop_level': snapshot.stop_level,
                     'profit_level': snapshot.profit_level,
                     'trailing_stop': snapshot.trailing_stop,
                     'generation': snapshot.generation},
        )

    async def _failsafe_leg_ids(
            self, snapshot: "NativeBracketSnapshot",
    ) -> list[int]:
        """Resolve every HEDGED leg the fail-safe SL must protect.

        Fans across all open legs on the parent's position side (the same set
        :meth:`_emulated_exit` amends), so a pyramided multi-leg position gets
        the worst-case stop on every leg. ``parent_side`` (``'long'`` /
        ``'short'``) selects the leg side; an empty / flat result raises so the
        engine degrades the fail-safe rather than believing it landed.
        """
        legs = await self.fetch_raw_positions(snapshot.symbol)
        pos = aggregate_positions(snapshot.symbol, legs)
        if pos is None or pos.side == 'flat':
            raise CTraderBrokerError(
                "native fail-safe SL refused: no open legs for parent "
                f"{snapshot.parent_entry_dispatch_ref!r} on "
                f"{snapshot.symbol!r} — refusing to amend a guessed position."
            )
        open_side = 'buy' if snapshot.parent_side == 'long' else 'sell'
        leg_ids = [int(leg.leg_id) for leg in legs if leg.side == open_side]
        if not leg_ids:
            raise CTraderBrokerError(
                "native fail-safe SL refused: no "
                f"{snapshot.parent_side} legs for parent "
                f"{snapshot.parent_entry_dispatch_ref!r} on {snapshot.symbol!r}."
            )
        return leg_ids

    def _position_id_for_ref(self, parent_ref: str) -> int | None:
        """Resolve a parent entry's netted ``positionId`` from the BrokerStore.

        Prefers the per-entry ``extras['position_id']`` mirror, falling back to
        a numeric ``exchange_order_id`` (set to the positionId at fill time).
        """
        if self.store_ctx is None:
            return None
        row = self.store_ctx.get_order(parent_ref)
        if row is None:
            return None
        pid = (row.extras or {}).get('position_id')
        if pid is not None:
            return parse_protocol_id(pid, field='position_id')
        xid = row.exchange_order_id
        if xid and xid.isdigit():
            return int(xid)
        return None
