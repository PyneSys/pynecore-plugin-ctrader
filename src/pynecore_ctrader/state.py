"""Broker state-query mix-in for the cTrader Open API plugin.

Implements the read side of :class:`~pynecore.core.plugin.broker.BrokerPlugin`
on top of :class:`~pynecore_ctrader._base._CTraderBase`:

- :meth:`get_open_orders` and :meth:`get_position` from one
  ``ProtoOAReconcileReq`` snapshot (``fetch_position = NATIVE``),
- :meth:`get_balance` from the cached ``ProtoOATrader`` record,
- :meth:`_StateMixin.fetch_venue_time` from the OAuth host's HTTP ``Date`` header, and
- :meth:`get_capabilities` — the static capability declaration.

NETTING accounts hold at most one open position per symbol, so
:meth:`get_position` returns the single matching row (or ``None``).
"""
import asyncio
import logging
import threading
from abc import ABC
from email.utils import parsedate_to_datetime
from http.cookiejar import CookieJar, DefaultCookiePolicy
from time import monotonic, time as epoch_time
from typing import TYPE_CHECKING, cast

import httpx

from pynecore.core.broker.clock_guard import CLOCK_SAMPLE_TIMEOUT_S
from pynecore.core.broker.emulator import aggregate_positions
from pynecore.core.broker.exceptions import BrokerError, ExchangeConnectionError
from pynecore.core.broker.models import (
    CapabilityLevel,
    ExchangeCapabilities,
    ExchangeOrder,
    ExchangePosition,
    OrderStatus,
    OrderType,
    PositionLeg,
    VenueTime,
)
from pynecore.core.broker.store_helpers import ENTRY_KIND_POSITION, ENTRY_KIND_WORKING
from pynecore.types.strategy import (
    ADOPTED_STARTUP_ENTRY_ID,
    ADOPTED_STARTUP_EXTRA_KEY,
    JOURNAL_EXPOSURE_RETIRED_EXTRA_KEY,
)

from ._base import _CTraderBase
from .exceptions import CTraderBrokerError
from .helpers import OAUTH_ORIGIN, money_value, parse_protocol_id, round_price, volume_to_units
from .messages import OpenApiMessages_pb2 as OpenApiMessages
from .messages import OpenApiModelMessages_pb2 as OpenApiModelMessages
from .protection import _accepted_by_resume
from .reconcile import _EXECUTED_DEAL_STATUSES
from .wire import CTraderWireError

if TYPE_CHECKING:
    from pynecore.core.broker.storage import OrderRow

logger = logging.getLogger(__name__)

#: Audit event: a position grew between the startup recovery's snapshot and
#: the one the engine adopted; its ``recovered_own_leg`` row was raised to it.
_OWN_LEG_GROWN_EVENT = 'ctrader_own_leg_grown'
#: Audit event: such a growth could not be attributed to the row, which kept
#: its size.
_OWN_LEG_GROWTH_UNATTRIBUTED_EVENT = 'ctrader_own_leg_growth_unattributed'
#: ``extras['kind']`` of the entry rows that can hold exposure in a position.
_ENTRY_KINDS = frozenset({ENTRY_KIND_POSITION, ENTRY_KIND_WORKING})
#: Seconds before a read of the venue position asks the venue again which
#: position a held entry's order executed into, while that is not known yet.
_HELD_ORDER_LINK_RECHECK_S = 5.0
#: The pooled client of the venue clock read (:meth:`~_StateMixin.fetch_venue_time`),
#: built by its first read (:func:`_venue_time_client`). Its kept-alive connection
#: outlasts the back-to-back reads of one measurement, so only the core's
#: uncounted warm-up read pays the TCP and TLS handshake. The client is safe to
#: share between threads and keeps no cookies, so every read goes out as bare as
#: the first.
_VENUE_TIME_CLIENT: httpx.Client | None = None
_VENUE_TIME_CLIENT_LOCK = threading.Lock()


def _venue_time_client() -> httpx.Client:
    """Return :data:`_VENUE_TIME_CLIENT`, building it on the first call.

    Building it reads the HTTP environment (proxy, CA bundle), so it is done by
    the first clock read, not at import: an environment the client cannot use
    fails that read, not the plugin's import.

    :raises CTraderBrokerError: When the client cannot be built.
    """
    global _VENUE_TIME_CLIENT
    with _VENUE_TIME_CLIENT_LOCK:
        if _VENUE_TIME_CLIENT is None:
            try:
                _VENUE_TIME_CLIENT = httpx.Client(
                    cookies=CookieJar(policy=DefaultCookiePolicy(allowed_domains=[])))
            except (ImportError, OSError, ValueError) as exc:
                raise CTraderBrokerError(
                    f"cTrader venue time client could not be built: {exc!r}") from exc
        return _VENUE_TIME_CLIENT


def _order_details_positions(res: OpenApiMessages.ProtoOAOrderDetailsRes) -> frozenset[int]:
    """The positions an entry order executed into, from its ``ProtoOAOrderDetailsRes``.

    The answer carries the order and "all deals created by filling" it; every
    ``ProtoOADeal`` names the position it executed into (``positionId``,
    "source position of the deal"). A deal that executed volume links its
    position, and so does the order's own ``positionId`` ("the position linked
    to the order") once the order reports executed volume. A closing order
    opens nothing and links none.
    """
    order = res.order
    if order.closingOrder:
        return frozenset()
    positions = {deal.positionId for deal in res.deal
                 if deal.positionId and deal.filledVolume > 0
                 and deal.dealStatus in _EXECUTED_DEAL_STATUSES}
    if order.positionId and order.executedVolume > 0:
        positions.add(order.positionId)
    return frozenset(positions)

#: ``ProtoOAOrderType`` -> PyneCore order type. Only the order kinds the broker
#: layer places are mapped; anything else (STOP_LOSS_TAKE_PROFIT protection
#: orders, MARKET_RANGE, STOP_LIMIT) is reported as the closest plain type.
_ORDER_TYPE_MAP = {
    OpenApiModelMessages.ProtoOAOrderType.MARKET: OrderType.MARKET,
    OpenApiModelMessages.ProtoOAOrderType.LIMIT: OrderType.LIMIT,
    OpenApiModelMessages.ProtoOAOrderType.STOP: OrderType.STOP,
}

#: ``ProtoOAOrderStatus`` -> PyneCore order status.
_ORDER_STATUS_MAP = {
    OpenApiModelMessages.ProtoOAOrderStatus.ORDER_STATUS_ACCEPTED: OrderStatus.OPEN,
    OpenApiModelMessages.ProtoOAOrderStatus.ORDER_STATUS_FILLED: OrderStatus.FILLED,
    OpenApiModelMessages.ProtoOAOrderStatus.ORDER_STATUS_REJECTED: OrderStatus.REJECTED,
    OpenApiModelMessages.ProtoOAOrderStatus.ORDER_STATUS_EXPIRED: OrderStatus.EXPIRED,
    OpenApiModelMessages.ProtoOAOrderStatus.ORDER_STATUS_CANCELLED: OrderStatus.CANCELLED,
}


class _StateMixin(_CTraderBase, ABC):
    """Broker state queries + capability declaration."""

    def get_capabilities(self) -> ExchangeCapabilities:
        """Declare what the cTrader broker layer delivers end-to-end (§9.2).

        cTrader is stronger than a REST-poll venue on two axes: ``watch_orders``
        is a real PUSH ``ProtoOAExecutionEvent`` channel (NATIVE), and the
        order amend modifies ``volume`` too. The two starred levels
        (``amend_order``, ``idempotency``) are declared conservatively until
        the live verification in the M2 open-questions list confirms full
        native behaviour — under-declaring never lies to the validator.
        """
        return ExchangeCapabilities(
            stop_order=CapabilityLevel.NATIVE,
            trailing_stop=CapabilityLevel.NATIVE,
            tp_sl_bracket=CapabilityLevel.NATIVE,
            partial_qty_bracket_exit=CapabilityLevel.SOFTWARE,
            partial_qty_bracket_exit_pyramiding=CapabilityLevel.SOFTWARE,
            oca_cancel=CapabilityLevel.SOFTWARE,
            amend_order=CapabilityLevel.PARTIAL_NATIVE,
            cancel_all=CapabilityLevel.SOFTWARE,
            reduce_only=CapabilityLevel.SOFTWARE,
            watch_orders=CapabilityLevel.NATIVE,
            fetch_position=CapabilityLevel.NATIVE,
            # A position's SL/TP is an attribute of the whole position. A leg
            # that needs less protected (an opposing leg partly offsets it) is
            # guarded by the core in software.
            sized_leg_bracket=CapabilityLevel.SOFTWARE,
            idempotency=CapabilityLevel.PARTIAL_NATIVE,
            # CFD venue: a SELL on a flat or smaller-long book opens/flips
            # to a short position natively.
            short_selling=CapabilityLevel.NATIVE,
            # ``STOP_LIMIT`` takes no limit price, only a slippage range on
            # the marketable side of the stop (``slippageInPoints``), and a
            # triggered order that cannot fill within it is cancelled, never
            # left resting (measured on the demo, 2026-11-23, ETHUSD). A Pine
            # stop-limit whose limit lies on the other side of the stop, or
            # that must rest at its limit, has no counterpart: the engine
            # watches the stop and sends the LIMIT itself.
            stop_limit_order=CapabilityLevel.SOFTWARE,
        )

    async def _reconcile(
            self, *, return_protection_orders: bool = False,
    ) -> OpenApiMessages.ProtoOAReconcileRes:
        """Fetch the account's open orders + positions snapshot.

        :param return_protection_orders: When ``True`` the snapshot's
            ``order[]`` also carries the position-attached SL/TP protection
            orders (the startup recovery pass asks for the fullest snapshot).
            Note their levels ride in ``stopPrice`` / ``limitPrice``, not in
            ``stopLoss`` / ``takeProfit`` (live-measured, probe114). Most
            callers leave it ``False`` — they map only standalone working
            orders and read protective levels off the position itself.
        :return: The ``ProtoOAReconcileRes`` for the live account.
        :raises ExchangeConnectionError: If the live connection is not open.
        """
        if self._wire is None or self._live_account_id is None:
            # Pre-write guard: nothing was sent, so surface the recoverable
            # engine-taxonomy error — the dispatch pre-reads (symbol rules /
            # open-position lookup) run through here, and a raw
            # ``CTraderConnectionError`` escaping a dispatch is an untranslated
            # fault the sync engine quarantines the run on.
            raise ExchangeConnectionError("cTrader live connection not established")
        # Route through ``_account_request`` so a mid-session account de-auth is
        # transparently re-authorized and the (idempotent) snapshot retried,
        # rather than raising a raw protocol error that crashes the dispatch.
        started_at = epoch_time()
        res = cast(OpenApiMessages.ProtoOAReconcileRes, await self._account_request(
            OpenApiMessages.ProtoOAReconcileReq(
                ctidTraderAccountId=self._live_account_id,
                returnProtectionOrders=return_protection_orders,
            )
        ))
        self._snapshot_read_started_at = started_at
        self._snapshot_open_positions = {
            position.positionId: position for position in res.position
            if position.positionStatus
            == OpenApiModelMessages.ProtoOAPositionStatus.POSITION_STATUS_OPEN}
        return res

    def _apply_adoption_baseline(self, res: OpenApiMessages.ProtoOAReconcileRes) -> None:
        """Silently baseline live rows' ``filled_qty`` to the adoption snapshot.

        The engine's startup ``reconcile`` adopts the broker's NET position
        UNCONDITIONALLY and deal-independently (size + entry price), folding every
        pre-restart fill into ``BrokerPosition.size``. The PUSH and reconcile
        paths emit fills incrementally against each row's durable ``filled_qty``
        cursor; if that cursor is still pre-restart while the adopted net already
        counts the fill, the first post-restart emit would re-apply the
        pre-restart slice on top of the adopted size (``BrokerPosition.record_fill``
        has no ``dealId`` de-dup → double-count). So, once, on the first state
        query the startup adoption drives — this runs from :meth:`get_position` /
        :meth:`fetch_raw_positions`, the FIRST of which (per ``start_broker``) IS
        the adoption call — advance every live entry row's cursor up to what the
        adoption snapshot already reflects, and emit nothing. After this barrier
        the PUSH / reconcile paths emit only genuinely new fills.

        Per-order baseline (from the SAME snapshot the engine adopts, so the
        barrier can never silently absorb a later post-adoption fill):

        * order still in ``order[]`` -> its cumulative ``executedVolume``;
        * order gone from ``order[]`` but its ``position_id`` is adopted-open ->
          ``row.qty`` (it fully filled into the net — conservative, and exact for
          the common MARKET entry that vanishes from ``order[]`` the instant it
          fills);
        * gone from both -> left untouched, so the deal-history bridge can retire
          a filled-then-closed row or stamp a never-filled one.

        Monotonic (``set_filled`` writes the absolute value with no max of its
        own): only ever raises a cursor, clamped to the row's own size. A row
        whose PUSH-advanced cursor already reflects the fill (the rare
        ``drained_mutated_position`` startup, where a live fill was drained before
        adoption and the engine kept the mutated size instead of adopting) is a
        no-op here; the precise engine<->plugin coordination for that skip is the
        M3 startup-recovery (2.2) milestone's, where the diff core runs at
        ``connect`` under a single shared snapshot.

        The same snapshot raises a startup-adopted own leg to a position that
        grew since the startup recovery (:meth:`_grow_recovered_own_legs`),
        baselines the retired exposure of shrunk positions
        (:meth:`_retire_shrunk_position_exposure`) and, after an operator
        resume, the bare-protection marks (``_rebaseline_bare_marks``). It also
        records how far each open position's deals are in the adopted size
        (:attr:`~_CTraderBase._adoption_position_ts`): the position's last
        venue change, or the local time of the read when the venue sent none.
        """
        if self.store_ctx is None or self._adoption_baselined:
            return
        self._adoption_baselined = True
        executed_by_order_id = {o.orderId: o.executedVolume for o in res.order}
        open_positions = [
            p for p in res.position
            if p.positionStatus == OpenApiModelMessages.ProtoOAPositionStatus.POSITION_STATUS_OPEN
        ]
        open_position_ids = {p.positionId for p in open_positions}
        read_ms = int(epoch_time() * 1000)
        self._adoption_position_ts = {
            p.positionId: p.utcLastUpdateTimestamp or read_ms for p in open_positions}
        for row in list(self.store_ctx.iter_live_orders()):
            extras = row.extras or {}
            order_id_raw = extras.get('order_id')
            order_id = (
                parse_protocol_id(order_id_raw, field='order_id')
                if order_id_raw is not None else None
            )
            baseline: float | None = None
            if extras.get('recovered_inconclusive'):
                # In-flight recovery matched this row by coid but the deal-history
                # read was inconclusive, so it stayed ``submitted`` with
                # ``filled_qty`` unadvanced and NO ``dealId`` seeded into the shared
                # de-dup. The refs it recorded would match this baseline's
                # ``executedVolume`` (or, once shed from ``order[]``, the
                # adopted-open ``position_id``) and silently raise the cursor — the
                # later PUSH / reconcile replay of that same fill would then pass the
                # deal-id filter and be applied a second time. Leave it untouched;
                # the runtime reconcile re-entry advances it once, with the deal ids.
                continue
            if order_id is not None and order_id in executed_by_order_id:
                baseline = volume_to_units(executed_by_order_id[order_id])
            elif extras.get('recovered_partial_terminal'):
                # In-flight recovery confirmed this row as a partially-filled
                # TERMINAL LIMIT/STOP (cancelled / expired residual): the order is
                # gone from ``order[]`` but only ``row.filled_qty`` actually filled
                # into the adopted net, not ``row.qty``. The ``vanished order on an
                # adopted-open position fully filled`` rule below would clobber that
                # partial, so leave the recovered cursor untouched.
                continue
            else:
                position_id_raw = extras.get('position_id')
                if position_id_raw is not None:
                    position_id = parse_protocol_id(
                        position_id_raw, field='position_id',
                    )
                    if position_id in open_position_ids:
                        baseline = row.qty
            if baseline is None:
                continue
            cumulative = min(row.qty, max(row.filled_qty, baseline))
            if cumulative > row.filled_qty + 1e-9:
                self.store_ctx.set_filled(row.client_order_id, cumulative)
        self._grow_recovered_own_legs(res)
        # A snapshot handed in without a read of this process is taken as read
        # now, the time the cursor baseline above stamps it with too.
        read_started_at = (self._snapshot_read_started_at
                           if self._snapshot_read_started_at is not None else read_ms / 1000.0)
        self._retire_shrunk_position_exposure(res, read_started_at=read_started_at)
        self._rebaseline_bare_marks(res)

    def _grow_recovered_own_legs(self, res: OpenApiMessages.ProtoOAReconcileRes) -> None:
        """Raise a startup-adopted own leg to the size the engine adopts.

        The startup recovery journals an untracked open position of the bot's
        as a ``recovered_own_leg`` row sized from ITS snapshot
        (``_RecoveryMixin._adopt_own_leg``). The engine adopts the position
        from a later one, this snapshot, so a deal that grew the position in
        between (an earlier process's send whose order neither venue view
        listed yet) is in the engine's book but in no row's exposure. The row
        is raised to the position's adopted size, so the journal holds what
        the engine adopted, and an inherited send that later takes the leg
        over (``_RecoveryMixin._take_over_adopted_leg``) finds every adopted
        deal of its order in it.

        Conservative by construction, like
        :meth:`_retire_shrunk_position_exposure`: the row is raised only while
        it is the position's sole owner, on the position's side, and no other
        entry row of the run can hold exposure on the symbol (one linked to
        the position, or one carrying an order, a position link or a fill).
        With any such row the venue snapshot cannot tell which row the growth
        belongs to: the row keeps its size, and the growth is reported as
        unattributed. A takeover then finds the leg short of the order's
        adopted deals and holds the inherited dispatch instead. Never lowers
        a row: a shrink is :meth:`_retire_shrunk_position_exposure`'s.
        """
        store = self.store_ctx
        if store is None:
            return
        open_by_id = {
            p.positionId: p for p in res.position
            if p.positionStatus == OpenApiModelMessages.ProtoOAPositionStatus.POSITION_STATUS_OPEN
        }
        live = list(store.iter_live_orders())
        for donor in live:
            donor_extras = donor.extras or {}
            if not donor_extras.get('recovered_own_leg'):
                continue
            position_id = parse_protocol_id(donor_extras.get('position_id'), field='position_id')
            position = open_by_id.get(position_id)
            if position is None:
                continue
            grown = volume_to_units(position.tradeData.volume) - self._row_exposure(donor)
            if grown <= 1e-9:
                continue
            side = ('buy' if position.tradeData.tradeSide == OpenApiModelMessages.ProtoOATradeSide.BUY
                    else 'sell')
            sharer = next((row.client_order_id for row in live
                           if row.client_order_id != donor.client_order_id
                           and self._may_share_own_leg(row, donor, position_id)), None)
            if side != donor.side or sharer is not None:
                reason = 'side_changed' if side != donor.side else f'shared_with:{sharer}'
                logger.warning(
                    "cTrader startup: position %d grew by %s units after the startup recovery "
                    "adopted it as row %s, and the growth cannot be attributed (%s); the row "
                    "keeps its size", position_id, grown, donor.client_order_id, reason)
                store.log_event(
                    _OWN_LEG_GROWTH_UNATTRIBUTED_EVENT, client_order_id=donor.client_order_id,
                    exchange_order_id=str(position_id),
                    payload={'position_id': position_id, 'grown': grown, 'reason': reason})
                continue
            store.upsert_order(donor.client_order_id, qty=donor.qty + grown,
                               filled_qty=donor.filled_qty + grown)
            logger.warning(
                "cTrader startup: position %d grew by %s units after the startup recovery "
                "adopted it as row %s; the row holds the adopted size", position_id, grown,
                donor.client_order_id)
            store.log_event(
                _OWN_LEG_GROWN_EVENT, client_order_id=donor.client_order_id,
                exchange_order_id=str(position_id),
                payload={'position_id': position_id, 'grown': grown})

    @staticmethod
    def _may_share_own_leg(row: 'OrderRow', donor: 'OrderRow', position_id: int) -> bool:
        """Whether an entry row may hold part of an own leg's position.

        A row linked to the position may, and so may any row on the leg's
        symbol that carries an order, a position link or a fill. A bare
        pending dispatch (none of them) holds nothing yet.

        :param row: A live row of the run other than ``donor``.
        :param donor: The ``recovered_own_leg`` row.
        :param position_id: The leg's position id.
        :return: Whether the row may share the position.
        """
        extras = row.extras or {}
        if extras.get('kind') not in _ENTRY_KINDS:
            return False
        linked_raw = extras.get('position_id')
        if ((linked_raw is not None
             and parse_protocol_id(linked_raw, field='position_id') == position_id)
                or row.exchange_order_id == str(position_id)):
            return True
        return row.symbol == donor.symbol and bool(
            extras.get('order_id') is not None or linked_raw is not None
            or row.exchange_order_id or row.filled_qty > 0.0)

    def _retire_shrunk_position_exposure(
            self, res: OpenApiMessages.ProtoOAReconcileRes, *, read_started_at: float,
    ) -> None:
        """Baseline the retired-exposure counter to a shrunk open position.

        A partial close that landed while the process was DOWN (or one whose
        PUSH fill a crash swallowed) leaves the entry row's cumulative
        ``filled_qty`` truthfully at the full entry size while the venue
        position now holds less. ``filled_qty`` is a monotone execution
        watermark and must not be lowered; instead the difference is booked
        into the row's :data:`JOURNAL_EXPOSURE_RETIRED_EXTRA_KEY` counter —
        the same counter the live PUSH partial-close path accumulates — so
        startup ownership reconstruction and the cycle-end audit see the
        venue-remaining exposure. Runs from the same one-shot adoption
        snapshot as the cursor baseline above, AFTER it, so the comparison
        uses the final post-baseline cursor.

        Conservative by construction: only a position mapped by EXACTLY ONE
        live row is baselined (with several pyramid rows sharing a netted
        position the venue snapshot cannot attribute the shrink to a row),
        rows flagged ``adopted_startup`` (excluded from ownership anyway) or
        ``recovered_inconclusive`` (cursor not final) are skipped, and the
        counter only ever grows toward the venue truth — never shrinks.

        Who closed the difference is judged later, once the stream runs, from
        the position's deal history (``_ReconcileMixin._judge_position_shrinks``,
        through :attr:`_startup_shrinks`); the finding is journalled until
        then, and the ones an earlier process of the run never judged are
        taken over here (``_ReconcileMixin._restore_startup_shrinks``). Right
        after an operator resume the resume marked the rows: the operator
        accepted the venue as it stands, so the shrink is accepted instead,
        and a position several rows share is accepted on the first settled
        reconcile pass (:attr:`_resume_accepted_positions`). The closes an
        accepted shrink retired are covered up to the read
        (``_ReconcileMixin._cover_closes``): no judgment of the position's
        history books them later.

        :param read_started_at: Wall-clock time the snapshot read started.
        """
        if self.store_ctx is None:
            return
        open_by_id = {
            p.positionId: p for p in res.position
            if p.positionStatus == OpenApiModelMessages.ProtoOAPositionStatus.POSITION_STATUS_OPEN
        }
        open_volume_by_id = {
            position_id: volume_to_units(position.tradeData.volume)
            for position_id, position in open_by_id.items()
        }
        rows_by_position: dict[int, list] = {}
        for row in self.store_ctx.iter_live_orders():
            extras = row.extras or {}
            if (extras.get(ADOPTED_STARTUP_EXTRA_KEY)
                    or extras.get('recovered_inconclusive')):
                continue
            position_id_raw = extras.get('position_id')
            if position_id_raw is None:
                continue
            position_id = parse_protocol_id(position_id_raw, field='position_id')
            if position_id in open_volume_by_id:
                rows_by_position.setdefault(position_id, []).append(row)
        for position_id, rows in rows_by_position.items():
            accepted = any(_accepted_by_resume(row) for row in rows)
            if accepted:
                self._resume_accepted_positions.add(position_id)
            if len(rows) != 1:
                continue
            row = rows[0]
            extras = dict(row.extras or {})
            already_raw = extras.get(JOURNAL_EXPOSURE_RETIRED_EXTRA_KEY)
            already = (float(already_raw)
                       if isinstance(already_raw, (int, float)) else 0.0)
            journal_remaining = max(0.0, row.filled_qty - already)
            venue_remaining = open_volume_by_id[position_id]
            if venue_remaining >= journal_remaining - 1e-9:
                continue
            retired = already + (journal_remaining - venue_remaining)
            extras[JOURNAL_EXPOSURE_RETIRED_EXTRA_KEY] = retired
            # One transaction: a shrink retired without the record of what
            # judges its closes, or of their coverage, would leave those
            # closes unjudged, and a later judgment of the position's history
            # would book them again. A failed write leaves the coverage and
            # the pending shrink of this process as the journal holds them.
            with self._judgment_span():
                self.store_ctx.upsert_order(row.client_order_id, extras=extras)
                if accepted:
                    # The resume accepted the closes without judging them:
                    # every one executed before the read is covered.
                    self._cover_closes(position_id, read_started_at, accepted=True)
                    self._note_accepted_by_resume(
                        position_id, client_order_id=row.client_order_id,
                        volume=journal_remaining - venue_remaining)
                else:
                    self._record_startup_shrink(
                        open_by_id[position_id], row, journal_remaining - venue_remaining)
                self.store_ctx.log_event(
                    'journal_exposure_retired',
                    client_order_id=row.client_order_id,
                    exchange_order_id=str(position_id),
                    payload={'retired': journal_remaining - venue_remaining,
                             'total_retired': retired,
                             'source': 'adoption_baseline'},
                )
        self._restore_startup_shrinks()

    async def _resolve_state_symbol_id(self, symbol: str) -> int | None:
        """Resolve ``symbol`` to its numeric ``symbolId``, fetching if needed.

        The light-symbol list is loaded lazily (the data path and the order
        path both fill it on first use), so a state query that runs before any
        of those — e.g. startup reconciliation — would otherwise see an empty
        cache. A missing id must NEVER degrade into a wildcard match: the
        callers filter positions / orders by this id, and a ``None`` treated as
        "any symbol" would adopt or amend the wrong instrument on a
        multi-symbol account. Returns ``None`` only when the symbol is genuinely
        not on the account.

        :param symbol: The symbol name to resolve.
        :return: The numeric ``symbolId``, or ``None`` if unknown to the account.
        :raises ExchangeConnectionError: If the live connection is not open.
        """
        symbol_id = self._symbols_by_name.get(symbol)
        if symbol_id is not None:
            return symbol_id
        wire = self._wire
        account_id = self._live_account_id
        if wire is None or account_id is None:
            # Pre-write guard on dispatch-reachable lookups — see ``_reconcile``.
            raise ExchangeConnectionError("cTrader live connection not established")
        await self._fetch_light_symbols(wire, account_id, recover=True)
        return self._symbols_by_name.get(symbol)

    async def get_open_orders(
            self, symbol: str | None = None,
    ) -> list[ExchangeOrder]:
        """Return the account's pending working orders, optionally by symbol.

        Maps each ``ProtoOAOrder`` from the reconcile snapshot to an
        :class:`ExchangeOrder`. Protection (SL/TP) orders are skipped — they
        are position attributes the bracket path owns, not standalone working
        orders the engine tracks here.
        """
        res = await self._reconcile()
        want_id = await self._resolve_state_symbol_id(symbol) if symbol is not None else None
        if symbol is not None and want_id is None:
            # The symbol is not on the account — return no orders rather than
            # letting a ``None`` wildcard leak every other symbol's orders.
            return []
        result: list[ExchangeOrder] = []
        for order in res.order:
            order_type = _ORDER_TYPE_MAP.get(order.orderType)
            if order_type is None:
                # STOP_LOSS_TAKE_PROFIT / MARKET_RANGE / STOP_LIMIT — not a
                # working order the engine places or tracks.
                continue
            symbol_id = order.tradeData.symbolId
            if want_id is not None and symbol_id != want_id:
                continue
            if self.store_ctx is not None and not self._order_is_owned(order):
                # Run-ownership isolation: skip a concurrent run's working order
                # on a shared account+symbol scope — only orders THIS run's
                # journal placed are the engine's to verify / track.
                continue
            qty = volume_to_units(order.tradeData.volume)
            filled = volume_to_units(order.executedVolume)
            side = ('buy' if order.tradeData.tradeSide == OpenApiModelMessages.ProtoOATradeSide.BUY
                    else 'sell')
            result.append(ExchangeOrder(
                id=str(order.orderId),
                symbol=self._symbol_name_for(symbol_id),
                side=side,
                order_type=order_type,
                qty=qty,
                filled_qty=filled,
                remaining_qty=max(0.0, qty - filled),
                price=order.limitPrice if order_type is OrderType.LIMIT else None,
                stop_price=order.stopPrice if order_type is OrderType.STOP else None,
                average_fill_price=order.executionPrice or None,
                status=_ORDER_STATUS_MAP.get(order.orderStatus, OrderStatus.OPEN),
                timestamp=order.utcLastUpdateTimestamp / 1000.0,
                fee=0.0,
                fee_currency='',
                reduce_only=order.closingOrder,
                client_order_id=order.clientOrderId or None,
            ))
        return result

    async def fetch_raw_positions(self, symbol: str) -> list[PositionLeg]:
        """Return every open broker leg for ``symbol`` (one-way emulation input).

        On a HEDGED account a symbol can carry several simultaneous open
        positions; this returns one :class:`PositionLeg` per open broker
        position, oldest first (by ``openTimestamp``) so the core FIFO close /
        reversal planner is deterministic and replay-stable. On a NETTING
        account it returns at most one leg. Performs ZERO aggregation — the core
        :mod:`~pynecore.core.broker.emulator` owns netting and leg selection.

        Each leg carries the Pine entry that opened it when this run's journal
        attributes the position to exactly one entry (:meth:`_leg_entry_ids`),
        ``None`` otherwise.

        The legs are this run's (:meth:`_read_owned_position_ids`): the ones
        its journal owns, and the leg an order whose execution the engine
        still owes its book opened, which the journal may own no row of. The
        engine's close over such an entry (``held_execution_close``) closes
        the venue legs through the one-way emulator, that leg included.

        Unrealized P&L is left at ``0.0`` per leg (the reconcile snapshot does
        not carry it; the sync engine drives off size / side / entry price),
        matching :meth:`get_position`'s existing M2 behaviour.
        """
        want_id = await self._resolve_state_symbol_id(symbol)
        if want_id is None:
            return []
        res = await self._reconcile()
        self._apply_adoption_baseline(res)
        digits = self._symbol_rules[symbol].digits if symbol in self._symbol_rules else 5
        # Run-ownership isolation: return only legs of THIS run, so the one-way
        # emulator's close / reversal planner never plans over a concurrent
        # run's leg on a shared account+symbol scope.
        owned = await self._read_owned_position_ids()
        entry_ids = self._leg_entry_ids()
        legs: list[PositionLeg] = []
        for position in res.position:
            if position.positionStatus != OpenApiModelMessages.ProtoOAPositionStatus.POSITION_STATUS_OPEN:
                continue
            if position.tradeData.symbolId != want_id:
                continue
            if owned is not None and position.positionId not in owned:
                continue
            side = ('buy' if position.tradeData.tradeSide == OpenApiModelMessages.ProtoOATradeSide.BUY
                    else 'sell')
            legs.append(PositionLeg(
                leg_id=str(position.positionId),
                symbol=symbol,
                side=side,
                qty=volume_to_units(position.tradeData.volume),
                entry_price=round_price(position.price, digits),
                open_time=position.tradeData.openTimestamp / 1000.0,
                unrealized_pnl=0.0,
                entry_id=entry_ids.get(position.positionId),
            ))
        legs.sort(key=lambda leg: leg.open_time)
        return legs

    async def _read_owned_position_ids(self) -> set[int] | None:
        """The venue positions a read of this run's position counts as its own.

        :meth:`_owned_position_ids` (what the journal owns) plus the positions
        the orders whose execution the engine still owes its book executed
        into (:meth:`_held_entry_position_ids`). Such an order ended without
        the venue's executed quantity reaching the engine, so its journal row
        may record no ``positionId``; its execution is still the bot's
        exposure, which the engine's ``held_execution_close`` sizes from this
        read and closes.

        :return: ``None`` (do not filter) when no journal is available.
        """
        owned = self._owned_position_ids()
        if owned is None:
            return None
        return owned | await self._held_entry_position_ids()

    async def _held_entry_position_ids(self) -> set[int]:
        """The ``positionId``s the orders whose execution the engine still owes executed into.

        See :meth:`_held_entry_links`.

        :return: The linked positions; empty without a journal or such an order.
        """
        linked, _unread = await self._held_entry_links()
        return linked

    async def _held_entry_links(self) -> tuple[set[int], set[int]]:
        """The positions of the orders whose execution the engine still owes, and the unread ones.

        The orders come from
        :meth:`~pynecore.core.broker.storage.RunContext.held_execution_order_ids`,
        read fresh on every call: the orders of the entries the engine holds
        for their execution evidence, and the orders a venue close over an
        expired hold took the execution of, until that close is retired. The
        store keeps them, so they survive a restart. The link is the venue's
        own (:meth:`_read_held_order_positions`), never inferred from a
        symbol, side or size. A link once read is kept for as long as the
        store names the order; an order whose link is not known yet is asked
        again at most every :data:`_HELD_ORDER_LINK_RECHECK_S`.

        :return: The linked positions, and the orders whose link the venue
            could not be asked for (a read that failed, or one not asked
            again yet after a failure): what they executed into is unknown.
        """
        store = self.store_ctx
        if store is None:
            return set(), set()
        held = {int(order_id) for order_id in store.held_execution_order_ids()
                if order_id.isdigit()}
        for order_id in [*self._held_order_positions, *self._held_order_link_read]:
            if order_id not in held:
                self._held_order_positions.pop(order_id, None)
                self._held_order_link_read.pop(order_id, None)
        self._held_order_link_unread &= held
        linked: set[int] = set()
        now = monotonic()
        for order_id in sorted(held):
            known = self._held_order_positions.get(order_id)
            if known is not None:
                linked.update(known)
                continue
            last = self._held_order_link_read.get(order_id)
            if last is not None and now - last < _HELD_ORDER_LINK_RECHECK_S:
                continue
            self._held_order_link_read[order_id] = now
            positions = await self._read_held_order_positions(order_id)
            if positions is None:
                self._held_order_link_unread.add(order_id)
                continue
            self._held_order_link_unread.discard(order_id)
            if positions:
                self._note_held_order_link(order_id, positions)
                linked.update(positions)
        return linked, set(self._held_order_link_unread)

    def _note_held_order_link(self, order_id: int, positions: frozenset[int]) -> None:
        """Keep the positions the venue named for a held order (see :meth:`_held_entry_links`)."""
        self._held_order_positions[order_id] = positions
        self._held_order_link_read.pop(order_id, None)
        self._held_order_link_unread.discard(order_id)

    async def _read_held_order_positions(self, order_id: int) -> frozenset[int] | None:
        """The positions one held entry order executed into, on the venue's word.

        ``ProtoOAOrderDetailsReq`` answers with the order and "all deals
        created by filling" it (:func:`_order_details_positions`).

        :param order_id: The held entry's venue ``orderId``.
        :return: The linked positions; empty when nothing executed yet,
            ``None`` when the read failed (logged at DEBUG, asked again later).
        """
        if self._live_account_id is None:
            return None
        try:
            res = cast(OpenApiMessages.ProtoOAOrderDetailsRes, await self._account_request(
                OpenApiMessages.ProtoOAOrderDetailsReq(
                    ctidTraderAccountId=self._live_account_id, orderId=order_id)))
        except (BrokerError, CTraderWireError, TimeoutError) as exc:
            logger.debug("cTrader held entry order %d position lookup deferred: %s",
                         order_id, exc)
            return None
        return _order_details_positions(res)

    def _leg_entry_ids(self) -> dict[int, str]:
        """The Pine entry that opened each attributable venue position.

        Read from this run's live journal: an entry row records the
        ``positionId`` its order opened in ``extras['position_id']`` from the
        order's own answer or fill (:meth:`~_ExecutionMixin._persist_entry`,
        :meth:`~_EventStreamMixin._link_position`,
        :meth:`~_EventStreamMixin._recover_parked_entry_by_coid`,
        :meth:`~_RecoveryMixin._confirm_recovered_entry`), next to the Pine id
        it was dispatched for. A row stays live while its position is open, a
        partial close included, and across restarts of the run; it is closed
        only once the position is gone.

        Only a HEDGED account holds one position per order. A netting position
        merges every entry, adopted exposure and foreign order of the symbol,
        so it is never attributed. On a hedged account a position is
        attributed only when every live row linked to it is an entry row of
        this run naming the same Pine id. It stays unattributed when one of
        them is a startup-adopted or recovered own leg (the run's records of
        the order that opened it are gone), names no Pine id, or is linked
        only through the ``exchange_order_id`` fallback (which can hold an
        ``orderId`` instead of a ``positionId``), and when two rows name
        different Pine ids.

        :return: Pine entry id by ``positionId``; a position missing from it
            is unattributed.
        """
        if self.store_ctx is None or not self.hedging_enabled:
            return {}
        claims: dict[int, set[str | None]] = {}
        for row in self.store_ctx.iter_live_orders():
            extras = row.extras or {}
            if extras.get('kind') not in _ENTRY_KINDS:
                continue
            raw = extras.get('position_id')
            if raw is not None:
                position_id = parse_protocol_id(raw, field='position_id')
                entry_id = row.pine_entry_id
                if (not entry_id or entry_id == ADOPTED_STARTUP_ENTRY_ID
                        or extras.get(ADOPTED_STARTUP_EXTRA_KEY)
                        or extras.get('recovered_own_leg')):
                    entry_id = None
            elif row.exchange_order_id and row.exchange_order_id.isdigit():
                position_id = int(row.exchange_order_id)
                entry_id = None
            else:
                continue
            claims.setdefault(position_id, set()).add(entry_id)
        attributed: dict[int, str] = {}
        for position_id, entry_ids in claims.items():
            if len(entry_ids) != 1:
                continue
            entry_id = next(iter(entry_ids))
            if entry_id is not None:
                attributed[position_id] = entry_id
        return attributed

    async def get_position(self, symbol: str) -> ExchangePosition | None:
        """Return the net open position for ``symbol``, or ``None`` when flat.

        On a HEDGED account the symbol's legs are aggregated into one net
        one-way snapshot by the core emulator; on a NETTING account the single
        open position row is returned directly. The unrealized PnL is left at
        ``0.0`` in M2 — it is informational for the sync engine, which drives
        off size / side / entry price; a dedicated
        ``ProtoOAGetPositionUnrealizedPnLReq`` can populate it later.

        The position is this run's when its journal owns it, or when an order
        whose execution the engine still owes its book executed into it
        (:meth:`_read_owned_position_ids`): the engine sizes its
        ``held_execution_close`` from this read.
        """
        if self.hedging_enabled:
            return aggregate_positions(symbol, await self.fetch_raw_positions(symbol))
        want_id = await self._resolve_state_symbol_id(symbol)
        if want_id is None:
            # Unknown symbol — report flat rather than adopting the first open
            # position of another instrument under the requested symbol's name.
            return None
        res = await self._reconcile()
        self._apply_adoption_baseline(res)
        # Run-ownership isolation: adopt only a position of THIS run so a
        # concurrent run's leg on the same account+symbol is never folded into
        # this run's netted snapshot (startup adoption, periodic shrink-to-zero
        # reconcile).
        owned = await self._read_owned_position_ids()
        for position in res.position:
            if position.positionStatus != OpenApiModelMessages.ProtoOAPositionStatus.POSITION_STATUS_OPEN:
                continue
            if position.tradeData.symbolId != want_id:
                continue
            if owned is not None and position.positionId not in owned:
                continue
            digits = self._symbol_rules[symbol].digits if symbol in self._symbol_rules else 5
            side = ('long' if position.tradeData.tradeSide == OpenApiModelMessages.ProtoOATradeSide.BUY
                    else 'short')
            return ExchangePosition(
                symbol=symbol,
                side=side,
                size=volume_to_units(position.tradeData.volume),
                entry_price=round_price(position.price, digits),
                unrealized_pnl=0.0,
                liquidation_price=None,
                leverage=0.0,
                margin_mode='cross',
            )
        return None

    async def fetch_venue_time(self) -> VenueTime:
        """Read the venue's clock from the ``Date`` header of one ``HEAD /`` on the OAuth host.

        ProtoOA has no server-time request, so the clock read is the HTTP
        ``Date`` of :data:`~pynecore_ctrader.helpers.OAUTH_ORIGIN`, the host the
        plugin already depends on for OAuth. HTTP truncates it to the second
        (``resolution_ms=1000``), so the read proves a bound of seconds, not of a
        few hundred milliseconds. An origin server must send ``Date`` on every
        2xx, 3xx and 4xx answer (RFC 9110, section 6.6.1), so any status below
        500 carries the time. The request carries no credentials and touches
        neither the socket nor the OAuth session, so it works before the
        connection is up and with a skewed local clock.

        Called by the core per the
        :meth:`~BrokerPlugin.fetch_venue_time` contract: one request per call,
        no retry.

        :return: The venue time, ``resolution_ms=1000``.
        :raises ExchangeConnectionError: On a transport fault or timeout, or a
            server error (HTTP 5xx).
        :raises CTraderBrokerError: When the answer has no ``Date`` header with
            a time zone, or the HTTP client cannot be built from the
            environment (an unusable proxy or CA bundle).
        """
        url = OAUTH_ORIGIN + '/'
        client = _venue_time_client()
        try:
            res = await asyncio.to_thread(client.head, url, timeout=CLOCK_SAMPLE_TIMEOUT_S)
        except httpx.RequestError as exc:
            raise ExchangeConnectionError(f"cTrader HEAD {url} failed: {exc!r}") from exc
        if res.status_code >= 500:
            raise ExchangeConnectionError(f"cTrader HEAD {url} answered HTTP {res.status_code}")
        date = res.headers.get('Date')
        try:
            moment = parsedate_to_datetime(date) if date else None
        except (TypeError, ValueError):
            moment = None
        # A naive result means the header named no zone (or ``-0000``): the
        # time could be any local time, so it proves nothing
        if moment is None or moment.tzinfo is None:
            raise CTraderBrokerError(
                f"cTrader HEAD {url} gave no valid Date header (HTTP {res.status_code}): {date!r}")
        return VenueTime(server_ms=int(moment.timestamp() * 1000), resolution_ms=1000)

    async def get_balance(self) -> dict[str, float]:
        """Return the account balance keyed by its deposit-asset currency.

        Reads the live ``ProtoOATrader`` record and decodes the INT64 balance
        with the account's ``moneyDigits``. The deposit-asset name is resolved
        from the asset list and cached on the instance.
        """
        wire = self._wire
        if wire is None or self._live_account_id is None:
            # Read-path guard: same taxonomy as ``_reconcile`` — parkable, not
            # a raw wire error.
            raise ExchangeConnectionError("cTrader live connection not established")
        res = cast(OpenApiMessages.ProtoOATraderRes, await self._account_request(
            OpenApiMessages.ProtoOATraderReq(ctidTraderAccountId=self._live_account_id)
        ))
        trader = res.trader
        money_digits = trader.moneyDigits
        balance = money_value(trader.balance, money_digits)
        currency = await self._deposit_asset_name(trader.depositAssetId)
        return {currency: balance}

    async def _deposit_asset_name(self, asset_id: int) -> str:
        """Resolve the deposit-asset name from the asset list (best-effort).

        Falls back to the stringified asset id when the list does not contain
        the asset, so :meth:`get_balance` always returns a usable key. Routed
        through :meth:`_account_request` so a mid-session de-auth on this
        account-scoped read is recovered, not leaked as a raw protocol error.
        """
        res = cast(OpenApiMessages.ProtoOAAssetListRes, await self._account_request(
            OpenApiMessages.ProtoOAAssetListReq(ctidTraderAccountId=self._live_account_id)
        ))
        for asset in res.asset:
            if asset.assetId == asset_id:
                return asset.name or str(asset_id)
        return str(asset_id)
