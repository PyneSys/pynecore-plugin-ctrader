"""Shared connection, authentication and account resolution for the cTrader plugin.

``_CTraderBase`` owns the asyncio :class:`~pynecore_ctrader.wire.WireClient`
lifecycle plus the OAuth socket handshake, and exposes two ways to use them:

- the **persistent** live-streaming lifecycle (:meth:`connect` / :meth:`disconnect`
  / :attr:`is_connected`) that :class:`~pynecore.core.plugin.LiveProviderPlugin`
  drives on its background event loop, and
- a **one-shot synchronous bridge** (:meth:`_run`) used by the historical and
  listing CLI methods (``--list-symbols``, ``download``, ``--symbol-info``): each
  call spins up a private connection, authenticates, runs one coroutine and tears
  the connection down again.

cTrader is a *multi-broker* provider: one OAuth application reaches every broker
the user holds a cTrader account with (Pepperstone, IC Markets, ...). The broker
is selected by the leading segment of the provider string
(``ctrader:pepperstoneuk:EURUSD``) — matched against the short
:attr:`ProtoOATrader.brokerName` slug — with the config ``account_id`` as the
tie-breaker when one broker holds several accounts.

In M2 this base extends ``BrokerPlugin`` so the one class serves both the
data-provider surface and the high-level order-execution layer, and acts as
the shared base every cTrader mix-in derives from.
"""
import asyncio
import functools
import logging
from abc import ABC, abstractmethod
from collections import deque
from concurrent.futures import Future, ThreadPoolExecutor
from collections.abc import AsyncIterator, Callable, Coroutine, Iterable, Sequence
from contextlib import AbstractContextManager
from typing import TYPE_CHECKING, Any, TypeVar, cast

from google.protobuf.message import Message

from pynecore.core.broker.exceptions import (
    ExchangeConnectionError,
    ExchangeRateLimitError,
)
from pynecore.core.broker.parked_dispatch import ParkedDispatchResolver
from pynecore.core.plugin.broker import BrokerPlugin
from pynecore.types.ohlcv import OHLCV

from . import auth, helpers, session
from .config import CTraderConfig
from .exceptions import (
    is_account_auth_lost,
    is_client_auth_lost,
    is_rate_limited,
    is_token_invalid,
    map_protocol_error,
)
from .messages import OpenApiMessages_pb2 as OpenApiMessages
from .messages import OpenApiModelMessages_pb2 as OpenApiModelMessages
from .wire import (
    ORDER_WRITE_REQUESTS,
    CTraderConnectionError,
    CTraderProtocolError,
    CTraderTimeoutError,
    WireClient,
)

if TYPE_CHECKING:
    from pynecore.core.broker.disappearance import DisappearanceTracker
    from pynecore.core.broker.models import (
        DispatchEnvelope,
        ExchangeOrder,
        OrderEvent,
        PositionLeg,
    )
    from pynecore.core.broker.protection_guard import ProtectionLevelGuard
    from pynecore.core.broker.storage import OrderRow, RunContext

    from .models import _SymbolRules
    from pynecore.core.broker.protection_guard import ProtectionLevels

    from .protection import CloseOrigin, _HeldCloseVerdict, _OwnClose, _ShareEffect
    from .reconcile import _DealWalk, _StartupShrink

logger = logging.getLogger(__name__)

#: Audit event of an entry handed to the engine's held-execution recovery
#: (:meth:`_CTraderBase._hand_over_execution`).
_EXECUTION_HOLD_REQUESTED_EVENT = 'ctrader_execution_hold_requested'
#: Row extra naming the venue order a row's entry was handed to the engine's
#: held-execution recovery under; the row is synced from the venue once the
#: engine settled it (``_RecoveryMixin._settle_handed_over_row``).
EXECUTION_HANDED_OVER_EXTRA = 'execution_handed_over'

_ResultT = TypeVar('_ResultT')


#: Hard ceiling on a single mid-session account re-authorization (token refresh
#: + app/account auth round-trips). A recovery that overruns is cancelled —
#: releasing :attr:`_reauth_lock` (so a stalled re-auth cannot wedge the lock
#: and cascade-stall every subsequent operational call) and surfacing a
#: recoverable ``ExchangeConnectionError`` the engine parks. Bounds the lock
#: hold and the re-auth phase only, NOT the whole dispatch round-trip (the
#: original failing send and the post-recovery retry have their own wire
#: timeouts) — it is the lock-cascade guard, not a dispatch-deadline guarantee.
_REAUTH_TIMEOUT = 20.0

#: Idempotent reads rejected by a cTrader payload throttle are retried on the
#: same authenticated wire instead of opening another session and increasing
#: the startup request burst.
_RATE_LIMIT_REQUEST_ATTEMPTS = 5
_RATE_LIMIT_RETRY_BUDGET_SECONDS = 120.0
_RATE_LIMIT_FALLBACK_SECONDS = 1.0
#: The venue's ``retryAfter`` hint describes the per-second request pacing, not
#: the rolling history quota: when that quota is empty, obeying the small hint
#: verbatim burns every attempt within seconds and the raise kills the run
#: (observed live: a restart burst drained the quota and warmup died with a raw
#: BLOCKED_PAYLOAD_TYPE). Retries therefore also grow geometrically from the
#: fallback, capped per wait; the venue's own hint still wins when larger.
_RATE_LIMIT_BACKOFF_CAP_SECONDS = 120.0
#: Blocking startup reads (symbol metadata and the warmup history download) may
#: legitimately have to sit out a drained rolling quota; a bot that dies there
#: cannot recover on its own, while one that waits minutes can. Live-path reads
#: keep the tight default profile so a throttled periodic pass fails fast and
#: is skipped instead of stalling its loop.
_RATE_LIMIT_HISTORY_ATTEMPTS = 12
_RATE_LIMIT_HISTORY_BUDGET_SECONDS = 900.0
#: The closed-bar history query of a running live stream: the stream reads nothing
#: from the socket while it waits for the answer, and it asks again on its own
#: schedule after a failure. A throttle is therefore ridden out for the venue's
#: per-request pacing only; a drained quota fails the query within seconds.
_RATE_LIMIT_LIVE_HISTORY_ATTEMPTS = 3
_RATE_LIMIT_LIVE_HISTORY_BUDGET_SECONDS = 10.0

#: Age of a persist-first row before a dispatch parked with an unknown
#: disposition is first looked up on the venue. Covers a write that did land
#: moments before its reply was lost.
_PARKED_DISPATCH_GRACE_S = 30.0
#: Shortest time between two venue lookups of one parked dispatch: each costs
#: an order-history request of the rolling quota.
_PARKED_DISPATCH_LOOKUP_INTERVAL_S = 30.0
#: Age at which a dispatch row the venue conclusively does not know is given
#: up, at startup and in a running bot alike. A crash after the persist-first
#: row write but before the wire send, or a send the venue never processed,
#: leaves a row the broker never saw; without a limit it would block the
#: strategy forever. The limit must exceed the worst-case send latency, broker
#: processing, history-indexing lag, reconnect jitter and clock skew together,
#: and stay below the guaranteed history depth: minutes, not the 25 s
#: ``pending_missing_grace`` of everyday reconcile noise.
_UNKNOWN_DISPATCH_TTL_S = 600.0

#: Worker the blocking cross-process session-lock acquire runs on, so the
#: event loop never blocks while another process refreshes the token pair.
_SESSION_LOCK_EXECUTOR = ThreadPoolExecutor(
    max_workers=1, thread_name_prefix="ctrader-session-lock")


def _release_abandoned_session_lock(acquired: 'Future[session.SessionLock]') -> None:
    """Release a session lock whose waiter was cancelled before it got it.

    Runs on the worker thread once the acquire finished, so it works even
    after the waiter's event loop is gone.
    """
    if not acquired.cancelled() and acquired.exception() is None:
        acquired.result().release()


class _CTraderBase(BrokerPlugin[CTraderConfig], ABC):
    """Connection, authentication and account/broker resolution for cTrader.

    This is the concrete shared state/lifecycle base of the final plugin. The
    feature layers remain explicit abstract mix-ins until their methods are
    composed by :class:`pynecore_ctrader.plugin.CTrader`.
    """

    plugin_name = "cTrader"
    Config = CTraderConfig

    # Fills are pushed on the same socket ``get_position`` reads through
    # (measured dispatch-to-fill: p90 1.1 s, max 3.1 s, n=64), but the inline
    # reconcile pass of ``watch_orders`` (every 5 s) holds the stream while it
    # runs. All of its venue reads — the snapshot read with its rate-limit
    # backoff and account re-auth, and every deal-history page — share one
    # request-timeout budget (30 s) when the venue stalls.
    fill_report_grace_s = 45.0
    # A netting account's ``held_execution_close`` is a
    # ``ProtoOAClosePositionReq`` of the symbol's one venue position, sized
    # from that position's own volume (never more), so it cannot open or grow
    # opposite exposure (``_ExecutionMixin._held_execution_close_volume``). A
    # hedged account closes the venue legs through the core's one-way emulator;
    # ``fetch_raw_positions`` lists the leg a held entry's order opened
    # (``_StateMixin._held_entry_position_ids``).
    supports_held_execution_close = True
    multi_broker = True
    initial_connect_timeout = 180.0

    def __init__(self, *, symbol: str | None = None, timeframe: str | None = None,
                 ohlcv_dir=None, config: CTraderConfig | None = None) -> None:
        """
        :param symbol: Either a broker selector (``"Pepperstone"``) or a
            ``"<broker>:<instrument>"`` pair (``"Pepperstone:EURUSD"``); the
            broker is split off into :attr:`_broker_title` and only the
            instrument is kept as ``self.symbol``. ``None`` leaves both unset
            (the symbol-browser path).
        :param timeframe: Timeframe in TradingView format.
        :param ohlcv_dir: Directory to write the OHLCV file into.
        :param config: Pre-loaded :class:`CTraderConfig`.
        """
        # Pass the original (broker-folded) symbol to the base so the OHLCV path
        # and the ``symbol and timeframe`` assertion see a truthy value, then
        # split the broker off — mirroring the CCXT provider's exchange split.
        super().__init__(symbol=symbol, timeframe=timeframe, ohlcv_dir=ohlcv_dir, config=config)

        broker_title: str | None = None
        instrument: str | None = symbol
        if symbol:
            head, sep, tail = symbol.partition(':')
            broker_title = head or None
            instrument = tail if sep else None
        self._broker_title = broker_title
        self.symbol = instrument

        self._demo = bool(getattr(config, 'demo', False))
        self._host_override = str(getattr(config, 'host', '') or '')
        self._port_override = int(getattr(config, 'port', 0) or 0)
        # Optional numeric ``ctidTraderAccountId`` selector from the user config
        # (tie-breaker when one broker holds several accounts). This is NOT the
        # ``BrokerPlugin.account_id`` identity — that inherited ``str | None``
        # slot is populated with a plugin-qualified id once the live account is
        # resolved (see :meth:`connect`), so the BrokerStore run-tag / persisted
        # state never collide across two cTrader accounts running the same
        # script + symbol + timeframe.
        account_id = str(getattr(config, 'account_id', '') or '').strip()
        self._account_selector: int | None = int(account_id) if account_id else None
        # The token pair is machine-generated auth state, loaded from the workdir
        # cache rather than the user config; empty until ``pyne ctrader auth`` ran.
        self._tokens = session.load_session(demo=self._demo) or auth.TokenSet(
            access_token="", refresh_token=""
        )
        #: The ``(access_token, refresh_token)`` this process last loaded from
        #: or saved to the session file. A stored pair that differs was
        #: refreshed by another process sharing the file; see
        #: :meth:`_adopt_rotated_session`.
        self._session_pair: tuple[str, str] = (
            self._tokens.access_token, self._tokens.refresh_token)

        #: Persistent live connection (``None`` until :meth:`connect`).
        self._wire: WireClient | None = None
        #: ``ctidTraderAccountId`` resolved for the persistent live connection.
        self._live_account_id: int | None = None
        #: ``True`` once :meth:`_probe_account` reads a HEDGED account type.
        #: Drives the one-way emulation path (multi-leg aggregation / FIFO
        #: close / reversal decomposition); ``False`` on a NETTING account
        #: keeps the single-position fast path unchanged.
        self._hedging_enabled: bool = False
        #: Symbol-name -> ``symbolId`` cache, filled on first listing/lookup.
        self._symbols_by_name: dict[str, int] = {}

        # Live-streaming state (filled by ``watch_ohlcv``).
        self._subscribed_symbols: set[str] = set()
        #: The ``(symbol, timeframe)`` the live feed should be subscribed to.
        #: Recorded by the first successful subscribe and NEVER cleared on
        #: reconnect — it is the desired-subscription record, not connection
        #: state — so ``on_reconnect`` can replay the subscription on the
        #: fresh wire outside the framework's ``watch_ohlcv`` timeout budget.
        self._live_subscription: tuple[str, str] | None = None
        self._watch_symbol_id: int | None = None
        self._pending_bars: deque[OHLCV] = deque()
        self._current_bar: OHLCV | None = None
        self._current_bar_ts: int | None = None
        # Last closed live bar handed to PyneCore. Unlike connection-scoped
        # accumulators this survives reconnect, so the stream never hands on a
        # close at or behind it, whatever the fresh subscription replays.
        self._last_live_closed_bar: OHLCV | None = None
        # Latest spot ``bid`` of the bar in progress. The live trendbar's close
        # lags the spot stream (it is not refreshed on every tick), so the spot
        # bid is the authoritative close. Reset on each rollover.
        self._last_bid: float | None = None
        # Ask-side ``(open, high, low, close)`` accumulated from spot ``ask``
        # quotes for the bar in progress (the bid OHLC comes from the trendbar;
        # the ask is only on the spot stream). Reset on each rollover; ``None``
        # until the first ask tick of the bar.
        self._ask_bar: tuple[float, float, float, float] | None = None

        # --- Broker layer (M2) ---
        #: Symbol-name -> order-sizing / precision rules cache (lazy, populated
        #: on first order for the symbol). See :class:`._SymbolRules`.
        self._symbol_rules: dict[str, '_SymbolRules'] = {}
        #: Reverse of ``_symbols_by_name`` (symbolId -> name), filled alongside
        #: it so the broker state queries can label orders/positions by name.
        self._symbols_by_id: dict[int, str] = {}
        #: ``moneyDigits`` exponent for the authorized account; set by the
        #: startup probe and used to decode balance / commission / PnL.
        self._money_digits: int | None = None
        #: ``depositAssetId`` (balance currency); set by the startup probe.
        self._deposit_asset_id: int | None = None
        #: Demultiplexed event queues, created on :meth:`connect`. The shared
        #: ``wire.events`` queue is drained by a single router task that fans
        #: spot events to ``_spot_events`` (consumed by ``watch_ohlcv``) and
        #: execution events to ``_exec_events`` (consumed by ``watch_orders``).
        self._spot_events: asyncio.Queue | None = None
        self._exec_events: asyncio.Queue | None = None
        #: Engine events delivered by ``watch_orders`` ahead of the event the
        #: message being translated returns and of the next message: the
        #: closing fills an own close took while it was in flight, released
        #: once it was answered (``_ProtectionMixin._release_held_claims``),
        #: and the fee events a translated fill journaled with it beyond the
        #: one it returns.
        self._released_close_events: 'deque[OrderEvent]' = deque()
        #: The fee events the message being translated journaled beyond the
        #: event it returns; moved to ``_released_close_events`` once its
        #: journal writes committed.
        self._fill_fee_events: list[OrderEvent] = []
        #: Releases of held close fills whose journal writes failed, and the
        #: ones judged behind them, in the order they were judged, with the
        #: verdict each was judged by: ``(own close, its claims, cuts)``,
        #: retried before the stream delivers anything else
        #: (``_ProtectionMixin._retry_failed_releases``).
        self._failed_releases: list[tuple[Any, list[Any], list[tuple[Any, float]] | None]] = []
        #: Whether this process took over the fill and commission delivery
        #: records earlier processes of the run left
        #: (``_ProtectionMixin._take_inherited_deliveries``): done once, when
        #: the event stream first starts.
        self._deliveries_inherited = False
        #: Keys of the delivery records earlier processes of the run left, read
        #: before this process writes one (``_ProtectionMixin._inherited_delivery_keys``).
        self._inherited_deliveries: set[str] | None = None
        #: Fill ids whose commission was delivered again once the engine took
        #: the fill (``_ProtectionMixin._settle_deliveries``): at most once
        #: per process.
        self._fees_resent: set[str] = set()
        self._event_router_task: asyncio.Task | None = None
        #: Deal ids already surfaced to ``watch_orders``. A correlated fill the
        #: dispatch path re-injects (``send_request`` consumes the wire copy) and
        #: any uncorrelated PUSH copy of the same fill share a ``dealId``, so this
        #: set keeps the fill from being recorded twice. M2: unbounded (deal ids
        #: are unique and a session's fill volume is modest).
        self._seen_deal_ids: set[int] = set()
        #: Core disappearance state machine (stamp / clear / grace /
        #: dual-signal). Built lazily by
        #: ``_ReconcileMixin._disappearance_tracker`` — construction reads
        #: ``store_ctx``, ``on_unexpected_cancel`` and ``quarantine_sink``,
        #: all injected after ``__init__``.
        self._disappearance: 'DisappearanceTracker | None' = None
        #: Consecutive failed reconcile passes. Rate-limits the transient-
        #: failure warning (the pass runs every ~5 s, so a network outage
        #: would otherwise warn 12×/minute) and lets the recovery line report
        #: how many passes the outage cost. See
        #: ``_EventStreamMixin._run_reconcile_pass``.
        self._reconcile_fail_streak: int = 0
        #: The core rule releasing a parked ``disposition_unknown`` dispatch
        #: the venue never accepted. A conclusive absence rejects only past
        #: the abandon TTL: the order history indexes an order late. See
        #: ``_RecoveryMixin._resolve_parked_dispatches``.
        self._parked_resolver = ParkedDispatchResolver(
            venue="cTrader", log=logger,
            grace_s=_PARKED_DISPATCH_GRACE_S,
            absent_after_s=_UNKNOWN_DISPATCH_TTL_S,
            lookup_interval_s=_PARKED_DISPATCH_LOOKUP_INTERVAL_S,
        )
        #: Event-loop deadline of the reconcile pass in progress, or ``None``
        #: between passes. The snapshot read and the deal-history reads of the
        #: pass are bounded by it, so the pass never holds the ``watch_orders``
        #: PUSH stream past its I/O budget. See
        #: ``_EventStreamMixin._run_reconcile_pass``.
        self._reconcile_pass_deadline: float | None = None
        #: Deal-history evidence per broker ``orderId``, kept across reconcile
        #: passes: a walk the pass budget cut short resumes where it stopped,
        #: and a finished one later reads only the deals since. Pruned to the
        #: live rows each snapshot pass. See ``_ReconcileMixin._find_fill_deal``.
        self._deal_walks: 'dict[int, _DealWalk]' = {}
        #: The ``positionId``s each order whose execution the engine still owes
        #: its book executed into (``RunContext.held_execution_order_ids``), as
        #: the venue's order details named them (the order's deals and its
        #: linked position). Such an order is terminal, so the link never
        #: changes once read. Pruned to the held orders on every read. See
        #: ``_StateMixin._held_entry_links``.
        self._held_order_positions: dict[int, frozenset[int]] = {}
        #: Monotonic time of the last venue read of a held order whose link is
        #: not known yet (no executed deal, or a read that failed), so a read
        #: of the venue position asks the venue again only after
        #: ``_HELD_ORDER_LINK_RECHECK_S``.
        self._held_order_link_read: dict[int, float] = {}
        #: Held orders whose last link read failed: what they executed into is
        #: unknown, so the startup recovery adopts no untracked leg while one
        #: is left (``_RecoveryMixin._recover_untracked_venue_state``).
        self._held_order_link_unread: set[int] = set()
        #: Position ids whose pyramid-sharing was already audit-logged, so the
        #: ``ctrader_position_id_shared`` warning fires once per position per run
        #: rather than per linking entry. See :meth:`_link_position_ref`.
        self._shared_position_logged: set[int] = set()
        #: Pine entry id (``CloseIntent.pine_id``; ``None`` for close_all) per
        #: ``positionId`` this session dispatched a close against — recorded by
        #: ``execute_close`` / ``close_leg``. A close fill's PUSH copy carries
        #: only the venue's own close ``orderId`` (never in the ref index) plus
        #: the ``positionId``; each close's own-close record takes its label
        #: from here when it is sent. When no entry row links the position (a
        #: startup-adopted position closed by this run), ``_resolve_identity``
        #: still attributes a closing fill on it that no own close claims as
        #: a CLOSE leg naming no entry, instead of dropping it as external
        #: activity. Attribution only: whether a closing fill is this run's
        #: own close is decided by :attr:`_own_closes`.
        self._close_dispatch_pine_by_position: dict[int, str | None] = {}
        #: The Pine entry the core settles the close dispatched against a
        #: ``positionId`` against, keyed like
        #: :attr:`_close_dispatch_pine_by_position`. It differs from the close's
        #: label for an engine-made close: a ``partial_trigger`` /
        #: ``marketable_exit`` settles its ``target_entry_id``, a
        #: ``defensive_close`` the entry of the position row it targets, a
        #: ``reversal_close`` no entry. The journal retires a partial close's
        #: quantity from this entry's rows first, as the core does.
        self._close_settle_entry_by_position: dict[int, str | None] = {}
        #: Closes this run sent whose final fill has not been seen yet. See
        #: ``_ProtectionMixin._close_fill_origin``.
        self._own_closes: list['_OwnClose'] = []
        #: Every close the run sent that the venue did not refuse (this
        #: process's and, once loaded, the journalled ones of earlier
        #: processes), for judging closes recovered from the deal history. See
        #: ``_ProtectionMixin._judge_recovered_closes``.
        self._own_close_history: list['_OwnClose'] = []
        #: ``dealId`` of every closing fill the PUSH path attributed to the
        #: run or a recovery judged; never classified again. Independent of the
        #: fill de-dup set, which recovery seeds before booking.
        self._judged_close_deals: set[int] = set()
        #: The journal the earlier processes' close evidence was loaded from.
        self._close_evidence_store: 'RunContext | None' = None
        #: Closing orders whose failed lookup was already warned about.
        self._close_lookup_warned: set[int] = set()
        #: Vanished working orders the venue reported as not found whose
        #: ``vanished_order:<order id>`` quarantine cause this process latched
        #: and has not released yet: their rows wait for the deal history to
        #: decide. See ``_ReconcileMixin._not_found_vanished_verdict``.
        self._vanished_not_found_warned: set[int] = set()
        #: Rows adopted in the run whose order executed more before the fill
        #: that adopted them than their cursor counts: coid -> (monotonic time
        #: of the next deal-history read, the delay after it). See
        #: ``_ReconcileMixin._adoption_read_due``.
        self._adoption_reads: dict[str, tuple[float, float]] = {}
        #: Venue orders this process handed to the engine's held-execution
        #: recovery (:meth:`_hand_over_execution`), logged once each.
        self._execution_holds_requested: set[str] = set()
        #: Manual-close reports waiting for the stream to yield their fill
        #: event (or the reconcile pass that recovered them to end), as
        #: ``(reason, context, client_order_id, exchange_order_id, key)``.
        #: See ``_ProtectionMixin._flush_external_interventions``.
        self._deferred_interventions: list[
            tuple[str, dict, str | None, str | None, str]] = []
        #: Positions with a manual-close report queued and not handled yet:
        #: one report covers every close of the position until the policy ran.
        self._external_close_reported: set[int] = set()
        #: Keys of the manual-close reports queued (by this process, or
        #: replayed from an earlier one) and not handled yet; venue writes wait
        #: for them. See ``_ProtectionMixin.ensure_venue_writes_allowed``.
        self._unhandled_close_reports: set[str] = set()
        #: Recorded origin of every judged closing deal, for replaying a
        #: NETTING position's deals against the bot's share. See
        #: ``_ProtectionMixin._judge_recovered_closes``.
        self._judged_close_origins: 'dict[int, CloseOrigin]' = {}
        #: Own closes with an unknown outcome that took a closing fill, per
        #: position, for a later check of the closing orders. See
        #: ``_ProtectionMixin._flag_ambiguous_claim``.
        self._ambiguous_closes: 'dict[int, _OwnClose]' = {}
        #: Own fills the journal share counts before their event is
        #: translated. See ``_ProtectionMixin._share_bounds``.
        self._share_effects: 'list[_ShareEffect]' = []
        #: Entry dispatches awaiting their answer: client-order-id ->
        #: ``(symbol, signed volume)`` (units, buy positive) that may already
        #: have executed.
        self._entry_dispatches_in_flight: dict[str, tuple[str, float]] = {}
        #: Closes of another party whose verdict waits for the answers of own
        #: entries that were in flight. See
        #: ``_ProtectionMixin._hold_close_verdict``.
        self._held_close_verdicts: 'list[_HeldCloseVerdict]' = []
        #: Every protection level the bot set (or accepted after its own fill)
        #: per guard key in this process, through the guard or outside it,
        #: until the bot holds nothing of the position. See
        #: ``_ProtectionMixin._judge_fired_protection``.
        self._own_protection_levels: 'dict[str, list[ProtectionLevels]]' = {}
        #: The protection the venue last showed per guarded key.
        self._last_venue_protection: 'dict[str, ProtectionLevels]' = {}
        #: Positions the bot left without protection: it cleared the bracket,
        #: or its fill opened the position without one. Also marked on the
        #: position's journal row; see ``_ProtectionMixin._is_bare``.
        self._bare_positions: set[int] = set()
        #: Positions whose protection the bot wrote outside the level guard
        #: (the native fail-safe, a trailing stop without an anchor): never
        #: bare, whatever a stale own fill view shows.
        self._unguarded_protection: set[int] = set()
        #: Protection writes outside the level guard awaiting their answer,
        #: per position.
        self._unguarded_in_flight: dict[int, int] = {}
        #: Positions a protection write outside the level guard landed on in
        #: this process: the venue carries protection the bot wrote, so a
        #: protection firing on them is judged. See
        #: ``_ProtectionMixin._write_unguarded_protection``.
        self._unguarded_baseline: set[int] = set()
        #: Wall-clock time of the latest own protection write of a position,
        #: sent or answered, through the guard or outside it: a reconcile
        #: snapshot read that started earlier may show the position before it.
        self._protection_written_at: dict[int, float] = {}
        #: Positions an own fill of a reconcile pass was booked on whose view
        #: that pass read before an own protection write: the first snapshot
        #: read after the write stands in for it. See
        #: ``_ProtectionMixin._observe_protection_snapshot``.
        self._fill_views_deferred: set[int] = set()
        #: Positions a protection edit was already reported for.
        self._protection_reported: set[int] = set()
        #: Working orders a foreign amend was already reported for.
        self._replaced_reported: set[int] = set()
        #: Own amends of a working entry order awaiting their answer, per
        #: ``orderId``.
        self._own_amends_in_flight: dict[int, int] = {}
        #: The last ``ORDER_REPLACED`` view of a working entry order pushed
        #: while an own amend of it was in flight, judged once the amend is
        #: answered. See ``_ProtectionMixin._judge_replaced_order``.
        self._replaced_during_amend: 'dict[int, OpenApiModelMessages.ProtoOAOrder]' = {}
        #: The attributes (``protection._order_attrs``) of the latest view of
        #: a working entry order the bot judged or got as an answer, per
        #: ``orderId``.
        self._order_attrs_seen: dict[int, list[float | int]] = {}
        #: The attributes of the latest view of a working entry order before
        #: the own amends of it now in flight were sent, per ``orderId``. See
        #: ``_ProtectionMixin._end_own_amend``.
        self._attrs_before_amend: dict[int, list[float | int]] = {}
        #: What the venue's ``tradeData.volume`` of a partly filled order is:
        #: ``'whole'`` or ``'remainder'``; ``None`` until a fill of the bot's
        #: working entry taught it. See
        #: ``_ProtectionMixin._learn_order_volume_semantics``.
        self._order_volume_semantics: str | None = None
        #: Wall-clock time the last own amend of a working entry order was
        #: answered, per ``orderId``: a snapshot read started earlier is not
        #: judged.
        self._own_amend_settled_at: dict[int, float] = {}
        #: Working entry orders a reconcile snapshot showed with terms the bot
        #: never sent: ``(observed terms, consecutive passes)`` per ``orderId``.
        #: See ``_ProtectionMixin._observe_working_order``.
        self._order_terms_watch: dict[int, tuple[tuple, int]] = {}
        #: Working entry orders whose baseline view after the operator resume
        #: this process applies was taken, by this process or by an earlier one
        #: applying the same resume (marked on the order's journal row). See
        #: ``_ProtectionMixin._observe_working_order``.
        self._orders_seen_after_resume: set[int] = set()
        #: Closing orders recovered from the deal history that are a
        #: protection the bot did not set, with what fired, per ``orderId``.
        #: See ``_ProtectionMixin._recovered_protection_origin``.
        self._fired_foreign_orders: dict[int, dict] = {}
        #: Open positions holding less than the bot's share, per position:
        #: ``((venue_cents, share_cents), consecutive_passes)``. See
        #: ``_ReconcileMixin._judge_position_shrinks``.
        self._shrink_watch: dict[int, tuple[tuple[int, int], int]] = {}
        #: ``(position_id, (venue_cents, share_cents))`` shrinks already judged.
        self._shrink_judged: set[tuple[int, tuple[int, int]]] = set()
        #: Wall-clock time the snapshot read started on the first reconcile
        #: pass that showed an open position below the bot's share, per
        #: position, until it holds the share again.
        self._shrink_seen_since: dict[int, float] = {}
        #: Open positions whose confirmed shortfall below the bot's share no
        #: deal explains yet, with the wall-clock time the wait for the close
        #: that explains it ends. See
        #: ``_ReconcileMixin._judge_position_shrinks``.
        self._unexplained_shrinks: dict[int, float] = {}
        #: Per position in :attr:`_unexplained_shrinks`: the venue time (ms) up
        #: to which earlier passes had retired the position's closes when the
        #: wait began (:attr:`_closes_covered_until` before the wait's own
        #: passes moved it). A close executed before it is one an earlier pass
        #: retired already, never the one the wait is for.
        self._shrink_covered_from: dict[int, int] = {}
        #: Open positions of the latest reconcile snapshot by ``positionId``
        #: (``None`` before the first), the venue view the engine's position
        #: check read. See ``_ReconcileMixin.fill_recovery_pending``.
        self._snapshot_open_positions: (
            'dict[int, OpenApiModelMessages.ProtoOAPosition] | None') = None
        #: Wall-clock time the latest reconcile snapshot read started (``None``
        #: before the first): the startup adoption baseline covers the closes
        #: it retires up to it. See ``_StateMixin._apply_adoption_baseline``.
        self._snapshot_read_started_at: float | None = None
        #: Venue time (ms) up to which a reconcile pass retired a position's
        #: closes from the journal without an event of theirs, per position: a
        #: closing-fill push executed earlier is a late copy of one of them.
        #: See ``_ReconcileMixin._cover_closes``.
        self._closes_covered_until: dict[int, int] = {}
        #: Venue time (ms) up to which an operator resume accepted a position's
        #: closes as the venue showed them, per position: a judgment of the
        #: position's history never reports a close executed earlier. See
        #: ``_ReconcileMixin._cover_closes``.
        self._resume_accepted_until: dict[int, int] = {}
        #: Venue time span (ms, ``[start, end)``) per open position around the
        #: snapshot read whose unexplained shortfall a wait's expiry retired:
        #: a close executed in it may be one the expiry retired or one the
        #: snapshot did not hold yet. See
        #: ``_ReconcileMixin._cover_unexplained_retirement``.
        self._expiry_overlaps: dict[int, tuple[int, int]] = {}
        #: The close coverage of each position last journalled (by this
        #: process, or taken over from an earlier one), so an unchanged state
        #: is not journalled again. See
        #: ``_ReconcileMixin._journal_close_coverage``.
        self._coverage_journalled: dict[int, dict] = {}
        #: Positions a restart found shrunk below the journal share whose
        #: deals are not judged yet: this process's finding and those an
        #: earlier process of the run journalled and never judged. See
        #: ``_ReconcileMixin._judge_position_shrinks``.
        self._startup_shrinks: 'dict[int, _StartupShrink]' = {}
        #: Positions whose rows an operator resume marked at this start: a
        #: shortfall the first settled reconcile pass finds on one is the
        #: venue the operator accepted. See
        #: ``_ReconcileMixin._judge_position_shrinks``.
        self._resume_accepted_positions: set[int] = set()
        #: Protection level guard and the journal it was built on. Built
        #: lazily by ``_ProtectionMixin._protection_guard`` — ``store_ctx`` is
        #: injected after ``__init__``.
        self._level_guard: 'ProtectionLevelGuard | None' = None
        self._level_guard_store: 'RunContext | None' = None
        #: Guard keys holding a baseline the venue confirmed or the bot
        #: adopted, as opposed to only unanswered writes. See
        #: ``_ProtectionMixin._write_protection``.
        self._protection_baselined: set[str] = set()
        #: Protection writes awaiting their answer, per guard key.
        self._protection_in_flight: dict[str, int] = {}
        #: One-shot guard for the startup adoption baseline. The engine's startup
        #: ``reconcile`` adopts the broker net position deal-independently; the
        #: FIRST ``get_position`` / ``fetch_raw_positions`` call (which IS that
        #: adoption call) silently advances each live row's ``filled_qty`` cursor
        #: to what the adopted snapshot already reflects, so a post-restart fill
        #: is never re-emitted on top of the adopted size. See
        #: ``_StateMixin._apply_adoption_baseline``.
        self._adoption_baselined: bool = False
        #: Venue time (ms) of the last change of every open position in the
        #: snapshot the engine's startup adoption booked, by ``positionId``: a
        #: deal on the position executed no later than that is part of the
        #: adopted size. See ``_RecoveryMixin._take_over_adopted_leg``.
        self._adoption_position_ts: dict[int, int] = {}
        #: Serializes mid-session account re-authorization. cTrader can drop
        #: this channel's account session while the socket stays up (another
        #: connection claimed the account, a server-side recycle). Every
        #: operational coroutine runs on ONE broker event loop, so concurrent
        #: dispatch / state-query / reconcile-pass calls could each observe the
        #: loss and each re-send ``ProtoOAAccountAuthReq``; this lock plus the
        #: generation counter collapse that into a single re-auth. Built here
        #: (sync, off-loop); ``asyncio.Lock`` binds to the running loop on first
        #: await, always the broker loop.
        self._reauth_lock = asyncio.Lock()
        #: Bumped on every successful re-auth. A caller captures it before
        #: awaiting the lock; if it changed once the lock is held, another
        #: caller already re-won the session and this one skips its own re-auth.
        self._reauth_generation: int = 0
        #: Background task for an event-triggered (proactive) re-auth, so the
        #: event router never blocks on the handshake; one in flight at a time.
        self._reauth_task: asyncio.Task | None = None
        #: Local order-write deadline after a definitive cTrader rate-limit
        #: rejection. It survives transport reconnects, so reconnecting cannot
        #: bypass the venue-requested quiet interval.
        self._order_rate_limit_until: float = 0.0

    # --- credentials --------------------------------------------------------

    def _credentials(self) -> tuple[str, str]:
        """Return the OAuth application id/secret, or fail with a clear hint.

        :return: ``(client_id, client_secret)``.
        :raises CTraderAuthError: If either is missing from the config.
        """
        client_id = str(getattr(self.config, 'client_id', '') or '')
        client_secret = str(getattr(self.config, 'client_secret', '') or '')
        if not client_id or not client_secret:
            raise auth.CTraderAuthError(
                "MISSING_CREDENTIALS",
                "set client_id/client_secret in config/plugins/ctrader.toml",
            )
        if not self._tokens.access_token and not self._tokens.refresh_token:
            raise auth.CTraderAuthError(
                "MISSING_TOKEN",
                "no access/refresh token; run `pyne ctrader auth` first",
            )
        return client_id, client_secret

    # --- wire + authentication primitives -----------------------------------

    def _make_wire(self) -> WireClient:
        """Build a wire client for the configured demo/live host."""
        return WireClient(*helpers.protobuf_endpoint(
            self._demo, self._host_override, self._port_override,
        ))

    @staticmethod
    async def _wait_rate_limit_retry(seconds: float) -> None:
        """Wait for one venue-requested retry interval without polling or sleep."""
        loop = asyncio.get_running_loop()
        elapsed = loop.create_future()
        handle = loop.call_later(max(0.0, seconds), elapsed.set_result, None)
        try:
            await elapsed
        finally:
            handle.cancel()

    async def _retry_rate_limited(
        self,
        call: Callable[[], Coroutine[Any, Any, _ResultT]],
        *,
        context: str,
        attempts: int = _RATE_LIMIT_REQUEST_ATTEMPTS,
        budget_seconds: float = _RATE_LIMIT_RETRY_BUDGET_SECONDS,
    ) -> _ResultT:
        """Retry one idempotent request after a definitive payload throttle.

        Retries stay on the same wire and preserve the authenticated session.
        Each wait is the larger of the venue-provided ``retryAfter`` and a
        geometric backoff grown from the fallback (capped per wait), so a
        drained rolling quota is sat out instead of being hammered with the
        venue's per-request pacing hint. Both the attempt count and total timer
        budget are bounded.

        :param call: Coroutine factory that re-sends the same safe request.
        :param context: Diagnostic name for the request group.
        :param attempts: Bound on the number of attempts.
        :param budget_seconds: Bound on the total time spent waiting.
        :return: The successful response.
        """
        loop = asyncio.get_running_loop()
        deadline = loop.time() + budget_seconds
        for attempt in range(attempts):
            try:
                return await call()
            except CTraderProtocolError as exc:
                if not is_rate_limited(exc.error_code):
                    raise
                backoff = min(
                    _RATE_LIMIT_FALLBACK_SECONDS * 2.0 ** attempt,
                    _RATE_LIMIT_BACKOFF_CAP_SECONDS,
                )
                venue_hint = (
                    0.0 if exc.retry_after is None
                    else max(0.0, exc.retry_after)
                )
                delay = max(backoff, venue_hint)
                remaining = deadline - loop.time()
                if attempt + 1 >= attempts or delay > remaining:
                    raise
                logger.warning(
                    "cTrader %s was rate-limited; retrying on the same session "
                    "in %.0fs",
                    context, delay,
                )
                await self._wait_rate_limit_retry(delay)
        raise AssertionError("rate-limit retry loop did not terminate")

    async def _token_call(
            self, wire: WireClient,
            call: Callable[[str], Coroutine[Any, Any, Message]],
    ) -> Message:
        """Run an access-token-scoped request, refreshing once on failure.

        The expired-token error arrives as a server-defined ``errorCode`` string
        (not a typed enum), so non-rate-limit protocol errors retain the existing
        refresh-once behavior. Payload throttles instead wait and retry the same
        request on the same wire without rotating a valid token.

        :param wire: A connected, application-authenticated client.
        :param call: Builds the coroutine for one attempt, given the access token.
        :return: The successful response.
        """
        try:
            return await self._retry_rate_limited(
                lambda: call(self._tokens.access_token),
                context="token-scoped request",
            )
        except CTraderProtocolError as exc:
            if is_rate_limited(exc.error_code) or not self._tokens.refresh_token:
                raise
            logger.debug("cTrader token-scoped request failed; refreshing on socket")
            await self._refresh_and_persist(wire)
            return await self._retry_rate_limited(
                lambda: call(self._tokens.access_token),
                context="token-scoped request after refresh",
            )

    async def _app_auth(self, wire: WireClient) -> None:
        """Send the application-auth request on a freshly connected socket."""
        client_id, client_secret = self._credentials()
        request = OpenApiMessages.ProtoOAApplicationAuthReq(
            clientId=client_id,
            clientSecret=client_secret,
        )
        await self._retry_rate_limited(
            lambda: wire.send_request(request),
            context="application authentication",
        )

    async def _get_accounts(self, wire: WireClient) -> list[OpenApiModelMessages.ProtoOACtidTraderAccount]:
        """List the trading accounts the access token grants (refresh-aware)."""

        async def call(token: str) -> Message:
            return await wire.send_request(
                OpenApiMessages.ProtoOAGetAccountListByAccessTokenReq(accessToken=token)
            )

        account_list = cast(
            OpenApiMessages.ProtoOAGetAccountListByAccessTokenRes,
            await self._token_call(wire, call),
        )
        return list(account_list.ctidTraderAccount)

    async def _account_auth(self, wire: WireClient, account_id: int) -> None:
        """Authorize one trading account on the channel (refresh-aware).

        cTrader rejects a second auth of the same account on one channel
        (``ALREADY_LOGGED_IN``), so each account must be authorized exactly once.

        :param wire: A connected, application-authenticated client.
        :param account_id: The ``ctidTraderAccountId`` to authorize.
        """

        async def call(token: str) -> Message:
            return await wire.send_request(
                OpenApiMessages.ProtoOAAccountAuthReq(ctidTraderAccountId=account_id, accessToken=token)
            )

        await self._token_call(wire, call)

    # --- mid-session account re-authorization recovery ----------------------

    async def _send_account_auth(self, wire: WireClient) -> None:
        """Re-send ``ProtoOAAccountAuthReq`` for the resolved live account.

        ``ALREADY_LOGGED_IN`` means the channel already holds this account's
        session (it was re-won, or never lost from the wire's view) — a success,
        not a failure. Any other protocol error propagates.

        :param wire: The live, application-authenticated connection.
        """
        request = OpenApiMessages.ProtoOAAccountAuthReq(
            ctidTraderAccountId=self._live_account_id,
            accessToken=self._tokens.access_token,
        )
        try:
            await self._retry_rate_limited(
                lambda: wire.send_request(request),
                context="account re-authorization",
            )
        except CTraderProtocolError as exc:
            if exc.error_code == 'ALREADY_LOGGED_IN':
                return
            raise

    async def _refresh_and_persist(self, wire: WireClient) -> None:
        """Refresh the access token on the socket and persist the rotated pair.

        A refresh rotates the refresh token, and every process sharing the
        session file (another bot on an account of the same grant, a ``pyne
        data`` download) holds the pair it loaded. The whole
        read-check-refresh-save sequence therefore runs under the
        cross-process session lock: when the stored pair is not the one this
        process last loaded, saved or uses, another process already refreshed
        it, and that pair is adopted instead of refreshing again with a token
        the venue may no longer accept (:meth:`_adopt_rotated_session`).

        Shielded from the recovery budget's cancellation: the outer
        :data:`_REAUTH_TIMEOUT` (20s) is shorter than the wire request timeout
        (:data:`~pynecore_ctrader.helpers.REQUEST_TIMEOUT`, 30s), so an unshielded
        refresh could be cancelled mid-flight after its
        ``ProtoOARefreshTokenReq`` was sent. If the response then arrives carrying
        a *rotated* refresh token, dropping it would leave the on-disk refresh
        token stale and break every later auth until a manual re-consent. The
        shield lets the in-flight refresh finish and assign+save the rotated pair
        even when the budget cancels the surrounding re-auth; the refresh stays
        bounded by the wire's own request timeout, so the shield cannot run
        unbounded and re-wedge the lock.

        :param wire: The live, application-authenticated connection.
        """

        async def refresh() -> None:
            lock = await self._acquire_session_lock()
            try:
                if self._adopt_rotated_session():
                    return
                self._tokens = await auth.refresh_via_socket(wire, self._tokens.refresh_token)
                session.save_session(self._tokens, demo=self._demo)
                self._session_pair = (self._tokens.access_token, self._tokens.refresh_token)
            finally:
                lock.release()

        task = asyncio.ensure_future(refresh())
        # When the await below completes normally its result/exception is already
        # retrieved by that frame. When the budget cancels it, the task keeps
        # running detached to persist a rotated token; this callback retrieves a
        # late detached failure so it does not surface as an unhandled-task
        # warning (the next operational request re-drives recovery anyway).
        task.add_done_callback(lambda t: t.cancelled() or t.exception())
        await asyncio.shield(task)

    @staticmethod
    async def _acquire_session_lock() -> session.SessionLock:
        """Take the cross-process session lock without blocking the event loop.

        The blocking acquire runs on a worker thread. If the waiting coroutine
        is cancelled, a lock the thread still obtains is released as soon as
        it is held.
        """
        pending = _SESSION_LOCK_EXECUTOR.submit(session.acquire_session_lock)
        try:
            return await asyncio.wrap_future(pending)
        except asyncio.CancelledError:
            pending.add_done_callback(_release_abandoned_session_lock)
            raise

    def _adopt_rotated_session(self) -> bool:
        """Adopt a token pair another process refreshed since this one loaded it.

        Called under the session lock. Another process refreshed when the
        stored pair differs from the one this process last loaded from or
        saved to the file — its refresh token, or, should the venue hand back
        the same refresh token, its access token. A refresh of this process
        would then only invalidate the other's session, and the other's
        refresh this one's again. The pair this process uses is not the
        reference: after a refresh whose save failed it is newer than the
        file, and the stale stored pair must not replace it.

        :return: ``True`` when the stored pair was adopted; a refresh is then
            unnecessary.
        """
        stored = session.load_session(demo=self._demo)
        if stored is None or not stored.refresh_token:
            return False
        if (stored.access_token, stored.refresh_token) == self._session_pair:
            return False
        self._tokens = stored
        self._session_pair = (stored.access_token, stored.refresh_token)
        logger.info(
            "cTrader: another process refreshed the OAuth token pair; using the stored pair "
            "instead of refreshing again")
        return True

    async def _reauth_account(
            self, *, force_refresh: bool = False, reauth_app: bool = False,
            seen_generation: int | None = None,
    ) -> None:
        """Re-win the account session on the LIVE wire (mid-session recovery).

        Targets the already-resolved :attr:`_live_account_id` with a direct
        ``ProtoOAAccountAuthReq`` — NOT :meth:`_full_handshake`, which would
        re-enumerate accounts and could mutate the plugin identity. The access
        token is kept (it is usually still valid); a token refresh is a fallback
        used only when ``force_refresh`` is set (a token-invalidated push) or the
        re-auth itself reports a token error. When the loss is an APPLICATION
        (client) channel loss, the application is re-authenticated first
        (``reauth_app``, or on demand if the account auth reports a client
        error) — an account cannot be authorized on a de-authenticated client.

        Serialized by :attr:`_reauth_lock`; the generation check collapses a
        burst of concurrent callers into one re-auth: a caller that observed the
        loss passes the generation it saw, and skips its own re-auth if another
        caller already bumped it.

        :param force_refresh: Refresh the access token before re-authorizing.
        :param reauth_app: Re-send ``ProtoOAApplicationAuthReq`` first (client
            channel loss).
        :param seen_generation: The :attr:`_reauth_generation` the caller saw
            before awaiting; ``None`` to always attempt (proactive path).
        :raises CTraderConnectionError: If the live connection is gone.
        :raises CTraderProtocolError: If the re-auth (and its fallbacks) fails.
        """
        async with self._reauth_lock:
            if seen_generation is not None and seen_generation != self._reauth_generation:
                # Another caller already re-won the session since the loss was seen.
                return
            wire = self._wire
            if wire is None or self._live_account_id is None:
                raise CTraderConnectionError("live connection not established")
            if reauth_app:
                await self._app_auth(wire)
            if force_refresh and self._tokens.refresh_token:
                try:
                    await self._refresh_and_persist(wire)
                except CTraderProtocolError as exc:
                    # ``ProtoOARefreshTokenReq`` needs an application-authenticated
                    # socket. A token-invalid loss can coincide with the client
                    # channel also being de-authenticated (or it goes between the
                    # push and this re-auth), so the refresh itself is rejected as
                    # a client-auth loss. Re-authenticate the application once,
                    # then refresh — otherwise this would surface as a needless
                    # ``ExchangeConnectionError`` (heavy full reconnect) for a loss
                    # the in-place re-auth can restore.
                    if not reauth_app and is_client_auth_lost(exc.error_code):
                        reauth_app = True
                        await self._app_auth(wire)
                        await self._refresh_and_persist(wire)
                    else:
                        raise
            try:
                await self._send_account_auth(wire)
            except CTraderProtocolError as exc:
                # The account auth itself reports the token is invalid: refresh
                # once on the socket and re-auth with the fresh token.
                if (not force_refresh and self._tokens.refresh_token
                        and is_token_invalid(exc.error_code)):
                    await self._refresh_and_persist(wire)
                    await self._send_account_auth(wire)
                # The account auth is rejected because the application channel is
                # de-authenticated: re-authenticate the application, then re-auth.
                elif not reauth_app and is_client_auth_lost(exc.error_code):
                    await self._app_auth(wire)
                    await self._send_account_auth(wire)
                else:
                    raise
            self._reauth_generation += 1
            logger.info("cTrader account re-authorized on the live connection")

    async def _recover_account_session(
            self, exc: CTraderProtocolError, seen_generation: int,
    ) -> None:
        """Re-win the account session after an auth-loss error, or surface it.

        On failure — or if the recovery overruns :data:`_REAUTH_TIMEOUT` — the
        loss is raised as the recoverable :class:`ExchangeConnectionError` so the
        engine's reconnect/reconcile path takes over rather than a raw protocol
        error crashing the run. The bounded wait cancels a stalled recovery so it
        releases :attr:`_reauth_lock` (preventing a lock-cascade stall) instead
        of holding it indefinitely. The caller retries its (idempotent) request
        once this returns normally; for an order write the original send was a
        definitive rejection (nothing executed), so surfacing the loss here
        without the retry is safe — the next bar re-dispatches.

        :param exc: The auth-loss protocol error that triggered recovery.
        :param seen_generation: The :attr:`_reauth_generation` the caller read
            BEFORE issuing the request that lost the session — passed through to
            :meth:`_reauth_account` for single-flight coalescing. Captured at
            issue time (not here) so a request whose auth-loss arrives late, after
            a concurrent caller already re-won the session and bumped the
            generation, still observes the stale value and coalesces instead of
            launching a redundant second recovery.
        :raises ExchangeConnectionError: If the session could not be re-won.
        """
        try:
            await asyncio.wait_for(
                self._reauth_account(
                    force_refresh=is_token_invalid(exc.error_code),
                    reauth_app=is_client_auth_lost(exc.error_code),
                    seen_generation=seen_generation,
                ),
                timeout=_REAUTH_TIMEOUT,
            )
        except (CTraderProtocolError, CTraderConnectionError, CTraderTimeoutError,
                asyncio.TimeoutError) as reauth_exc:
            await self._drop_live_wire_after_failed_reauth()
            raise ExchangeConnectionError(
                "cTrader account authorization was lost and could not be restored"
            ) from reauth_exc

    async def _drop_live_wire_after_failed_reauth(self) -> None:
        """Take the live socket down so the transport reconnect starts now.

        A failed in-place re-auth leaves a socket that is writable but useless:
        cTrader answers every account request with the auth loss (measured live:
        a pushed account-disconnect followed by ``UNKNOWN_ERROR: No pooled
        connection to main server``). :attr:`is_connected` sees only the
        transport, so the runner would notice through the feed-staleness
        watchdog minutes later — with position reads unusable past the engine's
        grace the whole time. Closing the socket flips :attr:`is_connected`, and
        the runner's reconnect re-authenticates from scratch right away. A socket
        that is already down needs nothing.
        """
        wire = self._wire
        if wire is None or not wire.is_connected:
            return
        await wire.disconnect()

    @staticmethod
    def _account_auth_loss(message: Message) -> CTraderProtocolError | None:
        """Return the auth-loss error a *successful* response actually carries.

        An account de-auth on an order WRITE is not always raised as a
        ``ProtoOAErrorRes`` (which :meth:`WireClient.send_request` maps to
        :class:`CTraderProtocolError`): cTrader answers the failed
        ``ProtoOANewOrderReq`` with a *correlated* reject — either a
        ``ProtoOAOrderErrorEvent`` or a ``ProtoOAExecutionEvent`` with
        ``executionType == ORDER_REJECTED`` / a set ``errorCode`` — whose code is
        the loss (``ACCOUNT_NOT_AUTHORIZED`` / ``CH_CLIENT_NOT_AUTHENTICATED``).
        Either comes back as the request's normal return value, so without this
        check it would skip recovery and be mapped to a permanent reject —
        dropping a live order the session could re-win. Normalize it into the
        same :class:`CTraderProtocolError` the recovery path keys on (the reject
        is definitive, so a re-send after re-auth cannot duplicate).

        :param message: A response returned (not raised) by ``send_request``.
        :return: The synthesized protocol error, or ``None`` if not an auth loss.
        """
        if isinstance(message, OpenApiMessages.ProtoOAOrderErrorEvent):
            error_code, description = message.errorCode, message.description
        elif isinstance(message, OpenApiMessages.ProtoOAExecutionEvent) and message.errorCode:
            error_code, description = message.errorCode, ""
        else:
            return None
        if not is_account_auth_lost(error_code, description):
            return None
        return CTraderProtocolError(error_code, description)

    async def _account_request(self, req: Message) -> Message:
        """Send an account-scoped request, parking a transient connection loss.

        Wraps :meth:`_account_request_raw` (mid-session de-auth re-auth + single
        retry), retries definitive payload throttles on the same authenticated
        wire, and translates a wire-level connection loss / timeout into the
        recoverable :class:`ExchangeConnectionError` the engine parks. A net drop
        during the per-bar broker sync — the reconcile / balance reads and the
        symbol-rule / open-position prefetch — then retries on the next bar
        instead of crashing the run with a raw ``CTraderConnectionError``
        (including its :class:`CTraderRequestSentConnectionError` subclass).

        The order-SEND path calls :meth:`_account_request_raw` directly: it must
        see the raw ``CTraderTimeoutError`` / ``CTraderRequestSentConnectionError``
        to classify an ambiguous post-write drop as disposition-unknown — a
        blanket ``ExchangeConnectionError`` here would let the engine retry and
        duplicate an order cTrader may already hold. Reads are idempotent, so the
        conversion carries no such ambiguity.

        :param req: The request message; re-sent unchanged on retry.
        :return: The successful response.
        :raises ExchangeConnectionError: On an unrecovered connection loss.
        :raises ExchangeRateLimitError: When cTrader asks the caller to back off.
        """
        try:
            return await self._retry_rate_limited(
                lambda: self._account_request_raw(req),
                context=type(req).__name__,
            )
        except CTraderProtocolError as exc:
            mapped = map_protocol_error(exc)
            if isinstance(mapped, ExchangeRateLimitError):
                raise mapped from exc
            raise
        except (CTraderConnectionError, CTraderTimeoutError) as exc:
            raise ExchangeConnectionError(str(exc) or "connection lost") from exc

    async def _account_request_raw(self, req: Message) -> Message:
        """Send an account-scoped request, recovering from a mid-session de-auth.

        On an "account not authorized" error the socket is still up (only this
        channel's account session was dropped), so the session is re-won on the
        same wire and the request is retried once. A failed recovery surfaces as
        :class:`ExchangeConnectionError`, never a raw protocol error.

        A wire-level connection loss / timeout is propagated raw (NOT mapped to
        ``ExchangeConnectionError``) so the order-send path can classify a
        post-write drop as disposition-unknown; read / prefetch callers go
        through the converting :meth:`_account_request` instead.

        The loss arrives two ways and both are recovered: as a raised
        :class:`CTraderProtocolError` (an error RESPONSE), or — for an order
        write — as a correlated ``ProtoOAOrderErrorEvent`` *returned* by
        ``send_request`` (see :meth:`_account_auth_loss`).

        The request is re-sent verbatim, so use this ONLY for requests that are
        safe to repeat: idempotent reads, and order WRITES whose auth-loss was a
        definitive server *rejection* (an error response proves nothing
        executed, so re-sending the same ``client_order_id`` cannot duplicate).

        A request that changes an order or a position
        (:data:`~pynecore_ctrader.wire.ORDER_WRITE_REQUESTS`) is gated by its
        type, not by its caller: the venue-write gate
        (:meth:`ensure_venue_writes_allowed`) runs inside the wire's send lock,
        right before EVERY physical write, the re-send included, because an
        external-intervention quarantine can latch while the request waits for
        the send lock or for the session recovery.

        :param req: The request message; re-sent unchanged on retry.
        :return: The successful response.
        :raises ExchangeConnectionError: If the session could not be re-won.
        :raises VenueWritesQuarantinedError: When the request is an order write
            and the venue-write quarantine is latched before a send; that send
            is not made.
        """
        wire = self._wire
        if wire is None:
            raise CTraderConnectionError("live connection not established")
        write_gate = (
            functools.partial(self.ensure_venue_writes_allowed, f"cTrader {type(req).__name__}")
            if isinstance(req, ORDER_WRITE_REQUESTS) else None)
        # Capture the re-auth generation BEFORE issuing the request: if this send
        # loses the session and its rejection arrives late — after a concurrent
        # caller already re-won the session and bumped the generation — recovery
        # must still see this pre-send value so it coalesces into the completed
        # re-auth rather than launching a redundant second one (which, on a
        # client-channel loss, would re-app-auth an already-authenticated channel).
        seen_generation = self._reauth_generation
        try:
            response = await wire.send_request(req, write_gate=write_gate)
            loss = self._account_auth_loss(response)
            if loss is None:
                return response
            exc = loss
        except CTraderProtocolError as protocol_exc:
            if not is_account_auth_lost(protocol_exc.error_code, protocol_exc.description):
                raise
            exc = protocol_exc
        await self._recover_account_session(exc, seen_generation)
        wire = self._wire
        if wire is None:
            raise ExchangeConnectionError(
                "cTrader live connection not established") from exc
        try:
            response = await wire.send_request(req, write_gate=write_gate)
        except CTraderProtocolError as retry_exc:
            # The session was re-won, but the re-sent request hit a fresh
            # auth-loss — the very condition being handled (another
            # connection / server recycle) can recur immediately. Surface it
            # as the recoverable connection error the engine parks, never a
            # raw protocol error that crashes the run. Non-auth protocol
            # errors (a genuine reject) still propagate to the caller's map.
            if is_account_auth_lost(retry_exc.error_code, retry_exc.description):
                raise ExchangeConnectionError(
                    "cTrader account authorization could not be restored"
                ) from retry_exc
            raise
        # A retry that comes back as another correlated auth-loss order event
        # (not raised) is the same recurring loss — surface it as recoverable.
        if self._account_auth_loss(response) is not None:
            raise ExchangeConnectionError(
                "cTrader account authorization could not be restored") from exc
        return response

    def _schedule_reauth(self, *, force_refresh: bool, reauth_app: bool = False) -> None:
        """Proactively re-win the account session off a server de-auth push.

        Runs as a background task so the event router never blocks on the
        handshake, and coalesces a burst of pushes into one in-flight re-auth.
        A failed re-auth is logged and drops the live socket, so the transport
        reconnect re-authenticates from scratch
        (:meth:`_drop_live_wire_after_failed_reauth`).

        :param force_refresh: Refresh the token first (token-invalidated push).
        :param reauth_app: Re-authenticate the application channel first
            (client-disconnect push — all account sessions are terminated).
        """
        if self._reauth_task is not None and not self._reauth_task.done():
            return
        self._reauth_task = asyncio.create_task(
            self._proactive_reauth(force_refresh=force_refresh, reauth_app=reauth_app),
            name="ctrader-reauth",
        )

    async def _proactive_reauth(self, *, force_refresh: bool, reauth_app: bool = False) -> None:
        """Background re-auth body: never raises to the router.

        Bounded by :data:`_REAUTH_TIMEOUT` for the same reason the reactive path
        is: this task holds :attr:`_reauth_lock` while it runs, and a slow cTrader
        (app auth / token refresh / account auth round-trips, each up to the wire
        request timeout) would otherwise wedge the lock far beyond the recovery
        budget — stalling every foreground :meth:`_account_request` that hits an
        auth loss and waits on the same lock, so they keep parking even though the
        socket is up. An overrun is cancelled (releasing the lock) and logged, and
        the live socket is dropped like any other failed re-auth.
        """
        try:
            await asyncio.wait_for(
                self._reauth_account(force_refresh=force_refresh, reauth_app=reauth_app),
                timeout=_REAUTH_TIMEOUT,
            )
        except (CTraderProtocolError, CTraderConnectionError, CTraderTimeoutError,
                asyncio.TimeoutError, OSError) as exc:
            logger.warning(
                "cTrader proactive re-authorization failed (%s); dropping the live "
                "connection so the transport reconnect re-authenticates from scratch",
                exc,
            )
            await self._drop_live_wire_after_failed_reauth()

    async def _broker_name(self, wire: WireClient, account_id: int) -> str:
        """Fetch the broker whitelabel slug for an authorized account.

        ``ProtoOATrader.brokerName`` is the short, space-free broker identifier
        (e.g. ``pepperstoneuk``) — unlike ``brokerTitleShort`` which is a readable
        UI title (e.g. ``Pepperstone - Europe``). The account must already be
        authorized via :meth:`_account_auth`.

        :param wire: A connected client with ``account_id`` authorized.
        :param account_id: The authorized account's ``ctidTraderAccountId``.
        :return: The broker slug (possibly empty if the broker set none).
        """
        request = OpenApiMessages.ProtoOATraderReq(
            ctidTraderAccountId=account_id,
        )
        response = cast(
            OpenApiMessages.ProtoOATraderRes,
            await self._retry_rate_limited(
                lambda: wire.send_request(request),
                context="broker-name read",
            ),
        )
        return response.trader.brokerName

    async def _resolve_account(
            self, wire: WireClient, accounts: list[OpenApiModelMessages.ProtoOACtidTraderAccount]
    ) -> int:
        """Authorize and return the ``ctidTraderAccountId`` to trade on.

        Resolution order: an explicit config ``account_id`` wins; otherwise the
        broker slug from the provider string selects it; otherwise the sole
        account of the right kind is used. The pool is first filtered to the
        host's kind (demo accounts on the demo host, live on live).

        Broker matching is on the short ``brokerName`` slug (e.g. ``pepperstoneuk``),
        which lives on ``ProtoOATrader`` and so requires authorizing each candidate
        account before it can be read. The chosen account is left authorized.

        :param wire: A connected, application-authenticated client.
        :param accounts: The accounts the access token grants.
        :return: The selected (and authorized) account id.
        :raises CTraderAuthError: If the choice is empty or ambiguous.
        """
        pool = self._grant_pool(accounts)
        kind = self._account_kind()
        if not pool:
            raise auth.CTraderAuthError(
                "NO_TRADING_ACCOUNTS", f"the access token grants no {kind} accounts"
            )
        if self._account_selector is not None:
            if any(a.ctidTraderAccountId == self._account_selector for a in pool):
                await self._account_auth(wire, self._account_selector)
                return self._account_selector
            raise auth.CTraderAuthError(
                "ACCOUNT_NOT_FOUND",
                f"account_id {self._account_selector} is not among the {kind} accounts",
            )
        if self._broker_title:
            target = self._broker_title.lower()
            matches: list[int] = []
            names: dict[int, str] = {}
            for a in pool:
                await self._account_auth(wire, a.ctidTraderAccountId)
                name = await self._broker_name(wire, a.ctidTraderAccountId)
                names[a.ctidTraderAccountId] = name
                if name.lower() == target:
                    matches.append(a.ctidTraderAccountId)
            if not matches:
                available = ", ".join(sorted({n for n in names.values() if n}))
                raise auth.CTraderAuthError(
                    "BROKER_NOT_FOUND",
                    f"broker '{self._broker_title}' not found; available: {available}",
                )
            if len(matches) > 1:
                ids = ", ".join(str(i) for i in matches)
                raise auth.CTraderAuthError(
                    "ACCOUNT_AMBIGUOUS",
                    f"broker '{self._broker_title}' has multiple accounts; set account_id: {ids}",
                )
            return matches[0]
        if len(pool) > 1:
            ids = ", ".join(str(a.ctidTraderAccountId) for a in pool)
            raise auth.CTraderAuthError(
                "ACCOUNT_AMBIGUOUS",
                f"multiple {kind} accounts; set account_id or name a broker: {ids}",
            )
        await self._account_auth(wire, pool[0].ctidTraderAccountId)
        return pool[0].ctidTraderAccountId

    async def _full_handshake(self, wire: WireClient) -> int:
        """Run app-auth, then resolve and authorize the account; return its id.

        Also latches the plugin-qualified ``BrokerPlugin.account_id`` identity
        from the resolved account. This runs on BOTH the one-shot data path
        (``_authed_session``, driven by the historical warmup) and the
        persistent live :meth:`connect`, so the unified broker storage already
        sees the real account id when ``BrokerStore.open_run`` builds the
        ``RunIdentity`` — before the live connection opens. Without it the
        warmup-only path would leave the inherited ``"default"`` fallback and
        two accounts on the same script/symbol/timeframe would share run state.
        """
        await self._app_auth(wire)
        accounts = await self._get_accounts(wire)
        if not self._grant_pool(accounts):
            accounts = await self._relist_after_refresh(wire)
        account_id = await self._resolve_account(wire, accounts)
        env = 'demo' if self._demo else 'live'
        self._account_id = f"ctrader-{env}-{account_id}"
        return account_id

    def _account_kind(self) -> str:
        """The account kind this host serves: ``"demo"`` or ``"live"``."""
        return "demo" if self._demo else "live"

    def _grant_pool(
            self, accounts: list[OpenApiModelMessages.ProtoOACtidTraderAccount]
    ) -> list[OpenApiModelMessages.ProtoOACtidTraderAccount]:
        """Filter the token's account list to the kind this host trades."""
        want_live = not self._demo
        return [a for a in accounts if a.isLive == want_live]

    async def _relist_after_refresh(
            self, wire: WireClient
    ) -> list[OpenApiModelMessages.ProtoOACtidTraderAccount]:
        """Re-enumerate accounts on a fresh access token after an empty listing.

        The account-list request answers a token the venue no longer serves
        with an EMPTY list, not an error, so the refresh-on-error path of
        :meth:`_token_call` never triggers for it. An empty list therefore has
        two very different causes that only a refresh can tell apart:

        - the token pair is intact and the venue's account service merely did
          not serve the grant (observed live: a 40+ minute window where a token
          that traded fine minutes earlier — and listed the account again the
          next day — enumerated nothing) — a transient to wait out;
        - the consent was revoked or the account removed — permanent.

        A successful ``ProtoOARefreshTokenReq`` proves the grant is intact, so
        a still-empty listing afterwards is classified as the retryable
        :class:`~pynecore_ctrader.auth.CTraderAccountsUnavailableError`; a
        rejected refresh is the permanent case and surfaces as the
        user-actionable ``NO_TRADING_ACCOUNTS`` auth error. The rotated pair is
        persisted by :meth:`_refresh_and_persist`.

        :param wire: A connected, application-authenticated client.
        :return: The refreshed, non-empty account list.
        :raises CTraderAuthError: If there is no refresh token, or the refresh
            is rejected — consent must be redone.
        :raises CTraderAccountsUnavailableError: If the venue still lists no
            account of the host's kind on the fresh token.
        """
        kind = self._account_kind()
        if not self._tokens.refresh_token:
            raise auth.CTraderAuthError(
                "NO_TRADING_ACCOUNTS", f"the access token grants no {kind} accounts"
            )
        logger.warning(
            "cTrader lists no %s accounts for the access token; refreshing the token "
            "to tell a venue-side outage from a revoked grant", kind,
        )
        try:
            await self._refresh_and_persist(wire)
        except CTraderProtocolError as exc:
            raise auth.CTraderAuthError(
                "NO_TRADING_ACCOUNTS",
                f"the access token grants no {kind} accounts and the refresh token was "
                f"rejected ({exc.error_code}); re-run 'pyne ctrader auth'",
            ) from exc
        accounts = await self._get_accounts(wire)
        if not self._grant_pool(accounts):
            raise auth.CTraderAccountsUnavailableError(kind)
        return accounts

    # --- one-shot synchronous bridge ----------------------------------------

    @staticmethod
    def _run(coro: Coroutine[Any, Any, _ResultT]) -> _ResultT:
        """Run one coroutine object to completion on exactly one private loop.

        Used by the synchronous CLI data methods. When called from outside any
        running loop (the offline ``pyne data`` path) it uses :func:`asyncio.run`
        directly; when a loop is already running (e.g. live warmup inside the
        async runner) ownership of the same not-yet-started coroutine object moves
        to one worker thread, where one fresh loop awaits it exactly once.

        :param coro: The coroutine object to run once.
        :return: The coroutine result.
        """
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            return asyncio.run(coro)
        with ThreadPoolExecutor(
                max_workers=1, thread_name_prefix="ctrader-oneshot",
        ) as executor:
            return executor.submit(asyncio.run, coro).result()

    async def _authed_session(
            self,
            work: Callable[[WireClient, int], Coroutine[Any, Any, _ResultT]],
    ) -> _ResultT:
        """Connect, run the full handshake, run ``work`` and disconnect.

        :param work: Coroutine factory receiving the connected client and the
            resolved account id.
        :return: Whatever ``work`` returns.
        """
        wire = self._make_wire()
        await wire.connect()
        try:
            account_id = await self._full_handshake(wire)
            return await work(wire, account_id)
        finally:
            await wire.disconnect()

    async def _app_session(
            self,
            work: Callable[[WireClient], Coroutine[Any, Any, _ResultT]],
    ) -> _ResultT:
        """Connect, app-authenticate only, run ``work`` and disconnect.

        Used for account enumeration (``--list-brokers``), which must run before
        any single account is chosen.

        :param work: Coroutine factory receiving the connected client.
        :return: Whatever ``work`` returns.
        """
        wire = self._make_wire()
        await wire.connect()
        try:
            await self._app_auth(wire)
            return await work(wire)
        finally:
            await wire.disconnect()

    # --- persistent live lifecycle ------------------------------------------

    async def connect(self) -> None:
        """Open the persistent live connection, authenticate and probe.

        Beyond the M1 handshake this also runs the broker startup probe
        (NETTING enforcement + money/asset cache) and starts the event router
        that demultiplexes the shared ``wire.events`` queue into the spot and
        execution streams.
        """
        # Subscriptions are CONNECTION-scoped server state: a fresh TCP
        # session starts with no spot / live-trendbar subscriptions, whatever
        # the previous connection held. Clearing the guard set makes the
        # subscription replay (``on_reconnect`` / the lazy subscribe in
        # ``watch_ohlcv``) re-send SubscribeSpots + SubscribeLiveTrendbar on
        # the new wire — without it a reconnect leaves the data feed
        # permanently silent while ``is_connected`` reports healthy. Quotes
        # queued by the previous connection are dropped along with the
        # per-bar bid/ask accumulators. The bar-in-progress state
        # (``_current_bar`` / ``_current_bar_ts`` / ``_pending_bars``) is
        # cleared too: if the outage crossed a timeframe boundary, the first
        # trendbar on the fresh subscription would otherwise see its newer
        # timestamp finalize the stale pre-disconnect partial as a CLOSED bar
        # (with no fresh spot close), emitting incomplete OHLCV for the
        # boundary instead of leaving it to be backfilled / synthesized. Runs
        # BEFORE the first ``await`` so a connect() that fails mid-handshake
        # can never leave the previous connection's subscription state looking
        # current.
        self._subscribed_symbols.clear()
        if self._spot_events is not None:
            while not self._spot_events.empty():
                self._spot_events.get_nowait()
        self._last_bid = None
        self._ask_bar = None
        self._current_bar = None
        self._current_bar_ts = None
        self._pending_bars.clear()
        wire = self._make_wire()
        self._wire = wire
        await wire.connect()
        # ``_full_handshake`` also latches the plugin-qualified
        # ``BrokerPlugin.account_id`` (``ctrader-<env>-<account>``) so the
        # BrokerStore run-tag / persisted state are scoped to THIS account (two
        # cTrader accounts on the same script + symbol + timeframe must not
        # share state). Mirrors the documented ``capitalcom-<env>-<account>``
        # pattern on ``BrokerPlugin._account_id``.
        account_id = await self._full_handshake(wire)
        self._live_account_id = account_id
        await self._probe_account(account_id)
        if self._hedging_enabled:
            # HEDGED account: opt into core one-way emulation. The Order Sync
            # Engine then drives reducing / closing / reversing / bracket intents
            # through the core OneWayEmulator via this plugin's PositionPort
            # primitives, presenting Pine one-way semantics over the multi-leg
            # account. A NETTING account leaves ``position_port`` None and keeps
            # the cheaper single-position ``execute_*`` path.
            self.position_port = self
        # Persist-first crash recovery: resolve any dispatch row a crash left
        # pending (submitted / disposition_unknown / server_ref_seen) against the
        # broker's authoritative view, and retire startup orphans — BEFORE the
        # engine's startup reconcile adopts the net position. Runs here (not the
        # runner) so a HEDGED or NETTING account recovers identically; a no-op
        # without persistence or a live connection.
        #
        # ONLY before the one-time startup adoption baseline. Recovery confirms a
        # recovered fill WITHOUT emitting an OrderEvent and seeds
        # ``_seen_deal_ids`` — that is only safe because the engine's startup
        # ``reconcile`` adoption (which fires once, after this first ``connect``)
        # folds the broker net into ``BrokerPosition.size``. ``connect`` is also
        # re-entered on every live reconnect (``live_runner`` calls it again),
        # where the engine does NOT re-run adoption; running recovery there would
        # seed a fill into ``_seen_deal_ids`` (suppressing the PUSH replay) yet
        # never apply it to the in-memory position. The periodic
        # ``_reconcile_snapshot`` gap-filler — which DOES emit OrderEvents — owns
        # the post-reconnect resolution instead.
        if not self._adoption_baselined:
            await self._recover_in_flight_submissions()
        # Reuse the demux queues across reconnects rather than replacing them.
        # ``watch_orders`` is consumed by ONE long-lived ``async for`` that
        # captures ``self._exec_events`` once and is never re-invoked on
        # reconnect (unlike ``watch_ohlcv``, which the live runner re-calls per
        # bar under an ``asyncio.wait_for`` and so re-reads the attribute). A
        # fresh queue here would strand that generator on the dead object and
        # silently drop every post-reconnect fill / cancel. Keeping the same
        # object lets the new router task feed the in-flight consumer.
        if self._spot_events is None:
            self._spot_events = asyncio.Queue()
        if self._exec_events is None:
            self._exec_events = asyncio.Queue()
        self._event_router_task = asyncio.create_task(
            self._event_router_loop(wire), name="ctrader-event-router"
        )

    async def disconnect(self) -> None:
        """Close the persistent live connection and stop the event router."""
        wire = self._wire
        self._wire = None
        self._live_account_id = None
        # Stop the event router FIRST: its de-auth branches schedule a re-auth
        # task with no await between the check and ``create_task``, so once the
        # router is gone no new re-auth task can appear. THEN sweep the re-auth
        # slot — covering both an in-flight task and any the router spawned
        # during its own cancellation. Reversing the order would let a queued
        # de-auth push spawn a fresh, unsupervised re-auth task during the
        # router's teardown await.
        task = self._event_router_task
        self._event_router_task = None
        if task is not None:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
        reauth_task = self._reauth_task
        self._reauth_task = None
        if reauth_task is not None and not reauth_task.done():
            reauth_task.cancel()
            try:
                await reauth_task
            except asyncio.CancelledError:
                pass
        if wire is not None:
            await wire.disconnect()

    @property
    def is_connected(self) -> bool:
        """Whether the persistent live connection is open."""
        return self._wire is not None and self._wire.is_connected

    @property
    def hedging_enabled(self) -> bool:
        """Whether the live account is in cTrader HEDGED (multi-leg) mode.

        Resolved once by :meth:`_probe_account`. When ``True`` the broker-side
        execution and state paths run the one-way emulation
        (:mod:`~pynecore.core.broker.emulator`): a symbol may carry several
        legs, so reads aggregate and reduce / close / reversal operations are
        planned across legs oldest-first. ``False`` (NETTING) keeps the
        single-position path the plugin shipped with.
        """
        return self._hedging_enabled

    async def _probe_account(self, account_id: int) -> None:
        """Read the trader record once: detect HEDGED mode and cache money/asset.

        A HEDGED account is not refused — the broker-side execution and state
        paths emulate Pine's one-way semantics over its multiple legs (see
        :attr:`hedging_enabled` and :mod:`~pynecore.core.broker.emulator`). The
        account type is recorded so those paths know whether to run the
        multi-leg emulation (HEDGED) or the single-position fast path
        (NETTING). The same record carries ``moneyDigits`` (money-amount
        exponent) and ``depositAssetId`` (balance currency), cached
        unconditionally for the broker state queries.

        :param account_id: The authorized ``ctidTraderAccountId``.
        """
        response = cast(
            OpenApiMessages.ProtoOATraderRes,
            await self._account_request(
                OpenApiMessages.ProtoOATraderReq(
                    ctidTraderAccountId=account_id,
                )
            ),
        )
        trader = response.trader
        self._money_digits = trader.moneyDigits
        self._deposit_asset_id = trader.depositAssetId
        self._hedging_enabled = (
                trader.accountType == OpenApiModelMessages.ProtoOAAccountType.HEDGED
        )

    async def _event_router_loop(self, wire: WireClient) -> None:
        """Demultiplex the shared unsolicited-event queue (sole consumer).

        The wire delivers every uncorrelated inbound message on one queue.
        The data feed (``watch_ohlcv``) and the order stream (``watch_orders``)
        run concurrently on the same connection, so one ``.get()`` per
        coroutine would steal the other's messages. This task is the only
        consumer of ``wire.events`` and fans each message out by type.

        Unsolicited messages neither surface consumes (e.g. symbol-change
        events) are dropped; execution events are never dropped — the order
        queue is unbounded and ``watch_orders`` empties it eagerly. The server's
        de-authorization pushes (account-disconnect / token-invalidated /
        client-disconnect) proactively schedule a re-auth so the session is
        re-won before the next request would fail — handled non-blockingly so
        the queue keeps draining.
        """
        spot = self._spot_events
        execq = self._exec_events
        try:
            while True:
                message = await wire.events.get()
                if isinstance(message, OpenApiMessages.ProtoOASpotEvent):
                    if spot is not None:
                        spot.put_nowait(message)
                elif isinstance(message, (OpenApiMessages.ProtoOAExecutionEvent,
                                          OpenApiMessages.ProtoOAOrderErrorEvent)):
                    # Broker-slug account resolution authorizes every candidate
                    # account on this channel to read ``brokerName`` (see
                    # ``_resolve_account``), and cTrader then pushes execution
                    # events for ALL authorized accounts. Discard any event not
                    # carrying the selected ``ctidTraderAccountId`` so activity
                    # from a non-selected account cannot enter this run's order
                    # stream and corrupt its position tracking.
                    if (execq is not None
                            and (self._live_account_id is None
                                 or message.ctidTraderAccountId
                                 == self._live_account_id)):
                        execq.put_nowait(message)
                elif isinstance(message, OpenApiMessages.ProtoOAAccountDisconnectEvent):
                    # The account's session was dropped on this channel while the
                    # socket stays up; re-send ProtoOAAccountAuthReq to re-win it.
                    if message.ctidTraderAccountId == self._live_account_id:
                        logger.warning(
                            "cTrader pushed account-disconnect; "
                            "re-authorizing the live session")
                        self._schedule_reauth(force_refresh=False)
                elif isinstance(message, OpenApiMessages.ProtoOAAccountsTokenInvalidatedEvent):
                    # The access token is no longer valid for these accounts;
                    # refresh the token before re-authorizing. ctidTraderAccountIds
                    # is a repeated field — match by membership.
                    if self._live_account_id in message.ctidTraderAccountIds:
                        logger.warning(
                            "cTrader pushed token-invalidated (%s); refreshing "
                            "the token and re-authorizing", message.reason or "")
                        self._schedule_reauth(force_refresh=True)
                elif isinstance(message, OpenApiMessages.ProtoOAClientDisconnectEvent):
                    # Channel-wide disconnect (no account id): the server
                    # cancelled the APPLICATION connection, so ALL account
                    # sessions are terminated. Re-authenticate the application
                    # first, then the account — a bare account re-auth would be
                    # rejected on a de-authenticated client. If recovery keeps
                    # failing (e.g. an admin block) the loss surfaces on the next
                    # operational request and the transport reconnect takes over.
                    logger.warning(
                        "cTrader pushed client-disconnect (%s); re-authenticating "
                        "the application and re-authorizing the session",
                        message.reason or "")
                    self._schedule_reauth(force_refresh=False, reauth_app=True)
        except asyncio.CancelledError:
            raise

    # --- shared broker helpers ----------------------------------------------

    def _symbol_name_for(self, symbol_id: int) -> str:
        """Best-effort reverse lookup of a symbol name from its numeric id.

        Falls back to the stringified id when the light-symbol list has not
        been fetched yet, so the broker state queries still return a usable
        (if numeric) label.

        :param symbol_id: The numeric ``symbolId``.
        :return: The symbol name, or ``str(symbol_id)`` when unknown.
        """
        return self._symbols_by_id.get(symbol_id, str(symbol_id))

    def _owned_position_ids(self) -> set[int] | None:
        """Venue ``positionId``s this run owns, from its durable order journal.

        Run-ownership isolation for the venue snapshot reads. A cTrader account
        reports EVERY open position for a symbol regardless of which run opened
        it, so on a shared account+symbol scope two independent runs see each
        other's legs. Filtering those reads to the set THIS run's own journal
        recorded keeps each run acting only on its own exposure: close / exit
        targeting (:meth:`_find_open_position_id`), the one-way emulator leg
        source (``fetch_raw_positions``), the netted ``get_position`` adoption
        input and ``get_open_orders`` all consult this set.

        Ownership is every live entry row's ``positionId`` (mirrored into
        ``extras['position_id']`` when the entry fills, with ``exchange_order_id``
        as the compatibility fallback) plus every position this run dispatched a
        close against (``_close_dispatch_pine_by_position`` — so the closing
        position stays visible until its close settles). Persisted across
        restarts, so a genuine restart still adopts its own prior position while
        a concurrent fresh run (empty journal) owns nothing and stays flat.

        Returns ``None`` — the "do not filter" sentinel — when no journal is
        available (store off / unit fixtures), preserving the raw account-wide
        reads those paths rely on.
        """
        if self.store_ctx is None:
            return None
        owned: set[int] = set()
        for row in self.store_ctx.iter_live_orders():
            pid = (row.extras or {}).get('position_id')
            if pid is not None:
                owned.add(helpers.parse_protocol_id(pid, field='position_id'))
                continue
            xoid = row.exchange_order_id
            if xoid and xoid.isdigit():
                owned.add(int(xoid))
        owned.update(
            pid for pid in self._close_dispatch_pine_by_position if pid
        )
        return owned

    def _order_is_owned(self, order) -> bool:
        """Report whether a venue working order was placed by THIS run.

        Run-ownership for ``get_open_orders``: a working order is ours when its
        venue ``orderId`` is a journaled ref, or its ``clientOrderId`` echoes one
        of our own rows (a resting entry not yet linked by ``orderId``). Foreign
        runs' working orders on a shared account+symbol scope are excluded so the
        engine never verifies / tracks another run's order. Store-less callers
        never reach this (the caller gates on ``store_ctx``).
        """
        if self.store_ctx is None:
            return True
        if order.orderId and self.store_ctx.find_by_ref(
                'order_id', str(order.orderId)) is not None:
            return True
        return bool(order.clientOrderId
                    and self.store_ctx.get_order(order.clientOrderId) is not None)

    def _link_position_ref(self, coid: str, position_id: int) -> None:
        """Pin the ``position_id`` reverse-map alias to the FIFO-oldest entry.

        Under NETTING every pyramid entry on a symbol shares one ``positionId``,
        but the generic ``position_id`` alias holds exactly ONE client-order-id.
        Overwriting it per entry (last-write-wins) would make a closing fill —
        which carries its own ``orderId``, not an entry's — reverse-map to the
        NEWEST entry. Keep the alias on the OLDEST entry (the FIFO head): a
        NETTING partial close reduces oldest-first, so that is the safer default
        until the exact rule is live-verified via ``ProtoOADealOffsetListReq``.
        Every entry still mirrors its own ``positionId`` into ``orders.extras``
        (see the callers) so a full-position close flattens ALL pyramid rows
        (see :meth:`_mark_position_closed`); only the public alias is FIFO-pinned.
        A second-or-later entry sharing the position is audit-logged once per
        position so the residual mis-attribution risk stays observable.

        :param coid: The entry's client-order-id.
        :param position_id: The shared netted ``positionId`` (``0`` is a no-op).
        """
        if self.store_ctx is None or not position_id:
            return
        existing = self.store_ctx.find_by_ref('position_id', str(position_id))
        if existing is None:
            self.store_ctx.add_ref(coid, 'position_id', str(position_id))
            return
        if existing.client_order_id == coid:
            return
        if position_id not in self._shared_position_logged:
            self._shared_position_logged.add(position_id)
            self.store_ctx.log_event(
                'ctrader_position_id_shared',
                client_order_id=coid,
                exchange_order_id=str(position_id),
                payload={'fifo_head_coid': existing.client_order_id},
            )

    def _execution_handed_over(self, order_id: int | str | None) -> bool:
        """Whether the engine's held-execution recovery owns an order's execution.

        The order is held for its execution
        (:meth:`~pynecore.core.broker.storage.RunContext.held_execution_order_ids`),
        or this run asked the engine to hold it and the engine has not taken
        the request yet (:meth:`_hand_over_execution`). Its absence from the
        venue is then no disappearance and no intervention: the engine reads
        the order's execution itself (:meth:`fetch_order_execution`). Read
        fresh on every call.

        :param order_id: The venue order id; ``None`` names none.
        """
        store = self.store_ctx
        if store is None or order_id is None:
            return False
        key = str(order_id)
        if key in store.held_execution_order_ids():
            return True
        return any(str(request.get('order_id')) == key
                   for request in store.execution_hold_requests().values())

    def _hand_over_execution(self, row: 'OrderRow', order_id: int, reason: str) -> bool:
        """Hand an entry whose execution the plugin cannot deliver to the engine's recovery.

        The order reached the venue as ``order_id`` and ended there, it is no
        longer listed, and its fills cannot be delivered from the deal history
        (the history does not reach them, or shows less than the venue reports
        the order executed). The engine holds the entry, reads the order's
        execution with :meth:`fetch_order_execution` (from its order details,
        which list every deal the order's fills created, whatever their age)
        and books it with the venue's figures, so a re-declared entry adopts
        the order instead of being sent again
        (:meth:`~pynecore.core.plugin.broker.BrokerPlugin.request_execution_hold`).
        Called outside every store transaction. WARNING and an audit event,
        once per order.

        :param row: The entry row.
        :param order_id: The row's venue order.
        :param reason: Why the plugin cannot deliver the execution (audit).
        :return: Whether the engine's recovery owns the order now.
        """
        store = self.store_ctx
        if store is None:
            return False
        current = store.get_order(row.client_order_id)
        if current is not None and (current.extras or {}).get(EXECUTION_HANDED_OVER_EXTRA):
            # Handed over already; once the engine settled it the row is
            # synced from the venue, never handed over again.
            return True
        if self._execution_handed_over(order_id):
            return True
        if current is None or not store.execution_hold_applies(current):
            return False
        if not self.request_execution_hold(current.client_order_id, str(order_id)):
            return False
        store.upsert_order(current.client_order_id, extras={
            **(current.extras or {}), EXECUTION_HANDED_OVER_EXTRA: str(order_id)})
        if str(order_id) not in self._execution_holds_requested:
            self._execution_holds_requested.add(str(order_id))
            logger.warning(
                "cTrader: entry %s (intent %s) executed on order %d, which the venue no longer "
                "lists, and its fills cannot be delivered (%s); the engine holds the entry and "
                "reads the order's execution from the venue",
                current.client_order_id, current.intent_key, order_id, reason)
            store.log_event(
                _EXECUTION_HOLD_REQUESTED_EVENT, client_order_id=current.client_order_id,
                exchange_order_id=str(order_id), intent_key=current.intent_key,
                payload={'order_id': order_id, 'reason': reason})
        return True

    @staticmethod
    def _executed_floor_cents(row: 'OrderRow') -> int:
        """The executed volume (cents) the venue already reported for a row's order.

        The row's journalled ``executed_cents`` floor
        (:meth:`~pynecore_ctrader.recovery._RecoveryMixin._record_recovered_refs`):
        never lowered and never a fill cursor. The venue's ``executedVolume``
        never shrinks, so a later read reporting less, or nothing, does not prove
        the order unexecuted: no zero-fill retirement runs while it is positive.

        :param row: The order's journal row.
        :return: The floor in cTrader centi-units; ``0`` when none was recorded.
        """
        return int((row.extras or {}).get('executed_cents') or 0)

    def _execution_evidence(
            self, row: 'OrderRow | None', *, reported: float | None, cursor: float = 0.0,
    ) -> helpers.ExecutionEvidence:
        """The one verdict on how much of an entry order executed.

        Every path that reports, journals or acts on an entry order having
        executed nothing (a terminal event's quantity, a cancel disposition, a
        zero-fill retirement of a row, a refused parked dispatch, a vanished
        order's cancel verdict) asks this. The order executed at least the
        largest of: the venue's word (``reported``), the row's fill cursor
        (and any newer ``cursor`` the caller read), and the executed volume
        the venue reported for it earlier (:meth:`_executed_floor_cents`).
        Nothing executed is proven only when the venue's word is part of it and
        all of them are zero
        (:attr:`~pynecore_ctrader.helpers.ExecutionEvidence.proven_unexecuted`).
        The cursor is never moved: what it does not count yet still books when
        its fill arrives.

        :param row: The order's journal row; ``None`` when no row of the run
            tracks it.
        :param reported: The order's executed volume (units) on the venue's
            own word: a message carrying ``executedVolume``
            (:func:`~pynecore_ctrader.helpers.reported_executed`), or a
            complete read of the order's own deals. ``None`` when the evidence
            at hand does not carry it.
        :param cursor: A fill cursor the caller read separately (units), such
            as the row's cursor before an event mutated it.
        """
        booked = max(cursor, row.filled_qty) if row is not None else cursor
        executed = max(reported or 0.0, booked)
        if row is not None:
            executed = max(executed, helpers.volume_to_units(self._executed_floor_cents(row)))
        return helpers.ExecutionEvidence(
            executed=executed, known=reported is not None, booked=booked)

    def _retire_cancelled_working_order(
            self, order_id: int, *, executed: float | None, cancel_reason: str | None = None,
    ) -> None:
        """Close the BrokerStore working-order row of a confirmed cancel.

        A synchronous ``ORDER_CANCELLED`` acknowledgement is consumed by the
        dispatch path (``send_request`` correlates it away), so no PUSH
        ``cancelled`` event ever reaches :meth:`_translate_exec_event` to retire
        the row. Without this the working row stays ``confirmed`` /
        ``closed_ts_ms = NULL`` indefinitely, so a graceful shutdown before the
        reconcile disappearance-grace window leaves a venue-cancelled order live
        in the store — a durable terminal-state inconsistency. Match the row by
        its ``order_id`` alias and close it.

        A partially filled entry whose unfilled residual is cancelled keeps a
        live position under its row (the fill side is still open exposure that
        later close / reconcile events must reverse-map), so a row carrying fills
        is left live for the position-close / reconcile path to retire. So is a
        row whose cancel message shows execution its cursor has not counted yet
        (the fill push is still on its way), that omits the order's executed
        volume, or whose :meth:`_executed_floor_cents` an earlier read raised:
        the row is retired only when :meth:`_execution_evidence` proves the
        order ended with nothing executed; the reconcile pass judges any other. A missing
        row (persistence off, or already retired by a concurrent reconcile pass)
        is a benign no-op; :meth:`close_order` is itself idempotent, so a later
        duplicate signal cannot double-count.

        Also writes a durable ``'cancelled'`` audit event in the close's
        transaction (mirroring the Capital.com confirmed-cancel convention): the generic
        ``order_closed`` row cannot be told apart from a fill-driven close, so
        without it the durable log carries no cancellation terminal at all for
        a synchronously acknowledged cancel — a run audit sees the cancel
        reach the venue with no local terminal progression.

        :param order_id: The broker ``orderId`` of the cancelled working order.
        :param executed: The order's executed volume (units) the cancel message
            reports (:func:`~pynecore_ctrader.helpers.reported_executed`);
            ``None`` when it does not carry one.
        :param cancel_reason: The venue's own cause of the cancel, when it
            named one; recorded on the audit event.
        """
        if self.store_ctx is None or not order_id:
            return
        row = self.store_ctx.find_by_ref('order_id', str(order_id))
        if row is None or not self._execution_evidence(row, reported=executed).proven_unexecuted:
            return
        # One transaction: a row closed by a cancel always carries the
        # ``'cancelled'`` evidence a restarted cancel probe settles it from.
        with self.store_ctx.transaction():
            self.store_ctx.close_order(row.client_order_id)
            self.store_ctx.log_event(
                'cancelled',
                client_order_id=row.client_order_id,
                exchange_order_id=str(order_id),
                intent_key=row.intent_key,
                payload={'cancel_reason': cancel_reason} if cancel_reason is not None else None,
            )

    # --- assembled feature surface -----------------------------------------

    @abstractmethod
    async def _fetch_light_symbols(
            self, wire: WireClient, account_id: int, *, recover: bool = False,
    ) -> list[OpenApiModelMessages.ProtoOALightSymbol]: ...

    @abstractmethod
    async def _get_symbol_rules(self, symbol: str) -> '_SymbolRules': ...

    @abstractmethod
    async def _reconcile(
            self, *, return_protection_orders: bool = False,
    ) -> OpenApiMessages.ProtoOAReconcileRes: ...

    @abstractmethod
    def _reconcile_snapshot(self) -> 'AsyncIterator[OrderEvent]': ...

    @abstractmethod
    def _emit_unexpected_cancellations(self) -> 'AsyncIterator[OrderEvent]': ...

    @abstractmethod
    async def _dispatch_order(
            self, req: Message, *, coid: str, context: str,
            predecessor_cancel_ids: tuple[str, ...] | None = None,
    ) -> OpenApiMessages.ProtoOAExecutionEvent: ...

    @abstractmethod
    async def _recover_in_flight_submissions(self) -> None: ...

    @abstractmethod
    async def _ended_close_order(self, order_id: int) -> tuple[int, int | None] | None: ...

    @abstractmethod
    async def _resolve_parked_dispatches(self) -> None: ...

    @abstractmethod
    def _note_accepted_by_resume(
            self, position_id: int, *, client_order_id: str | None, volume: float | None,
            deal_ids: Iterable[int] = (),
    ) -> None: ...

    @abstractmethod
    def _rebaseline_bare_marks(self, res: OpenApiMessages.ProtoOAReconcileRes) -> None: ...

    @abstractmethod
    def _record_startup_shrink(
            self, position: OpenApiModelMessages.ProtoOAPosition, row: 'OrderRow',
            volume: float,
    ) -> None: ...

    @abstractmethod
    def _restore_startup_shrinks(self) -> None: ...

    @abstractmethod
    def _restore_close_coverage(self, store: 'RunContext') -> None: ...

    @abstractmethod
    def _cover_closes(
            self, position_id: int, read_started_at: float, *, accepted: bool = False,
    ) -> None: ...

    @abstractmethod
    def _judgment_span(self) -> AbstractContextManager[None]: ...

    @abstractmethod
    async def _held_entry_links(self) -> tuple[set[int], set[int]]: ...

    @abstractmethod
    async def _settle_handed_over_row(
            self, row: 'OrderRow', order_id: int, open_positions: Iterable[int],
    ) -> 'list[OrderEvent]': ...

    @abstractmethod
    def _note_held_order_link(self, order_id: int, positions: frozenset[int]) -> None: ...

    @staticmethod
    @abstractmethod
    def _row_exposure(row: 'OrderRow') -> float: ...

    @abstractmethod
    def _run_owned_position_entry(self, position_id: int) -> tuple[str, ...] | None: ...

    @abstractmethod
    async def _resolve_state_symbol_id(self, symbol: str) -> int | None: ...

    @abstractmethod
    async def fetch_raw_positions(self, symbol: str) -> 'list[PositionLeg]': ...

    @abstractmethod
    def _leg_entry_ids(self) -> dict[int, str]: ...

    @abstractmethod
    async def get_volume_quantizer(
            self, symbol: str,
    ) -> 'Callable[[float], int]': ...

    @abstractmethod
    async def close_leg(
            self, symbol: str, leg_id: str, volume: int, coid: str,
    ) -> None: ...

    @abstractmethod
    async def close_leg_executed(
            self, symbol: str, leg_id: str, coids: 'Sequence[str]', since_ms: int,
    ) -> int | None: ...

    @abstractmethod
    async def reject_out_of_range(
            self, envelope: 'DispatchEnvelope', qty: float,
    ) -> None: ...

    @abstractmethod
    async def place_leg(
            self, envelope: 'DispatchEnvelope', qty: float,
    ) -> 'list[ExchangeOrder]': ...

    @abstractmethod
    async def amend_bracket(
            self, symbol: str, leg_id: str, *,
            side: str, tp_price: float | None, sl_price: float | None,
            trail_offset: float | None, qty: float, coid: str,
    ) -> bool | None: ...

    @abstractmethod
    async def bracket_matches(
            self, symbol: str, leg_id: str, *,
            side: str,
            tp_price: float | None,
            sl_price: float | None,
            trail_offset: float | None,
            qty: float,
    ) -> bool | None: ...
