"""MeshCore transport adapter for the MEDRE framework.

:class:`MeshCoreAdapter` connects to a MeshCore node and bridges
inbound event payloads into the MEDRE canonical event stream and outbound
rendered payloads back to the mesh.

**Soft dependency**: all ``meshcore`` imports are guarded behind
:mod:`~medre.adapters.meshcore.compat`.  If the SDK is not installed
the adapter raises :class:`~medre.adapters.meshcore.errors.MeshCoreConnectionError`
on :meth:`start` when using non-fake connection types.

Connection modes
----------------
The adapter supports four connection types configured via
:class:`~medre.config.adapters.meshcore.MeshCoreConfig`:

``"fake"``
    No real client.  Used for testing without hardware.  Inbound
    simulation via :meth:`simulate_inbound`; outbound via :meth:`deliver`
    returns ``None`` (for fake mode, real via session for
    production modes).

``"tcp"``
    Connects via TCP using the MeshCore SDK.

``"serial"``
    Connects via serial using the MeshCore SDK.

``"ble"``
    Connects via BLE using the MeshCore SDK (future).

All non-fake modes require the ``meshcore`` package.  Connection lifecycle
is delegated to :class:`~medre.adapters.meshcore.session.MeshCoreSession`,
which owns the SDK client instance and manages reconnection.

Lifecycle
---------
:meth:`start` and :meth:`stop` are idempotent — calling them multiple
times is safe.  The adapter tracks background :class:`asyncio.Task`
instances spawned by inbound packet callbacks and drains them on stop.

Inbound callback admission is bounded by
``max_pending_ingress_callbacks``: the synchronous SDK callback reserves
a slot before scheduling a publication task and refuses a packet
without admission (no task, no dedup key) when the bound is reached.
Refusals and pre-admission cancellations are reported as producer
pressure through the optional core seam.

Pre-start buffering: compatibility SDKs and unsolicited events can reach
:meth:`_on_message` before ``_started`` is set. The pinned SDK's receive pump
starts after setup, so it does not deliberately fill this startup buffer.
While :meth:`start` is in flight, such frames are held in a
bounded FIFO (``_PRESTART_BUFFER_MAX``) and flushed through the normal
inbound path in arrival order once startup completes; a full buffer
drops with a counter and a rate-limited content-free warning.  ``GET_NEXT_MSG``
pops frames from the device queue, so dropping the startup-drain frame
would lose the message.  A stopped or never-started adapter keeps the
pre-existing silent drop and never replays buffered frames.
"""

from __future__ import annotations

import asyncio
import dataclasses
import importlib.metadata
import sys
from collections import OrderedDict, deque
from collections.abc import Callable
from time import monotonic
from typing import TYPE_CHECKING, Any, Protocol

if TYPE_CHECKING:
    from medre.core.events.canonical import CanonicalEvent

from medre.core.contracts import DuplicateEventError
from medre.core.contracts.adapter import (
    AdapterCapabilities,
    AdapterContext,
    AdapterContract,
    AdapterInfo,
    AdapterPermanentError,
    AdapterRole,
    AdapterSendError,
)
from medre.core.contracts.delivery import AdapterHandoffResult
from medre.core.rendering.renderer import RenderingResult
from medre.core.supervision.diagnostic_contract import sanitize_diagnostic_mapping

from medre.adapters.meshcore.codec import MeshCoreCodec
from medre.adapters.meshcore.destination import resolve_channel_index
from medre.adapters.meshcore.errors import MeshCoreSendError
from medre.adapters.meshcore.event_shape import MESHCORE_NATIVE_SCHEMA_VERSION
from medre.adapters.meshcore.identity import derive_message_identity
from medre.adapters.meshcore.limits import GROUP_TEXT_BYTES, group_text_budget
from medre.adapters.meshcore.packet_classifier import (
    REASON_ACK,
    REASON_EMPTY_TEXT,
    REASON_UNKNOWN,
    ClassificationResult,
    MeshCorePacketClassifier,
)
from medre.adapters.meshcore.session import DUPLICATE_MESSAGE, MeshCoreSession
from medre.config.adapters.meshcore import MeshCoreConfig

try:  # Optional core seam — absent on older medre cores.
    from medre.core.contracts.adapter import ProducerPressureReport
except ImportError:  # pragma: no cover - exercised only against older cores
    ProducerPressureReport = None  # type: ignore[assignment,misc]

# Base capabilities for the MeshCore transport adapter.
# max_text_bytes is overridden per-instance from config.
# max_text_chars is None because UTF-8 bytes are enforced, not characters.
_MESHCORE_CAPS_BASE = AdapterCapabilities(
    text=True,
    title=False,
    replies="fallback",
    threads="fallback",
    reactions="unsupported",
    edits="unsupported",
    deletes="unsupported",
    attachments=False,
    metadata_fields=False,
    store_and_forward=False,
    # direct_messages=False: MEDRE does not initiate outbound DMs. Inbound
    # PRIV packets are still relayed (relay != DM initiation). See
    # packet_classifier.py for the relay-side note.
    direct_messages=False,
    channels=True,
    mesh_routing=True,
    max_text_bytes=group_text_budget(GROUP_TEXT_BYTES),
    max_text_chars=None,
)

# Maximum entries in the inbound dedup OrderedDict (LRU eviction).
_DEDUP_MAX_SIZE = 1024

# Maximum packets held in the pre-start buffer while start() is in
# flight (bounded: overflow drops with a counter and a warning, never
# unbounded memory).
_PRESTART_BUFFER_MAX = 64

# Minimum seconds between pre-start buffer overflow warnings (mirrors
# the bounded-admission warning rate limit to protect the owner loop).
_PRESTART_OVERFLOW_WARNING_INTERVAL = 5.0

# Resolved once per process by :func:`_ble_stack_version_parts`; distribution
# versions cannot change while the process runs.
_BLE_STACK_VERSIONS_CACHE: list[str] | None = None


def _ble_stack_version_parts() -> list[str]:
    """Resolve the BLE stack distribution versions this adapter runs on.

    The adapter pins ``meshcore`` exactly, but the BLE stack underneath it
    floats (bleak has no version specifier on the pinned SDK's requirements,
    and bleak itself pins only a floor on dbus-fast), and field behavior has
    been shown to depend on those versions. Startup logs the resolved
    versions so a field log identifies the environment without shell access.

    A missing distribution resolves to ``"not installed"`` rather than
    failing startup — the versions line is diagnostics, never a gate.
    Versions cannot change within a process, so the lookup runs once and is
    cached: ``importlib.metadata`` rescans package metadata on every call,
    and a startup cycle must not pay that on every reconnect.
    """
    global _BLE_STACK_VERSIONS_CACHE
    if _BLE_STACK_VERSIONS_CACHE is None:
        parts: list[str] = []

        def _version(dist: str) -> str:
            try:
                return importlib.metadata.version(dist)
            except Exception:
                return "not installed"

        parts.append(f"meshcore={_version('meshcore')}")
        parts.append(f"bleak={_version('bleak')}")
        if sys.platform.startswith("linux"):
            parts.append(f"dbus-fast={_version('dbus-fast')}")
        _BLE_STACK_VERSIONS_CACHE = parts
    return list(_BLE_STACK_VERSIONS_CACHE)


class _HasClassifierCounters(Protocol):
    """Structural type for objects with aggregate classifier counter attributes.

    Used by :func:`increment_classifier_counters` so that both
    :class:`MeshCoreAdapter` and :class:`~medre.adapters.fakes.meshcore.FakeMeshCoreAdapter`
    satisfy the protocol without a shared base class.
    """

    _classifier_packets_seen: int
    _classifier_packets_relayed: int
    _classifier_packets_ignored: int
    _classifier_packets_dropped: int
    _classifier_packets_deferred: int
    _classifier_packets_ack_ignored: int
    _classifier_packets_empty_text_ignored: int
    _classifier_packets_unknown_deferred: int
    _classifier_packets_dm_relayed: int
    _classifier_packets_malformed: int
    _inbound_published: int


def increment_classifier_counters(
    adapter: _HasClassifierCounters,
    classification: ClassificationResult,
) -> None:
    """Increment aggregate classifier counters based on a ClassificationResult.

    Shared by :class:`MeshCoreAdapter` and
    :class:`~medre.adapters.fakes.meshcore.FakeMeshCoreAdapter` to avoid
    duplicating the counter-switch logic.

    Parameters
    ----------
    adapter:
        An object satisfying :class:`_HasClassifierCounters` — it must
        expose the ``_classifier_packets_*`` and ``_inbound_published``
        integer attributes.
    classification:
        A :class:`~medre.adapters.meshcore.packet_classifier.ClassificationResult`.
    """
    adapter._classifier_packets_seen += 1

    action = classification.action
    if action == "relay":
        adapter._classifier_packets_relayed += 1
    elif action == "ignore":
        adapter._classifier_packets_ignored += 1
    elif action == "drop":
        adapter._classifier_packets_dropped += 1
    elif action == "deferred":
        adapter._classifier_packets_deferred += 1

    # Sub-counters (reason/action specific)
    if classification.reason == REASON_ACK:
        adapter._classifier_packets_ack_ignored += 1
    elif classification.reason == REASON_EMPTY_TEXT:
        adapter._classifier_packets_empty_text_ignored += 1
    elif classification.reason == REASON_UNKNOWN:
        adapter._classifier_packets_unknown_deferred += 1
    elif (
        classification.action == "relay" and classification.category == "direct_message"
    ):
        adapter._classifier_packets_dm_relayed += 1
    elif classification.category == "malformed":
        adapter._classifier_packets_malformed += 1


class MeshCoreAdapter(AdapterContract):
    """Transport adapter for MeshCore nodes.

    Connects to a MeshCore node, receives event payloads, and publishes
    them as canonical events.  Outbound rendered payloads are delivered
    directly via the session for local acceptance.

    The adapter delegates SDK client lifecycle to a
    :class:`~medre.adapters.meshcore.session.MeshCoreSession` instance.
    The session owns the connection, subscriptions, reconnect loop, and
    send operations.

    Parameters
    ----------
    config:
        Validated :class:`~medre.config.adapters.meshcore.MeshCoreConfig`.
    """

    adapter_id: str
    platform: str = "meshcore"
    supports_radio_multipart: bool = True
    role: AdapterRole = AdapterRole.TRANSPORT

    def __init__(self, config: MeshCoreConfig) -> None:
        super().__init__()
        config.validate()
        self._config = config
        self.adapter_id = config.adapter_id
        self._codec = MeshCoreCodec(config.adapter_id, config)
        self._classifier = MeshCorePacketClassifier(config)
        self.ctx: AdapterContext | None = None
        self._started: bool = False
        self._background_tasks: set[asyncio.Task[Any]] = set()

        # Aggregate in-memory classifier counters (reset on restart).
        self._classifier_packets_seen: int = 0
        self._classifier_packets_relayed: int = 0
        self._classifier_packets_ignored: int = 0
        self._classifier_packets_dropped: int = 0
        self._classifier_packets_deferred: int = 0
        self._classifier_packets_ack_ignored: int = 0
        self._classifier_packets_empty_text_ignored: int = 0
        self._classifier_packets_unknown_deferred: int = 0
        self._classifier_packets_dm_relayed: int = 0
        self._classifier_packets_malformed: int = 0
        self._inbound_published: int = 0

        # Bounded callback admission.  The synchronous SDK callback
        # reserves one slot per distinct packet before committing the
        # dedup key; when the bound is reached the packet is refused
        # without admission (no task, no dedup key) and reported as
        # producer pressure.  Reservations are released by the
        # publication task's done callback and reset at session
        # boundaries, so a new session inherits no stale reservations.
        self._pending_callback_admissions: int = 0
        # The pump reserves one slot before a destructive pop and holds
        # it through an unresolved reply. A matching publication consumes
        # that slot and keeps the gate closed through durable admission.
        self._pump_permit_pending: bool = False
        # A duplicate can promote an already pending publication while
        # the actual fetched frame also owns a slot. Both must settle.
        self._pump_publications: int = 0
        self._receive_capacity = asyncio.Event()
        self._receive_capacity.set()
        # A completed task must release only the slot reserved in its own
        # lifecycle. Late completions from a timed-out stop are ignored.
        self._callback_admission_epoch: int = 0
        self._producer_scheduled_count: int = 0
        self._producer_overflow_count: int = 0
        self._last_overflow_warning_at: float = float("-inf")
        self._producer_cancelled_before_admission_count: int = 0

        # Pre-start inbound buffer.  The pinned SDK's
        # ``start_auto_message_fetching`` issues one ``get_msg()`` while
        # ``MeshCoreSession.start()`` is still awaiting inside
        # :meth:`start`, so a device-buffered frame can reach
        # :meth:`_on_message` before ``_started`` is set.
        # ``GET_NEXT_MSG`` pops the frame from the device queue, so
        # dropping it loses the message.  While ``_starting`` is set,
        # inbound payloads are held in this bounded FIFO and flushed
        # through the normal path once startup completes.  A stopped or
        # never-started adapter drops as before and never replays.
        self._starting: bool = False
        self._prestart_buffer: deque[dict[str, Any]] = deque()
        self._prestart_buffered_count: int = 0
        self._prestart_flushed_count: int = 0
        self._prestart_overflow_dropped_count: int = 0
        self._last_prestart_overflow_warning_at: float = float("-inf")

        # Inbound dedup: keyed by the MEDRE-derived MeshCore message
        # identity (see identity.py) — the same digest that becomes the
        # durable native-ref idempotency key at admission, so the
        # adapter LRU and storage agree on what a duplicate is.
        # Prevents duplicate events from SDK redelivery (e.g., reconnect
        # replay) while distinct same-second payloads pass through.
        # Bounded OrderedDict — least-recently-seen entries evicted when
        # full. Cleared on stop/start boundaries.  Values are opaque
        # ownership tokens (see _commit_dedup_key) so a cancelled
        # publication releases only its own provisional reservation.
        self._inbound_dedup: OrderedDict[str, object] = OrderedDict()
        self._pending_dedup_publications: dict[
            str, tuple[object, Callable[[], None]]
        ] = {}

        # Session boundary — owns SDK lifecycle.
        self._session: MeshCoreSession | None = None

        # Cached health string from last health_check() call.
        # None before the first health_check() in each lifecycle;
        # cleared on start/stop so diagnostics never reports a stale
        # health string from a previous session.
        self._last_health: str | None = None

        # Monotonically increasing epoch counter bumped on each
        # start/stop lifecycle transition.  Allows diagnostics consumers
        # to detect that a health value belongs to a previous lifecycle
        # even if _last_health is None (pre-start state after restart).
        self._health_lifecycle_epoch: int = 0

    # -- Lifecycle ----------------------------------------------------------

    def _reset_inbound_counters(self) -> None:
        """Zero all aggregate in-memory classifier counters.

        Called from :meth:`start` so that a reused adapter instance
        begins with a clean slate on every (re)start.
        """
        self._classifier_packets_seen = 0
        self._classifier_packets_relayed = 0
        self._classifier_packets_ignored = 0
        self._classifier_packets_dropped = 0
        self._classifier_packets_deferred = 0
        self._classifier_packets_ack_ignored = 0
        self._classifier_packets_empty_text_ignored = 0
        self._classifier_packets_unknown_deferred = 0
        self._classifier_packets_dm_relayed = 0
        self._classifier_packets_malformed = 0
        self._inbound_published = 0
        self._callback_admission_epoch += 1
        self._pending_callback_admissions = 0
        self._pump_permit_pending = False
        self._pump_publications = 0
        self._receive_capacity = asyncio.Event()
        self._receive_capacity.set()
        self._producer_scheduled_count = 0
        self._producer_overflow_count = 0
        self._last_overflow_warning_at = float("-inf")
        self._producer_cancelled_before_admission_count = 0
        self._prestart_buffered_count = 0
        self._prestart_flushed_count = 0
        self._prestart_overflow_dropped_count = 0
        self._last_prestart_overflow_warning_at = float("-inf")
        self._inbound_dedup.clear()
        self._pending_dedup_publications.clear()

    @property
    def _capabilities(self) -> AdapterCapabilities:
        """Use the current handshake name, including after a device rename."""
        budget = (
            self._session.group_text_budget
            if self._session is not None
            else group_text_budget(self._config.max_text_bytes)
        )
        return dataclasses.replace(
            _MESHCORE_CAPS_BASE, max_text_bytes=budget, max_text_chars=None
        )

    async def start(self, ctx: AdapterContext) -> None:
        """Connect to the MeshCore node and begin receiving events.

        Idempotent: calling start on an already-started adapter is a no-op.

        Parameters
        ----------
        ctx:
            Runtime context supplied by the framework.

        Raises
        ------
        MeshCoreConnectionError
            If ``meshcore`` SDK is not installed and connection_type is
            not ``"fake"``, or if strict startup cannot connect. The long-lived
            adapter starts degraded and retries when radio reachability fails.
        RuntimeError
            If a start is already in flight; a concurrent replacement
            startup is rejected without touching the in-flight owner.
            If an earlier start's session is still installed — the
            partial session a cancelled startup retains for rollback, or
            one an in-progress or failed :meth:`stop` has not yet
            retired; call :meth:`stop` to retire it before starting again.
        """
        if self._started:
            return
        if self._starting:
            raise RuntimeError("MeshCore adapter startup is already in progress")
        if self._session is not None:
            # A cancelled startup deliberately retains its partial owner
            # for core's bounded startup rollback to stop(), and stop()
            # keeps its session installed until session.stop() returns.
            # Constructing a replacement here would overwrite
            # ``self._session`` and orphan that owner without ever running
            # its stop() — for BLE skipping the BlueZ held-link release.
            # Refuse before any mutation so the installed state stays
            # exactly as its owner left it.
            raise RuntimeError(
                "MeshCore adapter still holds a session from an earlier start; "
                "call stop() before starting again"
            )

        # Clear cached health at lifecycle boundary so diagnostics
        # never reports a stale health string from a previous session.
        self._last_health = None
        self._health_lifecycle_epoch += 1

        self._reset_inbound_counters()
        # A stale pre-start buffer from an aborted lifecycle is never
        # replayed into a new session.
        self._discard_prestart_buffer("start entry")

        self.ctx = ctx

        # Field diagnosis needs the resolved BLE stack — the adapter pins
        # the SDK exactly while bleak and dbus-fast float underneath it.
        # Logged before the session starts so a degraded startup still
        # carries the versions line.
        self.ctx.logger.info(
            "MeshCoreAdapter %s: BLE stack versions: %s",
            self.adapter_id,
            ", ".join(_ble_stack_version_parts()),
        )

        health_epoch = self._health_lifecycle_epoch
        admission_epoch = self._callback_admission_epoch
        # While start() is in flight, inbound callbacks are buffered (see
        # _buffer_prestart_packet) instead of dropped: a legacy
        # compatibility SDK may pop a device-queue frame before _started is set.
        self._starting = True
        # Construction is inside the failure boundary too: an SDK
        # constructor error must close the pre-start window immediately.
        session: MeshCoreSession | None = None

        def receive(packet: dict[str, Any]) -> object | None:
            # Fence by lifecycle epoch, not by capturing the session:
            # exactly one session is installed per epoch (start() and
            # stop() each bump the epoch before changing ``_session``),
            # so epoch equality is the session-ownership check.  A
            # captured session would create a cycle — the session stores
            # this callback — pinning every retired session until a GC
            # pass instead of freeing it by reference counting when the
            # adapter drops it.  Frames past this fence still face every
            # ``_on_message`` gate.
            if health_epoch == self._health_lifecycle_epoch:
                return self._on_message(packet)
            return None

        async def wait_for_receive_capacity() -> None:
            # The pump reserves its admission slot here, before issuing the
            # fetch: the node pops destructively, so its slot must already
            # exist. Wait until every pump-owned publication settles before
            # starting another fetch.
            while health_epoch == self._health_lifecycle_epoch and self._started:
                if self._pump_publication_outstanding:
                    # Clear before waiting: a set event would return without
                    # yielding and spin this loop hot. No yield sits between
                    # the clear and the wait, so the publication's release
                    # cannot be lost in between.
                    self._receive_capacity.clear()
                    await self._receive_capacity.wait()
                    continue
                if self._pump_permit_pending:
                    return
                if self._reserve_callback_slot():
                    self._pump_permit_pending = True
                    return
                await self._receive_capacity.wait()
            raise asyncio.CancelledError

        try:
            session = MeshCoreSession(
                config=self._config,
                adapter_id=self.adapter_id,
                platform=self.platform,
                logger=ctx.logger,
                on_connection_change=lambda _: self._report_native_health(health_epoch),
                wait_for_receive_capacity=wait_for_receive_capacity,
                release_receive_permit=lambda: self._release_fetch_permit(
                    admission_epoch
                ),
                receive_permit_ready=lambda: (
                    health_epoch == self._health_lifecycle_epoch
                    and self._pump_permit_pending
                    and not self._pump_publication_outstanding
                ),
            )
            self._session = session
            await session.start(message_callback=receive, recover_on_failure=True)
        except asyncio.CancelledError:
            # Clear adapter-owned fields synchronously before re-raise.
            # Retain the partial owner for core's bounded startup rollback.
            # Clearing it here would make stop() unable to retire its tasks.
            # No await precedes construction, so a cancellation here always
            # has the session constructed and installed.
            if (
                self._session is session
                and health_epoch == self._health_lifecycle_epoch
            ):
                self._discard_prestart_buffer("cancelled start")
                self._starting = False
                self._started = False
                self._start_time = None
            raise
        except Exception:
            # A stop or replacement owns its own session retirement. An old
            # startup failure must not stop or clear a newer session. The
            # unretired-startup refusal above means a start body only runs
            # with no session installed: this failure owns either nothing
            # yet (constructor failure, ``session is None``) or exactly the
            # session it installed. The identity re-check still keeps a
            # session a concurrent stop already retired from being stopped
            # twice here, and a constructor failure still closes the
            # pre-start window.
            if health_epoch == self._health_lifecycle_epoch and (
                session is None or self._session is session
            ):
                self._discard_prestart_buffer("failed start")
                self._starting = False
                try:
                    if session is not None:
                        await session.stop()
                except Exception:
                    pass
                if (
                    self._session is session
                    and health_epoch == self._health_lifecycle_epoch
                ):
                    self._session = None
                    self._started = False
                    self.ctx = None
                    self._start_time = None
            raise

        # stop() may retire the session while session.start() is awaiting.
        # A completed native start must never resurrect an already stopped
        # adapter or flush frames into a later lifecycle.
        if health_epoch != self._health_lifecycle_epoch or self._session is not session:
            raise asyncio.CancelledError("MeshCore startup was stopped or superseded")

        self._mark_started(ctx)
        self._started = True
        # Pre-start buffering ends here: late startup-drain callbacks now
        # take the normal path directly.
        self._starting = False
        self._report_native_health(health_epoch)
        ctx.logger.info(
            "MeshCoreAdapter %s started (mode=%s)",
            self.adapter_id,
            self._config.connection_type,
        )

        # Flush frames buffered during the start window through the
        # normal inbound path, in arrival order.
        self._flush_prestart_buffer()

    async def stop(self, timeout: float = 5.0) -> None:
        """Disconnect from the MeshCore node.

        Idempotent: calling stop on an already-stopped adapter is a no-op.
        Cancels all tracked background tasks and stops the session.

        Parameters
        ----------
        timeout:
            Maximum seconds to wait for a clean shutdown.
        """
        if not self._started and self._session is None:
            return

        # Gate callbacks immediately — prevents race between drain completing
        # and session.stop() unsubscribing.
        self._started = False
        self._starting = False
        self._start_time = None
        self._discard_prestart_buffer("stop")

        # Clear cached health at lifecycle boundary.
        self._last_health = None
        self._health_lifecycle_epoch += 1
        self._receive_capacity.set()

        # Cancel all tracked background tasks and drain them.
        await self._drain_background_tasks(timeout)

        # Retire this admission epoch even if a slow publisher ignored
        # cancellation. Its eventual done callback cannot free a slot
        # reserved by a subsequent start or contaminate its counters.
        self._callback_admission_epoch += 1
        self._pending_callback_admissions = 0
        self._pump_permit_pending = False
        self._pump_publications = 0

        # Stop the session (handles SDK disconnect + cleanup).
        if self._session is not None:
            await self._session.stop()
            self._session = None

        self._inbound_dedup.clear()
        self._pending_dedup_publications.clear()
        if self.ctx is not None:
            self.ctx.logger.info("MeshCoreAdapter %s stopped", self.adapter_id)

    async def health_check(self) -> AdapterInfo:
        """Return a snapshot of the adapter's current health.

        Returns
        -------
        AdapterInfo
            Metadata describing the adapter's state.

        Health states:
            - ``"healthy"`` — adapter started and session connected.
            - ``"degraded"`` — adapter started but session disconnected.
            - ``"unknown"`` — adapter not yet started.
        """
        return self._health_info()

    def _report_native_health(self, epoch: int) -> None:
        """Keep native diagnostics current and notify only this adapter lifetime."""
        if epoch != self._health_lifecycle_epoch or not self._started:
            return
        info = self._health_info()
        report = getattr(self.ctx, "report_health", None)
        if report is not None:
            try:
                report(info)
            except Exception as exc:
                if self.ctx is not None:
                    self.ctx.logger.warning(
                        "MeshCoreAdapter %s: health notification failed (%s)",
                        self.adapter_id,
                        type(exc).__name__,
                    )

    def _health_info(self) -> AdapterInfo:
        """Share one readiness calculation between probes and native transitions."""
        if self._started:
            if self._session is not None and self._session.connected:
                health = "healthy"
            elif self._session is not None and self._session.reconnecting:
                health = "degraded"
            else:
                health = "degraded"
        else:
            health = "unknown"
        self._last_health = health
        return AdapterInfo(
            adapter_id=self.adapter_id,
            platform=self.platform,
            role=self.role,
            version="0.3.2",
            capabilities=self._capabilities,
            health=health,
        )

    # -- Outbound delivery --------------------------------------------------

    async def deliver(self, result: RenderingResult) -> AdapterHandoffResult:
        """Deliver a pre-rendered payload via the session for local acceptance.

        The *result.payload* is expected to be a MeshCore-ready content
        dict already rendered by
        :class:`~medre.adapters.meshcore.renderer.MeshCoreRenderer`.

        For **fake mode** this returns a synthetic successful hand-off fact; no real radio transmission occurs.

        For **real modes** the delivery is delegated to the session's
        :meth:`~MeshCoreSession.send_text` method.

        Parameters
        ----------
        result:
            The rendered payload to deliver.  Must be a
            :class:`RenderingResult`, **not** a :class:`CanonicalEvent`.

        Returns
        -------
        AdapterHandoffResult
            Synthetic hand-off evidence for fake mode; transport hand-off evidence for real modes.

        Raises
        ------
        AdapterPermanentError
            If the session raises a non-transient error (not initialised,
            SDK rejection, invalid input type).
        AdapterSendError
            If a transient error occurs (timeout, connection, transport).
            ``transient`` is ``True``.
        asyncio.CancelledError
            Propagates without swallowing task cancellation.
        """
        if not isinstance(result, RenderingResult):
            raise AdapterPermanentError(
                f"MeshCoreAdapter.deliver() accepts RenderingResult only, "
                f"got {type(result).__name__}. Use simulate_inbound() for "
                f"the inbound path."
            )

        if result.radio_plan is not None:
            raise AdapterPermanentError(
                "MeshCore radio plans require core-owned packet dispatch"
            )

        # A caller may bypass the renderer with a prebuilt RenderingResult.
        # Never stringify malformed content into a native radio packet.
        payload = result.payload
        if not isinstance(payload, dict):
            raise AdapterPermanentError("MeshCore rendered text must be a string")
        text = payload.get("text")
        if not isinstance(text, str):
            raise AdapterPermanentError("MeshCore rendered text must be a string")

        channel_index = payload.get("channel_index")

        resolved_channel_index = (
            channel_index
            if isinstance(channel_index, int) and not isinstance(channel_index, bool)
            else None
        )

        # Core owns the grant; the provider must still bind it to this adapter
        # instance and the destination selected by its renderer before using it.
        provenance = result.attempt_provenance
        if provenance is not None:
            if provenance.target_adapter != self.adapter_id:
                raise AdapterPermanentError(
                    "Core-bound MeshCore adapter differs from durable target"
                )
            expected_channel = resolve_channel_index(
                provenance.target_channel, self._config.default_channel
            )
            if resolved_channel_index != expected_channel:
                raise AdapterPermanentError(
                    "Core-bound MeshCore channel differs from durable target"
                )

        # Fake mode explicitly models a successful synthetic transport hand-off.
        if self._config.connection_type == "fake":
            if result.before_native_send is not None:
                await result.before_native_send()
            return AdapterHandoffResult(
                confirmation_level="unknown",
                note="fake MeshCore transport hand-off",
            )

        # Core-bound packets must pass the durable checkpoint inside the native
        # send owner, including prebuilt results that bypass the renderer.
        if result.attempt_provenance is not None and result.before_native_send is None:
            raise AdapterPermanentError(
                "Core-bound MeshCore delivery requires a native handoff grant"
            )

        # Real mode: delegate to session.
        if self._session is None:
            raise AdapterPermanentError("Session not initialised")

        contact_id = str(payload.get("contact_id", ""))
        try:
            if result.before_native_send is None:
                native_id = await self._session.send_text(
                    contact_id=contact_id,
                    text=text,
                    channel_index=resolved_channel_index,
                )
            else:
                native_id = await self._session.send_text(
                    contact_id=contact_id,
                    text=text,
                    channel_index=resolved_channel_index,
                    before_native_send=result.before_native_send,
                )
        except asyncio.CancelledError:
            raise
        except MeshCoreSendError as exc:
            if exc.transient:
                raise AdapterSendError(str(exc), transient=True) from exc
            else:
                raise AdapterPermanentError(str(exc)) from exc
        except (TimeoutError, ConnectionError, OSError) as exc:
            raise AdapterSendError(str(exc), transient=True) from exc

        if resolved_channel_index is not None:
            handoff_note = (
                "MeshCore: channel send local-accepted only (no ACK protocol)"
            )
        else:
            handoff_note = (
                "MeshCore: DM sent with expected_ack captured as native_id; "
                "delivery confirmation not tracked"
            )

        return AdapterHandoffResult(
            native_message_id=native_id,
            native_channel_id=(
                str(resolved_channel_index)
                if resolved_channel_index is not None
                else None
            ),
            note=handoff_note,
            confirmation_level="local_transport",
            metadata={
                "meshcore": {
                    "schema_version": MESHCORE_NATIVE_SCHEMA_VERSION,
                    "local_acceptance": True,
                },
            },
        )

    # -- Inbound callback ---------------------------------------------------

    def _local_node_name(self) -> str | None:
        """Resolve only this adapter's own name; never infer it from incoming text."""
        name = getattr(self._session, "local_node_name", None)
        if isinstance(name, str) and name.strip():
            return name.strip()
        return self._config.identity

    def _retire_pending_publication(self, key: str, token: object | None) -> None:
        pending = self._pending_dedup_publications.get(key)
        if pending is not None and pending[0] is token:
            del self._pending_dedup_publications[key]

    def _commit_dedup_key(self, key: str) -> object:
        """Commit a dedup key and return its ownership token.

        The cached value is an opaque token owned by the committing
        call site, not a constant: :meth:`_release_dedup_key` removes
        an entry only when the stored token still matches, so a
        cancelled handler running late cannot evict a reservation that
        a newer delivery re-committed.  Least-recently-seen entries are
        evicted once the cache exceeds ``_DEDUP_MAX_SIZE``.
        """
        token: object = object()
        self._inbound_dedup[key] = token
        if len(self._inbound_dedup) > _DEDUP_MAX_SIZE:
            self._inbound_dedup.popitem(last=False)
        return token

    def _release_dedup_key(self, key: str, token: object | None) -> bool:
        """Release a provisional dedup reservation if still owned.

        Returns ``True`` when the entry for *key* still belongs to
        *token* and was removed.  A ``None`` token never matches, so
        nothing can release an entry it does not own.
        """
        if token is not None and self._inbound_dedup.get(key) is token:
            del self._inbound_dedup[key]
            return True
        return False

    def _reserve_callback_slot(self) -> bool:
        """Try to reserve one bounded inbound callback slot.

        Non-blocking compare-and-increment executed on the owner event
        loop: ``_on_message`` never awaits between the check and the
        increment and never waits for an async slot, so the loop cannot
        block and no cross-``await`` semaphore is involved.  Returns
        ``True`` when the reservation succeeded and ``False`` when
        ``max_pending_ingress_callbacks`` publication tasks are already
        pending.
        """
        if self._pending_callback_admissions >= (
            self._config.max_pending_ingress_callbacks
        ):
            return False
        self._pending_callback_admissions += 1
        if (
            self._pending_callback_admissions
            >= self._config.max_pending_ingress_callbacks
        ):
            self._receive_capacity.clear()
        return True

    def _release_callback_slot(self) -> None:
        """Free one inbound callback slot reservation.

        Paired 1:1 with :meth:`_reserve_callback_slot` through the
        epoch-bound done callback. The floor guard is a second defense;
        an old reservation cannot decrement the new session's count.
        """
        if self._pending_callback_admissions > 0:
            self._pending_callback_admissions -= 1
            self._receive_capacity.set()

    @property
    def _pump_publication_outstanding(self) -> bool:
        return self._pump_publications > 0

    def _release_fetch_permit(self, epoch: int) -> None:
        """Release the receive pump's unconsumed inbound-capacity permit.

        Called by the pump through an epoch-bound closure when its drain
        ends without a fetched message (empty queue, retirement, stop) and
        on the pump's exit path. The epoch guard keeps a retired session's
        pump from touching the live session's accounting.
        """
        if epoch != self._callback_admission_epoch:
            return
        if self._pump_permit_pending:
            self._pump_permit_pending = False
            self._release_callback_slot()

    def _on_background_task_done(
        self,
        epoch: int,
        context: AdapterContext,
        task: asyncio.Task[Any],
        *,
        publication_started: bool = False,
        pump_owned: bool = False,
    ) -> None:
        """Release this session's slot and report cancellations to its context.

        Attached to every publication task created by
        :meth:`_on_message`.  Done callbacks run even for tasks
        cancelled before their coroutine first stepped, so the
        reservation is released on completion, error, cancellation and
        stop alike. A fetched message's completion also frees the
        stop-and-wait drain: ``publish_inbound`` returns only after the
        durable admission commit, so the pump may fetch its next message
        from exactly that point. Only an unstarted cancelled task is reported as
        ``cancelled_before_admission``; a running publisher's cancellation
        cannot establish whether durable admission occurred. Late completions never change current
        capacity or counters, but late cancellations still report through
        the original context rather than the restarted session's sink.
        """
        self._background_tasks.discard(task)
        if epoch == self._callback_admission_epoch:
            self._release_callback_slot()
            if pump_owned:
                self._pump_publications -= 1
            if task.cancelled() and not publication_started:
                self._producer_cancelled_before_admission_count += 1
        if task.cancelled() and not publication_started:
            self._report_producer_pressure(
                "cancelled_before_admission", context=context
            )

    def _report_producer_pressure(
        self,
        outcome: str,
        *,
        count: int = 1,
        reason: str | None = None,
        context: AdapterContext | None = None,
    ) -> None:
        """Report producer pressure through the optional core seam.

        Reports are content-free pre-admission facts about staged
        inbound callbacks: ``"scheduled"`` when a publication task was
        created, ``"overflow"`` when bounded callback admission refused
        one, and ``"cancelled_before_admission"`` when staged work was
        dropped before any admission attempt.  Reports never claim
        durable admission and never authorize retry.  The sink is
        best-effort: reporting is skipped when the runtime context
        predates the seam or the report type is unavailable, and a sink
        failure is contained (type name only — never message content).
        The explicit context keeps retired cancellations on their original
        session's pressure sink, even after stop/restart.
        """
        ctx = context if context is not None else self.ctx
        sink = getattr(ctx, "report_producer_pressure", None)
        if sink is None or ProducerPressureReport is None:
            return
        try:
            sink(
                ProducerPressureReport(
                    self.adapter_id, outcome, count=count, reason=reason
                )
            )
        except Exception as exc:
            if ctx is not None:
                ctx.logger.debug(
                    "MeshCoreAdapter %s: producer pressure report " "rejected (%s)",
                    self.adapter_id,
                    type(exc).__name__,
                )

    def _refuse_callback_admission(self) -> None:
        """Account the producer-side refusal of one distinct packet.

        No task is scheduled and no dedup key is committed, so a
        refused packet's identity stays retryable by the radio. Every
        refusal is counted and reported; warnings are rate-limited to
        protect the busy owner loop. They include the cumulative refused
        count, never message content, sender identity, or key material.
        """
        self._producer_overflow_count += 1
        self._report_producer_pressure("overflow", reason="callback_capacity")
        if self.ctx is not None:
            now = monotonic()
            if now - self._last_overflow_warning_at >= 5.0:
                self._last_overflow_warning_at = now
                self.ctx.logger.warning(
                    "MeshCoreAdapter %s: ingress callback capacity full; "
                    "packet refused without admission "
                    "(pending=%d, limit=%d, total_refused=%d)",
                    self.adapter_id,
                    self._pending_callback_admissions,
                    self._config.max_pending_ingress_callbacks,
                    self._producer_overflow_count,
                )

    def _buffer_prestart_packet(self, packet: dict[str, Any]) -> None:
        """Hold one inbound packet received while :meth:`start` is in flight.

        A compatibility SDK's ``start_auto_message_fetching`` may issue one
        ``get_msg()`` while ``MeshCoreSession.start()`` is still awaiting,
        so the first frame the device had buffered can reach
        :meth:`_on_message` before the adapter sets ``_started``.
        ``GET_NEXT_MSG`` pops that frame from the device queue, so
        dropping it loses the message unless the mesh re-delivered it.
        While the adapter is starting, such packets are held in a
        bounded FIFO and flushed through the normal path once startup
        completes (see :meth:`_flush_prestart_buffer`).

        A full buffer drops the packet with a cumulative counter and a
        rate-limited, content-free warning — never unbounded memory,
        never a silent drop.  Counters increment even when no context is
        available for logging.
        """
        if len(self._prestart_buffer) >= _PRESTART_BUFFER_MAX:
            self._prestart_overflow_dropped_count += 1
            if self.ctx is not None:
                now = monotonic()
                if (
                    now - self._last_prestart_overflow_warning_at
                    >= _PRESTART_OVERFLOW_WARNING_INTERVAL
                ):
                    self._last_prestart_overflow_warning_at = now
                    self.ctx.logger.warning(
                        "MeshCoreAdapter %s: pre-start buffer full; packet "
                        "dropped without buffering (cap=%d, total_dropped=%d)",
                        self.adapter_id,
                        _PRESTART_BUFFER_MAX,
                        self._prestart_overflow_dropped_count,
                    )
            return
        # SDK payloads use flat scalar fields; snapshot the caller's mapping
        # before it can be reused for a later message.
        self._prestart_buffer.append(dict(packet))
        self._prestart_buffered_count += 1

    def _flush_prestart_buffer(self) -> None:
        """Flush pre-start buffered packets through the normal inbound path.

        Called from :meth:`start` once ``_started`` is set.  Each
        buffered packet re-enters :meth:`_on_message`, so flushed frames
        pass every existing guard — classification, dedup, bounded
        callback admission — exactly as if the SDK callback had
        delivered them after startup.  Arrival order is preserved.
        Re-entry is synchronous (no await points), so the flush completes
        atomically before the event loop can deliver another callback;
        live callbacks that arrive after ``_started`` is set take the
        normal path directly.
        """
        if not self._prestart_buffer:
            return
        packets = list(self._prestart_buffer)
        self._prestart_buffer.clear()
        for packet in packets:
            self._on_message(packet)
        self._prestart_flushed_count += len(packets)
        if self.ctx is not None:
            self.ctx.logger.info(
                "MeshCoreAdapter %s: flushed %d pre-start buffered packet(s)",
                self.adapter_id,
                len(packets),
            )

    def _discard_prestart_buffer(self, reason: str) -> int:
        """Drop every buffered pre-start packet without processing.

        Invoked on :meth:`stop` and on failed or cancelled start
        boundaries: a stopped or aborted lifecycle never replays buffered
        frames into a later session.  Returns the number of discarded
        packets and warns (content-free) when any were held, so the loss
        is observable rather than silent.
        """
        discarded = len(self._prestart_buffer)
        self._prestart_buffer.clear()
        if discarded and self.ctx is not None:
            self.ctx.logger.warning(
                "MeshCoreAdapter %s: discarded %d pre-start buffered "
                "packet(s) at %s; device-queue frames are never replayed",
                self.adapter_id,
                discarded,
                reason,
            )
        return discarded

    def _on_message(self, packet: dict[str, Any]) -> object | None:
        """Process an inbound MeshCore event payload from the session.

        Classifies the packet, decodes it via the codec, and publishes
        the resulting canonical event inbound.

        This is the **session callback** — it receives plain dicts from
        :class:`~medre.adapters.meshcore.session.MeshCoreSession`, never
        SDK objects. A known duplicate returns a marker to the receive pump.

        Admission is bounded: after successful decode, the callback
        reserves one slot (a non-blocking check on the owner loop) and
        only then commits the dedup key, so a producer-refused packet
        never poisons dedup.  When ``max_pending_ingress_callbacks``
        publication tasks are already pending, the packet is refused
        without admission — no task, no dedup key — producer pressure
        reports ``"overflow"`` with the ``"callback_capacity"`` reason,
        and a rate-limited content-free warning is logged. A refused
        identity stays retryable: its next delivery is re-admitted once capacity
        frees.  Accepted packets report ``"scheduled"``.

        Parameters
        ----------
        packet:
            Raw MeshCore event payload dict.
        """
        # Guard: reject callbacks that arrive after stop() clears _started.
        # This closes the race window between _drain_background_tasks
        # completing and _session.stop() unsubscribing callbacks.
        if not self._started:
            # While start() is in flight, a compatibility SDK or unsolicited event
            # can deliver a frame it already popped from the device
            # queue; buffer it for the post-start flush instead of
            # losing it (see _buffer_prestart_packet).
            if self._starting:
                self._buffer_prestart_packet(packet)
            return None
        if self.ctx is None:
            return None

        try:
            classification = self._classifier.classify(packet)
            self._increment_classifier_counters(classification)

            # Gate: only relay action packets enter the codec pipeline
            if classification.action != "relay":
                return None

            # Dedup: suppress redeliveries of an already-published
            # message identity.  The key is the MEDRE-derived identity
            # digest (identity.py): identical retransmissions share it,
            # distinct same-second messages do not.  OrderedDict bounded
            # to _DEDUP_MAX_SIZE (LRU eviction).  Without
            # sender_timestamp there is no stable identity, so
            # adapter-level dedup is skipped entirely.
            dedup_key: str | None = derive_message_identity(
                sender_id=classification.sender_id,
                channel_index=classification.channel_index,
                sender_timestamp=classification.packet_id,
                txt_type=packet.get("txt_type"),
                text=packet.get("text"),
                is_direct_message=classification.is_direct_message,
            )
            if dedup_key is not None and (
                dedup_key in self._inbound_dedup
                or dedup_key in self._pending_dedup_publications
            ):
                if dedup_key in self._inbound_dedup:
                    self._inbound_dedup.move_to_end(dedup_key)
                if self._pump_permit_pending:
                    # The duplicate may be a delayed delivery from an
                    # earlier fetch. Keep the slot for the outstanding reply.
                    # If this identity is still pending, protect its admission
                    # as well without taking another callback slot.
                    pending = self._pending_dedup_publications.get(dedup_key)
                    if pending is not None:
                        pending[1]()
                return DUPLICATE_MESSAGE

            # Decode before committing dedup key so that decode failures
            # do not suppress redelivery of the same packet.
            contact_label = self._resolve_contact_label(classification.sender_id)
            canonical = self._codec.decode(
                packet,
                contact_label=contact_label,
                local_node_name=self._local_node_name(),
            )

            # Reserve a bounded callback slot BEFORE committing the
            # dedup key: a producer-refused packet must never poison
            # dedup, so a refused identity stays retryable by the radio.
            # A fetched message does not reserve here: its receive pump
            # already reserved this slot before issuing the fetch, and
            # the node cannot redeliver a popped message. The permit is
            # consumed instead and its publication owns the drain until
            # it commits durably — the pump fetches no further message
            # until then; every other (unsolicited) packet still
            # reserves and can still be refused under pressure.
            pump_owned_publication = False
            if self._pump_permit_pending:
                self._pump_permit_pending = False
                pump_owned_publication = True
            elif not self._reserve_callback_slot():
                self._refuse_callback_admission()
                return None

            # Commit dedup key only after successful decode and slot
            # reservation.  The key guards the async publish window
            # against concurrent duplicates.  If publish fails, or the
            # publication task is cancelled before admission,
            # _on_message_async releases the reservation so redelivery
            # is not suppressed.
            dedup_token: object | None = None
            if dedup_key is not None:
                dedup_token = self._commit_dedup_key(dedup_key)

            # Schedule the async publish — _on_message is synchronous
            # so we create a tracked task that's cleaned up on stop().
            publication_started = False
            epoch = self._callback_admission_epoch
            context = self.ctx

            def promote() -> None:
                nonlocal pump_owned_publication
                if not pump_owned_publication:
                    pump_owned_publication = True
                    self._pump_publications += 1

            async def publish() -> None:
                nonlocal publication_started
                publication_started = True
                await self._on_message_async(
                    canonical,
                    dedup_key,
                    dedup_token,
                    retry_admission=lambda: pump_owned_publication,
                )

            publication = publish()
            try:
                task = asyncio.create_task(publication)
            except Exception:
                publication.close()
                # Scheduling failed: free the reserved slot and the
                # provisional key so neither suppresses redelivery.
                self._release_callback_slot()
                if dedup_key is not None:
                    self._release_dedup_key(dedup_key, dedup_token)
                raise
            # A fetched message's publication holds the drain until it
            # commits durably: only one popped message is ever in flight.
            if pump_owned_publication:
                self._pump_publications += 1
            if dedup_key is not None and dedup_token is not None:
                self._pending_dedup_publications[dedup_key] = (dedup_token, promote)

            # A task cancelled before its coroutine first steps never enters
            # _on_message_async's cancellation handler. Retire that still-
            # provisional identity here as well; ownership protects a later
            # redelivery that committed the same identity with a new token.
            # The bounded-admission slot and cancellation accounting are
            # handled by the shared completion callback.
            def retire_publication(done: asyncio.Task[Any]) -> None:
                if dedup_key is not None:
                    self._retire_pending_publication(dedup_key, dedup_token)
                if (
                    done.cancelled()
                    and not publication_started
                    and dedup_key is not None
                ):
                    self._release_dedup_key(dedup_key, dedup_token)
                self._on_background_task_done(
                    epoch,
                    context,
                    done,
                    publication_started=publication_started,
                    pump_owned=pump_owned_publication,
                )

            task.add_done_callback(retire_publication)
            self._background_tasks.add(task)
            self._producer_scheduled_count += 1
            self._report_producer_pressure("scheduled")
        except Exception:
            # Classification or decode failed before admission: a fetched
            # message's permit (if one is pending) must not stay held.
            self._release_fetch_permit(self._callback_admission_epoch)
            if self.ctx is not None:
                self.ctx.logger.exception(
                    "MeshCoreAdapter %s: error processing inbound packet",
                    self.adapter_id,
                )
        return None

    async def _on_message_async(
        self,
        canonical: CanonicalEvent,
        dedup_key: str | None = None,
        dedup_token: object | None = None,
        *,
        retry_admission: Callable[[], bool] | None = None,
    ) -> None:
        """Async handler for messages received via :meth:`_on_message`.

        Publishes the canonical event and logs exceptions from the
        background task.

        Re-checks ``_started`` before publishing to close the race
        window where a task was scheduled by :meth:`_on_message` but
        has not yet executed when :meth:`stop` sets ``_started = False``.

        Cancellation is never swallowed.  A publication task cancelled
        while awaiting ``publish_inbound`` releases its provisional
        adapter reservation and re-raises; durable core dedup remains
        authoritative if admission committed before cancellation; a retransmission of the same message identity is
        then re-admitted instead of being silently suppressed.  The
        release is ownership-checked (see :meth:`_release_dedup_key`)
        so a late stale handler cannot evict a reservation that a
        newer delivery re-committed.  Once ``publish_inbound`` returns,
        the event is admitted: the key stays and must keep suppressing
        redelivery.

        Parameters
        ----------
        canonical:
            The decoded canonical event to publish.
        dedup_key:
            The dedup key committed by :meth:`_on_message` after
            successful decode.  Rolled back on ordinary publish failure, or retirement of a
            retained fetched message, so redelivery is not suppressed.
        dedup_token:
            Ownership token returned by :meth:`_commit_dedup_key` for
            *dedup_key*.  The cancellation path releases the key only
            when the cached entry still belongs to this token.
        retry_admission:
            Retain the one destructively fetched event and retry with capped
            backoff while the current adapter lifecycle remains active. A
            failure that is deterministic for the event — core's validation
            raises ``ValueError`` or ``TypeError`` only for an event that
            can never be admitted — is never retried: the identity and the
            reservation are released and the drain continues. An identity
            that core reports as stored ends the publication:
            ``DuplicateEventError`` keeps the dedup key committed, releases
            the reservation through the ordinary completion path, logs one
            info line, and continues the drain without a retry or a
            published count.
        """
        admitted = False
        epoch = self._callback_admission_epoch
        context = self.ctx
        delay = 1.0
        warned = False
        try:
            while (
                self._started
                and self.ctx is context
                and context is not None
                and epoch == self._callback_admission_epoch
            ):
                try:
                    await self.publish_inbound(canonical)
                except asyncio.CancelledError:
                    raise
                except DuplicateEventError as exc:
                    # Core raises this only when the event_id is stored:
                    # the identity is durable, so the message needs no
                    # handoff and a retry can never succeed. Keep the
                    # dedup key the way an admitted publication keeps it
                    # (the finally below sees ``admitted``); the
                    # reservation and the gate release through the
                    # ordinary completion path and the drain continues.
                    context.logger.info(
                        "MeshCoreAdapter %s: message identity is stored "
                        "(%s); the dedup key stays and the drain continues",
                        self.adapter_id,
                        type(exc).__name__,
                    )
                    admitted = True
                    return
                except Exception as exc:
                    if retry_admission is None or not retry_admission():
                        context.logger.exception(
                            "MeshCoreAdapter %s: error in background publish",
                            self.adapter_id,
                        )
                        return
                    if isinstance(exc, (ValueError, TypeError)):
                        # Deterministic for this event: core's validation and
                        # admission argument checks raise these only for an
                        # event that can never be admitted, so a retry would
                        # stall the drain forever. Release the identity and
                        # the reservation below and let the drain continue;
                        # the popped frame is lost within the documented
                        # per-pop loss bound.
                        context.logger.warning(
                            "MeshCoreAdapter %s: fetched message admission "
                            "refused (%s); the event is never admissible, "
                            "releasing it so the drain continues",
                            self.adapter_id,
                            type(exc).__name__,
                        )
                        return
                    # The node already popped this frame. Keep its canonical
                    # identity and reservation until admission succeeds or
                    # this adapter lifecycle explicitly ends. Never drain the
                    # rest of the native queue into a failing publisher.
                    if not warned:
                        context.logger.warning(
                            "MeshCoreAdapter %s: fetched message admission "
                            "failed (%s); native fetches are paused until "
                            "admission recovers",
                            self.adapter_id,
                            type(exc).__name__,
                        )
                        warned = True
                    await asyncio.sleep(delay)
                    delay = min(delay * 2, 30.0)
                    continue
                admitted = True
                if epoch == self._callback_admission_epoch:
                    self._inbound_published += 1
                    if warned:
                        context.logger.info(
                            "MeshCoreAdapter %s: fetched message admission recovered",
                            self.adapter_id,
                        )
                return
        finally:
            if dedup_key is not None and not admitted:
                self._release_dedup_key(dedup_key, dedup_token)
                self._retire_pending_publication(dedup_key, dedup_token)

    async def simulate_inbound(self, packet: dict[str, Any]) -> None:
        """Simulate an inbound MeshCore event payload for testing.

        Classifies, decodes, and publishes the packet through the same
        path as a real inbound packet.

        While :meth:`start` is in flight (``_starting``), a simulated
        payload is held in the bounded pre-start buffer and flushed
        through the normal path after startup instead of being dropped.
        Post-stop calls keep the lifecycle-stale silent drop.

        Parameters
        ----------
        packet:
            Raw MeshCore event payload dict.

        Raises
        ------
        RuntimeError
            If the adapter has never been started (no context).
        """
        if self.ctx is None:
            raise RuntimeError(
                f"Adapter {self.adapter_id!r} has not been started; "
                "call start() before simulate_inbound()."
            )

        # Lifecycle guard: refuse post-stop calls.  ctx is retained
        # after stop() but _started is cleared — a stale ctx must not
        # be sufficient to publish lifecycle-stale inbound messages.
        if not self._started:
            # Same pre-start buffering as the SDK callback path: while
            # start() is in flight, a simulated payload is flushed after
            # startup instead of being dropped.
            if self._starting:
                self._buffer_prestart_packet(packet)
            return

        classification = self._classifier.classify(packet)
        self._increment_classifier_counters(classification)

        # Gate: only relay action packets enter the codec pipeline
        if classification.action != "relay":
            return

        # Dedup: suppress redeliveries of an already-published message
        # identity (identity.py).  Without sender_timestamp there is no
        # stable identity, so adapter-level dedup is skipped entirely.
        dedup_key: str | None = derive_message_identity(
            sender_id=classification.sender_id,
            channel_index=classification.channel_index,
            sender_timestamp=classification.packet_id,
            txt_type=packet.get("txt_type"),
            text=packet.get("text"),
            is_direct_message=classification.is_direct_message,
        )
        if dedup_key is not None and dedup_key in self._inbound_dedup:
            self._inbound_dedup.move_to_end(dedup_key)
            return

        # Decode and publish before committing dedup key so that
        # failures do not suppress redelivery.
        contact_label = self._resolve_contact_label(classification.sender_id)
        canonical = self._codec.decode(
            packet,
            contact_label=contact_label,
            local_node_name=self._local_node_name(),
        )
        epoch = self._callback_admission_epoch
        await self.publish_inbound(canonical)
        if epoch != self._callback_admission_epoch:
            return
        self._inbound_published += 1

        # Commit dedup key only after successful decode + publish.
        if dedup_key is not None:
            self._commit_dedup_key(dedup_key)

    # -- Diagnostics --------------------------------------------------------

    def _resolve_contact_label(self, sender_id: str | None) -> str | None:
        """Resolve a known-contact label from the session's local store.

        Delegates to :meth:`MeshCoreSession.resolve_contact_label`,
        which performs a synchronous local lookup against the SDK's
        in-memory contacts.  Returns ``None`` when the session is
        unavailable (fake mode or not started) or the sender is not a
        known contact.  Never raises.

        Parameters
        ----------
        sender_id:
            Sender pubkey prefix from the classifier.  May be ``None``
            or empty; both yield ``None``.
        """
        if self._session is None or not sender_id:
            return None
        return self._session.resolve_contact_label(sender_id)

    def _increment_classifier_counters(
        self, classification: ClassificationResult
    ) -> None:
        """Increment aggregate classifier counters based on a ClassificationResult.

        Delegates to :func:`increment_classifier_counters`.
        """
        increment_classifier_counters(self, classification)

    def diagnostics(self) -> dict[str, Any]:
        """Return adapter-level diagnostics composed from session state.

        No secrets, private keys, or raw SDK internals are exposed.
        All values are guaranteed to be JSON-safe primitives.
        """
        base: dict[str, Any] = {
            "adapter_id": self.adapter_id,
            "platform": self.platform,
            "started": self._started,
            "mode": self._config.connection_type,
            "health": self._last_health,
            "health_lifecycle_epoch": self._health_lifecycle_epoch,
            "classifier_packets_seen": self._classifier_packets_seen,
            "classifier_packets_relayed": self._classifier_packets_relayed,
            "classifier_packets_ignored": self._classifier_packets_ignored,
            "classifier_packets_dropped": self._classifier_packets_dropped,
            "classifier_packets_deferred": self._classifier_packets_deferred,
            "classifier_packets_ack_ignored": self._classifier_packets_ack_ignored,
            "classifier_packets_empty_text_ignored": self._classifier_packets_empty_text_ignored,
            "classifier_packets_unknown_deferred": self._classifier_packets_unknown_deferred,
            "classifier_packets_dm_relayed": self._classifier_packets_dm_relayed,
            "classifier_packets_malformed": self._classifier_packets_malformed,
            "inbound_published": self._inbound_published,
            "pending_ingress_callbacks": self._pending_callback_admissions,
            "max_pending_ingress_callbacks": (
                self._config.max_pending_ingress_callbacks
            ),
            "producer_scheduled": self._producer_scheduled_count,
            "producer_overflow": self._producer_overflow_count,
            "producer_cancelled_before_admission": (
                self._producer_cancelled_before_admission_count
            ),
            "prestart_buffered": self._prestart_buffered_count,
            "prestart_flushed": self._prestart_flushed_count,
            "prestart_overflow_dropped": self._prestart_overflow_dropped_count,
        }
        if self._session is not None:
            base["session"] = sanitize_diagnostic_mapping(self._session.diagnostics())
        else:
            base["session"] = {
                "connected": False,
                "reconnecting": False,
                "reconnect_attempts": 0,
                "last_message_time": None,
                "last_error": None,
                "transient_delivery_failures": 0,
                "permanent_delivery_failures": 0,
                "device_name": None,
                "public_key_prefix": None,
                "radio_freq": None,
                "mode": self._config.connection_type,
                "sdk_suggested_timeouts_used": 0,
                "sdk_contact_timeout_count": 0,
                "known_contact_count": 0,
                "last_contact_update_time": None,
            }
        return base

    # -- Startup info -------------------------------------------------------

    def startup_info(self) -> dict[str, object]:
        """Report held node-identity facts for core's startup block.

        Core discovers this optional callable duck-typed on the adapter
        object (``getattr``) and calls it once at the adapter's ready
        transition under a bounded, supervised wait.  Failure or expiry
        only means no startup facts; it never affects readiness.  This
        adapter does not import core symbols for the seam, so it stays
        installable against older cores that never look for it.

        Pure read: the facts are the announce/identity state the adapter
        already holds — the session's self-info snapshot and the
        configured identity fallback, as in
        :meth:`_local_node_name`.  No device or radio I/O, no resource
        acquisition, no session mutation.  Core runs synchronous hooks
        on a worker thread; the method binds the session once and reads
        one coherent identity snapshot. A concurrent refresh cannot mix
        facts from different announcements.

        Row 0 is the node identity: device name and the public-key
        prefix.  The prefix is a published mesh identifier (it appears
        in packet headers and diagnostics), not key material.  Row 1
        carries the radio frequency when the self-info snapshot captured
        one.  Firmware build and battery state are not held at ready
        and are never probed to fill the gap; contact or peer-table
        material is never reported here — startup info is the
        operator's own device identity, not a directory.

        Returns
        -------
        dict[str, object]
            An ordered ``rows`` mapping per the core startup-info
            contract.  Rows with no held facts are omitted; an empty
            row list reports nothing.
        """
        session = self._session
        name, prefix, freq = (
            session.self_info_snapshot() if session is not None else (None, None, None)
        )
        identity: list[dict[str, object]] = []
        name = (
            name.strip()
            if isinstance(name, str) and name.strip()
            else self._config.identity
        )
        if name:
            identity.append({"name": "device_name", "value": name})
        if isinstance(prefix, str) and prefix:
            identity.append(
                {
                    "name": "public_key_prefix",
                    "value": prefix,
                    "label": "pubkey",
                }
            )
        rows: list[list[dict[str, object]]] = []
        if identity:
            rows.append(identity)
        if isinstance(freq, (int, float)) and not isinstance(freq, bool) and freq > 0:
            rows.append(
                [
                    {
                        "name": "radio_freq_mhz",
                        "value": float(freq),
                        "label": "radio",
                    }
                ]
            )
        return {"rows": rows}

    # -- Background task management -----------------------------------------

    async def _drain_background_tasks(self, timeout: float = 5.0) -> None:
        """Cancel and await all tracked background tasks.

        Parameters
        ----------
        timeout:
            Maximum seconds to wait for tasks to finish after cancellation.
        """
        tasks = set(self._background_tasks)
        for task in tasks:
            task.cancel()
        if tasks:
            # wait_for(gather(...)) waits for children to *acknowledge*
            # cancellation and can hang beyond the configured timeout.
            # asyncio.wait enforces the actual stop budget even if an SDK
            # publication suppresses cancellation and keeps running.
            _, abandoned = await asyncio.wait(tasks, timeout=max(0.0, timeout))
            if abandoned and self.ctx is not None:
                self.ctx.logger.warning(
                    "MeshCoreAdapter %s: %d inbound publications did not "
                    "stop within the drain budget",
                    self.adapter_id,
                    len(abandoned),
                )
        self._background_tasks.clear()

    # -- Codec access -------------------------------------------------------

    def get_codec(self) -> MeshCoreCodec:
        """Return the adapter's codec.

        Returns
        -------
        MeshCoreCodec
            The codec instance.
        """
        return self._codec
