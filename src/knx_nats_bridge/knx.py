"""KNX tunnel listener: decode telegrams via DPT, build JSON event, hand off to publisher."""

from __future__ import annotations

import logging
import time
from datetime import UTC, datetime
from typing import Any

from nats_bridge_core import Publisher
from opentelemetry import trace
from xknx import XKNX
from xknx.core import XknxConnectionState
from xknx.dpt import DPTArray, DPTBase, DPTBinary
from xknx.io import ConnectionConfig, ConnectionType
from xknx.telegram import Telegram
from xknx.telegram.address import GroupAddress
from xknx.telegram.apci import GroupValueResponse, GroupValueWrite

from .config import ConnectionType as CfgConnectionType
from .config import Settings, UnmappedPolicy
from .mapping import GAEntry, GroupAddressMapping
from .metrics import Metrics

logger = logging.getLogger(__name__)
_tracer = trace.get_tracer("knx_nats_bridge")


class KnxListener:
    def __init__(
        self,
        settings: Settings,
        mapping: GroupAddressMapping,
        publisher: Publisher,
        metrics: Metrics,
    ) -> None:
        self._settings = settings
        self._mapping = mapping
        self._publisher = publisher
        self._metrics = metrics
        self._xknx: XKNX | None = None

    @property
    def xknx(self) -> XKNX | None:
        return self._xknx

    @property
    def connected(self) -> bool:
        x = self._xknx
        if x is None:
            return False
        try:
            return x.connection_manager.state == XknxConnectionState.CONNECTED
        except Exception:
            return False

    async def start(self) -> None:
        cfg = self._build_connection_config()
        # rate_limit caps outgoing bus telegrams to N/s (xknx sleeps 1/N between
        # sends); shields the shared TP1 bus from writer bursts. 0 = unlimited.
        self._xknx = XKNX(connection_config=cfg, rate_limit=self._settings.knx_rate_limit)
        # match_for_outgoing=True: most IP-Interfaces in tunneling mode don't
        # echo a tunnel's own writes back as L_Data.ind, so the bridge would
        # never see its own writes without this. xknx fires the callback
        # locally, once the interface has confirmed the telegram (L_Data.con).
        self._xknx.telegram_queue.register_telegram_received_cb(
            self._on_telegram, match_for_outgoing=True
        )

        # State hooks for the tunnel_connected gauge.
        self._xknx.connection_manager.register_connection_state_changed_cb(self._on_state)

        logger.info(
            "starting xknx (connection_type=%s, rate_limit=%d telegrams/s)",
            self._settings.knx_connection_type.value,
            self._settings.knx_rate_limit,
        )
        await self._xknx.start()
        self._metrics.tunnel_connected.set(1)

    async def stop(self) -> None:
        if self._xknx is not None:
            try:
                await self._xknx.stop()
            finally:
                self._metrics.tunnel_connected.set(0)

    def _build_connection_config(self) -> ConnectionConfig:
        t = self._settings.knx_connection_type
        if t == CfgConnectionType.TUNNELING_TCP:
            return ConnectionConfig(
                connection_type=ConnectionType.TUNNELING_TCP,
                gateway_ip=self._settings.knx_gateway_host or "",
                gateway_port=self._settings.knx_gateway_port,
            )
        if t == CfgConnectionType.TUNNELING_UDP:
            return ConnectionConfig(
                connection_type=ConnectionType.TUNNELING,
                gateway_ip=self._settings.knx_gateway_host or "",
                gateway_port=self._settings.knx_gateway_port,
                local_ip=self._settings.knx_local_ip,
            )
        # routing
        return ConnectionConfig(
            connection_type=ConnectionType.ROUTING,
            local_ip=self._settings.knx_local_ip,
        )

    def _on_state(self, state: XknxConnectionState) -> None:
        # xknx invokes connection-state callbacks synchronously. Compare against
        # the enum, never by substring: "DISCONNECTED" contains "CONNECTED".
        self._metrics.tunnel_connected.set(1 if state == XknxConnectionState.CONNECTED else 0)
        logger.info("knx tunnel state: %s", state.name)

    def _on_telegram(self, telegram: Telegram) -> None:
        # Only GroupValue Write/Response carry an updated value worth publishing.
        # Read requests (GroupValueRead) and other APCI types are skipped silently.
        apci = telegram.payload
        if not isinstance(apci, (GroupValueWrite, GroupValueResponse)):
            return

        dest = telegram.destination_address
        if not isinstance(dest, GroupAddress):
            return

        ga_str = str(dest)  # "a/b/c" for 3-level GroupAddress style
        parts = ga_str.split("/")
        if len(parts) != 3:
            return

        # The trace starts at the bus; the publish span joins it through the
        # context enqueue() captures.
        with _tracer.start_as_current_span(
            f"knx telegram {ga_str}",
            attributes={"knx.ga": ga_str, "knx.source": str(telegram.source_address)},
        ):
            self._publish_group_value(telegram, apci, ga_str, parts)

    def _publish_group_value(
        self,
        telegram: Telegram,
        apci: GroupValueWrite | GroupValueResponse,
        ga_str: str,
        parts: list[str],
    ) -> None:
        # Count every valid GroupValue telegram and bump the freshness gauge,
        # regardless of mapping coverage. Lets operators see bus activity in
        # /metrics even before/without a ga-catalog.yaml.
        self._metrics.telegrams_received.inc()
        self._metrics.last_telegram_ts.set(time.time())

        entry = self._mapping.get(ga_str)
        if entry is None:
            self._metrics.telegrams_unmapped.inc()
            policy = self._settings.knx_nats_unmapped_policy
            if policy == UnmappedPolicy.SKIP:
                return
            if policy == UnmappedPolicy.WARN:
                logger.warning("unmapped GA: %s (skipping)", ga_str)
                return
            # RAW: publish with a synthetic name/dpt so downstream can still see it.
            entry = GAEntry(name=ga_str, dpt="0.000")
        trace.get_current_span().set_attributes({"knx.name": entry.name, "knx.dpt": entry.dpt})

        dpt_value: Any
        try:
            dpt_value = _decode(apci.value, entry.dpt)
        except Exception as exc:
            self._metrics.publish_errors.labels(reason="other").inc()
            logger.warning("DPT decode failed for %s dpt=%s: %s", ga_str, entry.dpt, exc)
            return

        self._metrics.telegrams_decoded.labels(dpt=entry.dpt).inc()

        prefix = self._settings.nats_subject_prefix
        subject = f"{prefix}.{parts[0]}.{parts[1]}.{parts[2]}"

        payload = {
            "ga": ga_str,
            "name": entry.name,
            "dpt": entry.dpt,
            "value": dpt_value,
            # Source individual address ("area.line.device") of the bus device
            # that sent the telegram — lets downstream answer "who set this GA".
            "source": str(telegram.source_address),
            "ts": _now_rfc3339_micros(),
        }
        # Sync callback context: hand off to the publisher's bounded queue.
        # A single worker drains it, so events publish in bus order and a NATS
        # outage can't pile up unbounded in-flight tasks.
        self._publisher.enqueue(None, subject, payload)


def _decode(raw_value: Any, dpt: str) -> Any:
    """Decode a KNX payload value using xknx's DPT transcoders.

    raw_value is typically DPTBinary (1-bit up to 6-bit) or DPTArray (multi-byte).
    If the DPT is unknown (e.g. RAW policy for unmapped GAs), return a raw
    representation: int for DPTBinary, list[int] for DPTArray.
    """
    transcoder = DPTBase.parse_transcoder(dpt)
    if transcoder is None:
        if isinstance(raw_value, DPTBinary):
            return int(raw_value.value)
        if isinstance(raw_value, DPTArray):
            return list(raw_value.value)
        return None
    value = transcoder.from_knx(raw_value)
    return _jsonable(value)


def _jsonable(value: Any) -> Any:
    # xknx DPTs sometimes return tuples, dataclasses, enums. Collapse to JSON-native.
    if hasattr(value, "value"):
        return _jsonable(value.value)
    if isinstance(value, (bool, int, float, str)) or value is None:
        return value
    if isinstance(value, (list, tuple)):
        return [_jsonable(v) for v in value]
    if isinstance(value, dict):
        return {str(k): _jsonable(v) for k, v in value.items()}
    return str(value)


def _now_rfc3339_micros() -> str:
    # Python datetime gives microsecond precision; RFC3339 allows arbitrary
    # fractional digit count. Downstream can widen to nanoseconds if needed.
    return datetime.now(UTC).isoformat(timespec="microseconds").replace("+00:00", "Z")
