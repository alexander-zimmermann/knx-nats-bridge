"""NATS-to-KNX writer: mapped subjects by rule, and write commands checked against the catalog."""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import time
from typing import Any

from nats.aio.client import Client as NatsClient
from nats.aio.msg import Msg
from nats.aio.subscription import Subscription
from nats.errors import TimeoutError as NATSTimeoutError
from nats.js import JetStreamContext
from nats.js.api import ConsumerConfig, DeliverPolicy
from nats.js.errors import NotFoundError
from nats_bridge_core import connect, tracing
from opentelemetry import trace
from opentelemetry.trace import StatusCode
from xknx import XKNX
from xknx.core import XknxConnectionState
from xknx.dpt import DPTArray, DPTBase, DPTBinary
from xknx.telegram import Telegram
from xknx.telegram.address import GroupAddress
from xknx.telegram.apci import GroupValueRead, GroupValueResponse, GroupValueWrite

from .config import Settings
from .mapping import GroupAddressMapping
from .metrics import Metrics
from .writer_rules import WriterRule, WriterRules, extract_value

logger = logging.getLogger(__name__)
_tracer = trace.get_tracer("knx_nats_bridge")

# Per-subject timeout when seeding the responder cache from JetStream at startup.
# Short so a cold/missing stream doesn't stall "bridge is up"; seeds run in parallel.
_SEED_FETCH_TIMEOUT_SECONDS = 2.0


class Writer:
    def __init__(
        self,
        settings: Settings,
        rules: WriterRules,
        catalog: GroupAddressMapping,
        xknx: XKNX,
        metrics: Metrics,
    ) -> None:
        self._settings = settings
        self._rules = rules
        self._catalog = catalog
        # Write commands arrive on <prefix>.command.<a>.<b>.<c>.
        self._command_prefix = f"{settings.nats_subject_prefix}.command."
        self._xknx = xknx
        self._metrics = metrics
        self._nc: NatsClient | None = None
        self._js: JetStreamContext | None = None
        self._subs: list[Subscription] = []
        # Last value written per GA, for the deadband filter (_should_write).
        # Empty on start so every GA gets one fresh write after a restart.
        self._last_written: dict[str, Any] = {}
        # GA -> rule index for the read responder: the first rule per GA supplies
        # the DPT used to encode the cached value into a GroupValueResponse.
        self._rule_by_ga: dict[str, WriterRule] = {}
        for r in rules:
            self._rule_by_ga.setdefault(r.ga, r)
        # Handle for the responder's telegram callback, so stop() can unregister it.
        self._read_cb: Any = None

    @property
    def is_connected(self) -> bool:
        return bool(self._nc and self._nc.is_connected)

    async def start(self) -> None:
        self._nc = await connect(
            self._settings.nats_servers_list,
            name="knx-nats-bridge writer",
            connected=lambda up: self._metrics.writer_nats_connected.set(int(up)),
            **self._settings.nats_auth_kwargs(),
        )
        self._js = self._nc.jetstream()
        logger.info(
            "writer listening on %d subjects (%d rules)",
            len(self._rules.subjects()),
            len(self._rules),
        )

        # Prime the read-responder cache from JetStream before going live, so reads
        # right after a restart get answered. Best-effort: never blocks startup.
        try:
            await self._seed_last_written()
        except Exception:
            logger.exception("seed: unexpected error while seeding responder cache")

        for subject in self._rules.subjects():
            sub = await self._nc.subscribe(subject, cb=self._on_message)
            self._subs.append(sub)
            logger.info("writer subscribed: %s", subject)

        # Core subscription without a queue group: a command is a request this
        # one bridge answers. The subscribe permission is the switch. Three
        # tokens, like the telegram subjects: no other address shape arrives.
        command_subject = self._command_prefix + "*.*.*"
        self._subs.append(await self._nc.subscribe(command_subject, cb=self._on_command))
        logger.info("writer subscribed: %s", command_subject)

        if self._settings.bridge_read_responder_enabled:
            # Answer GroupValueRead for the GAs we write. Filter to those GAs so
            # the callback never fires for foreign traffic. match_for_outgoing is
            # False: we react only to reads from the bus, never to our own response.
            self._read_cb = self._xknx.telegram_queue.register_telegram_received_cb(
                self._on_read_request,
                group_addresses=[GroupAddress(ga) for ga in self._rule_by_ga],
                match_for_outgoing=False,
            )
            logger.info("read responder enabled for %d group addresses", len(self._rule_by_ga))

    async def stop(self) -> None:
        if self._read_cb is not None:
            try:
                self._xknx.telegram_queue.unregister_telegram_received_cb(self._read_cb)
            except Exception:
                logger.exception("error unregistering read-responder callback")
            self._read_cb = None
        for sub in self._subs:
            try:
                await sub.unsubscribe()
            except Exception:
                logger.exception("error unsubscribing %s", sub.subject)
        self._subs.clear()
        if self._nc and self._nc.is_connected:
            try:
                await self._nc.drain()
            except Exception:
                logger.exception("error draining writer NATS client")
        self._metrics.writer_nats_connected.set(0)

    async def _on_message(self, msg: Msg) -> None:
        # Joins the trace the publisher put into the NATS headers.
        with tracing.consumer_span(msg):
            await self._handle(msg)

    async def _handle(self, msg: Msg) -> None:
        subject = msg.subject
        start = time.monotonic()
        try:
            payload = json.loads(msg.data) if msg.data else {}
        except json.JSONDecodeError:
            self._metrics.knx_write_errors.labels(reason="bad_json").inc()
            trace.get_current_span().set_status(StatusCode.ERROR, "bad_json")
            logger.warning("writer: non-JSON message on %s", subject)
            return

        # One subject may fan out to several GAs (e.g. boiler_data mirrors
        # both burner-status and DHW-state); process each rule in order.
        for rule in self._rules.for_subject(subject):
            with _tracer.start_as_current_span(
                f"knx write {rule.ga}", attributes={"knx.ga": rule.ga, "knx.dpt": rule.dpt}
            ) as span:
                outcome = await self._apply(rule, payload)
                span.set_attribute("knx.outcome", outcome)
                if outcome not in ("ok", "suppressed"):
                    span.set_status(StatusCode.ERROR, outcome)

        self._metrics.knx_write_duration.observe(time.monotonic() - start)

    async def _apply(self, rule: WriterRule, payload: dict[str, Any]) -> str:
        """Apply one rule; returns "ok", "suppressed", or the error reason."""
        try:
            raw_value = extract_value(payload, rule.payload_path)
        except (KeyError, ValueError) as exc:
            self._metrics.knx_write_errors.labels(reason="payload_path").inc()
            logger.warning(
                "writer: cannot extract %s from %s payload: %s",
                rule.payload_path,
                rule.subject,
                exc,
            )
            return "payload_path"

        # Deadband barrier: drop bus-spamming jitter before encoding/sending.
        if not self._should_write(rule, raw_value):
            self._metrics.knx_writes.labels(
                subject=rule.subject, ga=rule.ga, outcome="suppressed"
            ).inc()
            logger.debug(
                "writer: suppressed (deadband) %s -> ga=%s value=%r",
                rule.subject,
                rule.ga,
                raw_value,
            )
            return "suppressed"

        try:
            dpt_payload = _encode_for_dpt(raw_value, rule.dpt)
        except Exception as exc:
            self._metrics.knx_write_errors.labels(reason="dpt_encode").inc()
            logger.warning(
                "writer: cannot encode value %r for DPT %s (subject=%s, ga=%s): %s",
                raw_value,
                rule.dpt,
                rule.subject,
                rule.ga,
                exc,
            )
            return "dpt_encode"

        telegram = Telegram(
            destination_address=GroupAddress(rule.ga),
            payload=GroupValueWrite(dpt_payload),
        )
        try:
            await self._xknx.telegrams.put(telegram)
        except Exception:
            self._metrics.knx_writes.labels(subject=rule.subject, ga=rule.ga, outcome="error").inc()
            self._metrics.knx_write_errors.labels(reason="bus").inc()
            logger.exception("writer: bus write failed for ga=%s", rule.ga)
            return "bus"

        # Record only after a successful send so the deadband measures against
        # the last value actually on the bus (a failed write retries next time).
        self._last_written[rule.ga] = raw_value
        self._metrics.knx_writes.labels(subject=rule.subject, ga=rule.ga, outcome="ok").inc()
        logger.debug(
            "writer: %s -> ga=%s dpt=%s value=%r",
            rule.subject,
            rule.ga,
            rule.dpt,
            raw_value,
        )
        return "ok"

    async def _on_command(self, msg: Msg) -> None:
        """Answer one write command: accepted with its telegram queued, or rejected.

        A command never passes through the rules: no responder entry, no
        last-written cache, no deadband. It shares only the telegram queue.
        """
        ga = msg.subject.removeprefix(self._command_prefix).replace(".", "/")
        # Joins the trace the requester put into the NATS headers.
        with (
            tracing.consumer_span(msg),
            _tracer.start_as_current_span(f"knx command {ga}", attributes={"knx.ga": ga}) as span,
        ):
            checked = self._check_command(ga, msg.data)
            reply: dict[str, str]
            if isinstance(checked, Telegram):
                await self._xknx.telegrams.put(checked)
                reply = {"outcome": "accepted"}
                logger.info("command accepted: ga=%s", ga)
            else:
                reply = {"outcome": "rejected", "reason": checked}
                span.set_attribute("knx.reason", checked)
                span.set_status(StatusCode.ERROR, checked)
                logger.warning("command rejected: ga=%s reason=%s", ga, checked)
            span.set_attribute("knx.outcome", reply["outcome"])
            self._metrics.knx_commands.labels(outcome=reply["outcome"]).inc()
            await msg.respond(json.dumps(reply).encode())

    def _check_command(self, ga: str, data: bytes) -> Telegram | str:
        """The telegram a write command asks for, or the reason it is rejected."""
        try:
            payload = json.loads(data)
            value, dpt = payload["value"], payload["dpt"]
        except ValueError, TypeError, KeyError:
            return "bad_payload"
        entry = self._catalog.get(ga)
        if entry is None:
            return "unknown_ga"
        if not entry.writable:
            return "not_writable"
        if dpt != entry.dpt:
            return "dpt_mismatch"
        # xknx drops outgoing telegrams while the tunnel is down.
        if self._xknx.connection_manager.state != XknxConnectionState.CONNECTED:
            return "tunnel_down"
        try:
            # No truthy coercion as for the rules: the value must fit its DPT.
            encoded = _transcoder(entry.dpt).to_knx(value)
        except Exception:
            return "dpt_encode"
        return Telegram(destination_address=GroupAddress(ga), payload=GroupValueWrite(encoded))

    def _on_read_request(self, telegram: Telegram) -> None:
        """Answer a GroupValueRead for a written GA with the last value put on the bus.

        Sync callback (xknx invokes telegram_received_cbs synchronously). Sending
        uses put_nowait on the unbounded telegram queue, so no await is needed; the
        outgoing GroupValueResponse is still paced by the bus rate limit.
        """
        if not isinstance(telegram.payload, GroupValueRead):
            return
        dest = telegram.destination_address
        if not isinstance(dest, GroupAddress):
            return
        ga = str(dest)
        rule = self._rule_by_ga.get(ga)
        if rule is None:
            return  # not a GA we own; the group_addresses filter should exclude it
        if ga not in self._last_written:
            # No value cached yet (e.g. right after a restart, before the first
            # write for this GA). Stay silent rather than answer with a guess.
            self._metrics.knx_read_responses.labels(ga=ga, outcome="no_value").inc()
            logger.debug("read responder: no cached value for ga=%s yet", ga)
            return
        try:
            dpt_payload = _encode_for_dpt(self._last_written[ga], rule.dpt)
        except Exception:
            self._metrics.knx_read_responses.labels(ga=ga, outcome="error").inc()
            logger.exception("read responder: cannot encode cached value for ga=%s", ga)
            return
        response = Telegram(destination_address=dest, payload=GroupValueResponse(dpt_payload))
        try:
            self._xknx.telegrams.put_nowait(response)
        except Exception:
            self._metrics.knx_read_responses.labels(ga=ga, outcome="error").inc()
            logger.exception("read responder: failed to enqueue response for ga=%s", ga)
            return
        self._metrics.knx_read_responses.labels(ga=ga, outcome="ok").inc()
        logger.debug("read responder: answered ga=%s value=%r", ga, self._last_written[ga])

    async def _seed_last_written(self) -> None:
        """Prime the responder cache from JetStream's last value per flagged subject.

        Cache-only: fills ``_last_written`` so a GroupValueRead can be answered right
        after a restart; it does NOT write to the bus. Subjects are seeded in parallel
        and every per-subject failure is logged/counted rather than raised.
        """
        subjects = self._rules.seed_subjects()
        if not subjects:
            return
        logger.info("seeding read-responder cache from JetStream for %d subjects", len(subjects))
        await asyncio.gather(*(self._seed_subject(subject) for subject in subjects))

    async def _seed_subject(self, subject: str) -> None:
        assert self._js is not None
        try:
            sub = await self._js.pull_subscribe(
                subject,
                config=ConsumerConfig(deliver_policy=DeliverPolicy.LAST_PER_SUBJECT),
            )
        except NotFoundError:
            # No JetStream stream covers this subject — nothing to seed from.
            self._metrics.knx_seed.labels(subject=subject, outcome="no_stream").inc()
            logger.warning("seed: no JetStream stream for subject %s", subject)
            return
        except Exception:
            self._metrics.knx_seed.labels(subject=subject, outcome="error").inc()
            logger.exception("seed: cannot create consumer for subject %s", subject)
            return

        try:
            msgs = await sub.fetch(1, timeout=_SEED_FETCH_TIMEOUT_SECONDS)
        except NATSTimeoutError:
            # Stream exists but holds no message for this subject yet.
            self._metrics.knx_seed.labels(subject=subject, outcome="no_message").inc()
            logger.debug("seed: no message for subject %s yet", subject)
            return
        except Exception:
            self._metrics.knx_seed.labels(subject=subject, outcome="error").inc()
            logger.exception("seed: fetch failed for subject %s", subject)
            return
        finally:
            with contextlib.suppress(Exception):
                await sub.unsubscribe()

        if not msgs:
            self._metrics.knx_seed.labels(subject=subject, outcome="no_message").inc()
            return
        msg = msgs[0]
        with contextlib.suppress(Exception):
            await msg.ack()
        self._apply_seed(subject, msg.data)

    def _apply_seed(self, subject: str, data: bytes) -> None:
        try:
            payload = json.loads(data) if data else {}
        except json.JSONDecodeError:
            self._metrics.knx_seed.labels(subject=subject, outcome="error").inc()
            logger.warning("seed: non-JSON last message on %s", subject)
            return
        for rule in self._rules.for_subject(subject):
            if not rule.seed_on_start:
                continue
            try:
                value = extract_value(payload, rule.payload_path)
                # Validate it encodes for this DPT; the responder encodes on demand.
                _encode_for_dpt(value, rule.dpt)
            except Exception:
                self._metrics.knx_seed.labels(subject=subject, outcome="error").inc()
                logger.warning(
                    "seed: cannot extract/encode %s for ga=%s (subject=%s)",
                    rule.payload_path,
                    rule.ga,
                    subject,
                )
                continue
            self._last_written[rule.ga] = value
            self._metrics.knx_seed.labels(subject=subject, outcome="ok").inc()
            logger.debug("seed: ga=%s value=%r from %s", rule.ga, value, subject)

    def _should_write(self, rule: WriterRule, new: Any) -> bool:
        """Deadband: decide whether `new` differs enough from the last write.

        - First value per GA always writes (fresh state after restart).
        - No thresholds configured -> always write (cyclic-refresh semantics).
        - Numeric value -> write only when it moved past
          max(min_delta, min_delta_pct/100 * |last|). Comparing against the
          last *sent* value means slow drift still eventually crosses the band.
        - bool / non-numeric -> plain change check.
        """
        if rule.ga not in self._last_written:
            return True
        if rule.min_delta is None and rule.min_delta_pct is None:
            return True
        last = self._last_written[rule.ga]
        if _is_number(new) and _is_number(last):
            band = max(rule.min_delta or 0.0, (rule.min_delta_pct or 0.0) / 100.0 * abs(last))
            return bool(abs(new - last) > band)
        return bool(new != last)


def _is_number(value: Any) -> bool:
    """True for int/float but not bool (bool is an int subclass in Python)."""
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _transcoder(dpt: str) -> type[DPTBase]:
    transcoder = DPTBase.parse_transcoder(dpt)
    if transcoder is None:
        raise ValueError(f"unknown DPT {dpt!r}")
    return transcoder


def _encode_for_dpt(value: Any, dpt: str) -> DPTArray | DPTBinary:
    """Encode a Python value to a DPTArray/DPTBinary payload for the given DPT."""
    transcoder = _transcoder(dpt)
    # DPT main 1.xxx is 1-bit boolean; xknx accepts bool/int. Anything truthy
    # becomes 1 to keep mappings tolerant ($.score returning 0/100 both work).
    main = int(dpt.split(".", 1)[0])
    if main == 1:
        value = bool(value)
    return transcoder.to_knx(value)
