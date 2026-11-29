"""bsafe-sim: the Condense Input Connector that plays the simulated depot.

What it does, in plain terms:
  1. Reads its settings from environment variables (ENVs) you fill in when you
     deploy it in Condense.
  2. Every `SIM_TICK_REAL_S` real seconds it advances the simulated depot by one
     step and publishes the resulting events (JSON) to the Kafka topic named by
     PUBLISH_TOPIC.
  3. If COMMAND_TOPIC is set, it also listens on that topic for trouble-making
     commands such as "cap:300" or "charger_fault:CH-01".
  4. If SIM_AUTOPLAY=true it plays the built-in scripted "storm night" by itself,
     so the demo works even if nothing can send commands from outside.

The Kafka library (confluent-kafka) is imported only when actually connecting,
so the logic can be tested here without Kafka. Secrets (SASL_PASSWORD) come
from masked ENVs and are never logged.
"""
from __future__ import annotations

import json
import logging
import os
import signal
import sys
import time
from datetime import datetime, timezone
from dataclasses import dataclass
from typing import Callable, Dict, List, Mapping, Optional, Protocol, Tuple

from core.simulator import DEMO_CAP_KW, DepotSimulator, demo_simulator

log = logging.getLogger("bsafe-sim")


# ---------------------------------------------------------------- configuration
class ConfigError(ValueError):
    """Raised with a list of every problem, so one deploy attempt finds them all."""


def _bool(v: str) -> bool:
    return v.strip().lower() in ("1", "true", "yes", "on")


@dataclass(frozen=True)
class Config:
    bootstrap_servers: str
    publish_topic: str
    command_topic: str = ""            # empty = do not listen for commands
    security_protocol: str = "PLAINTEXT"
    sasl_mechanism: str = ""
    sasl_username: str = ""
    sasl_password: str = ""
    group_id: str = "chameleon_bsafe_sim_commands"
    seed: int = 7
    n_vehicles: int = 40
    n_chargers: int = 8
    cap_kw: float = DEMO_CAP_KW
    dt_s: float = 60.0                 # simulated seconds per step
    tick_real_s: float = 1.0           # real seconds between steps
    autoplay: bool = True              # play the built-in storm night
    chaos_rate: float = 0.0            # 0..1 share of messy messages
    max_steps: int = 0                 # 0 = run until stopped
    depot_id: str = "D1"
    loop_nights: bool = False          # replay the night again and again, clock moving forward
    loop_linger_min: float = 60.0      # simulated minutes to keep going after the last bus leaves
    start_day: int = -1                # -1 = pick from the wall clock (safe across restarts)

    @staticmethod
    def from_env(env: Mapping[str, str]) -> "Config":
        problems: List[str] = []

        def get(name: str, default: str = "") -> str:
            return env.get(name, default).strip()

        def num(name: str, default: float, lo: float, hi: float, cast=float):
            raw = get(name)
            if raw == "":
                return cast(default)
            try:
                v = cast(raw)
            except ValueError:
                problems.append(f"{name}={raw!r} is not a number")
                return cast(default)
            if not (lo <= v <= hi):
                problems.append(f"{name}={v} outside [{lo}, {hi}]")
            return v

        bootstrap = get("BOOTSTRAP_SERVERS")
        topic = get("PUBLISH_TOPIC")
        if not bootstrap:
            problems.append("BOOTSTRAP_SERVERS is required")
        if not topic:
            problems.append("PUBLISH_TOPIC is required")
        proto = get("SECURITY_PROTOCOL", "PLAINTEXT").upper()
        if proto not in ("PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL"):
            problems.append(f"SECURITY_PROTOCOL={proto!r} not one of PLAINTEXT/SSL/SASL_PLAINTEXT/SASL_SSL")
        mech = get("SASL_MECHANISM").upper()
        if proto.startswith("SASL") and (not mech or not get("SASL_USERNAME") or not get("SASL_PASSWORD")):
            problems.append("SASL_MECHANISM, SASL_USERNAME and SASL_PASSWORD are required with a SASL protocol")
        cfg = Config(
            bootstrap_servers=bootstrap, publish_topic=topic,
            command_topic=get("COMMAND_TOPIC"), security_protocol=proto, sasl_mechanism=mech,
            sasl_username=get("SASL_USERNAME"), sasl_password=get("SASL_PASSWORD"),
            group_id=get("GROUP_ID", "chameleon_bsafe_sim_commands"),
            seed=num("SIM_SEED", 7, 0, 10**9, int),
            n_vehicles=num("SIM_N_VEHICLES", 40, 1, 500, int),
            n_chargers=num("SIM_N_CHARGERS", 8, 1, 100, int),
            cap_kw=num("SIM_CAP_KW", DEMO_CAP_KW, 0, 1e6),
            dt_s=num("SIM_DT_S", 60, 1, 3600),
            tick_real_s=num("SIM_TICK_REAL_S", 1.0, 0.0, 3600),
            autoplay=_bool(get("SIM_AUTOPLAY", "true")),
            chaos_rate=num("SIM_CHAOS", 0.0, 0.0, 1.0),
            max_steps=num("SIM_MAX_STEPS", 0, 0, 10**9, int),
            depot_id=get("DEPOT_ID", "D1") or "D1",
            loop_nights=_bool(get("SIM_LOOP", "false")),
            loop_linger_min=num("SIM_LOOP_LINGER_MIN", 60, 0, 600),
            start_day=num("SIM_START_DAY", -1, -1, 10**6, int))
        if problems:
            raise ConfigError("; ".join(problems))
        return cfg

    def kafka_conf(self) -> Dict[str, object]:
        """Settings for the Kafka client. The password is only placed here, never logged."""
        conf: Dict[str, object] = {"bootstrap.servers": self.bootstrap_servers,
                                   "security.protocol": self.security_protocol,
                                   "client.id": "bsafe-sim"}
        if self.security_protocol.startswith("SASL"):
            conf.update({"sasl.mechanism": self.sasl_mechanism,
                         "sasl.username": self.sasl_username,
                         "sasl.password": self.sasl_password})
        return conf

    def safe_summary(self) -> str:
        return (f"topic={self.publish_topic} commands={self.command_topic or 'off'} "
                f"autoplay={self.autoplay} seed={self.seed} vehicles={self.n_vehicles} "
                f"chargers={self.n_chargers} cap={self.cap_kw} dt={self.dt_s}s "
                f"tick={self.tick_real_s}s chaos={self.chaos_rate} protocol={self.security_protocol} "
                f"loop={self.loop_nights}")


# ---------------------------------------------------------------- transport
class Publisher(Protocol):
    def send(self, topic: str, key: str, value: bytes) -> None: ...
    def flush(self) -> None: ...


class CommandSource(Protocol):
    def poll(self) -> List[str]: ...
    def close(self) -> None: ...


class NoCommands:
    def poll(self) -> List[str]:
        return []

    def close(self) -> None:
        pass


class KafkaPublisher:
    """Real publisher (confluent-kafka). Imported lazily so tests need no Kafka."""

    def __init__(self, cfg: Config):
        from confluent_kafka import Producer          # noqa: WPS433 (deliberate lazy import)
        conf = cfg.kafka_conf()
        conf.update({"acks": "all", "linger.ms": 20, "compression.type": "lz4"})
        self._p = Producer(conf)
        self.failed = 0

    def _on_delivery(self, err, _msg) -> None:
        if err is not None:
            self.failed += 1
            log.warning("delivery failed: %s", err)

    def send(self, topic: str, key: str, value: bytes) -> None:
        while True:
            try:
                self._p.produce(topic, value=value, key=key, on_delivery=self._on_delivery)
                break
            except BufferError:                       # local queue full: let it drain
                self._p.poll(0.2)
        self._p.poll(0)

    def flush(self) -> None:
        self._p.flush(10)


class KafkaCommandSource:
    """Reads commands from a topic. Accepts plain text ('cap:300') or a JSON
    control envelope ({"type":"control","payload":{"command":"cap:300"}})."""

    def __init__(self, cfg: Config):
        from confluent_kafka import Consumer
        conf = cfg.kafka_conf()
        conf.update({"group.id": cfg.group_id, "auto.offset.reset": "latest",
                     "enable.auto.commit": True})
        self._c = Consumer(conf)
        self._c.subscribe([cfg.command_topic])

    def poll(self) -> List[str]:
        out: List[str] = []
        for _ in range(100):                          # drain what is waiting, never block long
            msg = self._c.poll(0)
            if msg is None:
                break
            if msg.error():
                log.warning("command consumer error: %s", msg.error())
                continue
            cmd = parse_command(msg.value())
            if cmd:
                out.append(cmd)
        return out

    def close(self) -> None:
        self._c.close()


def parse_command(raw: Optional[bytes]) -> str:
    """Extract a command string from a message value. Returns '' if unusable."""
    if not raw:
        return ""
    try:
        text = raw.decode("utf-8").strip()
    except UnicodeDecodeError:
        return ""
    if text.startswith("{"):
        try:
            obj = json.loads(text)
            return str(obj.get("payload", {}).get("command", "")).strip()
        except (json.JSONDecodeError, AttributeError):
            return ""
    return text


# ---------------------------------------------------------------- the loop
@dataclass
class Stats:
    steps: int = 0
    messages: int = 0
    commands_applied: int = 0
    commands_rejected: int = 0


# A fixed point in the past (2026-11-29 00:00 in India). The wall-clock based
# start day and sequence base count up from here, so the numbers stay small.
_ANCHOR = datetime(2026, 11, 28, 18, 30, tzinfo=timezone.utc).timestamp()


def auto_start_day(now: Optional[float] = None) -> int:
    """Which simulated day to start on when none is configured: one day per real
    minute since the anchor. A restarted simulator therefore always begins on a
    LATER day than any earlier run, so the pipeline's event-time clock never has
    to go backwards (a night takes about 15 real minutes, a day passes per minute)."""
    return max(0, int(((time.time() if now is None else now) - _ANCHOR) // 60))


def auto_seq_base(now: Optional[float] = None) -> int:
    """First message counter for a fresh process. Counters must never repeat across
    restarts (the input checker drops repeats as duplicates), so start high:
    100 per real second is faster than any run can use them."""
    return max(0, int(((time.time() if now is None else now) - _ANCHOR))) * 100


def build_sim(cfg: Config, day_offset: int = 0, seq_start: int = 0) -> DepotSimulator:
    kw = dict(seed=cfg.seed, n_vehicles=cfg.n_vehicles, n_chargers=cfg.n_chargers,
              cap_kw=cfg.cap_kw, dt=cfg.dt_s, chaos_rate=cfg.chaos_rate, depot_id=cfg.depot_id,
              day_offset=day_offset, seq_start=seq_start)
    if cfg.autoplay:
        return demo_simulator(**kw)
    return DepotSimulator(**kw)


def run(cfg: Config, publisher: Publisher, commands: CommandSource,
        sim: Optional[DepotSimulator] = None,
        sleep: Callable[[float], None] = time.sleep,
        should_stop: Callable[[], bool] = lambda: False) -> Stats:
    day = (cfg.start_day if cfg.start_day >= 0 else auto_start_day()) if cfg.loop_nights else max(cfg.start_day, 0)
    seq0 = auto_seq_base() if cfg.loop_nights else 0
    sim = sim or build_sim(cfg, day_offset=day, seq_start=seq0)
    stats = Stats()
    nights = 1
    log.info("starting: %s", cfg.safe_summary())
    if cfg.loop_nights:
        log.info("looping nights: first night on simulated day %d", day)
    while not should_stop():
        for cmd in commands.poll():
            try:
                sim.apply_command(cmd)
                stats.commands_applied += 1
                log.info("command applied: %s", cmd)
            except ValueError as e:
                stats.commands_rejected += 1
                log.warning("command rejected: %s", e)
        for key, value in sim.keyed_step():
            publisher.send(cfg.publish_topic, key, value)
            stats.messages += 1
        stats.steps += 1
        if stats.steps % 60 == 0:
            log.info("step %d, %d messages, sim time %.2f h", stats.steps, stats.messages, sim.t / 3600.0)
        if cfg.max_steps and stats.steps >= cfg.max_steps:
            break
        if cfg.loop_nights and sim.t > sim.last_departure() + cfg.loop_linger_min * 60.0:
            # The night is over and everyone has left: begin the next one a day
            # later. Message counters carry on, so nothing is mistaken for a repeat.
            day += 1
            nights += 1
            seqs = sim._seq
            sim = build_sim(cfg, day_offset=day, seq_start=seq0)
            sim._seq = seqs
            log.info("night %d begins (simulated day %d)", nights, day)
        sleep(cfg.tick_real_s)
    publisher.flush()
    log.info("stopped after %d steps, %d messages, %d night(s)", stats.steps, stats.messages, nights)
    return stats


def main(env: Optional[Mapping[str, str]] = None) -> int:
    logging.basicConfig(level=logging.INFO, stream=sys.stdout,
                        format="%(asctime)s %(levelname)s %(name)s %(message)s")
    try:
        cfg = Config.from_env(env if env is not None else os.environ)
    except ConfigError as e:
        log.error("bad configuration: %s", e)
        return 2
    stop = {"flag": False}

    def _halt(_sig, _frm):
        stop["flag"] = True

    signal.signal(signal.SIGTERM, _halt)
    signal.signal(signal.SIGINT, _halt)
    publisher = KafkaPublisher(cfg)
    commands: CommandSource = KafkaCommandSource(cfg) if cfg.command_topic else NoCommands()
    try:
        run(cfg, publisher, commands, should_stop=lambda: stop["flag"])
    finally:
        commands.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
