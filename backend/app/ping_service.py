import asyncio
import logging
from dataclasses import dataclass
from typing import List

from icmplib import async_ping

from app.config import settings

logger = logging.getLogger("netmonitor.ping")


@dataclass
class PingOutcome:
    ip: str
    packets_sent: int
    packets_received: int
    loss_pct: float
    rtt_min_ms: float | None
    rtt_avg_ms: float | None
    rtt_max_ms: float | None
    is_alive: bool


def _failed(target: str) -> PingOutcome:
    return PingOutcome(target, settings.ping_count, 0, 100.0, None, None, None, False)


async def _ping_one(target: str, sem: asyncio.Semaphore) -> PingOutcome:
    """Ping isolado: falha (DNS, socket, etc.) de um host nunca afeta os outros."""
    async with sem:
        try:
            host = await async_ping(
                target,
                count=settings.ping_count,
                interval=0.3,
                timeout=1.5,
                privileged=True,
            )
        except Exception as exc:
            logger.warning("Ping falhou para %s: %s", target, exc)
            return _failed(target)

    return PingOutcome(
        ip=target,
        packets_sent=host.packets_sent,
        packets_received=host.packets_received,
        loss_pct=round(host.packet_loss * 100, 1),
        rtt_min_ms=host.min_rtt if host.is_alive else None,
        rtt_avg_ms=host.avg_rtt if host.is_alive else None,
        rtt_max_ms=host.max_rtt if host.is_alive else None,
        is_alive=host.is_alive,
    )


async def ping_batch(targets: List[str]) -> dict[str, PingOutcome]:
    """
    Pinga IPs ou hostnames com concorrência limitada. O resultado é indexado
    pelo valor cadastrado (IP ou hostname), não pelo IP resolvido.
    """
    if not targets:
        return {}
    sem = asyncio.Semaphore(settings.ping_concurrency)
    unique = list(dict.fromkeys(targets))
    outcomes = await asyncio.gather(*(_ping_one(t, sem) for t in unique))
    return dict(zip(unique, outcomes))
