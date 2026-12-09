"""Deterministic risk-first position sizing using exact Decimal arithmetic.

The maximum loss at the stop price is fixed first; unit size is derived from it
and rounded strictly downward to the instrument's quantity step so realized stop
loss never exceeds the configured risk budget (excluding external slippage).
"""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal, ROUND_DOWN


@dataclass(frozen=True)
class SizedOrder:
    side: str
    entry: Decimal
    stop: Decimal
    stop_distance: Decimal
    units: Decimal
    notional_value: Decimal
    max_loss_at_stop: Decimal


def _dec(value: str | int | float | Decimal) -> Decimal:
    return value if isinstance(value, Decimal) else Decimal(str(value))


def size_position(
    *,
    risk_budget: str | int | float | Decimal,
    entry: str | int | float | Decimal,
    stop: str | int | float | Decimal,
    side: str = "long",
    qty_step: str | int | float | Decimal = "0.01",
    fee_bps_roundtrip: str | int | float | Decimal = "0",
) -> SizedOrder:
    """Compute a deterministic position size for a fixed risk budget."""
    budget = _dec(risk_budget)
    entry_d = _dec(entry)
    stop_d = _dec(stop)
    step_d = _dec(qty_step)
    fee_rate = _dec(fee_bps_roundtrip) / Decimal("10000")

    if budget <= 0:
        raise ValueError("risk_budget must be positive")
    if entry_d <= 0 or stop_d <= 0:
        raise ValueError("entry and stop must be positive")
    if step_d <= 0:
        raise ValueError("qty_step must be positive")

    side_norm = side.strip().lower()
    if side_norm == "long":
        if stop_d >= entry_d:
            raise ValueError("for a long position, stop must be strictly below entry")
        distance = entry_d - stop_d
    elif side_norm == "short":
        if stop_d <= entry_d:
            raise ValueError("for a short position, stop must be strictly above entry")
        distance = stop_d - entry_d
    else:
        raise ValueError("side must be 'long' or 'short'")

    loss_per_unit = distance + (entry_d * fee_rate)
    raw_steps = (budget / (loss_per_unit * step_d)).to_integral_value(rounding=ROUND_DOWN)
    units = (raw_steps * step_d).quantize(step_d)
    notional = (units * entry_d).quantize(Decimal("0.01"), rounding=ROUND_DOWN)
    max_loss = (units * loss_per_unit).quantize(Decimal("0.01"), rounding=ROUND_DOWN)

    return SizedOrder(
        side=side_norm,
        entry=entry_d,
        stop=stop_d,
        stop_distance=distance,
        units=units,
        notional_value=notional,
        max_loss_at_stop=max_loss,
    )
