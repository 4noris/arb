"""Validated operator policy. No setting here certifies or bypasses live execution."""
from datetime import datetime, time
from decimal import Decimal
from typing import Annotated, Literal
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

Positive = Annotated[Decimal, Field(gt=0, le=1000000000, max_digits=18, decimal_places=8, allow_inf_nan=False)]
Nonnegative = Annotated[Decimal, Field(ge=0, le=1000000000, max_digits=18, decimal_places=8, allow_inf_nan=False)]


class StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)


class AccountPolicy(StrictModel):
    login: str = Field(pattern=r"^[0-9]{1,20}$")
    label: str = Field(default="", max_length=100)
    enabled: bool = False
    allowed_side: Literal["both", "buy", "sell"] = "both"
    max_order_lots: Positive = Decimal("1")
    max_open_lots: Positive = Decimal("10")
    max_orders_per_minute: int = Field(default=30, ge=1, le=10000)

    @field_validator("login")
    @classmethod
    def canonical_login(cls, value):
        if int(value) <= 0: raise ValueError("Account login must be positive")
        return str(int(value))

    @model_validator(mode="after")
    def limits(self):
        if self.max_open_lots < self.max_order_lots: raise ValueError("Account open-lot limit must cover its order-lot limit")
        return self


class SymbolPolicy(StrictModel):
    symbol: Literal["XAUFUT"] = "XAUFUT"
    enabled: bool = False
    lot_ounces: Positive = Decimal("100")
    spot_ounces_per_contract: Positive = Decimal("1")
    spot_quantity_step: Positive = Decimal("1")
    future_ounces_per_contract: Positive = Decimal("1")
    future_quantity_step: Positive = Decimal("1")
    buy_spot_side: Literal["buy", "sell"] = "buy"
    buy_future_side: Literal["buy", "sell"] = "sell"
    sell_spot_side: Literal["buy", "sell"] = "sell"
    sell_future_side: Literal["buy", "sell"] = "buy"
    min_spread_floor: Nonnegative = Decimal("0.01")
    min_basis: Nonnegative = Decimal("0")
    max_basis: Positive = Decimal("100")
    next_future_symbol: str = Field(default="", max_length=100)
    roll_start_utc: datetime | None = None
    roll_end_utc: datetime | None = None

    @model_validator(mode="after")
    def consistency(self):
        if self.buy_spot_side == self.buy_future_side or self.sell_spot_side == self.sell_future_side:
            raise ValueError("Each client side requires opposing spot/futures legs")
        if self.min_basis > self.max_basis: raise ValueError("Minimum basis exceeds maximum basis")
        if bool(self.roll_start_utc) != bool(self.roll_end_utc): raise ValueError("Supply both UTC roll endpoints")
        if self.roll_start_utc:
            if self.roll_start_utc.utcoffset() is None or self.roll_end_utc.utcoffset() is None:
                raise ValueError("Roll times require explicit timezone offsets, e.g. Z for UTC")
            if self.roll_start_utc >= self.roll_end_utc: raise ValueError("Roll end must follow roll start")
        return self


class RiskPolicy(StrictModel):
    max_order_lots: Positive = Decimal("10")
    max_open_lots: Positive = Decimal("100")
    max_orders_per_minute: int = Field(default=60, ge=1, le=10000)
    max_slippage: Nonnegative = Decimal("1")
    max_price_deviation: Nonnegative = Decimal("1")
    leg_timeout_ms: int = Field(default=1000, ge=100, le=60000)
    unwind_retries: int = Field(default=3, ge=1, le=10)
    recovery_hold_ms: int = Field(default=5000, ge=0, le=600000)
    max_reject_rate: Annotated[Decimal, Field(ge=0, le=1, allow_inf_nan=False)] = Decimal("0.1")
    reject_window_seconds: int = Field(default=60, ge=1, le=3600)
    reject_minimum_samples: int = Field(default=10, ge=1, le=10000)
    trading_start_utc: str = "00:00"
    trading_end_utc: str = "23:00"

    @model_validator(mode="after")
    def consistency(self):
        if self.max_open_lots < self.max_order_lots: raise ValueError("Global open-lot limit must cover the order-lot limit")
        for value in (self.trading_start_utc, self.trading_end_utc):
            if len(value) != 5 or value[2] != ":": raise ValueError("Use HH:MM UTC trading hours")
            try: time.fromisoformat(value)
            except ValueError: raise ValueError("Invalid UTC trading hours")
        if self.trading_start_utc >= self.trading_end_utc: raise ValueError("UTC end time must follow start time; overnight intervals are not supported")
        return self


class OperatorConfig(StrictModel):
    accounts: list[AccountPolicy] = Field(default_factory=list, max_length=1000)
    symbol: SymbolPolicy = Field(default_factory=SymbolPolicy)
    risk: RiskPolicy = Field(default_factory=RiskPolicy)

    @model_validator(mode="after")
    def unique_accounts(self):
        logins = [a.login for a in self.accounts]
        if len(logins) != len(set(logins)): raise ValueError("Duplicate account login")
        return self


class ConfigInput(StrictModel):
    revision: int = Field(ge=0)
    config: OperatorConfig


class ModeInput(StrictModel):
    mode: Literal["read", "trade"]
    revision: int | None = Field(default=None,ge=0)


def readiness(configuration, connections, market, killed):
    config = configuration["config"]
    checks = [
        dict(name="MT5 connection", ok=connections["mt5"]["status"] == "connected"),
        dict(name="Hub connection", ok=connections["bridge"]["status"] == "connected"),
        dict(name="Fresh source quotes", ok=market.get("receiving", False)),
        # App-owned pricing does not require a second Hub-generated synthetic quote.
        # When a reference exists, a reported mismatch still blocks admission.
        dict(name="Uncrossed synthetic quote", ok=market.get("crossed") is False and market.get("mismatch") is not True),
        dict(name="Configured eligible account", ok=any(a["enabled"] for a in config["accounts"])),
        dict(name="XAUFUT symbol eligible", ok=config["symbol"]["enabled"]),
        dict(name="Emergency stop released", ok=not killed),
        # TODO(VERIFY): exclusive ownership, wire side, reports and authoritative reconciliation.
        dict(name="Verified live execution and reconciliation", ok=False),
    ]
    return dict(**configuration, effective_mode="read", can_enable_trade=False, checks=checks,
                blockers=[check["name"] for check in checks if not check["ok"]])
