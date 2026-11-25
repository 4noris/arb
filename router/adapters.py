"""Integration contracts. Live transports deliberately fail closed."""
from dataclasses import dataclass
from decimal import Decimal
from typing import Protocol


class ExecutionAdapter(Protocol):
    def submit(self, request: dict) -> str: ...
    def reconcile(self) -> list[dict]: ...
    def cancel(self, request_id: str) -> None: ...


@dataclass(frozen=True)
class FXCubicAdapter:
    """Evidence: local FXCAPI v1.4 PDF, sections 4.3, 4.11, 5.2.

    A request UID acknowledges submission, never a fill. No transport is enabled
    until the tenant's report schema, entitlements and volume steps are verified.
    """
    def build_order(self, *, source, order_id, account, symbol, signed_lots,
                    contracts_per_lot, contract_step, price, position_mode, account_mode):
        quantity = abs(Decimal(str(signed_lots))) * Decimal(str(contracts_per_lot))
        step = Decimal(str(contract_step))
        if not quantity.is_finite() or not step.is_finite() or quantity <= 0 or step <= 0 or quantity % step:
            raise ValueError('Explicit valid contract size and contract step required; no rounding')
        if not source or not symbol or not order_id or not account:
            raise ValueError('Explicit hub identity and symbol mapping required')
        if not Decimal(str(price)).is_finite() or Decimal(str(price)) <= 0:
            raise ValueError('Fresh executable price required')
        return dict(source=source, orderid=order_id, account=account, symbol=symbol,
                    positionmode=position_mode, accountmode=account_mode, command=1,
                    provider=None, side='1' if Decimal(str(signed_lots)) > 0 else '2',
                    price=str(price), quantity=str(quantity), ordertype='Market',
                    comment='Independent hedge')

    def submit(self, request):
        raise RuntimeError('Live FXCubic execution disabled: transport and execution-report verification required')

    def reconcile(self):
        raise RuntimeError('QueryData order replay is documented; authoritative LP position mapping is unverified')

    def cancel(self, request_id):
        raise RuntimeError('Cancellation method not verified in supplied manual')


class FIXAdapter:
    def submit(self, request):
        raise RuntimeError('FIX adapter requires LP dialect, session credentials, certified engine and certification')

    def reconcile(self):
        raise RuntimeError('FIX position/drop-copy support requires LP specifications')

    def cancel(self, request_id):
        raise RuntimeError('FIX cancellation unavailable until LP session certification')


def confirmed_mt5_deal(deal, *, server, group, volume_scale):
    """Normalize actual MT5 deals, never position-snapshot differences or requests.

    Caller must supply broker-verified volume scale and server identity, persist
    replay checkpoints, and establish an authoritative position baseline first.
    Buy/sell actions are signed deal deltas for entries, exits and reversals.
    """
    if int(deal.Action) not in (0, 1):
        return None
    scale = Decimal(str(volume_scale))
    if not scale.is_finite() or scale <= 0 or not server or not group:
        raise ValueError('Verified server, group and volume scale required')
    quantity = Decimal(str(deal.VolumeExt)) / scale
    if quantity <= 0:
        raise ValueError('Invalid confirmed MT5 volume')
    return dict(id=f'{server}:deal:{deal.Deal}', position=f'{server}:{deal.Login}:{deal.PositionID}',
                account=str(deal.Login), group=group, symbol=str(deal.Symbol),
                volume=str(quantity if int(deal.Action) == 0 else -quantity),
                executed_at=int(deal.TimeMsc)/1000)
