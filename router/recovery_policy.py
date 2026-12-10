"""Persisted recovery limits; completion is opt-in, normal entries are unchanged."""
from decimal import Decimal,localcontext
from typing import Literal
from pydantic import BaseModel,ConfigDict,Field


class RecoveryPolicy(BaseModel):
    model_config=ConfigDict(extra='forbid',frozen=True)
    mode:Literal['flatten','complete']='flatten'
    max_attempts:int=Field(default=3,ge=1,le=10)
    max_age_seconds:float=Field(default=30,gt=0,le=300,allow_inf_nan=False)
    max_recovery_lots:Decimal=Field(default=Decimal('1'),gt=0,allow_inf_nan=False)
    workers:int=Field(default=4,ge=1,le=16)


def retryable(ack):
    # Permanent/permission/size/price-format errors need configuration repair.
    return (ack.get('status')=='rejected' and
            (ack.get('sent') is False or ack.get('retcode') in (10004,10006,10020,10021,10024)))


def missing_lots(target,filled):
    with localcontext() as context:
        context.prec=80
        target=Decimal(str(target));filled=Decimal(str(filled))
        if not target.is_finite() or not filled.is_finite() or target<=0 or filled<0 or filled>target:
            raise ValueError('Recovery fill volume is outside the original target')
        return target-filled
