"""Quote-only native feeder projection. Transport selection requires a restart."""
import hashlib
import json
import math
import os
from decimal import Decimal


def transport():
    value=os.getenv('ROUTER_TICK_TRANSPORT','manager')
    if value not in ('manager','native'):
        raise ValueError('ROUTER_TICK_TRANSPORT must be manager or native')
    return value


def export_ticks(book,mt5,connected):
    ticks=[]
    for row in book.snapshot(connected)['symbols']:
        if not row['definition']['publish_to_mt5'] or not row['can_publish']:
            continue
        spec=mt5.specs.get(row['name'])
        if spec is None:
            continue
        bid=round(float(row['expected']['bid']),int(spec.Digits))
        ask=round(float(row['expected']['ask']),int(spec.Digits))
        if not all(math.isfinite(v) and v>0 for v in (bid,ask)):
            continue
        if Decimal(str(bid))>=Decimal(str(ask))-Decimal(row['definition']['min_spread_floor']):
            continue
        identity=[row['name'],str(bid),str(ask),row['quotes']['bid']['source_time'],row['quotes']['ask']['source_time']]
        ticks.append(dict(symbol=row['name'],bid=bid,ask=ask,
                          datetime_msc=mt5.target_time_ms(),
                          valid_for_ms=min(row['quotes'][side]['valid_for_ms'] for side in ('bid','ask')),
                          id=hashlib.sha256(json.dumps(identity,sort_keys=True).encode()).hexdigest()))
    return ticks
