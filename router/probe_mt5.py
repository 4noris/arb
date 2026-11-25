"""Read-only connection verification using existing server-side credentials."""
import json
from router.connections import ConnectionSettings
from reporting_core import connect_manager


def main():
    cfg = ConnectionSettings().credentials('mt5')
    api, error = connect_manager(cfg['server'], cfg['login'], cfg['password'], timeout_ms=5000)
    if error:
        # Do not print vendor errors which could include server identity or credentials.
        print(json.dumps({'connected':False,'error':'MT5 connection failed; check configured manager access and network'}))
        return 1
    try:
        rows=api.PositionRequestByGroup('*')
        print(json.dumps({'connected':True,'server_time_available':int(api.TimeServer())>0,
                          'position_read_available':rows is not None,
                          'deal_subscription_available':hasattr(api,'DealSubscribe'),
                          'deal_history_available':hasattr(api,'DealRequestByGroup'),
                          'orders_sent':0}))
        return 0 if rows is not None else 1
    finally:
        api.Disconnect()


if __name__=='__main__':
    raise SystemExit(main())
