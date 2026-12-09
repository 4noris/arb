"""Read-only native pump memory probe. Run with the SDK-enabled Python."""
import argparse
import json
import time
import os
import psutil
from router.connections import ConnectionSettings,ROOT


def main():
    parser=argparse.ArgumentParser();parser.add_argument('--pump',type=int,required=True);parser.add_argument('--seconds',type=int,default=3);parser.add_argument('--blas-threads',type=int)
    args=parser.parse_args();process=psutil.Process()
    if args.blas_threads:
        for name in ('OPENBLAS_NUM_THREADS','OMP_NUM_THREADS','MKL_NUM_THREADS'):os.environ[name]=str(args.blas_threads)
    def memory():return round(process.memory_info().private/1024**2,2)
    baseline=memory();import MT5Manager as module
    imported=memory()
    settings=ConnectionSettings(ROOT/'config'/'router-connections.json');cfg=settings.credentials('mt5')
    api=module.ManagerAPI();synced=[]
    class Sink:
        def OnPositionSync(self,*args):synced.append(True)
    sink=Sink()
    try:
        if args.pump&128:api.PositionSubscribe(sink)
        began=time.monotonic()
        if api.Connect(cfg['server'],int(cfg['login']),cfg['password'],args.pump,5000) is not True:raise RuntimeError('Read-only probe connection refused; SDK code '+str(module.LastError()[1]))
        samples=[]
        for _ in range(max(1,args.seconds)):
            time.sleep(1);samples.append(memory())
        logins=[int(leg['account']) for leg in settings.read().get('manual_trade',{}).get('legs',[])]
        cached=api.PositionGetByLogins(logins) if args.pump&128 else []
        print(json.dumps(dict(pump=args.pump,baseline_mb=baseline,sdk_import_mb=imported,threads=process.num_threads(),private_mb=samples,connect_and_sample_seconds=round(time.monotonic()-began,2),position_sync=bool(synced),cached_positions=len(cached) if isinstance(cached,list) else None)))
    finally:
        if args.pump&128:api.PositionUnsubscribe(sink)
        api.Disconnect()


if __name__=='__main__':main()
