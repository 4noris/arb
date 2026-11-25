"""Bounded operator log projection. Never return raw audit/configuration payloads."""
import json
import re


def project_event(row):
    event=row.get('event','')
    name=event if isinstance(event,str) and re.fullmatch(r'[a-z_]{1,80}',event) else 'event'
    try:payload=json.loads(row.get('payload','{}'))
    except (TypeError,ValueError):payload={}
    if not isinstance(payload,dict):payload={}
    level='warning' if name.endswith('_refused') else 'info'
    messages={
        'trade_mode_refused':'Trade mode blocked: execution readiness checks failed',
        'operator_settings_changed':'Trading limits and policies saved',
        'synthetic_mappings_changed':'Synthetic mappings saved',
        'mt5_settings_changed':'MT5 connection settings saved',
        'bridge_settings_changed':'Bridge connection settings saved',
        'bridge_connection_requested':'Bridge connection requested',
        'bridge_disconnected':'Bridge paused',
        'operating_mode_changed':'Read mode enabled',
    }
    message=messages.get(name,'Event recorded')
    # Only known booleans may contribute values; no free-form strings from payloads.
    if name=='kill_switch':message='Emergency stop on' if payload.get('enabled') is True else 'Emergency stop updated'
    return dict(id=row['id'],time=row['created'],level=level,event=name,message=message)


class RuntimeLogs:
    """Transition-only bounded memory log; no disk writes or per-tick logging."""
    def __init__(self,capacity=500):
        from collections import deque
        import threading
        self.rows=deque(maxlen=capacity);self.previous={};self.lock=threading.Lock();self.sequence=0

    def observe(self,connections,synthetics,publishing,now):
        observed={}
        for service in ('mt5','bridge'):
            state=connections[service].get('status','disconnected')
            if state not in ('connected','connecting','disconnected','not_configured','stale','paused'):state='disconnected'
            observed[service]=(state,'warning' if state in ('disconnected','stale') else 'info',service.upper()+' '+state)
        for row in synthetics['symbols']:
            name=row['name'];reason=row['reason']
            observed['feed:'+name]=(reason,'info' if row['receiving'] else 'warning',name+': '+reason)
        for name,value in publishing.items():
            status=value.get('status','')
            if status=='accepted by MT5':message='MT5 accepted ticks';level='info'
            elif status.startswith('blocked:'):message='MT5 publishing blocked';level='warning'
            else:continue
            observed['publish:'+name]=(message,level,name+': '+message)
        with self.lock:
            for key,(identity,level,message) in observed.items():
                if self.previous.get(key)==identity:continue
                self.sequence+=1
                self.rows.append(dict(id='runtime-'+str(self.sequence),time=now,level=level,event='runtime',message=message))
            self.previous={key:value[0] for key,value in observed.items()}

    def recent(self):
        with self.lock:return list(self.rows)
