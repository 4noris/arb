"""Bounded process/Windows commit-memory telemetry, without optional dependencies."""
import asyncio
from collections import deque
import ctypes
import logging
import os
import time
import threading


def read_memory():
    from ctypes import wintypes as w
    class Process(ctypes.Structure):
        _fields_=[('cb',w.DWORD),('faults',w.DWORD)]+[(name,ctypes.c_size_t) for name in ('peak_rss','rss','peak_paged','paged','peak_nonpaged','nonpaged','pagefile','peak_pagefile','private')]
    class System(ctypes.Structure):
        _fields_=[('length',w.DWORD),('load',w.DWORD)]+[(name,ctypes.c_ulonglong) for name in ('physical','available_physical','commit_limit','available_commit','virtual','available_virtual','extended')]
    kernel=ctypes.windll.kernel32;kernel.GetCurrentProcess.restype=ctypes.c_void_p
    query=ctypes.windll.psapi.GetProcessMemoryInfo
    query.argtypes=[ctypes.c_void_p,ctypes.c_void_p,w.DWORD]
    process=Process();process.cb=ctypes.sizeof(process);system=System();system.length=ctypes.sizeof(system)
    if not query(kernel.GetCurrentProcess(),ctypes.byref(process),process.cb) or not kernel.GlobalMemoryStatusEx(ctypes.byref(system)):raise OSError('Memory counters unavailable')
    return {name:round(value/1024**2,2) for name,value in dict(private_mb=process.private,rss_mb=process.rss,available_physical_mb=system.available_physical,available_commit_mb=system.available_commit,commit_limit_mb=system.commit_limit).items()}


class ResourceMonitor:
    def __init__(self,reader=read_memory):self.reader=reader;self.samples=deque(maxlen=360);self.peak=0;self.last_warning=0;self.lock=threading.Lock()
    def sample(self):
        try:
            row=dict(self.reader(),timestamp=time.time())
            row['warning']='System memory headroom is low' if row['available_commit_mb']<512 or row['available_physical_mb']<256 else None
            with self.lock:self.peak=max(self.peak,row['private_mb']);self.samples.append(row)
            if row['warning'] and time.monotonic()-self.last_warning>60:
                logging.getLogger('router.resources').warning('Low memory headroom private_mb=%s available_commit_mb=%s',row['private_mb'],row['available_commit_mb']);self.last_warning=time.monotonic()
            return row
        except Exception:return dict(status='unavailable')
    def snapshot(self):
        with self.lock:return dict(pid=os.getpid(),current=dict(self.samples[-1]) if self.samples else None,peak_private_mb=self.peak,samples=[dict(row) for row in self.samples],blas_thread_limit=1)
    async def run(self):
        while True:self.sample();await asyncio.sleep(5)
