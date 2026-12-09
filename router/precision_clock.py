"""High-resolution UTC on Windows Python runtimes with a coarse time.time()."""
import sys
import time

if sys.platform=='win32':
    import ctypes
    _read=ctypes.WinDLL('kernel32',use_last_error=True).GetSystemTimePreciseAsFileTime
    _read.argtypes=[ctypes.POINTER(ctypes.c_ulonglong)]
    _read.restype=None

    def epoch_time():
        value=ctypes.c_ulonglong()
        _read(ctypes.byref(value))
        return (value.value-116444736000000000)/10000000
else:
    epoch_time=time.time
