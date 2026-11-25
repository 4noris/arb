import struct
import sys

if sys.version_info[:2]!=(3,11) or struct.calcsize('P')!=8:
    raise SystemExit('Use Python 3.11 x64 for the MT5Manager installation.')
print('Python 3.11 x64 verified.')
