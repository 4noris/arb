"""Server-side connection settings; Windows passwords protected with user DPAPI."""
import base64
import ctypes
import json
import os
import threading
from ctypes import wintypes
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SETTINGS = ROOT / 'config' / 'router-connections.json'


def parse_bridge_endpoint(value):
    endpoint=value.strip()
    if endpoint.count(':')!=1 or any(char in endpoint for char in '/\\?#@') or any(char.isspace() for char in endpoint):
        raise ValueError('Use host:port')
    host,port=endpoint.rsplit(':',1)
    if not host or not port.isascii() or not port.isdigit() or not 1<=int(port)<=65535:
        raise ValueError('Use host:port with a valid API port')
    return host,int(port)


class Blob(ctypes.Structure):
    _fields_ = [('size', wintypes.DWORD), ('data', ctypes.POINTER(ctypes.c_byte))]


def protect(value, decrypt=False):
    if os.name != 'nt':
        raise ValueError('Encrypted connection settings require Windows DPAPI on this host')
    raw = base64.b64decode(value) if decrypt else value.encode('utf-8')
    buffer = ctypes.create_string_buffer(raw)
    source = Blob(len(raw), ctypes.cast(buffer, ctypes.POINTER(ctypes.c_byte)))
    target = Blob()
    crypt = ctypes.windll.crypt32
    operation = crypt.CryptUnprotectData if decrypt else crypt.CryptProtectData
    if not operation(ctypes.byref(source), None, None, None, None, 1, ctypes.byref(target)):
        raise ValueError('Unable to access encrypted credentials for this Windows user')
    try:
        output = ctypes.string_at(target.data, target.size)
        return output.decode('utf-8') if decrypt else base64.b64encode(output).decode('ascii')
    finally:
        ctypes.windll.kernel32.LocalFree(target.data)


class ConnectionSettings:
    def __init__(self, path=SETTINGS):
        self.path = Path(path)
        self.lock = threading.RLock()
        self._credential_cache = {}

    def read(self):
        with self.lock:
            if not self.path.exists():
                return {'mt5': {'server':'','login':0}, 'bridge': {'server':'','port':None,'username':''}}
            return json.loads(self.path.read_text(encoding='utf-8'))

    def save(self, kind, fields, password=''):
        with self.lock:
            data = self.read()
            entry = {**data.get(kind, {}), **fields}
            if password:
                entry['protected_password'] = protect(password)
            data[kind] = entry
            self.path.parent.mkdir(exist_ok=True)
            temporary = self.path.with_suffix('.tmp')
            temporary.write_text(json.dumps(data, indent=2), encoding='utf-8')
            temporary.replace(self.path)
            self._credential_cache.clear()

    def credentials(self, kind):
        with self.lock:
            stat=self.path.stat() if self.path.exists() else None
            version=(stat.st_mtime_ns,stat.st_size) if stat else None
            cached=self._credential_cache.get(kind)
            if cached and cached[0]==version:return dict(cached[1])
            data = self.read().get(kind, {})
            value={k:v for k,v in data.items() if k != 'protected_password'} | {
                'password': protect(data['protected_password'], decrypt=True) if data.get('protected_password') else ''}
            self._credential_cache[kind]=(version,value)
            return dict(value)

    def public(self):
        return {kind: {**{k:v for k,v in fields.items() if k != 'protected_password'},
                        'password_saved': bool(fields.get('protected_password'))}
                for kind,fields in self.read().items()}
