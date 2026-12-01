"""Log con hora UTC y nombre del componente (salida a consola; Docker la recoge)."""
import sys
import threading
import time

_lock = threading.Lock()


def make_logger(nombre):
    def log(msg):
        linea = f"{time.strftime('%Y-%m-%dT%H:%M:%S', time.gmtime())}.{int(time.time() * 1000) % 1000:03d}Z [{nombre}] {msg}"
        with _lock:
            print(linea, flush=True)
            sys.stdout.flush()
    return log
