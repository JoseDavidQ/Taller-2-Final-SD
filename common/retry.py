"""Espera creciente (backoff exponencial con jitter) para reintentos."""
import random
import time


def delays(base=0.5, factor=2.0, maximo=8.0, jitter=0.2):
    """Generador infinito: base, base*factor, ... hasta `maximo`, con jitter relativo."""
    d = base
    while True:
        yield min(maximo, d) * (1 + random.uniform(-jitter, jitter))
        d = min(maximo, d * factor)


def retry(fn, intentos=5, base=0.5, factor=2.0, maximo=8.0, jitter=0.2, retryable=(Exception,),
          on_retry=None, sleep=time.sleep):
    """Ejecuta fn(); si lanza una excepción `retryable` espera y reintenta (hasta `intentos`)."""
    gen = delays(base, factor, maximo, jitter)
    for n in range(1, intentos + 1):
        try:
            return fn()
        except retryable as e:
            if n == intentos:
                raise
            espera = next(gen)
            if on_retry:
                on_retry(n, espera, e)
            sleep(espera)
