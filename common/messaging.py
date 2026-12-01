"""Mensajería asíncrona sobre RabbitMQ (pika).

* Topología: un exchange `topic` durable y tres colas durables: metrics, allocations, failover
  (más una cola de notificación por agente: agent.<id>.notify).
* Productor: confirmación de publicación (publisher confirms + mandatory); si el broker se
  desconecta, reconecta con espera creciente y reintenta con el MISMO msg_id.
* Consumidor: confirma (ack) solo DESPUÉS de procesar. Descarta duplicados por msg_id
  (idempotencia). Opcionalmente ordena un lote por (marca de Lamport, id de nodo).
"""
import json
import threading
import time

import pika
from pika import exceptions as pex

from .events import orden_causal, validate_event
from .retry import delays

EXCHANGE = "taller2.events"
COLAS = {
    "metrics": ["metrics.#"],
    "allocations": ["allocation.request.#"],
    "failover": ["failover.#"],
}


def cola_notificacion(agent_id):
    return f"agent.{agent_id}.notify", [f"allocation.result.{agent_id}"]


def declarar_topologia(ch, extra=None):
    ch.exchange_declare(exchange=EXCHANGE, exchange_type="topic", durable=True)
    colas = dict(COLAS)
    colas.update(extra or {})
    for q, claves in colas.items():
        ch.queue_declare(queue=q, durable=True)
        for k in claves:
            ch.queue_bind(queue=q, exchange=EXCHANGE, routing_key=k)


def _parametros(url):
    p = pika.URLParameters(url)
    p.heartbeat = 10
    p.blocked_connection_timeout = 10
    p.socket_timeout = 5
    p.connection_attempts = 1
    return p


class Conexion:
    """Conexión + canal con reconexión automática."""

    def __init__(self, url, nombre, log, extra_colas=None, confirmar=False):
        self.url, self.nombre, self.log = url, nombre, log
        self.extra, self.confirmar = extra_colas, confirmar
        self.conn = None
        self.ch = None

    def abierta(self):
        return self.conn is not None and self.conn.is_open and self.ch is not None and self.ch.is_open

    def conectar(self, stop=None, max_wait=None):
        """Bloquea hasta conectar (backoff creciente). Devuelve False si se agotó max_wait o stop."""
        fin = time.time() + max_wait if max_wait else None
        gen = delays(0.5, 2.0, 8.0)
        intento = 0
        while True:
            if stop is not None and stop.is_set():
                return False
            try:
                self.cerrar()
                self.conn = pika.BlockingConnection(_parametros(self.url))
                self.ch = self.conn.channel()
                if self.confirmar:
                    self.ch.confirm_delivery()
                declarar_topologia(self.ch, self.extra)
                if intento:
                    self.log(f"[{self.nombre}] RECONECTADO al broker tras {intento} intento(s)")
                return True
            except (pex.AMQPError, OSError) as e:
                intento += 1
                espera = next(gen)
                self.log(f"[{self.nombre}] broker no disponible ({type(e).__name__}); "
                         f"reintento {intento} en {espera:.1f}s")
                if fin and time.time() + espera > fin:
                    return False
                time.sleep(espera)

    def cerrar(self):
        try:
            if self.conn is not None and self.conn.is_open:
                self.conn.close()
        except Exception:
            pass
        self.conn = self.ch = None


class Productor:
    """Publica eventos con confirmación del broker y reintentos."""

    def __init__(self, url, nombre, log, extra_colas=None):
        self.c = Conexion(url, nombre, log, extra_colas, confirmar=True)
        self.log = log
        self.nombre = nombre
        self.lock = threading.Lock()

    def publicar(self, routing_key, evento, max_wait=30):
        """True si el broker CONFIRMÓ el mensaje; False si se agotó `max_wait` s de reintentos."""
        cuerpo = json.dumps(evento, sort_keys=True)
        fin = time.time() + max_wait
        gen = delays(0.3, 2.0, 5.0)
        with self.lock:
            while True:
                try:
                    if not self.c.abierta():
                        if not self.c.conectar(max_wait=max(0.1, fin - time.time())):
                            return False
                    self.c.ch.basic_publish(
                        exchange=EXCHANGE, routing_key=routing_key, body=cuerpo, mandatory=True,
                        properties=pika.BasicProperties(delivery_mode=2, content_type="application/json",
                                                        message_id=evento["msg_id"]))
                    return True  # con confirm_delivery, basic_publish solo vuelve tras el ack del broker
                except (pex.AMQPError, OSError) as e:
                    espera = next(gen)
                    self.log(f"[{self.nombre}] publicación SIN confirmar ({type(e).__name__}); "
                             f"reintento en {espera:.1f}s (msg_id={evento['msg_id'][:8]})")
                    self.c.cerrar()
                    if time.time() + espera > fin:
                        return False
                    time.sleep(espera)

    def cerrar(self):
        self.c.cerrar()


class DedupeMemoria:
    """Idempotencia en memoria (agentes)."""

    def __init__(self, maximo=5000):
        self.vistos, self.maximo = {}, maximo

    def procesado(self, cola, msg_id):
        return (cola, msg_id) in self.vistos

    def marcar(self, cola, msg_id):
        if len(self.vistos) >= self.maximo:
            self.vistos.pop(next(iter(self.vistos)))
        self.vistos[(cola, msg_id)] = time.time()


class DedupeRedis:
    """Idempotencia persistente (coordinador): clave dedupe:<cola>:<msg_id> con TTL de 24 h."""

    def __init__(self, r, ttl=86400):
        self.r, self.ttl = r, ttl

    def procesado(self, cola, msg_id):
        return bool(self.r.exists(f"dedupe:{cola}:{msg_id}"))

    def marcar(self, cola, msg_id):
        self.r.set(f"dedupe:{cola}:{msg_id}", 1, ex=self.ttl)


class Consumidor:
    """Consume una cola; ack DESPUÉS de procesar; descarta duplicados; orden opcional por Lamport."""

    def __init__(self, url, cola, handler, nombre, log, dedupe, activo=lambda: True, ordenar=False,
                 silencio=0.5, espera_max=3.0, lote_max=200, prefetch=200, extra_colas=None,
                 max_fallos=5, on_procesado=None):
        self.url, self.cola, self.handler = url, cola, handler
        self.nombre, self.log, self.dedupe, self.activo = nombre, log, dedupe, activo
        self.ordenar, self.silencio, self.espera_max = ordenar, silencio, espera_max
        self.lote_max, self.prefetch, self.extra = lote_max, prefetch, extra_colas
        self.max_fallos, self.on_procesado = max_fallos, on_procesado
        self.fallos = {}
        self.c = Conexion(url, nombre, log, extra_colas)

    def _procesar_lote(self, lote):
        ch = self.c.ch
        if self.ordenar:
            lote.sort(key=lambda t: orden_causal(t[1]))
        for tag, ev in lote:
            mid = ev["msg_id"]
            if self.dedupe.procesado(self.cola, mid):
                self.log(f"[{self.nombre}] DUPLICADO descartado cola={self.cola} msg_id={mid[:8]} "
                         f"lamport={ev['lamport']} nodo={ev['node_id']}")
                ch.basic_ack(tag)
                continue
            try:
                self.handler(ev)
            except Exception as e:  # fallo de procesamiento: NO se confirma
                n = self.fallos.get(mid, 0) + 1
                self.fallos[mid] = n
                if n >= self.max_fallos:
                    self.log(f"[{self.nombre}] DESCARTADO tras {n} fallos msg_id={mid[:8]}: {e}")
                    ch.basic_ack(tag)
                else:
                    self.log(f"[{self.nombre}] fallo procesando msg_id={mid[:8]} ({e}); se reencola")
                    ch.basic_nack(tag, requeue=True)
                    time.sleep(0.3)
                continue
            self.dedupe.marcar(self.cola, mid)
            ch.basic_ack(tag)  # confirmación solo tras procesar
            if self.on_procesado:
                self.on_procesado(self.cola, ev)
            self.log(f"[{self.nombre}] PROCESADO cola={self.cola} lamport={ev['lamport']} nodo={ev['node_id']} "
                     f"tipo={ev['type']} msg_id={mid[:8]}")

    def correr(self, stop):
        while not stop.is_set():
            if not self.activo():
                time.sleep(0.5)
                continue
            if not self.c.conectar(stop=stop):
                return
            try:
                self.c.ch.basic_qos(prefetch_count=self.prefetch)
                buf, primero, ultimo = [], None, None
                for metodo, _props, cuerpo in self.c.ch.consume(self.cola, inactivity_timeout=0.1):
                    if stop.is_set():
                        return
                    ahora = time.time()
                    if not self.activo():  # dejó de ser líder: devolver lo no procesado y parar
                        self.log(f"[{self.nombre}] ya no soy líder: dejo de consumir {self.cola}")
                        break
                    if metodo is not None:
                        try:
                            ev = json.loads(cuerpo)
                            problemas = validate_event(ev)
                        except ValueError:
                            problemas = ["JSON inválido"]
                        if problemas:
                            self.log(f"[{self.nombre}] mensaje inválido descartado: {problemas}")
                            self.c.ch.basic_ack(metodo.delivery_tag)
                        else:
                            buf.append((metodo.delivery_tag, ev))
                            primero = primero or ahora
                            ultimo = ahora
                    if buf and (not self.ordenar or ahora - ultimo >= self.silencio
                                or ahora - primero >= self.espera_max or len(buf) >= self.lote_max):
                        lote, buf, primero = buf, [], None
                        if self.ordenar:
                            self.log(f"[{self.nombre}] lote de {len(lote)} evento(s) listo: se ordena por "
                                     f"(Lamport, nodo)")
                        self._procesar_lote(lote)
                try:
                    self.c.ch.cancel()
                except Exception:
                    pass
            except (pex.AMQPError, OSError) as e:
                self.log(f"[{self.nombre}] conexión con el broker perdida ({type(e).__name__}); reconectando")
                self.c.cerrar()
        self.c.cerrar()
