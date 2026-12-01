#!/usr/bin/env bash
# E5: desconexión del broker y reintentos (+ Saga con el broker caído + idempotencia de duplicados).
#   ./scripts/e5-desconexion-broker.sh [segundos_de_caida]
#   MODO=vm NODOS="IP1 IP2 IP3" SSH_USER=taller ./scripts/e5-desconexion-broker.sh 25
set -u
cd "$(dirname "$0")/.." && . scripts/lib.sh
CAIDA="${1:-25}"
mkdir -p evidencias
SALIDA="evidencias/E5 Desconexion del broker y reintentos $(date +%d-%m-%Y).txt"
T0=$(date -u +%Y-%m-%dT%H:%M:%SZ)
{
echo "=== E5 $(date -Is) (modo $MODO) ==="
echo "--- 0) antes: los agentes publican métricas y el coordinador las procesa con confirmación"
sleep 5
logs_desde "$T0" | grep PROCESADO | tail -3
echo; echo "--- 1) se DETIENE el broker (RabbitMQ) durante ${CAIDA} s"
T1=$(date -u +%Y-%m-%dT%H:%M:%SZ)
broker stop
sleep "$CAIDA"
echo; echo "--- 2) durante la caída: productores y consumidores reintentan con espera creciente"
logs_desde "$T1" | grep -E "broker no disponible|SIN confirmar|NO confirmado|perdida" | sort | head -30
echo; echo "--- 3) se REINICIA el broker"
broker start
sleep 40
echo; echo "--- 4) tras volver: reconexión y el flujo continúa"
logs_desde "$T1" | grep -E "RECONECTADO" | sort
logs_desde "$T1" | grep PROCESADO | tail -4
echo; echo "--- 5) una Saga con el broker CAÍDO: la notificación no se confirma y la Saga se compensa"
broker stop >/dev/null; sleep 4
T2=$(date -u +%Y-%m-%dT%H:%M:%SZ)
ag 1 python -m agent.request --cpu 1 --mem 64 --bw 1
broker start >/dev/null; sleep 30
co 1 python -m tools.inspeccionar sagas | tail -3
echo; echo "--- 6) idempotencia: el mismo mensaje publicado 3 veces se procesa 1 vez"
co 1 python -m tools.duplicado
logs_desde "$T2" | grep DUPLICADO | head -3
} 2>&1 | tee "$SALIDA"
echo "Registro: $SALIDA"
