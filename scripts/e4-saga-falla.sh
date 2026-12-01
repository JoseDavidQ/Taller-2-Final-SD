#!/usr/bin/env bash
# E4: Saga con FALLA en el paso 2 y compensación del paso 1; incluye tabla de estados.
#   ./scripts/e4-saga-falla.sh        |   MODO=vm NODOS="IP1 IP2 IP3" SSH_USER=taller ./scripts/e4-saga-falla.sh
set -u
cd "$(dirname "$0")/.." && . scripts/lib.sh
mkdir -p evidencias
SALIDA="evidencias/E4 Saga con falla y compensacion $(date +%d-%m-%Y).txt"
T0=$(date -u +%Y-%m-%dT%H:%M:%SZ)
{
echo "=== E4 $(date -Is) (modo $MODO) ==="
echo "--- (a) escenario sin fallos"
ag 1 python -m agent.request --cpu 1 --mem 128 --bw 5
echo; echo "--- (b) escenario con FALLA en el paso 2 (replicar en la base de datos)"
ag 1 python -m agent.request --cpu 2 --mem 512 --bw 20 --fail-step 2
sleep 3
echo; echo "--- tabla de estados de las Sagas (guardada en la base de datos)"
co 1 python -m tools.inspeccionar sagas
SID=$(co 1 python -m tools.inspeccionar sagas | grep COMPENSADA | tail -1 | awk '{print $1}')
echo; echo "--- historial de estados de la Saga compensada ($SID)"
co 1 python -m tools.inspeccionar saga "$SID" | sed -n '/historial/,$p'
echo; echo "--- en la base de datos (réplica) solo quedó la asignación de la Saga completada"
co 2 python -m tools.inspeccionar asignaciones
echo; echo "--- trazas: reserva y su liberación en el agente origen, y notificaciones"
logs_desde "$T0" | grep -E "SAGA|PASO|COMPENSACI|NOTIFICACI" | sort
} 2>&1 | tee "$SALIDA"
echo "Registro: $SALIDA"
