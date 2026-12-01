#!/usr/bin/env bash
# E3: flujo completo de una asignación SIN fallos (síncrono gRPC + Saga + notificación por el broker).
#   ./scripts/e3-flujo-completo.sh                                   (todo en una máquina)
#   MODO=vm NODOS="IP1 IP2 IP3" SSH_USER=taller ./scripts/e3-flujo-completo.sh   (3 VM)
set -u
cd "$(dirname "$0")/.." && . scripts/lib.sh
mkdir -p evidencias
SALIDA="evidencias/E3 Flujo completo de una asignacion $(date +%d-%m-%Y).txt"
T0=$(date -u +%Y-%m-%dT%H:%M:%SZ)
{
echo "=== E3 $(date -Is) (modo $MODO) ==="
echo "--- componentes en ejecución"; ps_todos
echo; echo "--- 1) el agente 1 pide una asignación (1 cpu, 256 MB, 10 Mbps)"
ag 1 python -m agent.request --cpu 1 --mem 256 --bw 10
sleep 3
echo; echo "--- 2) estado de la Saga y su historial persistido en la base de datos"
co 1 python -m tools.inspeccionar sagas
SID=$(co 1 python -m tools.inspeccionar sagas | grep COMPLETADA | tail -1 | awk '{print $1}')
co 1 python -m tools.inspeccionar saga "$SID" | sed -n '/historial/,$p'
echo; echo "--- 3) la asignación quedó replicada: se lee en la base de datos de OTRO nodo (réplica)"
co 2 python -m tools.inspeccionar asignaciones
echo; echo "--- 4) secuencia en los componentes (solicitud, pasos de la Saga y notificación)"
logs_desde "$T0" | grep -E "solicitud de asignación|SAGA|PASO|NOTIFICACI" | sort
} 2>&1 | tee "$SALIDA"
echo "Registro: $SALIDA"
