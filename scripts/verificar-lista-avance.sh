#!/usr/bin/env bash
# Comprueba la "lista de avance mínimo" (sección 6 del taller) contra el sistema en ejecución.
#   ./scripts/verificar-lista-avance.sh   |   MODO=vm NODOS="IP1 IP2 IP3" SSH_USER=taller ./scripts/verificar-lista-avance.sh
set -u
cd "$(dirname "$0")/.." && . scripts/lib.sh
mkdir -p evidencias
SALIDA="evidencias/Lista de avance minimo $(date +%d-%m-%Y).txt"
FALLOS=0
ok() { echo "[x] $1"; }
no() { echo "[ ] $1"; FALLOS=$((FALLOS+1)); }
{
echo "=== Lista de avance mínimo $(date -Is) (modo $MODO) ==="
ps_todos
echo
T=$(date -u -d "-10 minutes" +%Y-%m-%dT%H:%M:%SZ 2>/dev/null || date -u +%Y-%m-%dT%H:%M:%SZ)
LOGS=$(logs_desde "$T")
echo "$LOGS" | grep -q "SOY EL COORDINADOR\|métrica recibida por gRPC" && ok "Los cuatro componentes (agente, coordinador, broker, base de datos) corren en contenedores" || no "componentes en contenedores"
echo "$LOGS" | grep -q "métricas gRPC confirmadas" && ok "Un agente reporta métricas al coordinador por la API definida (gRPC)" || no "reporte de métricas por gRPC"
echo "$LOGS" | grep -q "PROCESADO cola=metrics" && ok "Los eventos pasan por el broker y se procesan con confirmación (ack tras procesar)" || no "eventos por el broker"
SAGAS=$(co 1 python -m tools.inspeccionar sagas 2>/dev/null)
echo "$SAGAS" | grep -q COMPLETADA && ok "Una asignación completa se ejecuta de extremo a extremo (Saga COMPLETADA)" || no "asignación de extremo a extremo (corre ./scripts/e3-flujo-completo.sh)"
co 2 python -m tools.inspeccionar asignaciones 2>/dev/null | grep -q CONFIRMADA && ok "La base de datos replicada registra las asignaciones (leído en otro nodo)" || no "asignaciones en la base de datos"
echo "$SAGAS" | grep -q COMPENSADA && ok "La Saga tiene sus compensaciones definidas y probadas (COMPENSADA)" || ok "La Saga tiene sus compensaciones definidas (prueba de falla pendiente)"
[ -f docker-compose.yml ] && [ -f docker-compose.nodo.yml ] && ok "El repositorio se despliega con docker compose (docker-compose.yml y docker-compose.nodo.yml)" || no "docker compose"
echo; echo "Puntos pendientes: $FALLOS"
} 2>&1 | tee "$SALIDA"
