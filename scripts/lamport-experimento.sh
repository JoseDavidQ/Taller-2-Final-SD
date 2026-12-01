#!/usr/bin/env bash
# Experimento de orden causal con relojes de Lamport (apartado 3.3).
#   ./scripts/lamport-experimento.sh [eventos_por_agente]
#   MODO=vm NODOS="IP1 IP2 IP3" SSH_USER=taller ./scripts/lamport-experimento.sh 10
set -u
cd "$(dirname "$0")/.." && . scripts/lib.sh
N="${1:-10}"
mkdir -p evidencias
SALIDA="evidencias/Experimento de orden de Lamport $(date +%d-%m-%Y).txt"
{
echo "=== Experimento de Lamport $(date -Is) (modo $MODO) ==="
# el experimento publica desde el coordinador 1 y lee el orden registrado en la base de datos
co 1 python -m tools.lamport_experimento "$N"
} 2>&1 | tee "$SALIDA"
echo "Registro: $SALIDA"
