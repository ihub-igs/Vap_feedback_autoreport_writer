#!/bin/bash

# ------------------------------------------------------------
# Feedback VAP - ejecución automática
# ------------------------------------------------------------

PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

PYTHON="$PROJECT_DIR/.venv/bin/python"
SCRIPT="$PROJECT_DIR/Feedback_VAP_Automatizado_Google_Sheets_corregido.py"
LOG="$PROJECT_DIR/cron_feedback.log"

echo "==================================================" >> "$LOG"
echo "Inicio de ejecución: $(date)" >> "$LOG"
echo "Directorio: $PROJECT_DIR" >> "$LOG"

# Validar Python del entorno virtual
if [ ! -f "$PYTHON" ]; then
    echo "ERROR: No existe el Python del entorno virtual:" >> "$LOG"
    echo "$PYTHON" >> "$LOG"
    exit 1
fi

# Validar script
if [ ! -f "$SCRIPT" ]; then
    echo "ERROR: No existe el script:" >> "$LOG"
    echo "$SCRIPT" >> "$LOG"
    exit 1
fi

cd "$PROJECT_DIR" || exit 1

# Ejecutar pipeline usando directamente el Python del .venv
"$PYTHON" "$SCRIPT" >> "$LOG" 2>&1

EXIT_CODE=$?

echo "Código de salida Python: $EXIT_CODE" >> "$LOG"
echo "Fin del pipeline: $(date)" >> "$LOG"

if [ "$EXIT_CODE" -eq 0 ]; then

    echo "Pipeline finalizado correctamente." >> "$LOG"

    if [ "${SHUTDOWN_ON_SUCCESS:-0}" = "1" ]; then
        echo "Apagado automático habilitado." >> "$LOG"
        echo "Deteniendo EC2: $(date)" >> "$LOG"

        sudo -n /usr/sbin/shutdown -h now
    else
        echo "Apagado automático deshabilitado." >> "$LOG"
    fi

else

    echo "ERROR: El pipeline terminó con errores." >> "$LOG"
    echo "La instancia permanecerá encendida para revisión." >> "$LOG"

fi

exit "$EXIT_CODE"