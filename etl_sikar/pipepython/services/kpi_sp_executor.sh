#!/bin/bash

BASE_DIR="/home/plcadmin/etl_sikar/pipepython"

PYTHON="/usr/bin/python3"

SCRIPT="$BASE_DIR/prod/kpi_sp_executor.py"

echo "=================================================="
echo "SP executor started at $(date)"

"$PYTHON" "$SCRIPT"

STATUS=$?

if [ $STATUS -eq 0 ]; then
    echo "SP executor completed successfully at $(date)"
else
    echo "SP executor FAILED at $(date), exit code: $STATUS"
fi

echo "=================================================="

exit $STATUS