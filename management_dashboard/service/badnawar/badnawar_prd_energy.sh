#!/bin/bash

# ============================================================
# EXECUTOR FOR BADNAWAR PRD ENERGY BINARY RUNNER
# ============================================================

# Binary
BINARY="/home/plcadmin/plant_dashboard/plant_perf/badnawar/build/badnawar_prd_energy.bin"

# Log file
FILE="/home/plcadmin/plant_dashboard/plant_perf/logs/badnawar_prd_energy.log"

# Log directory
LOG_DIR="/home/plcadmin/plant_dashboard/plant_perf/logs"

# Maximum log size: 50 MB
LIMIT=$((50 * 1024 * 1024))


# ============================================================
# CREATE LOG DIRECTORY IF NOT EXISTS
# ============================================================

mkdir -p "$LOG_DIR"


# ============================================================
# CREATE LOG FILE IF NOT EXISTS
# ============================================================

if [[ ! -f "$FILE" ]]; then
    touch "$FILE"

    if [[ $? -ne 0 ]]; then
        echo "Error: Unable to create log file: $FILE"
        exit 1
    fi
fi


# ============================================================
# CHECK BINARY
# ============================================================

if [[ ! -f "$BINARY" ]]; then
    echo "Error: Binary not found: $BINARY"
    exit 1
fi

if [[ ! -x "$BINARY" ]]; then
    echo "Error: Binary is not executable: $BINARY"
    exit 1
fi


# ============================================================
# CHECK LOG SIZE
# ============================================================

SIZE_BYTES=$(wc -c < "$FILE")

echo "Current log size: $SIZE_BYTES bytes"


# ============================================================
# ROTATE LOG IF SIZE > 50 MB
# ============================================================

if (( SIZE_BYTES > LIMIT )); then

    timestamp=$(date +"%Y-%m-%d_%H-%M-%S")

    mv "$FILE" "${FILE%.log}_${timestamp}.log"

    touch "$FILE"

    echo "Log rotated at $timestamp"

fi


# ============================================================
# TIMESTAMP
# ============================================================

START_TIME=$(date +"%Y-%m-%d %H:%M:%S")


# ============================================================
# RUN BINARY
# ============================================================

echo "============================================================" >> "$FILE"
echo "EXECUTOR FOR BADNAWAR PRD ENERGY PIPELINE STARTED" >> "$FILE"
echo "Start time : $START_TIME" >> "$FILE"
echo "Binary     : $BINARY" >> "$FILE"
echo "============================================================" >> "$FILE"


"$BINARY" >> "$FILE" 2>&1

EXIT_CODE=$?


# ============================================================
# FINISH
# ============================================================

END_TIME=$(date +"%Y-%m-%d %H:%M:%S")

echo "============================================================" >> "$FILE"
echo "EXECUTOR FOR BADNAWAR PRD ENERGY PIPELINE FINISHED" >> "$FILE"
echo "End time   : $END_TIME" >> "$FILE"
echo "Exit code  : $EXIT_CODE" >> "$FILE"
echo "============================================================" >> "$FILE"
echo "" >> "$FILE"


# ============================================================
# EXIT WITH BINARY EXIT CODE
# ============================================================

exit $EXIT_CODE