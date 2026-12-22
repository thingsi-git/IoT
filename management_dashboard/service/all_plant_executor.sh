#!/bin/bash

set -euo pipefail

BASE="/home/plcadmin/plant_dashboard/services"
LOG_DIR="/home/plcadmin/plant_dashboard/logs"

mkdir -p "$LOG_DIR"

LOG_FILE="$LOG_DIR/plant_4hour_$(date +%Y-%m-%d).log"

exec >> "$LOG_FILE" 2>&1

TOTAL_JOBS=0
SUCCESS_JOBS=0
FAILED_JOBS=0
FAILED_DETAILS=()

echo "=================================================="
echo "4-HOUR PLANT REFRESH STARTED: $(date)"
echo "=================================================="


run_job() {
    local JOB_NAME="$1"
    local SCRIPT_PATH="$2"
    local EXIT_CODE

    TOTAL_JOBS=$((TOTAL_JOBS + 1))

    echo ""
    echo "[$(date)] STARTING: $JOB_NAME"
    echo "Script: $SCRIPT_PATH"

    if /bin/bash "$SCRIPT_PATH"; then
        SUCCESS_JOBS=$((SUCCESS_JOBS + 1))

        echo "[$(date)] COMPLETED: $JOB_NAME"
    else
        EXIT_CODE=$?
        FAILED_JOBS=$((FAILED_JOBS + 1))

        FAILED_DETAILS+=(
            "$JOB_NAME | Exit code: $EXIT_CODE | Script: $SCRIPT_PATH"
        )

        echo "[$(date)] FAILED: $JOB_NAME"
        echo "Exit code: $EXIT_CODE"
        echo "Script: $SCRIPT_PATH"
        echo "Continuing with the next job."
    fi

    return 0
}


# ==================================================
# RAJPURA
# ==================================================

run_job "RJP Production" "$BASE/rjp/rjp_prd_energy.sh"
run_job "RJP Pellet"     "$BASE/rjp/rjp_pm_set.sh"
run_job "RJP Bagging"    "$BASE/rjp/rjp_bgm_set.sh"


# ==================================================
# JAGDISHPUR
# ==================================================

run_job "JGP Production" "$BASE/jgp/jgp_prd_energy.sh"
run_job "JGP Pellet"     "$BASE/jgp/jgp_pm_set.sh"
run_job "JGP Bagging"    "$BASE/jgp/jgp_bgm_set.sh"


# ==================================================
# JAJPUR
# ==================================================

run_job "JJP Production" "$BASE/jjp/jjp_prd_energy.sh"
run_job "JJP Pellet"     "$BASE/jjp/jjp_pm_set.sh"
run_job "JJP Bagging"    "$BASE/jjp/jjp_bgm_set.sh"


# ==================================================
# MUZAFFARPUR
# ==================================================

run_job "MJF Production" "$BASE/mjf/mjf_prd_energy.sh"
run_job "MJF Pellet"     "$BASE/mjf/mjf_pm_set.sh"
run_job "MJF Bagging"    "$BASE/mjf/mjf_bgm_set.sh"


# ==================================================
# JHIKA
# ==================================================

run_job "Jhika Production" "$BASE/jhika/jhika_prd_energy.sh"
run_job "Jhika Pellet"     "$BASE/jhika/jhika_ext_set.sh"
run_job "Jhika Bagging"    "$BASE/jhika/jhika_bgm_set.sh"


# ==================================================
# SIKAR
# ==================================================

run_job "Sikar Production" "$BASE/sikar/sikar_prd_energy.sh"
run_job "Sikar Pellet"     "$BASE/sikar/sikar_pm_set.sh"
run_job "Sikar Bagging"    "$BASE/sikar/sikar_bgm_set.sh"


# ==================================================
# SIRA
# ==================================================

run_job "Sira Production" "$BASE/sira_old/sira_old_prd_energy.sh"
run_job "Sira Pellet"     "$BASE/sira_old/sira_old_pm_set.sh"
run_job "Sira Bagging"    "$BASE/sira_old/sira_old_bgm_set.sh"

# ==================================================
# TOLAGAON COMM
# ==================================================

run_job "TOLAGAON COMM Production" "$BASE/tolagaon_comm/tolagaon_comm_prd_energy.sh"
run_job "TOLAGAON COMM Pellet"     "$BASE/tolagaon_comm/tolagaon_comm_pm_set.sh"
run_job "TOLAGAON COMM Bagging"    "$BASE/tolagaon_comm/tolagaon_comm_bgm_set.sh"


# ==================================================
# INDAMARA PF
# ==================================================

run_job "INDAMARA PF Production" "$BASE/ind_pf/ind_pf_prd_energy.sh"
run_job "INDAMARA PF Pellet"     "$BASE/ind_pf/ind_pf_pm_set.sh"
run_job "INDAMARA PF Bagging"    "$BASE/ind_pf/ind_pf_bgm_set.sh"

# ==================================================
# INDAMARA SF
# ==================================================

run_job "INDAMARA SF Production" "$BASE/ind_sf/ind_sf_prd_energy.sh"
run_job "INDAMARA SF Pellet"     "$BASE/ind_sf/ind_sf_pm_set.sh"
run_job "INDAMARA SF Bagging"    "$BASE/ind_sf/ind_sf_bgm_set.sh"

# ==================================================
# BADNAWAR
# ==================================================

run_job "BADNAWAR Production" "$BASE/badnawar/badnawar_prd_energy.sh"
run_job "BADNAWAR Pellet"     "$BASE/badnawar/badnawar_pm_set.sh"
run_job "BADNAWAR Bagging"    "$BASE/badnawar/badnawar_bgm_set.sh"

# ==================================================
# QUALITY
# ==================================================

run_job "Quality" "$BASE/quality/quality_data.sh"


# ==================================================
# BATCHING
# ==================================================

run_job "Batching" "$BASE/batching/batching_perf.sh"


# ==================================================
# JOB SUMMARY
# ==================================================

echo ""
echo "=================================================="
echo "PLANT JOB SUMMARY: $(date)"
echo "Total jobs : $TOTAL_JOBS"
echo "Successful : $SUCCESS_JOBS"
echo "Failed     : $FAILED_JOBS"
echo "=================================================="


# ==================================================
# GOLD LAYER / SP EXECUTOR
# Runs only if every job above completed successfully
# ==================================================

if (( FAILED_JOBS > 0 )); then
    echo ""
    echo "FAILED JOBS:"

    for DETAIL in "${FAILED_DETAILS[@]}"; do
        echo "  $DETAIL"
    done

    echo ""
    echo "SP EXECUTOR SKIPPED: One or more jobs failed."
    echo "4-HOUR REFRESH FINISHED WITH FAILURES: $(date)"

    exit 1
fi

echo ""
echo "=================================================="
echo "ALL PLANT JOBS COMPLETED SUCCESSFULLY"
echo "STARTING SP EXECUTOR: $(date)"
echo "=================================================="

if /bin/bash "$BASE/plant_perf_sp_executor.sh"; then
    echo ""
    echo "=================================================="
    echo "SP EXECUTOR COMPLETED SUCCESSFULLY: $(date)"
    echo "4-HOUR REFRESH COMPLETED"
    echo "=================================================="
else
    EXIT_CODE=$?

    echo ""
    echo "=================================================="
    echo "SP EXECUTOR FAILED: $(date)"
    echo "Exit code: $EXIT_CODE"
    echo "4-HOUR REFRESH FINISHED WITH FAILURES"
    echo "=================================================="

    exit "$EXIT_CODE"
fi
