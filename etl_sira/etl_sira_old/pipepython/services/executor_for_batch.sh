#!/bin/bash

FILE="/home/plcadmin/etl_sira/etl_sira_old/pipepython/logs/executor_for_batch.log"

if [[ ! -f "$FILE" ]]; then
    echo "Error: File not found: $FILE"
    exit 1
fi

SIZE_BYTES=$(wc -c < "$FILE")
LIMIT=$((50 * 1024 * 1024))


echo "The size of $FILE is $SIZE_BYTES bytes."

# Navigate to Directory
cd /home/plcadmin/etl_sira/etl_sira_old/pipepython

# Generate a timestamp for the log file
timestamp=$(date +"%Y-%m-%d_%H-%M-%S")

# Active the Virtual Environment
source cenv/bin/activate

if (( SIZE_BYTES > LIMIT )); then
    # Run the Python Script
    

    python prod/executor_for_batch.py > $FILE 2>&1

    echo "===== Run started at $timestamp =====" >> $FILE

    echo "===== Run finished at $timestamp =====" >> $FILE
    echo  >> $FILE
    
    # Deactivate the Virtual Environment
    deactivate
else
    # Run the Python Script
    echo "===== Run started at $timestamp =====" >> $FILE

    python prod/executor_for_batch.py >> $FILE 2>&1

    echo "===== Run finished at $timestamp =====" >> $FILE
    echo  >> $FILE
    
    # Deactivate the Virtual Environment
    deactivate
fi
