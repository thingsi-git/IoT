#!/bin/bash

FILE="/home/plcadmin/etl_sikar/pipepython/logs/sikar_dispatch.log"
LIMIT=$((500 * 1024 * 1024))   # 500 MB

if [[ ! -f "$FILE" ]]; then
    echo "Log file does not exist. It will be created by Python."
else
    SIZE_BYTES=$(wc -c < "$FILE")

    echo "The size of $FILE is $SIZE_BYTES bytes."

    if (( SIZE_BYTES >= LIMIT )); then
        echo "Log file reached 500 MB. Deleting old log..."
        rm -f "$FILE"
    fi
fi

# Navigate to Directory
cd /home/plcadmin/etl_sikar/pipepython || exit 1

# Activate Virtual Environment
source cenv/bin/activate

# Run Python Script
python prod/sikar_dispatch.py

# Deactivate Virtual Environment
deactivate