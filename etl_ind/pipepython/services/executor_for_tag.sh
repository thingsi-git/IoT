#!/bin/bash

set -e

# Navigate to the Directory
cd /home/plcadmin/etl_jhika/pipepython

# Generate a timestamp for the log file
timestamp=$(date +"%Y-%m-%d_%H-%M-%S")

# Active the Virtual Environment
source cenv/bin/activate

# Run the Python Script
echo "===== Run started at $timestamp =====" >> /home/plcadmin/etl_jhika/pipepython/logs/executor_for_tag.log

python prod/executor_for_tag.py >> /home/plcadmin/etl_jhika/pipepython/logs/executor_for_tag.log 2>&1

echo "===== Run finished at $timestamp =====" >> /home/plcadmin/etl_jhika/pipepython/logs/executor_for_tag.log
# Deactivate the Virtual Environment
deactivate