#!/bin/bash

set -e

# Navigate to the Directory
cd /home/plcadmin/etl_jhika/pipepython

# Generate a timestamp for the log file
timestamp=$(date +"%Y-%m-%d_%H-%M-%S")

# Active the Virtual Environment
source cenv/bin/activate

# Run the Python Script
echo "===== Run started at $timestamp =====" >> /home/plcadmin/etl_jhika/pipepython/logs/transform_pb6t.log

python prod/transform_pb6t.py >> /home/plcadmin/etl_jhika/pipepython/logs/transform_pb6t.log 2>&1

echo "===== Run finished at $timestamp =====" >> /home/plcadmin/etl_jhika/pipepython/logs/transform_pb6t.log
# Deactivate the Virtual Environment
deactivate