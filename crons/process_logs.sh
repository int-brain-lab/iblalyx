#!/bin/bash
# A cron script to process the S3 access logs of the public bucket.
# Run on SDSC from the datauser crontab (see crons/sdsc/datauser.crontab)
# $1 - the month to process: "this_month" or "last_month"
# $2 - optional ipinfo token; defaults to the contents of ~/.ipinfo_token (keep this out of git)
TOKEN=${2:-$(cat ~/.ipinfo_token)} || exit 1
source ~/Documents/PYTHON/envs/iblenv/bin/activate
python ~/Documents/PYTHON/iblalyx/scripts/process_logs.py "$1" "$TOKEN" > ~/s3_logs/s3_log.log 2>&1 && curl -fsS -m 10 --retry 5 -o /dev/null https://hc-ping.com/d067db71-0783-475e-8159-cf81fee57c6b
