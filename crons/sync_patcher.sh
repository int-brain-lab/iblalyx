#!/bin/bash
# A cron script to sync datasets from AWS patcher to flatiron
# Run on SDSC from the datauser crontab every day (see crons/sdsc/datauser.crontab)
cd ~/Documents/PYTHON/alyx/alyx || exit 1
source ../alyxvenv/bin/activate
./manage.py sync_patcher sync > ~/Documents/sync_patcher.log 2>&1
