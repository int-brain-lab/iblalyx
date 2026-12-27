#!/bin/bash
# A cron script to sync recently added/modified datasets to AWS.
# Run on SDSC from the datauser crontab every 2 hours (see crons/sdsc/datauser.crontab).
# Syncs everything modified since the last run (state kept in ~/Documents/.aws_sync.csv).
cd ~/Documents/PYTHON/alyx/alyx || exit 1
~/Documents/PYTHON/alyx/alyxvenv/bin/python manage.py update_aws --since-last -v 2 &>> ~/Documents/aws_sync.log && curl -fsS -m 10 --retry 5 -o /dev/null https://hc-ping.com/65985e64-a232-4dbc-beb6-c35cf52cdbea
