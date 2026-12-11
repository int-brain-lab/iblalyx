#!/bin/bash
# A cron script to check for insertions that have been resolved and create and register the relevant channels datasets
# Run on SDSC from the datauser crontab every day (see crons/sdsc/datauser.crontab)
cd ~/Documents/PYTHON/alyx/alyx || exit 1
~/Documents/PYTHON/alyx/alyxvenv/bin/python manage.py shell < ~/Documents/PYTHON/iblalyx/scripts/upload_resolved_channels.py > ~/Documents/upload_channels.log 2>&1
