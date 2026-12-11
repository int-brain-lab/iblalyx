#!/bin/bash
# A cron script to create the subject trials aggregates for new subjects
# Run on SDSC from the datauser crontab twice a week (see crons/sdsc/datauser.crontab)
cd ~/Documents/PYTHON/alyx/alyx || exit 1
source ../alyxvenv/bin/activate
python ~/Documents/PYTHON/iblalyx/scripts/aggregate_all_subjects_trials.py --only-new-subjects > /mnt/ibl/aggregates/logs/subjectTrials.log 2>&1
