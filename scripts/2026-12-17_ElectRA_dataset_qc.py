"""
ElectRA release (IBL et al., 2026): dataset QC and data notices of the behaviour and video, run in the Django shell.

Reads `releases/2026_Q4_IBL_et_al_ElectRA_sessions.csv` (`releases/2026_Q4_IBL_et_al_ElectRA_sessions.py`).
- Video: the cameras that cannot be synchronised and cannot be recovered have their datasets (raw video, times,
  DLC, Lightning Pose and derived) set to CRITICAL:
  - body cameras without GPIO that fail the sync: the audio TTLs cannot re-align them, and the wheel motion
    alignment does not apply to the body camera;
  - the cameras whose frame counter or GPIO pin state disagree with the video (`frame_count`, `pin_state`);
  - unreadable videos (no moov atom).
  The cameras with dropped frames but a frame counter matching the video (`sync_ok:dropped_frames`) are released:
  their raw video, times and Lightning Pose are set to WARNING and linked to a data notice. Those of the other
  released cameras, synchronised (`sync_ok`, `sync_ok:recovered`), are set to PASS when their QC is not set.
  - the cameras that the SDSC recovery (ephys-atlas `sdsc-slurms/2026-12_electra-release/camera_sync.py`) could
    not synchronise: re-extraction of the times on the audio TTLs (GPIO) or wheel motion energy alignment
    (left/right) failed or could not run (no Bonsai timestamps, broken wheel, no camera TTLs), read from
    `camera_sync.pqt` (copied from SDSC once all its cameras are done).
  The cameras with recovered times are not released until the new times are registered. The sessions without raw
  video (none on SDSC either) have no video to release.
- Behaviour: in the sessions whose behaviour is released, the trials datasets of the sessions that fail the Brain
  Wide Map criteria are set to FAIL, and linked to a data notice per reason (behaviour criterion, task QC).

A dataset QC is only ever raised, never lowered. Notices are matched by title so this script may be re-run.
"""
import sys
from pathlib import Path
from textwrap import dedent

import pandas as pd
from django.db import transaction
from django.db.models import Q
from data.models import DataNotice, Dataset
import alyx.base

IBL_ALYX_ROOT = Path(alyx.base.__file__).parents[3].joinpath('iblalyx')
sys.path.append(str(IBL_ALYX_ROOT.parent))

COMMIT = False  # Set to True to write; otherwise only print what would be done
TAG_NAME = '2026_Q4_IBL_et_al_ElectRA'
CRITICAL, FAIL, WARNING, PASS = 50, 40, 30, 10
CAMERAS = ('left', 'right', 'body')
VIDEO_DTYPES = ['_iblrig_Camera.raw', 'camera.times', 'camera.dlc', 'camera.lightningPose', 'camera.features',
                'camera.ROIMotionEnergy', 'ROIMotionEnergy.position', 'camera.pawstates']
# SDSC camera times recovery results, copied from /mnt/home/owinter/ceph/electra_camera_sync/camera_sync.pqt
FILE_CAMERA_SYNC = Path.home().joinpath(
    'PycharmProjects', 'ephys-atlas', 'sdsc-slurms', '2026-12_electra-release', 'camera_sync.pqt')
TRIALS_DTYPES = ['trials.table', 'trials.goCueTrigger_times', 'trials.stimOff_times']

NOTICES = {
    'behaviour_criterion_fail': dict(
        importance=DataNotice.IMPORTANCE.MINOR,
        description=dedent("""\
            ### Behaviour below the Brain Wide Map performance criterion
            The mouse did fewer than 400 trials, or no more than 90 % of the easy-contrast trials (contrast >= 50 %)
            were correct, in this session. The Brain Wide Map excludes such sessions. The trials are correct and
            synchronised, but the behaviour may not be representative of an expert mouse.
            The criterion is `extended_qc.behavior` of the session (`brainbox.behavior.training.criterion_delay`)."""),
    ),
    'task_qc_fail': dict(
        importance=DataNotice.IMPORTANCE.MINOR,
        description=dedent("""\
            ### Trials failing the Brain Wide Map task QC
            At least one of the task QC checks used to select the Brain Wide Map sessions passes on fewer than 90 % of
            the trials of this session. The session extended QC lists the proportion of passing trials for each check
            (`_task_*` keys); the checks used are stimOn_goCue_delays, response_feedback_delays,
            wheel_move_before_feedback, wheel_freeze_during_quiescence, error_trial_event_sequence,
            correct_trial_event_sequence, reward_volumes, reward_volume_set, stimulus_move_before_goCue and
            audio_pre_trial. Filter the trials on the failing checks before analysis."""),
    ),
}
NOTICE_DROPPED = dict(
    importance=DataNotice.IMPORTANCE.MINOR,
    description=dedent("""\
        ### Video with dropped frames
        The camera dropped more than 0.1 % of its frames during this session: the video has gaps. The frame counter
        embedded in the video matches the number of frames, so each recorded frame is assigned its time and the
        `camera.times` are synchronised. Expect irregular intervals between consecutive frame times; the number of
        dropped frames is in the session extended QC (`_video<Camera>_dropped_frames`: outcome, number of dropped
        frames, frame counter minus video length)."""),
)

df = pd.read_csv(IBL_ALYX_ROOT.joinpath('releases', f'{TAG_NAME}_sessions.csv'))
assert df.shape[0] == 230

# Video: the datasets of the cameras that cannot be synchronised nor recovered
if FILE_CAMERA_SYNC.exists():
    camera_sync = pd.read_parquet(FILE_CAMERA_SYNC)
    assert camera_sync.shape[0] == 91
    assert not camera_sync['status'].eq('missing').any(), 'the SDSC camera sync is not finished'
    failed_sync = camera_sync[~camera_sync['sync_ok_new']]
    print(f'SDSC recovery: {len(camera_sync) - len(failed_sync)} cameras synchronised, {len(failed_sync)} not '
          f'({failed_sync["status"].eq("error").sum()} errors)')
else:
    failed_sync = pd.DataFrame(columns=['eid', 'camera'])
    print(f'{FILE_CAMERA_SYNC} not found: the cameras of the SDSC recovery are left as they are')
q_video = Q()
for cam in CAMERAS:
    label = df[f'{cam}_video']
    unsynced = label.str.match(r'^(sync_fail|no_camera_times)')
    unrecoverable = (unsynced & ~df[f'{cam}_gpio']) if cam == 'body' else pd.Series(False, index=df.index)
    # the frame counter or the GPIO pin state disagree with the video: the frames cannot be assigned their times
    unrecoverable |= label.str.match(r'^sync_fail:.*(frame_count|pin_state)')
    unrecoverable |= df['eid'].isin(failed_sync.loc[failed_sync['camera'] == cam, 'eid'])
    eids = df.loc[unrecoverable | (label == 'unreadable_video'), 'eid'].tolist()
    q_video |= Q(session__in=eids) & (Q(name__contains=f'{cam}Camera.') | Q(name__contains=f'{cam}ROIMotionEnergy.'))
dsets_video = Dataset.objects.filter(q_video, dataset_type__name__in=VIDEO_DTYPES, default_dataset=True)
video_to_set = dsets_video.filter(qc__lt=CRITICAL)
print(f'video: {dsets_video.count()} datasets of unsynchronised cameras, {video_to_set.count()} to set to CRITICAL')
print(pd.Series(video_to_set.values_list('dataset_type__name', flat=True)).value_counts().to_dict())

# Video: the released datasets of the cameras with dropped frames, labelled WARNING
q_dropped = Q()
for cam in CAMERAS:
    eids = df.loc[df[f'{cam}_video'] == 'sync_ok:dropped_frames', 'eid'].tolist()
    q_dropped |= Q(session__in=eids, name__in=[
        f'_iblrig_{cam}Camera.raw.mp4', f'_ibl_{cam}Camera.times.npy', f'_ibl_{cam}Camera.lightningPose.pqt'])
dsets_dropped = Dataset.objects.filter(q_dropped, default_dataset=True)
dropped_to_set = dsets_dropped.filter(qc__lt=WARNING)
print(f'video: {dsets_dropped.count()} datasets of cameras with dropped frames, {dropped_to_set.count()} to set to WARNING')

# Video: the released datasets of the synchronised cameras, PASS
q_synced = Q()
for cam in CAMERAS:
    eids = df.loc[df[f'{cam}_video'].isin(['sync_ok', 'sync_ok:recovered']), 'eid'].tolist()
    q_synced |= Q(session__in=eids, name__in=[
        f'_iblrig_{cam}Camera.raw.mp4', f'_ibl_{cam}Camera.times.npy', f'_ibl_{cam}Camera.lightningPose.pqt'])
dsets_synced = Dataset.objects.filter(q_synced, default_dataset=True)
synced_to_set = dsets_synced.filter(qc__lt=PASS)
print(f'video: {dsets_synced.count()} datasets of synchronised cameras, {synced_to_set.count()} to set to PASS')

# Behaviour: the trials of the released sessions failing a Brain Wide Map criterion
released = df[df['release_behaviour']]
trials = {}
for reason in NOTICES:
    eids = released.loc[released['behaviour_label'].str.contains(reason), 'eid'].tolist()
    trials[reason] = Dataset.objects.filter(session__in=eids, dataset_type__name__in=TRIALS_DTYPES, default_dataset=True)
    print(f'{reason}: {len(eids)} sessions, {trials[reason].count()} trials datasets')
trials_to_set = (trials['behaviour_criterion_fail'] | trials['task_qc_fail']).filter(qc__lt=FAIL).distinct()
print(f'trials: {trials_to_set.count()} datasets to set to FAIL')

if COMMIT:
    with transaction.atomic():
        n = video_to_set.count()  # Alyx's Dataset manager update returns None
        video_to_set.update(qc=CRITICAL)
        print(f'{n} video datasets set to CRITICAL')
        n = trials_to_set.count()  # Alyx's Dataset manager update returns None
        trials_to_set.update(qc=FAIL)
        print(f'{n} trials datasets set to FAIL')
        n = synced_to_set.count()  # Alyx's Dataset manager update returns None
        synced_to_set.update(qc=PASS)
        print(f'{n} video datasets of synchronised cameras set to PASS')
        n = dropped_to_set.count()  # Alyx's Dataset manager update returns None
        dropped_to_set.update(qc=WARNING)
        print(f'{n} video datasets with dropped frames set to WARNING')
        title = NOTICE_DROPPED['description'].splitlines()[0]
        notice = DataNotice.objects.filter(description__startswith=title).first() or DataNotice.objects.create(
            **NOTICE_DROPPED)
        notice.datasets.add(*dsets_dropped)
        print(f'notice {notice.pk} (dropped frames): {notice.datasets.count()} datasets')
        for reason, kwargs in NOTICES.items():
            title = kwargs['description'].splitlines()[0]
            notice = DataNotice.objects.filter(description__startswith=title).first()
            if notice is None:
                notice = DataNotice.objects.create(**kwargs)
            notice.datasets.add(*trials[reason])
            print(f'notice {notice.pk} ({reason}): {notice.datasets.count()} datasets')
