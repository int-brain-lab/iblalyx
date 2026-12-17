"""
ElectRA release (IBL et al., 2026): behaviour and video labels of the 230 sessions, run in the Django shell.

Writes `2026_Q4_IBL_et_al_ElectRA_sessions.csv`, one row per session, read by `2026_Q4_IBL_et_al_ElectRA.py`
(what to tag) and `scripts/2026-12-17_ElectRA_dataset_qc.py` (dataset QC and data notices).

Behaviour and video are labelled independently.

Behaviour, with the inclusion criteria of the Brain Wide Map (`brainwidemap.bwm_query`):
- `critical`: the session QC is CRITICAL for a reason other than video (task QC, experimenter, task sign-off, e.g.
  missing audio TTLs or synching impossible). Trials and wheel are not released.
- `behaviour_criterion_fail`: `extended_qc.behavior` is 0, i.e. fewer than 400 trials or no more than 90 % correct on
  easy contrasts (`brainbox.behavior.training.criterion_delay`). Released, labelled.
- `task_qc_fail`: one of the 10 BWM task QC checks passes on fewer than 90 % of trials, and the experimenter did not
  mark the task QC as PASS. Released, labelled.
- `pass`: none of the above.
`wheel_ok` is False when the wheel position and timestamps differ in length: the wheel is then not released.

Video, per camera (left, right, body): `sync_ok` when the raw video and `camera.times` exist and none of the sync
checks fails (timestamps, camera_times, dropped_frames, pin_state, wheel_alignment); `sync_ok:dropped_frames` when
frames were dropped but the frame counter matches the video length (within 5 frames), so each recorded frame keeps
its time; otherwise the reason (`frame_count` when the frame counter and the video length differ by 5 or more).
`sync_ok*` cameras are released with their Lightning Pose, `sync_ok:dropped_frames` labelled WARNING. See
`scripts/2026-12-17_ElectRA_dataset_qc.py` for the cameras set to CRITICAL.

The 91 unsynchronised cameras that could be recovered were re-processed on SDSC (ephys-atlas
`sdsc-slurms/2026-12_electra-release/camera_sync.py`, results in `camera_sync.pqt`, which overrides the labels above):
- `sync_ok` / `sync_ok:dropped_frames`: the current times pass the sync checks on the full local video (the Alyx QC
  was stale or had errored);
- `sync_ok:recovered`: the times were re-extracted, by aligning the GPIO pin state on the audio TTLs or the wheel
  motion energy on the wheel velocity, and pass the sync checks. They were registered on 2026-12-17 as revision
  `2026-12-17` of `camera.times`, the new default (`register.py`, 35 cameras, 18 sessions);
- `sync_fail:sdsc_error` (the recovery could not run: no Bonsai timestamps, broken or missing wheel, no camera TTLs)
  or `sync_fail:sdsc:<checks>` (the new times still fail): set to CRITICAL.
The 15 sessions with `no_raw_video` have no raw video on SDSC either (checked 2026-12-17: none of the subjects has a
`*Camera.raw*` file on the recording date); their video is not released.

The camera QC of the 91 cameras that had none or a stale one, and the behaviour criterion of the 10 sessions that
had none, were computed in dry run (ephys-atlas `sdsc-slurms/2026-12_electra-release`). Until they are written to
Alyx, their results are read from the files below and override the Alyx values.
"""
import ast
import json
import re
import sys
from pathlib import Path

import pandas as pd
from actions.models import Session
from data.models import Dataset
import alyx.base

IBL_ALYX_ROOT = Path(alyx.base.__file__).parents[3].joinpath('iblalyx')
assert IBL_ALYX_ROOT.exists(), 'No IBL_ALYX_ROOT found, it is usually at the same directory level as the alyx repo'
sys.path.append(str(IBL_ALYX_ROOT.parent))

TAG_NAME = '2026_Q4_IBL_et_al_ElectRA'
DRY_RUN_RESULTS = Path.home().joinpath('PycharmProjects', 'ephys-atlas', 'sdsc-slurms', '2026-12_electra-release')
FILE_CAMERA_QC = DRY_RUN_RESULTS.joinpath('camera_qc_results.pqt')
FILE_BEHAVIOUR_QC = DRY_RUN_RESULTS.joinpath('behaviour_qc_results.csv')
FILE_CAMERA_SYNC = DRY_RUN_RESULTS.joinpath('camera_sync.pqt')  # SDSC camera times recovery
CAMERAS = ('left', 'right', 'body')
SYNC_CHECKS = ('timestamps', 'camera_times', 'dropped_frames', 'pin_state', 'wheel_alignment')
TASK_CHECKS = ('stimOn_goCue_delays', 'response_feedback_delays', 'wheel_move_before_feedback',
               'wheel_freeze_during_quiescence', 'error_trial_event_sequence', 'correct_trial_event_sequence',
               'reward_volumes', 'reward_volume_set', 'stimulus_move_before_goCue', 'audio_pre_trial')
VIDEO_QC_KEYS = ('videoLeft', 'videoRight', 'videoBody', 'dlcLeft', 'dlcRight', 'dlcBody')
# Raw videos with no moov atom (recording not finalised): they cannot be decoded
UNREADABLE_VIDEOS = {('0665c9f3-bd23-4cc7-b6cd-77a576059670', 'left')}


def parse(value):
    """Parse an extended QC value stored as a string (list, tuple or the repr of an ibllib QC enum) to Python."""
    if isinstance(value, str) and value.startswith(('(', '[')):
        return ast.literal_eval(re.sub(r'<QC\.(\w+): \d+>', r"'\1'", value))
    return value


def outcome(value):
    """Reduce an extended QC value (outcome, bool, or list/tuple starting with one) to 'PASS', 'FAIL' or 'NA'."""
    value = parse(value)
    value = value[0] if isinstance(value, (list, tuple)) and value else value
    if isinstance(value, str) and value.isdigit():  # QC enum value: 0 NOT_SET, 10 PASS, 30 WARNING, 40 FAIL, 50 CRITICAL
        value = {0: 'NOT_SET', 40: 'FAIL', 50: 'CRITICAL'}.get(int(value), 'PASS')
    if value is None or value in ('NOT_SET', 'None'):
        return 'NA'
    return 'FAIL' if value in (False, 'FAIL', 'CRITICAL') else 'PASS'


def video_label(xqc, cam, names):
    """
    Sync label of a camera: 'sync_ok', 'sync_ok:dropped_frames', or the reason it cannot be released.

    Dropped frames alone do not break the sync: the frame counter and GPIO assign each recorded frame its time. They
    are a sync failure (`frame_count`) only when the frame counter and the video length differ by 5 frames or more.
    A dropped frames failure without these details (old QC) stays `dropped_frames`.
    """
    if f'_iblrig_{cam}Camera.raw.mp4' not in names:
        return 'no_raw_video'
    if f'_ibl_{cam}Camera.times.npy' not in names:
        return 'no_camera_times'
    key = f'_video{cam.capitalize()}_'
    if xqc.get(f'{key}timestamps') is None:
        return 'not_qced'
    fails = [k for k in SYNC_CHECKS if outcome(xqc.get(key + k)) == 'FAIL']
    # current ibllib skips the wheel alignment for the body camera, as the wheel is often hidden
    if cam == 'body':
        fails = [k for k in fails if k != 'wheel_alignment']
    dropped = parse(xqc.get(f'{key}dropped_frames'))
    dropped_only = False
    if 'dropped_frames' in fails and isinstance(dropped, (list, tuple)) and len(dropped) == 3:
        fails.remove('dropped_frames')  # (outcome, n_dropped, n_frame_counter - n_video_frames)
        if abs(dropped[2]) >= 5:
            fails.append('frame_count')
        else:
            dropped_only = True
    if fails:
        return 'sync_fail:' + ','.join(fails)
    return 'sync_ok:dropped_frames' if dropped_only else 'sync_ok'


df_pids = pd.read_csv(IBL_ALYX_ROOT.joinpath('releases', f'{TAG_NAME}_pids.csv'))
eids = df_pids['eid'].unique().tolist()
camera_qc = pd.read_parquet(FILE_CAMERA_QC) if FILE_CAMERA_QC.exists() else None
camera_sync = pd.read_parquet(FILE_CAMERA_SYNC).set_index(['eid', 'camera'])
assert camera_sync.shape[0] == 91 and not camera_sync['status'].eq('missing').any()


def sdsc_label(rec):
    """Video label of a camera from the SDSC recovery, see the docstring."""
    def true(k):
        return pd.notna(rec.get(k)) and bool(rec[k])

    if true('current.sync_ok'):
        return 'sync_ok:dropped_frames' if true('current.dropped_frames') else 'sync_ok'
    if true('new.sync_ok'):
        return 'sync_ok:recovered'
    if rec['status'] == 'error':
        return 'sync_fail:sdsc_error'
    fails = [rec[k] for k in ('new.sync_fails', 'current.sync_fails') if isinstance(rec.get(k), str) and rec[k]]
    return 'sync_fail:sdsc:' + (fails[0] if fails else 'no_checks')


behaviour_qc = pd.read_csv(FILE_BEHAVIOUR_QC).set_index('eid') if FILE_BEHAVIOUR_QC.exists() else None

rows = []
for s in Session.objects.filter(id__in=eids).select_related('subject', 'lab'):
    eid, xqc = str(s.id), dict(s.extended_qc or {})
    names = set(Dataset.objects.filter(session=s, default_dataset=True).values_list('name', flat=True))
    if behaviour_qc is not None and eid in behaviour_qc.index and xqc.get('behavior') is None:
        xqc['behavior'] = behaviour_qc.loc[eid, 'behavior']
    # Behaviour
    critical_keys = [k for k, v in xqc.items() if not k.startswith('_') and v == 'CRITICAL']
    behaviour_critical = s.qc == 50 and not (critical_keys and set(critical_keys) <= set(VIDEO_QC_KEYS))
    task_fail = [k for k in TASK_CHECKS if isinstance(xqc.get(f'_task_{k}'), (int, float))
                 and xqc[f'_task_{k}'] < 0.9 and xqc.get('_experimenter_task') != 'PASS']
    labels = []
    if behaviour_critical:
        labels.append('critical:' + (','.join(k for k in critical_keys if k not in VIDEO_QC_KEYS) or 'sign-off'))
    if xqc.get('behavior') is not None and int(xqc['behavior']) == 0:
        labels.append('behaviour_criterion_fail')
    if task_fail:
        labels.append('task_qc_fail:' + ','.join(task_fail))
    assert xqc.get('behavior') is not None or behaviour_critical, f'{eid}: no behaviour criterion'
    # The wheel position and timestamps must have the same length (both float64)
    sizes = dict(Dataset.objects.filter(session=s, default_dataset=True, collection='alf', name__in=[
        '_ibl_wheel.position.npy', '_ibl_wheel.timestamps.npy']).values_list('name', 'file_size'))
    wheel_ok = len(sizes) == 2 and len(set(sizes.values())) == 1
    row = dict(eid=eid, subject=s.subject.nickname, lab=s.lab.name, date=s.start_time.date(),
               n_trials=s.n_trials, behaviour_label=';'.join(labels) or 'pass', release_behaviour=not behaviour_critical,
               wheel_ok=wheel_ok)
    # Video
    for cam in CAMERAS:
        row[f'{cam}_lightningPose'] = f'_ibl_{cam}Camera.lightningPose.pqt' in names
        row[f'{cam}_gpio'] = f'_iblrig_{cam}Camera.GPIO.bin' in names  # needed to re-align the times to the audio TTLs
        rec = camera_qc[(camera_qc['eid'] == eid) & (camera_qc['camera'] == cam)] if camera_qc is not None else []
        assert len(rec) <= 1
        if len(rec) and pd.isna(rec.iloc[0].get('error')):  # dry-run checks override the Alyx ones
            xqc.update(json.loads(rec.iloc[0]['metrics']))  # raw check values, e.g. '(<QC.FAIL: 40>, 3824, 0)'
        elif (eid, cam) in UNREADABLE_VIDEOS:
            row[f'{cam}_video'] = 'unreadable_video'
            continue
        elif len(rec):  # the QC errored: label from the Alyx extended QC if there is one
            label = video_label(xqc, cam, names)
            row[f'{cam}_video'] = 'qc_error' if label == 'not_qced' else label
            continue
        row[f'{cam}_video'] = video_label(xqc, cam, names)
    for cam in CAMERAS:
        if (eid, cam) in camera_sync.index:
            row[f'{cam}_video'] = sdsc_label(camera_sync.loc[(eid, cam)].to_dict())
    rows.append(row)

df = pd.DataFrame(rows).sort_values(['lab', 'subject', 'date']).reset_index(drop=True)
assert df.shape[0] == len(eids) == 230
df.to_csv(IBL_ALYX_ROOT.joinpath('releases', f'{TAG_NAME}_sessions.csv'), index=False)
print(df['behaviour_label'].str.split(';').explode().str.split(':').str[0].value_counts().to_dict())
print('release behaviour:', df['release_behaviour'].sum(), '| wheel not ok:', df.loc[~df['wheel_ok'], 'eid'].tolist())
for cam in CAMERAS:
    print(cam, df[f'{cam}_video'].value_counts().to_dict())
