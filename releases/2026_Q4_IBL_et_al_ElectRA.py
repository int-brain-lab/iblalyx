"""
ElectRA, the electrophysiological atlas of the mouse brain (IBL et al., 2026): the insertions of the
atlas that are in no earlier public release.

The atlas uses 1,049 insertions (feature release 2026_W42). Its derived data (channel features,
unit aggregates, histology tracks, probe details) are already public on the
`ibl-brain-wide-map-public` bucket under `aggregates/atlas/`. 323 of these insertions (230 sessions,
108 mice, 12 labs; 289 of them pass the atlas QC) are not on openalyx. Most were left out of the Brain
Wide Map because their session fails its behaviour criteria. This release makes their data public:

- ephys, every insertion: the spike sorting the atlas used (`collection` column of the insertion list),
  the raw AP and LF band data with their sync (`raw_ephys_data/probeXX`), and the session sync
  (`raw_ephys_data`, nidq) and `probes.description`. Brain regions (`channels.*`, `clusters.*` and
  `electrodeSites.*` locations) only for the insertions with a resolved alignment. NYU-29 2020-09-25 probe01
  is CRITICAL (experimenter, 2026-08-19: noise and artifacts, poor neural yield; 54 of 1,504 units pass the
  unit QC) but part of the atlas: it is released, with its insertion QC;
- behaviour (trials and wheel), in the sessions whose behaviour is not CRITICAL. The sessions failing the
  Brain Wide Map behaviour criterion or task QC are released, their trials labelled with dataset QC FAIL
  and a data notice (`scripts/2026-12-17_ElectRA_dataset_qc.py`). A wheel whose position and timestamps
  differ in length is left out;
- video, per camera, only when it can be synchronised: raw video, `camera.times` and Lightning Pose. DLC
  is not released. See the video section below.

Video. Of the 690 cameras of the 230 sessions, 15 sessions (45 cameras) have no raw video, on Alyx or on SDSC
(checked 2026-12-17). The others were labelled from the camera QC sync checks (timestamps, camera_times,
dropped_frames, pin_state, wheel_alignment), `2026_Q4_IBL_et_al_ElectRA_sessions.py`:
- the 91 cameras that had no QC or a stale one were QCed with ibllib CameraQC (ephys-atlas
  `sdsc-slurms/2026-12_electra-release/camera_qc.py`, streaming from Flatiron, dry run);
- dropped frames alone do not break the sync when the frame counter matches the video length (within 5
  frames): each recorded frame keeps its time. These cameras are released, their raw video, times and
  Lightning Pose labelled WARNING with a data notice;
- the unsynchronised cameras were recovered on SDSC where possible (`camera_sync.py`, 91 cameras, all
  frames read from the local video): with a GPIO pin state, the times are re-aligned on the audio TTLs;
  left and right cameras without GPIO are aligned by cross-correlating the wheel motion energy of the
  video with the wheel velocity, over the whole session. 16 cameras passed with their current times
  (stale or errored QC on Alyx), 35 were recovered and their new times registered on 2026-12-17 as
  revision `2026-12-17` of `camera.times`, the new default (`register.py`, as datauser on the SDSC host:
  18 sessions, 11 cameras that had no times). 40 could not be recovered (no Bonsai timestamps, broken
  wheel, no camera TTLs, wheel alignment rejected by its QC, times still failing the checks);
- the cameras that cannot be synchronised nor recovered are set to CRITICAL: the body cameras without
  GPIO (the wheel is often hidden from the body camera), the cameras whose frame counter or pin state
  disagree with the video, the unreadable video (no moov atom) and the 40 above;
- the released raw video, times and Lightning Pose of the synchronised cameras are set to PASS (dataset QC),
  WARNING for those with dropped frames;
- the Lightning Pose rows map to the frames: they must not outnumber the camera times (`pose_rows.csv`,
  read on SDSC). In 8 pre-GPIO cameras the times are 4 to 8 frames longer than the pose: brainbox
  `SessionLoader` drops the first times.

Inputs:
- `2026_Q4_IBL_et_al_ElectRA_pids.csv`, one row per insertion (pid, eid, subject, lab, pname,
  spike-sorting collection, qc_pass), from the public `df_probe_details.pqt` of project
  `ibl_neuropixel_brainwide_01`: the insertions of the feature release 2026_W42 that are not on
  openalyx (snapshot 2026-12-10);
- `2026_Q4_IBL_et_al_ElectRA_sessions.csv`, one row per session with its behaviour and video labels
  (`2026_Q4_IBL_et_al_ElectRA_sessions.py`).

Run `scripts/2026-12-17_ElectRA_dataset_qc.py` first: this script checks that no tagged dataset is CRITICAL.
"""

import sys
from pathlib import Path

import pandas as pd
from django.db.models import Q
from data.models import Dataset, Tag
from experiments.models import ProbeInsertion
import alyx.base

IBL_ALYX_ROOT = Path(alyx.base.__file__).parents[3].joinpath('iblalyx')
assert IBL_ALYX_ROOT.exists(), 'No IBL_ALYX_ROOT found, it is usually at the same directory level as the alyx repo'
sys.path.append(str(IBL_ALYX_ROOT.parent))

import iblalyx.releases.utils

DRY_RUN = True

TAG_NAME = '2026_Q4_IBL_et_al_ElectRA'
# Row counts of the default camera.times and Lightning Pose datasets, read on SDSC (ephys-atlas pose_rows.py)
FILE_POSE_ROWS = Path.home().joinpath(
    'PycharmProjects', 'ephys-atlas', 'sdsc-slurms', '2026-12_electra-release', 'pose_rows.csv')
CAMERAS = ('left', 'right', 'body')
# Brain location datasets, released only for the insertions with a resolved alignment
REGEX_LOCATION = r'^(channels|clusters|electrodeSites)\.(mlapdv|brainLocation\w*)\.'
DTYPES_BEHAVIOUR = ['trials.table', 'trials.goCueTrigger_times', 'trials.stimOff_times', 'wheel.position',
                    'wheel.timestamps', 'wheelMoves.intervals', 'wheelMoves.peakAmplitude']

df_pids = pd.read_csv(IBL_ALYX_ROOT.joinpath('releases', f'{TAG_NAME}_pids.csv'))
df_sessions = pd.read_csv(IBL_ALYX_ROOT.joinpath('releases', f'{TAG_NAME}_sessions.csv'))
assert df_pids['pid'].is_unique and df_pids.shape[0] == 323
assert set(df_sessions['eid']) == set(df_pids['eid']) and df_sessions.shape[0] == 230
pids = df_pids['pid'].tolist()
assert ProbeInsertion.objects.filter(id__in=pids).count() == len(pids)
resolved = set(str(p) for p in ProbeInsertion.objects.filter(
    id__in=pids, json__extended_qc__alignment_resolved=True).values_list('id', flat=True))
default = Dataset.objects.filter(default_dataset=True)

# Ephys: spike sorting of the atlas, raw probe data, electrode sites
q_sorting, q_raw, q_regions = Q(), Q(), Q()
for rec in df_pids.itertuples():
    q_sorting |= Q(session=rec.eid, collection=rec.collection)
    q_raw |= Q(session=rec.eid, collection=f'raw_ephys_data/{rec.pname}')
    if rec.pid in resolved:
        q_regions |= Q(session=rec.eid, collection=f'alf/{rec.pname}', name__startswith='electrodeSites.')
dsets_sorting = default.filter(q_sorting)
dsets_sorting = dsets_sorting.exclude(Q(name__regex=REGEX_LOCATION) & ~Q(probe_insertion__in=resolved))
dsets_ephys = (
    dsets_sorting | default.filter(q_raw) | default.filter(q_regions) |
    default.filter(session__in=df_sessions['eid'], collection='raw_ephys_data') |
    default.filter(session__in=df_sessions['eid'], collection='alf', name='probes.description.json')
)

# Behaviour: trials and wheel of the sessions whose behaviour is not CRITICAL
eids_behaviour = df_sessions.loc[df_sessions['release_behaviour'], 'eid'].tolist()
dsets_behaviour = default.filter(session__in=eids_behaviour, collection='alf', dataset_type__name__in=DTYPES_BEHAVIOUR)
# a wheel whose position and timestamps differ in length is broken and is not released
eids_bad_wheel = df_sessions.loc[~df_sessions['wheel_ok'], 'eid'].tolist()
dsets_behaviour = dsets_behaviour.exclude(session__in=eids_bad_wheel, dataset_type__name__startswith='wheel')

# Video: raw video, times and Lightning Pose of the cameras that can be synchronised
q_video = Q()
for cam in CAMERAS:
    # sync_ok, or sync_ok:dropped_frames (released, labelled WARNING by the dataset QC script)
    eids = df_sessions.loc[df_sessions[f'{cam}_video'].str.startswith('sync_ok'), 'eid'].tolist()
    q_video |= Q(session__in=eids, collection='raw_video_data', name=f'_iblrig_{cam}Camera.raw.mp4')
    q_video |= Q(session__in=eids, collection='alf', name__in=[
        f'_ibl_{cam}Camera.times.npy', f'_ibl_{cam}Camera.lightningPose.pqt'])
dsets_video = default.filter(q_video)

dsets = (dsets_ephys | dsets_behaviour | dsets_video).distinct()
df_datasets = iblalyx.releases.utils.dset2df(dsets)

# Checks
df = pd.DataFrame(dsets.values_list('id', 'session', 'collection', 'name', 'qc', 'probe_insertion', 'file_size'),
                  columns=['dataset_id', 'eid', 'collection', 'name', 'qc', 'pid', 'file_size'])
df[['dataset_id', 'eid', 'pid']] = df[['dataset_id', 'eid', 'pid']].astype(str)
assert not df['name'].str.contains(r'Camera\.dlc|Camera\.features|ROIMotionEnergy').any(), 'DLC must not be released'
assert (df['qc'] < 50).all(), f'{(df["qc"] == 50).sum()} CRITICAL datasets: run the dataset QC script first'
assert not df.duplicated(['eid', 'collection', 'name']).any()
for name in ('spikes.times.npy', 'clusters.channels.npy', 'channels.localCoordinates.npy'):
    n = df.merge(df_pids, on=['eid', 'collection']).query('name == @name')['pid_y'].nunique()
    assert n == len(pids), f'{name}: {n} insertions out of {len(pids)}'
for band in ('ap', 'lf'):
    n = df[df['name'].str.endswith(f'.{band}.cbin')].merge(
        df_pids.assign(collection='raw_ephys_data/' + df_pids['pname']), on=['eid', 'collection']).shape[0]
    assert n == len(pids), f'{band}.cbin: {n} insertions out of {len(pids)}'
# The recovered cameras must be tagged with their new times
recovered = df_sessions.melt(id_vars='eid', value_vars=[f'{c}_video' for c in CAMERAS], var_name='camera')
recovered = recovered.loc[recovered['value'] == 'sync_ok:recovered', ['eid', 'camera']]
recovered['camera'] = recovered['camera'].str.replace('_video', '')
assert len(recovered) == 35
revisions = dict(((str(e), n), r) for e, n, r in dsets.filter(name__endswith='Camera.times.npy').values_list(
    'session', 'name', 'revision__name'))
stale = [(r.eid, r.camera) for r in recovered.itertuples()
         if revisions.get((r.eid, f'_ibl_{r.camera}Camera.times.npy')) != '2026-12-17']
assert not stale, f'recovered cameras without their revision 2026-12-17 times: {stale}'
# Lightning Pose rows map one to one to the camera times. In pre-GPIO sessions the times may be a few frames longer
# than the video: brainbox SessionLoader drops the first times to match. The reverse cannot be fixed.
df_pose = df[df['name'].str.endswith('Camera.lightningPose.pqt')].assign(
    camera=lambda x: x['name'].str.extract(r'_ibl_(\w+)Camera\.', expand=False))
df_pose = df_pose.merge(pd.read_csv(FILE_POSE_ROWS), on=['eid', 'camera'], how='left')
# the rows of recovered cameras were checked against their new times when registered (register.py)
df_pose = df_pose[~df_pose.set_index(['eid', 'camera']).index.isin(recovered.set_index(['eid', 'camera']).index)]
assert df_pose['n_lightning_pose'].notna().all() and df_pose['n_times'].notna().all(), 'run pose_rows.py again'
df_pose['n_extra_times'] = df_pose['n_times'] - df_pose['n_lightning_pose']
assert (df_pose['n_extra_times'] >= 0).all(), df_pose.query('n_extra_times < 0')
print(f'{(df_pose["n_extra_times"] > 0).sum()} of {len(df_pose)} Lightning Pose with fewer rows than the camera times:')
print(df_pose.query('n_extra_times > 0').merge(df_sessions[['eid', 'subject', 'date']])[
    ['subject', 'date', 'camera', 'n_times', 'n_lightning_pose', 'n_extra_times']].to_string(index=False))
unresolved_locations = df[df['name'].str.match(REGEX_LOCATION) & ~df['pid'].isin(resolved)
                          & ~df['collection'].eq('raw_ephys_data')]
assert unresolved_locations.empty, unresolved_locations

df_datasets.to_parquet(IBL_ALYX_ROOT.joinpath('releases', f'{TAG_NAME}_datasets.pqt'))
df['kind'] = 'ephys'
df.loc[df['dataset_id'].isin(set(map(str, dsets_behaviour.values_list('id', flat=True)))), 'kind'] = 'behaviour'
df.loc[df['dataset_id'].isin(set(map(str, dsets_video.values_list('id', flat=True)))), 'kind'] = 'video'
print(df.groupby('kind').agg(n_datasets=('dataset_id', 'size'), n_sessions=('eid', 'nunique'),
                             TB=('file_size', lambda x: x.sum() / 1e12)))
print(f'{len(resolved)} resolved insertions release their brain regions')
print(f'{df.shape[0]} datasets, {len(pids)} insertions, {df["eid"].nunique()} sessions, '
      f'{df["file_size"].sum() / 1e12:.2f} TB')

if DRY_RUN is False:
    dsets2tag = Dataset.objects.filter(id__in=df_datasets['dataset_id'])
    tag, _ = Tag.objects.get_or_create(name=TAG_NAME, protected=True, public=True)
    tag.datasets.set(dsets2tag)
    # Then add f'{TAG_NAME}_datasets.pqt' and the tag id to PUBLIC_DS_FILES / PUBLIC_DS_TAGS in
    # releases/utils.py
    print(f'tag {tag.name}: {tag.id}')
