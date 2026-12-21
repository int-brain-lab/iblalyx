"""
Corrected spike times of the probe insertions whose probe sync is corrupted by a glitch during the recording.

In 11 insertions (8 sessions), a sync glitch after the start of the recording (dropped edges, duplicate burst on the
probe or the nidq, single edge glitch, irregular 3A reference) breaks the pairing of the probe and nidq sync edges
from its onset on: spike times after the onset are off by up to 17 s against behaviour (the
lfpack residuals, up to 76 s, also count sync edges after the last spike). Different defect from the
probe sync lag (2026_Q4_IBL_et_al_probe_sync_lag.py), where the first edges are missing and the whole recording is
shifted by k x 0.5 s. Investigation: https://github.com/int-brain-lab/lfpack/issues/8, report
oliche-quarto/analyses/2026-08-lfpack-sync-issues (`reissue_sync.py`).

The insertions (`2027_Q1_IBL_et_al_probe_sync_glitches_pids.csv`) get a new default revision `REVISION` of:
- `raw_ephys_data/probeXX/*.sync.npy`, `*.timestamps.npy`: the probe sync;
- `alf/probeXX[/<sorter>]/spikes.times.npy`: the spike times, for every spike sorting collection;
- `alf/probeXX[/<sorter>]/passingSpikes.table.pqt`: the spikes of the good units, where there is one.

Stage 1 (always, read only): list the datasets that the patch supersedes (every revision of the probe sync and of the
spike times of each collection), check the expected counts and write `<TAG_NAME>_superseded.pqt`.
Stage 2 (once `REVISION` is registered): tag the new public datasets as for the sync lag release:
- `TAG_NAME`: the release as a whole, the 11 insertions (no `BWM` in the name, it holds non-BWM pids);
- `NEW_TAGS`: one new dated tag per affected project, holding the new datasets whose superseded dataset is in one of
  its members. Its members are the complete member list of the current dated tag of the project plus that tag;
- `INHERIT_TAGS`: the undated tags of the superseded datasets also get the new datasets, until they become aliases
  (sync lag plan, phase 5b).

The superseded datasets get a DataNotice: scripts/data_notices/2026-12-21_probe_sync_glitches.py
"""

import sys
from pathlib import Path

import pandas as pd
from django.db.models import Q
from data.models import Dataset, Tag
import alyx.base

IBL_ALYX_ROOT = Path(alyx.base.__file__).parents[3].joinpath('iblalyx')
assert IBL_ALYX_ROOT.exists(), 'No IBL_ALYX_ROOT found, it is usually at the same directory level as the alyx repo'
sys.path.append(str(IBL_ALYX_ROOT.parent))

import iblalyx.releases.utils  # noqa: E402

DRY_RUN = True

TAG_NAME = '2027_Q1_IBL_et_al_probe_sync_glitches'
REVISION = '2026-12-21'  # sdsc-slurms 2026-12_probe-sync-glitches/glitches.py
N_PIDS, N_SESSIONS = 11, 8
# (session, collection, name): per probe sync + timestamps, and per collection spikes.times (+ passingSpikes.table)
N_SUPERSEDED_KEYS = 52
INHERIT_TAGS = ['Brainwidemap', 'RepeatedSite']
# spike times of each collection, and the spikes of the good units (loaded by the BWM loader)
SPIKE_NAMES = ['spikes.times.npy', 'passingSpikes.table.pqt']
# New dated tag: current dated tag of the project, whose members (plus itself) become the new tag's members
NEW_TAGS = {
    '2027_Q1_IBL_et_al_BWM': '2026_Q4_IBL_et_al_BWM',  # NR_0031 x2, ZFM-02368 x2, PL017
    '2027_Q1_IBL_et_al_RepeatedSite': '2026_Q4_IBL_et_al_RepeatedSite',  # NR_0031 x1, ZFM-02368 x1, SWC_014
    '2027_Q1_Zang_et_al_Aging': '2026_Q4_Zang_et_al_Aging',  # probe sync of NR_0031 x2, ZFM-02368 x2, PL017
    '2027_Q1_Biderman_Whiteway_et_al': '2026_Q4_Biderman_Whiteway_et_al',  # spike times of ZFM-02368 x2
    '2027_Q1_IBL_et_al_ElectRA': '2026_Q4_IBL_et_al_ElectRA',  # PL015 x2, PL019 x2, ibl_witten_13
}
DESCRIPTION = (f'Corrected probe sync and spike times (revision {REVISION}) of the insertions whose probe sync is '
               'corrupted by a glitch during the recording, shifting spikes after its onset. '
               'https://github.com/int-brain-lab/lfpack/issues/8')

df_pids = pd.read_csv(IBL_ALYX_ROOT.joinpath('releases', f'{TAG_NAME}_pids.csv'))
assert df_pids['pid'].is_unique and df_pids.shape[0] == N_PIDS and df_pids['eid'].nunique() == N_SESSIONS

# Stage 1: spike times of every spike sorting collection of the insertion, and the probe sync, all revisions
q = Q()
for rec in df_pids.itertuples():
    q |= Q(session=rec.eid, collection__regex=rf'^alf/{rec.pname}(/[^/]+)?$', name__in=SPIKE_NAMES)
    q |= Q(session=rec.eid, collection=f'raw_ephys_data/{rec.pname}', name__regex=r'^_spikeglx_.*\.(sync|timestamps)\.npy$')
all_revisions = Dataset.objects.filter(q)
old = all_revisions.exclude(revision__name=REVISION) if REVISION else all_revisions


def dset_keys(qs):
    """(eid, collection, name) of each dataset of a queryset."""
    return {(str(s), c, n) for s, c, n in qs.values_list('session', 'collection', 'name')}


old_keys = dset_keys(old)
df_old = pd.DataFrame(sorted(old_keys), columns=['eid', 'collection', 'name'])
df_old['pname'] = df_old['collection'].str.extract(r'^(?:alf|raw_ephys_data)/(probe\d{2})')[0]
df_old['kind'] = df_old['name'].str.extract(r'\.(sync|timestamps|times|table)\.(?:npy|pqt)$')[0]
counts = df_old.groupby(['eid', 'pname', 'kind']).size().unstack(fill_value=0)
counts = counts.reindex(pd.MultiIndex.from_frame(df_pids[['eid', 'pname']]), fill_value=0)
print(counts.to_string())
assert ((counts['sync'] == 1) & (counts['timestamps'] == 1) & (counts['times'] >= 1)).all(), counts
assert len(old_keys) == N_SUPERSEDED_KEYS, len(old_keys)
old_public = old.filter(tags__id__in=iblalyx.releases.utils.PUBLIC_DS_TAGS).distinct()
pids_public = df_pids.merge(df_old.merge(pd.DataFrame(
    sorted(dset_keys(old_public)), columns=['eid', 'collection', 'name']))[['eid', 'pname']].drop_duplicates())
assert pids_public.shape[0] == N_PIDS, 'every insertion has public datasets to supersede'
df_superseded = iblalyx.releases.utils.dset2df(old, columns={
    'id': 'dataset_id', 'session': 'eid', 'session__subject__nickname': 'subject', 'session__start_time__date': 'data',
    'session__number': 'number', 'collection': 'collection', 'name': 'file', 'dataset_type__name': 'dataset_type',
    'revision__name': 'revision', 'default_dataset': 'default'})
df_superseded['public'] = df_superseded['dataset_id'].isin({str(i) for i in old_public.values_list('id', flat=True)})
df_superseded.to_parquet(IBL_ALYX_ROOT.joinpath('releases', f'{TAG_NAME}_superseded.pqt'))
print(f'{N_PIDS} insertions, {len(old_keys)} (session, collection, name) to supersede: '
      f'{len(df_superseded)} datasets, {df_superseded["public"].sum()} public')

# Current dated tags: the members of the new ones, and the projects of the superseded public datasets
new_members = {}
for name, current in NEW_TAGS.items():
    tag = Tag.objects.get(name=current)
    assert 'latest' not in (tag.json or {}), f'{current} is an alias'
    new_members[name] = [*(tag.json or {}).get('members', []), current]
    assert Tag.objects.filter(name__in=new_members[name]).count() == len(new_members[name]), name
    assert not Tag.objects.filter(name=name).exists(), f'{name} already exists'
    n = old_public.filter(tags__name__in=new_members[name]).count()
    print(f'{name}: {len(new_members[name])} members, {n} superseded public datasets')
dated = set().union(*new_members.values()) | set(INHERIT_TAGS)
public_tags = set(Tag.objects.filter(id__in=iblalyx.releases.utils.PUBLIC_DS_TAGS).values_list('name', flat=True))
others = (set(old_public.values_list('tags__name', flat=True)) & public_tags) - dated
assert not others, f'public tags of superseded datasets without a new dated tag: {others}'


def release():
    """Stage 2: tag the new datasets of revision `REVISION`."""
    dsets = all_revisions.filter(revision__name=REVISION)
    new_keys = dset_keys(dsets)
    assert len(new_keys) == dsets.count(), 'more than one new dataset per session, collection and name'
    assert new_keys == old_keys, f'not superseded: {sorted(old_keys - new_keys)}; unexpected: {sorted(new_keys - old_keys)}'
    assert not dsets.filter(default_dataset=False).exists(), 'new datasets must all be default'
    assert not old.filter(default_dataset=True).exists(), 'superseded datasets must not be default'
    public = dset_keys(old_public)
    dsets_public = dsets.filter(id__in=[d.id for d in dsets if (str(d.session_id), d.collection, d.name) in public])
    df_datasets = iblalyx.releases.utils.dset2df(dsets_public)
    df_datasets.to_parquet(IBL_ALYX_ROOT.joinpath('releases', f'{TAG_NAME}_datasets.pqt'))
    print(f'{len(new_keys)} new datasets, {len(df_datasets)} public')

    def superseding(old_tagged):
        """New public datasets that supersede the datasets of a queryset."""
        keys = dset_keys(old_tagged)
        return dsets_public.filter(id__in=[d.id for d in dsets_public if (str(d.session_id), d.collection, d.name) in keys])

    inherit = {tag: superseding(old.filter(tags=tag)) for tag in Tag.objects.filter(name__in=INHERIT_TAGS)}
    for tag, qs in inherit.items():
        print(f'{tag.name}: {qs.count()} datasets')
    new_tags, covered = {}, set()
    for name, members in new_members.items():
        new_tags[name] = superseding(old.filter(tags__name__in=members))
        df_tag = iblalyx.releases.utils.dset2df(new_tags[name])
        df_tag.to_parquet(IBL_ALYX_ROOT.joinpath('releases', f'{name}_datasets.pqt'))
        covered |= set(df_tag['dataset_id'])
        print(f'{name}: {len(df_tag)} datasets')
    assert covered == set(df_datasets['dataset_id']), 'public datasets in no new dated tag'

    if DRY_RUN is False:
        tag, _ = Tag.objects.get_or_create(name=TAG_NAME, defaults={'protected': True, 'public': True, 'description': DESCRIPTION})
        tag.datasets.set(dsets_public)
        print(f'tag {tag.name}: {tag.id}')
        for name, qs in new_tags.items():
            t = Tag.objects.create(name=name, protected=True, public=True, description=DESCRIPTION,
                                   json={'members': new_members[name]})
            t.datasets.set(qs)
            print(f'tag {t.name}: {t.id}')
        for t, qs in inherit.items():
            t.datasets.add(*qs)
        # Then, as for the sync lag release: parquets and tag ids in releases/utils.py, Brainwidemap.py,
        # 00a_check_existence.py on the new parquets, and `update_aws --session` on SDSC.


if not all_revisions.filter(revision__name=REVISION).exists():
    print(f'no dataset in revision {REVISION}: stage 1 only, the patch is not registered yet')
else:
    release()
