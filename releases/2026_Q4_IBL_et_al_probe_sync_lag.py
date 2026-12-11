"""
Corrected spike times of the probe insertions whose imec sync edges are missing at the start of the probe file.

In 69 recordings with SpikeGLX < 20221012, the probe sync file misses its first edges. ibllib `version3B` pairs the
probe and nidq edges from the first one, so every spike is shifted against behaviour by k × 0.5 s. 13 BWM insertions
come from one UCLA rig (Aug-Oct 2023) and 4 are sporadic. The correction pairs the edges from the last one.
Report: oliche-quarto/analyses/2026-11-probe-sync-lag; re-extraction and registration:
sdsc-slurms/2026-11_probe-sync-lag (`sync_lag.py --step extract`, `register.py`).

The 67 insertions with an Alyx record (`2026_Q4_IBL_et_al_probe_sync_lag_pids.csv`) have a new default revision
`REVISION` of:
- `raw_ephys_data/probeXX/*.sync.npy`, `*.timestamps.npy`: the probe sync;
- `alf/probeXX[/<sorter>]/spikes.times.npy`: the spike times, for every spike sorting collection.

This release tags the new datasets of the insertions that are already public: 17 BWM insertions, 8 Witten dopamine
insertions (2025_Q4_Pan_Vazquez_et_al) and MFD_06 2023-08-29 probe00 (RepeatedSite). The new datasets also inherit
the undated tags of the datasets they supersede (`INHERIT_TAGS`: Brainwidemap, RepeatedSite), which collect
corrections over time. The dated tags (2022_Q4_IBL_et_al_BWM, 2024_Q2_IBL_et_al_RepeatedSite,
2025_Q4_Pan_Vazquez_et_al, ...) are left frozen so that they reproduce their paper: ONE loads one tag's cache at a
time, and adding the new revision to a dated tag would change the default spike times served from that tag.

The superseded datasets get a DataNotice: scripts/data_notices/2026-12-14_probe_sync_lag.py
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

TAG_NAME = '2026_Q4_IBL_et_al_probe_sync_lag'
REVISION = '2026-12-14'
N_PUBLIC = 26  # 17 BWM, 8 Witten dopamine, MFD_06 2023-08-29 probe00
# Tags still growing with corrections, inherited from the superseded datasets
INHERIT_TAGS = ['Brainwidemap', 'RepeatedSite']

df_pids = pd.read_csv(IBL_ALYX_ROOT.joinpath('releases', f'{TAG_NAME}_pids.csv'))
assert df_pids['pid'].is_unique and df_pids.shape[0] == 67

# Spike times of every spike sorting collection of the insertion, and the probe sync
q = Q()
for rec in df_pids.itertuples():
    q |= Q(session=rec.eid, collection__regex=rf'^alf/{rec.pname}(/[^/]+)?$', name='spikes.times.npy')
    q |= Q(session=rec.eid, collection=f'raw_ephys_data/{rec.pname}', name__regex=r'\.(sync|timestamps)\.npy$')
all_revisions = Dataset.objects.filter(q)
dsets = all_revisions.filter(revision__name=REVISION)
old = all_revisions.exclude(revision__name=REVISION)
assert dsets.filter(default_dataset=False).count() == 0, 'new datasets must all be default'


def dset_keys(qs):
    """(eid, collection, name) of each dataset of a queryset."""
    return set((str(s), c, n) for s, c, n in qs.values_list('session', 'collection', 'name'))


# Every superseded dataset has a new one, and each insertion has its probe sync and at least one spikes.times
new_keys = dset_keys(dsets)
assert len(new_keys) == dsets.count(), 'more than one new dataset per session, collection and name'
missing = dset_keys(old) - new_keys
assert not missing, f'datasets not superseded:\n{sorted(missing)}'
df_new = pd.DataFrame(sorted(new_keys), columns=['eid', 'collection', 'name'])
df_new['pname'] = df_new['collection'].str.extract(r'^(?:alf|raw_ephys_data)/(probe\d{2})')[0]
df_new['kind'] = df_new['name'].str.extract(r'\.(sync|timestamps|times)\.npy$')[0]
counts = df_new.groupby(['eid', 'pname', 'kind']).size().unstack(fill_value=0)
counts = counts.reindex(pd.MultiIndex.from_frame(df_pids[['eid', 'pname']]), fill_value=0)
bad = counts[(counts['sync'] != 1) | (counts['timestamps'] != 1) | (counts['times'] < 1)]
assert bad.empty, f'insertions without a new probe sync or spikes.times:\n{bad}'

# Public insertions: one of their superseded datasets carries a public tag
public_tags = Tag.objects.filter(id__in=iblalyx.releases.utils.PUBLIC_DS_TAGS)
old_public = old.filter(tags__in=public_tags)
public = set(old_public.values_list('session', 'collection'))
q_public = Q()
for eid, collection in public:
    q_public |= Q(session=eid, collection=collection)
dsets_public = dsets.filter(q_public)
df_public = df_new.merge(pd.DataFrame([(str(e), c) for e, c in public], columns=['eid', 'collection']))
pids_public = df_pids.merge(df_public[['eid', 'pname']].drop_duplicates())
print(f'{len(df_pids)} insertions, {len(new_keys)} new datasets; public: {len(pids_public)} insertions '
      f'({pids_public["bwm"].sum()} BWM), {dsets_public.count()} datasets')
assert pids_public.shape[0] == N_PUBLIC, pids_public

df_datasets = iblalyx.releases.utils.dset2df(dsets_public)
df_datasets.to_parquet(IBL_ALYX_ROOT.joinpath('releases', f'{TAG_NAME}_datasets.pqt'))

# Living tags of the superseded datasets, to add to the new ones
inherit = {}
for tag in Tag.objects.filter(name__in=INHERIT_TAGS):
    keys = dset_keys(old.filter(tags=tag))
    inherit[tag] = dsets_public.filter(id__in=[d.id for d in dsets_public if (str(d.session_id), d.collection, d.name) in keys])
    print(f'{tag.name}: {inherit[tag].count()} datasets')

if DRY_RUN is False:
    dsets2tag = Dataset.objects.filter(id__in=df_datasets['dataset_id'])
    tag, _ = Tag.objects.get_or_create(name=TAG_NAME, protected=True, public=True)
    tag.datasets.set(dsets2tag)
    for t, qs in inherit.items():
        t.datasets.add(*qs)
    print(f'tag {tag.name}: {tag.id}')
    # Then:
    # - add f'{TAG_NAME}_datasets.pqt' and the tag id to PUBLIC_DS_FILES / PUBLIC_DS_TAGS in releases/utils.py;
    # - rerun Brainwidemap.py to regenerate Brainwidemap_datasets.pqt, otherwise `manage.py update_tags` reports a
    #   mismatch, and with --update removes the new datasets from the Brainwidemap tag. NB: Brainwidemap.py adds
    #   every dataset of a tag whose name contains 'BWM', hence a tag name without 'BWM' (it holds non-BWM pids);
    # - 00a_check_existence.py on this parquet: the new datasets only have Flatiron file records, the AWS ones are
    #   created there and synced with `manage.py update_aws` on SDSC.
