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
insertions (2025_Q4_Pan_Vazquez_et_al) and MFD_06 2023-08-29 probe00 (RepeatedSite). Tag model:
https://github.com/int-brain-lab/iblalyx/issues/186
- `TAG_NAME`: the release as a whole, the 26 public insertions;
- `NEW_TAGS`: one new dated tag per affected project. It holds the new datasets whose superseded dataset is in one of
  its members, and lists all the project's earlier dated tags in its json `members`. With Alyx tag resolution
  (cortex-lab/alyx#1103), it stands for the project data as of this release. The earlier dated tags are left frozen
  so that they reproduce their paper;
- `INHERIT_TAGS`: the undated tags of the superseded datasets (Brainwidemap, RepeatedSite) also get the new datasets,
  until they become aliases of the new dated tags.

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
# New dated tag per project: its members are all the earlier dated tags of the project
NEW_TAGS = {
    '2026_Q4_IBL_et_al_BWM': [
        '2022_Q4_IBL_et_al_BWM', '2023_Q4_IBL_et_al_BWM_2', '2023_Q4_IBL_et_al_BWM_passive',
        '2024_Q2_IBL_et_al_BWM_iblsort', '2025_Q1_IBL_et_al_BWM_wheel_patch', '2025_Q3_IBL_et_al_BWM',
        '2026_Q3_IBL_et_al_BWM_refined_alignments'],
    '2026_Q4_IBL_et_al_RepeatedSite': ['2022_Q2_IBL_et_al_RepeatedSite', '2024_Q2_IBL_et_al_RepeatedSite'],
    '2026_Q4_Zang_et_al_Aging': ['2025_Q3_Zang_et_al_Aging'],
    '2026_Q4_Pan_Vazquez_et_al': ['2024_Q3_Pan_Vazquez_et_al', '2025_Q4_Pan_Vazquez_et_al'],
    '2026_Q4_Biderman_Whiteway_et_al': ['2023_Q1_Biderman_Whiteway_et_al'],
}
DESCRIPTION = (f'Corrected probe sync and spike times (revision {REVISION}) of the insertions whose probe sync file '
               'misses its first edges, shifting spikes by k x 0.5 s. '
               'https://github.com/int-brain-lab/iblalyx/issues/186')

df_pids = pd.read_csv(IBL_ALYX_ROOT.joinpath('releases', f'{TAG_NAME}_pids.csv'))
assert df_pids['pid'].is_unique and df_pids.shape[0] == 67
# SH011 2020-02-06 probe01: the corrected fit fails the QC while the released one passes, not patched
EXCLUDED_PIDS = ['7b00f29f-f67f-4fa9-b4c9-e844c44b7b6b']
df_pids = df_pids[~df_pids['pid'].isin(EXCLUDED_PIDS)]

# Spike times of every spike sorting collection of the insertion, and the probe sync
q = Q()
for rec in df_pids.itertuples():
    q |= Q(session=rec.eid, collection__regex=rf'^alf/{rec.pname}(/[^/]+)?$', name='spikes.times.npy')
    q |= Q(session=rec.eid, collection=f'raw_ephys_data/{rec.pname}', name__regex=r'^_spikeglx_.*\.(sync|timestamps)\.npy$')
all_revisions = Dataset.objects.filter(q)
dsets = all_revisions.filter(revision__name=REVISION)
old = all_revisions.exclude(revision__name=REVISION)
# The release covers public data only: checks on non-public datasets are warnings, their patching is handled apart
# (e.g. MM012 2023-09-01, re-sorted on 2026-12-14/15 with a placeholder sync, not public)
not_default = dsets.filter(default_dataset=False)
if not_default.exists():
    print(f'WARNING: {not_default.count()} new datasets not default (checked public below):')
    print(pd.DataFrame(not_default.values_list('session', 'collection', 'name'), columns=['eid', 'collection', 'name']).to_string())


def dset_keys(qs):
    """(eid, collection, name) of each dataset of a queryset."""
    return set((str(s), c, n) for s, c, n in qs.values_list('session', 'collection', 'name'))


# Every superseded dataset has a new one, and each insertion has its probe sync. Insertions without spike sorting
# (NYU-08 probe01, MFD_08, MFD_09, CSH_ZAD_021) only have the probe sync
new_keys = dset_keys(dsets)
assert len(new_keys) == dsets.count(), 'more than one new dataset per session, collection and name'
# Non-public datasets modified since the patch, without the new revision: the 30 MM012 iblsorter spike times corrected
# in place (same dataset ids) by sdsc-slurms/2026-11_probe-sync-lag/overwrite.py, and later re-sortings
in_place = old.filter(default_dataset=True, auto_datetime__date__gte=REVISION)
assert not in_place.filter(tags__id__in=iblalyx.releases.utils.PUBLIC_DS_TAGS).exists(), 'public datasets modified'
print(f'{in_place.count()} non-public datasets modified since the patch, without the new revision')
missing = dset_keys(old) - new_keys - dset_keys(in_place)
missing_public = missing & dset_keys(old.filter(tags__id__in=iblalyx.releases.utils.PUBLIC_DS_TAGS))
assert not missing_public, f'public datasets not superseded:\n{sorted(missing_public)}'
if missing:  # e.g. spike sortings registered after the patch, outside of the release
    print(f'WARNING: {len(missing)} non-public datasets not superseded:')
    print(pd.DataFrame(sorted(missing), columns=['eid', 'collection', 'name']).to_string())
df_new = pd.DataFrame(sorted(new_keys), columns=['eid', 'collection', 'name'])
df_new['pname'] = df_new['collection'].str.extract(r'^(?:alf|raw_ephys_data)/(probe\d{2})')[0]
df_new['kind'] = df_new['name'].str.extract(r'\.(sync|timestamps|times)\.npy$')[0]
counts = df_new.groupby(['eid', 'pname', 'kind']).size().unstack(fill_value=0)
counts = counts.reindex(pd.MultiIndex.from_frame(df_pids[['eid', 'pname']]), fill_value=0)
bad = counts[(counts['sync'] != 1) | (counts['timestamps'] != 1)]
assert bad.empty, f'insertions without a new probe sync:\n{bad}'
print(f'{(counts["times"] == 0).sum()} insertions without spike sorting')

# Public insertions: one of their superseded datasets carries a public tag
public_tags = Tag.objects.filter(id__in=iblalyx.releases.utils.PUBLIC_DS_TAGS)
old_public = old.filter(tags__in=public_tags)
public = set(old_public.values_list('session', 'collection'))
q_public = Q()
for eid, collection in public:
    q_public |= Q(session=eid, collection=collection)
dsets_public = dsets.filter(q_public)
assert not dsets_public.filter(default_dataset=False).exists(), 'new public datasets must all be default'
df_public = df_new.merge(pd.DataFrame([(str(e), c) for e, c in public], columns=['eid', 'collection']))
pids_public = df_pids.merge(df_public[['eid', 'pname']].drop_duplicates())
print(f'{len(df_pids)} insertions, {len(new_keys)} new datasets; public: {len(pids_public)} insertions '
      f'({pids_public["bwm"].sum()} BWM), {dsets_public.count()} datasets')
assert pids_public.shape[0] == N_PUBLIC, pids_public

df_datasets = iblalyx.releases.utils.dset2df(dsets_public)
df_datasets.to_parquet(IBL_ALYX_ROOT.joinpath('releases', f'{TAG_NAME}_datasets.pqt'))



def superseding(old_tagged):
    """New public datasets that supersede the datasets of a queryset."""
    keys = dset_keys(old_tagged)
    return dsets_public.filter(id__in=[d.id for d in dsets_public if (str(d.session_id), d.collection, d.name) in keys])


# Living tags of the superseded datasets, to add to the new ones
inherit = {}
for tag in Tag.objects.filter(name__in=INHERIT_TAGS):
    inherit[tag] = superseding(old.filter(tags=tag))
    print(f'{tag.name}: {inherit[tag].count()} datasets')

# New dated tags: the new datasets superseding a dataset of one of their members
new_tags, covered = {}, set()
for name, members in NEW_TAGS.items():
    found = set(Tag.objects.filter(name__in=members).values_list('name', flat=True))
    assert found == set(members), f'{name}: members not found {set(members) - found}'
    assert not Tag.objects.filter(name=name).exists(), f'{name} already exists'
    new_tags[name] = superseding(old.filter(tags__name__in=members))
    df_tag = iblalyx.releases.utils.dset2df(new_tags[name])
    df_tag.to_parquet(IBL_ALYX_ROOT.joinpath('releases', f'{name}_datasets.pqt'))
    covered |= set(df_tag['dataset_id'])
    n_ins = df_new.merge(df_tag[['eid', 'collection']])[['eid', 'pname']].drop_duplicates().shape[0]
    print(f'{name}: {len(df_tag)} datasets, {n_ins} insertions')
print(f'public datasets in no new dated tag: {len(set(df_datasets["dataset_id"]) - covered)}')

if DRY_RUN is False:
    dsets2tag = Dataset.objects.filter(id__in=df_datasets['dataset_id'])
    tag, _ = Tag.objects.get_or_create(name=TAG_NAME, defaults=dict(protected=True, public=True, description=DESCRIPTION))
    tag.datasets.set(dsets2tag)
    print(f'tag {tag.name}: {tag.id}')
    for name, qs in new_tags.items():
        t = Tag.objects.create(name=name, protected=True, public=True, description=DESCRIPTION,
                               json={'members': NEW_TAGS[name]})
        t.datasets.set(qs)
        print(f'tag {t.name}: {t.id}')
    for t, qs in inherit.items():
        t.datasets.add(*qs)
    # Then:
    # - add the 6 parquet files and tag ids to PUBLIC_DS_FILES / PUBLIC_DS_TAGS in releases/utils.py;
    # - rerun Brainwidemap.py to regenerate Brainwidemap_datasets.pqt, otherwise `manage.py update_tags` reports a
    #   mismatch, and with --update removes the new datasets from the Brainwidemap tag. NB: Brainwidemap.py adds
    #   every dataset of a tag whose name contains 'BWM': TAG_NAME has none (it holds non-BWM pids), while
    #   2026_Q4_IBL_et_al_BWM is meant to be picked up;
    # - 00a_check_existence.py on these parquets: the new datasets only have Flatiron file records, the AWS ones are
    #   created there and synced with `manage.py update_aws` on SDSC.
