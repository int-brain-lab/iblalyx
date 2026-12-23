"""
Corrected `passingSpikes.table.pqt` of the probe sync lag insertions, added to the 2026 Q4 tags of that release.

The probe sync lag release (2026_Q4_IBL_et_al_probe_sync_lag.py) corrected `spikes.times` but not
`passingSpikes.table.pqt`, the spikes of the good units loaded by `SpikeSortingLoader.load_spike_sorting(good_units=True)`
and so by the BWM loader: its `times` column stayed shifted by k x 0.5 s. The corrected tables are registered in the
same revision `REVISION` by sdsc-slurms `2026-11_probe-sync-lag/passing_spikes.py`.

This script adds the new public tables to the tags created by the sync lag release, with the same assignment rule:
- the umbrella `TAG_NAME`: every new public table;
- each 2026 Q4 dated tag: the new tables whose superseded table is in one of its members;
- `INHERIT_TAGS`: the new tables whose superseded table carries the tag.
and rewrites the parquet of each changed dated tag (`<tag>_datasets.pqt`, its direct links). The DataNotice script
scripts/data_notices/2026-12-14_probe_sync_lag.py links the superseded tables.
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
NAME = 'passingSpikes.table.pqt'
N_TABLES, N_PUBLIC = 58, 25  # production 2026-12-21: 17 BWM + 8 Witten dopamine public
INHERIT_TAGS = ['Brainwidemap', 'RepeatedSite']
DATED_TAGS = ['2026_Q4_IBL_et_al_BWM', '2026_Q4_IBL_et_al_RepeatedSite', '2026_Q4_Zang_et_al_Aging',
              '2026_Q4_Pan_Vazquez_et_al', '2026_Q4_Biderman_Whiteway_et_al']
EXCLUDED_PIDS = ['7b00f29f-f67f-4fa9-b4c9-e844c44b7b6b']  # SH011 2020-02-06 probe01, not patched
# MM012 2023-09-01 (3 iblsorter tables): placeholder re-sort of 2026-12-14, not public, waits for its own patch round
EXCLUDED_EIDS = ['cd12492b-4d28-437e-93ed-485665483cc8']

df_pids = pd.read_csv(IBL_ALYX_ROOT.joinpath('releases', f'{TAG_NAME}_pids.csv'))
df_pids = df_pids[~df_pids['pid'].isin(EXCLUDED_PIDS) & ~df_pids['eid'].isin(EXCLUDED_EIDS)]
q = Q()
for rec in df_pids.itertuples():
    q |= Q(session=rec.eid, collection__regex=rf'^alf/{rec.pname}(/[^/]+)?$', name=NAME)
all_revisions = Dataset.objects.filter(q)
dsets, old = all_revisions.filter(revision__name=REVISION), all_revisions.exclude(revision__name=REVISION)


def dset_keys(qs):
    """(eid, collection, name) of each dataset of a queryset."""
    return {(str(s), c, n) for s, c, n in qs.values_list('session', 'collection', 'name')}


new_keys, old_keys = dset_keys(dsets), dset_keys(old)
print(f'{len(old_keys)} tables to supersede, {len(new_keys)} registered in {REVISION}')
assert len(old_keys) == N_TABLES, len(old_keys)
assert new_keys == old_keys, f'not superseded: {sorted(old_keys - new_keys)}; unexpected: {sorted(new_keys - old_keys)}'
assert len(new_keys) == dsets.count(), 'more than one new table per session and collection'
assert not dsets.filter(default_dataset=False).exists(), 'new tables must all be default'
assert not old.filter(default_dataset=True).exists(), 'superseded tables must not be default'

old_public = old.filter(tags__id__in=iblalyx.releases.utils.PUBLIC_DS_TAGS).distinct()


def superseding(old_tagged):
    """New tables that supersede the tables of a queryset."""
    keys = dset_keys(old_tagged)
    return dsets.filter(id__in=[d.id for d in dsets if (str(d.session_id), d.collection, d.name) in keys])


dsets_public = superseding(old_public)
print(f'public: {dsets_public.count()} tables')
assert dsets_public.count() == N_PUBLIC

additions = {Tag.objects.get(name=TAG_NAME): dsets_public}
for tag in Tag.objects.filter(name__in=INHERIT_TAGS):
    additions[tag] = superseding(old.filter(tags=tag))
for tag in Tag.objects.filter(name__in=DATED_TAGS):
    additions[tag] = superseding(old.filter(tags__name__in=tag.json['members']))
covered = set().union(*(set(qs.values_list('id', flat=True)) for t, qs in additions.items() if t.name in DATED_TAGS))
assert covered == set(dsets_public.values_list('id', flat=True)), 'public tables in no dated tag'
for tag, qs in additions.items():
    print(f'{tag.name}: +{qs.count()} tables ({tag.datasets.count()} datasets)')

for tag, qs in additions.items():
    if not qs.exists():
        continue
    if DRY_RUN is False:
        tag.datasets.add(*qs)
    if tag.name in INHERIT_TAGS:  # living tags: Brainwidemap_datasets.pqt is rebuilt by Brainwidemap.py
        continue
    tag_dsets = Dataset.objects.filter(Q(tags=tag) | Q(id__in=qs.values_list('id', flat=True))).distinct()
    file = IBL_ALYX_ROOT.joinpath('releases', f'{tag.name}_datasets.pqt')
    assert file.exists(), f'{file} not found'
    df = iblalyx.releases.utils.dset2df(tag_dsets)
    df.to_parquet(file)
    print(f'{file.name}: {len(df)} datasets')
# Then: rerun Brainwidemap.py (Brainwidemap_datasets.pqt), 00a_check_existence.py on the changed parquets, and
# `update_aws --session` on SDSC for the new tables
