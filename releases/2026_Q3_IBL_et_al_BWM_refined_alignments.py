"""
Data Release request link:
https://docs.google.com/document/d/1T18OoEl_06OZwOpDrWS4q8WhRs8gHCyAsShxYT3YKJM/edit?tab=t.0

Tags the channel and electrode-site brain-region datasets of BWM insertions whose alignment was
refined after the 2024 release, so that openalyx serves the same regions as the internal database.

The first run (2026-08-18) covered 2 insertions with a single revision (2026-08-07). It is
extended with:
- 17 insertions realigned between 2026-06 and 2026-08: their new revision is the default on the
  internal database but was untagged, so openalyx kept serving the 2024 regions;
- 6 insertions realigned in 2025-11 whose revision was never tagged (labels unchanged).

Each insertion has its own revision (named after the date its regions were regenerated), so
datasets are selected as the default revision from 2025-11 onwards rather than by revision name.

Not included: 8185f1e9-cfe0-4fd6-8d7e-446a8051c588 (RepeatedSite, not BWM). Its current region files
(alf/probe00/iblsorter, 2025-12-26) match channel for channel the pykilosort ones already public, and
tagging the iblsorter collection would make it the loader's default on openalyx, where it has no spikes.
"""

import sys
from pathlib import Path

import pandas as pd
from data.models import Dataset, Tag
import alyx.base

IBL_ALYX_ROOT = Path(alyx.base.__file__).parents[3].joinpath('iblalyx')
assert IBL_ALYX_ROOT.exists(), 'No IBL_ALYX_ROOT found, it is usually at the same directory level as the alyx repo'
sys.path.append(str(IBL_ALYX_ROOT.parent))

import iblalyx.releases.utils

DRY_RUN = True

TAG_NAME = '2026_Q3_IBL_et_al_BWM_refined_alignments'

pids = [
    # first run, revision 2026-08-07
    '81ef1ec7-dbcc-410f-9bff-b21a62a909fd',
    'b543e81e-4c8f-415e-82ec-631b177d19d2',
    # realigned 2026-06 to 2026-08, regions differ from the 2024 release
    '05ccc92c-fcb0-4e92-84d3-de033890c7a8',
    '07abb39b-063b-4ef8-b3ab-963c6a1b5cc5',
    '07c79864-6fff-4e72-9fce-1c982e3457f9',
    '091392a5-73f6-40f3-8552-fa917cf96deb',
    '3220377b-f53e-412d-a859-ef8ccb8f0a40',
    '4f922a5b-5014-455d-8cd5-7caed78af615',
    '59b7a543-8827-4157-a4f6-d5d0e50fdf39',
    '810416d1-ce3c-4b2e-a827-6cdc65c8cd5c',
    '8ab470cc-de5a-4d65-92bd-9a25fbe6d07d',
    'a464fc97-1391-4bbe-9aef-73a79975d27f',
    'a91e4882-d3aa-4339-8b14-e94fa419f328',
    'b3065f45-7227-4099-9f8c-7e81e677d8cf',
    'b976e816-bc24-42e3-adf4-2801f1a52657',
    'd3507787-60c8-4cea-a61e-0c708b4361d8',
    'e033ef96-3590-4e52-bb01-6c6d75bab083',
    'fdeff6df-7216-4b83-ab64-241e9fd173da',
    'fe6507ed-7725-467a-9d46-1101c32df1ca',
    # realigned 2025-11, regions unchanged but the revision was never tagged
    '06b677d6-b074-4444-bd4a-3235a310e6e0',
    '1f555fc6-5067-428b-a284-da6fb0b6b3a0',
    '511afaa5-fdc4-4166-b4c0-4629ec5e652e',
    'c64201ea-262e-45fe-8f41-5a074780cd59',
    'f0c390da-d8e3-4b5f-8df7-bd2f153ed01b',
    'fe2d6fc9-b0c4-4256-b427-9c06950da925',
]

# Each insertion has several revisions of its region files: the 2024 release (still public, no
# longer default) and one per later realignment. Only the default one is the current alignment, and
# its revision date differs per insertion, so we keep default datasets from this date onwards. Revision
# names are dates (YYYY-MM-DD), so they compare in chronological order.
MIN_REVISION = '2025-11-01'

dtypes = [
    'electrodeSites.mlapdv.npy',
    'electrodeSites.brainLocationIds_ccf_2017.npy',
    'channels.mlapdv.npy',
    'channels.brainLocationIds_ccf_2017.npy',
]

dsets = Dataset.objects.filter(
    name__in=dtypes, probe_insertion__in=pids, revision__name__gte=MIN_REVISION, default_dataset=True)

# each insertion must contribute exactly one default dataset per dataset type
counts = pd.DataFrame(dsets.values_list('probe_insertion', 'name'), columns=['pid', 'name'])
counts['pid'] = counts['pid'].astype(str)
counts = counts.groupby(['pid', 'name']).size().unstack(fill_value=0).reindex(index=pids, columns=dtypes, fill_value=0)
bad = counts[(counts != 1).any(axis=1)]
assert bad.empty, f'Insertions without exactly one default dataset per type:\n{bad}'

df_datasets = iblalyx.releases.utils.dset2df(dsets)
assert df_datasets.shape[0] == len(pids) * len(dtypes)
df_datasets.to_parquet(IBL_ALYX_ROOT.joinpath('releases', f'{TAG_NAME}_datasets.pqt'))

if DRY_RUN is False:
    dsets2tag = Dataset.objects.filter(id__in=df_datasets['dataset_id'])
    tag, _ = Tag.objects.get_or_create(name=TAG_NAME, protected=True, public=True)
    tag.datasets.set(dsets2tag)

    # Also add them to the main BWM tag
    tag_bwm = Tag.objects.get(name='Brainwidemap')
    tag_bwm.datasets.add(*dsets2tag)
