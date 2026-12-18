"""
Dated tag for the Lightning Action paw states of the BWM sessions released for the ACNEI course
(`releases/Brainwidemap.py`, iblalyx #174).

These 656 `alf/lightningaction/_ibl_{left,right}Camera.pawstates.pqt` datasets (366 sessions) were tagged in
2026 Q3 straight into `Brainwidemap`, so no dated BWM tag holds them, and `2026_Q4_IBL_et_al_BWM` (whose `members`
list the dated BWM tags) has 656 datasets fewer than `Brainwidemap`. This script puts them in their own dated tag and
adds it to the members of `2026_Q4_IBL_et_al_BWM`, so that the dated tag covers the whole of `Brainwidemap` before
`Brainwidemap` becomes its alias.

Run it on production first (it writes the datasets parquet), then on openalyx with TAG_ID set to the production tag
id, so that the tag has the same id on both:

    cd ~/PycharmProjects/alyx-mac/alyx/alyx && ../.venv/bin/python manage.py shell < <this script>
    ssh openalyx "docker exec -i alyx_apache python /var/www/alyx/alyx/manage.py shell" < <this script, TAG_ID set>

With DRY_RUN = True (default) it only checks the selection. Then add the tag id to `PUBLIC_DS_TAGS` and the
parquet to `PUBLIC_DS_FILES` in `releases/utils.py`, and regenerate the `2026_Q4_IBL_et_al_BWM` caches.
"""
import sys
from pathlib import Path

from django.db import transaction
from data.models import Dataset, Tag

DRY_RUN = True
TAG_ID = None  # None on production (new id); the production tag id on openalyx

TAG_NAME = '2026_Q3_ACNEI_BWM_pawstates'
DATED_TAG = '2026_Q4_IBL_et_al_BWM'
N_DATASETS, N_SESSIONS = 656, 366
DESCRIPTION = (
    'Lightning Action paw states (alf/lightningaction camera.pawstates) of 366 Brain Wide Map sessions, '
    'released for the ACNEI course in 2026 Q3 (Miles Wells, iblalyx #174). They were tagged only in Brainwidemap; '
    'this dated tag holds them so that the dated BWM tags (members of 2026_Q4_IBL_et_al_BWM) cover all of '
    'Brainwidemap. Created 2026-12-18 by Olivier Winter.'
)

dated = Tag.objects.get(name=DATED_TAG)
members = [m for m in dated.json['members'] if m != TAG_NAME]
covered = Dataset.objects.filter(tags__name__in=members + [DATED_TAG]).values('id')
dsets = Dataset.objects.filter(tags__name='Brainwidemap').exclude(id__in=covered).distinct()

# The datasets left out are exactly the ACNEI paw states, all of them default
n, n_sessions = dsets.count(), dsets.values('session').distinct().count()
types = set(dsets.values_list('dataset_type__name', 'collection').distinct())
print(f'{n} datasets, {n_sessions} sessions, {types}, members of {DATED_TAG}: {dated.json["members"]}')
assert (n, n_sessions) == (N_DATASETS, N_SESSIONS)
assert types == {('camera.pawstates', 'alf/lightningaction')}
assert dsets.filter(default_dataset=True).count() == n

if TAG_ID is None:  # production: write the datasets list with the other release parquets
    import alyx.base
    IBL_ALYX_ROOT = Path(alyx.base.__file__).parents[3].joinpath('iblalyx')
    sys.path.append(str(IBL_ALYX_ROOT.parent))
    import iblalyx.releases.utils
    file_datasets = IBL_ALYX_ROOT.joinpath('releases', f'{TAG_NAME}_datasets.pqt')
    iblalyx.releases.utils.dset2df(dsets).to_parquet(file_datasets)
    print(f'wrote {file_datasets}')

if DRY_RUN:
    print(f'DRY RUN: would create {TAG_NAME} with {n} datasets and add it to the members of {DATED_TAG}')
else:
    with transaction.atomic():
        kwargs = dict(id=TAG_ID) if TAG_ID else {}
        tag = Tag.objects.create(name=TAG_NAME, protected=True, public=True, description=DESCRIPTION, **kwargs)
        tag.datasets.set(dsets)
        dated.json['members'] = members + [TAG_NAME]
        dated.save()
    assert Dataset.objects.filter(tags__name__in=Tag.objects.resolve(DATED_TAG)).distinct().count() == \
        Dataset.objects.filter(tags__name='Brainwidemap').count()
    print(f'tag {tag.name}: {tag.id}, {tag.datasets.count()} datasets; {DATED_TAG} members: {dated.json["members"]}')
