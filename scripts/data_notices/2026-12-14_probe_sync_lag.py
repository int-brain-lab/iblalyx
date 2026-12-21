"""Import Django then create a DataNotice for the spike times shifted by missing probe sync edges.

In 69 Neuropixels recordings made with SpikeGLX < 20221012, the probe sync file misses its first edges, and the spike
times are shifted against behaviour by k × 0.5 s. The 67 insertions with an Alyx record have corrected probe sync and
spike times in revision `REVISION` (releases/2026_Q4_IBL_et_al_probe_sync_lag.py), and corrected spikes of the good
units (releases/2026_Q4_IBL_et_al_probe_sync_lag_passing_spikes.py). This notice is linked to the datasets that the
revision supersedes: every earlier revision of the probe sync, of the spike times and of the good units table.

The notice is matched by name so this script may be re-run.
"""
import django
from django.db import transaction
from django.db.models import Q
from pathlib import Path
from textwrap import dedent

import pandas as pd

django.setup()

from data.models import DataNotice, Dataset  # noqa: E402
import alyx.base  # noqa: E402

COMMIT = False  # Set to True to create the notice; otherwise only print what would be done
REVISION = '2026-12-14'
# iblalyx sits next to the alyx repository (__file__ is not this script in the Django shell)
FILE_PIDS = Path(alyx.base.__file__).parents[3].joinpath(
    'iblalyx', 'releases', '2026_Q4_IBL_et_al_probe_sync_lag_pids.csv')

DESCRIPTION = f"""\
    ### The issue
    SpikeGLX records a 1 Hz square wave on both the nidq (behaviour) and the probe streams. The spike times are
    synchronised to behaviour by pairing the sync edges of the two streams, starting from the first one. In these
    recordings the probe file misses its first sync edges, so every pair is off by *k* edges and **every spike time
    is shifted against behaviour by a whole multiple of 0.5 s** (from -3 s to +0.5 s in the Brain Wide Map, up to
    -105 s elsewhere). Behaviour and video data are correct. The sync QC passes because the edges still pair
    regularly. The shift was confirmed against the wheel on every recording where it could be tested.

    This affects any analysis that aligns spikes to task events: PSTHs, and decoding or encoding of stimulus, choice,
    movement and feedback. It affected 17 of the 590 Neuropixels 3B insertions of the Brain Wide Map: 13 from one
    UCLA rig recorded between 15 August and 20 October 2023 (SpikeGLX 20201103 on base station firmware 2.0.169 and
    connect-card firmware 3.2.186), and 4 sporadic cases.

    ### The fix
    The probe sync (`*.sync.npy`, `*.timestamps.npy`), the spike times (`spikes.times`) and the spikes of the good
    units (`passingSpikes.table.pqt`) were re-extracted by pairing the edges from the last one, and registered as the
    new default revision `{REVISION}`. Load the default revision, or `revision='{REVISION}'`, to get the corrected
    spike times. No re-sorting is needed: the other spike sorting datasets are unchanged.

    The corrected datasets are in the 2026 Q4 dated tag of each affected project: `2026_Q4_IBL_et_al_BWM`,
    `2026_Q4_IBL_et_al_RepeatedSite`, `2026_Q4_Zang_et_al_Aging`, `2026_Q4_Pan_Vazquez_et_al` and
    `2026_Q4_Biderman_Whiteway_et_al`. Each holds the project's full release as of this update, earlier releases
    included. The `Brainwidemap` and `RepeatedSite` tags include them too. Earlier dated tags are unchanged and keep
    the shifted spike times, so that they reproduce their paper.

    **The Brain Wide Map loader (`brainwidemap.bwm_loading.load_good_units`) loads `revision='2024-05-06'` by default
    to reproduce the paper, and so returns the shifted spike times for these insertions: pass `revision=None` to load
    the corrected ones.**
"""


def find_datasets(df_pids):
    """Return (dataset pk, session pk) of the probe sync and spike times of the insertions in revisions before
    `REVISION` that a dataset of revision `REVISION` supersedes (same session, collection and name).

    Datasets without a `REVISION` counterpart are left out: the spike times corrected in place (same dataset id),
    later re-sortings, and the insertions that were not patched.
    """
    q = Q()
    for rec in df_pids.itertuples():
        q |= Q(session=rec.eid, collection__regex=rf'^alf/{rec.pname}(/[^/]+)?$',
               name__in=['spikes.times.npy', 'passingSpikes.table.pqt'])
        q |= Q(session=rec.eid, collection=f'raw_ephys_data/{rec.pname}', name__regex=r'^_spikeglx_.*\.(sync|timestamps)\.npy$')
    qs = Dataset._base_manager.filter(q)
    new_keys = set(qs.filter(revision__name=REVISION).values_list('session', 'collection', 'name'))
    old = qs.exclude(revision__name__gte=REVISION).values_list('pk', 'session', 'collection', 'name')
    return [(pk, session) for pk, session, collection, name in old if (session, collection, name) in new_keys]


def create_notice(df_pids, **kwargs):
    """Create or update a notice by name and link the superseded datasets of the insertions.

    Existing links are ignored so the script may simply be re-run.
    """
    rows = find_datasets(df_pids)
    linked = {str(session) for _, session in rows}
    for eid in set(df_pids['eid']) - linked:
        print(f'session {eid} has no datasets to link')
    dates = pd.to_datetime(df_pids.loc[df_pids['eid'].isin(linked), 'date']).dt.date.sort_values()
    kwargs.setdefault('affected_date_start', dates.iloc[0] if len(dates) else None)
    kwargs.setdefault('affected_date_end', dates.iloc[-1] if len(dates) else None)
    print(f'{kwargs["name"]!r}: {len(linked)} sessions, {len(rows)} datasets, '
          f'{kwargs["affected_date_start"]} - {kwargs["affected_date_end"]}')
    if not COMMIT:
        return
    with transaction.atomic():
        notice, _ = DataNotice.objects.update_or_create(name=kwargs['name'], defaults=kwargs)
        Link = DataNotice.datasets.through
        links = [Link(datanotice_id=notice.pk, dataset_id=pk) for pk, _ in rows]
        Link.objects.bulk_create(links, ignore_conflicts=True)
    return notice


create_notice(
    pd.read_csv(FILE_PIDS),
    name='Spike times shifted by missing probe sync edges',
    importance=DataNotice.IMPORTANCE.CRITICAL,
    description=dedent(DESCRIPTION),
    version_affected='SpikeGLX < 20221012',
)
