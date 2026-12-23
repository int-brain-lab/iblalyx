"""Import Django then create a DataNotice for the spike times corrupted by a probe sync glitch during the recording.

In 11 Neuropixels insertions (8 sessions), a glitch in the probe or nidq sync after the start of the recording breaks
the pairing of the sync edges from its onset on (https://github.com/int-brain-lab/lfpack/issues/8). The insertions
have corrected probe sync and spike times in revision `REVISION` (releases/2027_Q1_IBL_et_al_probe_sync_glitches.py).
This notice is linked to the datasets that the revision supersedes: every earlier revision of the probe sync and of
the spike times.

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
REVISION = '2026-12-21'  # the revision of the patch, as in the release script
# iblalyx sits next to the alyx repository (__file__ is not this script in the Django shell)
FILE_PIDS = Path(alyx.base.__file__).parents[3].joinpath(
    'iblalyx', 'releases', '2027_Q1_IBL_et_al_probe_sync_glitches_pids.csv')

DESCRIPTION = f"""\
    ### The issue
    SpikeGLX records a 1 Hz square wave on both the nidq (behaviour) and the probe streams. The spike times are
    synchronised to behaviour by pairing the sync edges of the two streams. In these recordings a glitch during the
    recording (dropped edges, a duplicated burst of edges on the probe or the nidq, a single spurious edge, or an
    irregular reference line on a 3A probe) breaks the pairing from its onset on: **spike times after the glitch are
    off against behaviour, by up to 17 s depending on the insertion** (ibl_witten_13 2019-11-25 probe01: up to 17 s;
    ZFM-02368 2021-06-01: 3.2 s; PL015 2022-07-20: 1 s; PL019 2022-04-22, SWC_014 2019-12-10, PL017 2021-11-09:
    13 ms to 0.2 s, over a few seconds; NR_0031 2023-07-14 and PL015 2022-02-18: under 2 ms, the glitch is at the end
    of the recording). Spike times before the glitch are correct, and so are behaviour and video data.

    This affects any analysis that aligns spikes to task events after the glitch onset: PSTHs, and decoding or
    encoding of stimulus, choice, movement and feedback. It affects 11 insertions, 5 of them in the Brain Wide Map.

    ### The fix
    The probe sync (`*.sync.npy`, `*.timestamps.npy`), the spike times (`spikes.times`) of every spike sorting and the
    spikes of the good units (`passingSpikes.table.pqt`) were re-extracted excluding the glitched edges, and
    registered as the new default revision `{REVISION}`. Load the
    default revision, or `revision='{REVISION}'`, to get the corrected spike times. No re-sorting is needed: the other
    spike sorting datasets are unchanged. The corrected datasets are in the 2027 Q1 dated tags of each project
    (`2027_Q1_IBL_et_al_BWM`, `2027_Q1_IBL_et_al_RepeatedSite`, `2027_Q1_IBL_et_al_ElectRA`, ...).

    **The Brain Wide Map loader (`brainwidemap.bwm_loading.load_good_units`) loads `revision='2024-05-06'` by default
    to reproduce the paper, and so returns the uncorrected spike times for these insertions: pass `revision=None` to
    load the corrected ones.**
"""


def find_datasets(df_pids):
    """Return (dataset pk, session pk) of the probe sync and spike times of the insertions in revisions other than
    `REVISION` that a dataset of revision `REVISION` supersedes (same session, collection and name).
    """
    q = Q()
    for rec in df_pids.itertuples():
        q |= Q(session=rec.eid, collection__regex=rf'^alf/{rec.pname}(/[^/]+)?$',
               name__in=['spikes.times.npy', 'passingSpikes.table.pqt'])
        q |= Q(session=rec.eid, collection=f'raw_ephys_data/{rec.pname}', name__regex=r'^_spikeglx_.*\.(sync|timestamps)\.npy$')
    qs = Dataset._base_manager.filter(q)
    new_keys = set(qs.filter(revision__name=REVISION).values_list('session', 'collection', 'name'))
    old = qs.exclude(revision__name=REVISION).values_list('pk', 'session', 'collection', 'name')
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
    name='Spike times corrupted by a probe sync glitch',
    importance=DataNotice.IMPORTANCE.CRITICAL,
    description=dedent(DESCRIPTION),
)
