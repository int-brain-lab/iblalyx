"""
Utils function to re-use in the release process
Here is how I link it to my current interpreter, you can replace IBL_ALYX_ROOT with your actual path

    import alyx.base
    IBL_ALYX_ROOT = Path(alyx.base.__file__).parents[3].joinpath('iblalyx')
    assert IBL_ALYX_ROOT.exists(), 'No IBL_ALYX_ROOT found, it is usually at the same directory level as the alyx repo'
    sys.path.append(str(IBL_ALYX_ROOT.parent))
"""

import pandas as pd

from actions.models import Session
from data.models import Dataset
from django.db.models import Q

"""
Settings and Inputs
the parquet files names match exactly the tag name in the database
"""

PUBLIC_DS_FILES = ['2021_Q1_IBL_et_al_Behaviour_datasets.pqt',
                   '2021_Q2_Varol_et_al_datasets.pqt',
                   '2021_Q3_Whiteway_et_al_datasets.pqt',
                   '2021_Q2_PreRelease_datasets.pqt',
                   '2022_Q2_IBL_et_al_RepeatedSite_datasets.pqt',
                   '2022_Q3_IBL_et_al_DAWG_datasets.pqt',
                   '2022_Q4_IBL_et_al_BWM_datasets.pqt',
                   '2023_Q1_Mohammadi_et_al_datasets.pqt',
                   '2023_Q1_Biderman_Whiteway_et_al_datasets.pqt',
                   '2023_Q3_Findling_Hubert_et_al_datasets.pqt',
                   '2023_Q4_Bruijns_et_al_datasets.pqt',
                   '2023_Q4_IBL_et_al_BWM_2_datasets.pqt',
                   '2023_Q4_IBL_et_al_BWM_passive_datasets.pqt',
                   '2024_Q2_IBL_et_al_BWM_iblsort_datasets.pqt',
                   '2024_Q2_IBL_et_al_RepeatedSite_datasets.pqt',
                   '2024_Q2_Blau_et_al_datasets.pqt',
                   '2024_Q3_Pan_Vazquez_et_al_datasets.pqt',
                   '2025_Q1_IBL_et_al_BWM_wheel_patch_datasets.pqt',
                   '2025_Q3_Meijer_et_al_serotonin.pqt',
                   '2025_Q3_IBL_et_al_BWM.pqt',
                   '2025_Q3_Davatolhagh_et_al_autism_datasets.pqt',
                   '2025_Q3_Noel_et_al_Autism_datasets.pqt',
                   '2025_Q4_Pan_Vazquez_et_al_datasets.pqt',
                   '2025_Q3_Zang_et_al_Aging.pqt',
                   '2026_Q1_Miska_Zapit_datasets.pqt',
                   '2026_Q2_Ghani_et_al_datasets.pqt',
                   '2026_Q3_Großmann_et_al.pqt',
                   '2026_Q3_IBL_et_al_BWM_refined_alignments_datasets.pqt',
                   '2026_Q4_IBL_et_al_probe_sync_lag_datasets.pqt',
                   '2026_Q4_IBL_et_al_BWM_datasets.pqt',
                   '2026_Q4_IBL_et_al_RepeatedSite_datasets.pqt',
                   '2026_Q4_Zang_et_al_Aging_datasets.pqt',
                   '2026_Q4_Pan_Vazquez_et_al_datasets.pqt',
                   '2026_Q4_Biderman_Whiteway_et_al_datasets.pqt',
                   '2026_Q4_IBL_et_al_ElectRA_datasets.pqt',
                   '2026_Q3_ACNEI_BWM_pawstates_datasets.pqt',
                   'Brainwidemap_datasets.pqt',
                   '2026_Q3_Miska_et_al_datasets.pqt',
                   '2027_Q1_IBL_et_al_probe_sync_glitches_datasets.pqt',
                   '2027_Q1_IBL_et_al_BWM_datasets.pqt',
                   '2027_Q1_IBL_et_al_RepeatedSite_datasets.pqt',
                   '2027_Q1_Zang_et_al_Aging_datasets.pqt',
                   '2027_Q1_Biderman_Whiteway_et_al_datasets.pqt',
                   '2027_Q1_IBL_et_al_ElectRA_datasets.pqt',
                   ]

PUBLIC_DS_TAGS = [
    "cfc4906a-316e-4150-8222-fe7e7f13bdac",  # "Behaviour Paper", "2021_Q1_IBL_et_al_Behaviour"
    "9dec1de8-389d-40f6-b00b-763e4fda6552",  # "Erdem's paper", "2021_Q2_Varol_et_al"
    "c8f0892a-a95b-4181-b8e6-d5d31cb97449",  # "Matt's paper", "2021_Q3_Whiteway_et_al"
    "dcd8b2e5-3a32-41b4-ac15-085a208a4466",  # "May 2021 pre-release", "2021_Q2_PreRelease"
    "05fbaa4e-681d-41c5-ae53-072cb96f4c0a",  # 2022_Q2_IBL_et_al_RepeatedSite_datasets
    "1f2c5034-b31b-4c23-be93-c4a66c8c9eb1",  # 2022_Q3_IBL_et_al_DAWG
    "4df91a7a-faac-4894-800e-b306cafe9a8c",  # 2022_Q4_IBL_et_al_BWM
    "9cba03f8-f491-43b2-9686-45309aee8657",  # 2023_Q1_Mohammadi_et_al
    "4984ea79-b162-49cc-8660-0dc6bbb7a5ff",  # 2023_Q1_Biderman_Whiteway_et_al
    "0f146f03-8dfe-44d6-84ef-e8fd24762fb2",  # 2023_Q3_Findling_Hubert_et_al
    "a8f643f2-0b71-430f-a57a-485202fba2c1",  # 2023_Q4_Bruijns_et_al
    "7f7cd406-bb25-470f-bae4-55b56c3acac5",  # 2023_Q4_IBL_et_al_BWM_2
    "30734650-65f3-4653-a059-0687ae872c97",  # 2023_Q4_IBL_et_al_BWM_passive
    "66e0eec0-4ecf-4de8-a84c-a2bd8eda06f4",  # 2024_Q2_IBL_et_al_BWM_iblsort
    "9fc1593a-c3c1-4dea-8473-0948ed6a2904",  # 2024_Q2_IBL_et_al_RepeatedSite
    "6828217e-6ae0-44ce-9c6a-bd30f6e523a6",  # 2024_Q2_Blau_et_al
    "89b582ed-54d1-4b03-96a7-9ddb369cd07d",  # 2024_Q3_Pan_Vazquez_et_al
    "3faeb797-0d60-4595-86f4-2712265e6291",  # 2025_Q1_IBL_et_al_BWM_wheel_patch
    "c94baa2d-d627-4a4e-a5c1-eac7efbf644e",  # 2025_Q3_Meijer_et_al
    "60381f40-ef53-4a83-9a36-ef6548f7e996",  # 2025_Q3_IBL_et_al_BWM.pqt
    "7b16fa4f-f759-4181-bdff-779b7fe4a9a6",  # 2025_Q3_Davatolhagh_et_al_autism
    "125b3051-f5ed-466c-b9e9-0fded1ea487c",  # 2025_Q3_Noel_et_al_Autism_pids.pqt
    "7a430656-0974-4cee-8f4d-454faea3adbb",  # 2025_Q4_Pan_Vazquez_et_al
    "d3a8fa38-63da-4d4b-b03d-6a0aaa6d1fd2",  # 2025_Q3_Zang_et_al_Aging
    "dcc4b8f1-570f-43cb-9960-246ec5e558ee",  # 2026_Q1_Miska_Zapit
    "3d788949-b148-482f-a510-387e44e7bd25",  # 2026_Q2_Ghani_et_al
    "7622b5b5-e0cf-4c33-b696-cf0f419e638a",  # 2026_Q3_Großmann_et_al
    "b424344e-9c28-42fc-8bb3-1160bb47652b",  # 2026_Q3_IBL_et_al_BWM_refined_alignments
    "f016f6a7-898e-4d8d-a6d2-9dc8c27473fe",  # 2026_Q4_IBL_et_al_probe_sync_lag
    "0007795a-3a6e-43e6-8b0f-a76cb15d24a5",  # 2026_Q4_IBL_et_al_BWM
    "800ae33c-67cf-4004-84a0-f9cc676a9a3a",  # 2026_Q4_IBL_et_al_RepeatedSite
    "d185b29a-4992-4e14-9895-10475f73ea09",  # 2026_Q4_Zang_et_al_Aging
    "a5e51a89-b4ed-4e44-b3cd-4a0b6bbad51b",  # 2026_Q4_Pan_Vazquez_et_al
    "93d5ae76-3b55-4e42-9736-5b8fd31102e7",  # 2026_Q4_Biderman_Whiteway_et_al
    "9f120c97-9aa6-4461-b5ab-14b5ad91a5ee",  # 2026_Q4_IBL_et_al_ElectRA
    "497a734e-39c2-4b15-bd19-a79a154d7a9b",  # 2026_Q3_ACNEI_BWM_pawstates
    "91e97ebe-d7c4-4111-b92a-5b3f80e262b6",  # Brainwidemap
    "5d6a2c6e-c6d0-423a-b00c-99f60d098032",  # 2026_Q3_Miska_et_al
    "9c7b283f-7b12-45ba-8bb2-2c1023317129",  # 2027_Q1_IBL_et_al_probe_sync_glitches
    "9a6c245e-668e-4611-ab35-ae76d69c73c8",  # 2027_Q1_IBL_et_al_BWM
    "4165ae3e-ccfb-4375-b42a-eeaf1fc41079",  # 2027_Q1_IBL_et_al_RepeatedSite
    "021f32c1-75d0-42f7-96a2-f2fa55760b7a",  # 2027_Q1_Zang_et_al_Aging
    "c03a802c-6887-4ddf-a2b1-602cc4230ee5",  # 2027_Q1_Biderman_Whiteway_et_al
    "506919dc-758e-4bbf-8319-81e5c11a0fc8",  # 2027_Q1_IBL_et_al_ElectRA
]


DTYPES_RELEASE_BEHAVIOUR = [
    '_ibl_trials.laserStimulation',
    '_ibl_trials.quiescencePeriod',
    '_ibl_trials.stimOffTrigger_times',
    '_ibl_trials.stimOnTrigger_times',
    'trials.goCueTrigger_times',
    'trials.intervals',
    'trials.laserProbability',
    'trials.stimOff_times',
    'trials.table',
    'wheel.position',
    'wheel.timestamps',
    'wheelMoves.intervals',
    'wheelMoves.peakAmplitude',
    ]

DTYPES_RELEASE_EPHYS_RAW = [
    '_iblqc_ephysChannels.RMS',
    '_iblqc_ephysChannels.labels',
    '_iblqc_ephysChannels.rawSpikeRates',
    '_iblqc_ephysSpectralDensity.freqs',
    '_iblqc_ephysSpectralDensity.power',
    '_iblqc_ephysTimeRms.rms',
    '_iblqc_ephysTimeRms.timestamps',
    '_iblqc_ephysSaturation.samples',
    'ephysData.raw.ch',
    'ephysData.raw.lf',
    'ephysData.raw.meta',
    'ephysData.raw.sync',
    'ephysData.raw.timestamps',
    'ephysData.raw.wiring',
]

DTYPES_RELEASE_SPIKE_SORTING = [
    '_phy_spikes_subset.channels',
    '_phy_spikes_subset.spikes',
    '_phy_spikes_subset.waveforms',
    '_spikeglx_sync.channels',
    '_spikeglx_sync.polarities',
    '_spikeglx_sync.times',
    'channels.brainLocationIds_ccf_2017',
    'channels.localCoordinates',
    'channels.mlapdv',
    'channels.rawInd',
    'clusters.amps',
    'clusters.channels',
    'clusters.depths',
    'clusters.metrics',
    'clusters.peakToTrough',
    'clusters.uuids',
    'clusters.waveforms',
    'clusters.waveformsChannels',
    'kilosort.whitening_matrix',
    'spikes.amps',
    'spikes.clusters',
    'spikes.depths',
    'spikes.samples',
    'spikes.templates',
    'spikes.times',
    'templates.amps',
    'templates.waveforms',
    'templates.waveformsChannels',
    'waveforms.channels',
    'waveforms.table',
    'waveforms.templates',
    'waveforms.traces',
]

DTYPES_RELEASE_EPHYS_DRIFT_REGISTRATION = [
    'drift_depths.um',
    'drift.times',
    'drift.um'
]

DTYPES_RELEASE_HISTOLOGY = [
    'electrodeSites.brainLocationIds_ccf_2017',
    'electrodeSites.localCoordinates',
    'electrodeSites.mlapdv'
]

DTYPES_RELEASE_EPHYS_ALL = (
    DTYPES_RELEASE_EPHYS_RAW +
    DTYPES_RELEASE_SPIKE_SORTING +
    DTYPES_RELEASE_HISTOLOGY +
    DTYPES_RELEASE_EPHYS_DRIFT_REGISTRATION)


def dset2df(dsets_queryset, columns: dict = None):
    columns = columns if columns is not None else {
        'id': 'dataset_id',
        'session': 'eid',
        'session__subject__nickname': 'subject',
        'session__start_time__date': 'data',
        'session__number': 'number',
        'collection': 'collection',
        'name': 'file',
        'dataset_type__name': 'dataset_type'
    }
    df_datasets = pd.DataFrame(dsets_queryset.values_list(*list(columns.keys())), columns=list(columns.values()))
    for col in ['dataset_id', 'eid']:
        df_datasets[col] = df_datasets[col].astype(str)
    return df_datasets


def get_video_datasets_for_ephys_sessions(eids, cam_labels=None):

    def _get_video_dsets_names(label):
        dnames = [
            f'_ibl_{label}Camera.lightningPose.pqt',
            f'_ibl_{label}Camera.dlc.pqt',
            f'_ibl_{label}Camera.times.npy',
            f'_ibl_{label}Camera.features.pqt',
            f'{label}Camera.ROIMotionEnergy.npy',
            f'{label}ROIMotionEnergy.position.npy',
            f'_iblrig_{label}Camera.raw.mp4'
        ]
        return dnames

    cam_labels = ['left', 'right', 'body'] if cam_labels is None else cam_labels
    # Video datasets
    qs_sess = Session.objects.filter(id__in=eids)
    # Make sure only non-critical video datasets are released
    # Get the video datasets
    dsets_video = Dataset.objects.none()
    for cam in cam_labels:
        field_name = f"extended_qc__video{cam.capitalize()}"
        video_eids = qs_sess.exclude(**{field_name: 'CRITICAL'})
        dnames = _get_video_dsets_names(cam)
        dsets = Dataset.objects.filter(session__in=video_eids, name__in=dnames, default_dataset=True).distinct()
        dsets_video = dsets_video | dsets

    # Get the lick datasets
    # If both left and right are critical we do not release the licks
    lick_eids = qs_sess.exclude(Q(extended_qc__videoLeft='CRITICAL') & Q(extended_qc__videoRight='CRITICAL'))
    dsets = (Dataset.objects.filter(session__in=lick_eids, name='licks.times.npy', default_dataset=True)
             .exclude(tags__name__icontains='brainwide')).distinct()

    dsets_video = dsets_video | dsets
    return dsets_video
