import numpy as np
import pytest
from pydicom.dataset import Dataset, FileMetaDataset
from pydicom.uid import (
    ExplicitVRLittleEndian,
    generate_uid,
    VLWholeSlideMicroscopyImageStorage,
)

from dicomweb_client import file
from dicomweb_client.file import DICOMfileClient


STUDY_ATTRIBUTES = {
    'StudyInstanceUID',
    'StudyID',
    'StudyDate',
    'StudyTime',
    'PatientName',
    'PatientID',
    'PatientSex',
    'PatientBirthDate',
    'ModalitiesInStudy',
    'ReferringPhysicianName',
    'NumberOfStudyRelatedSeries',
    'NumberOfStudyRelatedInstances',
}


SERIES_ATTRIBUTES = {
    'Modality',
    'SeriesInstanceUID',
    'SeriesNumber',
    'NumberOfSeriesRelatedInstances'
}


INSTANCE_ATTRIBUTES = {
    'SOPClassUID',
    'SOPInstanceUID',
    'InstanceNumber',
}


def _create_instance(**attributes):
    dataset = Dataset()
    dataset.PatientID = None
    dataset.PatientSex = None
    dataset.PatientBirthDate = None
    dataset.StudyInstanceUID = generate_uid()
    dataset.StudyID = None
    dataset.StudyDate = None
    dataset.StudyTime = None
    dataset.ReferringPhysicianName = ''
    dataset.SeriesInstanceUID = generate_uid()
    dataset.SeriesNumber = 1
    dataset.Modality = 'SM'
    dataset.AccessionNumber = None
    dataset.SOPInstanceUID = generate_uid()
    dataset.SOPClassUID = VLWholeSlideMicroscopyImageStorage
    dataset.InstanceNumber = 1
    dataset.Rows = 10
    dataset.Columns = 10
    dataset.SamplesPerPixel = 3
    dataset.BitsAllocated = 8
    dataset.BitsStored = 8
    dataset.HighBit = 7
    dataset.PixelData = np.zeros(
        (dataset.Rows, dataset.Columns, dataset.SamplesPerPixel),
        dtype=np.dtype(f'uint{dataset.BitsAllocated}')
    ).tobytes()
    dataset.file_meta = FileMetaDataset()
    dataset.file_meta.TransferSyntaxUID = ExplicitVRLittleEndian
    for keyword, value in attributes.items():
        setattr(dataset, keyword, value)
    return dataset


def test_search_for_studies(file_client):
    studies = file_client.search_for_studies()
    assert isinstance(studies, list)
    assert len(studies) > 0

    for test_study_json in studies:
        assert isinstance(test_study_json, dict)
        test_study = Dataset.from_json(test_study_json)
        for attr in STUDY_ATTRIBUTES:
            assert hasattr(test_study, attr)


def test_search_for_studies_with_filters(file_client):
    studies = file_client.search_for_studies(
        search_filters={'PatientName': 'CQ500'},
        fuzzymatching=True
    )
    assert isinstance(studies, list)
    assert len(studies) > 0

    studies = file_client.search_for_studies(
        search_filters={'PatientName': 'CQ500*'},
    )
    assert isinstance(studies, list)
    assert len(studies) > 0

    studies = file_client.search_for_studies(
        search_filters={'PatientName': 'blahblah'}
    )
    assert isinstance(studies, list)
    assert len(studies) == 0


@pytest.mark.parametrize(
    ('patient_id', 'expected'),
    [
        ('LUNG_1*', {'LUNG_100', 'LUNG_1A5'}),
        ('LUNG_1??', {'LUNG_100', 'LUNG_1A5'}),
        ('*_1?5', {'LUNG_1A5'}),
        ('LUNG?1*', {'LUNG_100', 'LUNG_1A5', 'LUNGS100'}),
        ('50%*', {'50%_A'}),
    ]
)
def test_search_for_studies_with_wildcards(file_client, patient_id, expected):
    patient_ids = ('LUNG_100', 'LUNG_1A5', 'LUNGS100', '50%_A', '500A')
    response = file_client.store_instances(
        [_create_instance(PatientID=value) for value in patient_ids]
    )
    assert len(response.ReferencedSOPSequence) == len(patient_ids)

    studies = file_client.search_for_studies(
        search_filters={'PatientID': patient_id}
    )
    assert {Dataset.from_json(s).PatientID for s in studies} == expected


def test_search_for_studies_with_fuzzymatching_is_literal(file_client):
    file_client.store_instances([
        _create_instance(PatientName='Phantom_A'),
        _create_instance(PatientName='PhantomXA'),
    ])
    studies = file_client.search_for_studies(
        search_filters={'PatientName': 'Phantom_'},
        fuzzymatching=True
    )
    names = [str(Dataset.from_json(s).PatientName) for s in studies]
    assert names == ['Phantom_A']


def test_search_for_studies_with_limit_and_offset(file_client):
    studies = file_client.search_for_studies(
        limit=2,
        offset=1
    )
    assert isinstance(studies, list)
    assert len(studies) == 2

    studies = file_client.search_for_studies(
        limit=1,
        offset=0
    )
    assert isinstance(studies, list)
    assert len(studies) == 1


def test_search_for_series(file_client):
    series = file_client.search_for_series()
    assert isinstance(series, list)
    assert len(series) > 0

    for test_series_json in series:
        assert isinstance(test_series_json, dict)
        test_series = Dataset.from_json(test_series_json)
        for attr in STUDY_ATTRIBUTES | SERIES_ATTRIBUTES:
            assert hasattr(test_series, attr)


def test_search_for_series_in_study(file_client):
    series = file_client.search_for_series(
        '1.2.276.0.7230010.3.1.2.296485376.1.1521713414.1800996'
    )
    assert isinstance(series, list)
    assert len(series) > 0

    for test_series_json in series:
        assert isinstance(test_series_json, dict)
        test_series = Dataset.from_json(test_series_json)
        for attr in SERIES_ATTRIBUTES:
            assert hasattr(test_series, attr)
        for attr in STUDY_ATTRIBUTES:
            assert not hasattr(test_series, attr)


def test_search_for_series_with_filter(file_client):
    series = file_client.search_for_series(
        search_filters={'Modality': 'CT'}
    )
    assert isinstance(series, list)
    assert len(series) > 0

    for test_series_json in series:
        assert isinstance(test_series_json, dict)
        test_series = Dataset.from_json(test_series_json)
        for attr in SERIES_ATTRIBUTES | STUDY_ATTRIBUTES:
            assert hasattr(test_series, attr)


def test_search_for_instances(file_client):
    instances = file_client.search_for_instances()
    assert isinstance(instances, list)
    assert len(instances) > 0

    for test_instance_json in instances:
        assert isinstance(test_instance_json, dict)
        test_instance_pydicom = Dataset.from_json(test_instance_json)
        for attr in INSTANCE_ATTRIBUTES | SERIES_ATTRIBUTES | STUDY_ATTRIBUTES:
            assert hasattr(test_instance_pydicom, attr)


def test_search_for_instances_in_study(file_client):
    instances = file_client.search_for_instances(
        '1.3.6.1.4.1.5962.1.1.0.0.0.1196530851.28319.0.1'
    )
    assert isinstance(instances, list)
    assert len(instances) > 0

    for test_instance_json in instances:
        assert isinstance(test_instance_json, dict)
        test_instance_pydicom = Dataset.from_json(test_instance_json)
        for attr in INSTANCE_ATTRIBUTES:
            assert hasattr(test_instance_pydicom, attr)
        for attr in SERIES_ATTRIBUTES:
            assert hasattr(test_instance_pydicom, attr)
        for attr in STUDY_ATTRIBUTES:
            assert not hasattr(test_instance_pydicom, attr)


def test_search_for_instances_in_series(file_client):
    instances = file_client.search_for_instances(
        '1.3.6.1.4.1.5962.1.1.0.0.0.1196530851.28319.0.1',
        '1.3.6.1.4.1.5962.1.1.0.0.0.1196530851.28319.0.2'
    )
    assert isinstance(instances, list)
    assert len(instances) > 0

    for test_instance_json in instances:
        assert isinstance(test_instance_json, dict)
        test_instance_pydicom = Dataset.from_json(test_instance_json)
        for attr in INSTANCE_ATTRIBUTES:
            assert hasattr(test_instance_pydicom, attr)
        for attr in SERIES_ATTRIBUTES:
            assert not hasattr(test_instance_pydicom, attr)
        for attr in STUDY_ATTRIBUTES:
            assert not hasattr(test_instance_pydicom, attr)


def test_retrieve_study_metadata(file_client):
    instances = file_client.retrieve_study_metadata(
        '1.3.6.1.4.1.5962.1.1.0.0.0.1196530851.28319.0.1',
    )
    assert isinstance(instances, list)
    assert len(instances) > 0

    for test_instance_json in instances:
        assert isinstance(test_instance_json, dict)
        test_instance_pydicom = Dataset.from_json(test_instance_json)
        attributes = {
            'SOPClassUID',
            'SOPInstanceUID',
            'SeriesInstanceUID',
            'StudyInstanceUID',
        }
        for attr in attributes:
            assert hasattr(test_instance_pydicom, attr)


def test_retrieve_series_metadata(file_client):
    instances = file_client.retrieve_series_metadata(
        '1.3.6.1.4.1.5962.1.1.0.0.0.1196530851.28319.0.1',
        '1.3.6.1.4.1.5962.1.1.0.0.0.1196530851.28319.0.2'
    )
    assert isinstance(instances, list)
    assert len(instances) > 0

    for test_instance_json in instances:
        assert isinstance(test_instance_json, dict)
        test_instance_pydicom = Dataset.from_json(test_instance_json)
        attributes = {
            'SOPClassUID',
            'SOPInstanceUID',
            'SeriesInstanceUID',
            'StudyInstanceUID',
        }
        for attr in attributes:
            assert hasattr(test_instance_pydicom, attr)


def test_retrieve_instance_metadata(file_client):
    instance = file_client.retrieve_instance_metadata(
        '1.3.6.1.4.1.5962.1.1.0.0.0.1196530851.28319.0.1',
        '1.3.6.1.4.1.5962.1.1.0.0.0.1196530851.28319.0.2',
        '1.3.6.1.4.1.5962.1.1.0.0.0.1196530851.28319.0.95'
    )
    assert isinstance(instance, dict)

    instance_pydicom = Dataset.from_json(instance)
    attributes = {
        'SOPClassUID',
        'SOPInstanceUID',
        'SeriesInstanceUID',
        'StudyInstanceUID',
    }
    for attr in attributes:
        assert hasattr(instance_pydicom, attr)


def test_retrieve_instance(file_client):
    instance = file_client.retrieve_instance(
        '1.3.6.1.4.1.5962.1.1.0.0.0.1196530851.28319.0.1',
        '1.3.6.1.4.1.5962.1.1.0.0.0.1196530851.28319.0.2',
        '1.3.6.1.4.1.5962.1.1.0.0.0.1196530851.28319.0.95'
    )
    assert isinstance(instance, Dataset)


def test_retrieve_instance_rle(file_client):
    instance = file_client.retrieve_instance(
        '1.2.826.0.1.3680043.8.498.12406831542731051035295345080039845114',
        '1.2.826.0.1.3680043.8.498.16157229083793556332623330502397121062',
        '1.2.826.0.1.3680043.8.498.49043964482360854182530167603505525116',
    )
    assert isinstance(instance, Dataset)


def test_retrieve_instance_with_default_media_type(file_client):
    instance = file_client.retrieve_instance(
        '1.3.6.1.4.1.5962.1.1.0.0.0.1196530851.28319.0.1',
        '1.3.6.1.4.1.5962.1.1.0.0.0.1196530851.28319.0.2',
        '1.3.6.1.4.1.5962.1.1.0.0.0.1196530851.28319.0.95',
        media_types=('application/dicom', )
    )
    assert isinstance(instance, Dataset)


def test_retrieve_instance_with_wrong_media_type(file_client):
    with pytest.raises(ValueError):
        file_client.retrieve_instance(
            '1.3.6.1.4.1.5962.1.1.0.0.0.1196530851.28319.0.1',
            '1.3.6.1.4.1.5962.1.1.0.0.0.1196530851.28319.0.2',
            '1.3.6.1.4.1.5962.1.1.0.0.0.1196530851.28319.0.95',
            media_types=('application/octet-stream', )
        )


def test_retrieve_instance_with_any_transfer_syntax(file_client):
    instance = file_client.retrieve_instance(
        '1.3.6.1.4.1.5962.1.1.0.0.0.1196530851.28319.0.1',
        '1.3.6.1.4.1.5962.1.1.0.0.0.1196530851.28319.0.2',
        '1.3.6.1.4.1.5962.1.1.0.0.0.1196530851.28319.0.95',
        media_types=(('application/dicom', '*'), )
    )
    assert isinstance(instance, Dataset)


def test_retrieve_instance_with_wrong_transfer_syntax(file_client):
    with pytest.raises(IOError):
        file_client.retrieve_instance(
            '1.3.6.1.4.1.5962.1.1.0.0.0.1196530851.28319.0.1',
            '1.3.6.1.4.1.5962.1.1.0.0.0.1196530851.28319.0.2',
            '1.3.6.1.4.1.5962.1.1.0.0.0.1196530851.28319.0.95',
            media_types=(('application/dicom', '1.2.840.10008.1.2.4.50'), )
        )


def test_retrieve_instance_frames(file_client):
    frames = file_client.retrieve_instance_frames(
        '1.3.6.1.4.1.5962.1.1.0.0.0.1196530851.28319.0.1',
        '1.3.6.1.4.1.5962.1.1.0.0.0.1196530851.28319.0.2',
        '1.3.6.1.4.1.5962.1.1.0.0.0.1196530851.28319.0.95',
        frame_numbers=[1]
    )
    assert isinstance(frames, list)
    assert len(frames) > 0

    for test_frame in frames:
        assert isinstance(test_frame, bytes)
        assert len(test_frame) > 0


def test_retrieve_instance_frames_rendered(file_client):
    frame = file_client.retrieve_instance_frames_rendered(
        '1.3.6.1.4.1.5962.1.1.0.0.0.1196530851.28319.0.1',
        '1.3.6.1.4.1.5962.1.1.0.0.0.1196530851.28319.0.2',
        '1.3.6.1.4.1.5962.1.1.0.0.0.1196530851.28319.0.95',
        frame_numbers=[1],
        media_types=('image/png', )
    )
    assert isinstance(frame, bytes)
    assert len(frame) > 0


def test_store_instances(file_client):
    dataset = _create_instance()
    response = file_client.store_instances([dataset])
    assert hasattr(response, 'ReferencedSOPSequence')
    assert not hasattr(response, 'FailedSOPSequence')
    assert len(response.ReferencedSOPSequence) == 1
    ref_item = response.ReferencedSOPSequence[0]
    assert ref_item.ReferencedSOPInstanceUID == dataset.SOPInstanceUID
    assert ref_item.ReferencedSOPClassUID == dataset.SOPClassUID


def test_store_instances_readonly(file_client_ro):
    dataset = Dataset()
    dataset.PatientID = None
    dataset.PatientSex = None
    dataset.PatientBirthDate = None
    dataset.StudyInstanceUID = generate_uid()
    dataset.StudyID = None
    dataset.StudyDate = None
    dataset.StudyTime = None
    dataset.ReferringPhysicianName = ''
    dataset.SeriesInstanceUID = generate_uid()
    dataset.SeriesNumber = 1
    dataset.Modality = 'SM'
    dataset.AccessionNumber = None
    dataset.SOPInstanceUID = generate_uid()
    dataset.SOPClassUID = VLWholeSlideMicroscopyImageStorage
    dataset.InstanceNumber = 1
    dataset.Rows = 10
    dataset.Columns = 10
    dataset.SamplesPerPixel = 3
    dataset.BitsAllocated = 8
    dataset.BitsStored = 8
    dataset.HighBit = 7
    dataset.PixelData = np.zeros(
        (dataset.Rows, dataset.Columns, dataset.SamplesPerPixel),
        dtype=np.dtype(f'uint{dataset.BitsAllocated}')
    ).tobytes()
    dataset.file_meta = FileMetaDataset()
    dataset.file_meta.TransferSyntaxUID = ExplicitVRLittleEndian

    with pytest.raises(IOError):
        file_client_ro.store_instances([dataset])


def _get_instance_uids(file_client):
    return {
        item['00080018']['Value'][0]
        for item in file_client.search_for_instances()
    }


def test_delete_instance(file_client):
    study_instance_uid, series_instance_uid = generate_uid(), generate_uid()
    datasets = [
        _create_instance(
            StudyInstanceUID=study_instance_uid,
            SeriesInstanceUID=series_instance_uid
        )
        for _ in range(2)
    ]
    initial_uids = _get_instance_uids(file_client)
    file_client.store_instances(datasets)

    file_client.delete_instance(
        study_instance_uid,
        series_instance_uid,
        datasets[0].SOPInstanceUID
    )
    assert _get_instance_uids(file_client) == {
        *initial_uids,
        datasets[1].SOPInstanceUID
    }
    search_filters = {'StudyInstanceUID': study_instance_uid}
    studies = file_client.search_for_studies(search_filters=search_filters)
    assert len(studies) == 1

    # The study and the series are gone together with their last instance
    file_client.delete_study(study_instance_uid)
    assert _get_instance_uids(file_client) == initial_uids
    assert not file_client.search_for_studies(search_filters=search_filters)
    assert not file_client.search_for_series(study_instance_uid)


def test_update_db(tmp_path, monkeypatch):
    base_dir = tmp_path / 'data'
    url = f'file://{base_dir}'
    datasets = [_create_instance() for _ in range(3)]
    for i, dataset in enumerate(datasets):
        path = base_dir / 'images' / f'{i}.dcm'
        path.parent.mkdir(parents=True, exist_ok=True)
        dataset.save_as(path, enforce_file_format=True)
    uids = [dataset.SOPInstanceUID for dataset in datasets]

    options = {'update_db': True, 'db_dir': tmp_path}
    file_client = DICOMfileClient(url, **options)
    assert _get_instance_uids(file_client) == set(uids)

    # Only new files get read, and files that no longer exist get removed
    base_dir.joinpath('images', '0.dcm').unlink()
    new_dataset = _create_instance()
    new_dataset.save_as(base_dir / 'new.dcm', enforce_file_format=True)
    read_files = []

    def read_file(fp, **kwargs):
        read_files.append(fp.name)
        return dcmread(fp, **kwargs)

    dcmread = file.dcmread
    monkeypatch.setattr(file, 'dcmread', read_file)
    file_client = DICOMfileClient(url, **options)
    assert read_files == [str(base_dir / 'new.dcm')]
    assert _get_instance_uids(file_client) == {
        uids[1], uids[2], new_dataset.SOPInstanceUID
    }
    assert len(file_client.search_for_studies()) == 3
