import json
import os
from io import BytesIO
import tempfile
from unittest import mock

import pytest
import pydicom

from dicomweb_client import cli
from dicomweb_client.cli import main
from dicomweb_client.api import DICOMwebClient


def test_parse_search_studies(parser):
    args = parser.parse_args([
        '--url', 'http://localhost:8002', 'search', 'studies'
    ])
    assert getattr(args, 'method') == 'search'
    assert getattr(args, 'qido_ie') == 'studies'
    assert getattr(args, 'prettify') is False
    assert getattr(args, 'dicomize') is False
    with pytest.raises(AttributeError):
        getattr(args, 'study_instance_uid')
    with pytest.raises(AttributeError):
        getattr(args, 'series_instance_uid')
    with pytest.raises(AttributeError):
        getattr(args, 'sop_instance_uid')


def test_parse_search_studies_series(parser):
    with pytest.raises(SystemExit):
        parser.parse_args([
            '--url', 'http://localhost:8002',
            'search', 'studies', '--series', '1.2.3'
        ])


def test_parse_search_studies_instance(parser):
    with pytest.raises(SystemExit):
        parser.parse_args([
            '--url', 'http://localhost:8002', 'search', 'studies',
            '--instance', '1.2.3'
        ])


def test_parse_search_series(parser):
    args = parser.parse_args([
        '--url', 'http://localhost:8002', 'search', 'series'
    ])
    assert getattr(args, 'method') == 'search'
    assert getattr(args, 'qido_ie') == 'series'
    assert getattr(args, 'prettify') is False
    assert getattr(args, 'dicomize') is False
    assert getattr(args, 'study_instance_uid') is None
    with pytest.raises(AttributeError):
        getattr(args, 'series_instance_uid')
    with pytest.raises(AttributeError):
        getattr(args, 'sop_instance_uid')


def test_parse_search_series_specific_study(parser):
    args = parser.parse_args([
        '--url', 'http://localhost:8002', 'search', 'series',
        '--study', '1.2.3'
    ])
    assert getattr(args, 'method') == 'search'
    assert getattr(args, 'qido_ie') == 'series'
    assert getattr(args, 'prettify') is False
    assert getattr(args, 'dicomize') is False
    assert getattr(args, 'study_instance_uid') == '1.2.3'
    with pytest.raises(AttributeError):
        getattr(args, 'series_instance_uid')
    with pytest.raises(AttributeError):
        getattr(args, 'sop_instance_uid')


def test_parse_search_series_wrong_argument(parser):
    with pytest.raises(SystemExit):
        parser.parse_args([
            '--url', 'http://localhost:8002', 'search', 'series',
            '--series', '1.2.3'
        ])


def test_parse_search_instances(parser):
    args = parser.parse_args([
        '--url', 'http://localhost:8002', 'search', 'instances'
    ])
    assert getattr(args, 'method') == 'search'
    assert getattr(args, 'qido_ie') == 'instances'
    assert getattr(args, 'prettify') is False
    assert getattr(args, 'dicomize') is False
    assert getattr(args, 'study_instance_uid') is None
    assert getattr(args, 'series_instance_uid') is None
    with pytest.raises(AttributeError):
        getattr(args, 'sop_instance_uid')


def test_parse_search_instances_specific_study(parser):
    args = parser.parse_args([
        '--url', 'http://localhost:8002', 'search', 'instances',
        '--study', '1.2.3'
    ])
    assert getattr(args, 'method') == 'search'
    assert getattr(args, 'qido_ie') == 'instances'
    assert getattr(args, 'prettify') is False
    assert getattr(args, 'dicomize') is False
    assert getattr(args, 'study_instance_uid') == '1.2.3'
    assert getattr(args, 'series_instance_uid') is None
    with pytest.raises(AttributeError):
        getattr(args, 'sop_instance_uid')


def test_parse_search_instances_specific_study_series(parser):
    args = parser.parse_args([
        '--url', 'http://localhost:8002', 'search', 'instances',
        '--study', '1.2.3', '--series', '1.2.4'
    ])
    assert getattr(args, 'method') == 'search'
    assert getattr(args, 'qido_ie') == 'instances'
    assert getattr(args, 'prettify') is False
    assert getattr(args, 'dicomize') is False
    assert getattr(args, 'study_instance_uid') == '1.2.3'
    assert getattr(args, 'series_instance_uid') == '1.2.4'
    with pytest.raises(AttributeError):
        getattr(args, 'sop_instance_uid')


def test_parse_search_instances_prettify(parser):
    args = parser.parse_args([
        '--url', 'http://localhost:8002', 'search', 'instances', '--prettify'
    ])
    assert getattr(args, 'method') == 'search'
    assert getattr(args, 'qido_ie') == 'instances'
    assert getattr(args, 'prettify') is True
    assert getattr(args, 'dicomize') is False


def test_parse_search_instances_dicomize(parser):
    args = parser.parse_args([
        '--url', 'http://localhost:8002', 'search', 'instances', '--dicomize'
    ])
    assert getattr(args, 'method') == 'search'
    assert getattr(args, 'qido_ie') == 'instances'
    assert getattr(args, 'prettify') is False
    assert getattr(args, 'dicomize') is True


def test_parse_search_instances_argument_conflict(parser):
    with pytest.raises(SystemExit):
        parser.parse_args([
            '--url', 'http://localhost:8002', 'search', 'instances',
            '--prettify', '--dicomize'
        ])


def test_parse_retrieve_study(parser):
    args = parser.parse_args([
        '--url', 'http://localhost:8002', 'retrieve', 'studies',
        '--study', '1.2.3', 'full'
    ])
    assert getattr(args, 'method') == 'retrieve'
    assert getattr(args, 'wado_ie') == 'studies'
    assert getattr(args, 'studies_resource') == 'full'
    assert getattr(args, 'study_instance_uid') == '1.2.3'
    assert getattr(args, 'save') is False
    with pytest.raises(AttributeError):
        getattr(args, 'prettify')
    with pytest.raises(AttributeError):
        getattr(args, 'dicomize')


def test_parse_retrieve_study_save(parser):
    args = parser.parse_args([
        '--url', 'http://localhost:8002', 'retrieve', 'studies',
        '--study', '1.2.3', 'full', '--save'
    ])
    assert getattr(args, 'method') == 'retrieve'
    assert getattr(args, 'wado_ie') == 'studies'
    assert getattr(args, 'studies_resource') == 'full'
    assert getattr(args, 'study_instance_uid') == '1.2.3'
    assert getattr(args, 'save') is True
    assert getattr(args, 'output_dir') == tempfile.gettempdir()


def test_parse_retrieve_study_metadata(parser):
    args = parser.parse_args([
        '--url', 'http://localhost:8002', 'retrieve', 'studies',
        '--study', '1.2.3', 'metadata'
    ])
    assert getattr(args, 'method') == 'retrieve'
    assert getattr(args, 'wado_ie') == 'studies'
    assert getattr(args, 'studies_resource') == 'metadata'
    assert getattr(args, 'study_instance_uid') == '1.2.3'
    assert getattr(args, 'prettify') is False
    assert getattr(args, 'dicomize') is False
    with pytest.raises(AttributeError):
        getattr(args, 'series_instance_uid')
    with pytest.raises(AttributeError):
        getattr(args, 'sop_instance_uid')


def test_parse_retrieve_study_metadata_unsupported_argument_media_type(parser):
    with pytest.raises(SystemExit):
        parser.parse_args([
            '--url', 'http://localhost:8002', 'retrieve', 'studies',
            '--study', '1.2.3', 'metadata', '--media-type', 'application/dicom'
        ])


def test_parse_retrieve_study_metadata_missing_argument(parser):
    with pytest.raises(SystemExit):
        parser.parse_args([
            '--url', 'http://localhost:8002', 'retrieve', 'studies', 'metadata'
        ])


def test_parse_retrieve_study_metadata_wrong_argument(parser):
    with pytest.raises(SystemExit):
        parser.parse_args([
            '--url', 'http://localhost:8002', 'retrieve', 'studies',
            '--series', '1.2.3', 'metadata'
        ])


def test_parse_retrieve_series(parser):
    args = parser.parse_args([
        '--url', 'http://localhost:8002', 'retrieve', 'series',
        '--study', '1.2.3', '--series', '1.2.4', 'full'
    ])
    assert getattr(args, 'method') == 'retrieve'
    assert getattr(args, 'wado_ie') == 'series'
    assert getattr(args, 'series_resource') == 'full'
    assert getattr(args, 'study_instance_uid') == '1.2.3'
    assert getattr(args, 'series_instance_uid') == '1.2.4'
    assert getattr(args, 'save') is False
    with pytest.raises(AttributeError):
        getattr(args, 'prettify')
    with pytest.raises(AttributeError):
        getattr(args, 'dicomize')


def test_parse_retrieve_series_save(parser):
    args = parser.parse_args([
        '--url', 'http://localhost:8002', 'retrieve', 'series',
        '--study', '1.2.3', '--series', '1.2.4', 'full', '--save'
    ])
    assert getattr(args, 'save') is True
    assert getattr(args, 'output_dir') == tempfile.gettempdir()


def test_parse_retrieve_series_save_directory(parser):
    args = parser.parse_args([
        '--url', 'http://localhost:8002', 'retrieve', 'series',
        '--study', '1.2.3', '--series', '1.2.4', 'full', '--save',
        '--output-dir', '/path/to/dir'
    ])
    assert getattr(args, 'save') is True
    assert getattr(args, 'output_dir') == '/path/to/dir'


def test_parse_retrieve_series_metadata(parser):
    args = parser.parse_args([
        '--url', 'http://localhost:8002', 'retrieve', 'series',
        '--study', '1.2.3', '--series', '1.2.4', 'metadata'
    ])
    assert getattr(args, 'method') == 'retrieve'
    assert getattr(args, 'wado_ie') == 'series'
    assert getattr(args, 'study_instance_uid') == '1.2.3'
    assert getattr(args, 'series_instance_uid') == '1.2.4'
    assert getattr(args, 'prettify') is False
    assert getattr(args, 'dicomize') is False
    with pytest.raises(AttributeError):
        getattr(args, 'sop_instance_uid')


def test_parse_retrieve_series_metadata_extra_argument(parser):
    with pytest.raises(SystemExit):
        parser.parse_args([
            '--url', 'http://localhost:8002', 'retrieve', 'series',
            '--study', '1.2.3', '--series', '1.2.4', '--instance', '1.2.5',
            'metadata'
        ])


def test_parse_retrieve_series_metadata_missing_argument(parser):
    with pytest.raises(SystemExit):
        parser.parse_args([
            '--url', 'http://localhost:8002', 'retrieve', 'series',
            '--study', '1.2.3', 'metadata',
        ])


def test_parse_store_instances_single_file(parser):
    args = parser.parse_args([
        '--url', 'http://localhost:8002', 'store', 'instances',
        '/path/to/file.dcm',
    ])
    assert getattr(args, 'method') == 'store'
    assert getattr(args, 'stow_ie') == 'instances'
    assert getattr(args, 'study_instance_uid') is None
    assert getattr(args, 'files') == ['/path/to/file.dcm']


def test_parse_store_instances_chunked(parser):
    args = parser.parse_args([
        '--url', 'http://localhost:8002',
        '--chunk-size', '1000',
        'store', 'instances',
        '/path/to/file.dcm',
    ])
    assert getattr(args, 'chunk_size') == 1000


def test_parse_store_instances_single_file_study_instance_uid(parser):
    args = parser.parse_args([
        '--url', 'http://localhost:8002', 'store', 'instances',
        '/path/to/file.dcm', '--study', '1.2.3',
    ])
    assert getattr(args, 'method') == 'store'
    assert getattr(args, 'stow_ie') == 'instances'
    assert getattr(args, 'study_instance_uid') == '1.2.3'
    assert getattr(args, 'files') == ['/path/to/file.dcm']


def test_parse_store_instances_multiple_files(parser):
    args = parser.parse_args([
        '--url', 'http://localhost:8002', 'store', 'instances',
        '/path/to/f1.dcm', '/path/to/f2.dcm',
    ])
    assert getattr(args, 'method') == 'store'
    assert getattr(args, 'stow_ie') == 'instances'
    assert getattr(args, 'study_instance_uid') is None
    assert getattr(args, 'files') == ['/path/to/f1.dcm', '/path/to/f2.dcm']


def test_parse_store_studies(parser):
    with pytest.raises(SystemExit):
        parser.parse_args([
            '--url', 'http://localhost:8002', 'store', 'studies',
            '/path/to/file.dcm',
        ])


def test_parse_store_series(parser):
    with pytest.raises(SystemExit):
        parser.parse_args([
            '--url', 'http://localhost:8002', 'store', 'series',
            '/path/to/file.dcm',
        ])


def test_parse_retrieve_instance(parser):
    args = parser.parse_args([
        '--url', 'http://localhost:8002', 'retrieve', 'instances',
        '--study', '1.2.3', '--series', '1.2.4', '--instance', '1.2.5', 'full',
    ])
    assert getattr(args, 'method') == 'retrieve'
    assert getattr(args, 'wado_ie') == 'instances'
    assert getattr(args, 'instances_resource') == 'full'
    assert getattr(args, 'study_instance_uid') == '1.2.3'
    assert getattr(args, 'series_instance_uid') == '1.2.4'
    assert getattr(args, 'sop_instance_uid') == '1.2.5'
    assert getattr(args, 'save') is False
    with pytest.raises(AttributeError):
        getattr(args, 'prettify')
    with pytest.raises(AttributeError):
        getattr(args, 'dicomize')


def test_parse_retrieve_instance_chunked(parser):
    args = parser.parse_args([
        '--url', 'http://localhost:8002',
        '--chunk-size', '1000',
        'retrieve', 'instances',
        '--study', '1.2.3', '--series', '1.2.4', '--instance', '1.2.5', 'full',
    ])
    assert getattr(args, 'chunk_size') == 1000


def test_parse_retrieve_instance_media_types(parser):
    args = parser.parse_args([
        '--url', 'http://localhost:8002', 'retrieve', 'instances',
        '--study', '1.2.3', '--series', '1.2.4', '--instance', '1.2.5', 'full',
        '--media-type', 'application/dicom',
    ])
    assert getattr(args, 'media_types') == [
        ['application/dicom', ],
    ]


def test_parse_retrieve_instance_media_types_transfer_syntax(parser):
    args = parser.parse_args([
        '--url', 'http://localhost:8002', 'retrieve', 'instances',
        '--study', '1.2.3', '--series', '1.2.4', '--instance', '1.2.5', 'full',
        '--media-type', 'application/dicom', '1.2.840.10008.1.2.1',
    ])
    assert getattr(args, 'media_types') == [
        ['application/dicom', '1.2.840.10008.1.2.1', ],
    ]


def test_parse_retrieve_instance_media_types_transfer_syntax_multiple(parser):
    args = parser.parse_args([
        '--url', 'http://localhost:8002', 'retrieve', 'instances',
        '--study', '1.2.3', '--series', '1.2.4', '--instance', '1.2.5', 'full',
        '--media-type', 'application/dicom', '1.2.840.10008.1.2.1',
        '--media-type', 'application/dicom', '1.2.840.10008.1.2.4.90',
    ])
    assert getattr(args, 'media_types') == [
        ['application/dicom', '1.2.840.10008.1.2.1', ],
        ['application/dicom', '1.2.840.10008.1.2.4.90', ],
    ]


def test_parse_retrieve_instance_metadata(parser):
    args = parser.parse_args([
        '--url', 'http://localhost:8002', 'retrieve', 'instances', '--study',
        '1.2.3', '--series', '1.2.4', '--instance', '1.2.5', 'metadata'
    ])
    assert getattr(args, 'method') == 'retrieve'
    assert getattr(args, 'wado_ie') == 'instances'
    assert getattr(args, 'study_instance_uid') == '1.2.3'
    assert getattr(args, 'series_instance_uid') == '1.2.4'
    assert getattr(args, 'sop_instance_uid') == '1.2.5'
    assert getattr(args, 'save') is False
    assert getattr(args, 'output_dir') == tempfile.gettempdir()
    assert getattr(args, 'prettify') is False
    assert getattr(args, 'dicomize') is False


def test_parse_retrieve_instance_metadata_missing_argument(parser):
    with pytest.raises(SystemExit):
        parser.parse_args([
            '--url', 'http://localhost:8002', 'retrieve', 'instances',
            '--study', '1.2.3', '--series', '1.2.4', 'metadata'
        ])


def test_parse_retrieve_instance_metadata_missing_argument_2(parser):
    with pytest.raises(SystemExit):
        parser.parse_args([
            '--url', 'http://localhost:8002', 'retrieve', 'instances',
            '--study', '1.2.3', '--instance', '1.2.5', 'metadata'
        ])


def test_parse_retrieve_instance_metadata_missing_argument_3(parser):
    with pytest.raises(SystemExit):
        parser.parse_args([
            '--url', 'http://localhost:8002', 'retrieve', 'instances',
            '--series', '1.2.4', '--instance', '1.2.5', 'metadata'
        ])


def test_parse_retrieve_instance_frames(parser):
    args = parser.parse_args([
        '--url', 'http://localhost:8002', 'retrieve', 'instances',
        '--study', '1.2.3', '--series', '1.2.4', '--instance', '1.2.5',
        'frames', '--numbers', '1',
    ])
    assert getattr(args, 'method') == 'retrieve'
    assert getattr(args, 'wado_ie') == 'instances'
    assert getattr(args, 'study_instance_uid') == '1.2.3'
    assert getattr(args, 'series_instance_uid') == '1.2.4'
    assert getattr(args, 'sop_instance_uid') == '1.2.5'
    assert getattr(args, 'frame_numbers') == [1]
    assert getattr(args, 'save') is False
    assert getattr(args, 'output_dir') == tempfile.gettempdir()
    assert getattr(args, 'show') is False
    with pytest.raises(AttributeError):
        assert getattr(args, 'prettify')
    with pytest.raises(AttributeError):
        assert getattr(args, 'dicomize')


def test_parse_retrieve_instance_frames_multiple(parser):
    args = parser.parse_args([
        '--url', 'http://localhost:8002', 'retrieve', 'instances',
        '--study', '1.2.3', '--series', '1.2.4', '--instance', '1.2.5',
        'frames', '--numbers', '1', '2', '3',
    ])
    assert getattr(args, 'method') == 'retrieve'
    assert getattr(args, 'wado_ie') == 'instances'
    assert getattr(args, 'study_instance_uid') == '1.2.3'
    assert getattr(args, 'series_instance_uid') == '1.2.4'
    assert getattr(args, 'sop_instance_uid') == '1.2.5'
    assert getattr(args, 'frame_numbers') == [1, 2, 3]
    assert getattr(args, 'save') is False
    assert getattr(args, 'output_dir') == tempfile.gettempdir()
    assert getattr(args, 'show') is False
    with pytest.raises(AttributeError):
        assert getattr(args, 'prettify')
    with pytest.raises(AttributeError):
        assert getattr(args, 'dicomize')


def test_parse_retrieve_instance_frames_show(parser):
    args = parser.parse_args([
        '--url', 'http://localhost:8002', 'retrieve', 'instances',
        '--study', '1.2.3', '--series', '1.2.4', '--instance', '1.2.5',
        'frames', '--numbers', '1', '--show',
    ])
    assert getattr(args, 'show') is True
    assert getattr(args, 'save') is False
    assert getattr(args, 'output_dir') == tempfile.gettempdir()


def test_parse_retrieve_instance_frames_save(parser):
    args = parser.parse_args([
        '--url', 'http://localhost:8002', 'retrieve', 'instances',
        '--study', '1.2.3', '--series', '1.2.4', '--instance', '1.2.5',
        'frames', '--numbers', '1', '--save',
    ])
    assert getattr(args, 'show') is False
    assert getattr(args, 'save') is True
    assert getattr(args, 'output_dir') == tempfile.gettempdir()


def test_parse_retrieve_instance_frames_show_save(parser):
    args = parser.parse_args([
        '--url', 'http://localhost:8002', 'retrieve', 'instances',
        '--study', '1.2.3', '--series', '1.2.4', '--instance', '1.2.5',
        'frames', '--numbers', '1', '--save', '--show'
    ])
    assert getattr(args, 'show') is True
    assert getattr(args, 'save') is True
    assert getattr(args, 'output_dir') == tempfile.gettempdir()


def test_parse_retrieve_instance_frames_save_file(parser):
    args = parser.parse_args([
        '--url', 'http://localhost:8002', 'retrieve', 'instances',
        '--study', '1.2.3', '--series', '1.2.4', '--instance', '1.2.5',
        'frames', '--numbers', '1', '--save', '--output-dir', '/tmp',
    ])
    assert getattr(args, 'show') is False
    assert getattr(args, 'save') is True
    assert getattr(args, 'output_dir') == '/tmp'


def test_parse_retrieve_instance_frames_missing_argument(parser):
    with pytest.raises(SystemExit):
        parser.parse_args([
            '--url', 'http://localhost:8002', 'retrieve', 'instances',
            '--study', '1.2.3', '--series', '1.2.4', '--instance', '1.2.5',
            'frames', '--numbers',
        ])


def test_parse_retrieve_study_full_missing_argument(parser):
    with pytest.raises(SystemExit):
        parser.parse_args([
            '--url', 'http://localhost:8002', 'retrieve', 'studies',
            '--study', '1.2.3'
        ])


def test_parse_retrieve_series_missing_argument(parser):
    with pytest.raises(SystemExit):
        parser.parse_args([
            '--url', 'http://localhost:8002', 'retrieve', 'series',
            '--studies', '1.2.3', '--series', '1.2.4'
        ])


def test_parse_retrieve_instance_missing_argument(parser):
    with pytest.raises(SystemExit):
        parser.parse_args([
            '--url', 'http://localhost:8002', 'retrieve', 'series',
            '--study', '1.2.3', '--series', '1.2.4', '--instance', '1.2.5'
        ])


def test_parse_retrieve_bulkdata(parser):
    args = parser.parse_args([
        '--url', 'http://localhost:8002', 'retrieve', 'bulkdata',
        '--uri', 'http://localhost:8002/bulk/data'
    ])
    assert getattr(args, 'method') == 'retrieve'
    assert getattr(args, 'wado_ie') == 'bulkdata'
    assert getattr(args, 'media_types') is None
    assert getattr(args, 'bulkdata_uri') == 'http://localhost:8002/bulk/data'


def test_parse_retrieve_bulkdata_media_type(parser):
    args = parser.parse_args([
        '--url', 'http://localhost:8002', 'retrieve', 'bulkdata',
        '--uri', 'http://localhost:8002/bulk/data',
        '--media-type', 'image/jpeg'
    ])
    assert getattr(args, 'method') == 'retrieve'
    assert getattr(args, 'wado_ie') == 'bulkdata'
    assert getattr(args, 'media_types') == [['image/jpeg', ], ]
    assert getattr(args, 'bulkdata_uri') == 'http://localhost:8002/bulk/data'


def test_parse_retrieve_bulkdata_missing_argument(parser):
    with pytest.raises(SystemExit):
        parser.parse_args([
            '--url', 'http://localhost:8002', 'retrieve', 'bulkdata'
        ])


def test_search_for_studies(parser, httpserver, cache_dir, capsys):
    cache_filename = str(cache_dir.joinpath('search_for_studies.json'))
    with open(cache_filename, 'r') as f:
        content = f.read()
    headers = {'content-type': 'application/dicom+json'}
    httpserver.serve_content(content=content, code=200, headers=headers)
    args = parser.parse_args([
        '--url', httpserver.url, 'search', 'studies',
    ])
    with pytest.raises(SystemExit) as exit:
        main(args)
    assert exit.value.code == 0
    stdout, stderr = capsys.readouterr()
    assert stdout == content


def test_search_for_studies_dicomize(parser, httpserver, cache_dir, capsys):
    cache_filename = str(cache_dir.joinpath('search_for_studies.json'))
    with open(cache_filename, 'r') as f:
        content = f.read()
    parsed_content = json.loads(content)
    dicomized_content = '\n\n\n'.join([
        repr(pydicom.dataset.Dataset.from_json(instance))
        for instance in parsed_content
    ])
    dicomized_content += '\n\n\n'
    headers = {'content-type': 'application/dicom+json'}
    httpserver.serve_content(content=content, code=200, headers=headers)
    args = parser.parse_args([
        '--url', httpserver.url, 'search', 'studies', '--dicomize'
    ])
    with pytest.raises(SystemExit) as exit:
        main(args)
    assert exit.value.code == 0
    stdout, stderr = capsys.readouterr()
    assert stdout == dicomized_content


def test_search_for_studies_prettify(parser, httpserver, cache_dir, capsys):
    cache_filename = str(cache_dir.joinpath('search_for_studies.json'))
    with open(cache_filename, 'r') as f:
        content = f.read()
    parsed_content = json.loads(content)
    prettified_content = json.dumps(parsed_content, indent=4, sort_keys=True)
    prettified_content += '\n'
    headers = {'content-type': 'application/dicom+json'}
    httpserver.serve_content(content=content, code=200, headers=headers)
    args = parser.parse_args([
        '--url', httpserver.url, 'search', 'studies', '--prettify'
    ])
    with pytest.raises(SystemExit) as exit:
        main(args)
    assert exit.value.code == 0
    stdout, stderr = capsys.readouterr()
    assert stdout == prettified_content


def _serve_instance_without_preamble(httpserver, cache_dir):
    cache_filename = str(cache_dir.joinpath('file.dcm'))
    with open(cache_filename, 'rb') as f:
        data = f.read()
    media_type = 'application/dicom'
    boundary = 'boundary'
    headers = {
        'content-type': (
            'multipart/related; '
            f'type="{media_type}"; '
            f'boundary="{boundary}"'
        ),
    }
    # Some servers send the data set without the preamble and "DICM" prefix
    message = DICOMwebClient._encode_multipart_message(
        content=[data[132:]],
        content_type=headers['content-type']
    )
    httpserver.serve_content(content=message, code=200, headers=headers)
    return data


def test_parse_force_read_default(parser):
    args = parser.parse_args([
        '--url', 'http://localhost:8002',
        'retrieve', 'instances',
        '--study', '1.2.3', '--series', '1.2.4', '--instance', '1.2.5', 'full',
    ])
    assert getattr(args, 'force_read') is False


def test_parse_force_read(parser):
    args = parser.parse_args([
        '--url', 'http://localhost:8002', '--force-read',
        'retrieve', 'instances',
        '--study', '1.2.3', '--series', '1.2.4', '--instance', '1.2.5', 'full',
    ])
    assert getattr(args, 'force_read') is True


def test_retrieve_instance_force_read(parser, httpserver, cache_dir,
                                      tmp_path):
    data = _serve_instance_without_preamble(httpserver, cache_dir)
    expected = pydicom.dcmread(BytesIO(data))
    args = parser.parse_args([
        '--url', httpserver.url, '--force-read',
        'retrieve', 'instances',
        '--study', '1.2.3', '--series', '1.2.4', '--instance', '1.2.5',
        'full', '--save', '--output-dir', str(tmp_path),
    ])
    with pytest.raises(SystemExit) as exit:
        main(args)
    assert exit.value.code == 0
    # pydicom writes the data set back without a preamble, so read it forced
    saved = pydicom.dcmread(
        str(tmp_path.joinpath('1.2.5.dcm')), force=True
    )
    assert saved.SOPInstanceUID == expected.SOPInstanceUID
    assert saved.StudyInstanceUID == expected.StudyInstanceUID


def test_retrieve_instance_without_force_read(parser, httpserver, cache_dir,
                                              tmp_path):
    _serve_instance_without_preamble(httpserver, cache_dir)
    args = parser.parse_args([
        '--url', httpserver.url,
        'retrieve', 'instances',
        '--study', '1.2.3', '--series', '1.2.4', '--instance', '1.2.5',
        'full', '--save', '--output-dir', str(tmp_path),
    ])
    with pytest.raises(SystemExit) as exit:
        main(args)
    assert exit.value.code == 1
    assert not tmp_path.joinpath('1.2.5.dcm').exists()


@pytest.mark.parametrize('save_kind, extension', [
    ('instance', '.dcm'), ('metadata', '.json')
])
@pytest.mark.parametrize('uid_kind', ['normal', 'parent', 'absolute'])
def test_save_output_path(tmp_path, save_kind, extension, uid_kind):
    # Tests that ensure a malicious server can't cause files to be written to
    # an unexpected output directory by injecting well-constructed UIDs
    if uid_kind == 'normal':
        uid = '1.2.3'
    elif uid_kind == 'parent':
        uid = '../escaped'
    else:
        uid = str(tmp_path.parent / 'escaped')
    saver = (cli._save_instance if save_kind == 'instance'
             else cli._save_metadata)
    with mock.patch.object(cli.pydicom, 'dcmwrite') as dcmwrite:
        with mock.patch('builtins.open', mock.mock_open()) as open_file:
            if uid_kind == 'normal':
                saver({}, str(tmp_path), uid)
                expected = os.path.join(str(tmp_path), uid + extension)
                if save_kind == 'instance':
                    dcmwrite.assert_called_once_with(expected, {})
                    open_file.assert_not_called()
                else:
                    open_file.assert_called_once_with(expected, 'w')
                    dcmwrite.assert_not_called()
            else:
                with pytest.raises(ValueError, match='output directory'):
                    saver({}, str(tmp_path), uid)
                dcmwrite.assert_not_called()
                open_file.assert_not_called()
