from contextlib import ExitStack
import gzip
import io
import json
import logging
import os
import pathlib
import pytest
import shutil
import urllib
import itertools

import sys

import pandas as pd
import numpy as np
from unittest import TestCase
from unittest.mock import patch
import tempfile

# WORKAROUND - this line to to force an import from the installed ods_tools package
# from `python3.xx/site-packages/ods_tools` instead of the local module
sys.path.append(sys.path.pop(0))

from ods_tools.main import convert
from ods_tools.oed import (OedExposure, OedSchema, OdsException, AnalysisSettingHandler, ModelSettingHandler, OED_TYPE_TO_NAME, UnknownColumnSaveOption,
                           ClassOfBusiness)
from ods_tools.oed.oed_schema import OED_VERSION
from ods_tools.oed.source import csv_read_params

logger = logging.getLogger(__file__)

base_test_path = pathlib.Path(__file__).parent

piwind_branch = 'main'
base_url = f'https://raw.githubusercontent.com/OasisLMF/OasisPiWind/{piwind_branch}/tests/inputs'


def _is_non_empty_file(fp):
    # print(f'{fp} not empty: {os.path.getsize(fp) > 0}')
    return os.path.getsize(fp) > 0


TEXT_CODES_LOCATION_CSV = (
    'PortNumber,AccNumber,LocNumber,CountryCode,PostalCode,StreetAddress,LocPerilsCovered,BuildingTIV,LocCurrency\n'
    '1,1,007,NA,01234,,WTC,1000,NAD\n'
    '1,2,008,FR,02345,1 rue de Paris,WTC,2000,EUR\n'
)


class NonSeekableStream(io.RawIOBase):
    """A readable byte stream that cannot tell() or seek(), like an HTTP response"""

    def __init__(self, data):
        self._data = io.BytesIO(data)

    def readable(self):
        return True

    def readinto(self, buffer):
        return self._data.readinto(buffer)


class OdsPackageTests(TestCase):
    @pytest.fixture(autouse=True)
    def logging_fixtures(self, caplog):
        self._caplog = caplog

    @classmethod
    def setUpClass(self):
        self.tmp_exposure_dir = tempfile.TemporaryDirectory()
        self.tmp_dir_path = pathlib.Path(self.tmp_exposure_dir.name)
        self.addClassCleanup(self.tmp_exposure_dir.cleanup)

        for oed_type, extension in itertools.product(OED_TYPE_TO_NAME.keys(), ['csv', 'parquet']):
            fname = f"Source{oed_type}OEDPiWind.{extension}"
            self.setup_tmp_piwind_data(pathlib.Path(self.tmp_dir_path), base_url, fname)

        additional_required = ["SourceLocOEDPiWind10.csv", "SourceLocOEDPiWind10Currency.csv"]

        for fname in additional_required:
            self.setup_tmp_piwind_data(pathlib.Path(self.tmp_dir_path), base_url, fname)

        return super().setUpClass()

    @staticmethod
    def setup_tmp_piwind_data(tmp_dir, base_file_url, file_name):
        fpath = tmp_dir / pathlib.Path(file_name).name
        file_url = f'{base_file_url}/{file_name}'

        with urllib.request.urlopen(file_url) as response, \
                open(fpath, 'wb') as out_file:
            shutil.copyfileobj(response, out_file)

        return fpath

    def test_load_from_url(self):
        config = {'location': base_url + '/SourceLocOEDPiWind.csv',
                  'account': base_url + '/SourceAccOEDPiWind.csv',
                  'ri_info': base_url + '/SourceReinsInfoOEDPiWind.csv',
                  'ri_scope': base_url + '/SourceReinsScopeOEDPiWind.csv',
                  }

        with tempfile.TemporaryDirectory() as tmp_run_dir:
            exposure = OedExposure(**config)

            location = exposure.location.dataframe
            self.assertTrue(isinstance(location, pd.DataFrame))
            account = exposure.account.dataframe
            self.assertTrue(isinstance(account, pd.DataFrame))
            ri_info = exposure.ri_info.dataframe
            self.assertTrue(isinstance(ri_info, pd.DataFrame))
            ri_scope = exposure.ri_scope.dataframe
            self.assertTrue(isinstance(ri_scope, pd.DataFrame))

    def test_load_oed_from_config(self):
        config = {'location': self.tmp_dir_path / 'SourceLocOEDPiWind.csv',
                  'account': self.tmp_dir_path / 'SourceAccOEDPiWind.parquet',
                  'ri_info': {'cur_version_name': 'orig',
                              'sources': {'orig': {'source_type': 'filepath',
                                                   'filepath': self.tmp_dir_path / 'SourceReinsInfoOEDPiWind.csv',
                                                   'read_param': {
                                                       'usecols': ['ReinsNumber', 'ReinsLayerNumber', 'ReinsName',
                                                                   'ReinsPeril',
                                                                   'ReinsInceptionDate', 'ReinsExpiryDate',
                                                                   'CededPercent', 'RiskLimit',
                                                                   'RiskAttachment', 'OccLimit', 'OccAttachment',
                                                                   'PlacedPercent',
                                                                   'ReinsCurrency', 'InuringPriority', 'ReinsType',
                                                                   'RiskLevel', 'OEDVersion']}}}},
                  'ri_scope': self.tmp_dir_path / 'SourceReinsScopeOEDPiWind.csv',
                  'use_field': True
                  }
        with tempfile.TemporaryDirectory() as tmp_run_dir:
            exposure = OedExposure(**config)

            # check csv file are read
            location = exposure.location.dataframe
            self.assertTrue(isinstance(location, pd.DataFrame))

            # check parquet file are read
            account = exposure.account.dataframe
            self.assertTrue(isinstance(account, pd.DataFrame))

            # check support for multiple file version and read parameter option
            ri_info = exposure.ri_info.dataframe
            # we remove 'UseReinsDates' from the column read to check read_param is used
            self.assertTrue('UseReinsDates' not in ri_info.columns)

            # check support for zipped file
            ri_scope = exposure.ri_scope.dataframe
            self.assertTrue(isinstance(ri_scope, pd.DataFrame))

            for compression in ['csv', 'parquet', 'zip']:
                exposure.location.save(f'oed_test_{compression}',
                                       {'source_type': 'filepath',
                                        'filepath': os.path.join(tmp_run_dir, 'oed_test', f'location.{compression}')})

            # check you can reload
            exposure_json_fp = os.path.join(tmp_run_dir, 'oed_test', OedExposure.DEFAULT_EXPOSURE_CONFIG_NAME)
            exposure.save_config(exposure_json_fp)
            with open(exposure_json_fp) as oed_json_file:
                config = json.load(oed_json_file)
                exposure2 = OedExposure(**config)
            self.assertTrue(exposure.location.dataframe.equals(exposure2.location.dataframe))

    def test_oed_V3(self):
        with tempfile.TemporaryDirectory() as tmp_run_dir:
            with open(os.path.join(tmp_run_dir, 'OpenExposureData_Spec.json'), 'wb') as schema_file:
                schema_file.write(
                    urllib.request.urlopen('https://github.com/OasisLMF/ODS_OpenExposureData/releases/download/3.4.0/OpenExposureData_Spec.json')
                    .read())

            config = {
                'location': self.tmp_dir_path / 'SourceLocOEDPiWind.csv',
                'account': self.tmp_dir_path / 'SourceAccOEDPiWind.csv',
                'ri_info': self.tmp_dir_path / 'SourceReinsInfoOEDPiWind.csv',
                'ri_scope': self.tmp_dir_path / 'SourceReinsScopeOEDPiWind.csv',
                'oed_schema_info': os.path.join(tmp_run_dir, 'OpenExposureData_Spec.json'),
                'check_oed': True,
                'use_field': True,
            }
            assert OedExposure(**config).class_of_business == ClassOfBusiness.prop

    def test_oed_cyber_example(self):
        oed_example_url = "https://raw.githubusercontent.com/OasisLMF/ODS_OpenExposureData/refs/heads/main/Examples"
        config = {
            'account': oed_example_url + '/cyber_account.csv',
            'check_oed': True,  # issue with current marine exemple set to true and remove the correction when fixed
            'use_field': True,
        }
        assert OedExposure(**config).class_of_business == ClassOfBusiness.cyb

    def test_oed_marinecargo_example(self):
        oed_example_url = "https://raw.githubusercontent.com/OasisLMF/ODS_OpenExposureData/refs/heads/main/Examples"
        config = {
            'location': oed_example_url + '/marinecargo_location.csv',
            'account': oed_example_url + '/marinecargo_account.csv',
            'check_oed': False,  # issue with current marine exemple set to true and remove the correction when fixed
            'use_field': True,
        }
        ## marine example manual fixup ###
        exposure = OedExposure(**config)
        exposure.account.dataframe["PolDedType6All"] = 1
        config['account'] = exposure.account.dataframe
        config['check_oed'] = True
        #####
        assert OedExposure(**config).class_of_business in [ClassOfBusiness.prop, ClassOfBusiness.mar]

    def test_oed_liability_example(self):
        oed_example_url = "https://raw.githubusercontent.com/OasisLMF/ODS_OpenExposureData/refs/heads/main/Examples"
        config = {
            'account': oed_example_url + '/liability_account.csv',
            'check_oed': True,
            'use_field': True,
        }
        assert OedExposure(**config).class_of_business == ClassOfBusiness.liabs

    def test_categorical_with_default(self):
        # UseReinsDates is a string column with a non null default, check default setting works
        with tempfile.TemporaryDirectory() as tmp_run_dir:
            config = {
                'ri_info': self.tmp_dir_path / 'SourceReinsInfoOEDPiWind.csv',
                'use_field': True
            }
            exposure = OedExposure(**config)
            exposure.ri_info.dataframe['UseReinsDates'] = None
            exposure.ri_info.dataframe.to_csv(os.path.join(tmp_run_dir, 'ri_info.csv'), index=False)

            exposure = OedExposure(**{
                'ri_info': os.path.join(tmp_run_dir, 'ri_info.csv'),
                'use_field': True
            })
            ri_scope = exposure.ri_info.dataframe
            self.assertTrue(isinstance(ri_scope, pd.DataFrame))

    def test_load_oed_csv_keeps_numeric_looking_strings_as_text(self):
        """String fields that look numeric are read as text categories, exactly as written in the file.

        From pandas 3.1 ``read_csv(dtype='category')`` infers numeric categories, which turned
        PostalCode '01234' into 1234 and made the parquet save fail on the mixed [1, ''] categories.
        """
        with tempfile.TemporaryDirectory() as tmp_run_dir:
            loc_fp = os.path.join(tmp_run_dir, 'location.csv')
            pd.DataFrame({
                'PortNumber': ['1', '1', '2'],
                'AccNumber': ['1', '2', '3'],
                'LocNumber': ['1', '2', '3'],
                'PostalCode': ['01234', '00007', '01234'],
                'CondTag': ['1', '', '2'],
                'CountryCode': ['GB', 'GB', 'FR'],
                'LocPerilsCovered': ['WTC', 'WTC', 'WTC'],
                'BuildingTIV': [1000, 2000, 3000],
                'ContentsTIV': [0, 0, 0],
                'BITIV': [0, 0, 0],
                'LocCurrency': ['GBP', 'GBP', 'EUR'],
            }).to_csv(loc_fp, index=False)
            expected = {
                'PortNumber': ['1', '1', '2'],
                'PostalCode': ['01234', '00007', '01234'],
                'CondTag': ['1', '', '2'],
            }

            exposure = OedExposure(location=loc_fp, use_field=True, backend_dtype='pd_dtype')
            location = exposure.location.dataframe
            for col, values in expected.items():
                self.assertEqual(location[col].tolist(), values, col)
            for col in ['PortNumber', 'AccNumber', 'LocNumber', 'PostalCode', 'CondTag']:
                self.assertEqual(location[col].dtype.name, 'category', col)
                self.assertTrue(all(isinstance(cat, str) for cat in location[col].cat.categories), col)

            save_dir = os.path.join(tmp_run_dir, 'saved')
            exposure.save(save_dir, compression='parquet', save_config=True)
            reloaded = OedExposure.from_config(os.path.join(save_dir, OedExposure.DEFAULT_EXPOSURE_CONFIG_NAME),
                                               backend_dtype='pd_dtype').location.dataframe
            for col, values in expected.items():
                self.assertEqual(reloaded[col].tolist(), values, col)

    def test_load_oed_from_df(self):
        location_df = pd.DataFrame({
            'PortNumber': [1, 1],
            'PortName': ['1', None],
            'AccNumber': [1, 2],
            'AccName': [1, ''],
            'LocNumber': [1, 2],
            'COUNTRYCODE ': ['GB', 'FR'],
            'LocPerilsCovered': 'WTC',
            'buildingtiv': ['1000', '20000'],
            'ContentsTIV': [0, 0],
            'BITIV': [0, 0],
            'LocCurrency': ['GBP', 'EUR']})
        # check categorical column
        location_df['PortName'] = location_df['PortName'].astype('category')

        exposure = OedExposure(**{'location': location_df, 'use_field': True})
        # check PortNumber are converted to str
        self.assertTrue((exposure.location.dataframe['PortNumber'] == '1').all())

        # check None convert to ''
        self.assertTrue(exposure.location.dataframe['PortName'][1] == '')
        self.assertTrue(exposure.location.dataframe['AccName'][1] == '')

        # check BuildingTIV converted to float and use field case
        self.assertTrue(pd.api.types.is_numeric_dtype(exposure.location.dataframe['BuildingTIV']))

        # check case and extra space are ignored
        self.assertTrue(exposure.location.dataframe['CountryCode'][0] == 'GB')

    def test_load_oed__additional_fields(self):
        location_df = pd.DataFrame({
            'PortNumber': [1, 1],
            'PortName': ['1', None],
            'AccNumber': [1, 2],
            'AccName': [1, ''],
            'LocNumber': [1, 2],
            'COUNTRYCODE ': ['GB', 'FR'],
            'LocPerilsCovered': 'WTC',
            'buildingtiv': ['1000', '20000'],
            'ContentsTIV': [0, 0],
            'BITIV': [0, 0],
            'BIPOI': [5, 10],
            'BIPOIType': ['3', '3'],
            'loc_id': [0, 1],
            'LocCurrency': ['GBP', 'EUR']})
        # check categorical column
        location_df['PortName'] = location_df['PortName'].astype('category')

        additional_fields_config = {
            'Loc': {
                'loc_id': {'pd_dtype': 'Int64', 'pa_dtype': 'int64[pyarrow]'},
                'BIPOIType': {'pd_dtype': 'Int64', 'pa_dtype': 'int64[pyarrow]'}
            }
        }

        exposure = OedExposure(**{'location': location_df, 'use_field': True,
                                  'additional_fields': additional_fields_config
                                  })

        expected_dtype = additional_fields_config['Loc']['BIPOIType'][exposure.backend_dtype]
        assert str(exposure.location.dataframe['BIPOIType'].dtype) == expected_dtype
        assert str(exposure.location.dataframe['loc_id'].dtype) == additional_fields_config['Loc']['loc_id'][exposure.backend_dtype]

        # check reading from file
        with tempfile.TemporaryDirectory() as tmp_dir:
            loc_path = os.path.join(tmp_dir, 'location.csv')
            location_df.to_csv(loc_path, index=False)

            exposure = OedExposure(**{'location': loc_path, 'use_field': True,
                                      'additional_fields': additional_fields_config})
            expected_dtype = additional_fields_config['Loc']['BIPOIType'][exposure.backend_dtype]
            assert str(exposure.location.dataframe['BIPOIType'].dtype) == expected_dtype
            assert str(exposure.location.dataframe['loc_id'].dtype) == additional_fields_config['Loc']['loc_id'][exposure.backend_dtype]

    def test_load_oed_from_stream(self):
        with open(self.tmp_dir_path / 'SourceLocOEDPiWind.csv', 'rb') as loc_file, \
                open(self.tmp_dir_path / 'SourceAccOEDPiWind.parquet', 'rb') as acc_file:
            config = {'location': loc_file,
                      'account': {'oed_info': acc_file, 'format': 'parquet'},
                      'use_field': True
                      }
            exposure = OedExposure(**config)
            # check csv stream is read
            location = exposure.location.dataframe
            self.assertTrue(isinstance(location, pd.DataFrame))

    def test_parquet_and_csv_return_same_df(self):
        with ExitStack() as stack:
            # read_parquet needs stream with seek method which urllib.request.urlopen doesn't have
            configs_from_file = {}
            configs_from_stream = {}
            for extension in ['csv', 'parquet']:
                configs_from_file[extension] = {'use_field': True}
                configs_from_stream[extension] = {'use_field': True}
                for oed_type, oed_name in OED_TYPE_TO_NAME.items():
                    configs_from_file[extension][oed_name] = self.tmp_dir_path / f'Source{oed_type}OEDPiWind.{extension}'
                    configs_from_stream[extension][oed_name] = stack.enter_context(
                        open(self.tmp_dir_path / f'Source{oed_type}OEDPiWind.{extension}', 'rb'))

            exposure_csv_file = OedExposure(**configs_from_file['csv'])
            exposure_parquet_file = OedExposure(**configs_from_file['parquet'])
            exposure_csv_stream = OedExposure(**configs_from_stream['csv'])
            exposure_parquet_stream = OedExposure(**configs_from_stream['parquet'])

            pd.testing.assert_frame_equal(exposure_csv_file.location.dataframe, exposure_parquet_file.location.dataframe, check_categorical=False)
            pd.testing.assert_frame_equal(exposure_csv_file.account.dataframe, exposure_parquet_file.account.dataframe, check_categorical=False)
            pd.testing.assert_frame_equal(exposure_csv_file.ri_info.dataframe, exposure_parquet_file.ri_info.dataframe, check_categorical=False)
            pd.testing.assert_frame_equal(exposure_csv_file.ri_scope.dataframe, exposure_parquet_file.ri_scope.dataframe, check_categorical=False)

            pd.testing.assert_frame_equal(exposure_csv_file.location.dataframe, exposure_csv_stream.location.dataframe, check_categorical=False)
            pd.testing.assert_frame_equal(exposure_csv_file.account.dataframe, exposure_csv_stream.account.dataframe, check_categorical=False)
            pd.testing.assert_frame_equal(exposure_csv_file.ri_info.dataframe, exposure_csv_stream.ri_info.dataframe, check_categorical=False)
            pd.testing.assert_frame_equal(exposure_csv_file.ri_scope.dataframe, exposure_csv_stream.ri_scope.dataframe, check_categorical=False)

            pd.testing.assert_frame_equal(exposure_csv_file.location.dataframe, exposure_parquet_stream.location.dataframe, check_categorical=False)
            pd.testing.assert_frame_equal(exposure_csv_file.account.dataframe, exposure_parquet_stream.account.dataframe, check_categorical=False)
            pd.testing.assert_frame_equal(exposure_csv_file.ri_info.dataframe, exposure_parquet_stream.ri_info.dataframe, check_categorical=False)
            pd.testing.assert_frame_equal(exposure_csv_file.ri_scope.dataframe, exposure_parquet_stream.ri_scope.dataframe, check_categorical=False)

    def test_load_oed_from_stream__detect_type(self):
        with open(self.tmp_dir_path / 'SourceLocOEDPiWind.csv') as csv_loc_obj, \
                open(self.tmp_dir_path / 'SourceAccOEDPiWind.parquet', 'rb') as parquet_acc_obj:

            config = {
                'location': csv_loc_obj,
                'account': parquet_acc_obj,
                'use_field': True
            }

            exposure = OedExposure(**config)
            # check csv stream is read
            location = exposure.location.dataframe
            account = exposure.account.dataframe
            self.assertTrue(isinstance(location, pd.DataFrame))
            self.assertTrue(isinstance(account, pd.DataFrame))

    def test_load_oed_from_stream__invalid_types(self):
        with open(self.tmp_dir_path / 'SourceLocOEDPiWind.csv', 'rb') as csv_loc_file, \
                open(self.tmp_dir_path / 'SourceAccOEDPiWind.parquet', 'rb') as parquet_acc_file, \
                tempfile.TemporaryDirectory() as tmp_run_dir:

            # read_parquet needs stream with seek method which urllib.request.urlopen doesn't have
            with open(os.path.join(tmp_run_dir, 'SourceLocOEDPiWind.parquet'), 'wb') as loc_csv:
                shutil.copyfileobj(csv_loc_file, loc_csv)
            with open(os.path.join(tmp_run_dir, 'SourceAccOEDPiWind.csv'), 'wb') as acc_parquet:
                shutil.copyfileobj(parquet_acc_file, acc_parquet)

            csv_as_parquet = open(os.path.join(tmp_run_dir, 'SourceLocOEDPiWind.parquet'), 'rb')
            parquet_as_csv = open(os.path.join(tmp_run_dir, 'SourceAccOEDPiWind.csv'))
            with self.assertRaises(OdsException):
                OedExposure(**{'location': csv_as_parquet})
            with self.assertRaises(OdsException):
                OedExposure(**{'account': parquet_as_csv})

    def test_load_oed_csv_from_stream_same_as_from_filepath(self):
        """A csv stream is read with the OED schema dtypes, exactly like the same file read from its path.

        The stream read used pandas defaults, giving LocNumber '7' for '007', a blank CountryCode for 'NA'
        (Namibia) and PostalCode '1234' for '01234'.
        """
        csv_data = TEXT_CODES_LOCATION_CSV

        def uploaded_file():
            stream = io.BytesIO(csv_data.encode())
            stream.name = 'location.csv'
            stream.content_type = 'text/csv'
            return stream

        stream_types = {
            'StringIO': lambda: io.StringIO(csv_data),
            'BytesIO': lambda: io.BytesIO(csv_data.encode()),
            'uploaded file': uploaded_file,
        }
        for backend_dtype in ['pd_dtype', 'pa_dtype']:
            from_filepath = self._location_from_filepath(csv_data, backend_dtype)
            with self.subTest(backend_dtype=backend_dtype, stream_type='filepath'):
                self.assertEqual(from_filepath.loc[0, ['LocNumber', 'CountryCode', 'PostalCode', 'StreetAddress']].tolist(),
                                 ['007', 'NA', '01234', ''])
            for stream_type, make_stream in stream_types.items():
                with self.subTest(backend_dtype=backend_dtype, stream_type=stream_type):
                    from_stream = OedExposure(location=make_stream(), use_field=True,
                                              backend_dtype=backend_dtype).location.dataframe
                    pd.testing.assert_frame_equal(from_filepath, from_stream)

    def test_csv_read_params_engine_by_pandas_version(self):
        """pa_dtype reads csv with the pyarrow engine only from pandas 3.1.0, the first release that parses text columns as text.

        Before that, pandas 3.0 included, the engine infers types first and turns LocNumber '007' into '7'.
        """
        engine_by_version = {
            '2.3.3': None,
            '3.0.0': None,
            '3.0.6': None,
            '3.1.0.dev0+100.gabcdef0': None,
            '3.1.0rc0': None,
            '3.1.0': 'pyarrow',
            '3.1.2': 'pyarrow',
            '3.10.0': 'pyarrow',
            '10.0.0': 'pyarrow',
        }
        for pandas_version, engine in engine_by_version.items():
            with self.subTest(pandas_version=pandas_version), patch.object(pd, '__version__', pandas_version):
                self.assertEqual(csv_read_params('pa_dtype').get('engine'), engine)
                self.assertNotIn('engine', csv_read_params('pd_dtype'))

    @staticmethod
    def _location_from_filepath(csv_data, backend_dtype):
        """The location dataframe read from csv_data written to a file, to compare a stream read with"""
        with tempfile.TemporaryDirectory() as tmp_dir:
            loc_path = pathlib.Path(tmp_dir, 'location.csv')
            loc_path.write_text(csv_data, encoding='utf-8')
            return OedExposure(location=loc_path, use_field=True, backend_dtype=backend_dtype).location.dataframe

    def test_load_oed_from_stream_with_filter(self):
        """location_numbers filters a csv or parquet stream on the OED text value, e.g. LocNumber '007'"""
        parquet_data = io.BytesIO()
        pd.read_csv(io.StringIO(TEXT_CODES_LOCATION_CSV), dtype=str, keep_default_na=False).to_parquet(parquet_data)

        def parquet_stream():
            stream = io.BytesIO(parquet_data.getvalue())
            stream.name = 'location.parquet'
            return stream

        stream_types = {
            'csv': lambda: io.BytesIO(TEXT_CODES_LOCATION_CSV.encode()),
            'parquet': parquet_stream,
        }
        for backend_dtype in ['pd_dtype', 'pa_dtype']:
            for stream_type, make_stream in stream_types.items():
                with self.subTest(backend_dtype=backend_dtype, stream_type=stream_type):
                    location = OedExposure(location=make_stream(), location_numbers=['007'], use_field=True,
                                           backend_dtype=backend_dtype).location.dataframe
                    self.assertEqual(location[['LocNumber', 'CountryCode', 'PostalCode', 'BuildingTIV']].to_dict('records'),
                                     [{'LocNumber': '007', 'CountryCode': 'NA', 'PostalCode': '01234', 'BuildingTIV': 1000}])

    def test_load_oed_csv_from_gzip_stream(self):
        """A gzip compressed csv stream is read when read_param gives compression='gzip'"""
        for backend_dtype in ['pd_dtype', 'pa_dtype']:
            with self.subTest(backend_dtype=backend_dtype):
                gzip_stream = io.BytesIO(gzip.compress(TEXT_CODES_LOCATION_CSV.encode()))
                from_stream = OedExposure(location={'oed_info': gzip_stream, 'read_param': {'compression': 'gzip'}},
                                          use_field=True, backend_dtype=backend_dtype).location.dataframe
                pd.testing.assert_frame_equal(self._location_from_filepath(TEXT_CODES_LOCATION_CSV, backend_dtype), from_stream)

    def test_load_oed_csv_from_latin1_stream(self):
        """A latin-1 csv stream is read with the encoding given in read_param, or with the detected one under pd_dtype.

        pa_dtype only detects the encoding before pandas 3.1: from 3.1 it reads with the pyarrow engine, which raises
        a ParserError instead of the UnicodeDecodeError that starts the detection.
        """
        streets = ['Hôtel de Ville', 'Château de Versailles', "Rue de l'Église", 'Place du Marché',
                   'Boulevard Saint-Michel', 'Rue des Pyrénées', 'Allée des Tilleuls', 'Quai de la Mégisserie']
        csv_data = ('PortNumber,AccNumber,LocNumber,CountryCode,StreetAddress,LocPerilsCovered,BuildingTIV,LocCurrency\n'
                    + ''.join(f'1,{i},{i},FR,{street},WTC,1000,EUR\n' for i, street in enumerate(streets)))
        latin1_data = csv_data.encode('latin-1')
        for backend_dtype in ['pd_dtype', 'pa_dtype']:
            with self.subTest(backend_dtype=backend_dtype, encoding='read_param'):
                location = OedExposure(location={'oed_info': io.BytesIO(latin1_data), 'read_param': {'encoding': 'latin-1'}},
                                       use_field=True, backend_dtype=backend_dtype).location.dataframe
                self.assertEqual(location['StreetAddress'].tolist(), streets)
        with self.subTest(backend_dtype='pd_dtype', encoding='detected'):
            location = OedExposure(location=io.BytesIO(latin1_data), use_field=True, backend_dtype='pd_dtype').location.dataframe
            self.assertEqual(location['StreetAddress'].tolist(), streets)

    def test_load_oed_csv_from_stream_bad_numeric_value(self):
        """Text in a numeric column of a csv stream raises an OdsException that names the bad value"""
        csv_data = TEXT_CODES_LOCATION_CSV.replace(',1000,', ',abc,')
        for backend_dtype in ['pd_dtype', 'pa_dtype']:
            with self.subTest(backend_dtype=backend_dtype):
                with self.assertRaisesRegex(OdsException, 'Failed to read stream data: .*abc'):
                    OedExposure(location=io.StringIO(csv_data), use_field=True, backend_dtype=backend_dtype)

    def test_load_oed_csv_from_stream_at_current_position(self):
        """A csv stream is read from its current position, e.g. after a caller read a first line, and is left there"""
        stream_types = {
            'StringIO': io.StringIO,
            'BytesIO': lambda data: io.BytesIO(data.encode()),
        }
        for backend_dtype in ['pd_dtype', 'pa_dtype']:
            from_filepath = self._location_from_filepath(TEXT_CODES_LOCATION_CSV, backend_dtype)
            for stream_type, make_stream in stream_types.items():
                for preamble in ['', 'line read by the caller\n']:
                    with self.subTest(backend_dtype=backend_dtype, stream_type=stream_type, preamble=preamble):
                        stream = make_stream(preamble + TEXT_CODES_LOCATION_CSV)
                        stream.read(len(preamble))
                        start = stream.tell()
                        from_stream = OedExposure(location=stream, use_field=True, backend_dtype=backend_dtype).location.dataframe
                        pd.testing.assert_frame_equal(from_filepath, from_stream)
                        self.assertEqual(stream.tell(), start)

    def test_load_oed_csv_from_non_seekable_stream(self):
        """A stream that cannot seek is read like a file, with or without the OEDVersion probe reading it first"""
        for backend_dtype in ['pd_dtype', 'pa_dtype']:
            from_filepath = self._location_from_filepath(TEXT_CODES_LOCATION_CSV, backend_dtype)
            for oed_schema_info in [None, OED_VERSION]:
                with self.subTest(backend_dtype=backend_dtype, oed_schema_info=oed_schema_info):
                    stream = io.BufferedReader(NonSeekableStream(TEXT_CODES_LOCATION_CSV.encode()))
                    from_stream = OedExposure(location=stream, oed_schema_info=oed_schema_info, use_field=True,
                                              backend_dtype=backend_dtype).location.dataframe
                    pd.testing.assert_frame_equal(from_filepath, from_stream)

    def test_reporting_currency(self):
        config = {
            'location': self.tmp_dir_path / 'SourceLocOEDPiWind10Currency.csv',
            'account': self.tmp_dir_path / 'SourceAccOEDPiWind.csv',
            'ri_info': self.tmp_dir_path / 'SourceReinsInfoOEDPiWind.csv',
            'ri_scope': self.tmp_dir_path / 'SourceReinsScopeOEDPiWind.csv',
            'currency_conversion': {
                "currency_conversion_type": "DictBasedCurrencyRates",
                "source_type": "dict",
                "currency_rates": {
                    ('USD', 'GBP'): 0.85,
                    ('USD', 'EUR'): 0.952,
                    ('GBP', 'EUR'): 1.12}
            },
        }
        exposure = OedExposure(**config)
        with tempfile.TemporaryDirectory() as tmp_run_dir:

            exposure.save(tmp_run_dir, save_config=True)
            config_copy = {
                'currency_conversion': {
                    "currency_conversion_type": "DictBasedCurrencyRates",
                    "source_type": "dict",
                    "currency_rates": {('USD', 'GBP'): 0.85,
                                       ('USD', 'EUR'): 0.952,
                                       ('GBP', 'EUR'): 1.12}
                },
                'reporting_currency': 'USD',
            }
            exposure2 = OedExposure.from_dir(tmp_run_dir, **config_copy)
            exposure.reporting_currency = 'GBP'
            exposure.reporting_currency = 'USD'
            pd.testing.assert_frame_equal(exposure.location.dataframe,
                                          exposure2.location.dataframe)
            pd.testing.assert_frame_equal(exposure.account.dataframe,
                                          exposure2.account.dataframe)
            pd.testing.assert_frame_equal(exposure.ri_info.dataframe,
                                          exposure2.ri_info.dataframe)
            pd.testing.assert_frame_equal(exposure.ri_scope.dataframe,
                                          exposure2.ri_scope.dataframe)
            self.assertTrue((exposure.location.dataframe['LocCurrency'] == 'USD').all())
            # # load portfolio from folder => load the info at specific address, oed_info.json

    def test_convert_to_parquet(self):
        with tempfile.TemporaryDirectory() as tmp_run_dir:
            config = {'location': str(self.tmp_dir_path / 'SourceLocOEDPiWind.csv'),
                      'account': str(self.tmp_dir_path / 'SourceAccOEDPiWind.csv'),
                      'ri_info': str(self.tmp_dir_path / 'SourceReinsInfoOEDPiWind.csv'),
                      'ri_scope': str(self.tmp_dir_path / 'SourceReinsScopeOEDPiWind.csv'),
                      }
            with open(pathlib.Path(tmp_run_dir, 'config.json'), 'w') as config_json:
                json.dump(config, config_json)

            convert(config_json=str(pathlib.Path(tmp_run_dir, 'config.json')),
                    output_dir=pathlib.Path(tmp_run_dir, 'json'),
                    compression='parquet')
            convert(**config,
                    output_dir=pathlib.Path(tmp_run_dir, 'direct'),
                    compression='parquet')

            for folder in ['json', 'direct']:
                for oed_name in ['Loc', 'Acc', 'ReinsInfo', 'ReinsScope']:
                    self.assertTrue(
                        os.path.isfile(pathlib.Path(tmp_run_dir, folder, f'Source{oed_name}OEDPiWind.parquet')))

    def test_save_preserves_each_source_own_format(self):
        """
        Regression test: a freshly loaded OedSource should remember its own
        original file format, so a plain exposure.save(path, save_config=True)
        (no explicit compression) preserves each source's own format instead
        of always defaulting to csv, and does not force one source's format
        onto the others (ex: location as parquet + account as csv).
        """
        with tempfile.TemporaryDirectory() as tmp_run_dir:
            exposure = OedExposure(
                location=self.tmp_dir_path / 'SourceLocOEDPiWind.parquet',
                account=self.tmp_dir_path / 'SourceAccOEDPiWind.csv',
                ri_info=self.tmp_dir_path / 'SourceReinsInfoOEDPiWind.csv',
                ri_scope=self.tmp_dir_path / 'SourceReinsScopeOEDPiWind.csv',
            )

            self.assertEqual(exposure.location.current_source.get('extension'), 'parquet')
            self.assertEqual(exposure.account.current_source.get('extension'), 'csv')

            exposure.save(tmp_run_dir, version_name='raw', save_config=True)

            self.assertTrue(os.path.isfile(pathlib.Path(tmp_run_dir, 'raw_location.parquet')))
            self.assertTrue(os.path.isfile(pathlib.Path(tmp_run_dir, 'raw_account.csv')))
            self.assertFalse(os.path.isfile(pathlib.Path(tmp_run_dir, 'raw_location.csv')))
            self.assertFalse(os.path.isfile(pathlib.Path(tmp_run_dir, 'raw_account.parquet')))

    def test_validation_raise_exception(self):
        config = {'location': self.tmp_dir_path / 'SourceLocOEDPiWind10.csv',
                  'account': self.tmp_dir_path / 'SourceAccOEDPiWind.csv',
                  'ri_info': self.tmp_dir_path / 'SourceReinsInfoOEDPiWind.csv',
                  'ri_scope': self.tmp_dir_path / 'SourceReinsScopeOEDPiWind.csv',
                  }
        exposure = OedExposure(**config)

        # create invalid data
        exposure.location.dataframe.loc[0:5, ('BuildingTIV',)] = -1
        exposure.location.dataframe['LocLimitType6All'] = 0
        exposure.location.dataframe['LocLimit6All'] = 10000
        exposure.location.dataframe['CondTag'] = '1'  # check CR only apply to relevant source type
        exposure.account.dataframe.loc[1:2, ('LayerParticipation',)] = 2
        exposure.ri_info.dataframe['ReinsPeril'] = 'FOOBAR'

        with pytest.raises(OdsException) as e:
            exposure.check()
        msg = str(e.value)
        self.assertIn("column 'BuildingTIV' has values outside range.", msg)
        self.assertIn("column 'LayerParticipation' has values outside range.", msg)
        self.assertIn("ReinsPeril has invalid perils.", msg)
        self.assertIn("Conditionally required column missing", msg)
        self.assertIn("LocPeril", msg)
        self.assertNotIn("CondPriority", msg)

    def test_check_date_invalid_cases(self):
        invalid_values = [
            " 2018-01-01",   # leading space
            "2018-01-01 ",   # trailing space
            "2018/01/01",    # wrong separator
            "2018-1-01",     # wrong padding
            "friday 13",     # not a date
            "2018-01-32",    # invalid date
            12345,           # non-string
        ]

        for invalid_value in invalid_values:
            exposure = OedExposure(
                location=self.tmp_dir_path / 'SourceLocOEDPiWind10.csv',
                account=self.tmp_dir_path / 'SourceAccOEDPiWind.csv',
                ri_info=self.tmp_dir_path / 'SourceReinsInfoOEDPiWind.csv',
                ri_scope=self.tmp_dir_path / 'SourceReinsScopeOEDPiWind.csv',
            )

            date_cols = ['PolInceptionDate', 'PolExpiryDate']
            exposure.account.dataframe[date_cols] = exposure.account.dataframe[date_cols].astype('object')

            exposure.account.dataframe.loc[0, 'PolInceptionDate'] = str(invalid_value)
            exposure.account.dataframe.loc[0, 'PolExpiryDate'] = '2018-12-31'  # valid control value

            with self.assertRaises(OdsException) as e:
                exposure.check()
            msg = str(e.exception)
            self.assertTrue("PolInceptionDate has invalid date formats" in msg)
            self.assertFalse("PolExpiryDate has invalid date formats" in msg)

    def test_check_date_valid_cases(self):
        valid_values = [
            "2018-01-01",  # valid
            None,          # empty
            float('nan'),  # NaN
            "NaN",         # string NaN
            "NaT",         # string NaT
        ]

        for valid_value in valid_values:
            exposure = OedExposure(
                location=self.tmp_dir_path / 'SourceLocOEDPiWind10.csv',
                account=self.tmp_dir_path / 'SourceAccOEDPiWind.csv',
                ri_info=self.tmp_dir_path / 'SourceReinsInfoOEDPiWind.csv',
                ri_scope=self.tmp_dir_path / 'SourceReinsScopeOEDPiWind.csv',
            )

            date_cols = ['PolInceptionDate', 'PolExpiryDate']
            exposure.account.dataframe[date_cols] = exposure.account.dataframe[date_cols].astype('object')

            exposure.account.dataframe.loc[0, 'PolInceptionDate'] = valid_value

            try:
                exposure.check()
            except OdsException:
                self.fail(f"Valid date value {valid_value} incorrectly raised OdsException")

    # load non utf-8 file
    def test_load_non_utf8(self):
        config = {'location': str(pathlib.Path(base_test_path, 'non_utf8_loc.csv'))
                  }
        exposure = OedExposure(**config)
        self.assertTrue(exposure.location.dataframe['StreetAddress'][0] == 'Ô, Avenue des Champs-Élysées')

    def test_aliases_columns(self):
        with patch.dict(os.environ):
            os.environ.pop('ODS_SCHEMA_OVERRIDE', None)
            location_df = pd.DataFrame({
                'PortNumber': [1, 1],
                'AccNumber': [1, 2],
                'LocNumberAlias': [1, 2],
                'CountryCode': ['GB', 'FR'],
                'LocPerilsCovered': 'WTC',
                'BuildingTIV': ['1000', '20000'],
                'ContentsTIV': [0, 0],
                'LocCurrency': ['GBP', 'EUR']})
            with tempfile.TemporaryDirectory() as tmp_run_dir:
                # create a custom schema to init the test
                custom_schema_path = pathlib.Path(tmp_run_dir, 'custom_schema.json')
                with (open(OedSchema.DEFAULT_ODS_SCHEMA_PATH.format(OED_VERSION)) as default_schema_file,
                      open(custom_schema_path, 'w') as custom_schema_file):
                    default_schema = json.load(default_schema_file)
                    default_schema['input_fields']['Loc']['locnumber']['alias'] = 'LocNumberAlias'
                    json.dump(default_schema, custom_schema_file)

                exposure = OedExposure(**{
                    'location': location_df,
                    'oed_schema_info': custom_schema_path,
                    'use_field': True,
                    'check_oed': True,
                    'backend_dtype': 'pa_dtype',
                })
                pd.testing.assert_series_equal(exposure.location.dataframe['LocNumber'].astype(str),
                                               location_df['LocNumberAlias'].astype(str),
                                               check_names=False)

    def test_load_exposure_from_different_directory(self):
        """
        Check that exposure loads correctly after it has been moved to another place
        """
        config = {'location': self.tmp_dir_path / 'SourceLocOEDPiWind.csv',
                  'account': self.tmp_dir_path / 'SourceAccOEDPiWind.csv', }

        with tempfile.TemporaryDirectory() as tmp_save_dir, tempfile.TemporaryDirectory() as tmp_move_dir:
            exposure_save = OedExposure(**config)
            exposure_save.save(pathlib.Path(tmp_save_dir, 'oed'), save_config=True)

            shutil.move(str(pathlib.Path(tmp_save_dir, 'oed')), str(pathlib.Path(tmp_move_dir)))

            exposure_move = OedExposure.from_dir(pathlib.Path(tmp_move_dir, 'oed'))
            pd.testing.assert_frame_equal(exposure_save.location.dataframe, exposure_move.location.dataframe)
            pd.testing.assert_frame_equal(exposure_save.account.dataframe, exposure_move.account.dataframe)

    def test_field_required_allow_blank_are_set_to_default(self):
        original_exposure = OedExposure(**{
            'location': self.tmp_dir_path / 'SourceLocOEDPiWind.csv',
            'account': self.tmp_dir_path / 'SourceAccOEDPiWind.csv',
            'ri_info': self.tmp_dir_path / 'SourceReinsInfoOEDPiWind.csv',
            'ri_scope': self.tmp_dir_path / 'SourceReinsScopeOEDPiWind.csv',
            'use_field': True})

        original_exposure.location.dataframe = original_exposure.location.dataframe.drop(columns='ContentsTIV')
        original_exposure.location.dataframe['ContentsTIV'] = pd.NA

        original_exposure.location.dataframe['BITIV'] = pd.NA
        original_exposure.location.dataframe.loc[[1], 'BITIV'] = np.nan
        original_exposure.location.dataframe.loc[[2], 'BITIV'] = None
        original_exposure.location.dataframe.loc[[3], 'BITIV'] = pd.NaT
        original_exposure.location.dataframe.loc[[4], 'BITIV'] = ''
        original_exposure.location.dataframe.loc[[5], 'BITIV'] = ' '

        original_exposure.ri_info.dataframe = original_exposure.ri_info.dataframe.drop(columns='RiskLevel')
        original_exposure.ri_info.dataframe['RiskLevel'] = pd.NA

        with tempfile.TemporaryDirectory() as tmp_dir:
            original_exposure.save(pathlib.Path(tmp_dir, 'oed'), save_config=True)
            modified_exposure = OedExposure.from_dir(pathlib.Path(tmp_dir, 'oed'))

            assert (modified_exposure.location.dataframe['ContentsTIV'] == 0).all()  # check column is added with correct value
            assert (modified_exposure.location.dataframe['BITIV'] == 0).all()  # check default is applied
            assert (modified_exposure.ri_info.dataframe['RiskLevel'] == '').all()  # check it works for string

    def test_fill_empty(self):
        with patch.dict(os.environ):
            os.environ.pop('ODS_SCHEMA_OVERRIDE', None)
            oed_schema = OedSchema.from_oed_schema_info(None)
            test_fields = {
                'intvalue': {
                    'Input Field Name': 'IntValue',
                    'Type & Description': 'a single int column with default',
                    'Required Field': 'O',
                    'Data Type': 'int',
                    'Allow blanks?': 'YES',
                    'Default': '0',
                    'Valid value range': 'n/a',
                    'pd_dtype': 'Int32',
                    'pa_dtype': 'int32[pyarrow]',
                },
                'IntValueMultipleXX': {
                    'Input Field Name': 'IntValueMultipleXX',
                    'Type & Description': '',
                    'Required Field': 'O',
                    'Data Type': 'int',
                    'Allow blanks?': 'YES',
                    'Default': '0',
                    'Valid value range': 'n/a',
                    'pd_dtype': 'Int32',
                    'pa_dtype': 'int32[pyarrow]',
                },
                'StringValueMultipleXX': {
                    'Input Field Name': 'StringValueMultipleXX',
                    'Type & Description': '',
                    'Required Field': 'O',
                    'Data Type': 'nvarchar(50)',
                    'Allow blanks?': 'YES',
                    'Default': 'foobar',
                    'Valid value range': 'n/a',
                    'pd_dtype': 'category',
                    'pa_dtype': 'string[pyarrow]',
                }
            }

            for field_name, field_info in test_fields.items():
                oed_schema.schema['input_fields']['Loc'][field_name.lower()] = field_info

            loc_df = pd.DataFrame({
                'PortNumber': [1, 1, 1, 1],
                'AccNumber': [1, 1, 1, 1],
                'LocNumber': [1, 2, 3, 4],
                'CountryCode': ['UK', 'UK', 'UK', 'UK', ],
                'LocPerilsCovered': ['WW2', 'WTC;WSS', 'QQ1;WW2', 'WTC'],
                'BuildingTIV': ['1', '1', '1', '1'],
                'ContentsTIV': ['1', '1', '1', '1'],
                'LocCurrency': ['GBP', 'GBP', 'GBP', 'GBP'],
                'intvalue': [1, '2', '', ''],
                'IntValueMultiple1': [1, '2', '', ''],
                'StringValueMultiple01': [1, '2', '', ''],
            })
            oed = OedExposure(**{'location': loc_df, 'use_field': True, 'oed_schema_info': oed_schema})
            assert oed.location.dataframe['IntValue'].to_list() == [1, 2, 0, 0]
            assert oed.location.dataframe['IntValueMultiple1'].to_list() == [1, 2, 0, 0]
            assert oed.location.dataframe['StringValueMultiple01'].to_list() == ['1', '2', 'foobar', 'foobar']

    def test_relative_and_absolute_path(self):
        original_cwd = os.getcwd()
        try:
            with tempfile.TemporaryDirectory() as tmp_dir:
                abs_dir = pathlib.Path(tmp_dir, "abs")
                abs_dir.mkdir()
                with open(self.tmp_dir_path / 'SourceLocOEDPiWind10.csv', 'rb') as in_file, \
                        open(pathlib.Path(tmp_dir, 'SourceLocOEDPiWind10.csv'), 'wb') as out_file:
                    shutil.copyfileobj(in_file, out_file)
                with open(self.tmp_dir_path / 'SourceAccOEDPiWind.csv', 'rb') as in_file, \
                        open(pathlib.Path(abs_dir, 'SourceAccOEDPiWind.csv'), 'wb') as out_file:
                    shutil.copyfileobj(in_file, out_file)

                os.chdir(tmp_dir)
                original_exposure = OedExposure(**{
                    'location': 'SourceLocOEDPiWind10.csv',  # relative path
                    'account': str(abs_dir) + '/SourceAccOEDPiWind.csv', })   # absolute path
                original_exposure.check()
        finally:
            os.chdir(original_cwd)

    def test_relative_and_absolute_path__oed_dir(self):
        original_cwd = os.getcwd()
        try:
            with tempfile.TemporaryDirectory() as tmp_dir:
                abs_dir = pathlib.Path(tmp_dir, "abs")
                abs_dir.mkdir()
                with open(self.tmp_dir_path / 'SourceLocOEDPiWind10.csv', 'rb') as in_file, \
                        open(pathlib.Path(abs_dir, 'location.csv'), 'wb') as out_file:
                    shutil.copyfileobj(in_file, out_file)

                os.chdir(tmp_dir)
                relative_path = "./abs"
                relative_exposure = OedExposure.from_dir(relative_path)   # relative path
                relative_exposure.check()

                absolute_exposure = OedExposure.from_dir(str(abs_dir))    # absolute path
                absolute_exposure.check()
        finally:
            os.chdir(original_cwd)

    def test_NA_value_are_not_nan(self):
        with tempfile.TemporaryDirectory() as tmp_dir:
            loc_path = pathlib.Path(tmp_dir, 'location.csv')
            pd.DataFrame({
                'PortNumber': [1, 1],
                'AccNumber': [1, 2],
                'LocNumber': [1, 2],
                'CountryCode': ['NA', 'FR'],
                'LocPerilsCovered': 'WTC',
                'BuildingTIV': ['1000', '20000'],
                'ContentsTIV': [0, 0],
                'LocCurrency': ['GBP', 'EUR']}).to_csv(loc_path)
            oed = OedExposure(**{'location': loc_path})
            assert oed.location.dataframe['CountryCode'][0] == 'NA'

    def test_unknown_column_management(self):
        with tempfile.TemporaryDirectory() as tmp_dir:
            loc_path = pathlib.Path(tmp_dir, 'location.csv')
            df = pd.DataFrame({
                'PortNumber': [1, 1],
                'AccNumber': [1, 2],
                'LocNumber': [1, 2],
                'CountryCode': ['NA', 'FR'],
                'LocPerilsCovered': 'WTC',
                'BuildingTIV': ['1000', '20000'],
                'ContentsTIV': [0, 0],
                'LocCurrency': ['GBP', 'EUR'],
                'ToRename': [1, 2],
                'ToDelete': [3, 4],
                'ToIgnore': [5, 6],
                'default_rename': [7, 8],
            })
            oed = OedExposure(**{'location': df})
            save_option = {
                'ToRename': UnknownColumnSaveOption.RENAME,
                'ToDelete': UnknownColumnSaveOption.DELETE,
                'ToIgnore': UnknownColumnSaveOption.IGNORE,
                'default': UnknownColumnSaveOption.RENAME,
            }

            oed.save(tmp_dir, unknown_columns=save_option)
            oed_saved = OedExposure(**{'location': loc_path})

            assert 'ToIgnore' in oed_saved.location.dataframe.columns
            assert 'FlexiLocToRename' in oed_saved.location.dataframe.columns
            assert 'ToDelete' not in oed_saved.location.dataframe.columns
            assert 'FlexiLocdefault_rename' in oed_saved.location.dataframe.columns

    def test_empty_dataframe_logged(self):
        loc_df = pd.DataFrame({
            'PortNumber': [],
            'AccNumber': [],
            'LocNumber': [],
            'CountryCode': [],
            'LocPerilsCovered': [],
            'BuildingTIV': [],
            'ContentsTIV': [],
            'LocCurrency': []})
        with self._caplog.at_level(logging.INFO):
            oed = OedExposure(**{'location': loc_df, 'use_field': True})
            oed.check()
        assert 'location ' in self._caplog.text
        assert 'is empty' in self._caplog.text

    def test_peril_filtering(self):
        """check that oed_schema.peril_filtering works correctly"""
        loc_df = pd.DataFrame({
            'PortNumber': [1, 1, 1, 1],
            'AccNumber': [1, 1, 1, 1],
            'LocNumber': [1, 2, 3, 4],
            'CountryCode': ['UK', 'UK', 'UK', 'UK', ],
            'LocPerilsCovered': ['WW2', 'WTC;WSS', 'QQ1;WW2', 'WTC'],
            'BuildingTIV': ['1', '1', '1', '1'],
            'ContentsTIV': ['1', '1', '1', '1'],
            'LocCurrency': ['1', '1', '1', '1'],
        })
        oed = OedExposure(**{'location': loc_df, 'use_field': True})
        peril_in = pd.Series(['WTC'] * 4)
        peril_out = pd.Series(['XLT'] * 4)
        assert oed.oed_schema.peril_filtering(peril_in, oed.location.dataframe['LocPerilsCovered']).all()
        assert not oed.oed_schema.peril_filtering(peril_out, oed.location.dataframe['LocPerilsCovered']).any()

    def test_to_version_with_invalid_format(self):
        oed_exposure = OedExposure(
            location=self.tmp_dir_path / "SourceLocOEDPiWind.csv",
            account=self.tmp_dir_path / "SourceAccOEDPiWind.csv",
            ri_info=self.tmp_dir_path / "SourceReinsInfoOEDPiWind.csv",
            ri_scope=self.tmp_dir_path / "SourceReinsScopeOEDPiWind.csv",
            use_field=True,
        )

        if "versioning" in oed_exposure.oed_schema.schema:
            with pytest.raises(ValueError, match="Invalid version: 3.x"):
                oed_exposure.to_version("3.x")
        else:
            assert True

    def test_versioning_fallback(self):
        oed_exposure = OedExposure(
            location=self.tmp_dir_path / "SourceLocOEDPiWind.csv",
            account=self.tmp_dir_path / "SourceAccOEDPiWind.csv",
            ri_info=self.tmp_dir_path / "SourceReinsInfoOEDPiWind.csv",
            ri_scope=self.tmp_dir_path / "SourceReinsScopeOEDPiWind.csv",
            use_field=True,
        )

        if "versioning" not in oed_exposure.oed_schema.schema:
            oed_exposure.oed_schema.schema["versioning"] = {}

        oed_exposure.oed_schema.schema["versioning"] = {
            "1.9": [
                {
                    "Category": "Occupancy",
                    "New code": 9999,
                    "Fallback": 9998
                }
            ]
        }

        # Modify the first line of exposure.location.dataframe
        oed_exposure.location.dataframe.loc[0, "OccupancyCode"] = 9999

        # Convert
        oed_exposure.to_version("1.9")

        # Assert the OccupancyCode is as expected
        assert oed_exposure.location.dataframe.loc[0, "OccupancyCode"] == 9998

    def test_versioning_fallback_not_exact(self):
        oed_exposure = OedExposure(
            location=self.tmp_dir_path / "SourceLocOEDPiWind.csv",
            account=self.tmp_dir_path / "SourceAccOEDPiWind.csv",
            ri_info=self.tmp_dir_path / "SourceReinsInfoOEDPiWind.csv",
            ri_scope=self.tmp_dir_path / "SourceReinsScopeOEDPiWind.csv",
            use_field=True,
        )

        if "versioning" not in oed_exposure.oed_schema.schema:
            oed_exposure.oed_schema.schema["versioning"] = {}

        oed_exposure.oed_schema.schema["versioning"] = {
            "1.9": [
                {
                    "Category": "Occupancy",
                    "New code": 9999,
                    "Fallback": 9998
                }
            ],
            "1.5": [
                {
                    "Category": "Occupancy",
                    "New code": 9998,
                    "Fallback": 9997
                }
            ],
            "1.1": [
                {
                    "Category": "Occupancy",
                    "New code": 9997,
                    "Fallback": 9996
                }
            ]
        }

        # Modify the first line of exposure.location.dataframe
        oed_exposure.location.dataframe.loc[0, "OccupancyCode"] = 9999

        # Convert
        oed_exposure.to_version("1.3")

        # # Assert the OccupancyCode is as expected
        assert oed_exposure.location.dataframe.loc[0, "OccupancyCode"] == 9997

    def test_versioning_higher(self):
        oed_exposure = OedExposure(
            location=self.tmp_dir_path / "SourceLocOEDPiWind.csv",
            account=self.tmp_dir_path / "SourceAccOEDPiWind.csv",
            ri_info=self.tmp_dir_path / "SourceReinsInfoOEDPiWind.csv",
            ri_scope=self.tmp_dir_path / "SourceReinsScopeOEDPiWind.csv",
            use_field=True,
        )

        if "versioning" not in oed_exposure.oed_schema.schema:
            oed_exposure.oed_schema.schema["versioning"] = {}

        oed_exposure.oed_schema.schema["versioning"] = {
            "1.9": [
                {
                    "Category": "Occupancy",
                    "New code": 9999,
                    "Fallback": 9998
                }
            ]
        }

        # Modify the first line of exposure.location.dataframe
        oed_exposure.location.dataframe.loc[0, "OccupancyCode"] = 9999

        # Convert
        oed_exposure.to_version("1.10")

        # # Assert the OccupancyCode is as expected
        assert oed_exposure.location.dataframe.loc[0, "OccupancyCode"] == 9999

    def test_versioning_lower_than_supported(self):
        oed_exposure = OedExposure(
            location=self.tmp_dir_path / "SourceLocOEDPiWind.csv",
            account=self.tmp_dir_path / "SourceAccOEDPiWind.csv",
            ri_info=self.tmp_dir_path / "SourceReinsInfoOEDPiWind.csv",
            ri_scope=self.tmp_dir_path / "SourceReinsScopeOEDPiWind.csv",
            use_field=True,
        )

        if "versioning" not in oed_exposure.oed_schema.schema:
            oed_exposure.oed_schema.schema["versioning"] = {}

        oed_exposure.oed_schema.schema["versioning"] = {
            "1.9": [
                {
                    "Category": "Occupancy",
                    "New code": 9999,
                    "Fallback": 9998
                }
            ],
            "1.5": [
                {
                    "Category": "Occupancy",
                    "New code": 9998,
                    "Fallback": 9997
                }
            ],
            "1.1": [
                {
                    "Category": "Occupancy",
                    "New code": 9997,
                    "Fallback": 9996
                }
            ]
        }

        # Modify the first line of exposure.location.dataframe
        oed_exposure.location.dataframe.loc[0, "OccupancyCode"] = 9999

        # Convert
        oed_exposure.to_version("0.8")

        # # Assert the OccupancyCode is as expected
        assert oed_exposure.location.dataframe.loc[0, "OccupancyCode"] == 9996

    def test_versioning_wrong_order(self):
        oed_exposure = OedExposure(
            location=self.tmp_dir_path / "SourceLocOEDPiWind.csv",
            account=self.tmp_dir_path / "SourceAccOEDPiWind.csv",
            ri_info=self.tmp_dir_path / "SourceReinsInfoOEDPiWind.csv",
            ri_scope=self.tmp_dir_path / "SourceReinsScopeOEDPiWind.csv",
            use_field=True,
        )

        if "versioning" not in oed_exposure.oed_schema.schema:
            oed_exposure.oed_schema.schema["versioning"] = {}

        oed_exposure.oed_schema.schema["versioning"] = {
            "1.9": [
                {
                    "Category": "Occupancy",
                    "New code": 9997,
                    "Fallback": 9995
                }
            ],
            "1.12": [
                {
                    "Category": "Occupancy",
                    "New code": 9998,
                    "Fallback": 9997
                }
            ],
            "1.1": [
                {
                    "Category": "Occupancy",
                    "New code": 9995,
                    "Fallback": 9993
                }
            ],
            "2.1": [
                {
                    "Category": "Occupancy",
                    "New code": 9990,
                    "Fallback": 9998
                }
            ]

        }

        # Modify the first line of exposure.location.dataframe
        oed_exposure.location.dataframe.loc[0, "OccupancyCode"] = 9990

        # Convert
        oed_exposure.to_version("1.8")

        # # Assert the OccupancyCode is as expected
        assert oed_exposure.location.dataframe.loc[0, "OccupancyCode"] == 9995

    def test_supported_oed_versions_calls_to_version(self):
        from unittest.mock import patch
        with patch.object(OedExposure, 'to_version') as mock_to_version:
            OedExposure(
                location=self.tmp_dir_path / "SourceLocOEDPiWind.csv",
                account=self.tmp_dir_path / "SourceAccOEDPiWind.csv",
                use_field=True,
                supported_oed_versions=["3.4.1", "4.0.0"],
            )
            mock_to_version.assert_called_once_with("4.0.0")

    def test_supported_oed_versions_disable_update(self):
        from unittest.mock import patch
        with patch.object(OedExposure, 'to_version') as mock_to_version:
            OedExposure(
                location=self.tmp_dir_path / "SourceLocOEDPiWind.csv",
                account=self.tmp_dir_path / "SourceAccOEDPiWind.csv",
                use_field=True,
                supported_oed_versions=["3.4.1", "4.0.0"],
                disable_oed_version_update=True,
            )
            mock_to_version.assert_not_called()

    def test_supported_oed_versions_invalid_version_raises(self):
        from ods_tools.oed.common import OdsException
        with self.assertRaises(OdsException):
            OedExposure(
                location=self.tmp_dir_path / "SourceLocOEDPiWind.csv",
                account=self.tmp_dir_path / "SourceAccOEDPiWind.csv",
                use_field=True,
                supported_oed_versions=["not-a-version"],
            )

    def test_probe_oedversion_from_oedsource(self):
        exposure = OedExposure(
            location=self.tmp_dir_path / "SourceLocOEDPiWind.csv",
            account=self.tmp_dir_path / "SourceAccOEDPiWind.csv",
        )

        df = exposure.location.dataframe
        df["OEDVersion"] = "4.0.0"

        oedversion = OedExposure.probe_oedversion_from_source(exposure.location)
        self.assertEqual(oedversion, "4.0.0")

    def test_probe_oedversion_from_dataframe(self):
        df = pd.read_csv(self.tmp_dir_path / "SourceLocOEDPiWind.csv",
                         dtype=str, keep_default_na=False)
        df["OEDVersion"] = "4.0.0"

        oedversion = OedExposure.probe_oedversion_from_source(df)
        self.assertEqual(oedversion, "4.0.0")

    def test_probe_oedversion_from_resolved_dict(self):
        df = pd.read_csv(self.tmp_dir_path / "SourceLocOEDPiWind.csv",
                         dtype=str, keep_default_na=False)
        df["OEDVersion"] = "4.0.0"
        with tempfile.TemporaryDirectory() as d:
            mod_csv = pathlib.Path(d, "loc.csv")
            df.to_csv(mod_csv, index=False)

            oed_info = {
                "cur_version_name": "curr",
                "sources": {
                    "curr": {
                        "source_type": "filepath",
                        "filepath": mod_csv,
                        "read_param": {},
                        "engine": pd,
                    }
                },
            }

            oedversion = OedExposure.probe_oedversion_from_source(oed_info)
            self.assertEqual(oedversion, "4.0.0")

    def test_probe_oedversion_from_csv_stream(self):
        df = pd.read_csv(self.tmp_dir_path / "SourceLocOEDPiWind.csv",
                         dtype=str, keep_default_na=False)
        df["OEDVersion"] = "4.0.0"

        buf = io.BytesIO()
        df.to_csv(buf, index=False)
        buf.seek(0)

        oedversion = OedExposure.probe_oedversion_from_source(buf)
        self.assertEqual(oedversion, "4.0.0")

    def test_probe_oedversion_from_parquet_stream(self):
        df = pd.read_csv(self.tmp_dir_path / "SourceLocOEDPiWind.csv",
                         dtype=str, keep_default_na=False)
        df["OEDVersion"] = "4.0.0"

        buf = io.BytesIO()
        buf.name = "test.parquet"
        df.to_parquet(buf, engine="pyarrow")
        buf.seek(0)

        oedversion = OedExposure.probe_oedversion_from_source(buf)
        self.assertEqual(oedversion, "4.0.0")

    def test_probe_oedversion_from_csv_path(self):
        df = pd.read_csv(self.tmp_dir_path / "SourceLocOEDPiWind.csv",
                         dtype=str, keep_default_na=False)
        df["OEDVersion"] = "4.0.0"
        with tempfile.TemporaryDirectory() as d:
            mod_csv = pathlib.Path(d, "loc.csv")
            df.to_csv(mod_csv, index=False)

            oedversion = OedExposure.probe_oedversion_from_source(mod_csv)
            self.assertEqual(oedversion, "4.0.0")

    def test_probe_oedversion_from_parquet_path(self):
        df = pd.read_csv(self.tmp_dir_path / "SourceLocOEDPiWind.csv",
                         dtype=str, keep_default_na=False)
        df["OEDVersion"] = "4.0.0"
        with tempfile.TemporaryDirectory() as d:
            mod_parquet = pathlib.Path(d, "loc.parquet")
            df.to_parquet(mod_parquet, engine="pyarrow")

            oedversion = OedExposure.probe_oedversion_from_source(mod_parquet)
            self.assertEqual(oedversion, "4.0.0")

    def test_check_oedversion_consistency_valid_val(self):
        exposure = OedExposure(
            location=self.tmp_dir_path / 'SourceLocOEDPiWind10.csv',
            account=self.tmp_dir_path / 'SourceAccOEDPiWind.csv',
            ri_info=self.tmp_dir_path / 'SourceReinsInfoOEDPiWind.csv',
            ri_scope=self.tmp_dir_path / 'SourceReinsScopeOEDPiWind.csv',
        )
        exposure.location.dataframe["OEDVersion"] = "4.0.0"
        exposure.account.dataframe["OEDVersion"] = "4.0.0"
        exposure.ri_info.dataframe["OEDVersion"] = "4.0.0"
        exposure.ri_scope.dataframe["OEDVersion"] = "4.0.0"

        try:
            exposure.check()
        except Exception as e:
            self.fail(f"test_check_oedversion_consistency_valild failed: {e}")

    def test_check_oedversion_consistency_valid_none(self):
        exposure = OedExposure(
            location=self.tmp_dir_path / 'SourceLocOEDPiWind10.csv',
            account=self.tmp_dir_path / 'SourceAccOEDPiWind.csv',
            ri_info=self.tmp_dir_path / 'SourceReinsInfoOEDPiWind.csv',
            ri_scope=self.tmp_dir_path / 'SourceReinsScopeOEDPiWind.csv',
        )
        exposure.location.dataframe["OEDVersion"] = None
        exposure.account.dataframe["OEDVersion"] = None
        exposure.ri_info.dataframe["OEDVersion"] = None
        exposure.ri_scope.dataframe["OEDVersion"] = None

        try:
            exposure.check()
        except Exception as e:
            self.fail(f"test_check_oedversion_consistency_valild failed: {e}")

    def test_check_oedversion_consistency_invalid(self):
        invalid_vals = [
            ("location", 0, np.nan),  # First value is missing
            ("location", 1, np.nan),  # Other value is missing
            ("location", 0, "2.0.1"),  # First value is different version string
            ("location", 1, "2.0.1"),  # Other value is different version string
            ("account", 1, np.nan),  # Different file has missing value
            ("account", 1, "2.0.1"),  # Different file has different version string
        ]
        for exposure_type, pos, val in invalid_vals:
            exposure = OedExposure(
                location=self.tmp_dir_path / 'SourceLocOEDPiWind10.csv',
                account=self.tmp_dir_path / 'SourceAccOEDPiWind.csv',
                ri_info=self.tmp_dir_path / 'SourceReinsInfoOEDPiWind.csv',
                ri_scope=self.tmp_dir_path / 'SourceReinsScopeOEDPiWind.csv',
            )
            OEDVersion = "4.0.0"
            exposure.location.dataframe["OEDVersion"] = OEDVersion
            exposure.account.dataframe["OEDVersion"] = OEDVersion
            exposure.ri_info.dataframe["OEDVersion"] = OEDVersion
            exposure.ri_scope.dataframe["OEDVersion"] = OEDVersion

            exposure_data = getattr(exposure, exposure_type)
            exposure_data.dataframe['OEDVersion'] = exposure_data.dataframe['OEDVersion'].astype(str)
            exposure_data.dataframe.loc[pos, 'OEDVersion'] = val

            with self.assertRaises(OdsException) as e:
                exposure.check()
            msg = str(e.exception)
            self.assertTrue("Mismatched \"OEDVersion\" value found in exposure file" in msg)
            if pos == 0:
                self.assertTrue(f"{val} != {OEDVersion} at row {pos}" in msg)
            else:
                self.assertTrue(f"{OEDVersion} != {val} at row {pos}" in msg)

    def test_check_oedversion_consistency_regex_valid(self):
        exposure = OedExposure(
            location=self.tmp_dir_path / 'SourceLocOEDPiWind10.csv',
            account=self.tmp_dir_path / 'SourceAccOEDPiWind.csv',
            ri_info=self.tmp_dir_path / 'SourceReinsInfoOEDPiWind.csv',
            ri_scope=self.tmp_dir_path / 'SourceReinsScopeOEDPiWind.csv',
        )
        exposure.location.dataframe["OEDVersion"] = "4.0.0"  # without starting v
        exposure.account.dataframe["OEDVersion"] = "v4.0.0"  # with starting v
        exposure.ri_info.dataframe["OEDVersion"] = "v4.0.0"
        exposure.ri_scope.dataframe["OEDVersion"] = "4.0.0"

        try:
            exposure.check()
        except Exception as e:
            self.fail(f"test_check_oedversion_consistency_valild failed: {e}")

    def test_check_oedversion_consistency_regex_invalid(self):
        exposure = OedExposure(
            location=self.tmp_dir_path / 'SourceLocOEDPiWind10.csv',
            account=self.tmp_dir_path / 'SourceAccOEDPiWind.csv',
            ri_info=self.tmp_dir_path / 'SourceReinsInfoOEDPiWind.csv',
            ri_scope=self.tmp_dir_path / 'SourceReinsScopeOEDPiWind.csv',
        )
        exposure.location.dataframe["OEDVersion"] = "4.0.0"
        exposure.account.dataframe["OEDVersion"] = "4.0.0"
        exposure.ri_info.dataframe["OEDVersion"] = "4.0.0"
        exposure.ri_scope.dataframe["OEDVersion"] = "4.0.0"

        exposure.location.dataframe['OEDVersion'] = exposure.location.dataframe['OEDVersion'].astype(str)
        exposure.location.dataframe.loc[0, 'OEDVersion'] = "v4"

        with self.assertRaises(OdsException) as e:
            exposure.check()
        msg = str(e.exception)
        self.assertTrue("Mismatched \"OEDVersion\" value found in exposure file" in msg)
        self.assertTrue("v4 at row 0" in msg)

    def test_check_oedversion_consistency_pa_dtype_dict_encoded(self):
        """check_oedversion_consistency must not raise TypeError when OEDVersion is dictionary-encoded."""
        exposure = OedExposure(
            location=base_url + '/SourceLocOEDPiWind10.csv',
            account=base_url + '/SourceAccOEDPiWind.csv',
            ri_info=base_url + '/SourceReinsInfoOEDPiWind.csv',
            ri_scope=base_url + '/SourceReinsScopeOEDPiWind.csv',
            backend_dtype='pa_dtype',
        )
        # Setting a constant OEDVersion ensures pa_dict_encode will dictionary-encode it.
        for src in [exposure.location, exposure.account, exposure.ri_info, exposure.ri_scope]:
            src.dataframe['OEDVersion'] = OED_VERSION
        try:
            exposure.check()
        except Exception as e:
            self.fail(f"check_oedversion_consistency raised with dict-encoded OEDVersion: {e}")

    def test_check_country_and_area_code_pa_dtype_dict_encoded(self):
        """check_country_and_area_code must not raise TypeError when CountryCode is dictionary-encoded."""
        exposure = OedExposure(
            location=base_url + '/SourceLocOEDPiWind10.csv',
            account=base_url + '/SourceAccOEDPiWind.csv',
            ri_info=base_url + '/SourceReinsInfoOEDPiWind.csv',
            ri_scope=base_url + '/SourceReinsScopeOEDPiWind.csv',
            use_field=True,
            backend_dtype='pa_dtype',
        )
        import pyarrow as pa
        cc_dtype = exposure.location.dataframe['CountryCode'].dtype
        self.assertTrue(
            isinstance(cc_dtype, pd.ArrowDtype) and pa.types.is_dictionary(cc_dtype.pyarrow_dtype),
            f"Expected CountryCode to be dict-encoded, got {cc_dtype}",
        )
        try:
            exposure.check()
        except Exception as e:
            self.fail(f"check_country_and_area_code raised with dict-encoded CountryCode: {e}")

    def test_check_conditional_requirement_pa_dtype_dict_encoded(self):
        """check_conditional_requirement must not raise TypeError when a dict-encoded string
        column with a non-n/a default appears in cr_field."""
        import pyarrow as pa
        from ods_tools.oed.common import pa_dict_encode

        with patch.dict(os.environ):
            os.environ.pop('ODS_SCHEMA_OVERRIDE', None)
            oed_schema = OedSchema.from_oed_schema_info(None)
            custom_field = {
                'Input Field Name': 'CustomStatus',
                'Type & Description': 'custom string field for test',
                'Required Field': 'O',
                'Data Type': 'nvarchar(10)',
                'Allow blanks?': 'YES',
                'Default': 'OPEN',
                'Valid value range': 'n/a',
                'pd_dtype': 'category',
                'pa_dtype': 'string[pyarrow]',
                'File Name': 'Loc',
            }
            oed_schema.schema['input_fields']['Loc']['customstatus'] = custom_field
            oed_schema.schema.setdefault('cr_field', {}).setdefault('Loc', {})['CustomStatus'] = ['CustomStatus']

            loc_df = pd.DataFrame({
                'PortNumber': ['1', '1'],
                'AccNumber': ['A1', 'A1'],
                'LocNumber': ['L1', 'L2'],
                'CountryCode': ['GB', 'GB'],
                'LocPerilsCovered': ['WTC', 'WTC'],
                'BuildingTIV': [1000.0, 2000.0],
                'ContentsTIV': [0.0, 0.0],
                'LocCurrency': ['GBP', 'GBP'],
                'CustomStatus': ['OPEN', 'OPEN'],
            })
            exposure = OedExposure(location=loc_df, use_field=True, oed_schema_info=oed_schema, backend_dtype='pa_dtype')

            encoded = pa_dict_encode(exposure.location.dataframe['CustomStatus'].astype('string[pyarrow]'))
            if encoded is not None:
                exposure.location.dataframe['CustomStatus'] = encoded

            cs_dtype = exposure.location.dataframe['CustomStatus'].dtype
            self.assertTrue(
                isinstance(cs_dtype, pd.ArrowDtype) and pa.types.is_dictionary(cs_dtype.pyarrow_dtype),
                f"Expected CustomStatus to be dict-encoded, got {cs_dtype}",
            )
            try:
                exposure.check()
            except TypeError as e:
                self.fail(f"check_conditional_requirement raised TypeError on dict-encoded string column: {e}")


class PaDictEncodeTests(TestCase):

    def setUp(self):
        from ods_tools.oed.common import pa_dict_encode
        import pyarrow as pa
        self.pa_dict_encode = pa_dict_encode
        self.pa = pa

    def _make_series(self, values, dtype='string[pyarrow]'):
        return pd.Series(pd.array(values, dtype=dtype))

    def test_low_cardinality_returns_dict_encoded(self):
        s = self._make_series(['GB', 'US', 'GB', 'FR'] * 250)
        result = self.pa_dict_encode(s)
        self.assertIsNotNone(result)
        self.assertIsInstance(result.dtype, pd.ArrowDtype)
        self.assertTrue(self.pa.types.is_dictionary(result.dtype.pyarrow_dtype))
        self.assertEqual(len(result), len(s))

    def test_int8_boundary_exactly_128_unique(self):
        values = [str(i) for i in range(128)] * 100
        s = self._make_series(values)
        result = self.pa_dict_encode(s)
        self.assertIsNotNone(result)
        self.assertEqual(result.dtype.pyarrow_dtype.index_type, self.pa.int8())

    def test_int16_boundary_129_unique(self):
        values = [str(i) for i in range(129)] * 100
        s = self._make_series(values)
        result = self.pa_dict_encode(s)
        self.assertIsNotNone(result)
        self.assertEqual(result.dtype.pyarrow_dtype.index_type, self.pa.int16())

    def test_high_cardinality_returns_none(self):
        s = self._make_series([str(i) for i in range(1000)])
        result = self.pa_dict_encode(s)
        self.assertIsNone(result)

    def test_presample_short_circuit(self):
        unique_prefix = [str(i) for i in range(2001)]
        repeated_suffix = ['X'] * 50000
        s = self._make_series(unique_prefix + repeated_suffix)
        result = self.pa_dict_encode(s)
        self.assertIsNone(result)

    def test_empty_series_encodes_without_error(self):
        s = self._make_series([], dtype='string[pyarrow]')
        result = self.pa_dict_encode(s)
        if result is not None:
            self.assertIsInstance(result.dtype, pd.ArrowDtype)
            self.assertTrue(self.pa.types.is_dictionary(result.dtype.pyarrow_dtype))
            self.assertEqual(len(result), 0)


class DemoteHighCardinalityCategoryTests(TestCase):
    """pd_dtype: string columns with more than half their values distinct are kept as plain strings"""

    def setUp(self):
        from ods_tools.oed.common import demote_high_cardinality_category
        self.demote = demote_high_cardinality_category

    @staticmethod
    def _location_df(n):
        return pd.DataFrame({
            'PortNumber': ['1'] * n,
            'AccNumber': ['1'] * n,
            'LocNumber': [str(i) for i in range(n)],             # unique per row
            'PostalCode': [f'{i // 4:05d}' for i in range(n)],   # 25% distinct, stays a category
            'CountryCode': ['GB', 'FR'] * (n // 2),
            'LocPerilsCovered': ['WTC'] * n,
            'BuildingTIV': [1000.0] * n,
            'ContentsTIV': [0.0] * n,
            'BITIV': [0.0] * n,
            'LocCurrency': ['GBP'] * n,
        })

    def test_high_cardinality_category_demoted(self):
        s = pd.Series([str(i) for i in range(3000)], dtype='category')
        result = self.demote(s)
        self.assertIsNotNone(result)
        self.assertNotIsInstance(result.dtype, pd.CategoricalDtype)
        self.assertEqual(result.tolist(), s.astype(str).tolist())

    def test_half_distinct_kept(self):
        s = pd.Series([str(i // 2) for i in range(3000)], dtype='category')
        self.assertIsNone(self.demote(s))

    def test_small_series_kept(self):
        s = pd.Series([str(i) for i in range(2000)], dtype='category')
        self.assertIsNone(self.demote(s))

    def test_non_category_ignored(self):
        s = pd.Series([str(i) for i in range(3000)])
        self.assertIsNone(self.demote(s))

    def test_head_check(self):
        from ods_tools.oed.common import head_is_mostly_distinct
        unique_head = pd.Series([str(i) for i in range(2000)] + ['x'] * 1000)
        self.assertTrue(head_is_mostly_distinct(unique_head))
        repeated_head = pd.Series(['x'] * 2000 + [str(i) for i in range(1000)])
        self.assertFalse(head_is_mostly_distinct(repeated_head))
        self.assertFalse(head_is_mostly_distinct(pd.Series([str(i) for i in range(2000)])))

    def test_repeated_head_then_unique_still_demoted(self):
        """The head check is fooled by sorted data; the exact check after the load still catches it"""
        n = 6000
        loc_df = self._location_df(n)
        loc_df['LocNumber'] = ['0'] * 2000 + [str(i) for i in range(1, n - 1999)]
        location = OedExposure(location=loc_df, use_field=True, backend_dtype='pd_dtype').location.dataframe
        self.assertNotIsInstance(location['LocNumber'].dtype, pd.CategoricalDtype)
        self.assertEqual(location['LocNumber'].tolist(), loc_df['LocNumber'].tolist())

    def test_load_parquet_with_integer_loc_number(self):
        """OasisPlatform#1508: a hook writes LocNumber as int64 parquet; reloading it must not build a category"""
        n = 3000
        loc_df = self._location_df(n)
        loc_df['LocNumber'] = np.arange(n, dtype='int64')
        with tempfile.TemporaryDirectory() as tmp_dir:
            loc_fp = os.path.join(tmp_dir, 'location.parquet')
            loc_df.to_parquet(loc_fp, index=False)
            location = OedExposure(location=loc_fp, use_field=True, backend_dtype='pd_dtype').location.dataframe
        self.assertNotIsInstance(location['LocNumber'].dtype, pd.CategoricalDtype)
        self.assertEqual(location['LocNumber'].tolist(), [str(i) for i in range(n)])
        self.assertEqual(location['PostalCode'].dtype.name, 'category')

    def test_load_csv_and_dataframe(self):
        n = 3000
        loc_df = self._location_df(n)
        with tempfile.TemporaryDirectory() as tmp_dir:
            loc_fp = os.path.join(tmp_dir, 'location.csv')
            loc_df.to_csv(loc_fp, index=False)
            for source in (loc_fp, loc_df):
                location = OedExposure(location=source, use_field=True, backend_dtype='pd_dtype').location.dataframe
                self.assertNotIsInstance(location['LocNumber'].dtype, pd.CategoricalDtype)
                self.assertEqual(location['LocNumber'].tolist(), loc_df['LocNumber'].tolist())
                for col in ['PortNumber', 'AccNumber', 'PostalCode', 'CountryCode']:
                    self.assertEqual(location[col].dtype.name, 'category', col)
                self.assertEqual(location['PostalCode'].tolist(), loc_df['PostalCode'].tolist())

    def test_slice_does_not_carry_all_values(self):
        """A slice written to parquet holds only its own LocNumber values, not the whole portfolio's"""
        import pyarrow as pa
        import pyarrow.parquet as pq
        n = 3000
        location = OedExposure(location=self._location_df(n), use_field=True, backend_dtype='pd_dtype').location.dataframe
        buf = io.BytesIO()
        location.iloc[:n // 10].to_parquet(buf, index=False)
        buf.seek(0)
        loc_number = pq.read_table(buf, columns=['LocNumber']).column('LocNumber')
        self.assertEqual(len(loc_number), n // 10)
        self.assertFalse(pa.types.is_dictionary(loc_number.type))

    def test_save_and_reload(self):
        n = 3000
        loc_df = self._location_df(n)
        exposure = OedExposure(location=loc_df, use_field=True, backend_dtype='pd_dtype')
        with tempfile.TemporaryDirectory() as tmp_dir:
            for compression in ('csv', 'parquet'):
                save_dir = os.path.join(tmp_dir, compression)
                exposure.save(save_dir, compression=compression, save_config=True)
                reloaded = OedExposure.from_config(os.path.join(save_dir, OedExposure.DEFAULT_EXPOSURE_CONFIG_NAME),
                                                   backend_dtype='pd_dtype').location.dataframe
                self.assertNotIsInstance(reloaded['LocNumber'].dtype, pd.CategoricalDtype, compression)
                self.assertEqual(reloaded['LocNumber'].tolist(), loc_df['LocNumber'].tolist(), compression)
                self.assertEqual(reloaded['PostalCode'].dtype.name, 'category', compression)


class OdsSettingsTests(TestCase):
    @pytest.fixture(autouse=True)
    def logging_fixtures(self, caplog):
        self._caplog = caplog

    @classmethod
    def setUpClass(self):
        self.tmp_dir = tempfile.TemporaryDirectory()
        self.addClassCleanup(self.tmp_dir.cleanup)

        # setup settings files
        parent_dir = pathlib.Path(self.tmp_dir.name) / 'piwind'
        parent_dir.mkdir(exist_ok=True)

        base_file_url = f'https://raw.githubusercontent.com/OasisLMF/OasisPiWind/{piwind_branch}'

        self.analysis_settings_path = self.setup_settings_path(parent_dir, base_file_url, 'analysis_settings.json')
        self.model_settings_path = self.setup_settings_path(parent_dir, base_file_url, 'meta-data/model_settings.json')

        super().setUpClass()

    @staticmethod
    def setup_settings_path(parent_dir, base_file_url, file_name):
        fpath = parent_dir / pathlib.Path(file_name).name
        file_url = f'{base_file_url}/{file_name}'

        with urllib.request.urlopen(file_url) as response, \
                open(fpath, 'wb') as out_file:
            shutil.copyfileobj(response, out_file)

        return fpath

    def test_make_analysis_settings(self):
        ods_analysis_setting = AnalysisSettingHandler.make()
        assert (ods_analysis_setting.get_schema('analysis_settings_schema') is not None)

    def test_setting_schema_analysis__is_valid(self):
        ods_analysis_setting = AnalysisSettingHandler.make()
        settings_dict = ods_analysis_setting.load(self.analysis_settings_path)
        valid, errors = ods_analysis_setting.validate(settings_dict)

        self.assertTrue(valid)
        self.assertEqual({}, errors)

    def test_setting_schema_analysis__is_invalid(self):
        ods_analysis_setting = AnalysisSettingHandler.make()
        settings_dict = ods_analysis_setting.load(self.analysis_settings_path)

        # Insert errors
        settings_dict['gul_summarie'] = settings_dict['gul_summaries']
        del settings_dict['gul_summaries']
        settings_dict['gul_output'] = "True"  # should be a bool
        settings_dict['ri_summaries'].append(settings_dict['ri_summaries'][0])   # Duplicate summary ID

        valid, errors = ods_analysis_setting.validate(settings_dict, raise_error=False)
        self.assertFalse(valid)
        expected_err = {
            'ri_summaries': ['id 1 is duplicated'],
            'analysis_settings_schema gul_output': ["'True' is not of type 'boolean'"],
            'gul_summaries missing': ['gul_output requested but gul_summaries missing']
        }
        self.assertEqual(expected_err, errors)
        with self.assertRaises(OdsException):
            ods_analysis_setting.validate(settings_dict)

    def test_setting_schema_analysis__output_missing(self):
        ods_analysis_setting = AnalysisSettingHandler.make()
        settings_dict = ods_analysis_setting.load(self.analysis_settings_path)

        settings_dict['gul_output'] = False
        settings_dict['il_output'] = False
        settings_dict['ri_output'] = False
        settings_dict['rl_output'] = False

        valid, errors = ods_analysis_setting.validate(settings_dict, raise_error=False)
        self.assertFalse(valid)

        expected_err = {
            'no output': ['no output selected, please enable at least one output']
        }

        self.assertEqual(expected_err, errors)
        with self.assertRaises(OdsException):
            ods_analysis_setting.validate(settings_dict)

    def test_setting_schema_analysis__check_output_summaries(self):
        ods_analysis_setting = AnalysisSettingHandler.make()
        settings_dict = ods_analysis_setting.load(self.analysis_settings_path)

        settings_dict['gul_output'] = False
        settings_dict['il_output'] = True
        settings_dict['ri_output'] = False

        # check missing
        if 'il_summaries' in settings_dict:
            del settings_dict['il_summaries']

        valid, errors = ods_analysis_setting.validate(settings_dict, raise_error=False)
        self.assertFalse(valid)

        expected_err = {
            'il_summaries missing': ['il_output requested but il_summaries missing']
        }

        self.assertEqual(expected_err, errors)
        with self.assertRaises(OdsException):
            ods_analysis_setting.validate(settings_dict)

        # check valid
        settings_dict['il_summaries'] = [
            {'id': 1}
        ]
        valid, errors = ods_analysis_setting.validate(settings_dict)

        self.assertTrue(valid)
        self.assertEqual({}, errors)

    def test_make_model_settings(self):
        ods_analysis_setting = ModelSettingHandler.make()
        assert (ods_analysis_setting.get_schema('model_settings_schema') is not None)

    def test_setting_schema_model__is_valid(self):
        ods_model_setting = ModelSettingHandler.make()

        settings_dict = ods_model_setting.load(self.model_settings_path)
        valid, errors = ods_model_setting.validate(settings_dict)

        self.assertTrue(valid)
        self.assertEqual({}, errors)

    def test_setting_schema_model__is_invalid(self):
        ods_model_setting = ModelSettingHandler.make()

        settings_dict = ods_model_setting.load(self.model_settings_path)

        # Insert errors
        settings_dict['unknown_key'] = 'foobar'
        settings_dict['model_setting'] = settings_dict['model_settings']
        del settings_dict['model_settings']

        valid, errors = ods_model_setting.validate(settings_dict, raise_error=False)
        self.assertFalse(valid)
        expected_err = {
            'model_settings_schema additionalProperties': ["Additional properties are not allowed ('model_setting', 'unknown_key' were unexpected)"],
            'model_settings_schema required': ["'model_settings' is a required property"]
        }
        self.assertEqual(expected_err, errors)

        with self.assertRaises(OdsException):
            ods_model_setting.validate(settings_dict)

    def test_all_analysis_options__in_valid_metrics(self):
        model_schema = ModelSettingHandler.make().get_schema('model_settings_schema')
        analysis_schema = AnalysisSettingHandler.make().get_schema('analysis_settings_schema')

        # extract model settings 'valid_metrics' options, and check both match
        global__valid_output_metrics = set(model_schema['properties']['model_settings']['properties']['valid_output_metrics']['items']['enum'])
        event_set__valid_metrics = set(model_schema['properties']['model_settings']['properties']['event_set']
                                       ['properties']['options']['items']['properties']['valid_metrics']['items']['enum'])
        self.assertEqual(global__valid_output_metrics, event_set__valid_metrics)

        # Build expected list from analysis settings schema.
        excluded_keys_list = ['id', 'ord_output', 'oed_fields', 'lec_output',
                              'return_period_file', 'parquet_format', 'eltcalc', 'pltcalc', 'leccalc', 'aalcalc']
        extra_keys_list = ['aal', 'elt', 'plt', 'lec', 'aep', 'oep', 'ept', 'psept']

        settings_output_options = {
            **analysis_schema['definitions']['output_summaries']['items']['properties'],
            **analysis_schema['definitions']['output_summaries']['items']['properties']['leccalc']['properties'],
            **analysis_schema['definitions']['output_summaries']['items']['properties']['ord_output']['properties']
        }
        expected_list = set(extra_keys_list + [k for k in settings_output_options if k not in excluded_keys_list])

        self.assertEqual(expected_list, global__valid_output_metrics)
        self.assertEqual(expected_list, event_set__valid_metrics)


def test_schema_path_info_reloads_when_the_version_lookup_raises_oserror(monkeypatch, tmp_path):
    """A schema given by its path (as ``exposure_info.json`` saves it) loads when the version lookup raises OSError.

    The path is first formatted into the default schema path as a version; on Windows the ``C:`` this puts in the
    middle of a file name raises ``OSError`` (EINVAL) rather than ``FileNotFoundError``.
    """
    schema_path = str(tmp_path / OedSchema.DEFAULT_ODS_SCHEMA_FILE.format(OED_VERSION))
    with open(schema_path, 'w') as schema_file:
        json.dump({'area': {}}, schema_file)
    as_version_path = OedSchema.DEFAULT_ODS_SCHEMA_PATH.format(schema_path)
    from_json = OedSchema.from_json.__func__

    def windows_from_json(cls, oed_json):
        if oed_json == as_version_path:
            raise OSError(22, 'Invalid argument', oed_json)
        return from_json(cls, oed_json)

    monkeypatch.setattr(OedSchema, 'from_json', classmethod(windows_from_json))

    assert OedSchema.from_oed_schema_info(schema_path).json_path == schema_path
