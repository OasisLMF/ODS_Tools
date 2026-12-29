from pathlib import Path
import io
import mimetypes

import logging
import pandas as pd
from oasis_data_manager.df_reader.config import get_df_reader
import numpy as np
from chardet import UniversalDetector
from packaging import version
from pandas.api.types import is_numeric_dtype

from .common import (OED_TYPE_TO_NAME, OdsException, PANDAS_COMPRESSION_MAP, PANDAS_DEFAULT_NULL_VALUES, is_relative, fill_empty,
                     UnknownColumnSaveOption, cached_property, is_empty, dtype_str_to_dtype, default_string_dtype, pd_default_string,
                     pa_dict_encode, demote_high_cardinality_category, head_is_mostly_distinct, compression_from_suffix)
from .forex import convert_currency
from .oed_schema import OedSchema

logger = logging.getLogger(__file__)


def detect_encoding(fileobj):
    """
    Given a path to a CSV of unknown encoding
    read lines to detect its encoding type

    :param filepath: Filepath to check
    :type  filepath: str

    :return: Example `{'encoding': 'ISO-8859-1', 'confidence': 0.73, 'language': ''}`
    :rtype: dict
    """
    detector = UniversalDetector()
    for line in fileobj:
        detector.feed(line)
        if detector.done:
            break
    detector.close()
    return detector.result


def detect_stream_type(stream_obj):
    """
    Given a file object try to inferr if its holding
    `csv` or `parquet` data from its attributes
    If unknown return ""

    Note: content types matching compressed formats
     'gzip', 'x-bzip2', 'zip' and 'x-bzip2'
     are assumed to be compressed csv

    Args:
        stream_obj: object with a read() method

    Returns:
        stream_type (str): 'csv' or 'parquet'
    """
    type_map = {
        'csv': [
            'csv',
            '.csv',
            'text/csv',
            'application/gzip',
            'application/x-bzip2',
            'application/zip',
            'application/x-bzip2',
        ],
        'parquet': [
            'parquet',
            '.parquet',
            'application/octet-stream',
        ]
    }
    filename = getattr(stream_obj, 'name', None)
    content_type = getattr(stream_obj, 'content_type', None)

    # detect by filename
    if isinstance(filename, str):
        extention = Path(filename).suffix.lower()
        mimetype = mimetypes.MimeTypes().guess_type(filename)[0]
        for filetype in type_map:
            # check by extention exact match
            if extention in type_map[filetype]:
                return filetype
            # check by mimetype match
            if mimetype in type_map[filetype]:
                return filetype

    # detect by content_type
    if isinstance(content_type, str):
        for filetype in type_map:
            if content_type.lower() in type_map[filetype]:
                return filetype

    # Format unknown, default to csv
    return 'csv'


def is_readable(obj):
    return hasattr(obj, 'read') and callable(getattr(obj, 'read'))


def is_seekable(stream_obj):
    """Whether stream_obj can tell() its position and seek() back to it"""
    seekable = getattr(stream_obj, 'seekable', None)
    if callable(seekable):
        return seekable()
    return callable(getattr(stream_obj, 'tell', None)) and callable(getattr(stream_obj, 'seek', None))


def as_seekable_stream(stream_obj):
    """Return stream_obj if it is seekable, otherwise an in-memory copy of what is left to read in it.

    A csv stream is read twice (header, then data) with a seek back to its start in between, and the
    OEDVersion probe reads its first rows before that, so a non-seekable stream (e.g. an HTTP response)
    is copied into a BytesIO or StringIO first. The copy keeps the `name` and `content_type` used to
    detect the stream format.

    Args:
        stream_obj: object with a read() method

    Returns:
        stream_obj itself if it is seekable, else a BytesIO or StringIO holding the rest of its content
    """
    if is_seekable(stream_obj):
        return stream_obj
    content = stream_obj.read()
    stream_copy = io.StringIO(content) if isinstance(content, str) else io.BytesIO(content)
    for attr in ('name', 'content_type'):
        if hasattr(stream_obj, attr):
            setattr(stream_copy, attr, getattr(stream_obj, attr))
    return stream_copy


def csv_read_params(backend_dtype):
    """Default read_csv parameters for an OED csv file or stream: "NA" (Namibia) is kept as a value.

    With pa_dtype, pandas' pyarrow engine is only used from pandas 3.1. Before that, 3.0 included, it
    infers each column's type and applies `dtype` afterwards, so text columns are rewritten (LocNumber
    '007' becomes '7', PostalCode '01234' becomes '1234', '1E5' becomes '100000.0'). The default C
    engine with dtype_backend='pyarrow' reads them as text. The 3.1.0 pre-releases use it too, since
    early development builds still infer first.
    """
    read_params = {'keep_default_na': False,
                   'na_values': PANDAS_DEFAULT_NULL_VALUES.difference({'NA'}),
                   }
    if backend_dtype == "pa_dtype":
        read_params['dtype_backend'] = "pyarrow"
        if version.parse(pd.__version__) >= version.parse("3.1"):
            read_params['engine'] = "pyarrow"
    return read_params


class OedSource:
    """
    Class to represent and manage oed source (location, account, ...)
    """

    def __init__(self, exposure, oed_type, cur_version_name, sources, filters=None):
        """

        Args:
            exposure (OedExposure): exposure the OED source is part of
            oed_type (str): OED type of the source
            cur_version_name (str): name of the current version
            sources (dict): all the version/source of the OED source
            filters (list): A list of functions that filter the dataframe
        """
        self.exposure = exposure
        self.oed_type = oed_type
        self.oed_name = OED_TYPE_TO_NAME[oed_type]
        self.cur_version_name = cur_version_name
        self.sources = sources
        self.loaded = False
        self.filters = filters or []

    def __str__(self):
        """
        Returns:
            string of the current version source
        """
        return str(self.sources[self.cur_version_name])

    @property
    def info(self):
        """
        information of source to be able to trace its different version and reload it if necessary
        Returns:
            info dict
        """
        return {'cur_version_name': self.cur_version_name, 'sources': self.sources}

    @classmethod
    def from_oed_info(cls, exposure, oed_type: str, oed_info, **kwargs):
        """
        Convert data in oed_info to an OedSource

        Args:
            exposure (OedExposure): Exposure the source is part of
            oed_type (str): type of oed file (Loc, Acc, ...)
            oed_info: info to create OedSource, can be:
                - str for filepath
                - dict for more complex config,
                - OedSource same object is returned
                - DataFrame no source file just oed data is path and can be saved after

        Returns:
            OedSource (or None if  oed_info is None)
        """
        if isinstance(oed_info, (str, Path)):
            return cls.from_filepath(exposure, oed_type, filepath=oed_info, **kwargs)
        elif isinstance(oed_info, dict):
            if oed_info.get('sources'):
                return cls(exposure, oed_type, filters=kwargs.get("filters", []), **oed_info)
            else:
                return cls.from_oed_info(exposure, oed_type, **oed_info, filters=kwargs.get("filters", []))
        elif isinstance(oed_info, OedSource):
            return oed_info
        elif isinstance(oed_info, pd.DataFrame):
            return cls.from_dataframe(exposure, oed_type, oed_info, filters=kwargs.get("filters", []),)
        elif oed_info is None:
            return None
        elif is_readable(oed_info):
            return cls.from_stream_obj(exposure, oed_type, stream_obj=oed_info, **kwargs)
        else:
            raise OdsException(f'{oed_info} is not a supported format to convert to OedSource')

    @classmethod
    def from_dataframe(cls, exposure, oed_type, oed_df: pd.DataFrame, filters=None):
        """
        OedSource Constructor from a pd.DataFrame
        Args:
            exposure (OedExposure): Exposure the oed source is part of
            oed_type (str): type of file (Loc, Acc, ..)
            oed_df (pd.DataFrame): DataFrame that represent the Oed Source
            filters (list): A list of functions that filter the dataframe

        Returns:
            OedSource
        """
        oed_source = cls(exposure, oed_type, 'orig', {'orig': {'source_type': 'DataFrame'}}, filters=filters)

        ods_fields = exposure.get_input_fields(oed_type)
        additional_fields = exposure.get_additional_fields(oed_type)
        column_to_field = OedSchema.column_to_field(oed_df.columns, ods_fields)
        oed_df = cls.as_oed_type(oed_df, column_to_field, exposure.backend_dtype, additional_fields=additional_fields)
        oed_df = cls.prepare_df(oed_df, column_to_field, ods_fields, exposure.backend_dtype)

        # apply the filters to the dataframe
        for fn in oed_source.filters:
            oed_df = fn(oed_df)

        if exposure.use_field:
            oed_df = OedSchema.use_field(oed_df, ods_fields)
        oed_source.dataframe = oed_df
        if oed_df.empty:
            logger.info(f'{oed_source.oed_name} {oed_source} is empty')
        oed_source.loaded = True
        return oed_source

    @classmethod
    def from_filepath(cls, exposure, oed_type, filepath, read_param=None, filters=None):
        """
        OedSource Constructor from a filepath
        Args:
            exposure (OedExposure): Exposure the oed source is part of
            oed_type (str): type of file (Loc, Acc, ..)
            filepath (str): path to the oed source file
            read_param (dict): extra parameters to use when reading the file
            filters (list): A list of functions that filter the dataframe

        Returns:
            OedSource
        """
        if read_param is None:
            read_param = {}
        source = {'source_type': 'filepath', 'filepath': filepath, 'read_param': read_param}
        extension = compression_from_suffix(filepath)
        if extension is not None:
            # record the original format so a later Exposure.save(compression=None)
            # preserves it instead of silently defaulting to csv
            source['extension'] = extension
        return cls(exposure, oed_type, 'orig', {'orig': source}, filters=filters)

    @classmethod
    def from_stream_obj(cls, exposure, oed_type, stream_obj, format=None, read_param=None, filters=None):
        """
        OedSource Constructor from a filepath
        Args:
            exposure (OedExposure): Exposure the oed source is part of
            oed_type (str): type of file (Loc, Acc, ..)
            stream_obj: object with a read() method
            filters (list): A list of functions that filter the dataframe

        Returns:
            OedSource
        """
        if read_param is None:
            read_param = {}
        oed_source = cls(exposure, oed_type, 'orig', {'orig': {'source_type': 'stream', 'format': format}}, filters=filters)
        stream_obj = as_seekable_stream(stream_obj)

        if not format:
            format = detect_stream_type(stream_obj)

        ods_fields = exposure.get_input_fields(oed_type)
        additional_fields = exposure.get_additional_fields(oed_type)
        try:
            if format == 'csv':
                oed_df = cls.read_csv(stream_obj, ods_fields, exposure.df_engine,
                                      filter=oed_source.filters,
                                      backend_dtype=exposure.backend_dtype,
                                      additional_fields=additional_fields,
                                      **{**csv_read_params(exposure.backend_dtype), **read_param})
            elif format == 'parquet':
                oed_df = pd.read_parquet(stream_obj, **read_param)
            else:
                raise OdsException(f'Unsupported stream format {format}')
        except Exception as e:
            raise OdsException(f'Failed to read stream data: {e}') from e

        if format == 'parquet':
            column_to_field = OedSchema.column_to_field(oed_df.columns, ods_fields)
            oed_df = cls.as_oed_type(oed_df, column_to_field, exposure.backend_dtype, additional_fields=additional_fields)
            oed_df = cls.prepare_df(oed_df, column_to_field, ods_fields, exposure.backend_dtype)

            # apply the filters to the dataframe
            for fn in oed_source.filters:
                oed_df = fn(oed_df)

        if exposure.use_field:
            oed_df = OedSchema.use_field(oed_df, ods_fields)

        oed_source.dataframe = oed_df
        oed_source.loaded = True
        if oed_df.empty:
            logger.info(f'{oed_source.oed_name} {oed_source} is empty')
        return oed_source

    @classmethod
    def as_oed_type(cls, oed_df, column_to_field, backend_dtype, additional_fields={}):
        for column in oed_df.columns:
            if column in column_to_field:
                _dtype = column_to_field[column][backend_dtype]
            elif column in additional_fields:
                _dtype = additional_fields[column][backend_dtype]
            else:
                _dtype = default_string_dtype[backend_dtype]
            if _dtype == default_string_dtype[backend_dtype]:
                if oed_df[column].dtype.name == 'category' and '' not in oed_df[column].dtype.categories:
                    oed_df[column] = oed_df[column].cat.add_categories('')

                if is_numeric_dtype(oed_df[column].dtype):
                    oed_df[column] = oed_df[column].map(str, na_action='ignore').astype(pd_default_string)

                try:
                    oed_df.loc[is_empty(oed_df, column), column] = ''
                except ValueError:  # error raised if oed_df[column] is readonly
                    oed_df[column] = oed_df[column].copy()
                    oed_df.loc[is_empty(oed_df, column), column] = ''
                if _dtype == 'category':  # we will need to convert to str first
                    oed_df[column] = oed_df[column].astype('str')
                    if head_is_mostly_distinct(oed_df[column]):  # e.g. a unique LocNumber: keep as text
                        continue
                if dtype_str_to_dtype[_dtype].name != oed_df[column].dtype.name:
                    oed_df[column] = oed_df[column].astype(_dtype)
            elif pd.api.types.is_numeric_dtype(_dtype):  # make sure empty string are converted to nan
                if dtype_str_to_dtype[_dtype].name != oed_df[column].dtype.name:
                    oed_df[column] = pd.to_numeric(oed_df[column], errors='coerce').astype(_dtype)
            else:  # for example for date dtype, not present at the moment in OED schema but could be in a custom one
                oed_df[column] = oed_df[column].astype(_dtype)
        return oed_df

    @classmethod
    def prepare_df(cls, df, column_to_field, ods_fields, backend_dtype="pd_dtype"):
        """
        Complete the Oed Dataframe with default valued and required column
        Args:
            df: oed dataframe
            column_to_field: dict mapping column to their field info
            ods_fields: the ods_field info for this oed source type
            backend_dtype: dtype to chose select from field_info (pd_dtype or pa_dtype)

        Returns:
            df
        """
        # set default values
        for col, field_info in column_to_field.items():
            fill_empty(df, col, OedSchema.get_default_from_ods_fields(ods_fields, field_info['Input Field Name']))

        # add required columns that allow blank values if missing
        present_field = set(field_info['Input Field Name'] for field_info in column_to_field.values())
        for field_info in ods_fields.values():
            col = field_info['Input Field Name']
            if col not in present_field:
                if field_info.get('Required Field') == 'R' and field_info.get("Allow blanks?", '').upper() == "YES":
                    if field_info[backend_dtype] == default_string_dtype[backend_dtype]:
                        df[col] = '' if field_info['Default'] == 'n/a' else field_info['Default']
                        df[col] = df[col].astype(default_string_dtype[backend_dtype])
                        if backend_dtype == 'pa_dtype':
                            encoded = pa_dict_encode(df[col])
                            if encoded is not None:
                                df[col] = encoded
                    else:
                        df[col] = np.nan
                        df[col] = df[col].astype(field_info[backend_dtype])
                        if field_info['Default'] != 'n/a':
                            df[col] = df[col].fillna(df[col].dtype.type(field_info['Default'])).astype(field_info[backend_dtype])

        # Dictionary-encode low-cardinality string columns in the pa_dtype backend,
        # recovering the memory efficiency that pd_dtype gets from pandas categories.
        if backend_dtype == 'pa_dtype':
            for col in column_to_field:
                if str(df[col].dtype) not in ('string', 'string[pyarrow]'):
                    continue
                encoded = pa_dict_encode(df[col])
                if encoded is not None:
                    df[col] = encoded

        # pd_dtype: the loaders only skip the category when a column's first rows are mostly distinct;
        # catch the high-cardinality columns that check missed (e.g. sorted data).
        elif backend_dtype == 'pd_dtype':
            for col in column_to_field:
                demoted = demote_high_cardinality_category(df[col])
                if demoted is not None:
                    df[col] = demoted
        return df

    @cached_property
    def dataframe(self):
        """Dataframe view of the OedSource, loaded once"""
        df = self.load_dataframe()
        if self.exposure.use_field:
            df = OedSchema.use_field(df, self.exposure.get_input_fields(self.oed_type))

        self.loaded = True
        if df.empty:
            logger.info(f'{self.oed_name} {self} is empty')
        return df

    @property
    def current_source(self):
        """
        current version of the oed source
        Returns:
            source dict of the current version
        """
        return self.sources[self.cur_version_name]

    def get_input_fields(self):
        """
        Returns:
            OED schema input field definition
        """
        return self.exposure.get_input_fields(self.oed_type)

    def get_column_to_field(self):
        """
        Returns:
            mapping between column in dataframe and field definition
        """
        return OedSchema.column_to_field(
            self.dataframe.columns,
            self.get_input_fields()
        )

    def load_dataframe(self, version_name=None):
        """
        load the dataframe from a version of oed source

        Args:
            version_name (str): name of the version in sources

        Returns:
            Dataframe representing the oed source (pd.DataFrame)
        """
        if version_name is None:
            version_name = self.cur_version_name
        source = self.sources[version_name]
        engine = self.sources[version_name]['engine']
        if source['source_type'] == 'filepath':
            filepath = source['filepath']
            if is_relative(filepath):
                filepath = Path(self.exposure.working_dir, filepath)
            extension = PANDAS_COMPRESSION_MAP.get(source.get('extention')) or Path(filepath).suffix

            ods_fields = self.exposure.get_input_fields(self.oed_type)
            additional_fields = self.exposure.get_additional_fields(self.oed_type)

            if extension == '.parquet':
                oed_df = get_df_reader(
                    format_filepath_engine_as_config(filepath, engine),
                    **source.get('read_param', {})
                ).filter(self.filters).as_pandas()
                column_to_field = OedSchema.column_to_field(oed_df.columns, ods_fields)
                oed_df = self.as_oed_type(oed_df, column_to_field,
                                          self.exposure.backend_dtype,
                                          additional_fields=additional_fields)
                oed_df = self.prepare_df(oed_df, column_to_field, ods_fields, self.exposure.backend_dtype)

            else:  # default we assume it is csv like
                read_params = csv_read_params(self.exposure.backend_dtype)
                read_params.update(source.get('read_param', {}))
                oed_df = self.read_csv(filepath, self.exposure.get_input_fields(self.oed_type), engine,
                                       filter=self.filters,
                                       backend_dtype=self.exposure.backend_dtype,
                                       additional_fields=additional_fields,
                                       **read_params)
        else:
            raise Exception(f"Source type {source['source_type']} is not supported")

        if self.exposure.reporting_currency:
            convert_currency(oed_df,
                             self.oed_type,
                             self.exposure.reporting_currency,
                             self.exposure.currency_conversion,
                             self.exposure.oed_schema)
        return oed_df

    def convert_currency(self):
        """
        convert currency values current of the oed source to exposure.reporting_currency
        """
        if self.loaded:
            convert_currency(self.dataframe,
                             self.oed_type,
                             self.exposure.reporting_currency,
                             self.exposure.currency_conversion,
                             self.exposure.oed_schema)

    def manage_unknown_columns(self, unknown_columns):
        if unknown_columns == UnknownColumnSaveOption.IGNORE:
            return self.dataframe
        if not isinstance(unknown_columns, dict):
            option_map = {}
            default = unknown_columns
        else:
            option_map = unknown_columns
            default = unknown_columns.get('default', UnknownColumnSaveOption.IGNORE)
        rename = {}
        drop = set()
        for column in set(self.dataframe.columns).difference(self.get_column_to_field()):
            option = option_map.get(column, default)
            if option == UnknownColumnSaveOption.IGNORE:
                continue
            elif option == UnknownColumnSaveOption.RENAME:
                rename[column] = f'Flexi{self.oed_type}{column}'
            elif option == UnknownColumnSaveOption.DELETE:
                drop.add(column)

        return self.dataframe.rename(columns=rename).drop(columns=drop)

    def save(self, version_name, source, unknown_columns=UnknownColumnSaveOption.IGNORE):
        """
        save dataframe as version_name in source
        Args:
            version_name (str): name of the version
            source: str or dict with information to save the dataframe
                str : output path
                dict : {'source_type': 'filepath' # only support for the moment
                        'extension': 'parquet' or all pandas supported extension
                        'write_param' : all args you may want to pass to the pandas writer function (to_parquet, to_csv)
            unknown_columns (UnknownColumnSaveOption or Dict):  action to take for non OED column
        """
        if isinstance(source, (str, Path)):
            source = {'source_type': 'filepath',
                      'filepath': source,
                      }
        if source['source_type'] == 'filepath':
            filepath = source['filepath']
            if is_relative(filepath):
                filepath = Path(self.exposure.working_dir, filepath)
            Path(filepath).parents[0].mkdir(parents=True, exist_ok=True)
            extension = source.get('extension') or ''.join(Path(filepath).suffixes)
            dataframe = self.manage_unknown_columns(unknown_columns)
            if extension == 'parquet':
                dataframe.to_parquet(filepath, **source.get('write_param', {}))
            else:
                write_param = {'index': False}
                write_param.update(source.get('write_param', {}))
                dataframe.to_csv(filepath, **write_param)
        else:
            raise Exception(f"Source type {source['source_type']} is not supported")
        self.cur_version_name = version_name
        self.sources[version_name] = source

    @classmethod
    def read_csv(cls, filepath_or_buffer, ods_fields, df_engine=pd, filter=None, backend_dtype='pd_dtype',
                 additional_fields={}, **kwargs):
        """
        the function read_csv will load a csv file as a DataFrame
        with all the columns converted to the correct dtype and having the correct default.
        it will also try to save space by converting string dtype into categories
        By default, it uses pandas to create the DataFrame. In that case you will need to have pandas installed.
        You can use other options such as Dask or modin using the parameter df_engine.
        Args:
            filepath_or_buffer (str, stream): str, path object or file-like object with seek method
            ods_fields (dict): OED schema input field definition
            df_engine: engine that will convert csv to a dataframe object (default to pandas if installed)
            kwargs: extra argument that will be passed to the df_engine
        Returns:
            df_engine dataframe of the file with correct dtype and default
        Raises:
        """
        if is_readable(filepath_or_buffer):
            stream_start = filepath_or_buffer.tell()
        else:
            stream_start = None

        def read_df(df_engine, filepath_or_buffer, read_filter, **read_kwargs):
            if stream_start is not None:
                # oasis_data_manager readers cannot take a stream: they deepcopy it and need its file name
                df = pd.read_csv(filepath_or_buffer, **read_kwargs)
                for fn in read_filter or []:
                    df = fn(df)
                return df
            reader = get_df_reader(format_filepath_engine_as_config(filepath_or_buffer, df_engine), **read_kwargs)
            if read_filter is not None:
                reader = reader.filter(read_filter)
            return reader.as_pandas()

        def read_or_try_encoding_read(df_engine, filepath_or_buffer, read_filter=None, **read_kwargs):
            #  try to read, if it fails, try to detect the encoding and update the top function kwargs for future read
            try:
                return read_df(df_engine, filepath_or_buffer, read_filter, **read_kwargs)
            except UnicodeDecodeError:
                if stream_start is None:
                    with open(filepath_or_buffer, 'rb') as buffer:
                        detected_encoding = detect_encoding(buffer)['encoding']
                else:
                    filepath_or_buffer.seek(stream_start)
                    detected_encoding = detect_encoding(filepath_or_buffer)['encoding']
                    filepath_or_buffer.seek(stream_start)
                if not read_kwargs.get('encoding') and detected_encoding:
                    kwargs['encoding'] = detected_encoding
                    read_kwargs.pop('encoding', None)
                    return read_df(df_engine, filepath_or_buffer, read_filter, encoding=detected_encoding, **read_kwargs)
                else:
                    raise
            finally:
                if stream_start is not None:
                    filepath_or_buffer.seek(stream_start)

        if df_engine is None:
            raise Exception("df_engine parameter not specified, you must install pandas"
                            " or pass your DataFrame engine (modin, dask,...)")

        header_read_arg = {**kwargs, 'nrows': 0, 'index_col': False}
        if header_read_arg.get('engine') == 'pyarrow':
            header_read_arg.pop('engine')  # The 'nrows' option is not supported with the 'pyarrow' engine
        if stream_start is None and (Path(filepath_or_buffer).suffix == '.gzip' or header_read_arg.get('compression') == 'gzip'):
            # support for gzip https://stackoverflow.com/questions/60460814/pandas-read-csv-failing-on-gzipped-file-with-unicodedecodeerror-utf-8-codec-c
            with open(filepath_or_buffer, 'rb') as f:
                header_read_arg['compression'] = kwargs['compression'] = 'gzip'
                header = df_engine.read(f, **header_read_arg).columns

        else:
            header = read_or_try_encoding_read(df_engine, filepath_or_buffer, **header_read_arg).columns

        # match header column name to oed field name and prepare pd_dtype used to read the data
        _dtype = {}
        column_to_field = OedSchema.column_to_field(header, ods_fields)
        for col in header:
            if col in column_to_field:
                field_info = column_to_field[col]
                _dtype[col] = field_info[backend_dtype]
            elif col in additional_fields:
                _dtype[col] = additional_fields[col][backend_dtype]
            else:
                _dtype[col] = default_string_dtype[backend_dtype]

        # From pandas 3.1, dtype='category' infers numeric categories (pandas GH#56044), turning
        # e.g. PostalCode '01234' into 1234. Read these columns as text and categorise after.
        category_columns = [col for col, col_dtype in _dtype.items() if col_dtype == 'category']
        for col in category_columns:
            _dtype[col] = pd_default_string

        # read the oed file
        if stream_start is None and kwargs.get('compression') == 'gzip':
            with open(filepath_or_buffer, 'rb') as f:
                df = get_df_reader(
                    format_filepath_engine_as_config(filepath_or_buffer, df_engine),
                    dtype=_dtype,
                    **kwargs
                ).filter(filter).as_pandas()
        else:
            # From pandas 3.1 the header read no longer decodes the data rows, so the encoding
            # retry has to cover this read too.
            df = read_or_try_encoding_read(df_engine, filepath_or_buffer, read_filter=filter, dtype=_dtype, **kwargs)

        for col in category_columns:
            # a mostly distinct column (e.g. a unique LocNumber) stays as text: its category would save nothing
            if col in df.columns and not head_is_mostly_distinct(df[col]):
                df[col] = df[col].astype('category')

        return cls.prepare_df(df, column_to_field, ods_fields, backend_dtype)


def format_filepath_engine_as_config(filepath, df_engine):
    if isinstance(filepath, dict):
        filepath['engine'] = {'path': df_engine}
        return filepath
    if isinstance(filepath, (str, Path)) or hasattr(filepath, "read"):
        return {'filepath': filepath, 'engine': {'path': df_engine}}
    return filepath
