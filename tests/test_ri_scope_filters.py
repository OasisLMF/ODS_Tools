"""Location, account and portfolio filters keep the ri_scope rows that are not restricted by the filtered field."""
import io
import sys

import pandas as pd
import pytest

# WORKAROUND - this line to to force an import from the installed ods_tools package
# from `python3.xx/site-packages/ods_tools` instead of the local module
sys.path.append(sys.path.pop(0))

from ods_tools.oed import OedExposure

SCOPE_CSV = """ReinsNumber,PortNumber,AccNumber,LocNumber,CededPercent,OEDVersion
1,P1,A1,,0.1,5.0.0
2,P1,A1,L1,0.1,5.0.0
3,P1,A2,L2,0.1,5.0.0
4,P1,,,0.1,5.0.0
5,,,,0.1,5.0.0
"""


def _csv_path(tmp_path):
    path = tmp_path / 'ri_scope.csv'
    path.write_text(SCOPE_CSV)
    return path


def _parquet_path(tmp_path, **read_args):
    path = tmp_path / 'ri_scope.parquet'
    pd.read_csv(io.StringIO(SCOPE_CSV), **read_args).to_parquet(path)
    return path


SCOPE_SOURCES = {
    'csv': _csv_path,
    'parquet_null': _parquet_path,
    'parquet_empty_string': lambda tmp_path: _parquet_path(tmp_path, keep_default_na=False),
    'dataframe': lambda tmp_path: pd.read_csv(io.StringIO(SCOPE_CSV)),
    'stream': lambda tmp_path: io.StringIO(SCOPE_CSV),
}


@pytest.mark.parametrize('backend_dtype', ['pd_dtype', 'pa_dtype'])
@pytest.mark.parametrize('source', SCOPE_SOURCES)
@pytest.mark.parametrize('filters, expected', [
    ({'location_numbers': ['L1']}, [1, 2, 4, 5]),
    ({'account_numbers': ['A2']}, [3, 4, 5]),
    ({'portfolio_numbers': ['P1']}, [1, 2, 3, 4, 5]),
    ({'portfolio_numbers': ['P2']}, [5]),
    ({'location_numbers': ['L1'], 'account_numbers': ['A1']}, [1, 2, 4, 5]),
    ({'location_numbers': ['L3'], 'account_numbers': ['A3']}, [4, 5]),
])
def test_blank_scope_rows_are_kept(tmp_path, source, backend_dtype, filters, expected):
    exposure = OedExposure(ri_scope=SCOPE_SOURCES[source](tmp_path), use_field=True, backend_dtype=backend_dtype, **filters)
    assert exposure.backend_dtype == backend_dtype
    assert exposure.ri_scope.dataframe['ReinsNumber'].tolist() == expected


def test_blank_location_and_account_rows_are_still_dropped():
    location = pd.DataFrame({'PortNumber': ['1', '1'], 'AccNumber': ['A1', 'A1'], 'LocNumber': ['L1', '']})
    account = pd.DataFrame({'PortNumber': ['1', '1'], 'AccNumber': ['A1', ''], 'PolNumber': ['P1', 'P2']})
    exposure = OedExposure(location=location, account=account, use_field=True,
                           location_numbers=['L1'], account_numbers=['A1'])
    assert exposure.location.dataframe['LocNumber'].tolist() == ['L1']
    assert exposure.account.dataframe['PolNumber'].tolist() == ['P1']
