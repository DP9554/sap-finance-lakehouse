import csv
from decimal import Decimal
import pytest
from sap_finance.domain import document_key,line_key,signed_amount,balanced,valid_header,valid_line,scd_change,interval_valid,publication_allowed
from sap_finance.generate import generate

BASE=dict(MANDT='100',BUKRS='1000',BELNR='0001',GJAHR='2025')
LINE=dict(**BASE,BUZEI='001',HKONT='400001',SHKZG='S',DMBTR='10.00')
HEADER=dict(**BASE,BLDAT='2025-01-01',BUDAT='2025-01-01',WAERS='USD')

def test_document_key(): assert document_key(BASE)==('100','1000','0001','2025')
def test_line_key(): assert line_key(LINE)==('100','1000','0001','2025','001')
def test_debit(): assert signed_amount('S','12.20')==Decimal('12.20')
def test_credit(): assert signed_amount('H','12.20')==Decimal('-12.20')
def test_invalid_side():
    with pytest.raises(ValueError): signed_amount('X',1)
def test_balance(): assert balanced([LINE,dict(LINE,BUZEI='002',SHKZG='H')])
def test_unbalance(): assert not balanced([LINE])
def test_empty_unbalanced(): assert not balanced([])
def test_header_valid(): assert valid_header(HEADER)
def test_header_missing(): assert not valid_header(dict(HEADER,WAERS=''))
def test_line_valid(): assert valid_line(LINE)
def test_line_negative(): assert not valid_line(dict(LINE,DMBTR='-1'))
def test_line_invalid_side(): assert not valid_line(dict(LINE,SHKZG='X'))
def test_scd_change_name(): assert scd_change(dict(TXT50='A',KTOKS='PL'),dict(TXT50='B',KTOKS='PL'))
def test_scd_change_type(): assert scd_change(dict(TXT50='A',KTOKS='PL'),dict(TXT50='A',KTOKS='BS'))
def test_scd_unchanged(): assert not scd_change(dict(TXT50='A',KTOKS='PL'),dict(TXT50='A',KTOKS='PL'))
def test_interval_open(): assert interval_valid('2025-01-01',None)
def test_interval_closed(): assert interval_valid('2025-01-01','2025-02-01')
def test_interval_reversed(): assert not interval_valid('2025-02-01','2025-01-01')
def test_interval_equal(): assert not interval_valid('2025-01-01','2025-01-01')
def test_gate_pass(): assert publication_allowed({'a':True,'b':True})
def test_gate_fail(): assert not publication_allowed({'a':True,'b':False})
def test_gate_empty(): assert not publication_allowed({})
def test_generator_counts(tmp_path):
    assert generate(tmp_path,5)==(5,10)
    with (tmp_path/'BSEG.csv').open() as f: assert len(list(csv.DictReader(f)))==10
def test_generator_determinism(tmp_path):
    generate(tmp_path/'a',3,7);generate(tmp_path/'b',3,7)
    assert (tmp_path/'a'/'BSEG.csv').read_bytes()==(tmp_path/'b'/'BSEG.csv').read_bytes()
