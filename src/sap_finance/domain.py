"""Pure finance rules shared by generation and validation."""
from decimal import Decimal
from datetime import date

def document_key(row):
    return tuple(row[k] for k in ('MANDT','BUKRS','BELNR','GJAHR'))

def line_key(row):
    return document_key(row)+(row['BUZEI'],)

def signed_amount(shkzg, amount):
    if shkzg not in ('S','H'):
        raise ValueError('SHKZG must be S or H')
    return Decimal(str(amount)) * (1 if shkzg=='S' else -1)

def balanced(lines):
    totals={}
    for line in lines:
        key=document_key(line)
        totals[key]=totals.get(key,Decimal('0'))+signed_amount(line['SHKZG'],line['DMBTR'])
    return all(v==0 for v in totals.values()) and bool(totals)

def valid_header(row):
    return all(row.get(k) for k in ('MANDT','BUKRS','BELNR','GJAHR','BLDAT','BUDAT','WAERS'))

def valid_line(row):
    return all(row.get(k) for k in ('MANDT','BUKRS','BELNR','GJAHR','BUZEI','HKONT')) and row.get('SHKZG') in ('S','H') and Decimal(str(row.get('DMBTR',0)))>=0

def scd_change(old,new):
    return any(old[k]!=new[k] for k in ('TXT50','KTOKS'))

def interval_valid(start,end):
    return end is None or date.fromisoformat(str(start)) < date.fromisoformat(str(end))

def publication_allowed(checks):
    return bool(checks) and all(checks.values())
