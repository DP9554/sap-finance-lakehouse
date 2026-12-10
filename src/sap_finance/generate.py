"""Deterministic synthetic ECC-shaped source extracts. No SAP data used."""
import argparse,csv,random
from pathlib import Path
from datetime import date,timedelta

def generate(out, documents=100, seed=42):
    if documents<1: raise ValueError('documents must be positive')
    rng=random.Random(seed); out=Path(out);out.mkdir(parents=True,exist_ok=True)
    headers=[];lines=[];accounts=[]
    for i in range(1,9):
        accounts.append(dict(MANDT='100',KTOPL='INT',SAKNR=f'{400000+i:010}',TXT50=f'Synthetic GL {i}',KTOKS='PL' if i<7 else 'BS',VALID_FROM='2025-01-01'))
    for i in range(1,documents+1):
        d=(date(2025,1,1)+timedelta(days=i%365)).isoformat()
        base=dict(MANDT='100',BUKRS='1000',BELNR=f'{i:010}',GJAHR='2025')
        headers.append(dict(**base,BLDAT=d,BUDAT=d,WAERS='USD',BLART='SA',CPUDT=d))
        amt=round(rng.uniform(10,10000),2)
        for n,side,account in ((1,'S',accounts[(i-1)%8]['SAKNR']),(2,'H',accounts[i%8]['SAKNR'])):
            lines.append(dict(**base,BUZEI=f'{n:03}',HKONT=account,SHKZG=side,DMBTR=f'{amt:.2f}',SGTXT='Synthetic journal line'))
    for name,rows in [('BKPF',headers),('BSEG',lines),('SKA1',accounts)]:
        with (out/f'{name}.csv').open('w',newline='') as f:
            writer=csv.DictWriter(f,fieldnames=list(rows[0]));writer.writeheader();writer.writerows(rows)
    return len(headers),len(lines)

if __name__=='__main__':
    a=argparse.ArgumentParser();a.add_argument('--out',default='data');a.add_argument('--documents',type=int,default=100);a.add_argument('--seed',type=int,default=42)
    args=a.parse_args();print(generate(args.out,args.documents,args.seed))
