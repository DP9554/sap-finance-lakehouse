"""AWS Glue 5.0 / Spark 3.5 Iceberg pipeline; Glue catalog or local Hadoop catalog."""
import argparse,json,uuid
from datetime import datetime,timezone
from pyspark.sql import functions as F, Window
from pyspark.sql.types import StructType,StructField,StringType,DecimalType

KEY_DOC=['MANDT','BUKRS','BELNR','GJAHR']
KEY_LINE=KEY_DOC+['BUZEI']
SCHEMA={
 'BKPF': ['MANDT','BUKRS','BELNR','GJAHR','BLDAT','BUDAT','WAERS','BLART','CPUDT'],
 'BSEG': ['MANDT','BUKRS','BELNR','GJAHR','BUZEI','HKONT','SHKZG','DMBTR','SGTXT'],
 'SKA1': ['MANDT','KTOPL','SAKNR','TXT50','KTOKS','VALID_FROM']}

def table(catalog,layer,name): return f'{catalog}.{layer}.{name}'

def load_csv(spark,root,name):
    schema=StructType([StructField(c,StringType(),True) for c in SCHEMA[name]])
    return spark.read.option('header',True).schema(schema).csv(f'{root.rstrip("/")}/{name}.csv')

def dedup(df,keys,order):
    return df.withColumn('_rn',F.row_number().over(Window.partitionBy(*keys).orderBy(F.col(order).desc_nulls_last()))).filter('_rn=1').drop('_rn')

def ensure(spark,identifier,df):
    # Iceberg V2, required for row-level MERGE.
    spark.sql(f"CREATE TABLE IF NOT EXISTS {identifier} ({', '.join(f'{c} {t}' for c,t in df.dtypes)}) USING iceberg TBLPROPERTIES ('format-version'='2')")

def merge(spark,identifier,df,keys):
    ensure(spark,identifier,df)
    view='stage_'+uuid.uuid4().hex
    df.createOrReplaceTempView(view)
    on=' AND '.join(f't.`{k}` = s.`{k}`' for k in keys)
    columns=df.columns
    updates=', '.join(f't.`{c}` = s.`{c}`' for c in columns if c not in keys)
    cols=', '.join(f'`{c}`' for c in columns)
    vals=', '.join(f's.`{c}`' for c in columns)
    spark.sql(f'MERGE INTO {identifier} t USING {view} s ON {on} WHEN MATCHED THEN UPDATE SET {updates} WHEN NOT MATCHED THEN INSERT ({cols}) VALUES ({vals})')
    spark.catalog.dropTempView(view)

def quality(headers,lines,accounts):
    hkeys=KEY_DOC
    orphan=lines.join(headers.select(*hkeys).distinct(),hkeys,'left_anti').limit(1).count()
    bad_h=headers.filter('MANDT IS NULL OR BUKRS IS NULL OR BELNR IS NULL OR GJAHR IS NULL OR WAERS IS NULL').limit(1).count()
    bad_l=lines.filter("HKONT IS NULL OR SHKZG NOT IN ('S','H') OR DMBTR IS NULL OR DMBTR < 0").limit(1).count()
    signed=lines.withColumn('signed',F.when(F.col('SHKZG')=='S',F.col('DMBTR')).otherwise(-F.col('DMBTR')))
    unbalanced=signed.groupBy(*hkeys).agg(F.sum('signed').alias('net')).filter(F.abs('net')>F.lit(0.001)).limit(1).count()
    missing_gl=lines.join(accounts.select(F.col('MANDT'),F.col('SAKNR').alias('HKONT')).distinct(),['MANDT','HKONT'],'left_anti').limit(1).count()
    return {'nonempty':headers.limit(1).count()>0 and lines.limit(1).count()>0,
            'header_required':bad_h==0,'line_valid':bad_l==0,'no_orphans':orphan==0,
            'balanced_documents':unbalanced==0,'gl_references':missing_gl==0}

def scd2(spark,identifier,incoming):
    """Close changed current versions, then insert new versions. VALID_FROM is effective date."""
    cols=['MANDT','KTOPL','SAKNR','TXT50','KTOKS','VALID_FROM']
    src=dedup(incoming.select(*cols),['MANDT','KTOPL','SAKNR'],'VALID_FROM')
    empty=src.withColumn('VALID_TO',F.lit(None).cast('string')).withColumn('IS_CURRENT',F.lit(True))
    ensure(spark,identifier,empty)
    current=spark.table(identifier).filter('IS_CURRENT = true')
    joined=src.alias('s').join(current.alias('t'),['MANDT','KTOPL','SAKNR'],'left')
    changed=joined.filter(F.col('t.SAKNR').isNull() | (F.col('s.TXT50')!=F.col('t.TXT50')) | (F.col('s.KTOKS')!=F.col('t.KTOKS')))
    # Reject retroactive updates: avoids invalid/overlapping effective-date intervals.
    if changed.filter(F.col('t.VALID_FROM').isNotNull() & (F.col('s.VALID_FROM')<=F.col('t.VALID_FROM'))).limit(1).count():
        raise ValueError('SCD2 effective dates must increase for changed accounts')
    delta=changed.select(*[F.col('s.'+c).alias(c) for c in cols]).cache()
    delta.count()
    closing=changed.filter(F.col('t.SAKNR').isNotNull()).select(*[F.col('s.'+k).alias(k) for k in ['MANDT','KTOPL','SAKNR']],F.col('s.VALID_FROM').alias('NEW_FROM'))
    view='closing_'+uuid.uuid4().hex;closing.createOrReplaceTempView(view)
    spark.sql(f"MERGE INTO {identifier} t USING {view} s ON t.MANDT=s.MANDT AND t.KTOPL=s.KTOPL AND t.SAKNR=s.SAKNR AND t.IS_CURRENT=true WHEN MATCHED THEN UPDATE SET t.VALID_TO=s.NEW_FROM, t.IS_CURRENT=false")
    spark.catalog.dropTempView(view)
    delta.withColumn('VALID_TO',F.lit(None).cast('string')).withColumn('IS_CURRENT',F.lit(True)).writeTo(identifier).append()
    delta.unpersist()

def run(spark,source,catalog='glue_catalog',run_id=None,force_fail=False):
    run_id=run_id or uuid.uuid4().hex
    for layer in ('bronze','silver','gold','ops'):
        spark.sql(f'CREATE NAMESPACE IF NOT EXISTS {catalog}.{layer}')
    raw={n:load_csv(spark,source,n) for n in SCHEMA}
    for name,keys,order in [('BKPF',KEY_DOC,'CPUDT'),('BSEG',KEY_LINE,'BUZEI'),('SKA1',['MANDT','KTOPL','SAKNR'],'VALID_FROM')]:
        df=dedup(raw[name],keys,order).withColumn('ingest_run_id',F.lit(run_id))
        merge(spark,table(catalog,'bronze',name.lower()),df,keys)
    h=dedup(raw['BKPF'],KEY_DOC,'CPUDT')
    l=dedup(raw['BSEG'],KEY_LINE,'BUZEI').withColumn('DMBTR',F.col('DMBTR').cast(DecimalType(18,2)))
    a=dedup(raw['SKA1'],['MANDT','KTOPL','SAKNR'],'VALID_FROM')
    # Stage candidate writes in silver; gold remains untouched until validation succeeds.
    merge(spark,table(catalog,'silver','bkpf'),h,KEY_DOC)
    merge(spark,table(catalog,'silver','bseg'),l,KEY_LINE)
    checks=quality(h,l,a)
    if force_fail: checks['injected_failure']=False
    status='PASS' if all(checks.values()) else 'FAIL'
    audit=spark.createDataFrame([(run_id,datetime.now(timezone.utc).isoformat(),status,json.dumps(checks,sort_keys=True))],['run_id','audited_at','status','checks_json'])
    merge(spark,table(catalog,'ops','dq_audit'),audit,['run_id'])
    if status!='PASS': raise ValueError('DQ gate blocked publication: '+json.dumps(checks))
    scd2(spark,table(catalog,'gold','dim_gl_account'),a)
    fact=l.join(h,KEY_DOC,'inner').select(*[F.col(c) for c in KEY_LINE], 'HKONT','SHKZG','DMBTR','BUDAT','WAERS').withColumn('signed_amount',F.when(F.col('SHKZG')=='S',F.col('DMBTR')).otherwise(-F.col('DMBTR')))
    merge(spark,table(catalog,'gold','fact_gl_line'),fact,KEY_LINE)
    # Publish marker is last. Readers must select only runs with published marker.
    marker=spark.createDataFrame([(run_id,datetime.now(timezone.utc).isoformat(),'PUBLISHED')],['run_id','published_at','status'])
    merge(spark,table(catalog,'ops','publication'),marker,['run_id'])
    return checks

def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('--source',required=True);parser.add_argument('--catalog',default='glue_catalog');parser.add_argument('--run-id');parser.add_argument('--force-fail',action='store_true')
    args,_=parser.parse_known_args()
    from pyspark.sql import SparkSession
    spark=SparkSession.builder.appName('sap-ecc-iceberg-finance').getOrCreate()
    print(json.dumps(run(spark,args.source,args.catalog,args.run_id,args.force_fail)))

if __name__=='__main__':main()
