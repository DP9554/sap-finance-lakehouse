"""Generate a minimal Glue job update payload for an existing provisioned job."""
import json,os
bucket=os.environ['ARTIFACT_BUCKET'] if 'ARTIFACT_BUCKET' in os.environ else None
# GitHub variables are passed as environment variables in the deploy step.
if not bucket: raise SystemExit('ARTIFACT_BUCKET required')
print(json.dumps({'Command':{'Name':'glueetl','ScriptLocation':f's3://{bucket}/glue/pipeline.py','PythonVersion':'3'},'GlueVersion':'5.0'}))
