import boto3
import json
from datetime import datetime
from .config import S3_BUCKET, AWS_REGION

s3 = boto3.client('s3', region_name=AWS_REGION)

def upload_to_s3(data):
    filename = f"tweets_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
    s3.put_object(Bucket=S3_BUCKET, Key=filename, Body=json.dumps(data))
    print(f"✅ Uploaded {filename} to S3 bucket: {S3_BUCKET}")
