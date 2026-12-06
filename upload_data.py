import glob
import os
import boto3
from boto3.s3.transfer import TransferConfig
from botocore.client import Config
from botocore.exceptions import ClientError

s3 = boto3.client(
    "s3",
    endpoint_url="http://localhost:9000",
    aws_access_key_id="admin",
    aws_secret_access_key="password123",
    config=Config(signature_version="s3v4"),
    region_name="us-east-1",
)

bucket_name = "datalake"

# Tự động tạo bucket nếu chưa tồn tại
try:
  s3.head_bucket(Bucket=bucket_name)
except ClientError:
  print(f"Tao moi bucket '{bucket_name}'...")
  s3.create_bucket(Bucket=bucket_name)

# Tăng ngưỡng multipart lên 500MB để upload nguyên file
transfer_config = TransferConfig(
    multipart_threshold=500 * 1024 * 1024, max_concurrency=1
)

local_files = glob.glob("raw_local/*.csv.gz")

for file_path in local_files:
  file_name = os.path.basename(file_path)
  s3_key = f"raw/{file_name}"
  print(f"Dang upload {file_name} -> s3://{bucket_name}/{s3_key} ...")
  s3.upload_file(file_path, bucket_name, s3_key, Config=transfer_config)
  print(f"  [OK] Xong {file_name}!")

print("\n===> HOAN TAT UPLOAD TOAN BO DU LIEU LEN DATA LAKE! <===")