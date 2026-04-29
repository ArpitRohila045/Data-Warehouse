from minio import Minio

client = Minio("localhost:9000",
               access_key="minioadmin",
               secret_key="minioadmin123",
               secure=False
               )

for bucket in ["finvault-bronze", "finvault-silver", "finvault-gold"]:
    if not client.bucket_exists(bucket_name=bucket):
        client.make_bucket(bucket_name=bucket)
        print(f"Created Bucket: {bucket}")
    else:
        print(f"Bucket already exists: {bucket}")
    
