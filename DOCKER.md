Some rough notes on the Docker proof of concept for this pipeline.

### Start local S3

```
docker run -d --rm \                                                        
  -p 9000:9000 \   
  -p 9001:9001 \
  --name minio \
  -e "MINIO_ROOT_USER=minioadmin" \
  -e "MINIO_ROOT_PASSWORD=minioadmin" \
  minio/minio server /data --console-address ":9001"
```

### Clean

```
rm -rf results *.zip
aws s3 rm s3://test-bucket/pipeline.zip --profile local 
aws s3 rm s3://test-bucket/results.zip --profile local
```

### Build container

```
docker build -t treesort -f Dockerfile
```

### Submit

```
source env.sh
sh submit.sh
```