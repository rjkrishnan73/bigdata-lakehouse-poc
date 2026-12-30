# Local Big Data Lakehouse POC (MinIO + Apache Spark + JupyterLab)

## Infrastructure Specs
- **Guest OS:** Ubuntu Linux VM (10 GB RAM, 8 vCPUs, 70 GB Disk)
- **Containers:**
  - `minio` (`cgr.dev/chainguard/minio:latest`) — S3 API (`:9000`), Console (`:9001`)
  - `spark-jupyter` (`quay.io/jupyter/pyspark-notebook:latest`) — JupyterLab (`:8888`), Spark UI (`:4040`)

## Access Credentials & URLs
- **MinIO Console:** `http://<VM-IP>:9001` (`admin` / `password123`)
- **JupyterLab:** `http://<VM-IP>:8888/?token=bigdata`
- **Spark Web UI:** `http://<VM-IP>:4040` (active while SparkSession is running)

## Useful Commands
- Start stack: `docker compose up -d`
- Pause stack (preserves cached JARs & data): `docker compose stop`
- Resume stack: `docker compose start`
