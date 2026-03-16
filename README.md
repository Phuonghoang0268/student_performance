# Student Success Monitoring Platform

```bash
git clone git@github.com:Phuonghoang0268/Student_Performance.git
```

## Overall architecture
<center><img src="imgs/architecture.png" width=700/><center>

```
cd pipeline
docker build -t custom-airflow -f Dockerfile.airflow .
docker build -t custom-spark -f Dockerfile.spark .
```

Start MongoDB and Neo4J:
```bash
docker compose up counseling-db graph-db -d
```

Start master:
```bash
docker compose up spark-master -d
```
Check that master is running:
```bash
docker logs spark-master | grep "I have been elected leader! New state: ALIVE"
```
Start workers:
```bash
docker compose up spark-worker-1 spark-worker-2 -d
```
Check that all nodes are running and the workers are registered with master:
```bash
docker logs spark-worker-1 | grep "Successfully registered with master spark://spark-master:7077"
docker logs spark-worker-2 | grep "Successfully registered with master spark://spark-master:7077"
```

In case of failure to register, run `compose down` then repeat previous steps:
```bash
docker compose down spark-master spark-worker-1 spark-worker-2 -v
```

### Setting up Airflow
```
mkdir -p ./data ./logs ./plugins ./config
cp ../.env .env && echo "AIRFLOW_UID=$(id -u)" >> .env
docker compose up airflow-init
```

Check that Airflow is using PostgreSQL for metadata (and not SQLite):
```
docker logs airflow-init | grep "DB: postgresql+psycopg2"
```

Start the rest of the Airflow-related services:
```
docker compose up airflow-worker airflow-scheduler airflow-dag-processor airflow-apiserver airflow-triggerer airflow-cli flower -d
```

Check that the webserver UI is up and running:
```
docker logs airflow-apiserver | grep "Application startup complete"
```

Create data folder
```
mkdir -p ./data/trusted/databases
sudo chown -R 1001:0 ./data
sudo chmod -R 775 ./data/trusted/
```

The Airflow webserver is available at localhost:8080/. Log in with username airflow and password airflow.

### Setting up connection to Spark master
In the Airflow webserver UI, go to **Admin** > **Connections**. Select **Add Connection** and add a connection to the Spark master with ID spark-default, type Spark, host spark://spark-master, and port 7077.

### Running DAGs
Either trigger the DAGs manually or wait for scheduled runs, and monitor the DAG logs.
