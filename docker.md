# Docker deployment

English | [Русский](rudocs/docker.md) · [Home](README.md) · [Architecture](Architech.md)

Docker Compose runs PostgreSQL, Kafka, Spark, Airflow and the API. Images are built as stages of the shared Debian-based [Dockerfile](Dockerfile).

```text
debian-slim
 ├─ db                  PostgreSQL
 └─ python              Python and application libraries
     ├─ api             application
     └─ java            Java
         ├─ kafka       Kafka
         └─ spark       PySpark
             └─ airflow Airflow
```

## Start and operate

Docker Compose, `make` and `openssl` are required. The stack needs several gigabytes of disk space.

```bash
make up
make check
make down
```

| Service | Host address | Container address |
|---|---|---|
| Airflow | http://localhost:8080 | `airflow-api:8080` |
| Spark | http://localhost:8081 | `spark://spark-master:7077` |
| API | http://localhost:8000 | `api:8000` |
| Kafka | `localhost:29092` | `kafka:9092` |
| PostgreSQL | `localhost:5432` | `db:5432` |

Airflow uses the username `admin` and the generated `AIRFLOW_ADMIN_PASSWORD` in `.env`. Host ports can also be changed in `.env`.

| Task | Command |
|---|---|
| Container status | `docker compose ps` |
| Follow Kafka logs | `docker compose logs -f kafka` |
| SQL shell | `docker compose exec db psql -U retail -d retail` |
| Apply application changes | `make up` |
| Remove containers and persisted data | `docker compose down -v` |

The `app/` and `dags/` directories are mounted into Airflow. Database passwords are initialized on an empty volume. Changing them in `.env` after initialization also requires changing the database roles.

## Services and images

`db` hosts separate application and Airflow metadata databases. `kafka` runs a single KRaft broker. `spark-master` and `spark-worker` execute Spark jobs. `airflow-init` migrates metadata and exits, while `airflow-api`, `airflow-scheduler` and `airflow-dag-processor` run Airflow. `api` serves FastAPI and the dashboard.

The image stages share Debian, Python and Java layers. Airflow has its own virtual environment at `/opt/airflow`, while application scripts use `/opt/venv`. PySpark is included in Airflow for `spark-submit`. PostgreSQL JIT is disabled and LLVM removed to reduce image size. PostgreSQL and Kafka initialization are maintained in [docker/db.sh](docker/db.sh) and [docker/kafka.sh](docker/kafka.sh).

This is a local single-node stack. Kafka and Spark have no authentication or encryption, and host ports bind to localhost. Direct application dependencies and component versions are pinned, while Debian packages can receive newer fixes on rebuild.

To add a service, choose an appropriate Dockerfile stage, add its image and healthcheck in [compose.yaml](compose.yaml), and add a build target to `SERVICES` in the [Makefile](Makefile) when needed.
