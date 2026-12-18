# Book Manager API: a REST API with FastAPI

A RESTful book management API built with **FastAPI**, **SQLAlchemy (async)**, **PostgreSQL**, **Redis**, **Celery** and **Kafka**, with centralized logs in the **ELK Stack**, tests with **pytest** and CI on **GitHub Actions**, fully containerized with **Docker Compose**. Hands-on project from the **EBAC Full Stack Python** course. Route and field names are in Portuguese, as the course asked.

> It starts with two commands. You don't need Python, Poetry, PostgreSQL or Redis on your machine, only Docker.

---

## About

This project simulates the back end of a bookstore, exposing CRUD endpoints to manage a book catalog. Data is stored in **PostgreSQL**, persisted through the **SQLAlchemy ORM** in async mode, and listings are sped up by a **Redis cache** layer using the cache-aside strategy.

Beyond the CRUD, the app demonstrates **background processing** with **Celery**: slow tasks are published to a queue in Redis and run by a separate worker, without blocking the HTTP response.

The app runs in ten containers orchestrated by Docker Compose: the API, the database, the cache/broker, the Celery worker, Kafka (with ZooKeeper and Kafka UI) and the ELK Stack (Elasticsearch, Logstash and Kibana), with healthchecks, startup ordering and a named volume for data persistence.

> The project grew along with the course: it started in June 2026 as an in-memory dictionary and gained a new layer with each module. Kafka, ELK and Kubernetes are here as study exercises, not as the architecture I would recommend for a CRUD of this size.

---

## Tech stack

- [Docker](https://www.docker.com/) and **Docker Compose**: containerization and orchestration
- [Python 3.14](https://www.python.org/)
- [FastAPI](https://fastapi.tiangolo.com/)
- [Uvicorn](https://www.uvicorn.org/): ASGI server
- [SQLAlchemy 2.0](https://www.sqlalchemy.org/): ORM in async mode (`AsyncSession`)
- [PostgreSQL 18](https://www.postgresql.org/) via **asyncpg**
- [Redis 8](https://redis.io/) via `redis.asyncio`: read cache and Celery broker
- [Celery 5](https://docs.celeryq.dev/): background task queue
- [Apache Kafka](https://kafka.apache.org/) (Confluent 7.9 images) via `kafka-python`: book creation events, with [Kafka UI](https://github.com/provectus/kafka-ui) to inspect topics
- [ELK Stack 8.11](https://www.elastic.co/elastic-stack): JSON logs read by Logstash, indexed in Elasticsearch and searched in Kibana
- [pytest](https://docs.pytest.org/) and `pytest-mock`: automated tests
- [GitHub Actions](https://docs.github.com/actions): CI with tests and Docker image validation
- [Kubernetes](https://kubernetes.io/) manifests (`deployment.yaml` and `service.yaml`): local cluster deployment study
- [Pydantic](https://docs.pydantic.dev/): data validation and serialization
- [python-dotenv](https://pypi.org/project/python-dotenv/): environment variables
- [Poetry](https://python-poetry.org/): dependency management
- Swagger UI (built into FastAPI): interactive docs

---

## Architecture

```
┌──────────────────────────────────────────────────────────────────┐
│                             Docker                               │
│                                                                  │
│   ┌──────────────────┐        ┌──────────────────┐               │
│   │   livros-api     │───────▶│    livros-db     │               │
│   │  FastAPI/uvicorn │        │   PostgreSQL 18  │               │
│   │      :8000       │        │      :5432       │               │
│   └────────┬─────────┘        └────────┬─────────┘               │
│            │                           │                         │
│            │ cache + queue        ┌────────┐                     │
│            ▼                      │ pgdata │                     │
│   ┌──────────────────┐            │(volume)│                     │
│   │  livros-cache    │            └────────┘                     │
│   │     Redis 8      │                                           │
│   │      :6379       │                                           │
│   └────────▲─────────┘                                           │
│            │ consumes the "livros" queue                         │
│   ┌────────┴─────────┐                                           │
│   │  livros-celery   │                                           │
│   │  Celery worker   │                                           │
│   └──────────────────┘                                           │
└────────────┼────────────────────────┼────────────────────────────┘
             ▼                        ▼
      localhost:8000            localhost:5433
       (API / Swagger)        (pgAdmin access)
```

The API reaches the database at the hostname `db` and Redis at the hostname `redis`, both on the Compose internal network. Port `5433` exists only for inspecting the database from outside (pgAdmin, DBeaver).

Redis has two jobs: caching listings and acting as Celery's broker and result backend.

The diagram shows the core of the app. The study services also start in the same Compose file: Kafka with ZooKeeper and Kafka UI (port `8080`), and Elasticsearch, Logstash and Kibana (ports `9200` and `5601`). They are described in [Events with Kafka](#events-with-kafka) and [Logs with the ELK Stack](#logs-with-the-elk-stack).

---

## Features

| Method | Endpoint             | Description                                  | Auth |
| ------ | -------------------- | -------------------------------------------- | ---- |
| GET    | `/`                  | Root route                                   | No   |
| GET    | `/health`            | App health check                             | No   |
| POST   | `/calcular/soma`     | Queues a sum in Celery                       | No   |
| POST   | `/calcular/fatorial` | Queues a factorial in Celery                 | No   |
| GET    | `/tarefas/recentes`  | Status and result of the last 50 tasks       | No   |
| GET    | `/ler`               | Lists books with pagination (cached)         | Yes  |
| POST   | `/adicionar`         | Adds a book                                  | Yes  |
| PATCH  | `/atualizar/{id}`    | Partially updates a book                     | Yes  |
| DELETE | `/deletar/{id}`      | Deletes a book by ID                         | Yes  |
| GET    | `/debug/redis`       | Inspects the cache keys and their TTLs       | Yes  |

> The book endpoints and `/debug/redis` require **HTTP Basic Auth**.

---

## Background processing with Celery

The `/calcular/*` endpoints don't run the calculation during the request. They publish a message to Redis and immediately return a `task_id`, with status `200`. The worker consumes the queue and runs the task in another process.

The tasks include a deliberate `time.sleep(3)`, to make the difference between "accepting the work" and "finishing the work" visible.

### Registering the tasks

The `Celery` object is created in `app/celery_app.py` with `include=["app.tasks"]`. Without it, the worker starts with an empty `[tasks]` list: the `@celery_app.task` decorator only registers the function when its module is actually imported, and the worker doesn't import `main.py`.

### Queue routing

The worker starts with `-Q livros`, so it only listens to the `livros` queue. By default, Celery publishes to the `celery` queue. Without explicit routing, messages would sit in Redis forever.

The `task_routes` setting makes the link, sending everything that matches `app.tasks.*` to the `livros` queue.

### Checking it

```bash
docker compose logs celery --tail 20
docker compose exec redis redis-cli LLEN livros
```

The log should show `received` and, three seconds later, `succeeded`.

---

## Caching strategy

The cache follows the **cache-aside** pattern (lazy loading): the app checks the cache first and only goes to the database when the data isn't there.

### `GET /ler` flow

1. Builds the key from the pagination parameters: `livros:page=1&limit=10`
2. Looks it up in Redis
3. **Cache hit**: returns the stored JSON without touching the database
4. **Cache miss**: queries PostgreSQL, serializes the response, stores it in Redis with `SETEX` and returns it

The key includes `page` and `limit` because each combination produces a different response. A single key for "the listing" would return the wrong page.

### Key families

| Pattern                 | Created in        | TTL  | Read in          |
| ----------------------- | ----------------- | ---- | ---------------- |
| `livros:page=X&limit=Y` | `GET /ler`        | 30 s | `GET /ler`       |
| `livro:{id}`            | `POST /adicionar` | 30 s | not read yet     |

> The **30-second** TTL is deliberately short for demonstration: it lets you watch keys expire in real time through `/debug/redis`. In a real scenario, listings use TTLs of minutes.

`/debug/redis` filters by the pattern `livro:*`, colon included. Without it, the pattern `livro*` would also match the listing keys `livros:...`, mixing both families in the response.

### Invalidation

A TTL alone isn't enough: without explicit invalidation, a newly created book could take up to 30 seconds to appear in the listing. So every successful write invalidates the cache, always **after** the `commit` (if the transaction fails, the cache is left alone).

| Operation               | Cache action                                          |
| ----------------------- | ----------------------------------------------------- |
| `POST /adicionar`       | stores `livro:{id}` and deletes every `livros:*` key  |
| `PATCH /atualizar/{id}` | deletes `livro:{id}` and every `livros:*` key         |
| `DELETE /deletar/{id}`  | deletes `livro:{id}` and every `livros:*` key         |

### Serialization

The standard library `json` module can't serialize SQLAlchemy objects. The response is built with `SchemaLivrosOrdenacaoResponse.model_validate(...)` and stored with `.model_dump_json()`, leaving serialization to Pydantic. The schemas use `ConfigDict(from_attributes=True)`, which builds the model from the ORM object's attributes.

### Fault tolerance

The Redis client is created with a 2-second `socket_connect_timeout` and `socket_timeout`. Without these limits, `redis-py` waits forever by default, which would turn a cache outage into hanging requests.

---

## Async stack

The project uses async I/O end to end, and that requires consistency across every layer:

| Layer     | Piece                                          |
| --------- | ---------------------------------------------- |
| Engine    | `create_async_engine` + the `asyncpg` driver   |
| Session   | `async_sessionmaker` and `AsyncSession`        |
| Redis     | `redis.asyncio`, with `await` on every command |
| Endpoints | `async def`                                    |

Two points that are easy to miss:

**The URL must name the driver.** `postgresql://` makes SQLAlchemy pick psycopg2, which is synchronous, and the async engine rejects it. The correct format is `postgresql+asyncpg://`.

**`session.add()` isn't async.** It only puts the object in the in-memory session. Only `commit`, `refresh`, `execute`, `flush` and `delete` take `await`.

---

## Events with Kafka

Every time a book is created successfully, the API publishes an event to the `livros_eventos` topic:

```json
{"acao": "criar", "livro": {"nome": "...", "autor": "...", "ano": 1954, "sinopse": "..."}}
```

The producer (`app/kafka_producer.py`) is created on demand at the first publish and serializes the event as JSON. Kafka runs with ZooKeeper, and Kafka UI is at `http://localhost:8080` to browse topics and messages.

---

## Logs with the ELK Stack

Logging is configured in `logging.yaml` and writes to two places: the terminal, as text, and `logs/app.log`, as JSON (one line per event, via `app/log_formatter.py`). The uvicorn access log goes to the file too.

The path of a log event:

1. The API writes the JSON line to `logs/app.log`.
2. Logstash (`logstash/logstash.conf`) reads the file, splits access lines into fields (IP, method, route, status) and uses the app's time as `@timestamp`.
3. Elasticsearch keeps one index per day (`livros-logs-YYYY.MM.DD`).
4. Kibana, at `http://localhost:5601`, queries those indexes.

---

## Tests

```bash
poetry run pytest
```

| File                           | What it tests                                                    |
| ------------------------------ | ---------------------------------------------------------------- |
| `tests/test_auth.py`           | HTTP Basic authentication (right and wrong credentials)          |
| `tests/test_database.py`       | Book listing against a real PostgreSQL (`DATABASE_URL_TEST`)     |
| `tests/test_tasks.py`          | Sum and factorial functions, including a negative factorial      |
| `tests/test_tasks_celery.py`   | Running the Celery tasks                                         |
| `tests/test_tasks_endpoint.py` | `/calcular/*` endpoints with Celery mocked (`pytest-mock`)       |

---

## CI with GitHub Actions

The `.github/workflows/python-app.yml` workflow runs on every push to `main`:

1. Starts a temporary PostgreSQL as a job service.
2. Installs Python 3.14, Poetry and the dependencies.
3. Runs `pytest`.
4. Builds the Docker image, starts a container from it and checks that the API responds.
5. Removes the validation container.

---

## Kubernetes (study)

`deployment.yaml` and `service.yaml` describe the API in a local cluster: 2 replicas, a `readinessProbe` on `/docs`, CPU and memory limits and a ClusterIP Service. Variables come from a Secret created from `.env`. `script.sh` applies both files and runs `port-forward` to `localhost:8000`. The manifests only deploy the API; the database, Redis and the other services aren't in the cluster.

---

## Getting started

### Requirements

- [Docker Desktop](https://www.docker.com/products/docker-desktop/) installed and running

That's all. Python, Poetry, PostgreSQL and Redis live inside the containers.

### Step by step

**1. Clone the repository**

```bash
git clone https://github.com/ilucasoliveira/book-manager-api.git
cd book-manager-api
```

**2. Create the `.env` file from the example**

```bash
cp .env.example .env
```

Then open `.env` and fill in the values:

```env
# App connection to the database
# NOTE: the host is "db" (the Compose service name), not "localhost"
# NOTE: the "+asyncpg" driver is required, because the engine is async
DATABASE_URL=postgresql+asyncpg://postgres:YOUR_PASSWORD_HERE@db:5432/backend_book_ebac

# PostgreSQL credentials (used by the database container)
POSTGRES_USER=postgres
POSTGRES_PASSWORD=YOUR_PASSWORD_HERE
POSTGRES_DB=backend_book_ebac

# Cache and broker
# NOTE: the host is "redis" (the Compose service name), not "localhost"
REDIS_HOST=redis
REDIS_PORT=6379

# API HTTP Basic Auth credentials
MEU_USUARIO=
MINHA_SENHA=
```

> The database password appears **twice**: in `DATABASE_URL` and in `POSTGRES_PASSWORD`. Both values must match.

> Inside a container, `localhost` points to the container itself. Compose services reach each other by **service name** (`db`, `redis`). This is the most common mistake when containerizing an app that used to run directly on the machine.

> `MEU_USUARIO` and `MINHA_SENHA` are required. If they are empty, the app refuses to start and logs the reason, instead of failing later on the first request.

**3. Start the containers**

```bash
docker compose up --build
```

Wait until you see `Application startup complete` in `livros-api` and `celery@... ready` in `livros-celery`.

**4. Create the tables**

In another terminal, in the same folder:

```bash
docker compose exec app python -m app.create_table
```

> The `-m` isn't optional. The modules live inside the `app/` package and import each other by absolute path (`from app.models import Base`). Running `python app/create_table.py` would treat the file as a loose script, outside the package, and the import would fail.

> The script uses `Base.metadata.create_all()`, which **only creates missing tables**. It doesn't change existing ones. If you change the model later, run `docker compose down -v` to recreate the database from scratch, or adopt Alembic.

Done. The API is at `http://localhost:8000`.

---

## Useful commands

| Command                                                        | Description                                 |
| -------------------------------------------------------------- | ------------------------------------------- |
| `docker compose up -d`                                         | Starts in the background                    |
| `docker compose logs -f app`                                   | Follows the API logs                        |
| `docker compose logs -f celery`                                | Follows the worker logs                     |
| `docker compose down`                                          | Stops the containers (**keeps** the data)   |
| `docker compose down -v`                                       | Stops them and **deletes** the database     |
| `docker compose exec app bash`                                 | Opens a shell inside the API container      |
| `docker compose exec db psql -U postgres -d backend_book_ebac` | Opens the database with psql                |
| `docker compose exec redis redis-cli KEYS "livro*"`            | Lists the cache keys                        |
| `docker compose exec redis redis-cli LLEN livros`              | Shows the Celery queue length               |
| `docker compose ps`                                            | Shows container status                      |

The code is mounted with a bind mount and uvicorn runs with `--reload`: changes to `.py` files apply automatically, with no rebuild. Use `--build` only when you change the `Dockerfile` or `pyproject.toml`.

> The Celery worker has **no** hot reload. When you change `tasks.py` or `celery_app.py`, restart it with `docker compose restart celery`.

> Avoid keeping the project in cloud-synced folders (OneDrive, Dropbox, Google Drive). Bind mounts of those folders break the `--reload` file watcher.

---

## Accessing the database with pgAdmin

| Field    | Value                        |
| -------- | ---------------------------- |
| Host     | `localhost`                  |
| Port     | `5433`                       |
| Database | `backend_book_ebac`          |
| Username | value of `POSTGRES_USER`     |
| Password | value of `POSTGRES_PASSWORD` |

> The external port is `5433` so it doesn't clash with a local PostgreSQL install on `5432`. The app uses `5432`, because it talks to the container over the internal network and skips this mapping.

---

## Authentication

The API uses **HTTP Basic Authentication**, with credentials loaded from environment variables (nothing hard-coded) and compared with `secrets.compare_digest`, which protects against timing attacks.

The variables are validated when the module loads: if `MEU_USUARIO` or `MINHA_SENHA` is missing or empty, the app raises `RuntimeError` and doesn't start.

> HTTP Basic sends credentials in Base64, which is **not** encryption. It suits a learning project; in production it would need HTTPS and, preferably, JWT or OAuth2.

---

## Project structure

```
book-manager-api/
├── app/
│   ├── __init__.py       # marks the folder as a Python package
│   ├── main.py           # routes and endpoint logic
│   ├── auth.py           # HTTP Basic authentication
│   ├── cache.py          # async Redis client and cache helpers
│   ├── celery_app.py     # Celery instance and settings
│   ├── tasks.py          # tasks run by the worker
│   ├── database.py       # SQLAlchemy async engine and session
│   ├── models.py         # ORM model (Livro table)
│   ├── schemas.py        # Pydantic schemas (input and output validation)
│   ├── kafka_producer.py # Kafka producer (book events)
│   ├── log_formatter.py  # JSON log formatter
│   └── create_table.py   # script that creates the database tables
├── tests/                # pytest tests
├── logstash/
│   └── logstash.conf     # pipeline: app.log -> Elasticsearch
├── logs/                 # app.log, read by Logstash
├── .github/workflows/
│   └── python-app.yml    # CI: tests + image build and validation
├── logging.yaml          # logging config (terminal + JSON)
├── deployment.yaml       # Kubernetes: API Deployment (study)
├── service.yaml          # Kubernetes: ClusterIP Service (study)
├── script.sh             # applies the manifests and runs port-forward
├── Dockerfile            # app image
├── docker-compose.yml    # orchestration (app, db, redis, celery, kafka, ELK)
├── .dockerignore
├── pyproject.toml        # dependencies (Poetry)
├── poetry.lock
├── .env.example          # environment variable template (committed)
├── .env                  # real variables (not committed)
├── .gitignore
└── README.md
```

> `__init__.py` is what makes `app/` an importable package. It's what lets `from app.models import Base` and `uvicorn app.main:app` work.

---

## Interactive docs

With the containers running, open **Swagger UI**:

```
http://localhost:8000/docs
```

Click **Authorize**, enter the credentials set in `MEU_USUARIO` and `MINHA_SENHA`, and try the endpoints right from the browser.

---

## Usage examples

### Add a book

```http
POST /adicionar
Authorization: Basic <base64_username_and_password>
Content-Type: application/json

{
  "nome": "O Senhor dos Anéis",
  "autor": "J.R.R. Tolkien",
  "ano": 1954,
  "sinopse": "A jornada de Frodo para destruir o Um Anel."
}
```

The `nome` field has a `UNIQUE` constraint in the database: trying to add a duplicate title returns `409`.

### List books (paginated)

```http
GET /ler?page=1&limit=10
Authorization: Basic <base64_username_and_password>
```

Response:

```json
{
  "page": 1,
  "limit": 10,
  "total": 1,
  "total_pages": 1,
  "livros": [
    {
      "id": 1,
      "nome": "O Senhor dos Anéis",
      "autor": "J.R.R. Tolkien",
      "ano": 1954,
      "sinopse": "A jornada de Frodo para destruir o Um Anel."
    }
  ]
}
```

An empty catalog or a page past the total returns `200` with `livros: []`, not `404`.

The first call queries the database and stores the result in Redis. The following calls, within the TTL window, are served straight from the cache.

### Queue a task

```http
POST /calcular/soma?a=2&b=3
```

Immediate response:

```json
{
  "task_id": "5ceacab3-a994-4174-bcc6-f43d9cd4b430",
  "message": "Tarefa de soma enviada para execução!"
}
```

The `200` only means the message was published to the queue. The result shows up in the worker log about three seconds later.

### Inspect the cache

```http
GET /debug/redis
Authorization: Basic <base64_username_and_password>
```

The `ttl` field holds the seconds left. `-1` means a key with no expiry and `-2` a key that doesn't exist. An empty list usually means the 30-second TTL has already passed.

---

## Data model

### Livro (create)

| Field   | Type     | Required | Constraints                | Description      |
| ------- | -------- | -------- | -------------------------- | ---------------- |
| nome    | `string` | Yes      | 1 to 300, **unique**       | Book title       |
| autor   | `string` | Yes      | 1 to 200                   | Author name      |
| ano     | `int`    | Yes      | 1000 up to the current year | Publication year |
| sinopse | `string` | No       | up to 1000                 | Book summary     |

### UpdateLivro (partial update)

All the fields above become optional, allowing partial updates via `PATCH`. Fields left out of the body aren't changed, thanks to `model_dump(exclude_unset=True)`.

### Response codes

| Code  | Meaning                              |
| ----- | ------------------------------------ |
| `200` | Successful request                   |
| `201` | Book created                         |
| `204` | Book deleted (no content)            |
| `400` | Invalid pagination parameters        |
| `401` | Missing or invalid credentials       |
| `404` | Book not found (PATCH/DELETE)        |
| `409` | A book with that name already exists |
| `422` | Invalid request body                 |

---

## Known limitations

Points that were identified and deliberately left for later, since this is a learning project:

- **No lookup for a single task**: `GET /tarefas/recentes` shows the last 50, but there is no `GET /tarefas/{task_id}` for a single one yet.
- **`KEYS` instead of `SCAN`**: cache inspection and invalidation use `KEYS`, which scans the whole keyspace. Redis is single-threaded, so on large datasets this blocks the server.
- **`livro:{id}` keys with no reader**: they are stored and invalidated, but no endpoint reads them. A `GET /livro/{id}` is missing. The key is also stored from the input schema, without the `id` field.
- **A cache failure breaks the request**: if Redis is down, the endpoints return `500`, even when the database operation succeeded. Ideally the error would be logged and the request would carry on without the cache.
- **No migrations**: the schema is created with `create_all()`, which doesn't change existing tables. Alembic would solve this.
- **Partial test coverage**: tests cover authentication, listing and the Celery tasks; create, update, delete and cache are still checked by hand in Swagger.
- **Events only on create**: Kafka receives an event when a book is created, but not when it is updated or deleted.

---

## What I practiced

Built as a hands-on exercise for the **Full Stack Python** course at [EBAC](https://ebaconline.com.br/), covering:

**API and back end**

- Building REST APIs with FastAPI
- HTTP methods: `GET`, `POST`, `PATCH`, `DELETE`
- Modeling and persistence with the async **SQLAlchemy ORM** + **PostgreSQL**
- The difference between operations that need `await` and in-memory session operations
- Integrity constraints (`UNIQUE`) and handling `IntegrityError`
- Validation with **Pydantic** and `Field` constraints
- Serializing ORM objects with `ConfigDict(from_attributes=True)`
- Authentication with **HTTP Basic Auth** and `compare_digest`
- Validating configuration at startup (fail-fast)
- Dependency injection with `Depends`, and pagination
- Organizing code as a Python package with absolute imports

**Cache**

- The **cache-aside** strategy with Redis
- Designing keys per query parameter, and search patterns (`livro:*`)
- TTL expiry with `SETEX`
- Explicit invalidation after writes, placed after the `commit`
- The difference between expiry (the clock) and invalidation (the app)

**Queues and background work**

- A Celery instance with broker and backend in Redis
- Registering tasks with `include`
- Queue routing with `task_routes` and consuming with `-Q`
- The difference between accepting a task and finishing it
- Inspecting queues with `redis-cli`

**Containerization**

- A `Dockerfile` that makes use of layer caching
- Multi-container orchestration with **Docker Compose**
- Internal networking and resolving services by name
- Port mapping and resolving clashes with local services
- **Named volumes** for persistence vs. **bind mounts** for hot reload
- `healthcheck` + `depends_on` with `service_healthy` and `service_started`
- Managing secrets with `.env` and `${VARIABLE}` interpolation

---

## License

This project is for educational use and has no formal license.

## Author

Built by **Lucas de Oliveira**, Python back-end developer.

[ilucasoliveira.dev](https://ilucasoliveira.dev/en/) · [LinkedIn](https://www.linkedin.com/in/ilucasoliveira/) · [GitHub](https://github.com/ilucasoliveira)
