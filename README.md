# Airflow Weather ETL 🌦️

An **Apache Airflow 3** pipeline that collects current weather for 5 Sri Lankan cities every 15 minutes and loads it into **MySQL** using an **idempotent upsert**.

This project is the orchestrated version of my notebook ETL: [sri-lanka-weather-etl](https://github.com/Sithmaka-Malawige/sri-lanka-weather-etl).

## Architecture

```mermaid
flowchart LR
    A["Open-Meteo API"] --> B["extract"]
    B -->|XCom| C["transform (pandas)"]
    C -->|XCom| D["load (MySqlHook upsert)"]
    D --> E[("MySQL: weather_db.weather_current")]
```

- Airflow runs in **Docker** (official `docker-compose.yaml`, LocalExecutor)
- MySQL runs on the **Windows host**; containers reach it via `host.docker.internal`

## Tech Stack

| Area | Tool |
|---|---|
| Orchestration | Apache Airflow 3.4.1 (TaskFlow API) |
| Containers | Docker Desktop + WSL2 |
| Processing | Python, pandas, requests |
| Storage | MySQL 8 |
| Source | Open-Meteo API (no API key needed) |

## DAG: `weather_etl`

| Task | What it does |
|---|---|
| `extract` | Calls Open-Meteo for Colombo, Kandy, Nuwara Eliya, Jaffna and Galle |
| `transform` | Renames `interval` → `interval_sec`, formats time, converts NaN to NULL |
| `load` | `INSERT ... ON DUPLICATE KEY UPDATE` into `weather_current` |

**Settings**

| Setting | Value | Why |
|---|---|---|
| `schedule` | `*/15 * * * *` | API updates current weather every 15 min |
| `catchup` | `False` | Missed runs are skipped, not back-filled |
| `max_active_runs` | `1` | One run at a time (low-spec laptop) |
| `retries` | `2` (5 min delay) | Handles temporary API or network errors |
| `execution_timeout` | 5 min per task | A stuck task fails instead of hanging |
| `dagrun_timeout` | 20 min | A stuck run cannot block the next runs |

## Data Quality and Security

- **Primary key `(city, time)`** + upsert → re-running a load never creates duplicates
- **CHECK constraints** on humidity (0–100) and rain (≥ 0)
- **Least-privilege MySQL user** `airflow_etl` with only `SELECT, INSERT, UPDATE` on `weather_db`
- **No passwords in code**: credentials live in an Airflow Connection (`mysql_weather`), encrypted with a Fernet key
- `.env` (Fernet key) and `logs/` are in `.gitignore`

## What I Learned (real issues I fixed)

1. **"Could not reach the Execution API server"**: the first test task failed because Docker Desktop had stopped in the background. It was not a MySQL problem. After restarting Docker, the same DAG succeeded.
2. **`print()` vs `logging`**: `print()` output appeared under *Post Execute* in the Airflow log viewer. I switched to Python `logging` so logs appear in order.
3. **Idempotency in a real situation**: my laptop went to sleep during one run, so the run took 5h 46m. When it finished, it loaded the same time slot as the next run. Because of the primary key + upsert, **no duplicate rows** were created.
4. **Timeouts**: that long run blocked all other runs (`max_active_runs=1`), so I added `execution_timeout` and `dagrun_timeout`.

## How to Run

**Requirements:** Docker Desktop (≥ 5 GB RAM for WSL2), MySQL 8 with the `weather_current` table from [sri-lanka-weather-etl](https://github.com/Sithmaka-Malawige/sri-lanka-weather-etl).

1. Create a `.env` file (never commit it):
   ```
   AIRFLOW_UID=50000
   FERNET_KEY=<your own generated key>
   ```
   Generate a key:
   ```
   python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
   ```
2. Initialise Airflow:
   ```
   docker compose up airflow-init
   ```
3. Start only the needed services:
   ```
   docker compose up -d airflow-apiserver airflow-scheduler airflow-dag-processor
   ```
4. Create a MySQL user for Airflow (use your own strong password):
   ```sql
   CREATE USER 'airflow_etl'@'%' IDENTIFIED BY '<your password>';
   GRANT SELECT, INSERT, UPDATE ON weather_db.* TO 'airflow_etl'@'%';
   ```
5. Open `http://localhost:8080` → **Admin → Connections** → add:
   - Connection Id: `mysql_weather`, Type: `MySQL`
   - Host: `host.docker.internal`, Schema: `weather_db`, Port: `3306`
   - Login: `airflow_etl`, Password: your password
6. Run `test_mysql_connection` to check the connection, then turn on `weather_etl`.

## Repository Structure

```
airflow-weather-etl/
├── dags/
│   ├── test_mysql_connection.py   # connection test DAG
│   └── weather_etl_dag.py         # main ETL DAG
├── docker-compose.yaml            # official Airflow 3.4.1 file (LocalExecutor)
├── .gitignore
└── README.md
```

## Next Steps

- [ ] Power BI dashboard on `weather_db`
- [ ] Data quality task (row count and value checks) after `load`
- [ ] Move the pipeline to the cloud