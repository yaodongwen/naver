# naver_research

Naver Finance Research crawler for collecting research reports, optional PDF files, local JSON spool data, SQLite crawl state, and partitioned Parquet output.

## What It Crawls

Supported report categories:

| Category | Description |
| --- | --- |
| `market` | 市场信息报告 |
| `invest` | 投资信息报告 |
| `company` | 股票分析报告 |
| `industry` | 行业分析报告 |
| `economy` | 经济分析报告 |
| `debenture` | 债券分析报告 |
| `all` | Run all categories |

## Project Layout

```text
.
├── run_naver_research.py      # Main crawler CLI
├── naver_research_core.py     # Fetching, parsing, saving, PDF download
├── naver_research_config.py   # Paths, URLs, retry, sleep, default options
├── naver_research_cache.py    # SQLite cache/progress/failure tracking
├── research_parquet_writer.py # Convert raw JSON spool into Parquet
├── research_spool/
│   ├── raw/                   # Crawled JSON reports
│   ├── pdf/                   # Downloaded PDFs
│   ├── cache/                 # SQLite cache
│   ├── failed/                # Failed HTML snapshots
│   └── logs/                  # Runtime logs
└── warehouse/research/        # Partitioned Parquet output
```

## Requirements

Use the Python environment that has the project dependencies installed. On this machine, `python` points to the Anaconda environment with `requests` available, while `python3` may not.

Core dependencies include:

```text
requests
beautifulsoup4
pandas
pyarrow
```

## Basic Usage

Test one page:

```bash
python run_naver_research.py --category market --max-pages 1
```

Incremental crawl:

```bash
python run_naver_research.py --category all --mode incremental
```

Full crawl with an explicit page cap:

```bash
python run_naver_research.py --category all --mode full --max-pages 50
```

Skip PDF downloads:

```bash
python run_naver_research.py --category market --max-pages 1 --no-pdf
```

Force re-fetch existing reports:

```bash
python run_naver_research.py --category company --max-pages 1 --force
```

Show cache statistics only:

```bash
python run_naver_research.py --stats-only
```

## Concurrent Detail/PDF Fetching

List pages are still scanned sequentially so pagination and incremental stop logic remain stable. Within each list page, detail pages and PDF downloads can run concurrently.

Default concurrency is `1`, preserving the old behavior. To increase concurrency:

```bash
python run_naver_research.py --category all --mode incremental --detail-workers 200
```

For a safer smoke test:

```bash
python run_naver_research.py --category market --max-pages 1 --detail-workers 20
```

You can also set the default with an environment variable:

```bash
export NAVER_RESEARCH_DETAIL_WORKERS=200
python run_naver_research.py --category all --mode incremental
```

Notes:

- Each worker uses its own `requests.Session`.
- The main session connection pool is scaled to the worker count.
- SQLite writes are guarded by the cache lock.
- `REQUEST_SLEEP_*`, `PAGE_SLEEP_*`, and retry settings are configured in `naver_research_config.py`.

## Data Output

Raw reports are saved under:

```text
research_spool/raw/{category}/year=YYYY/month=MM/day=DD/{report_id}.json
```

PDF files are saved under:

```text
research_spool/pdf/{category}/year=YYYY/month=MM/day=DD/{report_id}.pdf
```

Logs are written to:

```text
research_spool/logs/naver_research.log
```

## Convert JSON to Parquet

After crawling, convert the raw JSON spool to partitioned Parquet:

```bash
python research_parquet_writer.py
```

Output is written under:

```text
warehouse/research/{category}/year=YYYY/month=MM/day=DD/
```

## Configuration

Useful environment variables:

| Variable | Purpose |
| --- | --- |
| `NAVER_RESEARCH_ROOT` | Override the local spool directory |
| `NAVER_RESEARCH_DETAIL_WORKERS` | Default detail/PDF concurrency |

Keep `NAVER_RESEARCH_ROOT` on a normal local disk. The config explicitly avoids SSHFS/macFUSE paths because interrupted mounts can break directory creation and SQLite access.

## Troubleshooting

If `python3 run_naver_research.py` fails with `ModuleNotFoundError: No module named 'requests'`, use the environment with dependencies installed:

```bash
python run_naver_research.py --help
```

If network/DNS fails, the crawler will record page failures and continue to later pages. Check:

```text
research_spool/logs/naver_research.log
research_spool/failed/
research_spool/cache/naver_research_cache.sqlite3
```

python run_naver_research.py --category all --mode full --list-page-batch-size 3 --detail-workers 90 --pdf-workers 90 --pdf-retries 3 --skip-category market invest  
+