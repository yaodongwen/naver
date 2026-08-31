# Naver Finance 新闻/评论爬虫

这个项目用于抓取 Naver Finance 股票新闻和评论，并把结果保存到本地 `outputs` 目录。支持 macOS、Linux 和 Windows。

## 1. 安装环境

建议使用 Python 3.10 或更高版本。

```bash
python -m venv .venv
```

macOS/Linux:

```bash
source .venv/bin/activate
```

Windows PowerShell:

```powershell
.\.venv\Scripts\Activate.ps1
```

安装依赖:

```bash
pip install -r requirements.txt
```

## 2. 配置输出目录

默认数据会写到项目目录下的 `outputs`:

```text
outputs/
  cache/
  crawler.log
  stocks.csv
  ...
```

如果要把数据写到其他磁盘或服务器同步目录，可以设置环境变量。

macOS/Linux:

```bash
export NAVER_OUTPUT_ROOT="/path/to/outputs"
```

Windows PowerShell:

```powershell
$env:NAVER_OUTPUT_ROOT="D:\naver_outputs"
```

注意：`outputs/cache/naver_cache.sqlite3` 是在线去重缓存。同步系统可以把 `news`、`comments` 下的 JSON 打包成 Parquet 并上传服务器后删除，但不要删除 `outputs/cache`。程序不会依赖 JSON 文件判断是否爬过，避免本地清理后重复抓取。

构建数据集时会额外生成轻量去重索引:

```text
dataset/seen_ids/news_seen.parquet
dataset/seen_ids/comment_seen.parquet
```

如果本地 cache 丢失，优先用服务器上的 `seen_ids` 回填:

```bash
python rebuild_cache_from_seen_ids.py --seen-root "/path/to/server/dataset/seen_ids"
```

Windows PowerShell:

```powershell
python rebuild_cache_from_seen_ids.py --seen-root "D:\server_dataset\seen_ids"
```

如果服务器上只有历史评论 JSON，也可以回填评论缓存:

```bash
python rebuild_comment_cache.py --root "/path/to/server/outputs"
```

Windows PowerShell:

```powershell
python rebuild_comment_cache.py --root "D:\server_outputs"
```

## 3. 代理设置

项目默认使用本机代理:

```text
http://127.0.0.1:7897
```

如果不需要代理，可以关闭。

macOS/Linux:

```bash
export NAVER_PROXY_ENABLE=0
```

Windows PowerShell:

```powershell
$env:NAVER_PROXY_ENABLE="0"
```

如果你的代理端口不同:

```powershell
$env:NAVER_PROXY_URL="http://127.0.0.1:7890"
```

## 4. 运行爬虫

增量运行:

```bash
python run_naver_news.py --mode incremental
```

指定股票级并发:

```bash
python run_naver_news.py --mode incremental --stock-workers 8
```

全量运行:

```bash
python run_naver_news.py --mode full
```

也可以用环境变量设置默认股票级并发:

macOS/Linux:

```bash
export NAVER_STOCK_WORKERS=8
```

Windows PowerShell:

```powershell
$env:NAVER_STOCK_WORKERS="8"
```

如果出现大量 `429限流`，说明 Naver 限制了请求频率。可以在 `naver_news_config.py` 中降低 `NEWS_WORKERS`、`COMMENT_WORKERS`，或增加请求间隔。

## 5. 重试失败队列

主爬虫使用在线去重 claim 机制。失败项不会回到主流程反复抓，而是写入:

```text
outputs/cache/failed_news.jsonl
outputs/cache/failed_comments.jsonl
```

单独重试失败项:

```bash
python retry_failed_items.py --type all --max-retries 3
```

只重试评论:

```bash
python retry_failed_items.py --type comment --max-retries 3
```

## 6. 构建数据集

把 JSON 新闻/评论转换为 Parquet:

```bash
python build_dataset.py
```

输出目录:

```text
dataset/
  stock_news.parquet
  stock_comments.parquet
```

## 7. Windows 注意事项

- 路径请优先用环境变量 `NAVER_OUTPUT_ROOT` 配置，例如 `D:\naver_outputs`。
- 不要把输出目录放在不稳定的网络挂载盘上，否则可能出现 `Device not configured`、日志写入失败或 SQLite 缓存失败。
- 如果 PowerShell 禁止激活虚拟环境，可以先运行:

```powershell
Set-ExecutionPolicy -Scope CurrentUser RemoteSigned
```
