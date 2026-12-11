# دموی Kafka تا ClickHouse روی DEV و Standard

این دمو یک تصویر Spark 4.2.1 با کانکتور Kafka و کانکتور رسمی ClickHouse 0.11.0 برای هر دو مجموعه بالا می‌آورد. Kafka و تاپیک مجموعه باید در دسترس باشند. کانتینر ClickHouse دمو جدول و کاربر محدود خودش را دارد.

از ریشهٔ `Spark-CDR` در Git Bash، فایل نمونه را کپی کنید و برای `DEMO_ADMIN_PASSWORD` و `DEMO_WRITER_PASSWORD` دو رمز جدا قرار دهید.

```bash
cp output-sink/demo/.env.demo.example output-sink/demo/.env.demo
docker compose --env-file config/.env.dev --env-file output-sink/demo/.env.demo -f output-sink/demo/compose.yaml up -d --build --wait
docker compose --env-file config/.env.dev --env-file output-sink/demo/.env.demo -f output-sink/demo/compose.yaml ps
```

برای اجرای Standard، در همهٔ فرمان‌های این صفحه `config/.env.dev` را با `config/.env.standard` جایگزین کنید. DEV و Standard نام پروژهٔ Compose، داده و Checkpoint و پورت‌های مستقل دارند. در `ps` هر دو سرویس باید `healthy` باشند. اگر شبکه یا Broker متفاوت است، `KAFKA_NETWORK`، `KAFKA_BOOTSTRAP_SERVERS` و `KAFKA_TOPIC` را در فایل پروفایل تنظیم کنید. اگر تاپیک خالی باشد، سرویس سالم می‌تواند تا رسیدن پیام منتظر بماند. [Spark UI دمو DEV](http://127.0.0.1:14041/StreamingQuery/) · [Spark UI دمو Standard](http://127.0.0.1:14043/StreamingQuery/)

برای بررسی نتیجه، اول وضعیت Spark و سپس خود جدول مقصد را ببینید.

```bash
docker compose --env-file config/.env.dev --env-file output-sink/demo/.env.demo -f output-sink/demo/compose.yaml logs --tail 50 spark
docker compose --env-file config/.env.dev --env-file output-sink/demo/.env.demo -f output-sink/demo/compose.yaml exec -T clickhouse bash -c 'clickhouse-client --user cdr_demo_writer --password "$DEMO_WRITER_PASSWORD" --query "SELECT count() AS windows FROM default.cdr_metrics_demo FINAL"'
```

عدد ۳۰۰ مربوط به snapshot تأییدشدهٔ فعلی DEV و Watermark چهار دقیقه است. تاپیک خالی، ترتیب دیگری از ورود و پنجره‌های هنوز باز می‌توانند نتیجه را تغییر دهند.

در آزمون Compose روی Kafka تیم، پرس‌وجوی جدول **۳۰۰ ردیف و ۷٬۵۰۰ تماس** را قبل و بعد از توقف کامل نشان داد. بعد از شروع دوباره، هر دو سرویس `healthy` بودند و دو Query در Spark UI فعال بودند.

## توقف و ادامه با همان داده و Checkpoint

```bash
docker compose --env-file config/.env.dev --env-file output-sink/demo/.env.demo -f output-sink/demo/compose.yaml stop
docker compose --env-file config/.env.dev --env-file output-sink/demo/.env.demo -f output-sink/demo/compose.yaml up -d --wait
docker compose --env-file config/.env.dev --env-file output-sink/demo/.env.demo -f output-sink/demo/compose.yaml ps
```

دادهٔ ClickHouse و Checkpoint Spark روی دو Volume پایدار همان پروفایل هستند. با اجرای دوباره، Spark از آفست ذخیره‌شده ادامه می‌دهد. `init-clickhouse.sh` هنگام ایجاد دیتادایرکتوری تازه اجرا می‌شود. در راه‌اندازی دوباره، همان رمز نویسنده را نگه دارید. برای اتصال به جدول موجود تیم در هر مجموعه، از الگوی `output-sink/.env.clickhouse.example` و فرمان `spark-pipeline/run_stream.sh` استفاده کنید.

## ترتیب اجرا، Reconcile و قانون Replay

جدول `cdr_metrics_demo` از نوع `ReplacingMergeTree(version)` است. Stream ردیف‌ها را با `source='stream'` و `version=1` می‌نویسد. Reconcile ردیف‌های نهایی درست را با `source='batch'` و `version` برابر زمان اجرا (میلی‌ثانیهٔ epoch) می‌نویسد. پس آخرین اجرای Reconcile همیشه برنده است و اجرای دوباره‌اش همان نتیجه را می‌دهد.

**ترتیب اجرا در هر Replay:**

1. دمو را بالا بیاورید (بخش بالا). Stream پنجره‌ها را بعد از رد شدن Watermark می‌نویسد. روی DEV حدود ۳۰۰ پنجره و ۷٬۵۰۰ تماس. پنجره‌های ۵ دقیقهٔ آخر و رکوردهای دیررس هنوز در جدول نیستند.
2. وقتی Producer تمام شد، Reconcile را اجرا کنید. این job همان snapshot کافکا را می‌خواند، مرجع Batch را می‌سازد و پنجره‌های نهایی را در ClickHouse می‌نویسد:

```bash
cp output-sink/.env.clickhouse.example output-sink/.env.clickhouse.dev
# در فایل بالا: CLICKHOUSE_HOST=clickhouse، CLICKHOUSE_DATABASE=default، CLICKHOUSE_TABLE=cdr_metrics_demo،
# CLICKHOUSE_USER=cdr_demo_writer و CLICKHOUSE_PASSWORD برابر DEMO_WRITER_PASSWORD
bash spark-pipeline/run_archive.sh dev
bash scripts/check_clickhouse_final.sh dev reconciled
```

کانتینر Reconcile هم به شبکهٔ Kafka (`KAFKA_NETWORK`) و هم به شبکهٔ دمو (`<CDR_COMPOSE_PROJECT>_demo`) وصل می‌شود، پس نام `clickhouse` را پیدا می‌کند. این کار به Docker نسخهٔ ۲۵ یا بالاتر نیاز دارد. برای ClickHouse تیم که روی شبکهٔ Kafka است، `CLICKHOUSE_NETWORK=` (خالی) بگذارید.

**داشبورد همیشه باید از `default.cdr_metrics_final` (یا `FINAL`) بخواند.** بدون `FINAL`، ردیف‌های stream و batch تا merge پس‌زمینه کنار هم می‌مانند و عددها بزرگ‌تر و متغیر می‌شوند. هشدارها در view آمادهٔ `default.cdr_alert_windows` هستند.

**قانون Replay:** برای Replay از اول، این سه را **با هم** پاک کنید: Checkpoint Producer، تاپیک Kafka و Checkpoint Spark (Volume `spark-state`). اگر فقط یکی پاک شود، Spark آفست اشتباه می‌خواند یا داده را دوباره نمی‌خواند. جدول ClickHouse می‌تواند بماند، چون نسخه‌دار است و Reconcile بعدی برنده می‌شود.

## API

Read-only REST API in `api/` (Python standard library only). It reads the FINAL views with the `cdr_demo_reader` user.
Port: `127.0.0.1:${DEMO_API_PORT}` (dev 18000, standard 18001).

```bash
curl -s http://127.0.0.1:18000/health
curl -s "http://127.0.0.1:18000/metrics?region=R2&cell=CELL0002&from=2026-01-01T00:05:00Z&to=2026-01-01T00:10:00Z"
curl -s "http://127.0.0.1:18000/alerts?region=R4"
```

Filters (all optional): `region`, `cell` (comma separated), `from` (inclusive), `to` (exclusive, ISO-8601 UTC), `limit` (1–10000, default 1000).
Bad input returns 400; ClickHouse down returns 503 on `/health` and 502 on data endpoints.
Unit tests: `cd api && python3 -m unittest -v test_app`.
