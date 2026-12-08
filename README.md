# Spark CDR · پایش کیفیت شبکهٔ مخابراتی

یک پایپلاین Spark Structured Streaming برای دو مجموعهٔ مستقل DEV و Standard. Spark پیام‌های Kafka را اعتبارسنجی و تجمیع می‌کند و آمار نهایی سلول‌ـ‌دقیقه را مستقیم در ClickHouse می‌نویسد. جدول اصلی، تحلیل NOC و صدور Alert در اختیار تیم ClickHouse است.

```text
Kafka → ingest-of-kafka → spark-pipeline → output-sink → ClickHouse
                                 └── رکورد مردود → Quarantine
```

## ساختار فایل‌ها

| مسیر | مسئولیت |
|---|---|
| `config/` | `.env.dev` و `.env.standard` برای داده، Kafka، منابع Spark، Trigger، مهلت snapshot و پورت‌ها. |
| `ingest-of-kafka/` | خوانندهٔ Kafka، آفست‌های snapshot، پیش‌نمایش هر پروفایل و Profiling توسعهٔ DEV. |
| `spark-pipeline/jobs/` | نقطهٔ شروع اجراهای زنده، آفلاین، آرشیو، کیفیت و بازیابی. |
| `spark-pipeline/spark_cdr/` | اسکیما، اعتبارسنجی، حذف تکرار، Watermark، تجمیع و غنی‌سازی. |
| `spark-pipeline/spark-ui/` | فرمان فعال‌سازی داشبورد و تنظیمات Spark UI دمو. |
| `output-sink/clickhouse_sink/` | تنظیم اتصال و نوشتن گروهی با کانکتور رسمی ClickHouse. |
| `output-sink/demo/` | Dockerfile، Compose، الگوی env، جدول آزمایشی و راهنمای دمو برای هم‌تیمی‌ها. |
| `tests/` | تست‌های Profiling و کنترل مستقل صحت داده و خروجی DEV. |
| `CDR-source/dev/` و `CDR-source/standard/` | مجموعه‌های مستقل تیم با Manifest و هر سه فایل ورودی. |
| `reports/` و `checkpoints/` | خروجی‌های محلی و وضعیت بازگشت از توقف. |
| `scripts/` و `POURIA/` | میانبرهای فرمان‌های قبلی و راهنمای شخصی HTML و ارائه. |

## انتخاب پروفایل

پس از دریافت کد، بستهٔ دادهٔ پروژه را جداگانه در `CDR-source/` قرار دهید. هر دو پوشهٔ `dev/` و `standard/` باید فایل‌های خودشان و `MANIFEST.json` را داشته باشند. پروفایل‌های عمومی همراه کد هستند. فایل‌های داده، رمزهای محلی و راهنمای شخصی `POURIA/` در بستهٔ Git قرار نمی‌گیرند.

| تنظیم | DEV | Standard |
|---|---|---|
| فایل تنظیمات | `config/.env.dev` | `config/.env.standard` |
| تعداد CDR ورودی طبق Manifest | ۱۰٬۰۰۰ | ۱٬۰۰۰٬۰۰۰ |
| تاپیک پیش‌فرض | `cdr-events-dev` | `cdr-events-standard`، با هماهنگی تیم Kafka |
| Watermark / سقف آفست در هر Trigger | ۴ دقیقه / ۲٬۰۰۰ | ۴ دقیقه / ۲٬۰۰۰ برای اجرای مبنا |
| مهلت snapshot | ۱۸۰ ثانیه | ۷٬۲۰۰ ثانیه، قابل تنظیم |

مهلت snapshot فقط سقف انتظار برای پایان Query محدود است. Watermark سیاست پذیرش و نهایی‌کردن پنجره بر اساس زمان رویداد است. برای اولین اجرای Standard، قواعد کیفیت و منابع Spark همان مبنای DEV هستند. Spark تعداد ورودی تنظیم‌شده را با Manifest فایل‌های همان پروفایل کنترل می‌کند. فایل `.env` را بدون رمز نگه دارید. برای اتصال مستقیم، الگوی `output-sink/.env.clickhouse.example` را بسته به مقصد در `.env.clickhouse.dev` یا `.env.clickhouse.standard` کنار همان الگو کپی کنید.

## اجرای دمو برای هم‌تیمی‌ها

Kafka تیم و تاپیک مجموعه باید در دسترس باشند. از ریشهٔ پروژه در Git Bash:

```bash
cp output-sink/demo/.env.demo.example output-sink/demo/.env.demo
# دو رمز محلی را در فایل .env.demo پر کن، سپس:
docker compose --env-file config/.env.dev --env-file output-sink/demo/.env.demo -f output-sink/demo/compose.yaml up -d --build --wait
docker compose --env-file config/.env.dev --env-file output-sink/demo/.env.demo -f output-sink/demo/compose.yaml ps
```

برای Standard، همان فرمان‌ها با `config/.env.standard` اجرا می‌شوند. نام پروژهٔ Compose، Volumeهای داده و Checkpoint و پورت‌های محلی فرق می‌کنند. هر دو سرویس باید `healthy` شوند. Kafka توسط تیم ورودی اداره می‌شود و Compose روی شبکهٔ موجود آن فقط داده می‌خواند. [راهنمای دمو](output-sink/demo/README.md)

## اتصال به جدول تیم

مشخصات جدول موجود و کاربر مجاز را در فایل اتصال همان مجموعه وارد کنید. می‌توان برای نسخهٔ محلی تنظیمات `CDR_PROFILE_FILE` و برای فایل اتصال مقصد `CLICKHOUSE_ENV_FILE` را تعیین کرد. هر دو اجرای مستقیم و Compose از تصویر مشترک `spark-cdr-runtime:4.2.1` با کانکتورهای Kafka و ClickHouse استفاده می‌کنند.

```bash
bash ingest-of-kafka/run_preview.sh dev
bash spark-pipeline/run_stream.sh snapshot dev
bash spark-pipeline/spark-ui/run.sh dev
bash spark-pipeline/run_stream.sh snapshot standard
```

فرمان `spark-ui/run.sh` اجرای پیوسته را با رابط محلی بالا می‌آورد. پورت مستقیم DEV برابر ۱۴۰۴۰ و Standard برابر ۱۴۰۴۴ است. برای اجرای موازی دیگر، می‌توانید `CDR_SPARK_UI_PORT` را روی پورت آزاد تنظیم کنید. تب **Structured Streaming** وضعیت `cdr_clickhouse_metrics` و `cdr_quarantine` را نشان می‌دهد. اجرای مستقیم هر مجموعه مسیر Checkpoint و گزارش جدا دارد. برای Restart، همان مجموعه، مقصد و نام اجرا را استفاده کنید.

برای کاربر Spark با تیم ClickHouse دسترسی `SELECT` و `INSERT` روی جدول مقصد و دسترسی خواندن متادیتا را هماهنگ کنید. در آزمون از `system.clusters`، `system.macros`، `system.databases`، `system.tables` و `system.columns` استفاده شد. الگوهای env در Git نگهداری می‌شوند و فایل‌های رمزدار محلی در `.gitignore` قرار دارند.

## جریان داده و قرارداد خروجی

1. Kafka فقط پیام‌های commitشده را تحویل می‌دهد. Spark JSON را با توابع داخلی و اسکیما بررسی می‌کند. Query مستقل Quarantine دلیل خطا، پیام خام و موقعیت ورودی را ذخیره می‌کند.
2. حذف تکرار بر اساس `event_id` با State و Watermark انجام می‌شود. Spark با `end_ts` پنجرهٔ یک‌دقیقه‌ای UTC می‌سازد و شمارنده‌های برقرار، قطع و ناموفق را به‌روزرسانی می‌کند.
3. پس از شمارش، Inventory کوچک broadcast می‌شود و تله‌متری با کلید سلول و دقیقه اضافه می‌شود. سپس آمار نهایی با `foreachBatch` و `.write.format("clickhouse")` به جدول موجود می‌رود.
4. کلید منطقی `(cell_id, window_start)` است. در اسکیما‌ی دمو، شمارنده‌ها و ظرفیت `UInt16`، وضعیت `Bool` و تله‌متری nullable است. نرخ‌ها از صورت و مخرج قابل محاسبه‌اند. [نوع ستون‌ها در SQL دمو](output-sink/demo/init-clickhouse.sh)
5. Spark بعد از Restart از Checkpoint همان پروفایل ادامه می‌دهد. در خرابی میان درج، تکرار میکروبچ ممکن است. رفتار idempotency و اصلاح Batch روی جدول واقعی با تیم مقصد تعیین می‌شود.

## نتیجهٔ DEV و هزینهٔ اجرا

- آزمون اولیهٔ مستقیم با Kafka تیم، ۱۰٬۰۰۰ پیام را خواند. اولین SELECT پس از **۴۱٫۷۷۱ ثانیه از شروع snapshot**، ۶۰ ردیف نشان داد. نتیجهٔ نهایی **۳۰۰ ردیف / ۷٬۵۰۰ تماس** با هر سه فایل DEV تطبیق داشت. ۱۰۰ پنجره باز ماند و اجرای مستقل آرشیو آن‌ها را در تطبیق Batch پوشش داد. گزارش در اجرای محلی در `reports/clickhouse/` نگهداری می‌شود.
- Watermark چهار دقیقه با زمان رویداد و با رسیدن پیام‌های تازه جلو می‌رود. مشاهدهٔ کمتر از یک دقیقه در آزمون snapshot، زمان پردازش backlog تا SELECT را اندازه گرفته است. برای KPI زندهٔ موقت به قرارداد جدا نیاز است.
- Spark روی DEV با دو Task همزمان و چهار پارتیشن shuffle اجرا می‌شود. شمارش قبل از Join دادهٔ میانی را کم می‌کند. State فعلی HDFS-backed است. نگهداری State و خواندن دوباره برای Query مستقل خطاها هزینه دارد. یک پارتیشن نویسنده اندازه و تعداد درج‌های DEV را کنترل می‌کند و در حجم بالا می‌تواند گلوگاه شود.
- سقف درج کانکتور ۱۰۰٬۰۰۰ ردیف و بازهٔ تنظیم ۱۰۰٬۰۰۰ تا ۵۰۰٬۰۰۰ است. دسته‌های کوچک همان موقع نوشته می‌شوند. تنظیم اندازهٔ Part و سیاست Merge با تیم ClickHouse است.
- اندازه‌گیری آفلاین نمونهٔ DEV، حدود ۷۰۳ MiB اوج حافظهٔ کانتینر و ۳۰٫۷۴۹ ثانیه CPU تجمعی ثبت کرد. این سنجه به اجرای آفلاین سه فایل مربوط است. ارزیابی Skew در بار نامتوازن به دادهٔ آزمایشی جدا نیاز دارد.
- اجرای فایل Standard یک میلیون تماس را به ۲۰٬۰۰۰ پنجره تبدیل کرد و شمارش و غنی‌سازی همهٔ پنجره‌ها با مرجع مستقل برابر بود. نتیجهٔ Fixture جدا ۱ معتبر، ۱ تکراری و ۳ ردشده بود. پذیرش Streaming به انتشار همرسان Standard در Kafka و آزمون مقصد ClickHouse مربوط است.

## تست و اجرای آفلاین

```bash
bash ingest-of-kafka/run_profiling_tests.sh
bash spark-pipeline/run_file.sh dev
bash spark-pipeline/run_quality.sh checks dev
bash spark-pipeline/run_quality.sh fixture standard
bash spark-pipeline/run_watermark.sh dev
bash spark-pipeline/run_replay_dev.sh
bash spark-pipeline/run_handoff.sh dev file
bash spark-pipeline/run_handoff.sh standard file
bash spark-pipeline/run_archive.sh dev
```

`run_handoff.sh` مرجع Batch را پس از اعتبارسنجی و حذف تکرار دقیق در Parquet و JSONL ذخیره می‌کند. `run_archive.sh` پس از تکمیل ورود مجموعه به Kafka، آفست‌ها و همهٔ گزارش‌های micro-batch را برای تطبیق نگه می‌دارد. مسیر خروجی روی ترمینال چاپ می‌شود و `python -B tests/check_handoff.py <run-directory> --dataset standard` خروجی فایل مجموعهٔ رسمی را مستقل بررسی می‌کند. اسکریپت‌های قدیمی `scripts/` برای اجرای DEV به‌عنوان میانبر در دسترس‌اند. پوشهٔ `POURIA/` راهنمای شخصی و ارائه است.

