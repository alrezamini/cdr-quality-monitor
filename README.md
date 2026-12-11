# گزارش فنی پروژه Kafka File Producer

## ۱. معرفی پروژه

هدف این پروژه، خواندن رکوردها از فایل‌های JSONL و ارسال دسته‌ای آن‌ها به
Kafka با استفاده از Producer تراکنشی است. Producer رکوردها را مستقیماً از
فایل می‌خواند، برای هر رکورد کلید پارتیشن را از فیلد `cell_id` استخراج
می‌کند و آن‌ها را در Topic مربوط به داده‌ها قرار می‌دهد.

در طراحی پروژه دو روش برای نگهداری Checkpoint پیاده‌سازی شده است:

-   نگهداری Offset در فایل محلی `checkpoint.json` (در این پروژه فایل‌های
    محیطی با نام‌هایی مانند `dev.json` و `prod.json` مشخص می‌شوند).
-   نگهداری Offset در یک Kafka Topic مجزا و خواندن آخرین Checkpoint توسط
    Consumer اختصاصی.

همچنین برای بررسی رفتار تراکنش‌ها هنگام توقف ناگهانی Producer، سناریوهای
مختلفی در نقاط متفاوت چرخه ارسال و ثبت Checkpoint آزمایش شده‌اند.

## ۲. فایل‌های تنظیمات محیطی

تنظیمات اجرای پروژه از طریق فایل‌های محیطی نمونه انجام می‌شود:

-   `.env.dev.example`
-   `.env.prod.example`

این فایل‌ها پارامترهایی مانند مسیر فایل ورودی، نرخ تولید، اندازه هر
Batch، آدرس Kafka، نام Topicها، شناسه تراکنش و تنظیمات مربوط به تعداد
پارتیشن‌ها را مشخص می‌کنند.

  ----------------------------------------------------------------------------------
  پارامتر                 محیط توسعه (dev)             محیط عملیاتی (prod)
  ----------------------- ---------------------------- -----------------------------
  `INPUT_FILE`            `datasets/dev/cdr.jsonl`     `datasets/prod/cdr.jsonl`

  `RATE`                  `100`                        `10000`

  `BATCH_SIZE`            `100`                        `10000`

  `CHECKPOINT_FILE`       `checkpoints/dev.json`       `checkpoints/prod.json`

  `BOOTSTRAP_SERVERS`     `kafka:9092`                 `kafka:9092`

  `TOPIC`                 `cdr-events-dev`             `cdr-events-prod`

  `CHECKPOINT_TOPIC`      `producer-checkpoints-dev`   `producer-checkpoints-prod`

  `TRANSACTIONAL_ID`      `cdr-producer-dev`           `cdr-producer-prod`

  `PARTITIONS`            `3`                          `3`

  `REPLICATION_FACTOR`    `1`                          `1`

  `COMMIT_MAX_RETRIES`    `5`                          `5`
  ----------------------------------------------------------------------------------

Topic داده برای ذخیره رکوردهای اصلی استفاده می‌شود. Topic مربوط به
Checkpoint در نسخه‌ای از Producer که Checkpoint را داخل Kafka نگهداری
می‌کند، برای ذخیره Offset فایل ورودی به کار می‌رود. Topic مربوط به
Checkpoint با یک پارتیشن و تنظیم `cleanup.policy=compact` ساخته می‌شود.

## ۳. ساختار Docker Compose و ترتیب راه‌اندازی

در Docker Compose سه سرویس اصلی تعریف شده است:

### ۳.۱. `kafka`

این سرویس از تصویر `apache/kafka:4.1.1` استفاده می‌کند و Broker کافکا را
اجرا می‌کند. در پیکربندی فعلی، نقش Broker و Controller روی یک Node قرار
گرفته‌اند. برای دسترسی داخلی سرویس‌های Docker از آدرس `kafka:9092` و برای
دسترسی از میزبان از Listener خارجی روی پورت `9094` استفاده می‌شود.

سرویس Kafka دارای Healthcheck است تا آماده‌بودن Broker بررسی شود.

### ۳.۲. `create-topic`

این سرویس اسکریپت `create_topic.sh` را اجرا می‌کند و Topicهای داده و
Checkpoint را ایجاد می‌کند. این سرویس به `kafka` وابسته است و تنها پس از
Healthy شدن Broker اجرا می‌شود.

Topic داده با تعداد پارتیشن و Replication Factor مشخص‌شده در فایل محیطی
ساخته می‌شود. Topic مربوط به Checkpoint با یک پارتیشن و سیاست فشرده‌سازی
`compact` ایجاد می‌شود.

### ۳.۳. `producer`

این سرویس Image مربوط به Producer را از Dockerfile داخل مسیر `producer/`
می‌سازد و برنامه ارسال رکوردها را اجرا می‌کند. فایل‌های Dataset به‌صورت
Read-Only در اختیار Container قرار می‌گیرند و مسیر Checkpoint به‌صورت
Volume متصل می‌شود.

Producer به سرویس `create-topic` وابسته است و تنها پس از پایان
موفقیت‌آمیز ساخت Topicها اجرا می‌شود.

### ترتیب اجرا

ترتیب راه‌اندازی سرویس‌ها به این صورت است:

1.  ابتدا سرویس `kafka` اجرا می‌شود و Healthcheck آماده‌بودن Broker را
    تأیید می‌کند.
2.  پس از Healthy شدن Kafka، سرویس `create-topic` اجرا می‌شود و Topicهای
    موردنیاز را می‌سازد.
3.  پس از پایان موفقیت‌آمیز `create-topic`، سرویس `producer` اجرا می‌شود و
    ارسال رکوردها را آغاز می‌کند.

بنابراین Producer قبل از آماده‌شدن Broker و ایجاد Topicهای موردنیاز شروع
به کار نمی‌کند.

## ۴. آماده‌سازی Dataset و روش خواندن رکوردها

فایل‌های Dataset اولیه با فرمت فشرده GZIP در اختیار بودند. این فایل‌ها از
حالت فشرده خارج و به فرمت JSONL تبدیل شدند. در JSONL هر خط شامل یک رکورد
JSON مستقل است.

استفاده از JSONL برای این پروژه امکان خواندن ترتیبی رکوردها و مدیریت
Offset برحسب موقعیت بایتی فایل را فراهم می‌کند. فایل در حالت باینری
(`rb`) باز می‌شود و برای بازیابی موقعیت خواندن از `seek()` استفاده می‌شود.

### خواندن دسته‌ای بدون نگهداری Batch در حافظه

رکوردها مستقیماً از فایل و با `readline()` خوانده می‌شوند. Producer برای
تکمیل هر Batch، رکوردها را یکی‌یکی از فایل دریافت و به Kafka ارسال می‌کند.

رکوردهای یک Batch در یک لیست یا ساختار تجمیعی در حافظه ذخیره نمی‌شوند. در
نتیجه، برنامه برای تشکیل Batch نیازی به بارگذاری تمام رکوردهای آن در یک
لیست ندارد و مصرف حافظه ناشی از نگهداری نسخه جداگانه Batch کاهش می‌یابد.

پس از خواندن هر رکورد، مقدار `cell_id` به‌عنوان Kafka message key استفاده
می‌شود. مقدار رکورد نیز بدون تبدیل مجدد، به‌عنوان message value ارسال
می‌شود.

## ۵. پیاده‌سازی‌های Producer

در مسیر `producer/` دو پیاده‌سازی اصلی وجود دارد.

### ۵.۱. `file_producer.py`

این پیاده‌سازی Offset فایل ورودی را در یک فایل محلی JSON ذخیره می‌کند.
مسیر این فایل از طریق متغیر `CHECKPOINT_FILE` مشخص می‌شود.

چرخه اجرای هر Batch به‌صورت زیر است:

1.  آغاز تراکنش با `begin_transaction()`.
2.  خواندن حداکثر `BATCH_SIZE` رکورد از فایل.
3.  ارسال رکوردها به Topic داده.
4.  ثبت Offset فعلی فایل پس از خواندن Batch.
5.  Commit کردن تراکنش Kafka با `commit_transaction()`.
6.  ذخیره Offset در فایل Checkpoint محلی.

در این روش، پیام‌های داده در تراکنش Kafka قرار می‌گیرند، اما فایل
Checkpoint خارج از تراکنش Kafka و پس از Commit موفق نوشته می‌شود.
بنابراین Commit شدن پیام‌ها و ثبت Offset محلی دو عملیات جداگانه هستند.

برای کاهش احتمال خراب‌شدن فایل Checkpoint هنگام نوشتن، ابتدا اطلاعات در
فایل موقت نوشته و پس از Flush و `fsync` با `os.replace()` جایگزین فایل
اصلی می‌شود.

### ۵.۲. `enhanced_file_producer.py`

در این پیاده‌سازی، Offset فایل ورودی به‌جای ذخیره در فایل محلی، به‌عنوان یک
پیام در Topic اختصاصی Checkpoint ذخیره می‌شود.

چرخه هر Batch به این صورت است:

1.  آغاز تراکنش Kafka.
2.  خواندن و ارسال رکوردهای Batch به Topic داده.
3.  تولید پیام Checkpoint شامل Offset فعلی فایل و ارسال آن به
    `CHECKPOINT_TOPIC`.
4.  Commit کردن تراکنش از طریق `KafkaErrorHandler`.

در این روش، پیام‌های داده و پیام Checkpoint در یک تراکنش Kafka قرار
می‌گیرند. در نتیجه، ثبت پیام‌های داده و ثبت Offset در Topic مربوط به
Checkpoint به‌صورت اتمیک انجام می‌شود؛ یعنی هر دو با هم Commit می‌شوند یا
تراکنش آن‌ها موفق نخواهد شد.

این پیاده‌سازی از کلاس `KafkaErrorHandler` برای مدیریت خطاهای Commit و
Abort استفاده می‌کند. این کلاس خطاهای قابل Retry و خطاهایی را که نیازمند
Abort تراکنش هستند مدیریت می‌کند و تعداد تلاش‌های Commit از طریق
`COMMIT_MAX_RETRIES` قابل تنظیم است.

### ۵.۳. تفاوت دو روش Checkpoint

  ویژگی                          `file_producer.py`       `enhanced_file_producer.py`
  ------------------------------ ------------------------ ----------------------------------
  محل ذخیره Checkpoint           فایل JSON محلی           Kafka Topic
  نام Topic داده                 از `TOPIC`               از `TOPIC`
  محل ثبت Offset                 پس از Commit تراکنش      داخل همان تراکنش
  اتمیک بودن داده و Checkpoint   خیر                      بله، در محدوده تراکنش Kafka
  بازیابی Offset                 خواندن فایل محلی         خواندن Topic با Consumer اختصاصی
  مدیریت خطا                     مدیریت در خود Producer   کلاس `KafkaErrorHandler`

## ۶. بازیابی Checkpoint از Kafka

فایل `checkpoint_consumer.py` شامل کلاس `KafkaCheckpointConsumer` است.
این Consumer برای خواندن Offset ذخیره‌شده در Topic مربوط به Checkpoint
استفاده می‌شود.

این Consumer با تنظیم `isolation.level=read_committed` فقط پیام‌های متعلق
به تراکنش‌های Commit‌شده را می‌خواند. در نتیجه، Checkpoint مربوط به
تراکنش‌های باز یا Abort‌شده مبنای بازیابی قرار نمی‌گیرد.

Consumer پارتیشن صفر Topic مربوط به Checkpoint را می‌خواند و آخرین Offset
ثبت‌شده را به Producer برمی‌گرداند. سپس Producer فایل ورودی را با `seek()`
به همان موقعیت بایتی منتقل می‌کند و ادامه خواندن را از آن نقطه انجام
می‌دهد.

## ۷. آزمایش بازیابی تراکنش‌ها

برای بررسی رفتار تراکنش Kafka در زمان Crash، در `file_producer.py` سه
نقطه آزمایشی تعریف شده است:

-   `before_commit`: پس از ارسال Batch و پیش از اجرای Commit.
-   `after_commit`: پس از Commit موفق و پیش از ذخیره Checkpoint محلی.
-   `after_checkpoint`: پس از Commit موفق و ذخیره Checkpoint محلی.

با تنظیم متغیر `TEST_HOOK`، Producer در نقطه انتخاب‌شده به مدت ۶۰ ثانیه
متوقف می‌شود. در این فاصله می‌توان Container را با `SIGKILL` متوقف کرد تا
Crash ناگهانی شبیه‌سازی شود.

برای مشاهده نتیجه آزمایش‌ها دو Consumer مستقل وجود دارد:

-   `read_commited_consumer.py`: با `isolation.level=read_committed`
    پیام‌های Commit‌شده را می‌خواند و تعداد کل رکوردها، شناسه‌های یکتا و
    رکوردهای تکراری را گزارش می‌کند.
-   `read_uncommited_consumer.py`: با `isolation.level=read_uncommitted`
    پیام‌ها را بدون محدودشدن به تراکنش‌های Commit‌شده می‌خواند و تعداد
    رکوردهای دریافت‌شده را گزارش می‌کند.

هر دو Consumer آزمایشی به Topic محیط توسعه یعنی `cdr-events-dev` متصل
می‌شوند. برای اجرای معتبر آزمایش، Topic در ابتدای سناریوی مربوطه خالی
بوده است و Consumerها با `auto.offset.reset=earliest` از ابتدای داده‌های
قابل مشاهده شروع به خواندن می‌کنند.

### ۷.۱. آزمایش اول: توقف در `before_commit`

**هدف:** بررسی وضعیت پیام‌هایی که ارسال شده‌اند، اما تراکنش آن‌ها هنوز
Commit نشده است.

**مراحل اجرا:**

1.  اطمینان از خالی بودن Topic داده در محیط توسعه.
2.  اجرای Producer با Hook مربوط به `before_commit`.
3.  توقف Producer پس از رسیدن به Hook و پیش از Commit تراکنش.
4.  مشاهده پیام‌ها با Consumerهای `read_committed` و `read_uncommitted`.

**دستور اجرا:**

``` bash
ENV_FILE=.env.dev.example TEST_HOOK=before_commit docker compose up -d
```

پس از مشاهده پیام فعال‌شدن Hook در لاگ Producer، Container با دستور زیر
متوقف شد:

``` bash
docker compose kill -s SIGKILL producer
```

**نتایج مشاهده‌شده:**

  Consumer                         تعداد رکورد مشاهده‌شده
  ------------------------------ -----------------------
  `read_committed`                                     0
  اجرای اول `read_uncommitted`                         0
  اجرای دوم `read_uncommitted`                       100

در این آزمایش، Consumer از نوع `read_committed` هیچ رکوردی دریافت نکرد.
در اجرای دوم Consumer از نوع `read_uncommitted` تعداد ۱۰۰ رکورد مشاهده
شد.

**برداشت از نتیجه:**

در زمان توقف Producer، تراکنش هنوز Commit نشده بود. بنابراین رکوردهای آن
برای Consumer با سطح دسترسی `read_committed` قابل مشاهده نبودند. مشاهده
۱۰۰ رکورد در اجرای دوم `read_uncommitted` نشان داد که این سطح دسترسی
می‌تواند رکوردهای مربوط به تراکنش Commit‌نشده را نیز مشاهده کند.

### ۷.۲. آزمایش دوم: توقف در `after_commit`

**هدف:** بررسی وضعیت زمانی که Kafka تراکنش را Commit کرده، اما
Checkpoint محلی هنوز ذخیره نشده است.

**مراحل اجرا:**

1.  اجرای Producer با Hook مربوط به `after_commit`.
2.  انتظار تا ثبت پیام فعال‌شدن Hook در لاگ.
3.  توقف ناگهانی Producer پیش از ذخیره Checkpoint.
4.  خواندن پیام‌های موجود با Consumerها.
5.  اجرای مجدد Producer با همان فایل ورودی و Checkpoint قبلی.
6.  بررسی رکوردهای تکراری پس از اجرای مجدد.

**دستور اجرا:**

``` bash
ENV_FILE=.env.dev.example TEST_HOOK=after_commit docker compose up -d
```

پس از رسیدن Producer به Hook:

``` bash
docker compose kill -s SIGKILL producer
```

**نتایج پس از اجرای اول:**

  Consumer                تعداد رکورد مشاهده‌شده
  --------------------- -----------------------
  `read_committed`                          100
  تعداد شناسه‌های یکتا                       100
  تعداد رکورد تکراری                          0
  `read_uncommitted`                        100

پس از توقف Producer، برنامه دوباره با همان Checkpoint قبلی اجرا شد. چون
Checkpoint محلی هنوز به‌روزرسانی نشده بود، Producer همان Batch قبلی را
مجدداً از فایل خواند و ارسال کرد.

**نتایج پس از اجرای مجدد:**

  شاخص                                                  مقدار
  --------------------------------------------------- -------
  تعداد کل رکوردهای قابل مشاهده با `read_committed`       200
  تعداد `event_id` یکتا                                   100
  تعداد رکورد تکراری                                      100

**برداشت از نتیجه:**

تراکنش اول با موفقیت در Kafka Commit شده بود، اما برنامه پیش از ذخیره
Checkpoint محلی متوقف شد. در اجرای مجدد، Producer از Offset قدیمی ادامه
داد و همان ۱۰۰ رکورد را دوباره ارسال کرد.

این آزمایش نشان می‌دهد که در روش ذخیره Checkpoint محلی، Commit شدن پیام‌ها
در Kafka و ذخیره Offset در فایل محلی یک عملیات اتمیک مشترک نیستند.
بنابراین در فاصله بین این دو عملیات، امکان ارسال مجدد رکوردهای Commit‌شده
وجود دارد.

فعال‌بودن `enable.idempotence` مانع این نوع تکرار ناشی از اجرای مجدد
برنامه نمی‌شود؛ زیرا این تکرار در سطح منطق برنامه و پس از شروع مجدد
Producer اتفاق می‌افتد.

### ۷.۳. آزمایش سوم: توقف در `after_checkpoint`

**هدف:** بررسی بازیابی پس از حالتی که هم تراکنش Kafka با موفقیت Commit
شده و هم Checkpoint محلی ذخیره شده است.

**مراحل اجرا:**

1.  اجرای Producer با Hook مربوط به `after_checkpoint`.
2.  انتظار تا فعال‌شدن Hook.
3.  توقف ناگهانی Producer.
4.  بررسی فایل Checkpoint محلی.
5.  اجرای مجدد Producer بدون Hook و بررسی Offset بازیابی‌شده.

**دستور اجرا:**

``` bash
ENV_FILE=.env.dev.example TEST_HOOK=after_checkpoint docker compose up -d producer
```

پس از مشاهده فعال‌شدن Hook، Producer متوقف شد:

``` bash
docker compose kill -s SIGKILL producer
```

**محتوای فایل Checkpoint پس از توقف:**

``` json
{"offset": 18293}
```

سپس Producer بدون Hook اجرا شد:

``` bash
ENV_FILE=.env.dev.example docker compose up -d producer
```

**بخش مرتبط از لاگ اجرای مجدد:**

``` text
Initializing Kafka Producer
resuming from offset: 18293
```

**نتیجه مشاهده‌شده:**

Producer مقدار Offset برابر با `18293` را از فایل Checkpoint خواند و
اجرای خود را از همان موقعیت بایتی ادامه داد؛ بنابراین Batch قبلی از
ابتدای فایل دوباره خوانده نشد.

**محدودیت نتیجه این آزمایش:**

در اجرای ثبت‌شده، بازیابی Offset از فایل Checkpoint تأیید شد؛ اما شمارش
نهایی رکوردها با Consumer پس از اجرای مجدد در اطلاعات ثبت‌شده وجود ندارد.
بنابراین از این آزمایش به‌تنهایی نمی‌توان تعداد نهایی رکوردهای تکراری را
به‌صورت قطعی اعلام کرد.

## ۸. جمع‌بندی آزمایش‌ها

  -----------------------------------------------------------------------------
  سناریو               وضعیت تراکنش      وضعیت Checkpoint  نتیجه اصلی
                       هنگام توقف                          
  -------------------- ----------------- ----------------- --------------------
  `before_commit`      هنوز Commit نشده  به‌روزرسانی نشده   `read_committed`
                                                           تعداد صفر رکورد دید؛
                                                           در اجرای دوم
                                                           `read_uncommitted`
                                                           تعداد ۱۰۰ رکورد
                                                           مشاهده کرد.

  `after_commit`       Commit شده        هنوز به‌روزرسانی   پس از اجرای مجدد،
                                         نشده              Batch دوباره ارسال
                                                           شد و ۱۰۰ رکورد
                                                           تکراری مشاهده شد.

  `after_checkpoint`   Commit شده        ذخیره شده         Producer در اجرای
                                                           مجدد Offset برابر
                                                           `18293` را بازیابی
                                                           کرد؛ شمارش نهایی
                                                           Consumer ثبت نشده
                                                           است.
  -----------------------------------------------------------------------------

نتایج دو آزمایش اول تفاوت رفتار Consumerهای `read_committed` و
`read_uncommitted` و همچنین فاصله حساس بین Commit تراکنش و ثبت
Checkpoint محلی را نشان می‌دهد.

در روش `file_producer.py`، چون Checkpoint خارج از تراکنش Kafka ذخیره
می‌شود، ممکن است پس از Commit موفق و پیش از ذخیره Checkpoint، برنامه
متوقف شود و در اجرای بعدی همان Batch را مجدداً ارسال کند.

در مقابل، روش `enhanced_file_producer.py` پیام Checkpoint را در همان
تراکنش پیام‌های داده قرار می‌دهد. به این ترتیب، ذخیره داده و Offset در
Kafka به‌صورت اتمیک انجام می‌شود و Consumer بازیابی نیز فقط Checkpointهای
Commit‌شده را می‌خواند.

## ۹. فایل‌ها و اجزای مهم پروژه

  ------------------------------------------------------------------------------------------------------
  مسیر                                                               کاربرد
  ------------------------------------------------------------------ -----------------------------------
  `docker-compose.yml`                                               تعریف سرویس‌های Kafka، ساخت Topic و
                                                                     Producer

  `create_topic.sh`                                                  ایجاد Topic داده و Topic مربوط به
                                                                     Checkpoint

  `.env.dev.example`                                                 تنظیمات نمونه محیط توسعه

  `.env.prod.example`                                                تنظیمات نمونه محیط عملیاتی

  `producer/file_producer.py`                                        Producer با ذخیره Checkpoint در
                                                                     فایل محلی

  `producer/enhanced_file_producer.py`                               Producer با ذخیره Checkpoint در
                                                                     Kafka

  `producer/checkpoint_consumer.py`                                  خواندن آخرین Checkpoint از Kafka

  `producer/error_handler/error_handler.py`                          مدیریت خطاهای Commit و Abort در
                                                                     نسخه Enhanced

  `producer/transaction_recovery_test/read_commited_consumer.py`     مشاهده پیام‌های Commit‌شده و شمارش
                                                                     رکوردهای تکراری

  `producer/transaction_recovery_test/read_uncommited_consumer.py`   مشاهده پیام‌ها با سطح دسترسی
                                                                     `read_uncommitted`

  `producer/datasets/`                                               فایل‌های ورودی JSONL

  `producer/checkpoints/`                                            فایل‌های Checkpoint محلی
  ------------------------------------------------------------------------------------------------------
