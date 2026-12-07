# جزء Spark Structured Streaming — Scala

هذا مجلد مستقل لإضافة جزء Noor إلى مشروع Smart Campus. لا يستبدل ملفات زميلتك.

## التوافق

- Spark 3.5.5
- Scala 2.12.18
- Kafka topic: `campus_events`
- Kafka bootstrap: `127.0.0.1:19092`
- MongoDB: `mongodb://127.0.0.1:27018`
- بيانات المواقع: `data/campus_locations.csv`

## ما ينفذه الكود

1. قراءة `value` من Kafka وتحويل JSON إلى أعمدة.
2. التحقق من الحقول المطلوبة، نوع الحدث، وصحة الوقت.
3. إزالة التكرار حسب `event_id` ضمن حالة Structured Streaming.
4. Watermark لمدة 10 دقائق.
5. تجميع كل 5 دقائق حسب `location_id`.
6. حساب `entry_count`, `exit_count`, `total_events`, و`net_flow`.
7. ربط النتائج بسعة الموقع وحساب `entry_pressure_ratio` ومؤشر LOW/MEDIUM/HIGH.
8. الكتابة إلى MongoDB collection `smart_campus.streaming_metrics`.

**تنبيه علمي:** `entry_pressure_ratio` هو مؤشر ضغط دخول خلال النافذة مقارنة بسعة المكان، وليس قياسًا للإشغال الفعلي. حساب occupancy الحقيقي يحتاج حالة تراكمية موثوقة لأحداث الدخول والخروج.

## التشغيل على Windows

المتطلبات: JDK 11 أو 17، sbt، Docker Desktop. افتح Terminal داخل مجلد المشروع الرئيسي.

1. شغّل خدمات Kafka وMongoDB من مجلد المشروع الأصلي:
   `docker compose up -d`
2. تأكد أن Kafka Producer يستخدم `127.0.0.1:19092` والـ topic `campus_events`.
3. شغّل Spark Streaming أولًا، ثم شغّل Producer في Terminal منفصل.
4. من هذا المجلد شغّل:

   `sbt run`

إذا كان مسار ملف المواقع غير صحيح، عيّن متغير البيئة `LOCATIONS_CSV` إلى المسار الكامل لملف `campus_locations.csv`.

## متغيرات اختيارية

- `KAFKA_BOOTSTRAP_SERVERS`
- `KAFKA_TOPIC`
- `MONGODB_URI`
- `MONGODB_DATABASE`
- `MONGODB_COLLECTION`
- `LOCATIONS_CSV`
- `CHECKPOINT_LOCATION`
- `SPARK_MASTER`

## ملاحظات قبل الدمج

- شغّل هذا الجزء بعد التأكد من أن Kafka وMongoDB يعملان.
- `startingOffsets=latest`: يبدأ بقراءة الرسائل الجديدة بعد تشغيل Spark؛ لذلك ابدأ Spark قبل Producer.
- لا تحذف مجلد checkpoint أثناء تشغيل الاستعلام.
- اختبر أولًا على نسخة محلية، ثم ادمج المجلد مع المستودع الجماعي.
- الكود لم يُختبر على Docker/GitHub الخاص بالفريق في بيئة التشغيل هذه؛ يجب تنفيذ اختبار التكامل عندك.
