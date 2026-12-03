# P2 Final Hardening — تقرير إغلاق ثغرات E1 Ownership Guard

نطاق العمل: إغلاق الثغرات الأربع المطلوبة في E1 فقط. لم يتغير أي سلوك في E2
(Missing Dependencies)، ولم يُعاد تصميم Orchestrator، ولم يبدأ أي عمل في P3،
ولا Deployment ولا Integration. SQLite ما زال مصدر الحالة الدائم، وTaskCore ما
زال مصدر الحقيقة لحالة المهام، ولم تُعطَّل أي Audit أو Invariant checks، ولم
يُحذف أو يُخفَّف أي اختبار سابق.

## 1) سبب كل ثغرة

**الثغرة 1 — فقدان Ownership أثناء العمليات الطويلة:**
التجديد الوحيد كان يحدث عند دخول `tick()` (عبر `_ensure_owner`). الـ verification
يعمل *داخل* الـ tick ويمكن أن يتجاوز مدة الـ TTL بسهولة (verifier خارجي بلا حد
زمني نتحكم به). أثناء ذلك تنتهي الـ ownership lease بينما الـ Orchestrator حي
ويعمل، فيصبح الاستحواذ من Orchestrator آخر ممكنًا وهو في منتصف عملية شرعية.
تجديد Task lease (الموجود أصلًا عبر `_LeaseKeeper`) لا يحمي ملكية الـ Orchestrator
نفسه.

**الثغرة 2 — غياب fencing حقيقي للكتابة:**
`_ensure_owner()` كان فحصًا منفصلًا زمنيًا عن الكتابة: بين نجاح الفحص وتنفيذ
الكتابة توجد نافذة race يمكن أن تنتقل فيها الملكية (انتهاء lease + استحواذ)،
فتقع الكتابة وهي غير شرعية. لم يكن هناك أي تحقق من الملكية داخل معاملة الكتابة
نفسها، لا في OrchestrationStore ولا في TaskCore.

**الثغرة 3 — ترتيب الإغلاق:**
`close()` كان يحرّر الـ ownership lease *أولًا* ثم يعالج المهام الجارية، ومعالجة
الإغلاق نفسها تكتب (`core.fail`, `_set_state`, `store.event`). أي تحرير مبكر
كان سيسمح لخلفٍ بالاستحواذ والبدء بالـ recovery بينما كتابات الإغلاق لم تُرتَم
بعد — ومع إضافة الـ fencing كان سيؤدي إلى رفض كتابات إغلاق شرعية. المطلوب:
تحرير الملكية كآخر خطوة، مع بقاء takeover فوريًا بعد الإغلاق النظيف.

**الثغرة 4 — تكرار instance_id:**
`owner_acquire` كان يرفض فقط إذا كان `instance_id` *مختلفًا*. أي Orchestrator
ثانٍ يحمل نفس `instance_id` كان يستطيع الاستحواذ على lease حية لمجرد تطابق
الاسم، لأن الهوية كانت الاسم وليست الـ token.

## 2) الملفات التي تغيرت

- `orchestrator/store.py` — استثناء `FencingError`؛ حالة fence
  `(instance_id, token)` مع `enable_fence/disable_fence/fence`؛ `_check_fence`
  يعمل داخل `_Tx.__enter__` بعد `BEGIN IMMEDIATE`؛ `_OwnerTx` (bypass لعمليات
  الملكية نفسها)؛ تغيير شرط التعارض في `owner_acquire` من instance_id إلى token.
- `orchestrator/orchestrator.py` — صنف `_OwnershipKeeper` (تجديد خلفي للـ
  ownership lease)؛ `_write_fence_hook` المربوط بـ TaskCore؛ `_ownership_lost`؛
  تفعيل الـ fence عند الاكتساب في `_ensure_owner`؛ تغليف `start()` و`tick()`
  و`close()` بالـ keeper مع تحويل `FencingError` إلى `OwnershipError`؛ إعادة
  ترتيب `close()` (التحرير آخر خطوة)؛ `_safe_state` يتحمل رفض الكتابة؛ تحديث
  الـ docstrings.
- `orchestrator/__init__.py` — تصدير `FencingError`.
- `taskcore/core.py` — استثناء `FencingError(TaskError)`؛ معامل `write_fence`
  الاختياري في `TaskCore.__init__`؛ `_Tx` ينفّذ الـ hook داخل معاملة الكتابة
  مع rollback عند الرفض. (النسخة نفسها في أرشيف P1.)
- `taskcore/__init__.py` — تصدير `FencingError`. (النسخة نفسها في أرشيف P1.)
- `tests/test_p2_ownership_hardening.py` — ملف اختبارات جديد (6 اختبارات).
- `TEST_RESULTS_P2_hardening.txt` — نتائج التشغيل الكاملة.

## 3) الحل المعماري لكل نقطة

**1) التجديد أثناء العمليات الطويلة — `_OwnershipKeeper`:**
خيط خلفي (daemon) بنفس نمط `_LeaseKeeper` الموجود، يعمل بمدار الجدار
(wall clock، كما الـ lease) ويجدد عبر `owner_heartbeat(instance_id, token, ttl)`
كل `ttl/3`. يغلّف: جسم `tick()` بالكامل (يشمل الـ verification الذي يعمل داخله)،
ومرحلة الـ recovery داخل `start()`، ومعالجة الإغلاق في `close()`. لا يتخذ قرارات
ولا يرمي استثناءات؛ عند فشل التجديد يسجّل `lost` ويترك الـ fence هو الحكم.

**2) Fencing فعلي — تحقق معاملاتي من الملكية:**
طبقتان، وكلتاهما تتحقق من صف `orch_owner` *داخل معاملة الكتابة نفسها* بعد
`BEGIN IMMEDIATE`، فتصبح «الفحص + الكتابة» وحدة ذرية واحدة وتُغلق نافذة الـ race:
- `OrchestrationStore._Tx.__enter__` يستدعي `_check_fence`: يشترط تطابق
  instance_id + token وأن `expires_at > time.time()`، وإلا يرمي `FencingError`
  (يرث `StoreError` فيلتقطه معالجو الأخطاء الموجودون). عمليات الملكية نفسها
  (`owner_acquire/heartbeat/release`) تعمل عبر `_OwnerTx` مع bypass.
- `TaskCore` حصل على hook اختياري `write_fence(conn)` يُستدعى داخل `_Tx`؛
  الـ Orchestrator يمرر `_write_fence_hook` الذي يتحقق من الصف نفسه على اتصال
  TaskCore نفسه ويرمي `taskcore.FencingError` (يرث `TaskError`).
الـ fence يُفعَّل عند الاكتساب ويُحدَّث عند إعادة الاكتساب، ويُترك *عاملًا
ببيانات قديمة* عمدًا بعد فقدان الملكية — هذا بالضبط ما يجعل الـ Orchestrator
القديم عاجزًا عن أي كتابة (تم التحقق: update_task وcreate_assignment وevent
وmeta_set وcore.enqueue وcore.cancel كلها تُرفض بعد الاستحواذ). قبل أول اكتساب
يبقى `_ensure_owner` هو البوابة كما كان.

**3) ترتيب الإغلاق:**
`close()` أعيد ترتيبه: `_closed` يُضبط أولًا، ثم معالجة كل المهام الجارية
(كتابات الإغلاق) تحت `_OwnershipKeeper` وأثناء امتلاك الـ lease، و`owner_release`
يصبح *آخر خطوة* داخل القفل قبل إغلاق الاتصالات. التحرير token-checked ويبقى
best-effort: المفصول عن الملكية لا يستطيع تحرير lease الغير. النتيجة: استحواذ
مستحيل أثناء الإغلاق، وفوري (بلا انتظار TTL) بعده لأن الصف يُحذف فعليًا.

**4) الهوية بالـ token لا بالاسم:**
شرط التعارض في `owner_acquire` أصبح «صف حي (`expires_at > now`) بـ token
مختلف» بغض النظر عن `instance_id`. كل اكتساب يولّد token جديدًا
(`"own_" + uuid4`)، فأي Orchestrator ثانٍ — حتى بنفس الاسم — يُرفض ما دامت
الـ lease حية، ولا ينجح إلا بعد تحريرها أو انقضائها (انتهاء حقيقي لأن الانتهاء
بمدار الجدار ولا يمكن لتزوير الساعة قتل مالك حي).

## 4) اختبارات Regression الجديدة (`tests/test_p2_ownership_hardening.py`)

1. `test_ownership_renewed_during_long_verification` — verifier ينام 2.0s
   والـ TTL ‏0.8s؛ أثناء الـ verification يُحاول Orchestrator ثانٍ الاستحواذ
   فيُرفض بـ OwnershipError، والـ lease تتجدد (heartbeat_at يتقدم)، والمهمة
   تكتمل `completed` والمالك يبقى مالكًا. *(يفشل على الكود القديم: لا تجديد
   أثناء الـ tick فينجح الاستحواذ.)*
2. `test_no_writes_after_ownership_loss` — بعد انتهاء lease المالك القديم
   واستحواذ جديد: كل mutations العامة ترفع OwnershipError، وكل محاولة كتابة
   مباشرة (store وcore) ترفع FencingError، ولا شيء منها يُرتَّم.
3. `test_write_fence_closes_the_check_then_write_race` — خيط يقصف الـ store
   بالكتابات أثناء انتهاء الـ lease والاستحواذ؛ صفر كتابات بعد seq الخاص
   باستحواذ المالك الجديد.
4. `test_takeover_impossible_mid_close_immediate_after` — runner يحجب `kill()`
   لمدة 1.2s؛ أثناء `close(inflight="fail")` يُرفض استحواذ جديد، كتابات
   الإغلاق تُرتَّم (المهمة تعود `queued`)، ثم takeover فوري بعد انتهاء
   `close()`. *(يفشل على الكود القديم: التحرير كان أولًا.)*
5. `test_clean_close_releases_without_ttl_wait` — مع TTL طويلة (60s) ينجح
   الاستحواذ فور `close()` النظيف دون أي انتظار.
6. `test_same_instance_id_cannot_take_a_live_lease` — Orchestrator ثانٍ بنفس
   `instance_id` يُرفض في `start()` وفي `owner_acquire` الخام
   (OwnershipConflict)، وينجح بنفس الاسم بعد الإغلاق النظيف فقط. *(يفشل على
   الكود القديم: تطابق الاسم كان يكفي للاستحواذ.)*

كل اختبارات E1/E2 السابقة (`test_p2_ownership_and_deps.py`، 13 اختبارًا) بقيت
كما هي وتمر دون أي تعديل أو تخفيف، بما فيها اختبار انتهاء الـ lease والاستحواذ
والاختبارات الذرية لرفع E2.

## 5) نتائج تشغيل الاختبارات الفعلية

التشغيل الكامل بعد الإصلاحات (unittest، على هذه البيئة):

| الحزمة | الاختبارات | النتيجة |
|---|---|---|
| test_core | 23 | OK |
| test_final_audit | 14 | OK |
| test_hardening | 54 | OK |
| test_orch_cli | 4 | OK |
| test_orch_invariants | 20 | OK |
| test_orch_lifecycle | 34 | OK |
| test_orch_models | 18 | OK |
| test_orch_process | 12 | OK |
| test_orch_recovery | 9 | OK |
| test_orch_registry | 18 | OK |
| test_orch_review_fixes | 24 | OK |
| test_orch_scheduler | 22 | OK |
| test_orch_stability | 8 | OK |
| test_orch_store | 23 | OK |
| test_p2_ownership_and_deps | 13 | OK |
| test_p2_ownership_hardening (جديد) | 6 | OK |
| **المجموع** | **302** | **كلها OK** |

اختبارات P1 ذات الصلة (على نسخة P1 المحدثة من taskcore): test_core ‏23 +
test_final_audit ‏5 + test_hardening ‏54 = **82 اختبارًا، كلها OK**.
السجل الكامل في `TEST_RESULTS_P2_hardening.txt` داخل الأرشيف.

## 6) نتيجة check_invariants()

فارغة تمامًا (`[]`) في كل المسارات الجديدة: بعد اكتمال مهمة تحت verification
طويل مع تجديد الـ lease، وبعد الاستحواذ الشرعي مع رفض كتابات المالك القديم،
وبعد الإغلاق المرتب والاستحواذ الفوري. الاختبارات الجديدة تؤكد ذلك بـ
`assertEqual(check_invariants(), [])`، إضافة إلى كل تأكيدات `assertHealthy`
السابقة التي ما زالت تمر.

## 7) حدود متبقية / سيناريوهات غير مثبتة

- الـ fence يحمي الكتابة عبر `OrchestrationStore` و`TaskCore` فقط. من يفتح ملف
  SQLite مباشرة بـ sqlite3 خارج الطبقتين يستطيع الكتابة — وهذه نفس حدود الثقة
  السابقة (مضيف واحد، وصول الملف يعني ثقة) ولم تتغير.
- لو تجمدت العملية كلها (SIGSTOP) أطول من TTL، تنتهي الـ lease فعلًا لأن خيط
  التجديد يتجمد معها؛ هذا مقصود، والـ fence يرفض كتابات المالك القديم بعد
  استيقاظه، والمالك الجديد يسترجع عبر الـ recovery المعتاد.
- عند فقدان الملكية أثناء tick قد ترفع العملية `OwnershipError` بعد اكتمال
  جزء من الدورة؛ كل كتابة ذرية بمعاملتها فلا يوجد نصف-كتابة، والمالك الجديد
  يصلّح الباقي عبر `_recover`/`_reconcile`. اختُبر عدم وقوع أي كتابة بعد
  الفقد، ولم يُختبر كل مسار استرجاع فردي (موجودة تغطيته الأصلية في
  test_orch_recovery).
- اختبار الـ race خيطي داخل عملية واحدة؛ التسلسل بين العمليات يعتمد على
  `BEGIN IMMEDIATE` نفسه المغطى أصلًا في اختبارات الـ store.
- فترة التجديد `ttl/3` بحد أدنى 50ms؛ مع TTL أصغر من ~150ms يصبح الحمل
  ملحوظًا، وهي قيمة اختبارية لا تشغيلية (الافتراضي 30s+).

توقفت هنا كما طلبت — بانتظار المراجعة، دون بدء P3 أو أي ربط خارجي.
