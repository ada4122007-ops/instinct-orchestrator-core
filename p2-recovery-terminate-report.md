# P2 — Targeted Ownership & Recovery Hardening — تقرير الإغلاق

النطاق: معالجة الملاحظتين المتبقيتين من المراجعة المستقلة فقط.
لم يُعد بناء P1 ولا P2، ولم يُحذف أو يُخفَّف أي اختبار، ولم يُغيَّر أي سلوك في E1/E2
السابق، ولم يبدأ P3، ولا Deployment ولا Installation ولا أي ربط خارجي.
التغيير البرمجي كله في دالة واحدة (`tick`) ودالة واحدة (`_terminate_queued`) داخل
ملف واحد: `orchestrator/orchestrator.py` — 2 هانكس فقط.

## 1) سبب كل مشكلة وكيف تمت معالجتها

### المشكلة 1 — Recovery خارج نطاق `_OwnershipKeeper`

**السبب.** في `tick()` كان ترتيب التنفيذ:

```
self._ensure_owner()
if not self._recovered:
    self._recover()          # ← خارج الـ keeper
    self._recovered = True
now = self.clock()
keeper = _OwnershipKeeper(self)
with keeper:
    ...
```

فالـ `_recover()` في أول `tick()` بعد `start(recover=False)` كان يعمل قبل الدخول إلى
الـ keeper، أي بلا تجديد للـ ownership lease. والـ recovery ليس عملية قصيرة: اعتماد
المهام اليتيمة، والـ reconciliation، واسترجاع الـ leases المنتهية، كلها بلا حد زمني
نتحكم به. فإذا تجاوزت مدة الـ TTL، تنتهي الملكية والـ Orchestrator ما زال يسترجع،
ويستطيع Orchestrator آخر الاستحواذ في منتصف الاسترجاع. الـ Transactional Fencing
كان يمنع الكتابة غير الشرعية، لكنه لا يمنع انتهاء الملكية أثناء عملية شرعية ولا
يمنع الاستحواذ المتزامن — أي أن مسار `recover=False` كان أضعف من مسار `start()`
الذي كان محميًا أصلًا.

**المعالجة.** نُقل الاسترجاع المؤجل بالكامل إلى داخل نطاق الـ keeper:

```
keeper = _OwnershipKeeper(self)
try:
    with keeper:
        if not self._recovered:
            self._recover()
            self._recovered = True
        now = self.clock()
        ... بقية الـ tick ...
except FencingError as e:
    self._ownership_lost(e)
```

- التجديد يبدأ قبل أول كتابة في الاسترجاع، ويغطي الاسترجاع وبقية الـ tick معًا.
- `self._recovered = True` لم يتغيّر موضعه المنطقي: يُضبط بعد نجاح `_recover()` فقط،
  فاسترجاع رُفض بالـ fence لا يُعتبر مكتملًا، والـ tick التالي يعيده (الآن تحت الحماية).
- `now = self.clock()` بقي بعد الاسترجاع لا قبله، فلا يتغيّر أي حساب زمني في الـ tick.
- `FencingError` ما زال يُحوَّل إلى `OwnershipError` كما كان، و`keeper.lost` ما زال
  يُفحص بعد الخروج من النطاق.
- لم يُمسّ `_OwnershipKeeper` نفسه، ولا آلية انتهاء الملكية المعتمدة على Wall Clock،
  ولا Transactional Fencing: الطبقتان تعملان معًا كما هي (الكيبر يمنع الانتهاء،
  والـ fence يوقف الكتابة إن انتهت رغم ذلك).

### المشكلة 2 — `DuplicateActiveAssignment` في `_terminate_queued()`

**السبب.** الترتيب القديم كان: `core.claim()` أولًا، ثم `store.create_assignment()`،
وعند `DuplicateActiveAssignment` كان يحدث `pass` ثم يستمر المسار إلى `core.fail()`
وإلى `_set_state`. النتيجة عند وجود Assignment نشط مسبقًا لمهمة ما زالت في الـ queue:

1. `core.claim()` يكون قد نجح، فيُنشأ **attempt ثانٍ** في TaskCore (attempts +1،
   attempt_id وfence جديدان) فوق attempt قائم بالفعل.
2. `create_assignment` يُرفض، فلا يوجد Assignment يمثّل هذا الـ attempt الجديد.
3. `core.fail(..., retry=False)` يُنهي المهمة نهائيًا **تحت** Assignment حي يملكها
   شخص آخر — أي Assignment نشط معلّق على مهمة طرفية، وهو ما يخالف الثابت
   (`check_invariants` يعتبر live assignment لمهمة غير `running` خللًا)، ويفتح الباب
   لمعالجة مزدوجة: عامل آخر ما زال يعمل على مهمة أُعلنت فاشلة.

**المعالجة.** عُكس الترتيب ليطابق مسار الـ dispatch نفسه: الحجز أولًا، ثم الـ claim،
فالـ index الفريد `idx_orch_one_live_assignment` هو الذي يقرر هل لهذه الدورة أن تعمل:

```
aid = "as_" + uuid4
try:
    store.create_assignment(aid, task_id, SYSTEM_WORKER, state=RESERVED)
except DuplicateActiveAssignment:
    store.event("terminate_blocked", ...)   # kind, reason, blocked_by
    return False
claimed = core.claim(SYSTEM_WORKER, task_id)     # لا يُنفَّذ إطلاقًا عند التكرار
```

- عند وجود Assignment نشط: **لا claim، لا attempt إضافي، لا Assignment إضافي،
  لا `core.fail`، ولا تغيير في حالة المهمة** — يتوقف المسار ويُسجَّل حدث
  `terminate_blocked` بالسبب والنوع (متوافق مع تصميم الـ Audit الحالي، ولا يغيّر
  أي schema).
- في المسار الطبيعي: الحجز يُنشأ `RESERVED` ثم يُنقل إلى `ACTIVE` مع
  attempt/attempt_id/fence بعد نجاح الـ claim، ثم `FAILED` بعد `core.fail` —
  نفس نمط `_start_attempt` حرفيًا، فسلسلة الـ Audit قابلة لإعادة البناء كما كانت.
- إن رُفض الـ claim (`TaskError`) أو أعاد `None` (المهمة لم تعد في الـ queue):
  الحجز يُنهى `LOST_RACE` فلا يبقى Assignment حي معلّق بلا attempt.
- إن فشل `core.fail` بعد claim ناجح: الحجز يُنهى `ABANDONED` بدلًا من إبقاء
  Assignment حي يشير إلى attempt لم نستطع إنهاءه؛ الـ lease ينتهي وTaskCore
  يعيد المهمة إلى الـ queue بنفسه.
- TaskCore ما زال مصدر الحقيقة لحالة المهمة، و`check_invariants` تُراجع الآن
  كل Assignment حي مقابل حالة مهمته.

## 2) الملفات التي تغيرت

| الملف | التغيير |
|---|---|
| `orchestrator/orchestrator.py` | `tick()`: نقل الاسترجاع المؤجل داخل `_OwnershipKeeper`. `_terminate_queued()`: الحجز قبل الـ claim والتوقف عند `DuplicateActiveAssignment`، وإنهاء الحجز عند رفض الـ claim، و`ABANDONED` عند فشل الإنهاء. تحديث docstrings. |
| `tests/test_p2_recovery_terminate_hardening.py` | ملف اختبارات جديد (7 اختبارات). |
| `TEST_RESULTS_P2_recovery_terminate.txt` | سجل التشغيل الكامل + نتائج السيناريوهات. |
| `verify_scenarios.py` | سكربت تحقق مستقل يشغّل ستة سيناريوهات ويطبع `check_invariants()` لكل منها. |
| `p2-recovery-terminate-report.md` | هذا التقرير. |

لم يتغير أي ملف آخر. `taskcore/` لم يُمسّ في هذه الجولة (ولا حاجة له: الإصلاحان
في طبقة الـ orchestrator)، وأرشيف P1 لم يتغير إطلاقًا.

## 3) تفاصيل الاختبارات الجديدة

`tests/test_p2_recovery_terminate_hardening.py` — 7 اختبارات.

**مجموعة 1: الحماية أثناء Recovery**

1. `test_deferred_recovery_is_renewed_while_it_runs` — `start(recover=False)` ثم
   `_recover` صناعي ينام 1.5s والـ TTL ‏0.8s، والـ tick في خيط. أثناء الاسترجاع:
   صف الملكية ما زال لهذا المالك، و`heartbeat_at` يتقدم (تجديد فعلي)، ومحاولة
   `start()` من Orchestrator ثانٍ تُرفض بـ `OwnershipError`. بعد الانتهاء:
   `_recovered=True`، الملكية سليمة، `check_invariants() == []`.
2. `test_recovery_lost_mid_flight_is_not_marked_done` — استرجاع مؤجل مع حذف صف
   الملكية في منتصفه (انتهاء + استحواذ خارجي). `tick()` يرفع `OwnershipError`،
   ولا تُكتب أي كتابة (المهمة اليتيمة **لم** تُعتمد: `store.task_ids()` فارغة)،
   و`_recovered` يبقى `False` فلا يُعتبر الاسترجاع مكتملًا، ولا Assignment يُنشأ.

**مجموعة 2: `_terminate_queued` مع Assignment نشط**

3. `test_no_claim_when_a_live_assignment_exists` — مهمة منتهية المهلة + حجز قديم
   حي: لا claim (attempts=0، attempt_id=None)، المهمة تبقى `queued`، لا
   `failed_terminal`، ويوجد حدث `terminate_blocked` واحد بنوع `deadline_exceeded`.
4. `test_no_extra_assignment_and_state_stays_consistent` — لا Assignment ثانٍ،
   والحجز القديم يبقى `RESERVED` وحده، ولا يوجد Assignment حي معلّق على مهمة
   طرفية، و`check_invariants() == []`.
5. `test_leftover_reservation_clears_and_the_deadline_still_terminates` — بعد
   التوقف، إعادة تشغيل تُنظّف الحجز القديم (RESERVED → LOST_RACE) ثم إنهاء المهلة
   يعمل طبيعيًا: المهمة `failed` وكل الـ Assignments طرفية — أي لا تعليق دائم.
6. `test_deadline_termination_without_a_live_assignment_is_unchanged` — المسار
   الطبيعي كما كان: `report.failed == 1`، المهمة `failed`، attempts=1،
   Assignment واحد `FAILED` بـ `failure_kind=deadline_exceeded`، لا live
   assignments، حدث `failed_terminal` واحد.
7. `test_reservation_that_cannot_claim_leaves_nothing_live` — claim يعيد `None`:
   الحجز يُنهى `LOST_RACE`، المهمة تبقى `queued` بلا attempts، ولا Assignment حي.

**إثبات أن الاختبارات تكشف الثغرة فعلًا:** شُغّلت نفس الاختبارات على كود v3
قبل الإصلاح: **6 من 7 تفشل** (5 failures + 1 error). الاختبار الوحيد الذي ينجح
على الكود القديم هو رقم 6، وهو مقصود: يثبت أن المسار الطبيعي لم يتغير.

## 4) نتائج الاختبارات الفعلية

البيئة: Python 3.10.12، `unittest`، تشغيل كامل من جذر P2.

| الحزمة | Passed | Failed |
|---|---|---|
| test_core | 23 | 0 |
| test_final_audit | 14 | 0 |
| test_hardening | 54 | 0 |
| test_orch_cli | 4 | 0 |
| test_orch_invariants | 20 | 0 |
| test_orch_lifecycle | 34 | 0 |
| test_orch_models | 18 | 0 |
| test_orch_process | 12 | 0 |
| test_orch_recovery | 9 | 0 |
| test_orch_registry | 18 | 0 |
| test_orch_review_fixes | 24 | 0 |
| test_orch_scheduler | 22 | 0 |
| test_orch_stability | 8 | 0 |
| test_orch_store | 23 | 0 |
| test_p2_ownership_and_deps | 13 | 0 |
| test_p2_ownership_hardening | 6 | 0 |
| test_p2_recovery_terminate_hardening (جديد) | 7 | 0 |
| **مجموع P2** | **309** | **0** |

`Ran 309 tests … OK`. لم يُحذف أو يُخفَّف أو يُعدَّل أي اختبار قديم: 302 اختبار
سابق كما هي، زائد 7 جديدة. الاختبارات الجديدة شُغّلت ثلاث مرات متتالية للتأكد من
عدم وجود هشاشة توقيتية: 7/7 OK في كل مرة.

## 5) نتائج P2 وP1 كاملة

- **P2 (v4):** 309 اختبارًا، كلها OK (الجدول أعلاه).
- **P1 (أرشيف v3، دون أي تعديل):** test_core ‏23 + test_final_audit ‏5 +
  test_hardening ‏54 = **82 اختبارًا، كلها OK** (`Ran 82 tests … OK`).
  لا Regression: نسخة `taskcore/core.py` مطابقة بايتًا ببايت بين الأرشيفين.

## 6) نتيجة `check_invariants()`

ستة سيناريوهات، كلها `[]` (السجل في `TEST_RESULTS_P2_recovery_terminate.txt`،
والسكربت `verify_scenarios.py`):

| السيناريو | `check_invariants()` |
|---|---|
| S1 تحقق طويل داخل `tick` مع تجديد الملكية | `[]` (المهمة `completed`) |
| S2 استرجاع مؤجل بعد `start(recover=False)` | `[]` (اعتُمدت المهمة اليتيمة) |
| S3 فقدان الملكية أثناء الاسترجاع المؤجل | `[]` (`OwnershipError`، لا كتابة، `_recovered=False`) |
| S4 إنهاء ممنوع بسبب Assignment حي | `[]` (`queued`، attempts=0، live=1) |
| S5 إنهاء المهلة في المسار الطبيعي | `[]` (`failed`، attempts=1) |
| S6 استحواذ شرعي بعد انتهاء الـ lease | `[]` (كتابة المالك القديم مرفوضة) |

## 7) مخاطر وقيود متبقية

- الـ keeper يجدد بمدار الجدار. عملية مجمّدة بالكامل (SIGSTOP) أطول من الـ TTL
  تفقد ملكيتها فعلًا لأن خيط التجديد يتجمد معها — وهذا مقصود ولم يتغير؛ الـ fence
  يرفض كتاباتها بعد الاستيقاظ، والمالك الجديد يسترجع عبر المسار المعتاد.
- عند فقدان الملكية أثناء الاسترجاع يرفع الـ tick ‏`OwnershipError` بعد أن يكون
  جزء من الاسترجاع قد بدأ؛ كل كتابة ذرية داخل معاملتها، فلا نصف-كتابة (تم التحقق:
  صفر كتابات بعد الفقد، و`_recovered` يبقى `False` فيُعاد الاسترجاع لاحقًا).
- مسار `terminate_blocked` يترك المهمة في الـ queue مع Assignment حي يملكه غيرنا.
  لا تعليق دائم: إما أن ينهيها مالك الـ Assignment، أو ينظّفها الـ reconciliation
  عند أول `start()` ثم تُنهى المهلة في الـ tick التالي (مُختبَر). الثمن المحتمل
  تأخير إنهاء المهلة دورةً واحدة، لا فقدانها.
- ترتيب «حجز ثم claim» يعتمد على الـ index الفريد على الـ Assignments الحية، وهو
  نفس الأساس الذي يعتمد عليه الـ dispatch؛ التسلسل بين العمليات يأتي من
  `BEGIN IMMEDIATE` كما كان.
- حدث `terminate_blocked` جديد في سجل الـ Audit. لا تغيير في schema، لكن أي قارئ
  خارجي للسجل يجب أن يتوقعه ضمن أنواع الأحداث.
- الـ fence يحمي الكتابة عبر `OrchestrationStore` و`TaskCore` فقط؛ من يفتح ملف
  SQLite مباشرة يظل خارج نطاق الحماية — نفس حدود الثقة السابقة، لم تتغير.
- اختبارات التوقيت (TTL صغير + sleeps) خيطية داخل عملية واحدة؛ شُغّلت ثلاث
  مرات دون فشل، لكنها تبقى حساسة لحمل الجهاز الشديد.

## 8) تأكيد صريح

لم يُنفَّذ أي تغيير خارج نطاق النقطتين المطلوبتين:

- لا تغيير في TaskCore ولا في P1 (لم يُفتح أي ملف من `taskcore/` ولا من أرشيف P1).
- لا تغيير في E1/E2 السابقين، ولا في Ownership Token، ولا في Wall Clock expiry،
  ولا في Transactional Fencing، ولا في الـ Audit أو الـ invariants (لم يُعطَّل
  أي فحص).
- لا حذف أو تخفيف أو تعديل لأي اختبار قائم (302 سابقًا كما هي، والعدد الكلي 309).
- لا Refactoring واسع ولا تغييرات تجميلية: هانكان فقط في ملف واحد.
- لم يبدأ P3، ولا Deployment، ولا Installation، ولا أي External Integration.
