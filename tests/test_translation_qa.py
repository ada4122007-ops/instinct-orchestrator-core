"""Translation accuracy QA as a gate check: real khutba sample, fail-closed behaviour, wiring."""
import os
import sys
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, ROOT)
from orchestrator import gate, translation_qa as tqa  # noqa: E402

SAMPLE = os.path.join(ROOT, "translation_qa", "sample")


def read(name):
    return open(os.path.join(SAMPLE, name), encoding="utf-8").read()


def empty_scripture():
    """No corpora: stands in for the 30 MB Quran/hadith data, which CI does not have."""
    mt = tqa._load_mtqa()
    s = mt.Scripture.__new__(mt.Scripture)
    s.qw, s.qstart, s.qref, s.qen, s.qidx = [], [], [], [], {}
    s.hw, s.hstart, s.href, s.hen, s.hidx = [], [], [], [], {}
    return s


def srt(rows):
    return "\n".join("%d\n00:00:%02d,000 --> 00:00:%02d,900\n%s\n" % (i + 1, i * 2, i * 2, t)
                     for i, t in enumerate(rows))


AR = ["نحن نصلي في المسجد كل يوم", "ونقرأ الكتاب مع الأطفال", "ثم نرجع إلى البيت"]
EN = ["We pray in the mosque every day", "and we read the book with the children", "then we go back home"]


def bt(provider="mymemory", rows=AR):
    return {"provider": provider, "segments": [{"n": i + 1, "ar": t} for i, t in enumerate(rows)]}


class TQA(unittest.TestCase):
    def setUp(self):
        tqa.SCRIPTURE_LOADER = empty_scripture
        tqa._scripture = None

    def tearDown(self):
        tqa.SCRIPTURE_LOADER = None
        tqa._scripture = None

    def spec(self, **kw):
        d = {"source_srt": srt(AR), "forward_provider": "google-gtx", "back_translation": bt()}
        d.update(kw)
        return tqa.parse_spec(d)

    def test_clean_translation_passes_with_the_human_gate_noted(self):
        r = tqa.run(self.spec(), srt(EN))
        self.assertTrue(r["passed"], r["detail"])
        self.assertIn("human yes", r["detail"])

    def test_real_khutba_sample_fails_on_god_for_allah(self):
        spec = tqa.parse_spec({"source_srt": read("khutba_ar.srt"), "forward_provider": "google-gtx",
                               "back_translation": bt()})
        r = tqa.run(spec, read("khutba_en.srt"))
        self.assertFalse(r["passed"])
        self.assertIn("BLOCKER", r["detail"])
        self.assertIn("NOT PUBLISHABLE", r["verdict"])

    def test_missing_back_translation_never_passes(self):
        d = self.spec(auto_back_translate=False)
        d.pop("back_translation")
        r = tqa.run(d, srt(EN))
        self.assertFalse(r["passed"])
        self.assertIn("did not run", r["report"])

    def test_automatic_back_translation_uses_a_different_provider_and_passes(self):
        calls = []
        def fake(prov, text, lang):
            calls.append((prov, lang))
            return dict(zip(EN, AR))[text]
        tqa.BACK_TRANSLATOR = fake
        try:
            d = self.spec()
            d.pop("back_translation")
            r = tqa.run(d, srt(EN))
        finally:
            tqa.BACK_TRANSLATOR = None
        self.assertTrue(r["passed"], r["detail"])
        self.assertEqual({c[0] for c in calls}, {"mymemory"})
        self.assertEqual(len(calls), 3)

    def test_automatic_back_translation_failure_or_quota_fails_closed(self):
        d = self.spec()
        d.pop("back_translation")
        for fake in (lambda p, t, l: (_ for _ in ()).throw(RuntimeError("network down")),
                     lambda p, t, l: "MYMEMORY WARNING: YOU USED ALL AVAILABLE FREE TRANSLATIONS",
                     lambda p, t, l: ""):
            tqa.BACK_TRANSLATOR = fake
            try:
                r = tqa.run(d, srt(EN))
            finally:
                tqa.BACK_TRANSLATOR = None
            self.assertFalse(r["passed"])
            self.assertIn("could not run", r["detail"])

    def test_automatic_back_translation_switches_provider_when_forward_is_mymemory(self):
        seen = []
        tqa.BACK_TRANSLATOR = lambda p, t, l: seen.append(p) or "x"
        try:
            d = self.spec(forward_provider="mymemory")
            d.pop("back_translation")
            tqa.run(d, srt(EN))
        finally:
            tqa.BACK_TRANSLATOR = None
        self.assertEqual(set(seen), {"google-gtx"})

    def test_back_translation_from_same_provider_is_rejected(self):
        r = tqa.run(self.spec(back_translation=bt("google-gtx")), srt(EN))
        self.assertFalse(r["passed"])

    def test_god_for_allah_is_a_blocker(self):
        r = tqa.run(self.spec(), srt(["We pray to God in the mosque every day"] + EN[1:]))
        self.assertFalse(r["passed"])
        self.assertGreaterEqual(r["counts"]["blocker"], 1)

    def test_dropped_segment_and_timing_change_fail(self):
        self.assertFalse(tqa.run(self.spec(), srt(EN[:2]))["passed"])
        shifted = srt(EN).replace("00:00:02,000", "00:00:03,000", 1)
        self.assertFalse(tqa.run(self.spec(), shifted)["passed"])

    def test_model_review_can_fail_but_never_rescue(self):
        r = tqa.run(self.spec(model_review=[{"seg": 2, "verdict": "review", "note": "meaning shifted"}]), srt(EN))
        self.assertFalse(r["passed"])
        self.assertIn("REVIEW 1", r["detail"])

    def test_unreadable_answer_and_missing_corpora_fail_closed(self):
        self.assertFalse(tqa.run(self.spec(), "not a subtitle file")["passed"])
        tqa.SCRIPTURE_LOADER = None
        tqa._scripture = None
        mt = tqa._load_mtqa()
        old = mt.DATA
        mt.DATA = os.path.join(ROOT, "no-such-data-dir")
        try:
            r = tqa.run(self.spec(), srt(EN))
        finally:
            mt.DATA = old
        self.assertFalse(r["passed"])
        self.assertIn("corpora not built", r["detail"])

    def test_spec_validation(self):
        for bad in (None, {}, {"source_srt": "x", "forward_provider": "a"},
                    {"source_srt": srt(AR)}, {"source_srt": srt(AR), "forward_provider": "a", "bogus": 1},
                    {"source_srt": srt(AR), "forward_provider": "a", "back_translation": {"provider": "x"}}):
            with self.assertRaises(ValueError):
                tqa.parse_spec(bad)

    def test_wired_into_the_gate(self):
        checks = gate.parse_checks({"translation_qa": {"source_srt": srt(AR), "forward_provider": "google-gtx",
                                                       "back_translation": bt()}})
        ok = gate.run_checks(checks, {"answer": srt(EN)})
        self.assertEqual([c["check"] for c in ok], ["translation_qa"])
        self.assertTrue(ok[0]["passed"], ok[0]["detail"])
        bad = gate.run_checks(checks, {"answer": srt(EN[:1] + ["He said Moses was there"] + EN[2:])})
        self.assertFalse(bad[0]["passed"])
        # the reviewer is skipped when a code check failed, so a model cannot outvote it
        res = gate.evaluate("translate", checks, {"answer": srt(EN[:2])}, reviewer=None)
        self.assertFalse(res["verified"])


if __name__ == "__main__":
    unittest.main()
