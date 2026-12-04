"""Translation accuracy QA as a gate check (Arabic Islamic video text -> another language).

Wraps the vendored tool in ``translation_qa/`` (mtqa.py, glossary, memory, template). A task
file asks for it with a ``translation_qa`` object::

    {"source_srt": "<Arabic SRT/VTT text>",
     "forward_provider": "google-gtx",            # who produced the translation
     "back_translation": {"provider": "...", "segments": [{"n": 1, "ar": "..."}]},
     "model_review": [{"seg": 3, "verdict": "review", "note": "..."}],   # optional
     "target_lang": "en",                          # optional, used by the automatic back-translation
     "auto_back_translate": true}                  # optional, default true

When ``back_translation`` is not supplied, the check makes one itself: it translates the answer
back to Arabic with a provider that is NOT the forward provider (google-gtx <-> mymemory). If
that cannot be done (network down, quota, provider error) the task fails. Supplying your own
back_translation still works and wins. Set ``auto_back_translate`` to false to require a
supplied one.

The worker's answer must be the translated SRT/VTT text. The check passes only when the
report has NO blocker and NO review item. Anything else fails with the counts and the first
problems, and the full report is kept in the result detail. A pass is "automatic checks
passed", never publication approval: nothing is published without the report AND Abdallah's
yes (translation_qa/PROCEDURE.md). Every failure to run (scripture corpora not built, bad
input, missing or failed back-translation) is a fail, never a pass. Standard library only. The
network is used only for the automatic back-translation.
"""
import copy
import os
import re
import sys
import tempfile
import time

HERE = os.path.dirname(os.path.abspath(__file__))
QA_DIR = os.path.join(os.path.dirname(HERE), "translation_qa")
THR = {"block_lo": 0.3, "block_hi": 4.0, "rev_lo": 0.6, "rev_hi": 2.6}

_mtqa = None
_scripture = None
# Tests (or a service with the corpora elsewhere) can replace this loader.
SCRIPTURE_LOADER = None
# Tests replace this; signature (provider_name, text, target_lang) -> Arabic text.
BACK_TRANSLATOR = None


def _load_mtqa():
    global _mtqa
    if _mtqa is None:
        if QA_DIR not in sys.path:
            sys.path.insert(0, QA_DIR)
        import mtqa
        _mtqa = mtqa
    return _mtqa


def parse_spec(spec):
    """Validate the ``translation_qa`` object. Raises ValueError. Returns a clean copy."""
    if not isinstance(spec, dict):
        raise ValueError("translation_qa must be an object")
    extra = set(spec) - {"source_srt", "forward_provider", "back_translation", "model_review", "title", "target_lang", "auto_back_translate"}
    if extra:
        raise ValueError("translation_qa: unknown field(s) %s" % ", ".join(sorted(extra)))
    src = spec.get("source_srt")
    if not isinstance(src, str) or "-->" not in src:
        raise ValueError("translation_qa.source_srt must be the Arabic SRT/VTT text")
    fwd = spec.get("forward_provider")
    if not isinstance(fwd, str) or not fwd.strip():
        raise ValueError("translation_qa.forward_provider must name who produced the translation")
    out = {"source_srt": src, "forward_provider": fwd.strip()}
    bt = spec.get("back_translation")
    if bt is not None:
        if (not isinstance(bt, dict) or not isinstance(bt.get("provider"), str) or not bt["provider"].strip()
                or not isinstance(bt.get("segments"), list)
                or not all(isinstance(s, dict) and isinstance(s.get("n"), int) and isinstance(s.get("ar"), str)
                           for s in bt["segments"])):
            raise ValueError("translation_qa.back_translation needs a provider and segments [{n, ar}]")
        out["back_translation"] = {"provider": bt["provider"].strip(), "segments": copy.deepcopy(bt["segments"])}
    mr = spec.get("model_review")
    if mr is not None:
        if not isinstance(mr, list) or not all(
                isinstance(x, dict) and isinstance(x.get("seg"), int)
                and x.get("verdict") in ("blocker", "review", "ok") and isinstance(x.get("note"), str) for x in mr):
            raise ValueError("translation_qa.model_review must be [{seg, verdict, note}]")
        out["model_review"] = copy.deepcopy(mr)
    tl = spec.get("target_lang", "en")
    if not isinstance(tl, str) or not re.fullmatch(r"[a-zA-Z]{2,3}(-[a-zA-Z]{2,4})?", tl):
        raise ValueError("translation_qa.target_lang must be a language code such as en")
    out["target_lang"] = tl
    ab = spec.get("auto_back_translate", True)
    if not isinstance(ab, bool):
        raise ValueError("translation_qa.auto_back_translate must be true or false")
    out["auto_back_translate"] = ab
    if "title" in spec:
        out["title"] = str(spec["title"])[:120]
    return out


def _get_scripture():
    global _scripture
    if _scripture is None:
        if SCRIPTURE_LOADER is not None:
            _scripture = SCRIPTURE_LOADER()
        else:
            mt = _load_mtqa()
            need = os.path.join(mt.DATA, "scripture_index.pkl")
            if not os.path.exists(need) and not os.path.exists(os.path.join(mt.DATA, "quran_ar.json")):
                raise RuntimeError("scripture corpora not built: run `python3 translation_qa/mtqa.py build-data` "
                                   "once on this machine")
            _scripture = mt.Scripture()
    return _scripture


def _parse_text(mt, text):
    with tempfile.NamedTemporaryFile("w", suffix=".srt", delete=False, encoding="utf-8") as f:
        f.write(text)
        path = f.name
    try:
        return mt.parse_subs(path)
    finally:
        os.unlink(path)


def _auto_back_translate(mt, spec, tr):
    """Translate the answer back to Arabic with a provider other than the forward one.
    Raises on any problem (the caller turns that into a failure)."""
    fwd = spec["forward_provider"].strip().lower()
    names = [n for n in mt.PROVIDERS if n.lower() != fwd]
    if not names:
        raise RuntimeError("no back-translation provider differs from the forward provider")
    name = names[0]
    fn = BACK_TRANSLATOR or (lambda prov, text, lang: mt.PROVIDERS[prov](text, lang, "ar"))
    segs = []
    for seg in tr:
        ar = fn(name, seg["text"], spec.get("target_lang", "en"))
        if not isinstance(ar, str) or (seg["text"].strip() and not ar.strip()):
            raise RuntimeError("provider %s returned nothing for segment %d" % (name, seg["n"]))
        if "MYMEMORY WARNING" in ar.upper() or "QUERY LENGTH LIMIT" in ar.upper():
            raise RuntimeError("provider %s refused (quota or length limit) at segment %d" % (name, seg["n"]))
        segs.append({"n": seg["n"], "ar": ar})
        if not BACK_TRANSLATOR:
            time.sleep(0.4)
    return {"provider": name, "segments": segs}


def run(spec, translated_text):
    """Run every layer. Returns {passed, detail, counts, verdict, report}. Never raises."""
    try:
        mt = _load_mtqa()
        ar = _parse_text(mt, spec["source_srt"])
        tr = _parse_text(mt, translated_text or "")
        if not ar:
            return _fail("the Arabic source has no readable segments")
        if not tr:
            return _fail("the answer is not a readable SRT/VTT translation (no timed segments)")
        scr = _get_scripture()
        g = mt.load_glossary(os.path.join(QA_DIR, "glossary.json"))
        meta = {"forward_provider": spec["forward_provider"], "glossary_version": g["version"]}
        bt = spec.get("back_translation")
        if not bt and spec.get("auto_back_translate", True):
            bt = _auto_back_translate(mt, spec, tr)
        bts = [bt] if bt else []
        mr = {}
        for x in spec.get("model_review", []):
            mr.setdefault(x["seg"], []).append(x)
        opts = {"tm": mt.load_memory(os.path.join(QA_DIR, "translation_memory.json")),
                "ref": mt.load_memory(os.path.join(QA_DIR, "reference_set.json")),
                "tol": 0, "thr": THR, "model_review": mr}
        r = mt.run_checks(ar, tr, g, scr, bts, meta, opts)
        verdict = mt.verdict_text(r)
        md = mt.render_report(r, meta, os.path.join(QA_DIR, "report_template.md"),
                              spec.get("title") or "translation")
    except Exception as exc:  # fail closed: "could not check" is never a pass
        return _fail("translation QA could not run: %s: %s" % (type(exc).__name__, exc))
    c = r["counts"]
    gblk = [f for f in r["global"] if f["sev"] == "blocker"]
    first = []
    for f in gblk:
        first.append("global: " + f["problem"])
    for s in r["segments"]:
        if s["sev"] != "ok":
            for f in s["findings"]:
                if f["sev"] != "ok":
                    first.append("#%d %s [%s] %s" % (s["n"], f["sev"], f["layer"], f["problem"]))
    clean = not c["blocker"] and not c["review"] and not gblk
    if clean:
        detail = ("translation QA: %d segments, no blocker, no review item (automatic checks only; "
                  "publication still needs a human yes)" % len(r["segments"]))
    else:
        detail = ("translation QA: BLOCKER %d, REVIEW %d, global blockers %d. %s"
                  % (c["blocker"], c["review"], len(gblk), " | ".join(first[:5])))
    return {"passed": clean, "detail": detail, "counts": c, "verdict": verdict, "report": md}


def _fail(why):
    return {"passed": False, "detail": "translation QA: " + why, "counts": None, "verdict": "NOT RUN", "report": ""}
