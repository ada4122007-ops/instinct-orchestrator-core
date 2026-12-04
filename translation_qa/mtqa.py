#!/usr/bin/env python3
"""Islamic Guidance translation QA (Arabic -> any language). Python stdlib only.

Subcommands:
  translate      machine-translate an Arabic SRT/VTT (google gtx) -> target SRT + meta.json   (used to make sample/pipeline output)
  backtranslate  translate a translated SRT back to Arabic with a provider and write bt.json
  check          text mode: Arabic SRT/VTT + translated SRT/VTT (+ back-translation) -> severity ranked report
  dubcheck       dubbed-video mode: original Arabic segments + dubbed-audio transcript -> report + verdict
  build-data     download scripture corpora into data/
See PROCEDURE.md for the rules. Exit code: 0 no issue, 1 review items, 2 blockers/incomplete, 3 usage error.
"""
import argparse, bisect, difflib, json, os, pickle, re, sys, time, urllib.parse, urllib.request, datetime, string

HERE = os.path.dirname(os.path.abspath(__file__))
DATA = os.path.join(HERE, "data")
SEV = {"blocker": 3, "review": 2, "ok": 1}

# ---------------------------------------------------------------- text utils
AR_DIAC = re.compile("[\u0610-\u061A\u064B-\u065F\u0670\u06D6-\u06ED\u0640\u200c\u200d\u200e\u200f]")
ALIAS = {"الصلوه": "الصلاه", "الزكوه": "الزكاه", "الحيوه": "الحياه", "الصلوات": "الصلاه"}
def norm_ar(s):
    s = AR_DIAC.sub("", s)
    s = (s.replace("أ", "ا").replace("إ", "ا").replace("آ", "ا").replace("ٱ", "ا").replace("ى", "ي")
          .replace("ة", "ه").replace("ؤ", "و").replace("ئ", "ي").replace("ء", ""))
    s = re.sub(r"[^\u0621-\u064A0-9\u0660-\u0669\uFDFA\s]", " ", s)
    s = re.sub(r"\s+", " ", s).strip()
    return " ".join(ALIAS.get(w, w) for w in s.split())
ARABIC_LETTER = re.compile("[\u0600-\u06FF\u0750-\u077F\uFB50-\uFD3D\uFD40-\uFDF9\uFE70-\uFEFF]")
def ar_leftover(s):
    s = s.replace("\uFDFA", "")
    return ARABIC_LETTER.findall(s)
def norm_en(s):
    s = s.lower().replace("’", "'")
    s = re.sub(r"[\[\]\(\)]", " ", s)
    s = re.sub(r"[^\w\s]", " ", s)
    return s.split()
def words_ar(s): return norm_ar(s).split()
def tc(ms):
    h, r = divmod(ms, 3600000); m, r = divmod(r, 60000); s, ms = divmod(r, 1000)
    return "%02d:%02d:%02d,%03d" % (h, m, s, ms)

# ---------------------------------------------------------------- subtitle IO
TIME = re.compile(r"((?:\d+:)?\d+:\d+[.,]\d+)\s*-->\s*((?:\d+:)?\d+:\d+[.,]\d+)")
def _ms(t):
    t = t.replace(",", ".").split(":")
    t = [float(x) for x in t]
    while len(t) < 3: t.insert(0, 0.0)
    return int(round((t[0] * 3600 + t[1] * 60 + t[2]) * 1000))
def parse_subs(path):
    with open(path, encoding="utf-8-sig") as fh: txt = fh.read().replace("\r\n", "\n")
    segs = []
    for block in re.split(r"\n\s*\n", txt.strip()):
        lines = [l for l in block.split("\n")]
        ti = next((i for i, l in enumerate(lines) if TIME.search(l)), None)
        if ti is None: continue
        m = TIME.search(lines[ti])
        text = " ".join(l.strip() for l in lines[ti + 1:] if l.strip())
        text = re.sub(r"<[^>]+>", "", text).strip()
        segs.append({"n": len(segs) + 1, "start": _ms(m.group(1)), "end": _ms(m.group(2)), "text": text})
    return segs
def write_srt(path, segs):
    with open(path, "w", encoding="utf-8") as f:
        for s in segs:
            f.write("%d\n%s --> %s\n%s\n\n" % (s["n"], tc(s["start"]), tc(s["end"]), s["text"]))

# ---------------------------------------------------------------- providers
def _get(url, timeout=30):
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
    return urllib.request.urlopen(req, timeout=timeout).read().decode("utf-8")
def gtx(text, sl, tl):
    if not text.strip(): return ""
    url = "https://translate.googleapis.com/translate_a/single?client=gtx&sl=%s&tl=%s&dt=t&q=%s" % (sl, tl, urllib.parse.quote(text))
    for a in range(3):
        try:
            d = json.loads(_get(url)); return "".join(p[0] for p in d[0] if p and p[0])
        except Exception as e:
            time.sleep(1 + a)
    raise RuntimeError("gtx failed")
def mymemory(text, sl, tl):
    if not text.strip(): return ""
    url = "https://api.mymemory.translated.net/get?q=%s&langpair=%s|%s" % (urllib.parse.quote(text[:480]), sl, tl)
    for a in range(3):
        try:
            d = json.loads(_get(url))
            if d.get("responseStatus") == 200: return d["responseData"]["translatedText"]
        except Exception: pass
        time.sleep(1 + a)
    raise RuntimeError("mymemory failed")
PROVIDERS = {"google-gtx": gtx, "mymemory": mymemory}

def cmd_translate(a):
    segs = parse_subs(a.ar); out = []
    for s in segs:
        out.append(dict(s, text=gtx(s["text"], "ar", a.lang)) ); time.sleep(0.25)
    write_srt(a.out, out)
    json.dump({"forward_provider": "google-gtx", "target_lang": a.lang, "source": os.path.basename(a.ar), "made": datetime.datetime.now().isoformat(timespec="seconds")},
              open(os.path.splitext(a.out)[0] + ".meta.json", "w"), indent=1)
    print("wrote", a.out)

def cmd_backtranslate(a):
    if a.provider == "import":
        d = json.load(open(a.import_file)); assert "provider" in d and "segments" in d
        json.dump(d, open(a.out, "w"), ensure_ascii=False, indent=1); print("imported", a.out); return
    fn = PROVIDERS[a.provider]; segs = parse_subs(a.en); out = []
    for s in segs:
        out.append({"n": s["n"], "ar": fn(s["text"], a.lang, "ar")}); time.sleep(0.4)
    json.dump({"provider": a.provider, "made": datetime.datetime.now().isoformat(timespec="seconds"), "segments": out}, open(a.out, "w"), ensure_ascii=False, indent=1)
    print("wrote", a.out)

# ---------------------------------------------------------------- scripture corpora
def _squash(s): return re.sub(r"\s+", " ", s).strip()
class Scripture:
    def __init__(self):
        cache = os.path.join(DATA, "scripture_index.pkl")
        if os.path.exists(cache):
            self.__dict__.update(pickle.load(open(cache, "rb"))); return
        ar = json.load(open(os.path.join(DATA, "quran_ar.json")))["data"]["surahs"]
        en = json.load(open(os.path.join(DATA, "quran_en_sahih.json")))["data"]["surahs"]
        self.qw, self.qstart, self.qref, self.qen = [], [], [], []
        for sa, se in zip(ar, en):
            for aa, ae in zip(sa["ayahs"], se["ayahs"]):
                t = aa["text"]
                if aa["numberInSurah"] == 1 and sa["number"] not in (1, 9) and t.startswith("بسم الله"):
                    t = " ".join(t.split()[4:])
                self.qstart.append(len(self.qw)); self.qref.append("%d:%d" % (sa["number"], aa["numberInSurah"]))
                self.qw += norm_ar(t).split(); self.qen.append(_squash(ae["text"]))
        self.qidx = {}
        for p in range(len(self.qw) - 3):
            self.qidx.setdefault(hash(tuple(self.qw[p:p + 4])), []).append(p)
        self.hw, self.hstart, self.href, self.hen = [], [], [], []
        for book, key in (("Sahih al-Bukhari", "bukhari_raw.json"), ("Sahih Muslim", "muslim_raw.json")):
            for h in json.load(open(os.path.join(DATA, key)))["hadiths"]:
                self.hstart.append(len(self.hw)); self.href.append("%s %s" % (book, h["idInBook"]))
                self.hw += norm_ar(h["arabic"]).split()
                e = h["english"]; self.hen.append(_squash((e.get("narrator", "") + " " + e.get("text", ""))))
        self.hidx = {}
        for p in range(0, len(self.hw) - 4, 3):
            self.hidx.setdefault(hash(tuple(self.hw[p:p + 5])), []).append(p)
        for k in [k for k, v in self.hidx.items() if len(v) > 60]: del self.hidx[k]
        pickle.dump({k: v for k, v in self.__dict__.items()}, open(cache, "wb"))

def find_runs(T, idx, K, C, minrun, scan=600):
    """greedy longest runs of stream T inside corpus C. returns (t_start, length, [corpus_starts], n_occ)"""
    runs, i, n = [], 0, len(T)
    while i <= n - K:
        occ = idx.get(hash(tuple(T[i:i + K])))
        best = None
        if occ:
            for pos in occ[:scan]:
                if tuple(C[pos:pos + K]) != tuple(T[i:i + K]): continue
                b = 0
                while i - b - 1 >= 0 and pos - b - 1 >= 0 and T[i - b - 1] == C[pos - b - 1] and (not runs or i - b - 1 >= runs[-1][0] + runs[-1][1]): b += 1
                L = K + b
                while i + L - b < n and pos + L - b < len(C) and T[i + L - b] == C[pos + L - b]: L += 1
                st = i - b
                if best is None or L > best[1]: best = (st, L, [pos - b])
                elif L == best[1] and st == best[0]: best[2].append(pos - b)
        if best and best[1] >= minrun:
            runs.append((best[0], best[1], best[2], len(occ))); i = best[0] + best[1]
        else: i += 1
    return runs

def lcr(a, b):
    """longest common contiguous word run length"""
    sm = difflib.SequenceMatcher(None, a, b, autojunk=False)
    return sm.find_longest_match(0, len(a), 0, len(b)).size

MARKERS = [r"قال الله تعالي", r"قال تعالي", r"قال سبحانه", r"قال رسول الله", r"قال النبي", r"قال عليه الصلاه والسلام", r"رواه ال\S+", r"اخرجه", r"متفق عليه",
           r"عن ابي هريره", r"عن ابن عباس", r"عن عمر", r"في الحديث", r"في الايه", r"سوره \S+", r"اية \d+", r"في كتابه العزيز", r"في القران"]
def scripture_layer(segs, scr):
    """returns per-seg list of findings and set of verified segs. Works on the whole transcript stream."""
    stream, owner = [], []
    for s in segs:
        for w in words_ar(s["text"]): stream.append(w); owner.append(s["n"])
    res = {s["n"]: [] for s in segs}; verified = set()
    blocks = []
    for (ts, L, cps, nocc) in find_runs(stream, scr.qidx, 4, scr.qw, 4):
        if L == 4 and nocc > 6: continue
        refs = sorted({bisect.bisect_right(scr.qstart, c) - 1 for c in cps})
        blocks.append(("quran", ts, L, refs, cps))
    for (ts, L, cps, nocc) in find_runs(stream, scr.hidx, 5, scr.hw, 7):
        refs = sorted({bisect.bisect_right(scr.hstart, c) - 1 for c in cps})
        FORM = {"الله", "رسول", "صلي", "عليه", "وسلم", "رضي", "عنه", "عن", "ان", "قال", "النبي", "ابي", "هريره", "فقال", "سئل", "عنها", "عنهم"}
        if sum(1 for w in stream[ts:ts + L] if w not in FORM) < 5: continue
        blocks.append(("hadith", ts, L, refs, cps))
    qr=[(b[1],b[1]+b[2]) for b in blocks if b[0]=='quran']
    blocks=[b for b in blocks if b[0]=='quran' or not any(b[1]<q1 and q0<b[1]+b[2] for q0,q1 in qr)]
    # merge neighbouring quran blocks (verse split by interruptions are rare); keep simple
    for kind, ts, L, refs, cps in sorted(blocks, key=lambda b: b[1]):
        seg_ids = sorted(set(owner[ts:ts + L])); lo, hi = seg_ids[0], seg_ids[-1]
        ar_words = L
        info = {"kind": kind, "segs": (lo, hi), "ar_words": ar_words}
        en_block = " ".join(next(s["tr"] for s in segs if s["n"] == k) for k in range(lo, hi + 1) if True) if all("tr" in s for s in segs) else ""
        E = norm_en(en_block)
        if kind == "quran":
            r = refs[0]; first = r
            # ayahs covered by the run (first candidate)
            c0 = cps[0]; a0 = bisect.bisect_right(scr.qstart, c0) - 1; a1 = bisect.bisect_right(scr.qstart, c0 + L - 1) - 1
            ref = scr.qref[a0] + ("-" + scr.qref[a1] if a1 != a0 else "")
            full = [a for a in range(a0, a1 + 1) if scr.qstart[a] >= c0 and (scr.qstart[a + 1] if a + 1 < len(scr.qstart) else len(scr.qw)) <= c0 + L]
            SI = [w for a in range(a0, a1 + 1) for w in norm_en(scr.qen[a])]
            got = lcr(E, SI)
            other = "" if len(refs) == 1 else " (the same words also occur at %s)" % ", ".join(scr.qref[x] for x in refs[1:4])
            si_text = " ".join(scr.qen[a] for a in range(a0, a1 + 1))
            if full and len(full) == a1 - a0 + 1:
                ok = got >= 0.95 * len(SI); sev = "ok" if ok else "blocker"
            else:
                ok = got >= max(3, 0.75 * L); sev = "review" if ok else "blocker"
            msg = "Quran %s detected (%d Arabic words)%s." % (ref, L, other)
            if sev == "ok": msg += " English matches Saheeh International word for word."
            elif sev == "review": msg += " Partial verse; English reuses Saheeh International wording (%d words in a row). Confirm the excerpt boundaries." % got
            else: msg += " English is NOT the published translation (longest run shared with Saheeh International: %d of %d words). The machine translated scripture." % (got, len(SI))
            fix = "" if sev == "ok" else "Replace the verse with Saheeh International %s: \"%s\"" % (ref, si_text)
            info.update(sev=sev, msg=msg, fix=fix)
        else:
            cands = refs[:3]
            best = max(((lcr(E, norm_en(scr.hen[h])), h) for h in refs[:8]), default=(0, refs[0]))
            got, hb = best
            ok = got >= max(6, 0.75 * L)
            sev = "review" if ok else "blocker"
            names = ", ".join(scr.href[h] for h in cands)
            msg = "Hadith text detected (%d Arabic words), best match: %s." % (L, names)
            if ok: msg += " English reuses the published wording (%d words in a row). Confirm it is the intended hadith." % got
            else: msg += " English is NOT the published translation (longest shared run %d words). The machine translated a hadith." % got
            fix = "" if ok else "Use the published English of %s (sunnah.com wording): \"%s\"" % (scr.href[hb], scr.hen[hb][:700])
            info.update(sev=sev, msg=msg, fix=fix)
        for k in range(lo, hi + 1):
            res[k].append({"layer": "L2 scripture", "sev": info["sev"], "problem": info["msg"] + (" [block spans segments %d-%d]" % (lo, hi) if hi > lo else ""), "fix": info["fix"]})
            if info["sev"] in ("ok", "review"): verified.add(k)
    # markers and brackets with no corpus hit
    hit = {k for k, v in res.items() if v}
    for i, s in enumerate(segs):
        n = s["n"]
        if n in hit: continue
        nearblock = (n - 1 in hit) or (n + 1 in hit)
        a = s["text"]; na = norm_ar(a)
        near = "﴿" in a or "﴾" in a or "«" in a or "»" in a
        mk = [m for m in MARKERS if re.search(m, na)]
        if near and nearblock:
            res[n].append({"layer": "L2 scripture", "sev": "review", "problem": "Quotation marks here and a scripture block in the neighbouring segment: the quotation probably starts or ends in this segment, but this part was not matched. The English of this part must also come from the published translation.", "fix": "Check the segment boundary and use the published translation for the whole quotation."})
        elif near:
            res[n].append({"layer": "L2 scripture", "sev": "blocker", "problem": "Marked as a quotation (brackets) but no match in the Quran/hadith corpora. Could be a verse with unusual spelling or a hadith not in Bukhari/Muslim.", "fix": "Identify the source by hand and use its published English translation."})
        elif mk:
            res[n].append({"layer": "L2 scripture", "sev": "review", "problem": "Introduces a Quran/hadith quotation ('%s') but no text from the corpora was matched in this or nearby segments. It may be a paraphrase or a source not in the corpora." % re.search(mk[0], na).group(0), "fix": "Check by hand whether scripture is quoted here. If yes, use the published translation."})
    return res, verified

# ---------------------------------------------------------------- glossary layer
def load_glossary(path):
    g = json.load(open(path, encoding="utf-8"))
    for e in g["entries"]: e["_ar"] = [re.compile(p) for p in e["ar"]]
    return g
def has_term(e, en):
    if "en_regex" in e: return re.search(e["en_regex"], en) is not None
    return re.search(r"(?<![A-Za-z])" + re.escape(e["en"]) + r"(?![A-Za-z])", en) is not None
def glossary_layer(seg, g, scripture_ok):
    ar = norm_ar(seg["text"]); en = seg["tr"]; out = []
    pre = " ".join(norm_ar(seg.get("prev_ar", "")).split()[-5:]); post = " ".join(norm_ar(seg.get("next_ar", "")).split()[:5])
    win = (pre + " " if pre else "") + ar + (" " + post if post else ""); lo = len(pre) + 1 if pre else 0; hi = lo + len(ar)
    en_ctx = " ".join([seg.get("prev_en", ""), en, seg.get("next_en", "")])
    ar_noallah = re.sub(r"ورحمه الله وبركاته|صلي الله عليه( و\S+)? وسلم", " ", ar)  # الله inside the greeting/salawat is covered by those entries
    def own_match(e):
        for p in e["_ar"]:
            if p.search(ar_noallah if e["id"] == "allah" else ar): return True
            if (" " in p.pattern or "\\s" in p.pattern):
                for m in p.finditer(win):
                    if lo <= m.start() < hi: return True
        return False
    matched = {e["id"]: own_match(e) for e in g["entries"]}
    def cap(sev): return "review" if (scripture_ok and sev == "blocker") else sev
    def quoted(e): return scripture_ok and (e["id"] == "allah" or e["id"].startswith("p_") or e["id"] in ("isa_christ",))  # wording of the published translation, not an error
    note = " (inside a verified Quran/hadith quotation: wording belongs to the published translation)" if scripture_ok else ""
    for e in g["entries"]:
        m = matched[e["id"]]
        if m and (not e.get("requires_context") or matched.get(e["requires_context"])) and not has_term(e, en_ctx if (" " in "".join(e["ar"]) or "\\s" in "".join(e["ar"])) else en):
            exp = e.get("en_regex") or e["en"]
            if quoted(e): continue
            out.append({"layer": "L1 glossary", "sev": cap(e["missing_severity"]), "problem": "Glossary term '%s' is in the Arabic but the fixed English form is missing from the translation%s." % (e["id"], note),
                        "fix": "Use exactly: %s" % exp})
        for f in e.get("forbidden", []):
            hit = re.search(f["re"], en)
            if hit and quoted(e):
                out.append({"layer": "L1 glossary", "sev": "ok", "problem": "Quoted wording, not an error: '%s' is how the published translation (Saheeh International / sunnah.com) renders this verse or hadith. Scripture is quoted verbatim." % hit.group(0), "fix": ""})
                continue
            if hit:
                sev = f["severity"] if (m or f.get("always")) else "review"
                out.append({"layer": "L1 glossary", "sev": cap(sev), "problem": "Forbidden form '%s' (%s)%s." % (hit.group(0), f["why"], note + ("" if m else "; the Arabic term was not detected here, so this is only a review") if not f.get("always") else note),
                            "fix": "Use the glossary form: %s" % (e.get("en_regex") or e["en"])})
    if matched.get("allah") and not scripture_ok:
        seen = seg.get("_seen")
        for ar_name, tr, mean in g["names_of_allah"]["names"]:
            if re.search(r"(?<![ء-ي])(ال|وال|بال)?" + ar_name[2:] + r"(?![ء-ي])", ar) or re.search(r"(?<![ء-ي])" + ar_name + r"(?![ء-ي])", ar):
                if ar_name in ("العلي", "الكبير", "الاول", "الاخر", "الملك") and not re.search(r"(?<![ء-ي])" + ar_name + r"(?![ء-ي])", ar): continue
                has_tr = re.search(r"(?<![A-Za-z-])" + re.escape(tr) + r"(?![A-Za-z])", en)
                if not has_tr:
                    out.append({"layer": "L1 glossary", "sev": cap(g["names_of_allah"]["severity"]), "problem": "Name of Allah '%s' is in the Arabic but the transliteration '%s' is not in the English (names are transliterated, never translated)." % (ar_name, tr), "fix": "Write '%s'%s." % (tr, " (%s) on first mention" % mean if seen is not None and tr not in seen else "")})
                    if seen is not None: seen.add(tr)
                    continue
                gl = re.search(re.escape(tr) + r"\s*\(([^)]*)\)", en)
                first = seen is None or tr not in seen
                if first:
                    if not gl:
                        out.append({"layer": "L1 glossary", "sev": cap(g["names_of_allah"]["gloss_severity"]), "problem": "First mention of %s in this video has no bracketed meaning." % tr, "fix": "Write '%s (%s)'." % (tr, mean)})
                    elif gl.group(1).strip().lower() != mean.lower():
                        out.append({"layer": "L1 glossary", "sev": cap(g["names_of_allah"]["gloss_severity"]), "problem": "Bracketed meaning '%s' after %s differs from the fixed meaning." % (gl.group(1), tr), "fix": "Write '%s (%s)'." % (tr, mean)})
                elif gl:
                    out.append({"layer": "L1 glossary", "sev": cap(g["names_of_allah"]["gloss_severity"]), "problem": "%s was already glossed earlier in this video; the bracket is repeated." % tr, "fix": "Write '%s' alone." % tr})
                if seen is not None: seen.add(tr)
    return out

# ---------------------------------------------------------------- back-translation layer
STOP = set("في من علي الي عن ان انه انها ما هذا هذه ذلك تلك الذي التي الذين هو هي هم نحن انت انا كان كانت يكون لا لم لن ولا قد كل بعد قبل مع او ثم اذا اذ حتي حيث عند لكن بل اي كما هناك هنا ايضا فقط".split())
NEG = {"لا", "لم", "لن", "ليس", "ليست", "ولا", "فلا", "ولم", "ولن", "غير", "بدون"}
def stem(w):
    for p in ("وال", "بال", "كال", "فال", "لل", "ال", "و", "ب", "ل", "ف", "ك", "س"):
        if w.startswith(p) and len(w) - len(p) >= 3: w = w[len(p):]; break
    for sfx in ("ون", "ين", "ات", "ها", "هم", "كم", "نا", "ان"):
        if w.endswith(sfx) and len(w) - len(sfx) >= 3: w = w[:-len(sfx)]; break
    return w
def content(s): return [stem(w) for w in words_ar(s) if w not in STOP and len(w) > 2]
def tokmatch(a, b):
    if a == b: return True
    if len(a) >= 4 and len(b) >= 4 and a[:3] == b[:3] and difflib.SequenceMatcher(None, a, b).ratio() >= 0.6: return True
    return difflib.SequenceMatcher(None, a, b).ratio() >= 0.8
def to_ascii_digits(s): return s.translate({0x660 + i: ord("0") + i for i in range(10)})
def compare_ar(src, back):
    A, B = content(src), content(back)
    if not A or not B: return 0.0, A, [], [], B
    used = set(); missing = []
    for a in A:
        j = next((j for j, b in enumerate(B) if j not in used and tokmatch(a, b)), None)
        if j is None: missing.append(a)
        else: used.add(j)
    extra = [b for j, b in enumerate(B) if j not in used]
    rec = 1 - len(missing) / len(A); prec = len(used) / len(B)
    f1 = 0 if rec + prec == 0 else 2 * rec * prec / (rec + prec)
    return f1, A, missing, extra, B
def backtrans_layer(seg, back_ar, provider, neighbours):
    out = []; src = seg["text"]
    f1, A, missing, extra, B = compare_ar(src, back_ar)
    def orig_words(stems):
        ws = words_ar(src); res = []
        for st in stems:
            for w in ws:
                if stem(w) == st: res.append(w); break
            else: res.append(st)
        return res
    shift = "Words from the original that did not come back: %s. Words that appeared only in the back-translation: %s." % (
        "، ".join(orig_words(missing)) or "none", "، ".join(extra) or "none")
    sn = norm_ar(src).replace("لا اله الا الله", " "); bn = norm_ar(back_ar).replace("لا اله الا الله", " ")
    sneg = [w for w in sn.split() if w in NEG]; bneg = [w for w in bn.split() if w in NEG]
    base = "[%s] back-translation: «%s». Overlap score %.2f." % (provider, back_ar, f1)
    if bool(sneg) != bool(bneg):
        out.append({"layer": "L3 back-translation", "sev": "blocker", "problem": base + " Negation differs: original %s, back-translation %s. The meaning may be reversed." % ("has a negation (%s)" % sneg[0] if sneg else "has none", "has a negation (%s)" % bneg[0] if bneg else "has none"), "fix": "Check the polarity of this sentence against the Arabic."})
    ds = set(re.findall(r"\d+", to_ascii_digits(src))); db = set(re.findall(r"\d+", to_ascii_digits(back_ar)))
    if ds != db:
        out.append({"layer": "L3 back-translation", "sev": "blocker", "problem": base + " Numbers differ: original %s, back-translation %s." % (sorted(ds), sorted(db)), "fix": "Fix the numbers."})
    cs = neighbours.get("sims", [])
    if f1 < 0.2 and len(A) >= 3:
        sev = "blocker"
    elif f1 < 0.45 and len(A) >= 3:
        sev = "review"
    elif f1 < 0.6 and len(A) >= 4:
        sev = "review"
    else: sev = "ok"
    if cs and max(cs) > f1 + 0.2 and max(cs) > 0.4 and sev != "ok":
        out.append({"layer": "L4 structure", "sev": "review", "problem": "The back-translation matches a NEIGHBOURING original segment better than this one: content may have moved between segments (merged/split/shifted)." , "fix": "Compare with segments around this one."})
    if sev != "ok":
        out.append({"layer": "L3 back-translation", "sev": sev, "problem": base + " Meaning may have shifted. " + shift, "fix": "Re-read the Arabic and the English; correct the English if it lost or added meaning."})
    if not any(o["layer"] == "L3 back-translation" for o in out):
        out.append({"layer": "L3 back-translation", "sev": "ok", "problem": base, "fix": ""})
    return out


# ---------------------------------------------------------------- translation memory + human reference set
def chrf(a, b, n=6):
    def grams(t, k):
        t = re.sub(r"\s+", " ", t.lower()); return [t[i:i + k] for i in range(max(0, len(t) - k + 1))]
    ps = []
    for k in range(1, n + 1):
        A, B = grams(a, k), grams(b, k)
        if not A or not B: continue
        from collections import Counter
        ca, cb = Counter(A), Counter(B); ov = sum((ca & cb).values())
        ps.append((ov / len(A), ov / len(B)))
    if not ps: return 0.0
    p = sum(x for x, _ in ps) / len(ps); r = sum(y for _, y in ps) / len(ps)
    return 0 if p + r == 0 else 5 * p * r / (4 * p + r) if False else 2 * p * r / (p + r)
def load_memory(path):
    if not path or not os.path.exists(path): return []
    d = json.load(open(path, encoding="utf-8")); return d.get("entries", [])
def memory_layer(seg, tm, ref):
    out = []; na = norm_ar(seg["text"])
    for e in tm:
        if not e.get("approved_by"): continue
        sim = 1.0 if norm_ar(e["ar"]) == na else difflib.SequenceMatcher(None, norm_ar(e["ar"]), na).ratio()
        if sim >= 0.9 and norm_en(e["en"]) != norm_en(seg["tr"]):
            sev = "blocker" if sim == 1.0 else "review"
            out.append({"layer": "L5 translation memory", "sev": sev, "problem": "Approved translation memory has a different English for %s Arabic (approved by %s on %s): \"%s\"" % ("the same" if sim == 1.0 else "near-identical (%.2f)" % sim, e["approved_by"], e.get("date", "?"), e["en"]), "fix": "Use the approved wording unless Abdallah changes it."})
    for e in ref:
        if not e.get("approved_by"): continue
        if norm_ar(e["ar"]) == na:
            c = chrf(e["en"], seg["tr"])
            if c < 0.6: out.append({"layer": "L5 human reference", "sev": "review", "problem": "Differs from the human reference translation (chrF %.2f): \"%s\"" % (c, e["en"]), "fix": "Prefer the reference wording."})
            else: out.append({"layer": "L5 human reference", "sev": "ok", "problem": "Agrees with the human reference (chrF %.2f)." % c, "fix": ""})
    return out

# ---------------------------------------------------------------- structure layer
def structure_layer(ar, tr, tol, thr):
    glob = []; per = {s["n"]: [] for s in ar}
    pair = {}
    if len(ar) != len(tr):
        glob.append({"layer": "L4 structure", "sev": "blocker", "problem": "Segment count changed: original %d, translation %d. Segments were dropped, added, merged or split." % (len(ar), len(tr)), "fix": "Restore one translated segment per original segment, same order."})
        for s in ar:
            ov = [t for t in tr if min(s["end"], t["end"]) - max(s["start"], t["start"]) > 0]
            if not ov: per[s["n"]].append({"layer": "L4 structure", "sev": "blocker", "problem": "No translated segment overlaps this original segment in time: content dropped.", "fix": "Translate this segment."})
            elif len(ov) > 1: per[s["n"]].append({"layer": "L4 structure", "sev": "blocker", "problem": "Split: %d translated segments cover this one." % len(ov), "fix": "One translated segment per original."})
            else:
                t = ov[0]; also = [x["n"] for x in ar if x is not s and min(x["end"], t["end"]) - max(x["start"], t["start"]) > 0]
                if also: per[s["n"]].append({"layer": "L4 structure", "sev": "blocker", "problem": "Merged: translated segment %d also covers original segment(s) %s." % (t["n"], also), "fix": "One translated segment per original."})
                pair[s["n"]] = t
        for t in tr:
            if not any(min(s["end"], t["end"]) - max(s["start"], t["start"]) > 0 for s in ar):
                glob.append({"layer": "L4 structure", "sev": "blocker", "problem": "Translated segment %d (%s) overlaps no original segment: content added." % (t["n"], t["text"][:60]), "fix": "Remove it."})
    else:
        for s, t in zip(ar, tr):
            pair[s["n"]] = t
            if abs(s["start"] - t["start"]) > tol or abs(s["end"] - t["end"]) > tol:
                per[s["n"]].append({"layer": "L4 structure", "sev": "blocker", "problem": "Timing changed: original %s-%s, translation %s-%s." % (tc(s["start"]), tc(s["end"]), tc(t["start"]), tc(t["end"])), "fix": "Restore original timings."})
    seen = {}
    for s in ar:
        t = pair.get(s["n"])
        if t is None: continue
        en = t["text"]; aw = len(words_ar(s["text"])); ew = len(en.split())
        if not en.strip():
            per[s["n"]].append({"layer": "L4 structure", "sev": "blocker", "problem": "Translation is empty.", "fix": "Translate."})
        left = ar_leftover(en)
        if left:
            per[s["n"]].append({"layer": "L4 structure", "sev": "blocker", "problem": "Untranslated Arabic left in the translation (%d Arabic letters, e.g. '%s')." % (len(left), "".join(left[:12])), "fix": "Translate or transliterate in Latin letters."})
        if aw >= 3 and en.strip():
            r = ew / aw
            if r < thr["block_lo"] or r > thr["block_hi"]:
                per[s["n"]].append({"layer": "L4 structure", "sev": "blocker", "problem": "Length ratio %.2f English words per Arabic word (%d vs %d): content probably %s." % (r, ew, aw, "omitted" if r < 1 else "added"), "fix": "Compare with the Arabic."})
            elif r < thr["rev_lo"] or r > thr["rev_hi"]:
                per[s["n"]].append({"layer": "L4 structure", "sev": "review", "problem": "Length ratio %.2f English words per Arabic word (%d vs %d): possible %s." % (r, ew, aw, "omission" if r < 1 else "addition"), "fix": "Compare with the Arabic."})
        key = en.strip().lower()
        if key and len(key.split()) >= 4 and key in seen:
            per[s["n"]].append({"layer": "L4 structure", "sev": "review", "problem": "Identical English to segment %d: duplicated or shifted content." % seen[key], "fix": "Check both segments."})
        seen.setdefault(key, s["n"])
    return glob, per, pair

# ---------------------------------------------------------------- report
def worst(fs): return max((SEV[f["sev"]] for f in fs), default=1)
def run_checks(ar, tr, g, scr, bts, meta, opts):
    glob = []
    gl, per, pair = structure_layer(ar, tr, opts["tol"], opts["thr"])
    glob += gl
    for s in ar:
        t = pair.get(s["n"]); s["tr"] = t["text"] if t else ""
    sres, verified = scripture_layer(ar, scr)
    # layer 3 provider rule
    fwd = meta.get("forward_provider", "unknown")
    layers_run = {"L1 glossary": True, "L2 scripture": True, "L3 back-translation": False, "L4 structure": True}
    good_bts = []
    for b in bts:
        if b["provider"] == fwd:
            glob.append({"layer": "L3 back-translation", "sev": "blocker", "problem": "Back-translation provider '%s' is the same as the one that produced the English. A different provider is mandatory; this back-translation was ignored." % fwd, "fix": "Use another provider or model."}); continue
        good_bts.append(b)
    if not good_bts:
        glob.append({"layer": "L3 back-translation", "sev": "blocker", "problem": "No valid back-translation supplied: layer 3 did not run. The report is incomplete and the video cannot be published.", "fix": "Run `mtqa.py backtranslate` with a provider different from '%s' (or import a back-translation from another model)." % fwd})
    else: layers_run["L3 back-translation"] = True
    for k in ("L2 scripture",):
        pass
    segs_out = []; name_seen = set()
    for i, s in enumerate(ar):
        n = s["n"]; fs = list(per[n]) + sres[n]
        if s["tr"]:
            s.update(_seen=name_seen, prev_ar=ar[i-1]["text"] if i else "", next_ar=ar[i+1]["text"] if i+1 < len(ar) else "", prev_en=ar[i-1]["tr"] if i else "", next_en=ar[i+1]["tr"] if i+1 < len(ar) else "")
            fs += glossary_layer(s, g, n in verified)
            fs += memory_layer(s, opts.get("tm", []), opts.get("ref", []))
            for b in good_bts:
                back = {x["n"]: x["ar"] for x in b["segments"]}.get(n)
                if back is None: continue
                nb = []
                for j in (i - 1, i + 1):
                    if 0 <= j < len(ar):
                        bk = back; nb.append(compare_ar(ar[j]["text"], bk)[0])
                fs += backtrans_layer(s, back, b["provider"], {"sims": nb} if True else {})
        for rv in opts.get("model_review", {}).get(n, []):
            fs.append({"layer": "L3 model review", "sev": rv["verdict"], "problem": "Independent model review: " + rv["note"], "fix": rv.get("fix", "")})
        sev = {3: "blocker", 2: "review", 1: "ok"}[worst(fs)]
        segs_out.append({"n": n, "start": s["start"], "end": s["end"], "ar": s["text"], "en": s["tr"], "sev": sev, "findings": [f for f in fs if f["sev"] != "ok" or f["layer"] in ("L2 scripture",)], "notes_ok": [f for f in fs if f["sev"] == "ok"]})
    counts = {k: sum(1 for s in segs_out if s["sev"] == k) for k in ("blocker", "review", "ok")}
    return {"segments": segs_out, "global": glob, "counts": counts, "layers_run": layers_run, "forward_provider": fwd, "back_providers": [b["provider"] for b in good_bts]}

def verdict_text(r):
    if r["counts"]["blocker"] or any(f["sev"] == "blocker" for f in r["global"]): return "NOT PUBLISHABLE (blockers present)"
    if r["counts"]["review"]: return "NEEDS HUMAN REVIEW (no blockers, review items open)"
    return "AUTOMATIC CHECKS PASSED"
def render_report(r, meta, template_path, title):
    def seg_md(s):
        out = ["### #%d  [%s - %s]  %s" % (s["n"], tc(s["start"]), tc(s["end"]), s["sev"].upper()), "", "- Arabic: %s" % s["ar"], "- English: %s" % s["en"], ""]
        for f in sorted(s["findings"], key=lambda f: -SEV[f["sev"]]):
            out.append("- **%s [%s]** %s" % (f["sev"].upper(), f["layer"], f["problem"]))
            if f["fix"]: out.append("  - Suggested fix: %s" % f["fix"])
        return "\n".join(out) + "\n"
    c = r["counts"]
    summary = "SUMMARY: %d segments | BLOCKER %d | REVIEW %d | OK %d | global issues %d" % (len(r["segments"]), c["blocker"], c["review"], c["ok"], len(r["global"]))
    glob = "\n".join("- **%s [%s]** %s  Fix: %s" % (f["sev"].upper(), f["layer"], f["problem"], f["fix"]) for f in r["global"]) or "None."
    lay = "\n".join("- %s: %s" % (k, "ran" if v else "DID NOT RUN") for k, v in r["layers_run"].items())
    blk = "\n".join(seg_md(s) for s in r["segments"] if s["sev"] == "blocker") or "None.\n"
    rev = "\n".join(seg_md(s) for s in r["segments"] if s["sev"] == "review") or "None.\n"
    ok = "\n".join("- #%d [%s] %s  ->  %s" % (s["n"], tc(s["start"]), s["ar"][:70], s["en"][:90]) for s in r["segments"] if s["sev"] == "ok") or "None."
    t = string.Template(open(template_path, encoding="utf-8").read())
    return t.safe_substitute(title=title, date=datetime.datetime.now().strftime("%Y-%m-%d %H:%M"), summary_line=summary, verdict=verdict_text(r), layers=lay, glossary_version=meta.get("glossary_version", ""),
                             forward=r["forward_provider"], back=", ".join(r["back_providers"]) or "none", global_findings=glob, blockers=blk, reviews=rev, oks=ok, input_note=meta.get("input_note", ""))

def cmd_check(a):
    g = load_glossary(a.glossary); scr = Scripture()
    ar = parse_subs(a.ar); tr = parse_subs(a.en)
    meta = json.load(open(a.meta)) if a.meta else {}
    meta["glossary_version"] = g["version"] + (" (DRAFT)" if "DRAFT" in g.get("status", "") else "")
    meta["input_note"] = a.note or ""
    bts = [json.load(open(p)) for p in (a.backtranslation or [])]
    mr = {}
    if a.model_review:
        for x in json.load(open(a.model_review)): mr.setdefault(x["seg"], []).append(x)
    opts = {"tm": load_memory(a.tm), "ref": load_memory(a.ref), "tol": a.tol_ms, "thr": {"block_lo": 0.3, "block_hi": 4.0, "rev_lo": 0.6, "rev_hi": 2.6}, "model_review": mr}
    r = run_checks(ar, tr, g, scr, bts, meta, opts)
    os.makedirs(a.out, exist_ok=True)
    md = render_report(r, meta, os.path.join(HERE, "report_template.md"), a.title or os.path.basename(a.en))
    open(os.path.join(a.out, "report.md"), "w", encoding="utf-8").write(md)
    json.dump(r, open(os.path.join(a.out, "report.json"), "w"), ensure_ascii=False, indent=1)
    print(re.search(r"SUMMARY:[^*]*", md).group(0)); print("VERDICT:", verdict_text(r)); print("report:", os.path.join(a.out, "report.md"))
    sys.exit(2 if (r["counts"]["blocker"] or r["global"] and any(f["sev"] == "blocker" for f in r["global"])) else (1 if r["counts"]["review"] else 0))

# ---------------------------------------------------------------- dubbed video mode

def cmd_dub_prepare(a):
    """Split dubbed audio at silences so each chunk can be transcribed (ASR) separately. Prints a manifest."""
    import subprocess, shlex
    os.makedirs(a.out, exist_ok=True)
    wav = os.path.join(a.out, "audio.wav")
    subprocess.run(["ffmpeg", "-y", "-loglevel", "error", "-i", a.media, "-vn", "-ac", "1", "-ar", "16000", wav], check=True)
    p = subprocess.run(["ffmpeg", "-i", wav, "-af", "silencedetect=noise=-35dB:d=%s" % a.min_silence, "-f", "null", "-"], capture_output=True, text=True)
    dur = float(re.search(r"Duration: (\d+):(\d+):([\d.]+)", p.stderr).expand(r"\1 \2 \3").split()[0]) * 3600 + float(re.search(r"Duration: (\d+):(\d+):([\d.]+)", p.stderr).group(2)) * 60 + float(re.search(r"Duration: (\d+):(\d+):([\d.]+)", p.stderr).group(3))
    starts = [float(x) for x in re.findall(r"silence_start: ([\d.]+)", p.stderr)]; ends = [float(x) for x in re.findall(r"silence_end: ([\d.]+)", p.stderr)]
    cuts = []; t = 0.0
    for ss, se in zip(starts, ends):
        if ss > t + 0.3: cuts.append((t, ss))
        t = se
    if dur > t + 0.3: cuts.append((t, dur))
    man = []
    for i, (x, y) in enumerate(cuts, 1):
        f = os.path.join(a.out, "chunk_%03d.wav" % i)
        subprocess.run(["ffmpeg", "-y", "-loglevel", "error", "-i", wav, "-ss", "%.3f" % x, "-to", "%.3f" % y, f], check=True)
        man.append({"n": i, "start": int(x * 1000), "end": int(y * 1000), "file": os.path.abspath(f)})
    json.dump(man, open(os.path.join(a.out, "manifest.json"), "w"), indent=1)
    print(json.dumps(man, indent=1)); print("NEXT: run `tools read --file-path <file>` for every chunk, save lines 'n<TAB>text' into a file, then `mtqa.py dub-assemble`.")
def cmd_dub_assemble(a):
    man = json.load(open(a.manifest)); tr = {}
    for line in open(a.transcripts, encoding="utf-8"):
        if "\t" in line: k, t = line.rstrip("\n").split("\t", 1); tr[int(k)] = t.strip()
    segs = [{"n": m["n"], "start": m["start"], "end": m["end"], "text": tr.get(m["n"], "")} for m in man]
    write_srt(a.out, segs); print("wrote", a.out, "(", sum(1 for s in segs if not s["text"]), "chunks without transcript )")
def dp_align(ar, back):
    """monotone assignment of dubbed chunks to original segments by content overlap (precision of chunk in segment)."""
    n, m = len(ar), len(back); NEG = -1e9
    P = [[0.0] * n for _ in range(m)]
    for j in range(m):
        B = content(back[j])
        for i in range(n):
            if not B: continue
            A = content(ar[i]["text"]); used = set(); hit = 0
            for b in B:
                k = next((k for k, a_ in enumerate(A) if k not in used and tokmatch(a_, b)), None)
                if k is not None: used.add(k); hit += 1
            P[j][i] = hit / len(B)
    best = [[NEG] * n for _ in range(m)]; arg = [[0] * n for _ in range(m)]
    for j in range(m):
        run = NEG; ri = 0
        for i in range(n):
            prev = 0.0 if j == 0 else None
            if j > 0:
                if best[j - 1][i] > run: run, ri = best[j - 1][i], i
                prev = run
            best[j][i] = P[j][i] + prev - 0.001 * abs(i - j * n / max(m, 1)) ; arg[j][i] = ri
    i = max(range(n), key=lambda x: best[m - 1][x]); asg = [0] * m
    for j in range(m - 1, -1, -1):
        asg[j] = i; i = arg[j][i]
    return asg

def cmd_dubcheck(a):
    """Inputs: original Arabic SRT/VTT (reference), dubbed-audio transcript as SRT/VTT (any language), target language code.
    Produces per segment: timestamp, dubbed text, back-translation to Arabic, what shifted, severity; plus video verdict."""
    ar = parse_subs(a.ar); dub = parse_subs(a.dub); lang = a.lang
    g = load_glossary(a.glossary); scr = Scripture()
    # back-translate each dubbed segment to Arabic with a provider (must not be the model that produced the dub; recorded in meta)
    fn = PROVIDERS[a.provider]
    back = []
    for d in dub:
        back.append(fn(d["text"], lang, "ar")); time.sleep(0.4)
    if a.back_import:  # optional second independent back-translation from another model
        imp = {x["n"]: x["ar"] for x in json.load(open(a.back_import))["segments"]}
        back = [imp.get(d["n"], b) for d, b in zip(dub, back)]
    if a.align == "dp":
        asg = dp_align(ar, back); rows = []; used = set(range(len(dub)))
        for i, s in enumerate(ar):
            cand = [j for j in range(len(dub)) if asg[j] == i]
            rows.append((s, cand, " ".join(back[j] for j in cand)))
        T_ar = ar[-1]["end"] or 1; T_d = dub[-1]["end"] or 1
    else:
        def ov(x, y): return max(0, min(x["end"], y["end"]) - max(x["start"], y["start"]))
        T_ar = ar[-1]["end"] or 1; T_d = dub[-1]["end"] or 1; scale = T_ar / T_d if a.scale_time else 1.0
        rows = []; used = set()
        for s in ar:
            cand = []
            for j, d in enumerate(dub):
                dd = {"start": d["start"] * scale, "end": d["end"] * scale}
                o = ov(s, dd)
                if o > 0: cand.append((o, j))
            cand = sorted(j for o, j in cand if o >= 0.25 * min(s["end"] - s["start"], dub[j]["end"] * scale - dub[j]["start"] * scale))
            used.update(cand); rows.append((s, cand, " ".join(back[j] for j in cand)))
    # a second pass: similarity-based fallback for original segments with no time overlap
    findings_by = {}; dub_seen = set()
    segs_out = []; blockers = reviews = oks = 0
    stream_dub = [{"n": s["n"], "text": s["text"], "tr": "\n".join(dub[j]["text"] for j in c)} for (s, c, b) in rows for s in [s]]
    for s, c, b in rows:
        pass
    for k, (s, cand, btxt) in enumerate(rows):
        fs = []
        dtxt = " ".join(dub[j]["text"] for j in cand)
        if not cand:
            fs.append({"layer": "D1 content", "sev": "blocker", "problem": "Nothing is spoken in the dubbed audio at this time: content dropped (original: %s)." % s["text"][:80], "fix": "Re-dub this segment."})
        else:
            f1, A, missing, extra, B = compare_ar(s["text"], btxt)
            aw = len(words_ar(s["text"])); bw = len(words_ar(btxt))
            ratio = bw / aw if aw else 1
            if aw >= 4 and ratio < 0.45: fs.append({"layer": "D1 content", "sev": "blocker" if ratio < 0.3 else "review", "problem": "Dubbed speech is much shorter than the original (back-translation %d words vs %d): content probably dropped. Missing: %s" % (bw, aw, "، ".join(missing[:10])), "fix": "Check what was left out."})
            if aw >= 4 and ratio > 2.4: fs.append({"layer": "D1 content", "sev": "review", "problem": "Dubbed speech is much longer than the original (%d vs %d words): content probably added. Extra: %s" % (bw, aw, "، ".join(extra[:10])), "fix": "Check what was added."})
            sneg = [w for w in norm_ar(s["text"]).replace("لا اله الا الله", " ").split() if w in NEG]; bneg = [w for w in norm_ar(btxt).replace("لا اله الا الله", " ").split() if w in NEG]
            if bool(sneg) != bool(bneg): fs.append({"layer": "D2 meaning", "sev": "blocker", "problem": "Negation differs between original and the dubbed speech (original %s, dub %s). Meaning may be reversed." % ("has" if sneg else "has none", "has" if bneg else "has none"), "fix": "Check polarity."})
            sev = "blocker" if f1 < 0.2 and len(A) >= 3 else "review" if f1 < 0.5 and len(A) >= 3 else "ok"
            fs.append({"layer": "D2 meaning", "sev": sev, "problem": "Overlap score %.2f. What shifted: original words that did not come back: %s; words only in the dub: %s." % (f1, "، ".join(missing[:12]) or "none", "، ".join(extra[:12]) or "none"), "fix": "" if sev == "ok" else "Re-listen to the dubbed segment and compare with the Arabic."})
            if len(content(btxt)) < 2 and aw >= 4: fs.append({"layer": "D3 understandable", "sev": "review", "problem": "Back-translation has almost no content words: the dubbed speech may be unintelligible or the transcript is unreliable.", "fix": "Listen to the segment."})
            # glossary on dubbed transcript (only meaningful when target is Latin-script English; for other languages we check Arabic-side key terms instead)
            if lang == "en":
                seg = {"text": s["text"], "tr": dtxt, "_seen": dub_seen}; fs += [dict(f, layer="D4 terms/glossary") for f in glossary_layer(seg, g, False)]
            else:
                for term, pat in (("الله", r"(?<![ء-ي])[وفبتك]?ا?لله(?![ء-ي])"), ("محمد", r"(?<![ء-ي])[وفبلك]?محمد(?![ء-ي])")):
                    if re.search(pat, norm_ar(s["text"])) and not re.search(pat, norm_ar(btxt)):
                        fs.append({"layer": "D4 terms/glossary", "sev": "review", "problem": "The Arabic has '%s' but the back-translation of the dub does not: name may be changed, mispronounced or dropped (non-English dub: check by ear)." % term, "fix": "Listen for the name."})
            # invented names: capitalised/foreign proper names in the dub text absent from the original
        segs_out.append({"n": s["n"], "start": s["start"], "end": s["end"], "ar": s["text"], "en": dtxt, "back": btxt, "sev": {3: "blocker", 2: "review", 1: "ok"}[worst(fs)], "findings": [f for f in fs if f["sev"] != "ok"], "notes_ok": [f for f in fs if f["sev"] == "ok"]})
    # scripture on dub: use back-translation to match against corpus (Arabic stream)
    for so in segs_out: so["_text"] = so["ar"]
    tmp = [{"n": so["n"], "text": so["ar"], "tr": so["en"] if lang == "en" else ""} for so in segs_out]
    if lang == "en":
        sres, ver = scripture_layer(tmp, scr)
        for so in segs_out: so["findings"] += [dict(f, layer="D5 scripture") for f in sres[so["n"]] if f["sev"] != "ok"]
    else:
        # original Arabic quotes scripture; dub in another language cannot be verified against a published text automatically
        tmp2 = [{"n": so["n"], "text": so["ar"], "tr": ""} for so in segs_out]
        sres, ver = scripture_layer(tmp2, scr)
        for so in segs_out:
            for f in sres[so["n"]]:
                if "detected" in f["problem"] or "Introduces" in f["problem"] or "quotation" in f["problem"]:
                    so["findings"].append({"layer": "D5 scripture", "sev": "blocker", "problem": "Original quotes scripture here. The dubbed (%s) text must be checked against a published %s translation of it; automatic verification only exists for English. %s" % (lang, lang, f["problem"].split(" [")[0]), "fix": "Human check against a named published translation in %s." % lang})
    for so in segs_out:
        so["sev"] = {3: "blocker", 2: "review", 1: "ok"}[worst(so["findings"] or [{"sev": "ok"}])]
    glob = []
    unmatched = [j for j in range(len(dub)) if j not in used]
    for j in unmatched:
        glob.append({"layer": "D1 content", "sev": "review", "problem": "Dubbed segment %d (%s - %s: \"%s\") overlaps no original segment: possibly added content or timing drift." % (dub[j]["n"], tc(dub[j]["start"]), tc(dub[j]["end"]), dub[j]["text"][:80]), "fix": "Listen to it."})
    if abs(T_ar - T_d) > 0.1 * T_ar: glob.append({"layer": "D6 timing", "sev": "review", "problem": "Total duration differs: original %s, dub %s." % (tc(T_ar), tc(T_d)), "fix": "Check for cut or added sections."})
    c = {k: sum(1 for s in segs_out if s["sev"] == k) for k in ("blocker", "review", "ok")}
    n = len(segs_out)
    if c["blocker"] > 0 or any(f["sev"] == "blocker" for f in glob): v = "REJECTED"
    elif c["review"] > 0.15 * n or glob: v = "WITH RESERVATIONS"
    elif c["review"] > 0: v = "WITH RESERVATIONS (minor)"
    else: v = "FAITHFUL (automatic checks only; Abdallah's approval still required)"
    r = {"segments": segs_out, "global": glob, "counts": c, "layers_run": {"D1-D6": True}, "forward_provider": "dubbing tool + ASR of the dubbed audio", "back_providers": [a.provider]}
    meta = {"glossary_version": g["version"], "input_note": a.note or ""}
    def vt(_): return v
    global verdict_text
    old = verdict_text; verdict_text = vt
    os.makedirs(a.out, exist_ok=True)
    md = render_report(r, meta, os.path.join(HERE, "report_template.md"), a.title or "Dubbed video (%s)" % lang)
    md = md.replace("- Arabic:", "- Original Arabic:").replace("- English:", "- Dubbed text (%s):" % lang)
    open(os.path.join(a.out, "report.md"), "w", encoding="utf-8").write(md)
    json.dump(r, open(os.path.join(a.out, "report.json"), "w"), ensure_ascii=False, indent=1)
    print(re.search(r"SUMMARY:[^*]*", md).group(0)); print("VERDICT:", v); verdict_text = old
    sys.exit(2 if v == "REJECTED" else 1 if "RESERV" in v else 0)

def cmd_build_data(a):
    os.makedirs(DATA, exist_ok=True)
    for u, f in (("https://api.alquran.cloud/v1/quran/quran-simple-clean", "quran_ar.json"), ("https://api.alquran.cloud/v1/quran/en.sahih", "quran_en_sahih.json"),
                 ("https://raw.githubusercontent.com/AhmedBaset/hadith-json/main/db/by_book/the_9_books/bukhari.json", "bukhari_raw.json"),
                 ("https://raw.githubusercontent.com/AhmedBaset/hadith-json/main/db/by_book/the_9_books/muslim.json", "muslim_raw.json")):
        open(os.path.join(DATA, f), "w", encoding="utf-8").write(_get(u, 120)); print("got", f)
    p = os.path.join(DATA, "scripture_index.pkl")
    if os.path.exists(p): os.remove(p)
    Scripture(); print("index built")

def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter); sp = p.add_subparsers(dest="cmd", required=True)
    t = sp.add_parser("translate"); t.add_argument("--ar", required=True); t.add_argument("--out", required=True); t.add_argument("--lang", default="en"); t.set_defaults(f=cmd_translate)
    b = sp.add_parser("backtranslate"); b.add_argument("--en"); b.add_argument("--provider", required=True, choices=list(PROVIDERS) + ["import"]); b.add_argument("--lang", default="en"); b.add_argument("--import-file"); b.add_argument("--out", required=True); b.set_defaults(f=cmd_backtranslate)
    c = sp.add_parser("check"); c.add_argument("--ar", required=True); c.add_argument("--en", required=True); c.add_argument("--meta"); c.add_argument("--backtranslation", action="append")
    c.add_argument("--model-review"); c.add_argument("--glossary", default=os.path.join(HERE, "glossary.json")); c.add_argument("--out", required=True); c.add_argument("--title"); c.add_argument("--note"); c.add_argument("--tol-ms", type=int, default=0); c.add_argument("--tm", default=os.path.join(HERE, "translation_memory.json")); c.add_argument("--ref", default=os.path.join(HERE, "reference_set.json")); c.set_defaults(f=cmd_check)
    d = sp.add_parser("dubcheck"); d.add_argument("--ar", required=True); d.add_argument("--dub", required=True); d.add_argument("--lang", required=True); d.add_argument("--provider", default="google-gtx", choices=list(PROVIDERS))
    d.add_argument("--back-import"); d.add_argument("--align", choices=["dp", "time"], default="dp"); d.add_argument("--scale-time", action="store_true"); d.add_argument("--glossary", default=os.path.join(HERE, "glossary.json")); d.add_argument("--out", required=True); d.add_argument("--title"); d.add_argument("--note"); d.set_defaults(f=cmd_dubcheck)
    pp = sp.add_parser("dub-prepare"); pp.add_argument("--media", required=True); pp.add_argument("--out", required=True); pp.add_argument("--min-silence", default="0.35"); pp.set_defaults(f=cmd_dub_prepare)
    pa = sp.add_parser("dub-assemble"); pa.add_argument("--manifest", required=True); pa.add_argument("--transcripts", required=True); pa.add_argument("--out", required=True); pa.set_defaults(f=cmd_dub_assemble)
    sp.add_parser("build-data").set_defaults(f=cmd_build_data)
    a = p.parse_args(); a.f(a)
if __name__ == "__main__": main()

