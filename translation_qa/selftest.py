#!/usr/bin/env python3
"""SYNTHETIC fault-injection self-test. Proves each check can fire. Not a quality test of any real translation."""
import json, copy, sys, os
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import mtqa
H = os.path.dirname(os.path.abspath(__file__)); S = H + "/sample/"
ar = mtqa.parse_subs(S + "khutba_ar.srt"); en = mtqa.parse_subs(S + "khutba_en.srt")
bt = json.load(open(S + "bt_mymemory.json")); g = mtqa.load_glossary(H + "/glossary.json"); scr = mtqa.Scripture()
meta = {"forward_provider": "google-gtx"}; opts = {"tm": [{"ar": ar[6]["text"], "en": "APPROVED WORDING", "approved_by": "test", "date": "x"}], "ref": [], "tol": 0, "thr": {"block_lo": .3, "block_hi": 4, "rev_lo": .6, "rev_hi": 2.6}, "model_review": {}}
def run(en2, bts=None, meta2=meta):
    return mtqa.run_checks(copy.deepcopy(ar), en2, g, scr, [bt] if bts is None else bts, meta2, opts)
def seg(r, n): return next(s for s in r["segments"] if s["n"] == n)
def has(r, n, layer, sev, key=""):
    return any(f["layer"].startswith(layer) and f["sev"] == sev and key in f["problem"] for f in seg(r, n)["findings"])
tests = []
def t(name, cond): tests.append((name, bool(cond))); print(("PASS " if cond else "FAIL ") + name)
e = copy.deepcopy(en); e[4]["text"] = "Brothers of faith, the basis of piety is not knowledge."
b2 = copy.deepcopy(bt); b2["segments"][4]["ar"] = "أيها الإخوة في الإيمان، أساس التقوى ليس العلم."
r = run(e, [b2]); t("negation added in English is caught by layer 3 (blocker)", has(r, 5, "L3", "blocker", "Negation"))
e = copy.deepcopy(en); del e[8]; r = run(e); t("dropped segment -> count blocker", any("count changed" in f["problem"] for f in r["global"])); t("dropped segment located by timing", has(r, 9, "L4", "blocker", "dropped"))
e = copy.deepcopy(en); e[11]["text"] += " الله"; r = run(e); t("untranslated Arabic left -> blocker", has(r, 12, "L4", "blocker", "Untranslated Arabic"))
e = copy.deepcopy(en); e[2]["end"] += 500; r = run(e); t("timing changed -> blocker", has(r, 3, "L4", "blocker", "Timing changed"))
e = copy.deepcopy(en); e[20]["text"] = e[20]["text"].replace("Muhammad", "Mohammed"); r = run(e); t("Mohammed spelling -> blocker", has(r, 21, "L1", "blocker", "Mohammed"))
e = copy.deepcopy(en); e[0]["text"] = "As for the servants of Allah, our Lord Almighty says:"; r = run(e); t("Allah correct -> no glossary blocker on seg 1", not has(r, 1, "L1", "blocker"))
e = copy.deepcopy(en); e[17]["text"] = "There is nothing like Him, and He is the Hearing, the Seeing."; r = run(e); t("verse partially in SI wording accepted at most as review", not has(r, 18, "L2", "blocker"))
r = run(en, []); t("no back-translation -> global blocker (layer did not run)", any("did not run" in f["problem"] for f in r["global"]))
b3 = copy.deepcopy(bt); b3["provider"] = "google-gtx"; r = run(en, [b3]); t("same provider as translator -> rejected", any("same as the one" in f["problem"] for f in r["global"]))
e = copy.deepcopy(en); e[5]["text"] = "Yes."; r = run(e); t("extreme shortening -> length blocker", has(r, 6, "L4", "blocker", "Length ratio"))
r = run(en); t("translation memory: different English for approved Arabic -> blocker", has(r, 7, "L5", "blocker"))
e = copy.deepcopy(en); e[1]["text"] = "He said in His Book: O believers, be afraid of Allah and stay with the honest ones."; r = run(e); t("verse not in published translation -> blocker", has(r, 2, "L2", "blocker", "NOT the published"))
e = copy.deepcopy(en); e[1]["text"] = "In His Mighty Book: O you who have believed, fear Allah and be"; e[2]["text"] = "with those who are true."; r = run(e); t("verse in exact Saheeh International wording -> no scripture blocker", not (has(r, 2, "L2", "blocker") or has(r, 3, "L2", "blocker")))
e = copy.deepcopy(en); e[0]["text"] = "As for the servants of Allah, our Lord Almighty says:"; e[3]["text"] = "Allah, Al-Ali (The Most High) Al-Azim (The Magnificent), so fear Him"; r = run(e)
t("name of Allah with correct first gloss -> no name finding", not any("Name of Allah" in f["problem"] or "bracket" in f["problem"] for f in seg(r, 4)["findings"]))
e2 = copy.deepcopy(e); e2[3]["text"] = "Allah, the Most High, the Great, so fear Him"; r = run(e2); t("name of Allah translated -> blocker", has(r, 4, "L1", "blocker", "transliteration"))
e3 = copy.deepcopy(e); e3[3]["text"] = "Allah, Al-Ali Al-Azim, so fear Him"; r = run(e3); t("first mention without gloss -> review", has(r, 4, "L1", "review", "no bracketed meaning"))
gl = lambda a, b, seen=None: mtqa.glossary_layer({"text": a, "tr": b, "_seen": seen}, g, False)
t("Jesus for عيسى -> blocker", any(f["sev"] == "blocker" for f in gl("قال عيسى", "Jesus said")))
t("greeting translated -> blocker", any(f["sev"] == "blocker" for f in gl("السلام عليكم ورحمه الله وبركاته", "Peace be upon you")))
t("greeting in Arabic form -> clean", not gl("السلام عليكم ورحمه الله وبركاته", "Assalamu alaikum wa rahmatullahi wa barakatuh"))
t("God inside verified scripture -> quoted wording, no blocker/review", all(f["sev"] == "ok" for f in mtqa.glossary_layer({"text": "قال ابراهيم لله", "tr": "Abraham said to God", "_seen": None}, g, True)))
t("God outside scripture still blocker", any(f["sev"] == "blocker" for f in mtqa.glossary_layer({"text": "قال ابراهيم لله", "tr": "Abraham said to God", "_seen": None}, g, False)))
sn = set(); gl("والله الرحمن", "Allah, Ar-Rahman (The Most Merciful)", sn); t("repeated gloss -> review", any(f["sev"] == "review" and "repeated" in f["problem"] for f in gl("والله الرحمن", "Allah, Ar-Rahman (The Most Merciful)", sn)))
bad = [n for n, c in tests if not c]; print("\n%d/%d passed" % (len(tests) - len(bad), len(tests))); sys.exit(1 if bad else 0)

