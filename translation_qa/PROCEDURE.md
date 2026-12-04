# Islamic Guidance: translation accuracy QA (Arabic -> any language)

Owner: Abdallah. Built 2026-12-03 by Instinct. Version of this procedure: 0.1.

## The one rule
An error in religious text is never acceptable. **Nothing is published until (1) the QA report has been produced for that exact video, (2) it has no open BLOCKER, every REVIEW item has been read, and (3) Abdallah has said yes.** A report that passes is not approval. A person (Abdallah, or someone he names) must clear every blocker by editing the translation and re-running, or by explicitly accepting a false alarm in writing. An agent never clears a blocker alone.

## Input contract (what an agent must be given)
| Mode | Inputs | Command |
|---|---|---|
| Text | Arabic source as SRT/VTT (or a YouTube link/file the agent turns into SRT/VTT with the same segment timings), the translated SRT/VTT (same segment count, same timings), target language code | `mtqa.py check` |
| Dubbed video | The dubbed video/audio file, the original Arabic as SRT/VTT (or link/file), target language code (en, de, ja, ...) | `mtqa.py dub-prepare`, ASR, `dub-assemble`, `dubcheck` |

If the Arabic source is only a video/link, get its Arabic subtitles first (YouTube captions, or ASR of the Arabic audio) and have a human skim them: the report compares against that Arabic, so errors in it propagate.

## Output contract
`report.md` and `report.json` in the output folder. One report per video. Severity ranked: BLOCKER, then REVIEW, then OK. Each segment lists: number, time, Arabic, translated text, every problem with its layer, and a suggested fix. The first lines are `SUMMARY: N segments | BLOCKER b | REVIEW r | OK o | global issues g` and `VERDICT: ...`.
Text verdicts: NOT PUBLISHABLE / NEEDS HUMAN REVIEW / AUTOMATIC CHECKS PASSED. Dubbed verdicts: REJECTED / WITH RESERVATIONS / FAITHFUL. "FAITHFUL" still means "automatic checks only".
Exit code: 0 clean, 1 review items, 2 blockers or incomplete, 3 usage error.

## What is a BLOCKER (video cannot be published as is)
- Layer 1 glossary: a fixed term changed or missing (Allah written "God", "Mohammed", "Koran", prophet names Anglicised, ﷺ missing or written PBUH, "Messenger of God", a name of Allah translated instead of transliterated, the greeting translated...).
- Layer 2 scripture: a Quran verse or hadith in the Arabic whose English is not the published translation (Quran: Saheeh International; hadith: the sunnah.com English of Bukhari/Muslim). Any quotation mark/bracket that cannot be matched to a source.
- Layer 3 back-translation: negation or numbers differ; overlap almost zero; or the back-translation provider is the same as the translator, or layer 3 did not run at all.
- Layer 4 structure: segment count changed, a segment dropped/added/merged/split, timing changed, English empty, Arabic letters left in the English, length wildly off (under 0.3 or over 4.0 English words per Arabic word).
- Translation memory: approved wording exists for the identical Arabic and the English differs.
- Dubbed mode: nothing spoken where the original speaks (dropped content), negation flipped, almost no overlap, scripture quoted in a non-English dub (must be checked by a human against a published translation in that language).
REVIEW means a human reads it before approving (meaning may have shifted, partial verse, honorific wording, length off, terms translated instead of transliterated).

## Glossary conventions in force (glossary.json v1.0, as relayed by Main from Abdallah's voice notes of 2026-12-03)
1. Allah is always "Allah"; never "God" (blocker everywhere, even without الله in the Arabic).
2. The Prophet: the symbol ﷺ only. No PBUH, no "may Allah bless him", no transliteration of the honorific.
3. Prophets transliterated (Ibrahim, Musa, Isa, Nuh, Adam, Yusuf...); never Abraham, Moses, Jesus (blocker).
4. Names of Allah transliterated, never translated (Ar-Rahman, Ar-Raheem, Al-Malik, Al-Quddus... 40 on file).
5. First-mention gloss: first time a name of Allah appears in a video: "Ar-Rahman (The Most Merciful)" (fixed meaning stored per name in glossary.json). Later mentions: transliteration alone. Missing first gloss, wrong bracket content, repeated gloss = REVIEW. Only names of Allah have a stored meaning; no other term gets a gloss. Skipped inside verified Quran/hadith quotations.
6. Greeting stays Arabic: "Assalamu alaikum wa rahmatullahi wa barakatuh"; reply "Wa alaikum assalam wa rahmatullahi wa barakatuh" (reply form approved; the short forms are derived, to confirm). Never "Peace be upon you".
7. Scripture is quoted verbatim from a published translation: Quran = Saheeh International (renders the divine name as "Allah"; full Quran, 6236 verses; "God" only in 18 verses, generic or biblical sense), hadith = sunnah.com English of Bukhari and Muslim (Muslim uses "God" in about 176 of 7459 hadiths; no better stable translation was found). Inside a verified quotation God / Abraham / Moses / Jesus are reported as "quoted wording, not an error" (severity ok) and the scripture is never rewritten. Outside quotations the glossary is absolute. Other glossary terms inside scripture stay capped at review.

Not decided yet (listed in glossary.json `open_points`): short greeting forms, name spellings/meanings beyond those Abdallah named, honorifics for other prophets and companions, the shahada wording.

## The layers (text mode)
1. `glossary.json` fixed terms (54 entries + 40 names of Allah). Flags deviations, missing terms, and the first-mention gloss rule.
2. Scripture detection against the Quran (Tanzil text via api.alquran.cloud, Saheeh International) and Bukhari/Muslim (hadith-json on GitHub, sunnah.com English). Works on the whole transcript, so a verse split over several segments is one block. Replaces machine translation with the published text (suggested fix contains it).
3. Back-translation: English -> Arabic with a different provider from the translator (`backtranslate`; providers: mymemory, or `import` from another model), compared per segment; says which Arabic words did not come back and which appeared. Optional `--model-review file.json`: a second reader (another model/person) adds findings: `[{"seg":15,"verdict":"blocker|review|ok","note":"...","fix":"..."}]`. A model review can add findings, never lower an automatic one.
4. Structure.
5. Translation memory and human reference set (`translation_memory.json`, `reference_set.json`).

## Running it (text)
```
python3 mtqa.py build-data                       # once per machine; downloads corpora to data/
python3 mtqa.py backtranslate --en vid_en.srt --provider mymemory --out vid_bt.json   # provider must differ from the translator
python3 mtqa.py check --ar vid_ar.srt --en vid_en.srt --meta vid_en.meta.json \
   --backtranslation vid_bt.json [--model-review review.json] --out reports/vid
```
`vid_en.meta.json` must say who made the English: `{"forward_provider":"google-gtx"}` (any string). If it equals the back-translation provider the check refuses it.
Always add a second reader's review for anything that will be published (an agent reading Arabic and English side by side writes `review.json`). The automatic layers miss things (see "Known weak points").

## Running it (dubbed video)
1. `python3 mtqa.py dub-prepare --media dubbed.mp4 --out prep/` (ffmpeg: audio out, split at silences, manifest).
2. Transcribe each `prep/chunk_NNN.wav` (ASR) in the dubbed language. With the Instinct tools: `tools read --file-path <chunk>` prints the transcript. Save lines `n<TAB>text` to a file.
3. `python3 mtqa.py dub-assemble --manifest prep/manifest.json --transcripts tr.txt --out dub.srt`
4. `python3 mtqa.py dubcheck --ar vid_ar.srt --dub dub.srt --lang de --out reports/vid_de` (`--lang` is the code of the dubbed language; the dub transcript is back-translated to Arabic and aligned to the original segments by content).
5. Reads: per segment the original Arabic, the dubbed text, what shifted, severity; then the verdict. Names: for English dubs the glossary runs on the transcript; for other languages the check looks for Allah/Muhammad in the Arabic missing from the back-translation and flags scripture for a human.
Also check by ear: ASR can hide a mispronounced name (it writes what it expects). Listen to every segment the report marks, and to every name of Allah/prophet.

## Updating the versioned files (all live in the Drive folder "Islamic Guidance - QA")
- **glossary.json**: add an object to `entries`: `id`, `ar` (regex on normalized Arabic), `en` (exact form) or `en_regex`, `missing_severity`, `forbidden` (regex, severity, why). Test it with `python3 selftest.py`. Bump `version`. Abdallah approves convention changes; mark `status` accordingly. Status and undecided items: see `status` and `open_points` inside glossary.json.
- **translation_memory.json**: when Abdallah approves a recurring phrase/title wording, append `{ar, en, approved_by, date}`. Applies only with `approved_by`.
- **reference_set.json**: 30-50 segments of Arabic with a human-approved English translation, approved once by Abdallah or a qualified reviewer. Currently EMPTY: Instinct must not invent entries. When it has entries, `check` compares matching segments and a regular chrF score can be tracked.
- **report_template.md**: placeholders `$title $summary_line $verdict ...`.
After any change: run `python3 selftest.py` (must say 23/23). Save a copy of the changed file to the Drive folder with the date in a changelog line at the bottom of README.md.

## What a different agent must have on disk
`mtqa.py`, `glossary.json`, `translation_memory.json`, `reference_set.json`, `report_template.md`, `selftest.py`, this file (all in the Drive folder), plus `sample/` for the self-test. Python 3.10+ (stdlib only), ffmpeg (dubbed mode), internet (corpora download, Google/MyMemory translation endpoints). Run `build-data` once: it recreates `data/` (about 30 MB, not stored in Drive). An ASR source for dubbed mode (the Instinct `tools read` on audio worked in testing).

## Known weak points (read before trusting a "pass")
- A pass is not proof. Back-translation overlap is a rough word match; paraphrase gives false alarms, and a fluent wrong sentence can survive. Negation split across two segments (the sentence is cut mid-way) is missed by the automatic layer; only the second reader found it in the sample.
- MyMemory may itself use Google output: independence from a Google translation is not guaranteed. Prefer a back-translation from a different model (`--provider import`).
- Hadith detection covers only Bukhari and Muslim, and only exact (diacritics-stripped) wording. Other books, paraphrase and quotations with different wording are caught only by markers ("قال رسول الله"...), as REVIEW.
- Quran detection needs the transcript to follow standard spelling and needs 4+ words; very short quotations may slip through (marker rule gives REVIEW).
- Only the conventions listed above are in force; items in `open_points` are defaults. Arabic names that are ordinary words (adam, salih) are only REVIEW or absent. Name detection for the names of Allah only runs in segments that also contain Allah.
- Dubbed mode: alignment is by content, so it degrades when the dub is rearranged heavily; ASR errors look like translation errors; no check of voice, tone or pronunciation of names beyond what ASR hears.

