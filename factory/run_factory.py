import os, re, sys, json, gzip, time, random, requests

GEMINI_API_KEY = os.environ["GEMINI_API_KEY"].strip()
TURSO_DB_URL = os.environ["TURSO_DATABASE_URL"].strip()
TURSO_AUTH_TOKEN = os.environ["TURSO_AUTH_TOKEN"].strip()
HTTP_URL = TURSO_DB_URL.replace("libsql://", "https://").rstrip("/") + "/v2/pipeline"
TURSO_HEADERS = {"Authorization": f"Bearer {TURSO_AUTH_TOKEN}", "Content-Type": "application/json"}

MCQS_PER_RUN = int(os.environ.get("MCQS_PER_RUN", "10"))
PEARLS_PER_RUN = int(os.environ.get("PEARLS_PER_RUN", "2"))

# Cross-model diversity on Google AI Studio Free Tier (auto-fallback if any model ID unavailable/throttled)
AUTHOR_MODELS = ["gemini-4-hydrogen", "gemini-3.8-flash", "gemini-3.5-flash-lite"]
JUDGE_MODELS = ["gemini-3.8-flash", "gemini-4-hydrogen", "gemini-3.5-flash-lite"]

def to_arg(v):
    if v is None: return {"type": "null"}
    if isinstance(v, bool): return {"type": "integer", "value": "1" if v else "0"}
    if isinstance(v, int): return {"type": "integer", "value": str(v)}
    if isinstance(v, float): return {"type": "float", "value": v}
    return {"type": "text", "value": str(v)}

def turso_exec(stmts):
    reqs = [{"type": "execute", "stmt": {"sql": s[0], "args": [to_arg(a) for a in s[1]]}} for s in stmts]
    reqs.append({"type": "close"})
    r = requests.post(HTTP_URL, json={"requests": reqs}, headers=TURSO_HEADERS, timeout=30)
    r.raise_for_status()
    data = r.json()
    errs = [x for x in data.get("results", []) if x.get("type") == "error"]
    if errs:
        raise RuntimeError(f"Turso SQL Error: {errs[0]}")
    return data["results"]

def ensure_factory_table():
    turso_exec([(
        """CREATE TABLE IF NOT EXISTS factory_log (
            queue_key TEXT PRIMARY KEY,
            item_type TEXT NOT NULL,
            status TEXT NOT NULL,
            generated_id TEXT,
            model_used TEXT,
            reason TEXT,
            payload_json TEXT,
            created_at TEXT DEFAULT CURRENT_TIMESTAMP
        )""", []
    )])

def get_done_keys():
    res = turso_exec([("SELECT queue_key FROM factory_log", [])])
    rows = res[0]["response"]["result"].get("rows", [])
    return {row[0]["value"] for row in rows}

def parse_json_loose(text):
    t = (text or "").strip()
    t = re.sub(r"^```(?:json)?\s*", "", t)
    t = re.sub(r"\s*```$", "", t)
    return json.loads(t)

def call_gemini_json(prompt, model_list, temp=0.25):
    last_err = None
    for model in model_list:
        url = f"https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent"
        body = {
            "contents": [{"parts": [{"text": prompt}]}],
            "generationConfig": {"temperature": temp, "responseMimeType": "application/json"}
        }
        for attempt in range(3):
            r = requests.post(url, headers={"x-goog-api-key": GEMINI_API_KEY, "Content-Type": "application/json"}, json=body, timeout=90)
            if r.status_code == 200:
                data = r.json()
                cands = data.get("candidates") or []
                if not cands:
                    last_err = f"{model}: empty candidates"
                    break
                txt = cands[0].get("content", {}).get("parts", [{}])[0].get("text", "")
                try:
                    return parse_json_loose(txt), model
                except Exception as e:
                    last_err = f"{model} JSON parse error: {e}"
                    break
            elif r.status_code == 429:
                wait_s = (15 * (2 ** attempt)) + random.uniform(1, 4)
                print(f"  [429 Rate Limit on {model}] sleeping {wait_s:.1f}s...")
                time.sleep(wait_s)
                last_err = f"{model} 429 quota"
            elif r.status_code in (400, 404):
                last_err = f"{model} HTTP {r.status_code}: {r.text[:160]}"
                break
            else:
                last_err = f"{model} HTTP {r.status_code}"
                time.sleep(5)
    raise RuntimeError(f"All models failed: {last_err}")

def ngram_overlap(text_a, text_b, n=4):
    a_toks = re.findall(r'[a-z0-9]+', (text_a or '').lower())
    b_toks = re.findall(r'[a-z0-9]+', (text_b or '').lower())
    if len(a_toks) < n or len(b_toks) < n:
        return 0.0
    set_a = {tuple(a_toks[i:i+n]) for i in range(len(a_toks) - n + 1)}
    set_b = {tuple(b_toks[i:i+n]) for i in range(len(b_toks) - n + 1)}
    return len(set_a & set_b) / max(1, len(set_a))

def format_snippets(snippets):
    if not snippets:
        return "No textbook excerpt retrieved. Ground strictly in established 2025-2026 international surgical guidelines (ATLS 11th, NCCN, WSES, EAU, Baveno VII, ATA, AJCC 8th/9th) and DO NOT invent textbook page numbers."
    out = []
    for s in snippets:
        p_str = f"p. {s['page']}" if s.get('page') else "page unverified"
        b_str = f" | Boxes/Tables: {s['boxes']}" if s.get('boxes') else ""
        out.append(f"[{s['book']} | {s['chapter']} | {p_str}{b_str}]\n{s['excerpt']}")
    return "\n\n".join(out)

def sanitize_big3_refs(refs_dict, snippets):
    allowed_pages = {}
    for s in snippets:
        if s.get("page"):
            allowed_pages.setdefault(s["book"], set()).add(str(s["page"]))
    clean = {}
    for k, v in (refs_dict or {}).items():
        val = str(v)
        if k in ("Bailey_28th", "Sabiston_22nd", "Schwartz_11th"):
            if k not in {s["book"] for s in snippets}:
                continue
            # Strip any page number not present in retrieved SQLite context
            nums = re.findall(r'p\.?\s*(\d{1,4})', val)
            if nums and not any(n in allowed_pages.get(k, set()) for n in nums):
                val = re.sub(r'\|\s*p\.?\s*\d{1,4}(?:-\d{1,4})?', '', val).strip()
        clean[k] = val
    if not clean:
        clean["Guidelines"] = "Verified Surgical Consensus / Standard Guidelines"
    return clean

def generate_and_verify_mcq(item):
    snips_txt = format_snippets(item.get("big3_snippets", []))
    author_prompt = f"""You are a senior Indian MCh Surgical Faculty examiner writing ONE 100% original, exit-level NEET SS Surgical Group clinical vignette MCQ.

CONCEPT SIGNAL (for topic guidance only - DO NOT copy phrasing):
System: {item['system_title']} ({item['system_slug']})
Topic cue: {item['concept_clue']}
Key angle: {item['answer_clue']}

VERIFIED TEXTBOOK EXCERPTS (ground all numbers, cutoffs, and citations strictly in these excerpts when provided):
{snips_txt}

STRICT AUTHORING RULES:
1. Write a rich, realistic clinical vignette (50-110 words) testing clinical management, staging, or high-yield classification (NEVER write generic "All of the following are true EXCEPT" stems).
2. Engineer 4 plausible options (keys A, B, C, D) where every distractor would be right in a slightly different clinical scenario.
3. Plain text ONLY (no markdown asterisks) inside stem, options, pivot_clue, verdict_1line, and distractor_flips.
4. Markdown tables/bullets + optional tags ([PYQ], [HIGH-REPEAT], [TRAP]) ARE encouraged inside visual_aid_md and also_tested.
5. In visual_aid_md, include the COMPLETE exam criteria/table for the tested rule so no sibling question angle is missed.
6. In big3_refs, ONLY cite books and page numbers explicitly present in the VERIFIED TEXTBOOK EXCERPTS above (or "Guidelines" for guideline-based items). Never invent page numbers.
7. Never use em dashes.

Return ONLY valid JSON with these exact keys:
{{
  "subtopic": "Concise 2-5 word subtopic",
  "difficulty": "MODERATE | HARD | TRAP",
  "stem": "Original clinical vignette ending in a clear single-best-answer question",
  "options": [{{"key":"A","text":"..."}},{{"key":"B","text":"..."}},{{"key":"C","text":"..."}},{{"key":"D","text":"..."}}],
  "correct_key": "A | B | C | D",
  "pivot_clue": "1 concise sentence identifying the exact vignette cue that decides the answer",
  "verdict_1line": "1 concise sentence explaining why the correct option is mandatory",
  "distractor_flips": {{"X":"Exact scenario where wrong option X becomes right", "Y":"...", "Z":"..."}},
  "visual_aid_md": "Compact markdown comparison table, flowchart, or complete criteria list",
  "also_tested": ["3 to 5 concise bullets of other high-yield exam triggers on this same disease"],
  "big3_refs": {{"Bailey_28th": "Ch. ... | p. ...", "Guidelines": "..."}},
  "textbook_nuance": "Optional concise nuance or null"
}}"""

    draft, author_model = call_gemini_json(author_prompt, AUTHOR_MODELS, temp=0.3)

    # GATE 1: Hard programmatic validation
    stem = str(draft.get("stem", "")).strip()
    opts = draft.get("options", [])
    ck = str(draft.get("correct_key", "")).upper().strip()
    if len(stem.split()) < 30:
        return False, "Stem too short (<30 words)", draft, author_model
    if re.search(r'all of the following.*except', stem, re.I):
        return False, "Generic EXCEPT stem rejected", draft, author_model
    if not isinstance(opts, list) or len(opts) != 4 or {o.get("key") for o in opts} != {"A", "B", "C", "D"}:
        return False, "Invalid options structure", draft, author_model
    if ck not in {"A", "B", "C", "D"}:
        return False, "Invalid correct_key", draft, author_model

    # Originality check (<15% 4-gram overlap)
    raw_ref = f"{item.get('concept_clue','')} {item.get('answer_clue','')} " + " ".join(s['excerpt'] for s in item.get('big3_snippets', []))
    ov = ngram_overlap(stem, raw_ref, n=4)
    if ov >= 0.15:
        return False, f"4-gram overlap too high ({ov:.2f})", draft, author_model

    flips = draft.get("distractor_flips", {})
    wrong_keys = [k for k in ["A", "B", "C", "D"] if k != ck]
    if not isinstance(flips, dict) or not all(k in flips and len(str(flips[k]).strip()) > 10 for k in wrong_keys):
        return False, "Missing distractor flips for all 3 wrong options", draft, author_model

    # GATE 2: Independent Blind-Solver Verification (Receives NO answer key!)
    opts_str = "\n".join(f"{o['key']}. {o['text']}" for o in opts)
    judge_prompt = f"""You are an independent, skeptical senior surgical board examiner auditing a newly written NEET SS Surgical Group MCQ.
Solve the question BLIND from first principles using the reference excerpts and 2025-2026 surgical standards.

QUESTION STEM:
{stem}

OPTIONS:
{opts_str}

REFERENCE EXCERPTS:
{snips_txt}

Evaluate strictly:
1. Pick the single best answer key (A, B, C, or D).
2. Rate your confidence (HIGH, MEDIUM, or LOW).
3. Set has_flaw to true if two options are equally defensible, the stem contradicts clinical reality, math is wrong, or an outdated guideline (pre-ATLS 11th / pre-TG18 / outdated staging) is used.
4. Set grounded_ok to false if any number/cutoff contradicts the reference excerpts.

Return ONLY valid JSON:
{{
  "blind_answer": "A | B | C | D",
  "confidence": "HIGH | MEDIUM | LOW",
  "has_flaw": false,
  "grounded_ok": true,
  "flaw_note": "Brief reason if flaw exists, else empty string"
}}"""

    time.sleep(4) # gentle RPM pacing on free tier
    verdict, judge_model = call_gemini_json(judge_prompt, JUDGE_MODELS, temp=0.1)

    b_ans = str(verdict.get("blind_answer", "")).upper().strip()
    conf = str(verdict.get("confidence", "")).upper().strip()
    has_flaw = bool(verdict.get("has_flaw", True))
    grounded_ok = bool(verdict.get("grounded_ok", False))
    flaw_note = str(verdict.get("flaw_note", "")).strip()

    if b_ans != ck or conf != "HIGH" or has_flaw or not grounded_ok:
        reason = f"BlindJudge({judge_model}) mismatch/flag: author={ck}, blind={b_ans}, conf={conf}, flaw={has_flaw}, grounded={grounded_ok} | {flaw_note}"
        return False, reason, draft, f"{author_model}+{judge_model}"

    # Clean citations against retrieved pages
    draft["big3_refs"] = sanitize_big3_refs(draft.get("big3_refs", {}), item.get("big3_snippets", []))
    return True, "VERIFIED_BLIND_PASS", draft, f"{author_model}+{judge_model}"

def generate_and_verify_pearl(item):
    snips_txt = format_snippets(item.get("big3_snippets", []))
    prompt = f"""You are a senior surgical faculty editor authoring ONE ultra-high-yield Clavis Revision Note & Comparison Table for NEET SS Surgical Group.

TOPIC: {item['title_seed']}
SYSTEM: {item['system_slug']}

VERIFIED TEXTBOOK EXCERPTS:
{snips_txt}

RULES:
1. 100% original clean-room wording (zero verbatim copying). Never use em dashes.
2. Structure cleanly with:
   - ### 1-Minute Core Rules (concise bullets)
   - A crisp Markdown comparison table (| Col 1 | Col 2 | ...) or decision flowchart
   - Visual badges inline where appropriate: [PYQ], [HIGH-REPEAT], [TRAP], [DEEP]
3. Cite ONLY verified books/pages from the excerpts above (or Guidelines).

Return ONLY valid JSON:
{{
  "title": "Clean concise title (max 85 chars)",
  "pearl_type": "COMPARISON_TABLE | FLOWCHART | PEARL",
  "summary_md": "Full formatted markdown note (200-420 words)",
  "big3_citations": {{"Bailey_28th": "...", "Guidelines": "..."}}
}}"""
    draft, m_used = call_gemini_json(prompt, AUTHOR_MODELS, temp=0.25)
    summary = str(draft.get("summary_md", "")).strip()
    title = str(draft.get("title", "")).strip()
    if len(summary.split()) < 60 or not title:
        return False, "Note too short or missing title", draft, m_used
    draft["big3_citations"] = sanitize_big3_refs(draft.get("big3_citations", {}), item.get("big3_snippets", []))
    return True, "VERIFIED_NOTE", draft, m_used

def main():
    ensure_factory_table()
    done_keys = get_done_keys()
    print(f"[CLAVIS FACTORY] Loaded {len(done_keys)} previously processed items from Turso.")

    with gzip.open("factory/queue_mcqs.json.gz", "rt", encoding="utf-8") as f:
        mcq_q = json.load(f)
    with gzip.open("factory/queue_pearls.json.gz", "rt", encoding="utf-8") as f:
        pearl_q = json.load(f)

    pending_mcqs = [x for x in mcq_q if x["queue_key"] not in done_keys][:MCQS_PER_RUN]
    pending_pearls = [x for x in pearl_q if x["queue_key"] not in done_keys][:PEARLS_PER_RUN]
    print(f"[CLAVIS FACTORY] Queueing this run: {len(pending_mcqs)} MCQs + {len(pending_pearls)} Notes/Pearls.")

    pub_m, quar_m, pub_p = 0, 0, 0

    for item in pending_mcqs:
        qk = item["queue_key"]
        print(f"Processing {qk} ({item['system_slug']})...")
        try:
            ok, reason, draft, models = generate_and_verify_mcq(item)
            qid = f"CLV-AUTO-{qk.replace('MCQ_', '').replace('_', '-')}"[:38]
            if ok:
                q_cols = [
                    "id","exam_family","specialty_group","system_slug","subtopic","pool_type","gt_id","gt_section",
                    "yield_tier","source_origin","pyq_tag","difficulty","stem","options_json","correct_key",
                    "pivot_clue","verdict_1line","distractor_flips_json","visual_aid_md","also_tested_json",
                    "big3_refs_json","textbook_nuance","linked_pearl_id"
                ]
                q_vals = [
                    qid, "NEET_SS", "SURGICAL", item["system_slug"],
                    str(draft.get("subtopic", "Surgical Core"))[:80], "QBANK_CORE", None, None,
                    item.get("yield_tier", "T2_CONSENSUS"), item.get("source_origin", "BIG_3_TEXTBOOK"),
                    "NEET SS PYQ Core" if item.get("is_pyq") else None,
                    str(draft.get("difficulty", "MODERATE")).upper(),
                    draft["stem"], json.dumps(draft["options"]), draft["correct_key"],
                    draft["pivot_clue"], draft["verdict_1line"],
                    json.dumps(draft["distractor_flips"]), draft.get("visual_aid_md"),
                    json.dumps(draft.get("also_tested", [])), json.dumps(draft["big3_refs"]),
                    draft.get("textbook_nuance"), None
                ]
                turso_exec([
                    (f"INSERT OR REPLACE INTO questions ({','.join(q_cols)}) VALUES ({','.join(['?']*len(q_cols))})", q_vals),
                    ("INSERT OR REPLACE INTO factory_log (queue_key, item_type, status, generated_id, model_used, reason, payload_json) VALUES (?,?,?,?,?,?,?)",
                     [qk, "MCQ", "PUBLISHED", qid, models, reason, None])
                ])
                pub_m += 1
                print(f"  [PUBLISHED] {qid} via {models}")
            else:
                turso_exec([(
                    "INSERT OR REPLACE INTO factory_log (queue_key, item_type, status, generated_id, model_used, reason, payload_json) VALUES (?,?,?,?,?,?,?)",
                    [qk, "MCQ", "QUARANTINED", qid, models, reason[:400], json.dumps(draft)[:8000]]
                )])
                quar_m += 1
                print(f"  [QUARANTINED] {qk}: {reason[:120]}")
        except Exception as e:
            err_s = str(e)
            print(f"  [STOP/DEFER] {qk}: {err_s[:180]}")
            if "429" in err_s:
                print("Daily or per-minute quota reached. Exiting cleanly so next scheduled run resumes automatically.")
                break
        time.sleep(6)

    for item in pending_pearls:
        qk = item["queue_key"]
        print(f"Processing Note {qk} ({item['system_slug']})...")
        try:
            ok, reason, draft, m_used = generate_and_verify_pearl(item)
            pid = f"pearl_auto_{qk.lower()}"[:42]
            if ok:
                turso_exec([
                    ("""INSERT OR REPLACE INTO pearls_notes
                        (id, exam_family, specialty_group, system_slug, title, pearl_type, summary_md, svg_asset_path, big3_citations_json)
                        VALUES (?,?,?,?,?,?,?,?,?)""",
                     [pid, "NEET_SS", "SURGICAL", item["system_slug"], draft["title"][:95],
                      draft.get("pearl_type", "COMPARISON_TABLE"), draft["summary_md"], None,
                      json.dumps(draft["big3_citations"])]),
                    ("INSERT OR REPLACE INTO factory_log (queue_key, item_type, status, generated_id, model_used, reason, payload_json) VALUES (?,?,?,?,?,?,?)",
                     [qk, "PEARL", "PUBLISHED", pid, m_used, reason, None])
                ])
                pub_p += 1
                print(f"  [PUBLISHED NOTE] {pid}: {draft['title'][:60]}")
            else:
                turso_exec([(
                    "INSERT OR REPLACE INTO factory_log (queue_key, item_type, status, generated_id, model_used, reason, payload_json) VALUES (?,?,?,?,?,?,?)",
                    [qk, "PEARL", "QUARANTINED", pid, m_used, reason[:400], json.dumps(draft)[:8000]]
                )])
        except Exception as e:
            print(f"  [DEFER NOTE] {qk}: {str(e)[:150]}")
            if "429" in str(e):
                break
        time.sleep(6)

    print(f"\n[RUN COMPLETE] Published MCQs: {pub_m} | Quarantined for Review: {quar_m} | Published Notes: {pub_p}")

if __name__ == "__main__":
    main()