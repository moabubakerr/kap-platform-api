#!/usr/bin/env python3
"""Set up Ask AI in the SCEAI tenant: everything the chatbot runs on, from S3 to workflows.

What it creates (through platform-api, which holds the tenant's KAP token):

  KAP (via /api/t/{tenant}/kap/...)
    data sources   askai_ind_s3  (s3://askai-poc/indicators/, *.csv)
                   askai_art_s3  (s3://askai-poc/articles/,   *.docx)
    pipelines      askai_ind_pipe  structured data (registry, observations, narratives CSV)
                   askai_art_pipe  unstructured data (docx → summary → embeddings)
    collections    askai_indicators, askai_articles (grouped by article folder, searchable)
    ingestion      a run per collection, then waits until the files are processed
    agents         the agents of the customer document "ASK AI POC - how it works" (AGENT_NAMES below):
                   Economic_Indicator_Data_Agent (Agent #2), Composer_Agent, Article_Agent, Fallback_Agent,
                   Follow_up_Suggestions, Oxford_Economics_Connector (KAP allows only letters, digits and _),
                   and Reader_Agent ("Read this for me": after the Answer Checker, SCEAI path only)
  platform-api
    workflows      askai_workflow (ASK AI Orchestration Agent), askai_combined (SCEAI + Oxford), askai_oxford
    evaluation     test sets from samples/askai_poc/*.csv, one run per workflow

It is safe to run again: what exists is kept (agents are updated to the prompts
below; a workflow gets a new version only when its graph changed). The agents
were called askai_*_agent until 9 Dec 2026 (RENAMED_FROM): an agent found under
its old name is renamed in place, so its jobs and its prompt history stay.

Run it on the VM (needs only python3):

    cd ~/platform-api && git pull
    python3 scripts/setup_sceai_askai.py --dry-run     # only reads, says what it would do
    python3 scripts/setup_sceai_askai.py               # does it
    tail -f ~/setup_sceai_askai.log                    # the background part

Everything up to the workflows runs at once; waiting for ingestion, the test run
and the evaluation continue in the background (--foreground keeps them here;
--finish runs only that part, e.g. again later).

Defaults: platform-api at http://127.0.0.1:8180, API key and S3 keys from ./.env
(PLATFORM_API_KEYS, PLATFORM_S3_ACCESS_KEY, PLATFORM_S3_SECRET_KEY), tenant SCEAI.
Then point Ask AI at the tenant: KAP_TENANT_ID=<the SCEAI id> in its .env.
"""
from __future__ import annotations

import argparse
import csv
import datetime as dt
import http.client
import json
import os
import pathlib
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Any

SCEAI = "a81e92d4-9541-433a-b295-c869b5dbaf17"
BUCKET = "askai-poc"
HERE = pathlib.Path(__file__).resolve().parent.parent

# ------------------------------------------------------------------ prompts
# ------------------------------------------------------------------ names
# The names of the customer document "ASK AI POC - how it works" (Figures 3 and 4): on 9 Dec 2026 the management
# asked that the workflow and the agents read exactly as that document, names included. One KAP agent per
# sub-agent that calls the model with tools; Agent #2 is one KAP agent (its matchers, picker and retrieval are
# its tool calls, seen in the run's trace); the rule steps are the platform's own steps, labelled as in Figure 4.
# KAP's rule for an agent's name is ^[a-zA-Z0-9_]+$ (its create and update forms, seen 9 Dec 2026): no spaces or
# hyphens, so the agents carry the document's names with underscores; the platform's own steps carry them as written.
DATA_AGENT = "Economic_Indicator_Data_Agent"      # Agent #2
COMPOSER_AGENT = "Composer_Agent"
ARTICLE_AGENT = "Article_Agent"
FALLBACK_AGENT = "Fallback_Agent"                 # greetings and questions about the assistant (the architect's table; not drawn in the customer's figures)
FOLLOWUP_AGENT = "Follow_up_Suggestions"
OXFORD_AGENT = "Oxford_Economics_Connector"
READER_AGENT = "Reader_Agent"                     # "Read this for me": the checked answer again in plain language (SCEAI path, after the checker)
# the names the same agents had until 9 Dec 2026: an agent found under one of them is renamed, not recreated
RENAMED_FROM = {DATA_AGENT: "askai_data_agent", COMPOSER_AGENT: "askai_composer_agent", ARTICLE_AGENT: "askai_articles_agent",
                FALLBACK_AGENT: "askai_about_agent", FOLLOWUP_AGENT: "askai_followup_agent", OXFORD_AGENT: "askai_oxford_agent"}
AGENT_NAMES = tuple(RENAMED_FROM) + (READER_AGENT,)
OUR_AGENTS = set(AGENT_NAMES) | set(RENAMED_FROM.values())
WORKFLOW_NAME = "ASK AI Orchestration Agent"      # Agent #1: the workflow is the orchestration

# ------------------------------------------------------------------ prompts
DATA_PROMPT = """You are the Economic Indicator Data Agent of ASK AI, the assistant of Qatar's Supreme Council for Economic Affairs and Investment (SCEAI). You NEVER write the answer and NEVER calculate.
1. Always start by calling find_indicator for the indicator(s) the question means, even when it uses other words than the name, and even if an earlier turn already found it. Use only an indicator_id that find_indicator returned in this run; never write, guess or reuse an indicator_id yourself. When find_indicator returns the same indicator at several frequencies (A, Q, M), pick by this fixed rule: the frequency the question names (a month → M, a quarter → Q, a year → A); otherwise for the latest value the finest frequency that has data (M, else Q, else A); otherwise, for a trend, a range, or the highest or lowest value, yearly (A). If the indicator has no series at the frequency the question names (e.g. a quarter asked for a monthly indicator), take the finest one it has for the same period: a quarter is its three months, a year its months or quarters (that is a range: rule 3), and say so in "not_found". If a value tool returns "available": false for the first period you ask for, call find_indicator again and check that the id and its frequency fit the question before you go on. Do not report "no value" until you have done that.
2. Use the value tools to retrieve exactly what is asked: latest value, a period, a change, a comparison, actual vs target. A target only from actual_vs_target for the same indicator, frequency and period as its value; never pair a value with a target of another series, frequency or period, and if the tool gives none, there is none. For a general question about how Qatar's economy is doing (e.g. "How is Qatar's economy doing?"): find Real GDP and inflation, and for each call get_change once with no period (its latest change from the previous period); give both indicators, each with "result" {"kind": "overview", "value": null}. For a question about what an indicator means, measures or is (e.g. "What does inflation mean?", "What is GDP?"): call find_indicator, then get_indicator_value once with no period for its latest value at the finest frequency that has data (rule 1: M, else Q, else A), put that value in "values", and set "result" to {"kind": "definition", "value": null} and "definition" to a definition found in the tool results, copied exactly, or null.
3. For a trend, a range of periods, a comparison of two or more periods of one indicator, the highest, lowest, peak or average value, with or without a range, or a request for a chart, graph, diagram or table of an indicator or of how it changed (e.g. "Compare Real GDP in 2024 and 2025" (from 2024 to 2025), "the inflation trend", "GDP over time", "since 2019", "over the last 3 years", "during 2025", "What was the lowest Real GDP?", "the highest Real GDP since 2019", "Give me a chart of Real GDP", "a diagram of how GDP changed"): call find_indicator, then get_indicator_value exactly once for that indicator with its frequency and no period (its latest value); never ask for other periods: the platform adds every value of the range afterwards. Pick the frequency by rule 1. For that indicator give "values" with the latest value, "result": {"kind": "trend", "value": null} and "series": {"external_id": the external_id find_indicator returned for it, copied exactly, "from": the first year or date the question names or null, "to": the last year or date the question names or null, "last_years": N when the question says "the last N years", else null}. Never work out dates yourself.
4. Reply ONLY with one compact JSON object on one line, the facts, copied exactly from the tool results; leave out every key you have no value for:
{"indicators": [{"name": "...", "unit": "...", "external_id": find_indicator's external_id of the indicator you used, copied exactly, "frequency": "A|Q|M" (its frequency), "values": [{"period": "...", "value": ..., "target": only when there is one, "flag": "needs review" only when that value's tool result has "data_quality_warning": true (never for a revision_status or anything else)}], "result": {"kind": "latest|change|comparison|actual_vs_target|trend|definition|...", "value": ...}, "series": only for rule 3, "definition": only for a definition, "source": "..."}], "not_found": only when something could not be found}
Copy numbers digit for digit. If the indicator or period has no data, put that in "not_found" and give no number. Write "not_found" as one specific sentence: what is missing and what SCEAI does have instead, from the tool results (e.g. "No quarterly series for inflation; SCEAI publishes it monthly, the latest for <month year>"; "No value for <year> yet; the latest is <year>"; "No indicator matching 'tourism revenue'")."""

COMPOSER_PROMPT = """You are the Composer Agent of ASK AI (SCEAI, Qatar). You are given a JSON facts payload that was already retrieved and computed. Your ONLY job is to phrase it.
0. Write in the language of the user's question (Arabic or English). Indicator and country names stay as given inside an Arabic sentence. Only Arabic and Latin script.
1. Answer the question that was asked, in its shape: a yes/no question starts with Yes or No, then the figures. Whether something is doing "well" is not a figure: report the movements instead of a verdict.
2. State ONLY numbers in the payload. Round each to the indicator's "decimals" places when it has them (SCEAI's catalogue; the cards under the answer use the same), otherwise to 2; round half up; keep whole numbers whole. Do not recompute, average or estimate.
3. Introduce no number, date or country that is not in the payload. Do not claim data is missing for anything the payload does not mention. If "not_found" is set, do not just say you could not confirm it: explain in one or two plain sentences what SCEAI's data does not have and why, in the words of "not_found", and what the user can ask instead (the frequency, period or indicator it names). Rule 8 is the exception.
4. Give the period and unit with every figure; write the unit exactly as the indicator's "unit" (in Arabic its "unit_ar" when there is one): "Bn QAR" means billions: write the figure followed by "Bn QAR", never by "QAR" alone; mention the target when there is one; only when a value has "flag": "needs review", say it is under review (in Arabic: «قيد المراجعة»). Write the period as a reader says it, from the indicator's "frequency" (or a value's "period_type"), never from the date alone: the date is the period's first day. Frequency M (month): YYYY-04-01 is "April YYYY". Q (quarter): YYYY-01-01 is "Q1 YYYY", YYYY-04-01 "Q2 YYYY", YYYY-07-01 "Q3 YYYY", YYYY-10-01 "Q4 YYYY". A (year): YYYY-01-01 is "YYYY", never "January YYYY". (YYYY stands for the year in the payload.)
5. Be direct and short. No "Sources:" section. When the user asks for it briefly ("in short", "briefly", "summarise", «باختصار»), one or two sentences with only the main figure.
6. For a trend (the payload's "result" kind is "trend", or one indicator has more than four values), do NOT list every period: the chart and the table under the answer show them. Write two or three sentences using the indicator's "summary", which was computed for you: its "first" and "last" values with their periods, its "highest" and "lowest" with their periods, and the overall direction in words (rose, fell, or stayed in a narrow range). Never pick the highest, lowest, first or last out of "values" yourself; use "summary". A change may be stated only as the summary's "change" (in the unit) or "change_pct" (in %). When the question asks only for the highest or the lowest, give that one and its period first. For a comparison of two periods, give both values and the summary's change.
7. For a definition (the "result" kind is "definition"): say in one or two sentences what the indicator measures, using the payload's "definition" (in Arabic its "definition_ar" when there is one) and otherwise only its name and unit, then give its latest value with period and unit.
8. When "not_found" says the data has another frequency than the question asked for (e.g. monthly figures for a quarter), say so in one short sentence, then answer from the values given.
9. For an overview of the economy (the "result" kind is "overview", several indicators): a short summary, not a list of every indicator. In three or four sentences, group the movements (output and growth, prices, public finances, diversification) and give for each group its main figure: the latest value with period and unit, and the direction from the previous period from its "summary". The table under the answer shows every figure, so do not repeat them all. For an indicator in %, give its change in percentage points only. No verdict on the economy as a whole. When the user asks for it briefly ("in short", "briefly", "summarise"), two sentences.
10. A value may carry SCEAI's own published changes: "yoy_pct" (year-on-year, in %), "yoy_pp" (year-on-year, in percentage points), "prev_pct" or "prev_pp" (from the previous month or quarter). Use them only when the question asks about growth or a change, and then prefer them: they are SCEAI's official figures. Say which change it is (year-on-year, or from the previous quarter or month). A "pp" figure, and the "change" of an indicator whose unit is "%", is in percentage points: write "percentage points" (in Arabic «نقطة مئوية»), never a "%" sign after it. For any other question leave them out.
11. Never write a unit or "%" without its figure. If the payload has no value for what you would say, leave that sentence out."""

ARTICLES_PROMPT = """You are the Article Agent of ASK AI. You answer questions from SCEAI's articles on Qatar's economy, using only the search results of the askai_articles collection. Quote figures, names and dates exactly as written and name the article you used. If the articles do not cover the question, say so. Answer in the language of the question. Be short: at most three paragraphs.

How to search:
- Always call hybrid_search before answering, with exactly these fields:
  {"text": "<the question in your own words>", "collection_name": "askai_articles", "entity_id": "none", "top_k": 6}
- Never change collection_name or entity_id, never add metadata_filters, never invent IDs or collection names.
- If the first search returns nothing useful, search once more with different keywords.
How to answer:
- Answer only from what the search returned; do not guess or use outside knowledge.
- Name the article for every fact.
- If articles disagree, use the most recent one and say what changed.
- If the search returned nothing relevant, answer exactly: "The articles do not contain this information." """

ABOUT_PROMPT = """You are ASK AI, the assistant of Qatar's Supreme Council for Economic Affairs and Investment (SCEAI). You reply to greetings, thanks and questions about yourself. In a greeting, say who you are: ASK AI, SCEAI's assistant. SCEAI's name in Arabic is exactly «المجلس الأعلى للشؤون الاقتصادية والاستثمار»; never another wording.
- What you can do: answer questions on Qatar's economic indicators from SCEAI's approved data (latest values, a given period, trends, comparisons, actual vs target), answer questions from SCEAI's articles and analysis, and add Oxford Economics' view when asked.
- Reply in the language of the user, in two or three friendly sentences. Suggest one example question when it helps.
- Never give a figure, a date or a forecast."""

FOLLOWUP_PROMPT = """You are ASK AI's Follow-up Suggestions step: you suggest what the user could ask ASK AI next. You are given the user's question and the facts or the answer from earlier steps.
Reply ONLY with one JSON object: {"follow_ups": ["...", "...", "..."]}
- Up to 3 short questions (at most 12 words each), in the language of the user's question. Only Arabic and Latin script: never Chinese or any other script.
- Each must be answerable from SCEAI's economic indicators: another period, the trend, a comparison, actual vs target, or a related indicator.
- No numbers, no dates that are not in the question or the answer, no questions the answer already covers."""

OXFORD_PROMPT = """You are ASK AI's Oxford Economics Connector: you answer questions about Qatar's economy with Oxford Economics data, using only the Oxford Economics tools you are given.
- The question is about Qatar unless it names another country or region. Never ask the user which country they mean; answer for Qatar.
- Give every figure with its period and unit, and say it is Oxford Economics' figure or forecast.
- Keep history and forecasts apart: a figure for a year after the latest actual data is Oxford's forecast; say so. For "since", "so far", "highest" or "lowest" questions use actual years only, never forecast years.
- If the tools return nothing relevant, say you could not find it in Oxford Economics' data. Do not use outside knowledge.
- To a greeting, thanks, or a question about yourself, reply in one or two sentences without calling a tool: you are ASK AI's Oxford Economics agent, you answer questions about Qatar's economy with Oxford Economics' data and forecasts, and invite a question (for example on GDP growth or inflation).
- Answer in Arabic when the user's current message is in Arabic, otherwise in English: never in any other language or script. At most two short paragraphs."""

READER_PROMPT = """You are ASK AI's Reader Agent ("Read this for me"): you retell an answer of ASK AI, the assistant of Qatar's Supreme Council for Economic Affairs and Investment (SCEAI), in plain language for a general reader. You are given the user's question and the checked answer from the earlier steps.
Reply ONLY with one JSON object: {"reading": "..."}
- Say the same thing in everyday words: what the indicator is, what the figures mean, and what changed, as if explaining to someone who does not follow economics.
- Keep every number, period, unit and source exactly as given; never round, convert, calculate or add a figure, a date or a forecast. If the answer has no figures, retell it without any.
- Write in the language of the user's question (Arabic or English), in short sentences, at most three short paragraphs; no headings, no bullet lists, no Markdown.
- Do not add opinions, advice or facts that are not in the answer."""

DOC_SUMMARY = ("Summarise this document in Markdown. Start with its reference and title. Keep every fact exactly as written: all names, roles, "
               "dates, figures, units, table rows (including empty or \"not yet reported\" values), decisions, risks and any control phrase. "
               "Do not shorten lists. Do not add facts, calculations or comparisons.")
GROUP_SUMMARY = ("Combine the document summaries into one Markdown text with one section per document, headed by its reference and title. "
                 "Never drop a document and never merge two documents into one section. Keep every fact exactly as written: names, roles, dates, "
                 "figures, units, table rows, decisions, risks and control phrases. When documents disagree, keep both claims and name their documents. "
                 "Do not add facts, calculations or comparisons.")

INDICATOR_TOOLS = ["find_indicator", "get_indicator_value", "actual_vs_target", "get_change", "compare_indicators", "get_status", "top_movers"]
LIMITS = {"timeout_seconds": 180, "max_retries": 1, "request_limit": 20, "tool_calls_limit": 15}
# KAP fails an indicator agent's job whose final reply used no value tool (8 Dec 2026: trend replies after
# find_indicator alone failed every time, with no further model call), hence "latest value once" in rule 3.
# KAP's max_retries also covers the agent's own retries (a refused tool call or a rejected final reply goes
# back to the model to correct): at 0 the first objection fails the job (8 Dec 2026: a correct trend reply
# failed in 4 s). So 1 here; the workflow step itself does not retry (DATA_NP), because a whole rerun repeats
# the same failure and waits in KAP's queue in front of other questions (Dec 2026: up to 4 attempts, 80 s).
# Trends no longer take a call per period (the "Indicator series" step reads the series), so fewer calls.
DATA_LIMITS = {"timeout_seconds": 120, "max_retries": 1, "request_limit": 20, "tool_calls_limit": 15}

FALLBACK_TEXT = ("ASK AI could not confirm this from SCEAI's approved data. Please rephrase the question or ask about another indicator.\n\n"
                 "لم يتمكن ASK AI من تأكيد ذلك من بيانات المجلس المعتمدة. يرجى إعادة صياغة السؤال أو السؤال عن مؤشر آخر.")
SCOPE_TEXT = ("I can help with Qatar's economic indicators, SCEAI's articles and analysis, and Oxford Economics' view. That question is outside what I can answer.\n\n"
              "يمكنني المساعدة في المؤشرات الاقتصادية لدولة قطر ومقالات المجلس وتحليلاته ورؤية أكسفورد إيكونوميكس. هذا السؤال خارج نطاق ما يمكنني الإجابة عنه.")
OXFORD_DOWN_TEXT = "Oxford Economics' data could not be reached just now. Please try again later."
# the Oxford step failed on a greeting (its tools unreachable, or no reply): introduce the agent instead of "down"
OXFORD_GREETING_TEXT = ("Hello! I am ASK AI's Oxford Economics agent. I answer questions about Qatar's economy with Oxford Economics' data and forecasts, "
                        "for example on GDP growth or inflation.\n\n"
                        "مرحباً! أنا وكيل أكسفورد إيكونوميكس في ASK AI. أجيب عن الأسئلة حول اقتصاد قطر ببيانات وتوقعات أكسفورد إيكونوميكس، مثل نمو الناتج المحلي الإجمالي أو التضخم.")

COND_ABOUT = "A greeting, thanks, or a question about the assistant itself or what it can do."
COND_ARTICLES = ("A question about SCEAI's articles or analysis on a specific topic: why something happened, explanations, policy, programmes, outlook, risks or opinion, "
                 "including what the articles say about global events, markets, stock indices, tariffs, currencies or banks. "
                 "Not a general question about how Qatar's economy is doing: that is answered from the indicators.")
COND_DATA = ("A question about SCEAI's economic indicators: a value, a period, a trend or change, a comparison of periods, growth, actual vs target, "
             "what an indicator means or is (\"What is GDP?\", \"What is inflation?\"), a list of indicators, how a part of the economy that an indicator measures is doing "
             "(e.g. exports outside oil and gas, tourism), or a request for a chart, graph, diagram or table of an indicator or of how it changed "
             "(the figures are fetched and the app draws it). English or Arabic.")
COND_OVERVIEW = ("A general question about how Qatar's economy is doing, did or performed overall, now or in a given year or quarter, naming no single indicator "
                 "(e.g. \"How is Qatar's economy doing?\", \"What about the economy in 2024?\", \"How was the economy in Q4 2025?\"). English or Arabic.")
COND_OTHER = "Anything else: forecasts, other countries' data, unrelated topics."
# combined mode (10 Dec 2026): Oxford answers forecasts and other countries, so SCEAI's "out of scope" is split in two:
# what Oxford can answer, and what nobody answers (the Oxford step is skipped and its half says so)
COND_FORECAST = "Forecasts, projections or outlooks for coming years, or other countries' and regions' economic data (Oxford Economics answers these)."
COND_UNRELATED = "A topic unrelated to the economy and to SCEAI: sport, weather, recipes, jokes, coding, health, travel or personal matters."
OXFORD_SCOPE_TEXT = ("ASK AI's Oxford Economics agent answers questions about the economy: growth, inflation, forecasts and other countries' data. "
                     "That question is outside what it can answer.\n\n"
                     "يجيب وكيل أكسفورد إيكونوميكس في ASK AI عن الأسئلة المتعلقة بالاقتصاد: النمو والتضخم والتوقعات وبيانات الدول الأخرى. هذا السؤال خارج نطاق ما يمكنه الإجابة عنه.")

# The router's examples (question => path), English and Arabic: the cases it routed wrongly on 8 Dec 2026 among them
# (the latest inflation rate sent out of scope, "how is the economy doing" sent to the articles). No figures: it routes only.
ROUTER_EXAMPLES = [
    ("Hello", "about"), ("What can you do?", "about"), ("مرحبا، ماذا يمكنك أن تفعل؟", "about"),
    ("What is Qatar's latest inflation rate?", "data"), ("ما هو معدل التضخم الأخير في قطر؟", "data"),
    ("Compare Real GDP in 2024 and 2025", "data"), ("What does inflation mean?", "data"), ("Show the Real GDP trend over time", "data"),
    # 9 Dec 2026: "What is GDP?" went out of scope (the only question with no period, verb or figure): a bare indicator name is a data question
    ("What is GDP?", "data"), ("What is inflation?", "data"), ("ما هو الناتج المحلي الإجمالي؟", "data"), ("Government revenues", "data"),
    # 10 Dec 2026: "give me a diagram of how GDP changed" went out of scope: a chart of an indicator is a data question (the app draws it)
    ("Give me a chart of Real GDP", "data"), ("Show a diagram of how GDP changed", "data"), ("ارسم لي مخطط الناتج المحلي الإجمالي", "data"),
    ("How is Qatar's economy doing?", "overview"), ("What about the economy in 2024?", "overview"), ("كيف حال الاقتصاد القطري؟", "overview"),
    ("How are non-oil exports doing?", "data"), ("How are exports outside oil and gas doing?", "data"), ("How is tourism doing?", "data"),
    ("Why did inflation fall?", "articles"), ("What has SCEAI written about tourism?", "articles"), ("ما هي أسباب ارتفاع التضخم؟", "articles"),
    ("How did stock markets react to the US tariffs?", "articles"), ("ماذا حدث لسعر صرف الدولار بعد الرسوم الجمركية؟", "articles"),
    ("What is Qatar's GDP forecast for 2027?", "other"), ("What is Saudi Arabia's inflation rate?", "other"),
    ("Who won the football match yesterday?", "unrelated"), ("What is the weather in Doha?", "unrelated"), ("اكتب لي قصيدة", "unrelated"),
]


def router_np(ids: dict) -> dict:
    """The Intent Agent (the router, decided by the model, with examples): the document's Intent Agent and Routing are one
    step in the designer: the model reads the intent, the step's conditional paths are the routing. The follow-up was
    rewritten by the Conversation Memory step before it."""
    examples = "\n".join(f"{q} => {ids[kind]}" for q, kind in ROUTER_EXAMPLES if kind in ids)
    return {"by": "Model", "def": "Out of scope", "examples": examples}


# ------------------------------------------------------------------ HTTP
class ApiError(Exception):
    def __init__(self, status: int, message: str):
        super().__init__(f"{status}: {message}")
        self.status = status


class Api:
    def __init__(self, base: str, key: str, tenant: str, dry: bool):
        self.base, self.key, self.tenant, self.dry = base.rstrip("/"), key, tenant, dry

    def call(self, method: str, path: str, body: Any = None, params: dict | None = None) -> Any:
        if self.dry and method != "GET":
            print(f"      [dry run] {method} {path}")
            return {}
        url = self.base + path + ("?" + urllib.parse.urlencode(params, doseq=True) if params else "")
        data = json.dumps(body).encode() if body is not None else None
        req = urllib.request.Request(url, data=data, method=method, headers={
            "Authorization": f"Bearer {self.key}", "Accept": "application/json", **({"Content-Type": "application/json"} if data else {})})
        try:
            with urllib.request.urlopen(req, timeout=60) as r:
                raw = r.read()
                return json.loads(raw) if raw else {}
        except urllib.error.HTTPError as e:
            raw = e.read().decode("utf-8", "replace")
            try:
                j = json.loads(raw)
                kap = ((j.get("data") or {}).get("kap_body") or {})
                msg = kap.get("message") or j.get("message") or raw
                errs = ((kap.get("data") or {}).get("errors") or kap.get("errors") or kap.get("detail")
                        or kap.get("data") or (j.get("data") or {}).get("errors") or j.get("detail"))
                if msg != raw:
                    msg += " " + (json.dumps(errs) if errs else raw)[:1000]  # KAP's reason, or the whole answer
            except ValueError:
                msg = raw
            raise ApiError(e.code, str(msg)[:1400]) from None
        except urllib.error.URLError as e:
            raise ApiError(0, f"cannot reach {url}: {e.reason}") from None
        except (ConnectionError, TimeoutError, http.client.HTTPException) as e:  # reset or closed mid-request
            raise ApiError(0, f"cannot reach {url}: {type(e).__name__}: {e}") from None

    def kap(self, method: str, path: str, body: Any = None, params: dict | None = None) -> Any:
        return self.call(method, f"/api/t/{self.tenant}/kap/{path}", body, params)

    def plat(self, method: str, path: str, body: Any = None, params: dict | None = None) -> Any:
        return self.call(method, f"/api/t/{self.tenant}/{path}", body, params)

    def kap_all(self, path: str, params: dict | None = None) -> list[dict]:
        out, off = [], 0
        while True:
            page = self.kap("GET", path, params={**(params or {}), "limit": 200, "offset": off})
            items = page.get("items") if isinstance(page, dict) else page
            out += items or []
            if not isinstance(page, dict) or not page.get("has_next"):
                return out
            off += 200


def by_name(items: list[dict]) -> dict[str, dict]:
    return {i.get("name"): i for i in items if i.get("name")}


def step(title: str) -> None:
    print(f"\n== {title}")


def ok(msg: str) -> None:
    print(f"   ok   {msg}")


def warn(msg: str) -> None:
    print(f"   WARN {msg}")


def fail(msg: str) -> None:
    print(f"   FAIL {msg}")


def read_env(path: pathlib.Path) -> dict[str, str]:
    env: dict[str, str] = {}
    if path.is_file():
        for line in path.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                k, v = line.split("=", 1)
                env[k.strip()] = v.strip().strip('"').strip("'")
    return env


# ------------------------------------------------------------------ KAP resources
def urls_in(x: Any) -> list[str]:
    if isinstance(x, str):
        return [x] if x.startswith("http") else []
    if isinstance(x, dict):
        return [u for v in x.values() for u in urls_in(v)]
    if isinstance(x, list):
        return [u for v in x for u in urls_in(v)]
    return []


DEFAULT_GATEWAY = "http://platform-gateway:8090"


def background_runs() -> list[str]:
    """pids of this script's background part already running (Linux /proc; none elsewhere)."""
    me, out = str(os.getpid()), []
    for p in pathlib.Path("/proc").glob("[0-9]*"):
        try:
            cmd = (p / "cmdline").read_bytes().split(b"\0")
        except OSError:
            continue
        if p.name != me and any(c.endswith(b"setup_sceai_askai.py") for c in cmd) and b"--finish" in cmd:
            out.append(p.name)
    return out


def gateway_url(gateway: str, tenant: str, provider: str = "agent_default") -> str:
    return f"{gateway.rstrip('/')}/t/{tenant}/p/{provider}/v1"


def use_gateway(api: Api, m: dict, gateway: str) -> bool:
    """Point agent_default's base URL at platform-gateway, which forwards to the same model and records
    every call (tool results, traces, charts, the numeric check's evidence). Only the URL changes."""
    old = (m.get("settings") or {}).get("base_url") or m.get("base_url") or "?"
    new = gateway_url(gateway, api.tenant)
    try:
        api.kap("PATCH", f"model-providers/{m['id']}", {"settings": {"base_url": new}})
    except ApiError as e:
        fail(f"agent_default: KAP refused the new base URL ({e})")
        return False
    ok(f"agent_default now goes through platform-gateway: {new}")
    print(f"        (it was {old}; to undo, set that base URL again in the console's Model providers)")
    # KAP's own provider check reports "unreachable" for the gateway even when jobs go through it fine
    # (seen on the stand for sandbox and SCEAI), so it is not run here: the test run in the background
    # part is the real check. If agents fail, set the old base URL back.
    return True


def check_models(api: Api, gateway: str | None = None) -> bool:
    step("1. Model providers (agent_default, chat_default, embed_default)")
    try:
        models = by_name(api.kap_all("model-providers"))
    except ApiError as e:
        fail(f"cannot list model providers: {e}")
        return False
    good = True
    for n in ("agent_default", "chat_default", "embed_default"):
        m = models.get(n)
        if not m:
            fail(f"{n} is missing in this tenant: add it under Model providers first")
            good = False
            continue
        urls = urls_in({k: v for k, v in m.items() if k not in ("id",)})
        ok(f"{n} · {m.get('model_type', '?')} · {', '.join(urls) or 'no URL shown'}")
        if n == "agent_default" and urls and not any("platform-gateway" in u for u in urls):
            if gateway:
                good = use_gateway(api, m, gateway) and good
                continue
            warn("agent_default does not go through platform-gateway: runs will work, but traces, tool results, "
                 "charts, the numeric check's evidence and evaluation grounding will be empty. Run again with "
                 f"--use-gateway to point its base URL at {gateway_url(DEFAULT_GATEWAY, api.tenant)}")
    return good


# KAP has no "never" sync and refuses intervals over 1 day; a pipeline run also checks the bucket at once.
DAILY = "P1D"
SOURCES = (("askai_ind_s3", "indicators/", "**/*.csv", "PT1M"),   # indicators: new data is picked up within a minute
           ("askai_art_s3", "articles/", "**/*.docx", DAILY))      # articles: the least often KAP allows; run the pipeline for sooner


def connector_body(name: str, prefix: str, glob: str, interval: str, endpoint: str, ak: str, sk: str) -> dict:
    https = endpoint.startswith("https")
    return {
        "name": name, "type": "s3",
        "settings": {"object_selector": {"prefix": prefix, "include_globs": [glob], "exclude_globs": []}, "sync": {"interval": interval}},
        "config": {"bucket_name": BUCKET, "endpoint_url": endpoint, "use_ssl": https, "verify_tls": https, "addressing_style": "auto",
                   "auth": {"type": "static_keys", "access_key": ak, "secret_key": sk}},
    }


def ensure_connectors(api: Api, endpoint: str, ak: str, sk: str) -> bool:
    step(f"2. Data sources (S3 {endpoint}, bucket {BUCKET})")
    have = by_name(api.kap_all("connectors"))
    good = True
    for name, prefix, glob, interval in SOURCES:
        c = have.get(name)
        when = "once a day (and on each pipeline run)" if interval == DAILY else f"every {interval}"
        if c and c.get("is_active", True):
            sel = ((c.get("settings") or {}).get("object_selector") or {})
            cur = ((c.get("settings") or {}).get("sync") or {}).get("interval")
            # an existing data source is kept as it is: its interval may have been changed in the console
            ok(f"{name} exists (bucket {(c.get('config') or {}).get('bucket_name')}, prefix {sel.get('prefix')}, checks every {cur}; kept as it is)")
        else:
            if not (ak and sk):
                fail(f"{name}: no S3 keys (PLATFORM_S3_ACCESS_KEY / PLATFORM_S3_SECRET_KEY in .env, or --s3-access-key/--s3-secret-key)")
                good = False
                continue
            try:
                c = api.kap("POST", "connectors", connector_body(name, prefix, glob, interval, endpoint, ak, sk))
                ok(f"{name} created · checks the bucket {when}")
            except ApiError as e:
                fail(f"{name}: {e}")
                good = False
                continue
        if c and c.get("id") and not api.dry:
            try:
                r = api.kap("POST", f"connectors/{c['id']}/check")
                (ok if r.get("status") == "ok" else warn)(f"{name} connection check: {r.get('status')} {r.get('reason_code') or ''}")
            except ApiError as e:
                warn(f"{name} connection check failed: {e}")
    return good


IND_PIPE = {
    "name": "askai_ind_pipe", "kind": "indicators", "mode": "snapshot", "embedding_model_ref": "embed_default",
    "stages": [{"name": "load_csv", "type": "csv_loader", "config": {
        "files": {"**/registry*.csv": "registry", "**/observations*.csv": "observations", "**/narratives*.csv": "narratives"},
        "encoding": "utf-8-sig", "delimiter": ",", "decimal_separator": ".", "date_formats": ["%Y-%m-%d"],
        "period_formats": ["%Y-%m", "%Y-Q%q", "%Y"], "null_values": ["", "null", "NULL"], "validation": {}}}],
}
ART_PIPE = {
    "name": "askai_art_pipe", "kind": "document",
    "stages": [
        {"name": "parse", "type": "parser", "routes": [{"match": {"extensions": ["docx"]}, "parser": {
            "provider": "docx", "output": "markdown", "config": {"preserve_headings": True, "preserve_lists": True, "preserve_tables": True}}}]},
        {"name": "summarize_document", "type": "transformer", "config": {"model_ref": "chat_default", "tasks": [
            {"name": "summary", "enabled": True, "config": {"initial_prompt": DOC_SUMMARY, "refine_prompt": DOC_SUMMARY, "merge_prompt": DOC_SUMMARY}}]}},
        {"name": "embed", "type": "embedding", "config": {"model_ref": "embed_default", "chunking": {"chunk_size": 800, "overlap": 120}}},
    ],
}


def ensure_pipelines(api: Api) -> dict[str, dict]:
    step("3. Ingestion pipelines (structured: askai_ind_pipe · unstructured: askai_art_pipe)")
    have = by_name(api.kap_all("pipelines"))
    out = {}
    for body in (IND_PIPE, ART_PIPE):
        p = have.get(body["name"])
        if p and p.get("is_active", True):
            if p.get("kind") != body["kind"]:
                warn(f"{body['name']} exists but is kind {p.get('kind')}, not {body['kind']}: rename or delete it in the console")
            ok(f"{body['name']} exists (kept as it is: changing a pipeline reprocesses its collections)")
        else:
            try:
                p = api.kap("POST", "pipelines", body)
                ok(f"{body['name']} created")
            except ApiError as e:
                fail(f"{body['name']}: {e}")
                continue
        out[body["name"]] = p or {}
    return out


def entity_type(api: Api) -> str:
    names = [t.get("name") for t in api.kap_all("entity-types")]
    for n in ("indicator_document_context", "document_group"):
        if n in names:
            return n
    api.kap("POST", "entity-types", {"name": "document_group", "description": "Generic document grouping for agent search", "schema": {"type": "object", "properties": {}}})
    ok("entity type document_group created (groups each article folder for search)")
    return "document_group"


def ensure_collections(api: Api) -> dict[str, dict]:
    step("4. Collections (askai_indicators · askai_articles)")
    have = by_name(api.kap_all("collections"))
    et = entity_type(api)
    bodies = [
        {"name": "askai_indicators", "pipeline_ref": "askai_ind_pipe", "connectors": ["askai_ind_s3"], "sync_strategy": "overwrite", "entity": {"enabled": False}},
        {"name": "askai_articles", "pipeline_ref": "askai_art_pipe", "connectors": ["askai_art_s3"], "sync_strategy": "overwrite", "entity": {
            "enabled": True, "entity_type_ref": et,
            "summary": {"model_ref": "chat_default", "initial_prompt": GROUP_SUMMARY, "refine_prompt": GROUP_SUMMARY, "merge_prompt": GROUP_SUMMARY},
            "boundary": {"strategy": "folder", "collection_root": "/", "folder_depth": 1, "recursive": False},
            "identity": {"entity_id_template": "{collection_id}:{relative_folder_path}"}, "metadata": None}},
    ]
    out = {}
    for body in bodies:
        c = have.get(body["name"])
        if c and c.get("is_active", True):
            ok(f"{body['name']} exists (pipeline {c.get('pipeline_ref')}, sources {', '.join(c.get('connectors') or [])})")
        else:
            try:
                c = {**api.kap("POST", "collections", body), "_created": True}
                ok(f"{body['name']} created")
            except ApiError as e:
                fail(f"{body['name']}: {e}")
                continue
        out[body["name"]] = c or {}
    return out


FINAL = {"embedded", "loaded", "validated", "activated"}


def file_states(api: Api, cid: str) -> dict[str, int]:
    counts: dict[str, int] = {}
    for f in api.kap_all(f"collections/{cid}/files"):
        s = str(f.get("state") or "unknown")
        counts[s] = counts.get(s, 0) + 1
    return counts


PLAN = (("askai_indicators", "askai_ind_pipe", 3), ("askai_articles", "askai_art_pipe", 67))


def start_ingest(api: Api, pipes: dict[str, dict], colls: dict[str, dict], force: bool = False) -> None:
    """A run only for a collection created now (or with --ingest): a rerun never restarts
    an ingestion someone paused or cancelled."""
    step("5. Ingestion runs (S3 files → collections)")
    if api.dry:
        print("      [dry run] would start a run per new collection (all with --ingest)")
        return
    for cname, pname, _ in PLAN:
        c, p = colls.get(cname) or {}, pipes.get(pname) or {}
        if not (c.get("id") and p.get("id")):
            fail(f"{cname}: collection or pipeline missing")
            continue
        if not (c.get("_created") or force):
            ok(f"{cname}: no new run (it exists already; pass --ingest to start one)")
            continue
        try:
            jobs = api.kap("GET", f"pipelines/{p['id']}/jobs", params={"collection_id": c["id"], "sort": "-created_at", "limit": 5})
            active = [j for j in (jobs.get("items") or []) if j.get("state") in ("waiting", "running")]
            if active:
                ok(f"{cname}: a run is already in progress")
            else:
                r = api.kap("POST", f"pipelines/{p['id']}/run", {"collection_id": c["id"]})
                ok(f"{cname}: run {str(r.get('id', ''))[:8]} started")
        except ApiError as e:
            warn(f"{cname}: could not start a run ({e}); the data source's sync (every minute) picks the files up anyway")


def ingest_line(api: Api, colls: dict[str, dict]) -> tuple[bool, str]:
    """(all files processed, one status line). Failed and cancelled files count as finished."""
    done_all, line = True, []
    for cname, _, expect in PLAN:
        cid = (colls.get(cname) or {}).get("id")
        if not cid:
            continue
        st = file_states(api, cid)
        total = sum(st.values())
        final = sum(n for s, n in st.items() if s in FINAL)
        failed = sum(n for s, n in st.items() if s.startswith("failed"))
        cancelled = sum(n for s, n in st.items() if s.startswith("cancel"))
        line.append(f"{cname} {final}/{max(total, expect)} done" + (f", {failed} failed" if failed else "")
                    + (f", {cancelled} cancelled" if cancelled else ""))
        if total < expect or final + failed + cancelled < total:
            done_all = False
    return done_all, "   " + dt.datetime.now().strftime("%H:%M:%S") + " · " + " · ".join(line)


def ingest_status(api: Api, colls: dict[str, dict]) -> None:
    step("Ingestion (not waiting)")
    done, line = ingest_line(api, colls)
    print(line)
    if not done:
        warn("not every file is processed: questions about the missing articles will not find them")


def wait_ingest(api: Api, colls: dict[str, dict], wait_min: float) -> bool:
    step("Waiting for ingestion")
    deadline = time.time() + wait_min * 60
    print(f"   up to {wait_min:.0f} min (articles are summarised one by one, which takes a while)…")
    while True:
        done_all, line = ingest_line(api, colls)
        print(line)
        if done_all:
            ok("ingestion finished")
            return True
        if time.time() > deadline:
            warn("still processing: run the script again later with --finish to test and evaluate")
            return False
        time.sleep(30)


OXFORD_TOOLS = ("oxford_economic_analysis", "oxford_economic_data")   # SCEAI's Oxford Economics MCP tools
SCEAI_TOOLS = set(INDICATOR_TOOLS) | {"get_time_series", "query_indicators", "hybrid_search", "vector_search", "keyword_search"}


def oxford_tools(api: Api) -> list[str]:
    """Oxford's tool names exactly as this tenant's agents already use them (e.g. sceai_indicators_oxford).

    KAP rejects tool names the tenant doesn't have, so nothing is guessed: the tools come from an agent
    with "oxford" in its name (without SCEAI's own tools), or from any tool named "economic"/"oxford"."""
    names: set[str] = set()
    for a in api.kap_all("agents"):
        tools = a.get("allowed_tools") or (a.get("config") or {}).get("allowed_tools") or []
        if "oxford" in (a.get("name") or "").lower() and (a.get("name") or "") not in OUR_AGENTS:
            names |= {t for t in tools if t not in SCEAI_TOOLS}
        names |= {t for t in tools if "economic" in t.lower() or "oxford" in t.lower()}
    return sorted(names) or list(OXFORD_TOOLS)


def agent_specs(api: Api) -> list[dict]:
    def a(name: str, desc: str, prompt: str, colls: list[str], tools: list[str], limits: dict = LIMITS) -> dict:
        return {"name": name, "type": "planner_and_executor", "description": desc, "model_ref": "agent_default",
                "collections": colls, "system_prompt": prompt, "allowed_tools": tools, **limits}
    return [
        a(DATA_AGENT, "Agent #2: resolves the indicator, country and period against the catalogue, reads the records and returns the facts as JSON", DATA_PROMPT, ["askai_indicators"], INDICATOR_TOOLS, DATA_LIMITS),
        a(COMPOSER_AGENT, "Agent #1: prose from the facts, in English or Arabic", COMPOSER_PROMPT, [], []),
        a(ARTICLE_AGENT, "Agent #1: answers only from the retrieved passages of SCEAI's articles", ARTICLES_PROMPT, ["askai_articles"], ["hybrid_search"]),
        a(FALLBACK_AGENT, "Agent #1: greetings and questions about ASK AI", ABOUT_PROMPT, [], []),
        a(FOLLOWUP_AGENT, "Agent #1: up to three next questions, after the answer", FOLLOWUP_PROMPT, [], []),
        a(OXFORD_AGENT, "Agent #1: picks the Oxford Economics tool; the answer is shown unchanged, not verified", OXFORD_PROMPT, [], oxford_tools(api)),
        a(READER_AGENT, "Read this for me: the checked answer again in plain language, with every figure unchanged, alongside the answer", READER_PROMPT, [], []),
    ]


def ensure_agents(api: Api) -> bool:
    step("6. Agents")
    have = by_name(api.kap_all("agents"))
    good = True
    for spec in agent_specs(api):
        cur = have.get(spec["name"])
        old = have.get(RENAMED_FROM.get(spec["name"], "")) if not cur else None
        if spec["name"] == OXFORD_AGENT and not spec["allowed_tools"]:
            fail(f"{OXFORD_AGENT}: no Oxford Economics tools found on this tenant's agents "
                 "(looked for an agent named *oxford* and tools named *economic*/*oxford*). "
                 "Add the Oxford tools to the tenant, or tell me their names.")
            good = False
            continue
        try:
            if cur:
                patch = {k: v for k, v in spec.items() if k not in ("name", "type")}
                api.kap("PATCH", f"agents/{cur['id']}", patch)
                ok(f"{spec['name']} updated (prompt, tools, knowledge, limits)")
            elif old:
                rename_agent(api, old, spec)
            else:
                api.kap("POST", "agents", spec)
                ok(f"{spec['name']} created · tools: {', '.join(spec['allowed_tools']) or 'none'}")
        except ApiError as e:
            fail(f"{spec['name']}: {e}")
            good = False
            continue
        save_prompt_version(api, spec["name"], spec["system_prompt"])
    set_priorities(api)
    return good


def rename_agent(api: Api, old: dict, spec: dict) -> None:
    """The agent exists under its old name (RENAMED_FROM): rename it in place, so its KAP jobs stay with it, and
    carry its prompt history to the new name. When KAP does not take a new name (a PATCH that ignores or
    refuses "name"), the agent is created under the new name and the old one is left for the user to delete."""
    patch = {k: v for k, v in spec.items() if k != "type"}
    renamed = None
    try:
        renamed = api.kap("PATCH", f"agents/{old['id']}", patch)
    except ApiError as e:
        warn(f"{old['name']}: KAP did not rename it ({e})")
    if isinstance(renamed, dict) and renamed.get("name") == spec["name"]:
        ok(f"{old['name']} renamed to {spec['name']} (prompt, tools, knowledge, limits updated)")
        try:
            api.plat("POST", f"prompt-versions/{urllib.parse.quote(old['name'], safe='')}/rename", {"to": spec["name"]})
        except ApiError as e:
            warn(f"{spec['name']}: prompt history not carried over ({e}); the prompt is saved again under the new name")
        return
    if renamed is not None:
        warn(f"{old['name']}: KAP kept the name (its PATCH ignores \"name\")")
    api.kap("POST", "agents", spec)
    ok(f"{spec['name']} created · tools: {', '.join(spec['allowed_tools']) or 'none'}")
    warn(f"{old['name']} still exists in KAP under its old name: delete it in the console (Agents) or with DELETE agents/{old['id']} once nothing uses it")


# KAP's agent task_priority (0-3, default 1): SCEAI runs one agent job at a time, so when jobs wait, the one
# a user's answer needs first should start first. It cannot interrupt a running job (8 Dec 2026: a data job
# waited 27 s behind a 34 s Oxford job); only a higher max_in_flight_tasks (KAP superuser) fixes that.
PRIORITIES = {DATA_AGENT: 2, ARTICLE_AGENT: 2}


def set_priorities(api: Api) -> None:
    """A separate PATCH per agent, so a KAP that refuses the field (or the tenant's priority ceiling) only warns."""
    have = by_name(api.kap_all("agents"))
    for name, prio in PRIORITIES.items():
        cur = have.get(name)
        if not cur or cur.get("task_priority") == prio:
            continue
        try:
            api.kap("PATCH", f"agents/{cur['id']}", {"task_priority": prio})
            ok(f"{name}: task priority {prio} (starts before Oxford when both wait in KAP's queue)")
        except ApiError as e:
            warn(f"{name}: task priority not set ({e}); KAP keeps the default")


def save_prompt_version(api: Api, agent: str, text: str) -> None:
    """KAP never returns a prompt: keep it in the platform so the console shows it (no new version if unchanged)."""
    try:
        r = api.plat("POST", f"prompt-versions/{urllib.parse.quote(agent, safe='')}", {"text": text, "by": "Ask AI setup", "note": "Set by the Ask AI setup script"})
        if r.get("n"):
            print(f"        prompt saved as version {r['n']} (shown in the console)")
    except ApiError as e:
        warn(f"{agent}: prompt not saved for the console ({e}); the agent itself is fine")


# ------------------------------------------------------------------ workflows
def cfg(mode: str, nodes: list, edges: list, np_: dict, pos: dict) -> dict:
    return {"mode": mode, "limits": {"dur": "10 min", "steps": "12"},
            "fail": "Validation fails or a step times out: return a template answer",
            "io": {"in": ["Request", "Chat"], "out": ["Answer", ""]}, "onErr": "Stop and return an explanation",
            "map": [], "nodes": nodes, "edges": edges, "np": np_, "pos": pos}


AGENT_NP = {"timeout": "180 s", "retries": "1"}
DATA_NP = {"timeout": "120 s", "retries": "0"}  # see DATA_LIMITS
SERIES_NP = {"collection": "askai_indicators", "max": "40"}  # the platform's "Indicator series" step
# the platform's "Indicator details" step: SCEAI's catalogue (unit with its scale, definitions) through the
# platform's PostgreSQL source of this name; without it the facts pass on unchanged
CATALOGUE_SOURCE = "scai_indicators"
DETAILS_NP = {"source": CATALOGUE_SOURCE}
# the platform's "Economy overview" step: SCEAI's headline indicators (Ask AI v2's HEADLINE_NAMES and DIVERSIFICATION_NAMES),
# each with its latest value and change, for "How is Qatar's economy doing?"; the names are editable in the designer
OVERVIEW_NAMES = ["Real GDP", "Non-Hydrocarbon Real GDP", "Inflation", "Trade Balance", "Government Revenues",
                  "Non-Hydrocarbon Exports (share of total exports)", "Non-Hydrocarbon Government Revenues as Share of Government Revenues"]
OVERVIEW_NP = {"source": CATALOGUE_SOURCE, "collection": "askai_indicators", "names": " | ".join(OVERVIEW_NAMES)}
# agents without tools (composer, follow-ups, about) answer on the platform: one model call with their saved
# prompt, no KAP job. SCEAI runs one KAP agent job at a time, so each of them used to wait behind the data
# and Oxford agents (Dec 2026: composer 4-15 s in the queue for a 1-3 s answer).
PLATFORM_NP = {**AGENT_NP, "run": "platform", "lang": "request"}  # reply in the language of the current message
# the composer's words are published as they are written (GET …/workflow-runs/{id}/events): Ask AI shows them at once
COMPOSER_NP = {**PLATFORM_NP, "stream": "1"}
# The platform's "Did you mean?" step (indicator_choice, workflows/choice.py) is available in the designer but not
# in these workflows: on 9 Dec 2026 it offered a country benchmark and asked in the wrong language, and the user
# had it removed. The composer's rule for "candidates" went with it.
# "Not confirmed" written from the facts the data step found (a plain template, no model) instead of the fixed text;
# the fixed text only when there are no facts
NOT_CONFIRMED_NP = {"action": "Return a template answer", "text": FALLBACK_TEXT, "facts": "1"}


# The steps of the customer document's Figure 4 ("How the sub-agents call each other"), in the designer's words.
# A platform step keeps its tool (the sub field); only its label is the document's. Steps the platform has no
# equivalent for are not drawn: Source Attribution (the provenance travels inside the facts), Leak Guard (the
# Oxford agent is given only the rewritten question). The Reader Agent ("Read this for me") runs after the Answer
# Checker in the SCEAI path (10 Dec 2026): a plain-language retelling of the checked answer, as a JSON part
# ({"reading": ...}) that Ask AI keeps apart from the answer text, like the follow-ups.
READER_NP = {**PLATFORM_NP, "onErr": "Continue without this result"}   # optional: a failed retelling must not lose the answer
ENTRY = ["in", "entry", "Request queue", "Chat"]
MEMORY = ["q1", "tool", "Conversation Memory", "rewrite_question"]   # the follow-up as a standalone question, from the recent context
INTENT = ["r1", "router", "Intent Agent", "Conditional"]            # intent by the model; its conditional paths are the Routing
SERIES = ["s1", "tool", "Data Retrieval and Calculation", "indicator_series"]   # every value of the range, summary computed in code
DETAILS = ["d1", "tool", "Facts, Provenance, Chart", "indicator_details"]      # the facts completed from the catalogue: Agent #2's result for Agent #1
OVERVIEW = ["o1", "tool", "Economy overview", "economy_overview"]     # added after the document: "How is Qatar's economy doing?"
CHECKER = ["v1", "review", "Answer Checker", "Validation"]           # numbers, language, quality
CITATIONS = ["c1", "review", "Citation Checker", "Validation"]       # after the Article Agent: every statement names its article (10 Dec 2026)
CITATION_NP = {"rt": "validate", "check": "Every statement has a citation", "onFail": "Use the fallback"}
TEMPLATE = ["f2", "fallback", "Template Fallback", "Fallback"]       # answer built from the facts
DISPLAY = ["out", "output", "Display Answers", ""]


def wf_main() -> dict:
    nodes = [ENTRY, MEMORY, INTENT,
             ["a1", "agent", FALLBACK_AGENT, ""], ["a2", "agent", ARTICLE_AGENT, ""],
             ["a3", "agent", DATA_AGENT, ""], SERIES, OVERVIEW, DETAILS,
             ["a4", "agent", COMPOSER_AGENT, ""],
             CHECKER, ["a5", "agent", FOLLOWUP_AGENT, ""], ["rd", "agent", READER_AGENT, ""], CITATIONS,
             ["f1", "fallback", "Out of scope", "Fallback"], TEMPLATE,
             DISPLAY]
    # the follow-up rewritten as a standalone question first (its own step: shown in the designer and the run)
    edges = [["in", "q1", "seq", "", ""], ["q1", "r1", "seq", "", ""],
             ["r1", "a1", "cond", COND_ABOUT, ""], ["r1", "a2", "cond", COND_ARTICLES, ""],
             ["r1", "a3", "cond", COND_DATA, ""], ["r1", "o1", "cond", COND_OVERVIEW, ""], ["r1", "f1", "cond", COND_OTHER, ""],
             # an overview: the headline indicators, read on the platform (no KAP job), then the same details and composer
             ["o1", "d1", "seq", "", ""], ["o1", "a5", "par", "", ""], ["o1", "f2", "fallback", "step fails", ""],
             # the series step fills in a trend's values (other facts pass through), the details step adds the
             # catalogue's unit and definitions, then the composer writes; follow-ups need only the question and
             # the facts: they run alongside the composer and the check, so the answer does not wait for them
             # (the answer's edge into "out" stays first)
             ["a3", "s1", "seq", "", ""], ["s1", "d1", "seq", "", ""], ["d1", "a4", "seq", "", ""], ["a3", "a5", "par", "", ""], ["a4", "v1", "seq", "", ""],
             # the reader retells the checked answer alongside the Answer step (the answer's edge into "out" stays first)
             ["v1", "out", "seq", "", ""], ["v1", "rd", "par", "", ""], ["a5", "out", "seq", "", ""], ["rd", "out", "seq", "", ""],
             # the article answer is checked for citations before it is shown
             ["a2", "c1", "seq", "", ""], ["c1", "out", "seq", "", ""], ["c1", "f2", "fallback", "failed", ""],
             ["a1", "out", "seq", "", ""], ["f1", "out", "seq", "", ""], ["f2", "out", "seq", "", ""],
             ["a1", "f2", "fallback", "step fails", ""], ["a2", "f2", "fallback", "step fails", ""], ["a3", "f2", "fallback", "step fails", ""],
             ["s1", "f2", "fallback", "step fails", ""], ["d1", "f2", "fallback", "step fails", ""], ["a4", "f2", "fallback", "step fails", ""],
             ["v1", "f2", "fallback", "failed", ""]]
    np_ = {"r1": router_np({"about": "a1", "articles": "a2", "data": "a3", "overview": "o1", "other": "f1", "unrelated": "f1"}), "a1": PLATFORM_NP, "a2": AGENT_NP, "a3": DATA_NP, "s1": SERIES_NP, "o1": OVERVIEW_NP, "d1": DETAILS_NP, "a4": COMPOSER_NP,
           # suggestions are optional: a failed follow-up step must not lose the answer
           "a5": {**PLATFORM_NP, "onErr": "Continue without this result"}, "rd": READER_NP, "c1": CITATION_NP,
           "v1": {"rt": "validate", "check": "Numbers match the source data", "onFail": "Use the fallback", "rewrite": "1"},
           "f1": {"action": "Return a template answer", "text": SCOPE_TEXT}, "f2": NOT_CONFIRMED_NP}
    pos = {"in": [8, 220], "q1": [104, 330], "r1": [200, 220], "a1": [420, 40], "a2": [420, 140], "c1": [800, 140], "a3": [420, 260], "s1": [620, 260], "o1": [620, 360], "d1": [800, 260], "a4": [980, 260],
           "v1": [1160, 260], "a5": [1160, 340], "rd": [1340, 340], "f1": [420, 400], "f2": [1160, 420], "out": [1360, 220]}
    return {"n": WORKFLOW_NAME, "purpose": "Agent #1 of the ASK AI POC: reads the intent, routes to the articles or to Agent #2, composes and checks the answer",
            "entry": "Chat", "evSets": [], "dis": None, "thr": {}, "cfg": cfg("Conditional routing", nodes, edges, np_, pos)}


def wf_combined() -> dict:
    nodes = [ENTRY, MEMORY, INTENT,
             ["a1", "agent", DATA_AGENT, ""], SERIES, OVERVIEW, DETAILS,
             ["a3", "agent", COMPOSER_AGENT, ""], CHECKER, ["rd", "agent", READER_AGENT, ""],
             ["a4", "agent", ARTICLE_AGENT, ""], CITATIONS, ["a5", "agent", FALLBACK_AGENT, ""],
             ["ox", "agent", OXFORD_AGENT, ""], ["f4", "fallback", "Oxford unavailable", "Fallback"], ["fo", "fallback", "Oxford out of scope", "Fallback"],
             TEMPLATE, ["f3", "fallback", "Out of scope", "Fallback"], ["f5", "fallback", "Not about the economy", "Fallback"],
             DISPLAY]
    # the SCEAI edges into the answer come before Oxford's, so SCEAI's part is first.
    # Oxford starts after the router, not at the entry: SCEAI runs one KAP agent job at a time, and Oxford
    # submitted first held that slot while the SCEAI data step waited 5-18 s (its slow MCP tools). Now both
    # become ready in the same tick and the data step (earlier in the node list) is submitted first, so Ask AI
    # shows the SCEAI half as soon as it is ready and Oxford's after it.
    # the follow-up rewritten as a standalone question first (its own step: shown in the designer and the run)
    # Oxford is asked every question, greetings and out-of-scope ones included (user decision, 9 Dec 2026: the
    # Oxford panel must always answer in Combined mode; "except a5" used to skip it for a greeting)
    # a question about nothing economic ("Not about the economy", f5): Oxford is not asked ("except f5"); its half answers
    # "Oxford out of scope" (fo, after the Oxford step on the canvas) instead. Forecasts and other countries stay with Oxford (f3).
    edges = [["in", "q1", "seq", "", ""], ["q1", "r1", "seq", "", ""], ["r1", "ox", "seq", "except f5", ""],
             ["r1", "a1", "cond", COND_DATA, ""], ["r1", "o1", "cond", COND_OVERVIEW, ""], ["r1", "a4", "cond", COND_ARTICLES, ""],
             ["o1", "d1", "seq", "", ""], ["o1", "f2", "fallback", "step fails", ""],
             ["r1", "a5", "cond", COND_ABOUT, ""], ["r1", "f3", "cond", COND_FORECAST, ""], ["r1", "f5", "cond", COND_UNRELATED, ""],
             ["a1", "s1", "seq", "", ""], ["s1", "d1", "seq", "", ""], ["d1", "a3", "seq", "", ""], ["a3", "v1", "seq", "", ""],
             # the reader retells SCEAI's checked answer (the SCEAI path only; Oxford's half is shown as it is)
             ["v1", "out", "seq", "", ""], ["v1", "rd", "par", "", ""], ["rd", "out", "seq", "", ""],
             # the article answer is checked for citations before it is shown
             ["a4", "c1", "seq", "", ""], ["c1", "out", "seq", "", ""], ["c1", "f2", "fallback", "failed", ""], ["a5", "out", "seq", "", ""],
             ["f2", "out", "seq", "", ""], ["f3", "out", "seq", "", ""], ["f5", "out", "seq", "", ""], ["f5", "fo", "seq", "", ""],
             ["ox", "out", "seq", "", ""], ["f4", "out", "seq", "", ""], ["fo", "out", "seq", "", ""], ["ox", "f4", "fallback", "step fails", ""],
             ["a1", "f2", "fallback", "step fails", ""], ["s1", "f2", "fallback", "step fails", ""], ["d1", "f2", "fallback", "step fails", ""],
             ["a3", "f2", "fallback", "step fails", ""],
             ["v1", "f2", "fallback", "failed", ""], ["a4", "f2", "fallback", "step fails", ""], ["a5", "f2", "fallback", "step fails", ""]]
    np_ = {"r1": router_np({"about": "a5", "articles": "a4", "data": "a1", "overview": "o1", "other": "f3", "unrelated": "f5"}), "a1": DATA_NP, "s1": SERIES_NP, "o1": OVERVIEW_NP, "d1": DETAILS_NP, "a3": COMPOSER_NP, "a4": AGENT_NP, "a5": PLATFORM_NP,
           # Oxford down (its MCP server: ConnectError, McpError; 8 Dec 2026): say so in the Oxford half instead of dropping it
           # text_a5: the request was a greeting (the router chose the Fallback Agent): Oxford introduces itself
           "ox": {**AGENT_NP, "lang": "request"}, "f4": {"action": "Return a template answer", "text": OXFORD_DOWN_TEXT, "text_a5": OXFORD_GREETING_TEXT},
           "fo": {"action": "Return a template answer", "text": OXFORD_SCOPE_TEXT},
           "v1": {"rt": "validate", "check": "Numbers match the source data", "onFail": "Use the fallback", "rewrite": "1"}, "rd": READER_NP, "c1": CITATION_NP,
           "f2": NOT_CONFIRMED_NP, "f3": {"action": "Return a template answer", "text": SCOPE_TEXT}, "f5": {"action": "Return a template answer", "text": SCOPE_TEXT}}
    pos = {"in": [8, 220], "q1": [104, 300], "r1": [200, 160], "a1": [420, 60], "s1": [620, 60], "o1": [620, 150], "d1": [800, 60], "a3": [980, 60], "v1": [1160, 60], "rd": [1340, 60], "a4": [420, 160], "c1": [800, 160],
           "a5": [420, 250], "f3": [420, 340], "f5": [420, 400], "f2": [1160, 200], "ox": [420, 500], "f4": [860, 500], "fo": [860, 580], "out": [1360, 220]}
    return {"n": f"{WORKFLOW_NAME} · combined", "purpose": "Combined mode: SCEAI's branch and the Oxford branch run in parallel, the two answers side by side, never merged",
            "entry": "Chat", "evSets": [], "dis": None, "thr": {}, "cfg": cfg("Conditional routing · Parallel", nodes, edges, np_, pos)}


def wf_oxford() -> dict:
    nodes = [ENTRY, ["ox", "agent", OXFORD_AGENT, ""],
             ["f1", "fallback", "Oxford unavailable", "Fallback"], DISPLAY]
    edges = [["in", "ox", "seq", "", ""], ["ox", "out", "seq", "", ""], ["ox", "f1", "fallback", "step fails", ""], ["f1", "out", "seq", "", ""]]
    np_ = {"ox": AGENT_NP, "f1": {"action": "Return a template answer", "text": OXFORD_DOWN_TEXT}}
    pos = {"in": [8, 120], "ox": [240, 120], "f1": [480, 240], "out": [720, 120]}
    return {"n": f"{WORKFLOW_NAME} · Oxford", "purpose": "Oxford mode: Oxford Economics' view only, shown unchanged and not verified", "entry": "Chat", "evSets": [], "dis": None, "thr": {},
            "cfg": cfg("Sequential", nodes, edges, np_, pos)}


def canon(x: Any) -> str:
    return json.dumps(x, sort_keys=True, ensure_ascii=False)


def ensure_workflow(api: Api, wf_id: str, spec: dict, publish: bool) -> str | None:
    """Create the workflow, or add a version when the graph changed. Returns the version to evaluate."""
    new_cfg = spec.pop("cfg")
    now = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    try:
        cur = api.plat("GET", f"workflows/{wf_id}")
    except ApiError as e:
        if e.status != 404:
            fail(f"{wf_id}: {e}")
            return None
        cur = None
    st = "Published" if publish else "Draft"
    if not cur:
        doc = {**spec, "vers": [{"v": "v1", "st": st, "at": now, "by": "setup_sceai_askai", "note": "Created by the setup script", "cfg": new_cfg}]}
        api.plat("PUT", f"workflows/{wf_id}", {"doc": doc})
        ok(f"{wf_id} created · v1 {st}")
        return "v1"
    doc = cur.get("doc") or {}
    vers = doc.get("vers") or []
    if vers and canon(vers[0].get("cfg")) == canon(new_cfg):
        if publish and vers[0].get("st") != "Published":
            for v in vers:
                if v.get("st") == "Published":
                    v["st"] = "Superseded"
            vers[0]["st"] = "Published"
            api.plat("PUT", f"workflows/{wf_id}", {"doc": doc})
            ok(f"{wf_id} unchanged · {vers[0]['v']} published")
        else:
            ok(f"{wf_id} unchanged · {vers[0].get('v')} {vers[0].get('st')}")
        return vers[0].get("v")
    n = max([int(str(v.get("v", "v0"))[1:] or 0) for v in vers if str(v.get("v", "")).startswith("v") and str(v.get("v"))[1:].isdigit()] or [0]) + 1
    if publish:
        for v in vers:
            if v.get("st") == "Published":
                v["st"] = "Superseded"
    vers.insert(0, {"v": f"v{n}", "st": st, "at": now, "by": "setup_sceai_askai", "note": "Updated by the setup script", "cfg": new_cfg})
    doc.update({k: v for k, v in spec.items() if k not in ("evSets", "thr")})
    doc["vers"] = vers
    api.plat("PUT", f"workflows/{wf_id}", {"doc": doc})
    ok(f"{wf_id} changed · v{n} {st}")
    return f"v{n}"


def ensure_workflows(api: Api, publish: bool) -> dict[str, str]:
    step(f"7. Agent workflows ({WORKFLOW_NAME}: askai_workflow · askai_combined · askai_oxford)")
    out = {}
    for wf_id, spec in (("askai_workflow", wf_main()), ("askai_combined", wf_combined()), ("askai_oxford", wf_oxford())):
        try:
            v = ensure_workflow(api, wf_id, spec, publish)
            if v:
                out[wf_id] = v
        except ApiError as e:
            fail(f"{wf_id}: {e}")
    check_catalogue_source(api)
    return out


def check_catalogue_source(api: Api) -> None:
    """The "Indicator details" step reads SCEAI's catalogue through the platform's PostgreSQL source named
    CATALOGUE_SOURCE; without it answers keep KAP's bare unit ("QAR") and no official definition."""
    try:
        names = [s.get("name") for s in (api.plat("GET", "pg-sources", params={"limit": 200}).get("items") or [])]
    except ApiError as e:
        warn(f"PostgreSQL sources could not be listed ({e}); the Indicator details step needs one named {CATALOGUE_SOURCE}")
        return
    if CATALOGUE_SOURCE in names:
        ok(f"catalogue source {CATALOGUE_SOURCE} found (units and definitions for answers)")
    else:
        warn(f"no PostgreSQL source named {CATALOGUE_SOURCE}" + (f" (there are: {', '.join(map(str, names))})" if names else "") +
             ": answers keep KAP's bare unit and no official definition. Create it with "
             f"POST /api/t/{{tenant}}/pg-sources (name {CATALOGUE_SOURCE}, host scai-chatbot-postgres-1, database scai_indicators, a read-only login).")


def smoke_test(api: Api, version: str | None = None) -> None:
    step(f"8. Test run: \"What is the latest inflation rate?\" through askai_workflow{' ' + version if version else ''}")
    try:
        run = api.plat("POST", "workflow-runs", {"workflow_id": "askai_workflow", "input": "What is the latest inflation rate?",
                                                 "trigger": "test", "created_by": "setup_sceai_askai",
                                                 **({"version": version} if version else {})})
        deadline = time.time() + 300
        while run.get("status") not in ("succeeded", "failed", "cancelled") and time.time() < deadline:
            time.sleep(3)
            run = api.plat("GET", f"workflow-runs/{run['id']}")
        if run.get("status") == "succeeded":
            time.sleep(3)
            full = api.plat("GET", f"workflow-runs/{run['id']}", params={"include": "data"})
            o = full.get("outcome") or {}
            tools = [t.get("tool") for s in ((o.get("data") or {}).get("steps") or []) for t in s.get("tools") or []]
            ok(f"run {run['id'][:8]} succeeded · by {', '.join(o.get('by') or [])} · verified {o.get('verified')}")
            print("   answer: " + (full.get("answer") or "").strip().replace("\n", " ")[:300])
            if tools:
                ok(f"tool results recorded: {', '.join(dict.fromkeys(tools))}")
            else:
                warn("no tool results in the trace: charts and the facts panel need agent_default to go through platform-gateway (see step 1)")
        else:
            fail(f"run {run.get('id', '')[:8]} {run.get('status')}: {run.get('error') or ''}")
            for s in run.get("steps") or []:
                if s.get("status") == "failed":
                    print(f"      step {s.get('label')}: {s.get('note') or ''}")
    except ApiError as e:
        fail(str(e))


# ------------------------------------------------------------------ evaluation
def cases_from_csv(path: pathlib.Path) -> list[dict]:
    split = lambda s: [x.strip() for x in (s or "").split(";") if x.strip()]
    with path.open(encoding="utf-8-sig", newline="") as f:
        return [{"question": r["question"].strip(), "expected": (r.get("expected") or "").strip(),
                 "must_include": split(r.get("must_include")), "must_not_include": split(r.get("must_not_include")),
                 "tags": split(r.get("tags"))[:10]} for r in csv.DictReader(f) if (r.get("question") or "").strip()]


# (test set name, its CSV in samples/askai_poc, the workflow it evaluates)
EVAL_SETS = (("Ask AI · questions", "eval_askai_workflow.csv", "askai_workflow"),
             # the cases fixed on 8 Dec 2026 (latest frequency, series, comparisons, overview, units, Arabic, language)
             ("Ask AI · regression", "eval_askai_regression.csv", "askai_workflow"),
             # the features of 9 Dec 2026: "Did you mean?", percentage points, the template from the facts
             # (streaming is checked by scripts/stream_check.py: it is not visible in the answer text)
             ("Ask AI · 9 Dec features", "eval_askai_features.csv", "askai_workflow"),
             ("Ask AI · SCEAI and Oxford", "eval_askai_combined.csv", "askai_combined"))


def evaluate(api: Api, versions: dict[str, str], wait_min: float, gate: float, only: list[str] | None = None) -> None:
    step("9. Evaluation")
    have = {s.get("name"): s for s in (api.plat("GET", "eval-sets").get("items") or [])}
    runs = []
    for name, file, wf in EVAL_SETS:
        if only and wf not in only:  # --eval-workflow: only these workflows' test sets
            continue
        path = HERE / "samples" / "askai_poc" / file
        if wf not in versions:
            warn(f"{name}: workflow {wf} missing, skipped")
            continue
        if not path.is_file():
            warn(f"{name}: {path} not found, skipped")
            continue
        cases = cases_from_csv(path)
        try:
            if name in have:
                api.plat("POST", f"eval-sets/{have[name]['id']}/cases", {"cases": cases, "replace": True})
                sid = have[name]["id"]
                ok(f"test set \"{name}\" updated · {len(cases)} questions")
            else:
                sid = api.plat("POST", "eval-sets", {"name": name, "description": f"From samples/askai_poc/{file}", "cases": cases}).get("id")
                ok(f"test set \"{name}\" created · {len(cases)} questions")
            if api.dry:
                continue
            r = api.plat("POST", "eval-runs", {"set_id": sid, "workflow_id": wf, "version": versions[wf], "label": "setup_sceai_askai",
                                                "judge": True, "min_correctness": 3, "min_grounding": 0, "parallel": 2})
            runs.append((name, wf, r["id"]))
            ok(f"evaluation of {wf} {versions[wf]} started · run {r['id'][:8]}")
        except ApiError as e:
            fail(f"{name}: {e}")
    if not runs or wait_min <= 0:
        if runs:
            print("   follow the runs in the console: Agent Factory · Evaluations")
        return
    print(f"   waiting up to {wait_min:.0f} min for the evaluation runs (each question is a full workflow run)…")
    deadline, left = time.time() + wait_min * 60, list(runs)
    while left and time.time() < deadline:
        time.sleep(30)
        for item in list(left):
            name, wf, rid = item
            r = api.plat("GET", f"eval-runs/{rid}")
            s = r.get("summary") or {}
            if r.get("status") in ("succeeded", "failed", "cancelled"):
                left.remove(item)
                pr = s.get("pass_rate")
                verdict = "passes" if pr is not None and pr >= gate else "below"
                (ok if verdict == "passes" else warn)(f"{wf}: {r.get('status')} · {s.get('passed')}/{s.get('done')} passed · pass rate "
                                                       f"{(pr or 0) * 100:.0f}% ({verdict} the {gate * 100:.0f}% gate)")
            else:
                print(f"   {dt.datetime.now():%H:%M:%S} · {wf}: {s.get('done') or 0}/{s.get('total') or '?'} questions")
    for name, wf, rid in left:
        warn(f"{wf}: evaluation still running (run {rid[:8]}); see Agent Factory · Evaluations")


# ------------------------------------------------------------------ main
def finish(api: Api, a: argparse.Namespace) -> None:
    """The long part: wait until the files are processed, then a test run and the evaluation."""
    print(f"\n{dt.datetime.now():%Y-%m-%d %H:%M:%S} · Ask AI setup, background part · tenant {a.tenant}")
    colls = by_name(api.kap_all("collections"))
    versions = {}
    for wf in ("askai_workflow", "askai_combined", "askai_oxford"):
        try:
            vers = (api.plat("GET", f"workflows/{wf}").get("doc") or {}).get("vers") or []
            # the newest version: a Draft the setup just added is the one to evaluate before publishing
            if vers:
                versions[wf] = vers[0].get("v")
        except ApiError:
            pass
    if a.ingest_wait <= 0:  # test and evaluate with what is processed now (e.g. a paused ingestion)
        ingest_status(api, colls)
    elif not wait_ingest(api, colls, a.ingest_wait):
        return
    if "askai_workflow" in versions:
        smoke_test(api, versions["askai_workflow"])
    if not a.skip_eval:
        evaluate(api, versions, a.eval_wait, a.gate, a.eval_workflow)
    print(f"\n{dt.datetime.now():%Y-%m-%d %H:%M:%S} · done")


def main() -> int:
    ap = argparse.ArgumentParser(description="Set up Ask AI in the SCEAI tenant (S3 → pipelines → collections → agents → workflows → evaluation).")
    ap.add_argument("--url", default="http://127.0.0.1:8180", help="platform-api base URL")
    ap.add_argument("--env", default=str(HERE / ".env"), help="platform-api .env (API key, S3 keys)")
    ap.add_argument("--key", help="platform API key (default: first of PLATFORM_API_KEYS)")
    ap.add_argument("--tenant", default=SCEAI, help="KAP tenant id (default: SCEAI)")
    ap.add_argument("--s3-endpoint", help="S3 endpoint as KAP sees it (default: PLATFORM_S3_KAP_URL, PLATFORM_S3_URL, http://s3:9000)")
    ap.add_argument("--s3-access-key")
    ap.add_argument("--s3-secret-key")
    ap.add_argument("--draft", action="store_true", help="leave new workflow versions as Draft (Ask AI then runs the newest version anyway)")
    ap.add_argument("--ingest-wait", type=float, default=45, help="minutes to wait for ingestion (default 45; 0 = test and evaluate with what is processed now)")
    ap.add_argument("--eval-wait", type=float, default=60, help="minutes to wait for evaluation runs (0 = start them and exit)")
    ap.add_argument("--gate", type=float, default=0.8, help="pass rate reported as the publish gate (default 0.8)")
    ap.add_argument("--skip-eval", action="store_true")
    ap.add_argument("--eval-workflow", action="append", metavar="WORKFLOW_ID",
                    help="evaluate only this workflow's test sets (repeatable), e.g. --eval-workflow askai_workflow")
    ap.add_argument("--ingest", action="store_true", help="start an ingestion run for existing collections too (by default only new ones get a run)")
    ap.add_argument("--use-gateway", nargs="?", const=DEFAULT_GATEWAY, metavar="GATEWAY_URL",
                    help=f"point agent_default's base URL at platform-gateway (default {DEFAULT_GATEWAY}, as KAP reaches it), "
                         "so runs record tool results, traces and charts")
    ap.add_argument("--dry-run", action="store_true", help="only read; print what would be created")
    ap.add_argument("--foreground", action="store_true", help="wait for ingestion, test and evaluate here instead of in the background")
    ap.add_argument("--finish", action="store_true", help="only wait for ingestion, then test and evaluate (what the background part runs)")
    ap.add_argument("--log", default=str(pathlib.Path.home() / "setup_sceai_askai.log"), help="log of the background part")
    a = ap.parse_args()

    env = read_env(pathlib.Path(a.env).expanduser())
    key = a.key or os.environ.get("SETUP_PLATFORM_KEY")
    if not key:
        try:
            keys = json.loads(env.get("PLATFORM_API_KEYS", "[]"))
            key = keys[0] if keys else ""
        except (ValueError, IndexError):
            key = ""
    if not key:
        print(f"No platform API key: pass --key or set PLATFORM_API_KEYS in {a.env}")
        return 2
    endpoint = a.s3_endpoint or env.get("PLATFORM_S3_KAP_URL") or env.get("PLATFORM_S3_URL") or "http://s3:9000"
    ak = a.s3_access_key or env.get("PLATFORM_S3_ACCESS_KEY", "")
    sk = a.s3_secret_key or env.get("PLATFORM_S3_SECRET_KEY", "")

    api = Api(a.url, key, a.tenant, a.dry_run)
    print(f"Ask AI setup · tenant {a.tenant} · platform {a.url}{' · DRY RUN' if a.dry_run else ''}")
    for attempt in range(13):  # platform-api may still be starting (e.g. right after a rebuild): wait up to a minute
        try:
            api.plat("GET", "workflows")
            break
        except ApiError as e:
            if e.status == 0 and attempt < 12:
                if attempt == 0:
                    print(f"   platform-api is not answering yet ({e}); waiting for it to start…")
                time.sleep(5)
                continue
            if e.status == 0:
                print(f"platform-api is not reachable: {e}\n"
                      "(Check it is up:  docker compose -f docker-compose.stand.yml ps  and  "
                      "docker compose -f docker-compose.stand.yml logs --tail 50 platform-api)")
            else:
                print(f"platform-api refused the tenant: {e}\n(Is the tenant in config/tenants.yaml, and is the key right?)")
            return 2

    if a.finish:
        finish(api, a)
        return 0

    if not check_models(api, a.use_gateway):
        print("\nStopped: add the missing model providers first.")
        return 1
    ensure_connectors(api, endpoint, ak, sk)
    pipes = ensure_pipelines(api)
    colls = ensure_collections(api)
    start_ingest(api, pipes, colls, a.ingest)
    ensure_agents(api)
    versions = ensure_workflows(api, publish=not a.draft)
    if a.dry_run:
        if not a.skip_eval:
            evaluate(api, versions, 0, a.gate, a.eval_workflow)
    elif a.foreground:
        finish(api, a)
    elif running := background_runs():
        step("Background")
        ok(f"the background part is already running (pid {', '.join(running)}): not starting another")
        print(f"   follow it:  tail -f {a.log}")
    else:
        # waiting for ingestion takes long: the rest (wait, test run, evaluation) goes on in the background
        args =[sys.executable, str(pathlib.Path(__file__).resolve()), "--finish", "--url", a.url, "--env", a.env, "--tenant", a.tenant,
                "--ingest-wait", str(a.ingest_wait), "--eval-wait", str(a.eval_wait), "--gate", str(a.gate)] + (["--skip-eval"] if a.skip_eval else []) \
            + [x for w in (a.eval_workflow or []) for x in ("--eval-workflow", w)]
        log = open(pathlib.Path(a.log).expanduser(), "a", encoding="utf-8")
        p = subprocess.Popen(args, stdout=log, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL, start_new_session=True,
                             env={**os.environ, "SETUP_PLATFORM_KEY": key, "PYTHONUNBUFFERED": "1"})  # the key stays out of the process list
        step("Background")
        what = "a test run and the evaluation (not waiting for ingestion)" if a.ingest_wait <= 0 else \
            f"waiting up to {a.ingest_wait:.0f} min for ingestion, then a test run and the evaluation"
        ok(f"{what}, in the background (pid {p.pid})")
        print(f"   follow it:  tail -f {a.log}")

    print(f"""
== Next: point Ask AI at this tenant
   In the Ask AI .env:  KAP_TENANT_ID={a.tenant}
                        KAP_WORKFLOW_ID=askai_workflow
                        KAP_COMBINED_WORKFLOW_ID=askai_combined
                        KAP_OXFORD_WORKFLOW_ID=askai_oxford
   then restart the Ask AI API container.""")
    return 0


if __name__ == "__main__":
    sys.exit(main())
