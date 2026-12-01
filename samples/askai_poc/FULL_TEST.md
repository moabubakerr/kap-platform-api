# Ask AI on KAP: full recreation and test

Rebuild Ask AI from scratch in the console, so every form, wizard and page is exercised. Names start with `askai_`; some of them exist from earlier tests, so step 0 removes those first.

| Part | Built here | From |
|---|---|---|
| Indicators | collection `askai_indicators` | S3 `askai_ind_s3` (`indicators/registry.csv`, `observations.csv`, `narratives.csv`), pipeline `askai_ind_pipe` |
| Articles | collection `askai_articles` | S3 `askai_art_s3` (67 Word files under `articles/`), pipeline `askai_art_pipe` |

The two S3 data sources are reused because each reads only its own folder of the bucket (`indicators/`, `articles/`). A data source created in the console reads the whole bucket, so it would mix CSVs and Word files.
| Agents | `askai_indicators_agent`, `askai_articles_agent` | the two collections |
| One assistant | workflow `askai_ask_ai` | routes each question to one agent |
| Proof | test sets `Ask AI indicators`, `Ask AI articles`, `Ask AI mixed` | `eval_askai_indicators.csv`, `eval_askai_articles.csv`, `eval_askai_mixed.csv` |

For each step: **Do** what it says, then tick the **Check** lines. Note anything that fails with the page, the step and a screenshot.

---

## 0. Before you start
- VM: `cd ~/kap-console && git pull && docker compose up -d --build` and `cd ~/platform-api && git pull && docker compose -f docker-compose.stand.yml up -d --build`. Hard refresh (Ctrl+F5).
- Copy the three CSVs in this folder to the machine you test from (the import uses the browser's file picker).
- **Check** Dashboard opens: tenant header, 5 figure tiles, *Questions per day*, *Busiest agents*, *Build an assistant*.
- **Clear the names this test creates** (they exist from earlier tests):
  - Agents → `askai_indicators_agent` → Configuration → **Delete agent** (also `askai_articles_agent` if it exists). First remove it from any workflow that uses it (`indicator_answer`), or delete that workflow.
  - Collections → `askai_indicators` and `askai_articles` → **Delete**. KAP soft-deletes a collection; creating one with the same name brings it back with the new settings, so its old files may still be there.
  - Agent Workflows → `askai_ask_ai`, if it exists → delete it.
  - Keep the data sources `askai_ind_s3`, `askai_art_s3` and the pipelines `askai_ind_pipe`, `askai_art_pipe`: this test reuses them.

## 1. Indicators from S3
The bucket `askai-poc` must hold the three indicator CSVs and the 67 articles (README, step 1). On the VM:
`docker exec kap-platform-platform-api-1 python -m kap_platform s3-ls askai-poc` → `indicators/registry.csv`, `observations.csv`, `narratives.csv` and 67 `articles/…/article.docx`.

**Do** Data Sources → `askai_ind_s3` → **Check**.
- [ ] Card and page show *Connected*; Connection Settings panel shows endpoint and bucket; credentials say they are never displayed.

**Do** Ingestion Pipelines → open `askai_ind_pipe`.
- [ ] Header figures; Configuration shows the input and the numbered steps; Runs tab shows the chart and earlier runs.

**Do** Collections → **Create collection**: name `askai_indicators` · data source `askai_ind_s3` · pipeline `askai_ind_pipe`. Then **Process files now**.
- [ ] Ingestion Runs: a run for `askai_indicators` with a progress bar (no spinner), then *Succeeded* with 3 files; the *Runs per day* chart shows it today.
- [ ] Collections: card `askai_indicators` · tag *Indicators* · observations > 0; its Overview shows the *Observations* panel (loaded, need review, dataset).
- [ ] Structured Data: card for its dataset; open it → Overview figures (Records, Need review, Valid %), *Data quality* with **Review**, Quality checks list, Preview pages through observations and **Correct** opens the form.

## 2. Articles from S3
**Do** Data Sources → `askai_art_s3` → **Check**.
- [ ] Status *Connected*; *Used by* lists `askai_articles`.

**Do** Collections → **Create collection**: name `askai_articles` · data source `askai_art_s3` · pipeline `askai_art_pipe` · *Make this collection searchable by agents* **Yes** · group by folder depth **1** · summary model `chat_default`. Then **Process files now**.
- [ ] Ingestion Runs: the run shows a progress bar while running (no spinner), then *Succeeded* with 67 files. It takes a while: KAP summarises every article.
- [ ] Collection `askai_articles` → Overview: Files 67, Failed 0; *Search by agents* is green *Agents can search it*; *Document groups* shows one group per article folder.
  - If it is amber, press **Fix** and run again.
- [ ] Unstructured Data: 67 documents *Ready*; open one → *File* and *Processing* panels.

## 3. Agents
**Do** Agents → **Create agent** (twice):

| | `askai_indicators_agent` | `askai_articles_agent` |
|---|---|---|
| Kind | Assistant | Assistant |
| Collections | `askai_indicators` | `askai_articles` |
| Tools | `find_indicator`, `get_indicator_value`, `actual_vs_target`, `get_change`, `compare_indicators`, `get_status` | `hybrid_search` (then **Insert search instructions**) |
| Instructions | You answer questions about Qatar's economic indicators using only the indicator tools. Give the exact value, its period and, when there is one, its target. If no data is found, say you could not confirm it and give no number. Answer in the language of the question. | You answer questions from Ask AI's articles on Qatar's economy, using only the search results of the askai_articles collection. Quote figures, names and dates exactly as written and name the article you used. If the articles do not cover the question, say so. Answer in the language of the question. |

- [ ] Each agent card shows its collection chip and tools count; Configuration shows the Identity card, *Instructions · Written*, Model, Knowledge with the collection chip, Tools chips.

**Do** Playground, one question at a time:

| Agent | Question | Expected |
|---|---|---|
| indicators | What is the latest inflation rate? | 2.62%, April 2026 |
| indicators | How are exports outside oil and gas doing? | 32.04% (2019), target 50% |
| indicators | ما هو معدل التضخم الأخير؟ | 2.62, in Arabic |
| indicators | What was the unemployment rate in 1950? | could not confirm, no number |
| articles | Which routes suit urgent goods coming into Qatar? | air freight via Hamad International Airport |
| articles | ما هو برنامج تحفيز؟ | Ministry of Finance programme, in Arabic |

- [ ] Answers match; *How it answered* shows the tool calls (`find_indicator` then a value tool; `hybrid_search`).
- [ ] **Add to test set** on one answer opens the form with *Key facts* as chips.
- [ ] Monitoring & Insights: the questions appear in the feed; *By agent* shows both agents; a failed one (if any) appears under *Why questions failed*.

## 4. Evaluate each agent
**Do** Evaluations → **New test set** `Ask AI indicators` → open it → **Import CSV** → drop `eval_askai_indicators.csv` (or **Download a template** first to see the format) → Next → Import. Same for `Ask AI articles` with `eval_askai_articles.csv`.
- [ ] Each test set shows its questions as cards: reference answer, green key-fact chips, tags.
- [ ] **Add question** form: question, reference answer, key facts typed as chips (Enter adds one).

**Do** Run `Ask AI indicators` against `askai_indicators_agent`, `Ask AI articles` against `askai_articles_agent`.
- [ ] Run page: slim figures line; *Test set* and *Agent* links under the title; questions list on the left (no spinners); each question shows as a chat (question bubble, answer bubble, review card with key facts and judge scores).
- [ ] Agent → Evaluation tab: scorecard with the pass-rate ring and trend, the runs as a list.
- [ ] Target: indicators ≥ 6/7, articles ≥ 6/7. For a wrong reference answer use **Use as reference** only after checking the agent was right.

## 5. One assistant: the workflow
**Do** Agent Workflows → **Create workflow** `askai_ask_ai` (opens on the Designer):
1. Entry → **Router** → two conditional paths:
   - *numbers*: inflation, rate, exports, target, value, indicator, percent, تضخم, صادرات → `askai_indicators_agent`
   - default → `askai_articles_agent`
2. Both agents → **Output**. Add a **Fallback** answer: "I could not find this in Ask AI's data."
3. Settings: **Max duration 6 min**; each agent step timeout **3 min**, 1 retry.
- [ ] Status bar shows no errors (a warning about retries is fine); **Save draft**.

**Do** Evaluation tab → **Try a question**: "What is the latest inflation rate?" then "Which routes suit urgent goods coming into Qatar?".
- [ ] The first goes through `askai_indicators_agent`, the second through `askai_articles_agent`; steps show *Done* / *Not on this path*.

**Do** Evaluations → test set `Ask AI mixed` (import `eval_askai_mixed.csv`, 14 questions) → back on the workflow → **Evaluate v1**.
- [ ] Run page: each question shows the workflow graph with the path it took; click a step → its details (sent to the agent, output, the agent's own calls).
- [ ] Publish gate card: ring and bar against 80%. When it passes → **Publish**.
- [ ] Overview tab: figures, *How it runs*, *Agents in this workflow*; Versions: release stepper and version timeline; Metrics: run feed.

## 6. Everything else
- [ ] Business Entities: entity type cards with attribute chips; collections with extraction listed.
- [ ] Ingestion Pipelines: cards with step chips; open `askai_art_pipe` → Runs tab chart and run list.
- [ ] AI Agent Tools: figure tiles; tools listed.
- [ ] Dashboard again: *Build an assistant* steps 3–5 ticked; latest evaluations with rings.

## 7. What to send back
For each failed check: page, step, what you saw, a screenshot. For Playground or evaluation failures also the question and the run link.
