# Ask AI backend on KAP: S3 proof of concept

Ask AI's two kinds of content, loaded from S3 into KAP and searched by meaning:

| Content | Files in S3 (bucket `askai-poc`) | KAP pipeline | Collection | Searched with |
|---|---|---|---|---|
| Indicators | `indicators/registry.csv`, `observations.csv`, `narratives.csv` | Indicators (`csv_loader`, embedding `embed_default`) | `askai_ind_poc` | `find_indicator` finds indicators by meaning; `get_indicator_value`, `actual_vs_target`, … return exact values |
| Articles | `articles/<article>/article.docx`: one folder per article (67) | Document (parser docx, summary, embedding) | `askai_articles` | `hybrid_search`: meaning and keywords |

The articles come from Ask AI's `data/Articles.csv`: only published, active, non-deleted articles, each as a Word file with its English and Arabic title and text (`scripts/askai_articles_to_docx.py` in the project root rebuilds them). `articles_manifest.csv` lists them. `eval_askai_articles.csv` is a test set on three of them.

## 1. Files into S3 (on the VM)
```bash
cd ~/platform-api && git pull && docker compose -f docker-compose.stand.yml up -d --build
PA=kap-platform-platform-api-1
TID=71b6c98a-7f7a-4a8b-ab31-132c85bdc88b

# articles (67 Word files)
docker cp samples/askai_poc/articles $PA:/tmp/askai_articles
docker exec $PA python -m kap_platform s3-upload /tmp/askai_articles askai-poc --prefix articles/

# indicators: the three CSVs the platform already exported from Ask AI's database
docker exec $PA python -m kap_platform s3-ls platform-exports --prefix $TID/askai_indicators/
docker exec $PA python -m kap_platform s3-copy platform-exports $TID/askai_indicators/ askai-poc indicators/

docker exec $PA python -m kap_platform s3-ls askai-poc
```
Expected: 67 `articles/…/article.docx` and `indicators/registry.csv`, `observations.csv`, `narratives.csv`.

## 2. Data sources (console → Data Sources → Create data source → S3)
Endpoint `http://s3:9000`, bucket `askai-poc`, the stand's S3 keys, SSL No.

| Name | Prefix | Include |
|---|---|---|
| `askai_ind_s3` | `indicators/` | `**/*.csv` |
| `askai_art_s3` | `articles/` | `**/*.docx` |

**Test connection** on each: the first lists 3 objects, the second 67.

## 3. Pipelines (Ingestion Pipelines → Create pipeline)
- `askai_ind_pipe` · kind **Indicators** · mode **snapshot** · embedding `embed_default` · files `registry*.csv` → registry, `observations*.csv` → observations, `narratives*.csv` → narratives.
- `askai_art_pipe` · kind **Document** · parser **docx** · transformer **summary** on `chat_default` (with the "keep every fact" summary prompt) · embedding `embed_default`, chunk 800 / overlap 120.

## 4. Collections (Collections → Create collection)
- `askai_ind_poc` · pipeline `askai_ind_pipe` · connector `askai_ind_s3`.
- `askai_articles` · pipeline `askai_art_pipe` · connector `askai_art_s3` · **group documents by folder** (each article is its own group, so each gets its own summary).

Run both; follow them in **Ingestion Runs**. The articles take longer: KAP summarises each of the 67 with the chat model.
Check: **Structured Data** shows the indicators; **Unstructured Data** shows 67 documents in state *embedded*.

## 5. Agents
| Agent | Type | Collections | Tools |
|---|---|---|---|
| `askai_poc_indicators` | Planner | `askai_ind_poc` | `find_indicator`, `get_indicator_value`, `actual_vs_target`, `get_time_series` |
| `askai_poc_articles` | Planner | `askai_articles` | `hybrid_search` (then **Insert search instructions**) |

Prompt for the articles agent (then insert the search instructions):
> You answer questions from Ask AI's articles on Qatar's economy, using only the search results of the askai_articles collection. Quote figures, names and dates exactly as written and name the article you used. If the articles do not cover the question, say so. Answer in the language of the question.

## 6. Show the semantic search (Playground)
**Indicators, asked in other words than their names:**
- "How are exports outside oil and gas doing?" → *Non-Hydrocarbon Exports* (2019: 32.04%, target 50%).
- "What is the latest inflation rate?" → 2.62% (April 2026).

**Articles, asked in other words than the text:**
- "What can Qatar's local content programme for government purchasing learn from the energy sector?" → Tahfeez building on Tawteen.
- "Which routes suit urgent goods coming into Qatar?" → air freight through Hamad International Airport.
- "ما هو برنامج تحفيز؟" → the Ministry of Finance programme (answered in Arabic).

Each trace shows the tool calls: `find_indicator` resolving the wording to an indicator, `hybrid_search` returning the article.

## 7. Prove it (Evaluations)
Agents → Evaluation datasets → New test set `Ask AI articles` → Import CSV `eval_askai_articles.csv` → Run against `askai_poc_articles`.
For the indicators, reuse `eval_indicators_qa.csv` (project `samples/`) against `askai_poc_indicators`.

## 8. One assistant (Workflows)
Router (rule-based): *numbers, rate, value, target, indicator, inflation, exports* → `askai_poc_indicators`; *why, explain, article, policy, programme, risk* → `askai_poc_articles`; default path → `askai_poc_articles`. Each question takes one path, so no aggregator is needed. Evaluate the workflow with a test set that mixes questions from both CSVs.
