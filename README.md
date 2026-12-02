# LinkedDataHub-Bots

> [!WARNING]
> **Deprecated.** The ArXiv harvester moved to [LinkedDataHub-Apps](https://github.com/AtomGraph/LinkedDataHub-Apps) as the Papers app, [`papers/`](https://github.com/AtomGraph/LinkedDataHub-Apps/tree/develop/papers) (AtomGraph/LinkedDataHub-Apps#87), and is deployed onto [papers.linkeddatahub.com](https://papers.linkeddatahub.com/) by [linkeddatahub.com](https://github.com/AtomGraph/linkeddatahub.com)'s `papers/Makefile`. This repository is kept for its history and is no longer maintained.

Bot implementations that fetch academic papers from ArXiv and push them as enriched RDF data to LinkedDataHub using Web-Algebra operations.

## Installation

Install dependencies using [uv](https://docs.astral.sh/uv/):

```bash
uv sync
```

## Usage

### ArXiv Paper Ingestion

Fetch papers from ArXiv and publish them to LinkedDataHub with metadata and XHTML content:

```bash
uv run python src/scripts/push_arxiv_to_linkeddatahub.py \
  --set cs:cs:DB \
  --keywords "RDF, SPARQL, knowledge graph" \
  --container https://localhost:4443/arxiv/ \
  --cert ../LinkedDataHub/ssl/owner/cert.pem \
  --cert-password "your-password"
```

#### Advanced Options

```bash
uv run python src/scripts/push_arxiv_to_linkeddatahub.py \
  --set cs:cs:CV \
  --keywords "scene graph" \
  --container https://localhost:4443/arxiv/ \
  --cert ../LinkedDataHub/ssl/owner/cert.pem \
  --cert-password "your-password" \
  --max-results 20 \
  --from-date "2026-11-01" \
  --to-date "2026-11-30" \
  --include-revised
```

**Command-line arguments:**
- `--source`: `oai` (default) harvests ArXiv's OAI-PMH endpoint (`oaipmh.arxiv.org`, `arXivRaw` records); `api` uses the search API (`export.arxiv.org/api/query`), which may refuse requests (403)
- `--set` (oai, required): OAI-PMH set, e.g. `cs`, `cs:cs:DB`, `cs:cs:AI`
- `--keywords` (oai): comma-separated terms; a paper is kept if its title or abstract contains any (OAI-PMH has no search)
- `--include-revised` (oai): also keep older papers revised in the date range; by default only papers whose v1 was submitted in it
- `--search-query` (api, required): ArXiv search query (e.g., "all:RDF", "cat:cs.AI")
- `--container` (required): LinkedDataHub container URL to push papers to (must exist)
- `--cert`: PEM file with the WebID certificate and private key, e.g. a stack's `ssl/owner/cert.pem` (default: `$LDH_CERT_PEM`). Web-Algebra does not read PKCS12, so pass `cert.pem`, not `keystore.p12`
- `--cert-password`: Certificate password (default: `$LDH_CERT_PASSWORD`, as the `ldh` CLI reads it)
- `--verify-ssl`: Verify the server certificate (off by default, for self-signed dev stacks)
- `--max-results`: Maximum papers to fetch (default: 10)
- `--sort-by`, `--sort-order` (api): sort field and order
- `--from-date`, `--to-date`: Submission date range (YYYY-MM-DD, YYYYMMDD, YYYY-MM-DD HH:MM or YYYYMMDDHHMM; oai uses the day and defaults to the last 7 days)
- `--no-sections`: Push metadata only, without the paper's HTML sections
- `--no-images`: Link figures to arxiv.org instead of uploading them into LinkedDataHub
- `--full-text-licenses`: comma-separated license URI prefixes under which a paper's sections and figures are pushed (default: CC BY, CC BY-SA, CC0); `any` for a private instance

Each paper becomes an item `{container}{arxiv-id}/` whose `foaf:primaryTopic` is `#this`, the `schema:ScholarlyArticle`. Items are created only if absent (`If-None-Match: *`), so re-running a query skips papers already pushed instead of appending their sections again. Metadata (arXiv makes it available under CC0) is pushed for every paper; the full text only when the paper's license allows republishing it: by default CC BY, CC BY-SA and CC0, not arXiv's non-exclusive distribution license (which licenses arXiv alone), NC or ND. A full-text item starts with a `#metadata` object block showing the paper (`<item#this>`), the same description a metadata-only item shows, then a `#source` block attributing the paper (title, authors from `schema:creditText` in their order, arXiv link, license) and saying it was converted, as CC BY requires. Figures in the sections are downloaded and uploaded into the item (`ldh-AddFile`, served from `{base}uploads/{sha1}`), and their `<img src>` rewritten to the upload; a figure that fails to upload is linked to arxiv.org.

### Using Web-Algebra Operations Programmatically

The library provides three main operations that can be composed in workflows:

#### 1. ArxivFeed - Fetch Papers from ArXiv

```python
from ldh_bots.operations.feeds.arxiv import ArxivFeed

# Initialize operation
arxiv = ArxivFeed(
    search_query="all:RDF OR all:SPARQL",
    max_results=10,
    sort_by="submittedDate",
    sort_order="descending"
)

# Execute and get RDF Dataset with papers
dataset = arxiv.execute()

# Each paper is in a separate named graph
for graph_uri in dataset.contexts():
    graph = dataset.graph(graph_uri)
    # Process paper metadata (title, authors, abstract, etc.)
```

#### 2. ExtractAndReconcileOpenAI - Extract and Link Entities

```python
from ldh_bots.operations.extract_and_reconcile_openai import ExtractAndReconcileOpenAI
from rdflib import Literal

# Requires OPENAI_API_KEY environment variable
extractor = ExtractAndReconcileOpenAI()

# Extract entities from text with knowledge base reconciliation
text = Literal("Apple Inc. is headquartered in Cupertino, California.")
context = {"domain": "technology"}  # Helps with disambiguation

result_graph = extractor.execute(text, context=context)

# Result contains schema.org entities linked to DBpedia/Wikidata:
# - Organization: Apple Inc. → dbr:Apple_Inc, wd:Q312
# - Place: Cupertino → dbr:Cupertino,_California, wd:Q48356
```

#### 3. TextToHTML - Convert Text to HTML

```python
from ldh_bots.operations.text_to_html import TextToHTML
from rdflib import Literal

converter = TextToHTML(strip_empty=True)

text = Literal("First paragraph.\n\nSecond paragraph.")
html_literal = converter.execute(text)

# Returns: Literal("<p>First paragraph.</p><p>Second paragraph.</p>", datatype=RDF.HTML)
```

## Features

- **ArXiv Integration**: Search and fetch research papers from ArXiv API with flexible query syntax
- **AI-Powered Entity Extraction**: Extract and disambiguate named entities (Person, Organization, Place) using OpenAI
- **Knowledge Base Reconciliation**: Automatic linking to DBpedia and Wikidata URIs
- **Schema.org Vocabulary**: Structured RDF data using standard schema.org types
- **XHTML Content Publishing**: Extract and publish paper sections as XHTML blocks
- **Certificate Authentication**: PEM certificates with password-protected private keys
- **Web-Algebra Operations**: Composable operations that can be chained in workflows
- **MCP Tool Interface**: Operations can be exposed as MCP tools for external integration

## Architecture

The project is built around three types of components:

1. **Web-Algebra Operations** (`src/ldh_bots/operations/`): Pure functional operations that transform data
   - `ArxivFeed`: Fetch papers from ArXiv
   - `ExtractAndReconcileOpenAI`: Extract and link entities
   - `TextToHTML`: Convert text to HTML

2. **CLI Scripts** (`src/scripts/`): Production scripts that orchestrate operations
   - `push_arxiv_to_linkeddatahub.py`: Complete paper ingestion workflow

3. **Web-Algebra Framework**: Operations extend `Operation` and `MCPTool` base classes, supporting:
   - `execute()`: Pure functional execution with RDFLib objects
   - `execute_json()`: JSON-based execution for workflows
   - `mcp_run()`: MCP protocol for external tools

## Dependencies

- **rdflib** (≥7.6): RDF graph manipulation
- **web-algebra** (≥2.0.5): Web-Algebra operation framework (PyPI; `[tool.uv.sources]` points it at the `../Web-Algebra` checkout for development)
- **openai** (≥1): OpenAI client for entity extraction
- **mcp**: MCP types for the operations' tool interface
- **html5lib** (≥1.1): parses ArXiv's HTML5 into namespaced XHTML/MathML
- **pydantic** (≥2.0.0): Data validation
- **lxml** (≥5.0.0): XML/HTML processing

## Environment Variables

- `OPENAI_API_KEY`: Required for `ExtractAndReconcileOpenAI` operation

## License

Apache License 2.0
