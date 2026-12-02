# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Deprecated

This repository is deprecated: the ArXiv harvester lives on in `../LinkedDataHub-Apps/papers/` (`harvest/`, `harvest.sh`, `install.sh`), deployed by `../linkeddatahub.com/papers/Makefile`. Make changes there, not here.

## Project Overview

LinkedDataHub-Bots is a Python library that implements Web-Algebra operations for automated ingestion of academic papers and content into LinkedDataHub. The project focuses on fetching research papers from ArXiv, enriching them with AI-powered entity extraction and knowledge base reconciliation, and publishing structured RDF content to LinkedDataHub instances.

## Architecture

### Core Components

**Web-Algebra Operations** (`src/ldh_bots/operations/`): The project is built around composable Web-Algebra operations that can be chained together in workflows.

1. **ArxivOAIFeed** (`feeds/arxiv_oai.py`), the script's default source:
   - Harvests an OAI-PMH set (e.g. `cs:cs:DB`) in a date range from `oaipmh.arxiv.org`, following resumption tokens, 3 s between requests, honouring `503 Retry-After`
   - Uses `arXivRaw` records: only they date each version (v1 = submission). The `arXiv` format's `<created>` carries a later version's date for revised papers
   - Filters by keywords in title/abstract locally (OAI-PMH has no search) and, by default, keeps only papers submitted in the range
   - Same output as ArxivFeed: a Dataset with one `schema:ScholarlyArticle` per named graph; IDs are unversioned (`2611.33835`)

1. **ArxivFeed** (`feeds/arxiv.py`), `--source api`:
   - Fetches research papers from ArXiv API based on search queries
   - Converts papers to RDF using schema.org vocabulary (ScholarlyArticle)
   - Returns RDF Dataset with each paper in a separate named graph
   - Supports search queries, sorting, date filtering, and max results configuration
   - Implements both Web-Algebra Operation and MCP Tool interfaces

2. **ExtractAndReconcileOpenAI** (`extract_and_reconcile_openai.py`):
   - Extracts named entities (Person, Organization, Place) from text using OpenAI GPT-4o-mini
   - Simultaneously reconciles entities to DBpedia and Wikidata URIs
   - Context-aware disambiguation (e.g., "Apple" in tech context → Apple Inc.)
   - Returns RDF Graph with schema.org entities linked via owl:sameAs
   - Uses JSON mode for structured output

3. **TextToHTML** (`text_to_html.py`):
   - Converts plain text to HTML by wrapping paragraphs in `<p>` tags
   - Returns RDF Literal with `rdf:HTML` datatype
   - Simple utility for content transformation

**CLI Scripts** (`src/scripts/`):

- **push_arxiv_to_linkeddatahub.py**: Production script that orchestrates the complete workflow:
  - Fetches ArXiv papers based on search query with date filtering
  - Creates items in LinkedDataHub using certificate authentication
  - Posts RDF metadata for each paper (title, authors, abstract, etc.)
  - Fetches HTML versions of papers from arxiv.org/html
  - Extracts sections from HTML and adds them as XHTML blocks
  - Uses C14N 2.0 serialization for XMLLiterals (Apache Jena compatibility)

### Key Design Patterns

1. **Web-Algebra Operation Framework**: All operations extend `Operation` and `MCPTool` base classes from the `web-algebra` package (`web_algebra` module)
2. **Triple Execution Modes**:
   - `execute()` - Pure functional with RDFLib Literals
   - `execute_json()` - JSON-based for Web-Algebra workflows
   - `mcp_run()` - MCP protocol for external tools
3. **RDF Dataset Support**: Operations like ArxivFeed return Dataset objects with named graphs per entity
4. **Schema.org Vocabulary**: Consistent use of schema.org types (ScholarlyArticle, Person, Organization, Place)
5. **Knowledge Base Linking**: Entities linked to DBpedia/Wikidata via owl:sameAs predicates
6. **Certificate Authentication**: PEM certificates with password-protected private keys for LinkedDataHub authentication

## Development Commands

### Setup
```bash
uv sync
```

### Running the ArXiv Ingestion Script

Basic usage:
```bash
uv run python src/scripts/push_arxiv_to_linkeddatahub.py \
  --set cs:cs:DB \
  --keywords "RDF, SPARQL, knowledge graph" \
  --container https://localhost:4443/arxiv/ \
  --cert ../LinkedDataHub/ssl/owner/cert.pem \
  --cert-password "your-password"
```

Advanced usage with date filtering and sorting:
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

### Testing
```bash
uv run pytest
```

## Dependencies

### Core Dependencies
- **rdflib** (≥7.6): RDF graph manipulation and serialization
- **web-algebra** (≥2.0.5): Web-Algebra operation framework (PyPI; `[tool.uv.sources]` points it at the `../Web-Algebra` checkout for development)
- **openai** (≥1): OpenAI client for entity extraction
- **mcp**: MCP types for the operations' tool interface
- **html5lib** (≥1.1): parses ArXiv's HTML5 into namespaced XHTML/MathML
- **tqdm**: progress bar in the CLI script
- **pydantic** (≥2.0.0): Data validation and settings management
- **lxml** (≥5.0.0): XML/HTML processing for XHTML content

### Development Dependencies
- **pytest** (≥8.0.0): Testing framework

## Important Implementation Notes

### RDF and XHTML Handling
- All RDF data uses schema.org vocabulary for interoperability
- XHTML content is serialized using XML C14N 2.0 for compatibility with Apache Jena RDF validators
- Empty XML elements require special handling due to RDFLib serialization bugs (still the case in rdflib 7.6; `add_xhtml_section()` in push_arxiv_to_linkeddatahub.py switches `rdflib.NORMALIZE_LITERALS` off around each block)
- Each section is cleaned up by `src/ldh_bots/xsl/arxiv-to-xhtml.xsl` (XSLT 1.0, run by lxml) before C14N, into plain semantic HTML: LinkedDataHub 6 has its own design system (no Bootstrap) and styles XHTML block content by element, while LaTeXML's markup relies on arXiv's stylesheet. Inline CSS goes from XHTML and MathML (its `\resizebox` boxes made tables overflow), SVG keeps its styles, `visibility:hidden` becomes `hidden`, a section's (or theorem's) id moves to its heading so LinkedDataHub renders the heading's ¶ anchor (`default.xsl`, `ldh:HeadingAnchor`), and lists labelled by LaTeXML become native `<ul>`/`<ol>` (bullets; `1.`, `2.`, …; a numeric bibliography's `[1]`, `[2]`, …) or `<div>`s with each label inline (`(a)`, author-year references). Figure URLs stay in Python: XSLT 1.0 has no `resolve-uri()` and lxml passes no node-set parameters
- ArXiv serves HTML5 that is not well-formed XML: `extract_sections()` parses it with html5lib into XHTML-namespaced elements and takes top-level `<section id>`s only

### Certificate Authentication
- Client certificates must be in PEM format with both private key and certificate in the same file
- Private keys can be password-protected (password provided via command-line argument)
- Certificates are used by Web-Algebra's POST operation for LinkedDataHub authentication

### OpenAI Integration
- Requires OPENAI_API_KEY environment variable
- Uses GPT-4o-mini model with JSON mode for structured entity extraction
- Context-aware prompts improve entity disambiguation accuracy

### Target LinkedDataHub
- Tested against LinkedDataHub 6.6 (dev stack in `../LinkedDataHub` on `https://localhost:4443/`) with Web-Algebra 2.0.5
- Dataspaces are subdomain-based (`https://{name}.localhost/`), see `../linkeddatahub.com/config/dataspaces.trig`; the container passed to `--container` must already exist
- Web-Algebra's `ldh-CreateItem` creates only (`If-None-Match: *`, `412` if the document exists), which the script relies on to skip papers pushed before

## File Organization

```
src/
├── ldh_bots/
│   └── operations/           # Web-Algebra operations
│       ├── feeds/
│       │   └── arxiv.py      # ArxivFeed operation
│       ├── extract_and_reconcile_openai.py  # Entity extraction with reconciliation
│       └── text_to_html.py   # Text to HTML conversion
└── scripts/
    └── push_arxiv_to_linkeddatahub.py  # Main CLI script
```
