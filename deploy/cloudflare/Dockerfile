# Container image for the Spicy Regs MCP server (deployed to Cloudflare
# Containers; also runs anywhere that serves an $PORT HTTP container).
#
# Runs the CANONICAL server (src/spicy_regs/mcp_server.py:build_app) directly —
# not the Vercel copy. Uses a two-stage build so build-time copies of /app/src,
# /app/data_dictionary, /app/packaging, and /app/vendor wheels are NOT
# duplicated alongside site-packages in the final runtime image (ss-cn90).
#
# Runtime deps only, each at uv.lock's version: pip resolves the roots below
# with the lock as constraints, and lock_pins.py check fails the build if any
# installed package differs from the lock or the separate RefSpec pin.
# - uvicorn: serves the ASGI app (default asyncio loop and h11, matching tests).
# - loguru / httpx: publication index reader logging and HTTP client.
# - pytz: DuckDB imports it to return TIMESTAMPTZ values.
# - marko / numpy: opinion text search and DuckDB Python scalar UDF registration
#   (DuckDB requires numpy for create_function even without Arrow UDFs).
# - zstandard: bounded streaming decompression of `.sqlite3.zst` resolver packs.
# - pyarrow is NOT installed (~117 MB smaller runtime image, ss-cn90 Part 2):
#   live MCP citation resolution (`citation_receipts`, `legislative_tables`,
#   `fec_receipt_adapter`), `court_text_search`, and `runtime_readers.py` run
#   directly on DuckDB without pyarrow.
FROM python:3.12-slim AS builder

ENV PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app

# Use only the read-only resolver from the reviewed SpicyEntities commit. Its
# full project includes the private catalog builder and unrelated ETL packages.
ARG ENTITY_SOURCE=https://raw.githubusercontent.com/mikewolfd/spicyentities/6f4e10ea99d699544a0b6cbad8348b67a9412b54
ADD --checksum=sha256:e4a4094df3960f9a557ef866eba933a8a23eec91f07737a85d00073dc6407123 \
    ${ENTITY_SOURCE}/src/spicyentities/__init__.py /usr/local/lib/python3.12/site-packages/spicyentities/
ADD --checksum=sha256:597006e61694a6db72eb68c409cdf8e9c865e6f8dff3053af44ab8f65df93607 \
    ${ENTITY_SOURCE}/src/spicyentities/names.py /usr/local/lib/python3.12/site-packages/spicyentities/
ADD --checksum=sha256:6a73291c1a6ac77caf023fda92d85e356b221a3ce4e238add4b04aa5a021771a \
    ${ENTITY_SOURCE}/src/spicyentities/resolver.py /usr/local/lib/python3.12/site-packages/spicyentities/
ADD --checksum=sha256:c71d239df91726fc519c6eb72d318ec65820627232b2f796219e87dcf35d0ab4 \
    ${ENTITY_SOURCE}/LICENSE /usr/local/lib/python3.12/site-packages/spicyentities/
ADD --checksum=sha256:9ceeb581b6a1d8b4c170b51705e972803d69eee7c3761a0a2d2b24463c65ac81 \
    ${ENTITY_SOURCE}/NOTICE /usr/local/lib/python3.12/site-packages/spicyentities/
ADD --checksum=sha256:c5c6735d504dc026cdcb160c8e6ac87749f542d60c603316f272ef83cec983b8 \
    https://raw.githubusercontent.com/Formspec-Labs/RefSpec/0053f9c8e5003ded2317695cbc85cb77cd95140d/vendor/spicy_docs_persons-0.1.0-py3-none-any.whl /app/vendor/

COPY uv.lock deploy/cloudflare/lock_pins.py /app/lock/
RUN python /app/lock/lock_pins.py constraints /app/lock/uv.lock > /app/lock/constraints.txt \
    && pip install -c /app/lock/constraints.txt mcp duckdb uvicorn loguru httpx pytz marko numpy zstandard && pip check

# Install the package code and vendored runtime wheels without ETL deps
# (boto3/polars/etc stay out of the image). Only site-packages and the uvicorn
# entrypoint are copied into the runtime stage below — no duplicate /app/src.
COPY pyproject.toml README.md LICENSE ./
COPY src ./src
COPY packaging ./packaging
COPY data_dictionary ./data_dictionary
COPY vendor/refspec-0.1.0.dev32-py3-none-any.whl /app/vendor/
COPY vendor/spicy_docs_citations-1.2.3+ss.kew8.20261207.43-py3-none-any.whl /app/vendor/
RUN python /app/lock/lock_pins.py local-wheel /app/lock/uv.lock spicy-docs-citations > /app/lock/citation-reader.txt \
    && pip install --require-hashes --no-deps -c /app/lock/constraints.txt -r /app/lock/citation-reader.txt
RUN python /app/lock/lock_pins.py verify-wheel /app/vendor/refspec-0.1.0.dev32-py3-none-any.whl \
    && pip install --no-deps -c /app/lock/constraints.txt /app/vendor/refspec-0.1.0.dev32-py3-none-any.whl
RUN pip install --no-deps -c /app/lock/constraints.txt /app/vendor/spicy_docs_persons-0.1.0-py3-none-any.whl
RUN pip install --no-deps . && python /app/lock/lock_pins.py check /app/lock/uv.lock

# Final runtime image: installed site-packages + uvicorn + /app/lock guards only
# (zero duplicate /app/src, /app/data_dictionary, /app/packaging, or /app/vendor).
FROM python:3.12-slim AS runtime

ENV PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app

COPY --from=builder /usr/local/lib/python3.12/site-packages /usr/local/lib/python3.12/site-packages
COPY --from=builder /usr/local/bin/uvicorn /usr/local/bin/uvicorn
COPY uv.lock \
    deploy/cloudflare/lock_pins.py \
    deploy/cloudflare/runtime_readers.py \
    deploy/cloudflare/refspec_smoke.py \
    deploy/cloudflare/start_reader.py \
    deploy/cloudflare/qualify_reader.py \
    /app/lock/

# Verify locked versions, pyarrow-free citation resolution, ordinary MCP discovery/
# query/error/recovery, and request-time runtime imports directly inside the slim final image.
RUN python /app/lock/lock_pins.py check /app/lock/uv.lock
RUN python -c "import sqlite3, sys, zstandard; from spicyentities.resolver import FORMAT, RUNTIME, SUPPORTED_FORMATS, Resolver; \
    assert FORMAT == 'spicyentities.resolver.v2' and SUPPORTED_FORMATS == frozenset({'spicyentities.resolver.v1', 'spicyentities.resolver.v2'}); \
    assert RUNTIME == ['name-normalize@2', '0.1.0', 'df959ccb7aac112d063d93c234fc7649f4c2e12e63097fd2d97e76e26a543e77']; \
    assert 'pyarrow' not in sys.modules and 'duckdb' not in sys.modules; \
    sqlite3.connect(':memory:').execute('CREATE VIRTUAL TABLE smoke USING fts5(label)')"
RUN python /app/lock/runtime_readers.py
RUN python -c "import sys, spicy_regs.mcp_server, spicy_regs.mcp_rule_tools, spicy_regs.sources.publication, spicy_regs.local_data; import spicy_regs.fec_receipt_adapter, spicy_regs.citation_receipts, spicy_regs.legislative_tables, spicy_regs.legislative_documents; import spicy_regs.subject_catalog; assert spicy_regs.subject_catalog.descriptors(); import spicy_regs.relationship_views, spicy_regs.citation_resolution, spicy_regs.acquisition_queue; from spicy_regs.vocabulary_mapping import lookup_agency; assert lookup_agency('regulations.gov:agency', 'OPM')['status'] == 'reviewed_mapping'; import duckdb; duckdb.sql(\"SELECT TIMESTAMPTZ '2026-01-01 00:00:00+00'\").fetchall(); assert 'pyarrow' not in sys.modules"
RUN python /app/lock/refspec_smoke.py
RUN python -c "from spicy_regs.refspec_tools import explain_identifier; \
    from spicy_regs.vocabulary_mapping import lookup_agency; \
    nea = lookup_agency('name', 'National Endowment for the Arts'); \
    assert nea['publication']['schema_version'] == '1.5'; \
    assert nea['registry_evidence']['organization']['fr_id'] == 588 and nea['registry_evidence']['bridges']; \
    assert [lookup_agency('name', 'Food and Nutrition Service', as_of=d)['registry_evidence']['lineage_as_of']['agency']['fr_id'] for d in ('2024-01-01', '2026-07-01')] == [200, 625]; \
    assert explain_identifier('Docket No. CP26-20-000')['ferc_docket_prefix']['prefix'] == 'CP'"

# The platform sends traffic to $PORT (default 8080). build_app() mounts the MCP
# endpoint at /mcp; --factory because build_app is a callable returning the app.
ENV PORT=8080
EXPOSE 8080
# Shared with the Worker entrypoint override, including when an old image starts
# during rollout. The guard execs the server, preserving PID 1 stop signals.
CMD ["python", "/app/lock/start_reader.py"]
