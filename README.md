# Lineage experiments

Two separate prototypes for exploring **data and software lineage** with graph databases and visualizations. They have independent README files, configurations, and deployment lifecycles; this root document is an index, **not** a declaration that either service is currently deployed.

## Choose the right prototype

| Directory | Purpose | Next reading |
| --- | --- | --- |
| [`lineage-compare/`](lineage-compare/) | Structured Neo4j vs. TigerGraph lineage bake-off using comparable input normalization and source-to-sink traversals | [Comparison README](lineage-compare/README.md) |
| [`lineage-demo/`](lineage-demo/) | Neo4j + FastAPI lineage API with Cytoscape.js-oriented views and related ingest/queue experiments | [Demo README](lineage-demo/README.md), [Architecture](lineage-demo/ARCHITECTURE.md) |

## Safe evaluation

Start by inspecting the relevant subproject's dependency, Compose, configuration-template, and sample-data files. Run only against disposable test data and isolated local endpoints unless explicit access has been granted. Graph stores may contain sensitive source paths, credentials, people, systems, or commercial data.

**Do not assume** that demo Compose stacks are compatible with current production Neo4j/TigerGraph, that authentication is configured securely, or that published examples constitute a benchmark result. Baseline identical inputs, schema normalization, query shapes, index/constraint state, resource limits, and observed latency before comparing graph backends.

## Operational boundaries

- Keep credentials in local environment/secret providers; do not commit real `.env` files or expose graph administration ports to the Internet.
- Review all importers/scanners before granting filesystem or database access. Use dry-run/synthetic fixtures for mutation paths.
- Report tests, dataset hashes, generated queries, and runtime versions separately for each subproject.
- Do not merge or deploy either stack based solely on this documentation index.

**Status:** root index created from the checked-in subproject READMEs and file tree. No Docker stacks, databases, tests, or deployments were started.
