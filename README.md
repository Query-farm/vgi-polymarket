<p align="center">
  <a href="https://query.farm">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/logo/wordmark-dark.svg">
      <img src="https://query.farm/media-kit/logo/wordmark-light.svg" alt="Query.Farm" width="300">
    </picture>
  </a>
</p>

<h1 align="center">vgi-polymarket</h1>

<p align="center">
  <a href="https://github.com/Query-farm/vgi-polymarket/actions/workflows/ci.yml"><img src="https://github.com/Query-farm/vgi-polymarket/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI"></a>
  <a href="https://github.com/Query-farm/vgi-polymarket/releases/latest"><img src="https://img.shields.io/github/v/release/Query-farm/vgi-polymarket?sort=semver&color=45632F" alt="Latest release"></a>
  <a href="https://query.farm/products/orchard/connectors/polymarket/"><img src="https://img.shields.io/badge/docs-Orchard-D9A441" alt="Documentation on Orchard"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-blue" alt="License: MIT"></a>
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/shields/vgi-worker.svg" alt="vgi worker: query.farm" height="20"></a>
</p>

<p align="center"><b>vgi-polymarket</b> · a <a href="https://query.farm/vgi/">VGI</a> worker by <a href="https://query.farm">Query.Farm</a></p>

A **read-only** worker exposing [Polymarket](https://polymarket.com) prediction-market data
to DuckDB with SQL: markets, outcomes, order books, quotes, price history, trades, and,
because Polymarket settles on a public chain, who holds each position and what else they
hold, as ordinary tables and table functions. No credentials are required, and none are
accepted.

<p align="center">
  <a href="https://query.farm/products/orchard/connectors/polymarket/">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/products/orchard/orchard-banner-dark.png">
      <img src="https://query.farm/media-kit/products/orchard/orchard-banner-light.png" alt="Documentation and hosting on Orchard: every function and table with runnable examples; run it yourself or let Query.Farm host it" width="640">
    </picture>
  </a>
</p>

## Quick start

```sql
SET allow_extension_repositories = 'allowed';

CREATE EXTENSION REPOSITORY IF NOT EXISTS query_farm
    WITH PREFIX 'https://duckdb-extensions.query.farm';

INSTALL vgi FROM query_farm;
LOAD vgi FROM query_farm;

ATTACH 'polymarket' AS polymarket (
  TYPE vgi,
  LOCATION 'uvx --from git+https://github.com/Query-farm/vgi-polymarket@v0.2.1 vgi-polymarket'
);

-- The tag catalog streams thousands of topics.
SELECT count(*) > 500
FROM (SELECT tag_id FROM polymarket.main.tags LIMIT 600);

-- The `tags` table and the `all_tags` function behind it are the same rows.
SELECT (SELECT count(*) FROM (SELECT tag_id FROM polymarket.main.tags LIMIT 200)) = (
  SELECT count(*) FROM (
    SELECT tag_id FROM polymarket.main.all_tags() LIMIT 200
  )
);

-- The `series` table and the `all_series` function behind it are the same
-- rows.
SELECT (SELECT count(*) FROM (SELECT series_id FROM polymarket.main.series LIMIT 100)) = (
  SELECT count(*) FROM (
    SELECT series_id FROM polymarket.main.all_series() LIMIT 100
  )
);
```

## Documentation

- **[Orchard: vgi-polymarket](https://query.farm/products/orchard/connectors/polymarket/)**: every function and table, with examples you can run, and setup for each way to run the worker (release binary, signed Docker image, or your own server).
- [Catalog reference](https://query.farm/products/orchard/connectors/polymarket/#catalog): the full list of functions and tables with their arguments and columns.
- [Executed notebooks](notebooks/README.md): worked analyses using the published worker.
- [What is VGI?](https://query.farm/vgi/): the protocol that connects workers like this one to DuckDB.

<p align="center">
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/products/vgi/vgi-logo.png" alt="VGI: Vector Gateway Interface" width="160"></a>
</p>

## Development

```sh
make check   # everything CI runs: lint, unit tests, SQL tests, metadata lint
```

## License

MIT, see [LICENSE](LICENSE). Written by [Query.Farm](https://query.farm).

Copyright 2026 Query Farm LLC - https://query.farm
