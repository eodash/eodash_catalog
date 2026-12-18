# eodash_catalog

[![PyPI - Version](https://img.shields.io/pypi/v/eodash_catalog.svg)](https://pypi.org/project/eodash_catalog)
[![PyPI - Python Version](https://img.shields.io/pypi/pyversions/eodash_catalog.svg)](https://pypi.org/project/eodash_catalog)

---

**Table of Contents**

- [Installation](#installation)
- [Publishing to a different URL](#publishing-to-a-different-url)
- [Product counts and update dates](#product-counts-and-update-dates)
- [Testing](#testing)
- [Versioning and branches](#versioning-and-branches)
- [Tagging](#tagging)
- [License](#license)
- [Wiki](#wiki)
- [MCP Server](#mcp-server)

## Installation

```console
pip install eodash_catalog
```

## Publishing to a different URL

Use `--catalog-endpoint` to override the configured `endpoint` for a deployment without editing the catalog file. Pass the public directory URL. Use `--catalog` to select the catalog if the project contains multiple catalog configurations.

```bash
eodash_catalog --catalog example --catalog-endpoint https://example.org/staging/example/
```

## Product counts and update dates

Each indicator's `child` link in the root `catalog.json` contains `eodash:stats`, keyed by collection ID. Each entry contains an `items` total and, if the collection has locations, a `locations` object keyed by location ID. Sum the collection-level `items` values for the indicator total; location counts are already included. The generator also writes `stats:items.count` to each `collection.json`. Counts cover STAC products in both JSON and GeoParquet output and exclude the synthetic empty-collection placeholder.

Set optional `LastUpdated` on an indicator, collection, location, or subcollection to publish `updated` as a UTC timestamp. A date without a time means midnight UTC. An explicit date overrides an inherited one. A parent without an explicit or inherited date uses its latest dated child; if no date is available, `updated` is omitted.

## Testing

Project uses pytest and runs it as part of CI:

```bash
python -m pytest
```

## Testing

Project uses ruff to perform checks on code style and formatting

```bash
ruff check .
```

## Versioning and branches

eodash_catalog adheres to [Semantic Versioning](https://semver.org/) and follows these rules:

Given a version number `MAJOR.MINOR.PATCH`, we increment the:

- `MAJOR` version when we make incompatible API changes
- `MINOR` version when we add functionality in a backward compatible manner
- `PATCH` version when we make backward compatible bug fixes

Active development is followed by the `main` branch.
`
New features or maintenance commits should be done against this branch in the form of a Merge Request of a Feature branch.

## Tagging

This repository uses bump2version for managing tags. To bump a version use

```bash
bump2version <major|minor|patch> # or bump2version --new-version <new_version>
git push && git push --tags
```

Pushing a tag in the repository automatically creates:

- versioned package on pypi

## License

`eodash_catalog` is distributed under the terms of the [MIT](https://spdx.org/licenses/MIT.html) license.

## Wiki

eodash_catalog wiki contains meaning of most of configurable parameters of the collections, indicators and catalogs.

For one-time export of the wiki as single PDF, do following:

```bash
git clone https://github.com/eodash/eodash_catalog.wiki.git
cd eodash_catalog.wiki
for f in *.md; do pandoc -V geometry:margin=1in "$f" -o "$f".pdf; done
now=`date +'%Y%m%d'` && pdftk Home.md.pdf Data-integration-steps.md.pdf "Data-definition-‐-first-steps.md.pdf" Auxiliary-layers.md.pdf Colorlegend.md.pdf DataSource.md.pdf Locations.md.pdf Process.md.pdf Projection.md.pdf Provider.md.pdf Reference.md.pdf Resource.md.pdf Service.md.pdf Story.md.pdf output eodash-catalog-wiki-snapshot-$now.pdf
```

Add missing files if new wiki pages have been added in the meantime.

## MCP Server

The EODash MCP is deployed at `https://eodash.mcp.eox.at`.

The server provides tooling for AI coding assistants and automation workflows:

- **`validate_catalog_config`**: Validate collection and indicator definitions against eodash schemas and domain rules.
- **`generate_map_from_stac`**: Generate and verify `<eox-map>` configurations (layers, center, zoom, time controls, legends) from generated STAC catalogs or collection endpoints.
- **`find_examples`**: Search reference catalog, collection, indicator, processing, jsonform, vega chart and styling configurations and examples.

### MCP Client Configuration

Connect your MCP client via HTTP:

```json
{
  "mcpServers": {
    "eodash": {
      "url": "https://eodash.mcp.eox.at"
    }
  }
}
```
