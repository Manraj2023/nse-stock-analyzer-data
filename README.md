# NSE Stock Analyzer Data

Public, read-only static data feed for the NSE Stock Analyzer Desktop and Mobile applications.

## Safety
- This repository is intended to contain only publicly distributable market data and derived indicators.
- Never commit API keys, access tokens, passwords, private customer information, or Cloudflare secrets.
- The private source backup repository remains separate.

## Data layout
- `latest/manifest.json`: metadata for the last fully validated publication.
- `latest/`: current compact JSON datasets consumed by Desktop and Mobile.
- `history/YYYY-MM-DD/`: dated immutable snapshots, when published.
- `schema/`: versioned data contracts.

## Publication rules
1. Build a candidate snapshot outside the published `latest/` directory.
2. Validate date consistency, record counts, symbols, OHLC values, and required history.
3. Publish only after the complete candidate passes validation.
4. Keep the previous successful snapshot when a collection or validation run fails.
5. Desktop and Mobile must read the same static GitHub URLs; neither should call the Cloudflare Worker for market-data reads.

## Current state
The repository structure is initialized only. No market snapshot has been published here yet. The historical source snapshot dated 2026-12-21 remains in the separate private backup repository and has not been copied here.
