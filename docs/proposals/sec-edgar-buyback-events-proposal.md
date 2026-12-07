> Copied from data-platform-lab at 41d96ff (docs/sec-edgar-buyback-events-proposal.md).

# SEC EDGAR buyback announcements and insider sales: source proposal

Status: **proposal only, no ingestion, curation or serving is enabled.**

The registry has an external-reference record, `sec-edgar-8k-form4-buyback-events`, merged into
`DiogoRibeiro7/data` main by PR #332 (merge commit `ee4bcc3ca6d75e322ba86b9a97fcf6135933c70b`). It has `storage: authoritative-upstream` and `redistribution: allowed`:
the SEC treats information on sec.gov as public and asks for citation.
Form 4 filings name the reporting insiders. They are public under Section 16 of the Securities
Exchange Act of 1934, and the consumer keeps owner CIK codes, role flags and officer titles, never names.

## Proposed use

An event table for studying insider selling around buyback announcements: one row per 8-K
buyback announcement or placebo date, with the number of selling insiders, whether the CEO sold,
shares sold in the 10 trading days before and after, and the daily count from day -10 to +10.

| Property | Value |
| --- | --- |
| Source | EDGAR submissions index, 8-K full-submission text, Form 4 XML |
| Universe | 503 current S&P 500 tickers, 2010-2026 |
| Reader | `medium-blog/stock-buybacks-insider-sales`, fetched in GitHub Actions with a descriptive User-Agent and at most about 7 requests per second |
| Output | `events.csv`, `summary.json`, `profile.csv`, `by_period.json`, published to the throwaway branch `ci-results` |

## What a canonical snapshot would need

- Historical S&P 500 membership instead of today's list, so removed firms are included.
- One pinned run of the event table with its run identifier and a hash, so analyses can replay
  without re-fetching hundreds of thousands of filings.
- A recall check for announcements made outside 8-Ks (annual report, website release), the
  detector finds at least one announcement for about 78 percent of firms with data.

## Why this stays a proposal

The inputs are immutable public filings, so there is no reuse blocker. The open points are the
membership list and a pinned output, which need a decision on how much of the derived table to
keep. Until then the consumer rebuilds everything on each run.
