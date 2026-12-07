> Copied from data-platform-lab at 41d96ff (docs/eu-wages-house-prices-proposal.md).

# EU net earnings, minimum wages and house prices: platform proposal

Status: **ingestion configured**. The recipe
`configs/research-ingest/eu-wages-house-prices.recipe.json` curates the three Eurostat responses of the
canonical dataset `eurostat-wages-house-prices-2026-12-07` into three Silver tables under the
`eu-wages-house-prices` namespace, read at registry commit `e3593ff`, the `main` commit whose regenerated
catalogue lists the dataset. A local offline preview built all three tables with the expected row counts
(5,973, 4,536 and 567).

## Why keep it

Wages against prices is a comparison that later articles will need again: real wages, the affordability of
food, rent, energy and housing, and the effect of minimum wage policy. The snapshot holds the three wage and
price series that the HICP tables already in the platform (`eu-engel-basic-needs`) do not: net earnings at low
and average pay, statutory minimum wages and house prices. The first consumer is
`Medium-Blog/engel-curves-basic-needs`.

## Source

| Property | Selected value |
| --- | --- |
| Registry ID | `eurostat-wages-house-prices-2026-12-07` (3 JSON-stat 2.0 files and a manifest), canonical |
| Net earnings | `earn_nt_net`, single worker without children at 50%, 67% and 100% of the average wage, EUR, PPS and national currency, 2000 to 2025 |
| Minimum wages | `earn_mw_cur`, monthly, half-yearly, EUR, PPS and national currency, 1999-S1 to 2026-S2 |
| House prices | `prc_hpi_a`, all dwellings, annual average, 2015 = 100, from 2005 |
| Geography | EU27 aggregate and the 27 member states |
| Keys | the JSON-stat dimensions of each table, in order (`time` as integer for annual tables, as text for half-years) |

Source characteristics the platform must preserve rather than repair:

- Net earnings have a break in 2024: the OECD tax-benefit model up to 2023, the JRC (EUROMOD) from 2024, with
  every 2024 value flagged `b`. Keep the flag and never splice the two segments silently.
- National currency is euro-fixed for euro-area members, so there is no jump at euro adoption. The `EUR`
  series uses historical exchange rates.
- Minimum wages are gross and monthly, and five member states have none. Keep the missing countries missing.

## Proposed platform contract after approval

These are implementation requirements, **not available commands or tables**.

| Layer | Proposed contract |
| --- | --- |
| Silver | One typed table per response: dimension codes as text, `value` as double, `status` as text. Enabled by the recipe above. |
| Gold | A country × year panel of wages (net at 67% and 100% of the average wage, gross minimum wage as an annual mean of the two half-years) beside the HICP indices for all items, food, rent and energy and the house price index, with the 2024 break kept as a column. |
| Vintage | Dataset ID, registry commit, file hashes and retrieval date. A new Eurostat release is a new canonical dataset, never an overwrite. |
