> Copied from data-platform-lab at 41d96ff (docs/eu-engel-basic-needs-proposal.md).

# EU household budgets by income fifth, prices of needs and deprivation below the poverty line: platform proposal

Status: **ingestion configured**. The recipe
`configs/research-ingest/eu-engel-basic-needs.recipe.json` curates the seventeen Eurostat responses of the
canonical dataset `eurostat-engel-basic-needs-2026-12-06` into seventeen Silver tables under the
`eu-engel-basic-needs` namespace, read at registry commit `80cb913`, the `main` commit whose regenerated
catalogue lists the dataset. The Gold panel below is a proposal.

## Why keep it

The household budget survey is the only EU source that shows what each income fifth spends on food, rent,
energy, transport and communications, and Eurostat's API serves only its current vintage. This snapshot holds
all seven waves (1988 to 2020) with the COICOP groups that separate actual from imputed rent and household
energy from the rest of housing, which the earlier snapshot `eurostat-food-vat-incidence` (three waves,
divisions and a few groups) does not. Beside it sit the HICP indices and weights for food, rent and energy and
the EU-SILC indicators that say what people below the poverty line cannot afford, how much of their income
goes on housing, whether they rent and what poverty looks like after housing costs. Together they support
any later study of the cost of basic needs, poverty lines or the incidence of taxes and subsidies by income
in the EU. The first consumer is `Medium-Blog/engel-curves-basic-needs`.

## Source

| Property | Selected value |
| --- | --- |
| Registry ID | `eurostat-engel-basic-needs-2026-12-06` (17 JSON-stat 2.0 files and a manifest), canonical |
| Household budget survey | `hbs_str_t223` (per mille of consumption by income fifth and COICOP), `hbs_exp_t133` (PPS per adult equivalent by fifth) |
| Prices | `prc_hicp_aind` (annual indices for CP00, CP01, CP041, CP045), `prc_hicp_inw` (weights for CP01, CP04, CP041, CP045) |
| EU-SILC | `ilc_li02`, `ilc_li45`, `ilc_mded01`, `ilc_lvho07a`, `ilc_lvho02`, `ilc_mdes01`, `ilc_mdes03`, `ilc_mdes04`, `ilc_mdes06`, `ilc_mdes07`, `ilc_mddu06a`, `ilc_mddu07a`, `ilc_mdes10a` |
| Geography | EU27 aggregate and the 27 member states |
| Keys | the JSON-stat dimensions of each table, in order (time last) |
| Provenance | API URL, size, SHA-256 and upstream update stamp per file in the registry metadata and manifest, retrieved 6 December 2026 |

Source characteristics the platform must preserve rather than repair:

- Budget shares include imputed rent (CP042) in the total. A cash basis removes it from numerator and
  denominator; never mix the two bases in one comparison.
- The 2020 values for Cyprus, France and Malta are their 2015 surveys repriced by Eurostat. Keep them, flagged
  by the consumer, and never treat them as new observations.
- Portugal's 2020 wave has divisions only (no CP042). Italy has no income fifths after 2005.
- PPS are current-year units. Any comparison across waves needs a deflator, recorded with its source.
- `ilc_li45` compares income after housing costs with the standard threshold computed before housing costs.
  Keep the definition with the table and never relabel it as a British-style after-housing-costs rate.
- `ilc_lvho02` has national classification breaks in tenure. Keep the status flags.
- The upstream update stamps differ by table (HBS October 2025, HICP indices February 2026, weights August
  2025, EU-SILC October 2026). Keep them per table.

## Proposed platform contract after approval

These are implementation requirements, **not available commands or tables**.

| Layer | Proposed contract |
| --- | --- |
| Silver | One typed table per response: dimension codes as text, `time` as integer, `value` as double, `status` as text. Enabled by the recipe above. |
| Gold | A country × wave × income-fifth panel of cash budget shares (food, cash housing, rent, energy, transport, communications) with PPS per adult equivalent, and a country × year panel of the EU-SILC indicators below and above the poverty line. |
| Vintage | Dataset ID, registry commit, file hashes and retrieval date. A new Eurostat release is a new canonical dataset, never an overwrite. |
