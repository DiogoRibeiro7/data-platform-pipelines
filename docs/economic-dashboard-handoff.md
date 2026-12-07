> Copied from data-platform-lab at 41d96ff (docs/economic-dashboard-handoff.md).

# Economic dashboard integration

Phase 1 archives the already-reviewed 176-series dashboard baseline without
requesting providers again. The pinned checkout supplies the existing exact
selection and provenance verifier. The manifest binds both CSV and sidecar
bytes. The platform publishes to its existing curated R2 role under
economic-dashboard/v1/<manifest hash>; the manifest is written last and
independently read back. A local round trip requires no cloud credentials.

Dispatch Economic dashboard handoff on main with plan first, then publish.
For private source checkout configure DPL_DASHBOARD_READ_TOKEN with read-only
access to the dashboard. Existing curated writer and reader roles are used
separately. No Neon writes or public bucket access are needed.

Registry overlap candidates at data commit
d7199d0fb9338db49331abbf02bd417913b9614a include
world-bank-portugal-gdp-history-2026-12-05 (GDP level, growth and unemployment),
world-bank-wdi-gdp-resilience-2026-11-26, Eurostat quality-of-life
(ilc_di03, ilc_pw01, ilc_pw03), and Eurostat education (edat_lfse_03).
These are candidate overlaps, not evidence of equivalent filters or vintages.
Reconcile exact provider selections and observation values before reuse.

The archived baseline is a curated deployment handoff, not canonical raw
provider evidence. Next migrate release-aware acquisition into this platform,
register missing raw contracts and compare overlapping canonical vintages.
Keep the dashboard refresh running until central refresh produces and
reconciles an accepted new vintage. Neon publication is a later typed
analytical serving step, not a prerequisite for static deployment.
