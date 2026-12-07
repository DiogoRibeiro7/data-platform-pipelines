-- Keep wealth components separately valued; never sum chained asset series.
WITH levels AS (
    SELECT country_iso3, year,
        max(value) FILTER (WHERE indicator = 'NW.TOW.PC') AS real_wealth_pc_chained_2019_usd,
        max(value) FILTER (WHERE indicator = 'NW.PCA.PC') AS produced_capital_pc,
        max(value) FILTER (WHERE indicator = 'NW.HCA.PC') AS human_capital_pc,
        max(value) FILTER (WHERE indicator = 'NW.NCA.TOTL.PC') AS renewable_natural_capital_pc,
        max(value) FILTER (WHERE indicator = 'NW.NCA.SSOI.PC') AS nonrenewable_natural_capital_pc,
        max(value) FILTER (WHERE indicator = 'NW.NFA.PC') AS foreign_assets_pc,
        max(value) FILTER (WHERE indicator = 'NW.NFL.PC') AS foreign_liabilities_pc,
        max(presence) FILTER (WHERE indicator = 'NW.TOW.PC') AS wealth_presence,
        count(*) FILTER (WHERE presence = 'observed') AS indicators_observed,
        count(*) FILTER (WHERE presence = 'explicit_null') AS indicators_explicit_null,
        count(*) FILTER (WHERE presence = 'absent') AS indicators_absent
    FROM cwon_observations
    GROUP BY country_iso3, year
), history AS (
    SELECT *,
        lag(year) OVER w AS prior_year,
        lag(real_wealth_pc_chained_2019_usd) OVER w AS prior_wealth
    FROM levels
    WINDOW w AS (PARTITION BY country_iso3 ORDER BY year)
)
SELECT w.* EXCLUDE (prior_year, prior_wealth),
    'real_chained_2019_usd_per_capita' AS wealth_unit,
    e.real_gdp_per_capita_2015_usd,
    e.real_gdp_per_capita_yoy_pct,
    CASE WHEN w.year = w.prior_year + 1 AND w.prior_wealth > 0 THEN
        100 * (w.real_wealth_pc_chained_2019_usd / w.prior_wealth - 1)
        END AS real_wealth_per_capita_yoy_pct,
    w.country_iso3 = 'BGR' AND w.year = 1996 AS bulgaria_1996_baseline_flag
FROM history w
LEFT JOIN country_economy_year e USING (country_iso3, year)
