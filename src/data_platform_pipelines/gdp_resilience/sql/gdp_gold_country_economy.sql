-- One row per country/year in the WDI acquisition grid. Units are not mixed.
WITH levels AS (
    SELECT country_iso3, year,
        max(value) FILTER (WHERE indicator = 'NY.GDP.MKTP.CD') AS nominal_gdp_usd,
        max(value) FILTER (WHERE indicator = 'NY.GDP.MKTP.PP.CD') AS gdp_ppp_intl_dollars,
        max(value) FILTER (WHERE indicator = 'NY.GDP.MKTP.KD') AS real_gdp_2015_usd,
        max(value) FILTER (WHERE indicator = 'SP.POP.TOTL') AS population,
        max(value) FILTER (WHERE indicator = 'NV.AGR.TOTL.ZS') AS agriculture_pct_gdp,
        max(value) FILTER (WHERE indicator = 'NV.IND.TOTL.ZS') AS industry_pct_gdp,
        max(value) FILTER (WHERE indicator = 'NV.IND.MANF.ZS') AS manufacturing_pct_gdp,
        max(value) FILTER (WHERE indicator = 'NV.SRV.TOTL.ZS') AS services_pct_gdp,
        count(*) FILTER (WHERE presence = 'observed') AS indicators_observed,
        count(*) FILTER (WHERE presence = 'explicit_null') AS indicators_explicit_null,
        count(*) FILTER (WHERE presence = 'absent') AS indicators_absent,
        max(presence) FILTER (WHERE indicator = 'NY.GDP.MKTP.KD') AS real_gdp_presence,
        max(presence) FILTER (WHERE indicator = 'SP.POP.TOTL') AS population_presence
    FROM wdi_observations
    GROUP BY country_iso3, year
), ratios AS (
    SELECT *,
        CASE WHEN population > 0 THEN nominal_gdp_usd / population END
            AS nominal_gdp_per_capita_usd,
        CASE WHEN population > 0 THEN gdp_ppp_intl_dollars / population END
            AS gdp_ppp_per_capita_intl_dollars,
        CASE WHEN population > 0 THEN real_gdp_2015_usd / population END
            AS real_gdp_per_capita_2015_usd,
        industry_pct_gdp - manufacturing_pct_gdp AS nonmanufacturing_industry_pct_gdp,
        agriculture_pct_gdp + industry_pct_gdp + services_pct_gdp AS sector_sum_pct_gdp
    FROM levels
), concentration AS (
    SELECT *,
        100 - sector_sum_pct_gdp AS unallocated_pct_gdp,
        CASE WHEN sector_sum_pct_gdp > 0 AND agriculture_pct_gdp >= 0
            AND industry_pct_gdp >= 0 AND services_pct_gdp >= 0 THEN
            (pow(agriculture_pct_gdp, 2) + pow(industry_pct_gdp, 2)
             + pow(services_pct_gdp, 2)) / pow(sector_sum_pct_gdp, 2)
        END AS hhi_three_broad_sectors,
        CASE WHEN sector_sum_pct_gdp > 0 AND agriculture_pct_gdp >= 0
            AND nonmanufacturing_industry_pct_gdp >= 0 AND manufacturing_pct_gdp >= 0
            AND services_pct_gdp >= 0 THEN
            (pow(agriculture_pct_gdp, 2) + pow(nonmanufacturing_industry_pct_gdp, 2)
             + pow(manufacturing_pct_gdp, 2) + pow(services_pct_gdp, 2))
             / pow(sector_sum_pct_gdp, 2)
        END AS hhi_four_sectors
    FROM ratios
), history AS (
    SELECT *,
        lag(year) OVER w AS prior_year,
        lag(real_gdp_2015_usd) OVER w AS prior_real,
        lag(real_gdp_per_capita_2015_usd) OVER w AS prior_real_pc
    FROM concentration
    WINDOW w AS (PARTITION BY country_iso3 ORDER BY year)
)
SELECT * EXCLUDE (prior_year, prior_real, prior_real_pc),
    CASE WHEN hhi_three_broad_sectors > 0 THEN 1 / hhi_three_broad_sectors END
        AS effective_three_sectors,
    CASE WHEN hhi_four_sectors > 0 THEN 1 / hhi_four_sectors END AS effective_four_sectors,
    CASE WHEN year = prior_year + 1 AND prior_real > 0 THEN
        100 * (real_gdp_2015_usd / prior_real - 1) END AS real_gdp_yoy_pct,
    CASE WHEN year = prior_year + 1 AND prior_real_pc > 0 THEN
        100 * (real_gdp_per_capita_2015_usd / prior_real_pc - 1)
        END AS real_gdp_per_capita_yoy_pct
FROM history
