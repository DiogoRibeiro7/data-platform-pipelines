-- Fixed EU-27 research geography set, including the published EU aggregate.
-- A10 and A64 are distinct classification levels; C is nested within B-E.
WITH gva AS (
    SELECT 'a10' AS level, * FROM nama_10_a10
    UNION ALL
    SELECT 'a64' AS level, * FROM nama_10_a64
), employment AS (
    SELECT 'a10' AS level, * FROM nama_10_a10_e
    UNION ALL
    SELECT 'a64' AS level, * FROM nama_10_a64_e
), selected AS (
    SELECT level, geo, year, nace_r2 AS sector,
        max(value) FILTER (WHERE unit_code = 'CP_MEUR') AS nominal_gva_million_eur,
        max(value) FILTER (WHERE unit_code = 'CLV20_MEUR') AS real_gva_clv2020_million_eur,
        max(presence) FILTER (WHERE unit_code = 'CP_MEUR') AS nominal_presence,
        max(presence) FILTER (WHERE unit_code = 'CLV20_MEUR') AS real_presence,
        coalesce(max(status_flag) FILTER (WHERE unit_code = 'CP_MEUR'), '') AS nominal_flag,
        coalesce(max(status_flag) FILTER (WHERE unit_code = 'CLV20_MEUR'), '') AS real_flag
    FROM gva
    WHERE frequency = 'A' AND na_item = 'B1G'
        AND unit_code IN ('CP_MEUR', 'CLV20_MEUR')
        AND geo IN ('EU27_2020','AT','BE','BG','HR','CY','CZ','DK','EE','FI','FR',
                    'DE','EL','HU','IE','IT','LV','LT','LU','MT','NL','PL','PT',
                    'RO','SK','SI','ES','SE')
        AND ((level = 'a10' AND nace_r2 IN (
                'TOTAL','A','B-E','C','F','G-I','J','K','L','M_N','O-Q','R-U'))
            OR (level = 'a64' AND nace_r2 IN (
                'TOTAL','A','B','C','D','E','F','G','H','I','J','J61','K','L','M',
                'N','O','P','Q','Q86','Q87_Q88','R','S','T')))
    GROUP BY level, geo, year, nace_r2
), denominators AS (
    SELECT *,
        max(nominal_gva_million_eur) FILTER (WHERE sector = 'TOTAL') OVER (
            PARTITION BY level, geo, year
        ) AS total_nominal_gva_million_eur
    FROM selected
), joined AS (
    SELECT d.*,
        CASE WHEN d.level = 'a10' THEN d.sector NOT IN ('TOTAL','C')
             ELSE d.sector NOT IN ('TOTAL','J61','Q86','Q87_Q88')
        END AS partition_member,
        e.value AS hours_thousand,
        coalesce(e.presence, 'absent') AS hours_presence,
        coalesce(e.status_flag, '') AS hours_flag
    FROM denominators d
    LEFT JOIN employment e ON d.level = e.level AND d.geo = e.geo AND d.year = e.year
        AND d.sector = e.nace_r2 AND e.frequency = 'A'
        AND e.unit_code = 'THS_HW' AND e.na_item = 'EMP_DC'
), ratios AS (
    SELECT *,
        CASE WHEN total_nominal_gva_million_eur > 0 THEN
            100 * nominal_gva_million_eur / total_nominal_gva_million_eur
        END AS gva_share_pct,
        CASE WHEN hours_thousand > 0 THEN
            1000 * real_gva_clv2020_million_eur / hours_thousand
        END AS real_gva_per_hour_eur
    FROM joined
), history AS (
    SELECT *,
        lag(year) OVER w AS prior_year,
        lag(real_gva_clv2020_million_eur) OVER w AS prior_real,
        lag(real_gva_per_hour_eur) OVER w AS prior_productivity
    FROM ratios
    WINDOW w AS (PARTITION BY level, geo, sector ORDER BY year)
)
SELECT * EXCLUDE (prior_year, prior_real, prior_productivity),
    CASE WHEN year = prior_year + 1 AND prior_real > 0 THEN
        100 * (real_gva_clv2020_million_eur / prior_real - 1)
        END AS real_gva_yoy_pct,
    CASE WHEN year = prior_year + 1 AND prior_productivity > 0 THEN
        100 * (real_gva_per_hour_eur / prior_productivity - 1)
        END AS productivity_yoy_pct
FROM history
