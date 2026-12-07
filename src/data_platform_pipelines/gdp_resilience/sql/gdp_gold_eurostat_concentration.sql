-- HHI is meaningful only on a complete, nonnegative reconciled partition.
-- A64 omits U; retain residuals rather than guessing its value.
WITH totals AS (
    SELECT level, geo, year,
        CASE WHEN level = 'a10' THEN 10 ELSE 20 END AS expected_sectors,
        count(*) AS partition_rows,
        count(nominal_gva_million_eur) AS observed_sectors,
        max(total_nominal_gva_million_eur) AS reported_total_gva,
        sum(nominal_gva_million_eur) AS observed_sector_sum,
        min(nominal_gva_million_eur) AS smallest_sector,
        sum(pow(nominal_gva_million_eur, 2)) AS squared_sum
    FROM eurostat_sector_year
    WHERE partition_member
    GROUP BY level, geo, year
), residuals AS (
    SELECT *,
        CASE WHEN observed_sectors = expected_sectors AND reported_total_gva > 0
            THEN 100 * (reported_total_gva - observed_sector_sum) / reported_total_gva
        END AS residual_pct_total
    FROM totals
), quality AS (
    SELECT *,
        coalesce(partition_rows = expected_sectors AND observed_sectors = expected_sectors
            AND reported_total_gva > 0 AND observed_sector_sum > 0 AND smallest_sector >= 0
            AND abs(residual_pct_total) <= 0.5, false) AS complete_partition
    FROM residuals
), concentration AS (
    SELECT * EXCLUDE (smallest_sector, squared_sum),
        CASE WHEN complete_partition THEN
            squared_sum / pow(observed_sector_sum, 2)
        END AS hhi
    FROM quality
)
SELECT *, CASE WHEN hhi > 0 THEN 1 / hhi END AS effective_sectors
FROM concentration
