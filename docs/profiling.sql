-- Profiling queries behind the Gold design (docs/design.md, "Profiling results").
--
-- Read-only. Run them in the Databricks SQL editor after new data arrives, to check
-- that the assumptions of the design still hold. The numbers in the comments are the
-- results of 2026-11-15.

USE adventureworks.silver;


-- 1. Date ranges of sales and targets
--    2026-11-15: sales 2017-07-01 to 2020-05-31, targets 2017-07-01 to 2021-12-01
--    Used by: dim_date range, G6 (months without sales data), G7 (YoY)
SELECT 'sales' AS source, min(OrderDate) AS first_day, max(OrderDate) AS last_day FROM sales
UNION ALL
SELECT 'targets', min(TargetMonth), max(TargetMonth) FROM targets;


-- 2. How many-to-many is the salesperson-region bridge?
--    2026-11-15: regions per salesperson max 10, avg 2.2; salespeople per region max 5, avg 3.9
--    Used by: G4 (no totals across salespeople)
SELECT 'regions per salesperson' AS measure, max(n) AS max_n, round(avg(n), 1) AS avg_n
FROM (SELECT EmployeeKey, count(*) AS n FROM salespersonregion GROUP BY EmployeeKey)
UNION ALL
SELECT 'salespeople per region', max(n), round(avg(n), 1)
FROM (SELECT SalesTerritoryKey, count(*) AS n FROM salespersonregion GROUP BY SalesTerritoryKey);


-- 3. Is the salesperson of a sale assigned to the sale's region?
--    2026-11-15: 19,169 of 57,851 order lines (33%) are not
--    Used by: G5 (bridge for coverage only, no data quality rule on assignments)
SELECT count(*) AS sales_lines,
       count_if(spr.EmployeeKey IS NULL) AS lines_outside_assigned_regions
FROM sales s
LEFT JOIN salespersonregion spr
  ON spr.EmployeeKey = s.EmployeeKey AND spr.SalesTerritoryKey = s.SalesTerritoryKey;


-- 4. Who has targets, who has own sales (by job title)
--    2026-11-15: all 18 have targets; all except the Director of Sales have own sales
--    Used by: G3 (what a target covers)
SELECT sp.Title,
       count(*)                            AS salespeople,
       count_if(t.EmployeeID IS NOT NULL)  AS with_targets,
       count_if(s.EmployeeKey IS NOT NULL) AS with_own_sales
FROM salesperson sp
LEFT JOIN (SELECT DISTINCT EmployeeID FROM targets) t ON t.EmployeeID = sp.EmployeeID
LEFT JOIN (SELECT DISTINCT EmployeeKey FROM sales) s  ON s.EmployeeKey = sp.EmployeeKey
GROUP BY sp.Title
ORDER BY sp.Title;


-- 5. Does each order have one date, reseller, salesperson and region?
--    2026-11-15: 0 orders with conflicts
--    Used by: the Orders and Average order value KPIs
SELECT count(*) AS orders_with_conflicting_header
FROM (
  SELECT SalesOrderNumber FROM sales GROUP BY SalesOrderNumber
  HAVING count(DISTINCT OrderDate) > 1 OR count(DISTINCT ResellerKey) > 1
      OR count(DISTINCT EmployeeKey) > 1 OR count(DISTINCT SalesTerritoryKey) > 1
);


-- 6. Does the country of the sale's region match the reseller's country?
--    2026-11-15: 0 differences
--    Used by: keeping dim_region and the reseller geography as separate, non-conflicting dimensions
SELECT count(*) AS sales_lines,
       count_if(r.Country_Region <> g.Country) AS lines_country_differs
FROM sales s
JOIN reseller r ON r.ResellerKey = s.ResellerKey
JOIN region   g ON g.SalesTerritoryKey = s.SalesTerritoryKey;


-- 7. Per salesperson, July 2017 to May 2020: which sales match the target?
--    Own sales or sales of the regions assigned to the salesperson?
--    2026-11-15: covered region sales / target is 0.98 to 1.25 for 14 of 18 salespeople;
--    own sales / target is 0.02 to 1.55 (full table in docs/design.md)
--    Used by: G3 (targets are compared with covered region sales), G4 (targets overlap)
WITH tgt AS (
  SELECT sp.EmployeeKey, sum(t.Target) AS target
  FROM targets t JOIN salesperson sp ON sp.EmployeeID = t.EmployeeID
  WHERE t.TargetMonth <= DATE'2020-05-01'
  GROUP BY sp.EmployeeKey
),
own AS (
  SELECT EmployeeKey, sum(Sales) AS own_sales FROM sales GROUP BY EmployeeKey
),
reg AS (
  SELECT spr.EmployeeKey, sum(s.Sales) AS region_sales
  FROM salespersonregion spr JOIN sales s ON s.SalesTerritoryKey = spr.SalesTerritoryKey
  GROUP BY spr.EmployeeKey
)
SELECT sp.Title, sp.Salesperson,
       round(tgt.target) AS target,
       round(own.own_sales) AS own_sales,
       round(reg.region_sales) AS region_sales,
       round(own.own_sales / tgt.target, 2)   AS own_vs_target,
       round(reg.region_sales / tgt.target, 2) AS region_vs_target
FROM salesperson sp
LEFT JOIN tgt ON tgt.EmployeeKey = sp.EmployeeKey
LEFT JOIN own ON own.EmployeeKey = sp.EmployeeKey
LEFT JOIN reg ON reg.EmployeeKey = sp.EmployeeKey
ORDER BY sp.Title, sp.Salesperson;


-- 8. Does the Director of Sales cover the whole company?
--    2026-11-15: total sales 77,548,570; 10 regions; the Director covers 10
--    Used by: G4 (the Director's row is the company view). Also a Gold data quality check.
SELECT
  (SELECT round(sum(Sales)) FROM sales) AS total_sales,
  (SELECT count(*) FROM region)         AS all_regions,
  (SELECT count(*)
   FROM salespersonregion spr
   JOIN salesperson sp ON sp.EmployeeKey = spr.EmployeeKey
   WHERE sp.Title = 'Director of Sales') AS director_regions;


-- 9. Until when does each salesperson have targets?
--    2026-11-15: 2021-06-01 for 9 salespeople, 2021-12-01 for 9
--    Used by: dim_date range, G6
SELECT last_target_month, count(*) AS salespeople
FROM (SELECT EmployeeID, max(TargetMonth) AS last_target_month FROM targets GROUP BY EmployeeID)
GROUP BY last_target_month
ORDER BY last_target_month;
