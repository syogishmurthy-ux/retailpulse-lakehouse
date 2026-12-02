# Defend the project

Answer each question out loud in under 2 minutes, without notes. If you can't, go back to the lesson.

## The 60-second pitch
"RetailPulse is a lakehouse for a 25-store retail chain. It ingests POS sales, supplier shipment updates and a product CDC feed with Auto Loader into bronze, then builds silver with idempotent MERGEs: insert-only for sales so retries never double-count revenue, newest-wins for shipment status, and SCD Type 2 for product prices so every sale joins to the price that was valid at that moment. Gold is a star schema answering daily store revenue, supplier on-time rate and stockout risk. I built it twice: by hand to understand the mechanics, and as a Lakeflow pipeline with expectations and AUTO CDC for production. It deploys with Asset Bundles through GitHub Actions across dev, SIT, pre-prod and prod with approval gates, and the transformation logic is unit-tested on local Spark."

## Design questions
1. Why medallion layers? What would you lose by going straight to gold?
2. Why is the sales MERGE insert-only? What's your delivery guarantee end to end?
3. Walk me through the SCD2 MERGE. Why does each changed row appear twice?
4. How do you handle a sale that arrives two days late?
5. A shipment update says IN_TRANSIT after you already have DELIVERED. What happens?
6. A new column appears in the source. What happens in bronze, silver and gold?
7. Why join fact_sales to dim_product on a time range?
8. Gold is fully rebuilt each run. What changes at 1 billion rows per day?

## Scale and operations
9. Sales volume goes 100×. What breaks first, and how do you fix it?
10. One store sells 40% of all volume and the job is slow. Diagnose it.
11. How would you backfill six months of history without double counting?
12. The job failed halfway through silver. Is it safe to rerun? Why?
13. How do you know data is wrong before the business does?
14. How do you keep the cost of this platform down?

## Process
15. How does code get from your laptop to prod?
16. What's in your test suite and what isn't tested? Why?
17. Why trunk-based development instead of a branch per environment?
18. What would you do differently next time?
