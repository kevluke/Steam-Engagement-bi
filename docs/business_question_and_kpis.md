# Business Question, Heilmeier Test, KPI Tree & Verified Findings

## 1. Business Question (Day 4 Template)

> *"To help an **indie/AA PC game publisher** decide **which genres, price tiers, and launch strategies maximize long-term player retention**, we measure **monthly average & peak concurrent players, 12–24 month post-launch retention, and weighted positive review rate** by **genre group, price tier, release cohort, and catalog status** over **Jul 2012 – Sep 2025**, using **SteamCharts monthly player activity** and the **Steam Games Store catalog**."*

---

## 2. The Heilmeier Catechism (7-Sentence Proposal Check)

1. **What are we trying to do?** Build an audited, reproducible BI platform that joins 13 years of monthly Steam concurrent player data with the Steam Store catalog to reveal which genres and price tiers sustain long-term engagement.
2. **How is it done today, and what are the limits?** Small publishers rely on anecdotal Steam store browsing or single-month top-seller snapshots, missing long-term retention decay and silently ignoring delisted titles.
3. **What is new in our approach?** We enforce a Medallion pipeline with explicit Quarantine rules, 100% row-count and metric reconciliation, semi-additive DAX concurrency measures, and post-launch cohort curves (`months_since_release`).
4. **Who cares and what difference does it make?** Portfolio managers and indie/AA publishers deciding greenlight budgets, pricing (`$0` F2P vs. `$10–$29.99` Mid-Tier vs. `$30–$59.99` Premium), and post-launch DLC/sale cadence.
5. **What are the risks?** Delisted games failing catalog joins (mitigated via `LEFT JOIN` + `-1` Unknown members), semi-additive double-counting across months (mitigated in DAX via `AVERAGEX` over months), and catalog price snapshots reflecting current rather than launch prices (documented explicitly in Governance).
6. **How much does it cost and how long does it take?** Zero cloud spend; DuckDB processes 572 MB of raw CSV into a 6.5 MB Gold Star Schema in **8.4 seconds** on a standard laptop.
7. **How do we check for success?** All 9 automated `pytest` assertions pass (`bronze = quarantine + duplicates + silver`, exact Silver-to-Gold reconciliation, zero orphan foreign keys) and Power BI KPI cards reconcile 100% against DuckDB Gold benchmarks.

---

## 3. KPI Driver Tree (Day 1 Task 5.6)

```mermaid
flowchart TD
    Top["Outcome KPI:<br/>Sustained Monthly Concurrent Player Base<br/>(Avg Monthly Concurrent Players)"]
    Top --> D1["Driver 1: Acquisition & Scale<br/>• Active Tracked Games (6,724)<br/>• Max Single-Game Peak (3.24M)<br/>• Avg Players per Active Game"]
    Top --> D2["Driver 2: Retention & Lifecycle<br/>• Month-1 / Month-12 / Month-24 Retention %<br/>• YoY Player Growth %<br/>• Major Sale Month Lift"]
    Top --> D3["Driver 3: Commercial Mix & Quality<br/>• Free-to-Play vs. Paid Player Share %<br/>• Weighted Positive Review % (87.29%)<br/>• Catalog Matched Coverage % (94.50%)"]
```

---

## 4. Formal KPI Definition Cards

| Field | KPI 1: Avg Monthly Concurrent Players | KPI 2: 12-Month Retention Ratio % | KPI 3: Weighted Positive Review % | KPI 4: Pipeline Pass Rate % |
|---|---|---|---|---|
| **Business Owner** | Head of Publishing | Live-Ops / Product Lead | QA & Community Lead | Data / Analytics Engineer |
| **Exact Formula** | `AVERAGEX(VALUES(dim_date[date_key]), SUM(fact[avg_players]))` | `DIVIDE(SUM(avg_players at M12), SUM(avg_players at M0))` | `DIVIDE(SUM(dim_game[positive_reviews]), SUM(dim_game[total_reviews]))` | `DIVIDE(Silver Rows, Bronze Rows)` |
| **Granularity** | Monthly (semi-additive safe across years) | Release cohorts (2018–2023) at `months_since_release = 12` | Matched catalog titles (`catalog_status = Matched`) | Per batch run (from `data_quality_report`) |
| **Comparison / Target** | Prior Year (`SAMEPERIODLASTYEAR`) | Across Price Tiers (F2P vs. Mid-Tier vs. Premium) | Benchmark ≥ 80% ("Very Positive" Steam threshold) | Target ≥ 99% on SteamCharts; 0 reconciliation delta |
| **Why Not Naive AVG?** | Summing `avg_players` over 12 months inflates concurrent headcount 12× | Averaging game-level % lets tiny 5-player games distort cohort behavior | Averaging per-game % treats a 10-review game equally to a 5M-review game | Prevents silent row drops from hiding ingestion failures |

---

## 5. Analytics Maturity Ladder (Applied to This Project)

| Rung | Question Answered | Concrete Implementation in This Project |
|---|---|---|
| **1. Descriptive** | *What happened?* | Monthly concurrent player trend (2012–2025), 2025 avg concurrent base (`3.55M`), top games & genre rankings. |
| **2. Diagnostic** | *Why did it happen?* | Drill-down by price tier, genre group, release cohort, and post-launch decay curve (`months_since_release`) showing why F2P grows in Month 1 while Premium drops faster before rebounding during seasonal sales. |
| **3. Predictive** *(Future / Could)* | *What will happen next?* | Time-series forecasting or Month-12 retention prediction from Month-0 launch velocity, price tier, and early review ratio (scoped as *Could* under MoSCoW). |
| **4. Prescriptive** | *What should we do?* | Publisher action rules: choose **Mid-Tier (`$10–$29.99`)** for resilient paid Month-1 retention (~84% vs. ~57% for Premium) and schedule major content updates/discounts around Months 7–12 to trigger the observed Year-1 rebound. |

---

## 6. Key Verified Business Insights (From Gold Layer)

1. **Sustained Post-COVID Market Plateau:** Tracked concurrent Steam players grew from `<0.5M` in 2012 to **`3.55M` average concurrent players/month in both 2024 (`3,550,660`) and 2025 (`3,549,495`)**, proving the COVID boom established a durable new baseline rather than collapsing back to 2019 levels.
2. **Free-to-Play Leads Volume; Budget (`$0.01–$9.99`) Leads Paid Volume While Mid-Tier Leads Paid Retention:** In 2024–2025, Free-to-Play leads at **`1.81M`** avg concurrent players/month (powered by *Counter-Strike 2* at `981K` and *PUBG* at `309K`). Among paid tiers, **Budget (`$0.01–$9.99`)** leads concurrent volume at **`0.92M`** (boosted by evergreen discounted classics and titles like *Wallpaper Engine* and *Stardew Valley*), followed by **Mid-Tier (`$10–$29.99`)** at **`0.51M`** and **Premium (`$30–$59.99`)** at **`0.28M`**.
3. **Distinct Post-Launch Retention Curves (2018–2023 Cohorts):**
   - **Free-to-Play (`$0`)** expands to **~126% of launch month in Month 1** (viral zero-friction onboarding) and retains **~55% at Month 12**.
   - **Mid-Tier (`$10–$29.99`)** holds **~84% in Month 1** and stabilizes near **~36–41% at Months 12–24**—outperforming Premium's steep Month-1 drop (**~57%**).
   - **Premium (`$30–$59.99`)** dips to **~28% by Month 7** before rebounding to **~40–51% in Months 12–18**, consistent with major Steam seasonal discounts and DLC expansions.
4. **Action & Shooters Dominate Volume; Indie Leads Review Quality:** Action & Shooters account for **`2.62M`** avg concurrent players/month in 2024–2025 (`85.9%` weighted positive reviews), while **Indie & Free-to-Play** (`0.22M`) achieves the highest weighted review quality at **`93.4%`**. Overall weighted positive review rate across matched tracked titles is **`87.29%`**.
