# Sample reconciliation report

Made-up data with faults planted on purpose. No client data. Written by `scripts/sample_reconciliation_report.py`.

| Row count check | Rows |
|---|---|
| Legacy store | 5,000 |
| New platform | 5,000 |

The row counts match. The data does not: 190 of 5,025 keys have a problem.

| Label | Keys |
|---|---|
| matched | 4,835 |
| mismatched | 110 |
| missing_in_target | 40 |
| missing_in_source | 25 |
| duplicated | 15 |

| Field | Keys that differ |
|---|---|
| unit_price | 60 |
| unit_of_measure | 30 |
| category | 20 |

| Product | Field | Legacy value | New value |
|---|---|---|---|
| P00004 | unit_price | 69.99 | 70.99 |
| P00005 | unit_price | 713.68 | 714.68 |
| P00079 | unit_of_measure | litre | (empty) |
| P00128 | unit_of_measure | litre | (empty) |
| P00318 | category | dairy | unknown |
| P00389 | category | personal_care | unknown |
