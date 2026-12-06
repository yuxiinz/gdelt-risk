# Red Sea Case Study: Results and Findings

English · [中文](findings_red_sea.zh.md)

The question: **does the GDELT risk score rise before PortWatch traffic falls?** The study covers one location, the Bab el-Mandeb Strait, with the Suez Canal as a control, from 2023-08-01 to 2024-03-31. To reproduce, see the [README](../README.md#case-study-results-offline).

![Bab el-Mandeb](../slice_red_sea/figures/bab_el_mandeb.png)

## Data

| Item | Value |
| --- | --- |
| GDELT | 2023-08-01 to 2024-03-31, English and translated feeds; 48.8M events; 21 of the 15-minute batches are missing |
| Regional candidate events (filtered only by bounding box and place name, any CAMEO category) | 4.17M, about 500 MB including their mentions |
| PortWatch | Daily transits `n_total` for `chokepoint4` (Bab el-Mandeb) and `chokepoint1` (Suez) |
| Disruptions | Bab el-Mandeb from **2023-12-19** (down to 42% of baseline); Suez from **2024-01-11** |

## Results (rules v2, incident-weighted score)

| Location match | Alerts | False alarms in the quiet period (before Oct 7) | 14-day window: closest / earliest lead | 30-day window: earliest lead |
| --- | --- | --- | --- | --- |
| circle: 50 km radius, city-level geocodes | 13 | **0** | 0.4 / 13.3 days | **21.6 days** (Nov 27) |
| **gazetteer: 50 km radius + named sea areas (primary)** | 17 | 4 | 3.2 / 8.5 days | 28.8 days; first signs from Oct 18 |
| region: bounding box, city-level geocodes | 14 | 1 | 3.3 / 5.6 days | 28.5 days |
| region + country: box + country-level Yemen / Djibouti | 17 | 1 | 3.3 / 8.1 days | 28.9 days |
| Suez circle (control) | 16 | 8 | 10.2 / 10.2 days | 25.2 days |

**Correction (2026-12-03):** the first download kept only events inside 32–52°E, but the 90 km Suez circle reaches 31.4°E, so Suez-circle events in towns such as Zagazig were missing (found when the cluster run, which reads the full archive, disagreed with the reference). The box is now 31–52°E and checked automatically, and the slice was downloaded again: Suez circle gained 158 events and one quiet-period false alarm fewer (9 → 8); lead times are unchanged. The Bab el-Mandeb results are identical.

The full comparison of the three signals (incident-weighted, event-weighted, plain article count) across all location matches is written to `slice_red_sea/data/results/summary.csv` when the pipeline runs.

**Conclusion: the signal does lead the traffic drop, but matching news to locations needs a gazetteer.** The 50 km radius alone gives the cleanest result: no false alarms in the quiet period and a 21.6-day lead. It misses most of the crisis coverage, though. Adding named sea areas gives earlier warnings at the cost of more false alarms.

## Findings

1. **Locations need a FeatureID gazetteer, not just a radius.**
   - GDELT geocodes most Red Sea coverage as `Red Sea, Djibouti (general)` (FeatureID `-2037160`, at 19.0N 39.5E), about 800 km from the strait.
   - This geocode accounts for 54% of events in the region match. Its monthly count goes 119, 87, 516, 945, 5,446 from August to December: it carries the crisis signal.
   - The 50 km radius misses it entirely.
2. **Generic geocodes are ambiguous.**
   - The same geocode is also used for unrelated news, such as Sudan's civil war and shark attacks on Egypt's Red Sea coast. All four quiet-period false alarms of the gazetteer match come from it.
   - Those false alarms sit at a long-run level of about 85%, while the real warnings from Oct 18 onward are at 93% to 100%.
   - A candidate rule, "z ≥ 3 and long-run level ≥ 90%", removes every quiet-period false alarm and keeps the lead times. It was tuned on this one case, so it **must be validated on a held-out period in the full backtest before it is used**.
3. **Bounding boxes pull in unrelated conflicts**, such as the civil war in Ethiopia's Amhara and Tigray regions.
4. **Anniversary coverage cannot be removed by date filtering.** Suez's false alarms in early October 2023 come from retrospectives on the 50th anniversary of the 1973 war. GDELT dates them to the day of publication, so they can only be recognised from the text (GKG themes or titles).
5. **z and the long-run level measure different things.** z measures a sudden change relative to the last four weeks, which is what should trigger alerts. The long-run level measures how high risk is; it stays high while risk persists, so it belongs on the dashboard.
6. **A 14-day matching window is too short.** Several of the cleanest circle alerts came 15 to 22 days before traffic fell, outside the window. Results are therefore reported for both a 14-day and a 30-day window.
7. **Non-local causes reach downstream locations through the coverage.** Suez's peak on Dec 18 comes from reports on the Red Sea attacks that mention the Suez Canal, 25 days before Suez traffic fell.
8. **Traffic labels are only good for onsets.** After about five weeks the traffic baseline absorbs the new low level, and the disruption is declared "over" on Jan 23.
9. **English alone is enough for this case, so the live path can skip the translated feed's lag.** Translated articles carry about 25% of Bab el-Mandeb's and 50% of Suez's relevant events. Scored from the English stream only, the incident signal keeps its lead times (Bab circle 21.6 days, gazetteer 28.9 vs 28.8 days) and Bab el-Mandeb's quiet-period false alarms change by at most one (gazetteer 4 → 5). Suez's region match even loses false alarms (9 → 5), likely because the 1973-war retrospectives came largely through the Arabic press. The Red Sea crisis was heavily covered in English, so this needs checking per location in the full backtest (e.g. Shanghai, Odesa, Panama).

## Spot check

50 events from the region match were sampled, weighted by number of mentions, and recorded in `slice_red_sea/spotcheck_sample.csv`. Judgements are based only on the URL, the actors and the geocode; the articles were not opened.

| Related to shipping risk in the strait | Yes | Partly (e.g. strikes on the Houthis) | No | Unclear |
| --- | --- | --- | --- | --- |
| Count | 23 | 8 | 11 | 8 |

## Full evaluation of the case study (2026-12-04)

The backtest evaluation (`common/evaluation.py`, [design.md](design.md), section 2) was run on the case study. It counts every disruption and classifies every alert, against a random-alert baseline with the same number of alerts. On the first disruption it reproduces the lead times above (Bab el-Mandeb: circle 21.6 days, gazetteer 28.8; Suez 25.2). There are three disruptions in the period: Bab el-Mandeb 2023-12-19, Suez 2024-01-11 and 2024-03-04. All three were warned under every location match.

Incident signal, 30-day window:

| Location, match | Rule | Alerts | Warning precision (random) | Impact precision | False alarms / 30 days |
| --- | --- | --- | --- | --- | --- |
| Bab el-Mandeb, circle | z ≥ 3 | 13 | **0.54** (0.14) | 0.69 | 0.56 |
| Bab el-Mandeb, gazetteer | z ≥ 3 | 17 | 0.35 (0.15) | 0.47 | 1.25 |
| Bab el-Mandeb, gazetteer | z ≥ 3 and level ≥ 90 | 14 | 0.43 (0.14) | 0.57 | 0.83 |
| Suez, gazetteer | z ≥ 3 | 15 | 0.27 (0.28) | 0.33 | 1.39 |
| Both, gazetteer (pooled) | z ≥ 3 | 32 | 0.31 (0.21) | 0.41 | 1.32 |
| Both, gazetteer (pooled) | z ≥ 3 and level ≥ 90 | 28 | 0.36 (0.21) | 0.46 | 1.04 |
| Baseline: article count, gazetteer (pooled) | z ≥ 3 | 40 | 0.30 (0.21) | 0.43 | 1.60 |

**Notes**
- **Recall says little here.** There are only three disruptions, and 30 or more alerts. Random alerts warn of 87–98% of the disruptions just as often, so **precision against the random baseline** is the measure to read.
- **Bab el-Mandeb's alerts carry real information**: 54% of the circle's alerts preceded the traffic drop, against 14% at random (3.8 times).
- **Suez's do not**: its precision equals chance. Its alerts follow the Red Sea attacks rather than anything at the canal itself (finding 7).
- **The incident weighting barely beats a plain article count** when pooled (0.31 against 0.30), though it raises fewer false alarms (1.32 against 1.60 per 30 days).
- **The candidate rule** (z ≥ 3 and long-run level ≥ 90%) keeps every warning and cuts false alarms by a fifth. It was designed on this case, so only the 2025–2026 test split of the full backtest can confirm it.
- No GDACS hazard falls near either location in the period, so event precision equals impact precision here.

## Rule versions

| Version | Changes | Why |
| --- | --- | --- |
| v0 | The design document's original rules | — |
| v1 | Actor pair added to the incident key; alert hysteresis; 14- and 30-day windows; long-run level added; event-date filter | The case study showed flattened peaks, repeated alerts, a window that was too short, and z falling back while risk persisted |
| v2 | Global volume normalised by the median of the previous 28 days; incident weight taken from the first event; 30-day limits for URL de-duplication and the event registry; inputs limited to batches inside the period | So that the live path reaches exactly the same results as batch (see [design.md](design.md), section 2) |

v2 barely changes the results: the 50 km radius still warns 21.6 days ahead with no false alarms in the quiet period.
