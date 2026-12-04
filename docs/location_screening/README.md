# Location screening with PortWatch (2022-01-01 to 2026-12-03)

English · [中文](README.zh.md)

Which 10 locations should the platform cover? A location is only useful for evaluation if PortWatch shows **real, recognisable traffic disruptions** in it, or if it is a clean **quiet control** with steady traffic. This screening uses PortWatch alone, so it needs no GDELT data.

```bash
.venv/bin/python tools/screen_portwatch.py --start 2022-01-01 --end 2026-12-03
```

- **Candidates**: all 28 PortWatch chokepoints, plus 11 ports chosen for known events or as busy controls.
- **Outputs**: one row per location in [portwatch_2022-01-01_2026-12-03.csv](portwatch_2022-01-01_2026-12-03.csv), and one row per disruption in [episodes_2022-01-01_2026-12-03.csv](episodes_2022-01-01_2026-12-03.csv).
- **Labels for chokepoints** follow the case study: the 3-day mean of daily transits at most 75% of the baseline (same weekday, previous 8 weeks) for at least 3 days.
- **Ports** report daily port calls, which are small and noisy counts, so they use a 7-day mean at most 60% of the baseline for at least 5 days.

## Findings

1. **The data is complete.** Every location covers 99.7–99.8% of the days.
2. **Low traffic makes labels meaningless.**
   - Magellan (median 4 transits a day) gets 43 "disruptions", Bering (median 0) 31, and Balabac, Torres and Ombai about 20 each. At a few ships a day, normal variation crosses the threshold.
   - The Kerch Strait has been near zero for long stretches since 2022, so its 38 episodes are a chronic state rather than separate events.
   - Tsugaru and Bohai dip mostly with winter weather, which has little news signal.
3. **Ports rarely show disruptions.** Only Baltimore stands out: from 2024-03-28 the 7-day mean stayed at 12% of the baseline for 35 days. None of the following crosses the threshold:
   - the 3-day East Coast strike (New York-New Jersey, Savannah);
   - the 2022 Shanghai lockdown, during which port calls barely dropped;
   - the 2024 hurricanes (Houston, Savannah).

   Odessa and Hudaydah sit near zero most of the time.
4. **Slow declines are invisible to this label.** The 2023 Panama drought cut transits gradually over months. The 8-week baseline followed it down, so no disruption was labelled. A year-over-year baseline would be needed to label it.
5. **Strong, varied events where traffic is high**:

| Location | Median transits per day | Disruptions | Notable episodes (start, length, lowest ratio) |
| --- | --- | --- | --- |
| Strait of Hormuz | 86 | 18 | 2025-11-17 (35 d, 0.51); several near-zero episodes in 2026: 2026-03-01 (35 d, 0.00), 2026-07-11 (38 d, 0.10) |
| Bosporus | 94 | 15 | 2022-03-10 (14 d, 0.38) at the start of the war in Ukraine; recurring winter closures |
| Luzon Strait | 77 | 18 | Typhoon-season drops, e.g. 2023-07-24 (13 d, 0.20), 2024-10-23 (26 d, 0.23) |
| Taiwan Strait | 239 | 9 | Short drops of 3 to 6 days (typhoons); the August 2022 drills are not visible |
| Bab el-Mandeb | 40 | 3 | 2023-12-19 (36 d, 0.42), the case study |
| Suez Canal | 46 | 2 | 2024-01-11 (34 d, 0.55), downstream of the Red Sea attacks |
| Baltimore (port) | 5 calls | 1 | 2024-03-28 (35 d, 0.12), the bridge collapse |
| Malacca, Dover | 221, 172 | 0 | Quiet, high traffic: controls for false alarms |

The causes in the last column are what the dates suggest. They still need to be checked against news, which is part of the evaluation, especially for the 2026 Hormuz episodes.

## Recommended 10 locations

| # | Location | PortWatch id | Role |
| --- | --- | --- | --- |
| 1 | Bab el-Mandeb Strait | chokepoint4 | Conflict (case study) |
| 2 | Suez Canal | chokepoint1 | Downstream effect of a conflict |
| 3 | Strait of Hormuz | chokepoint6 | Conflict and security; the most disruptions among busy chokepoints |
| 4 | Bosporus Strait | chokepoint3 | War onset and weather closures |
| 5 | Luzon Strait | chokepoint14 | Typhoons (checked against GDACS) |
| 6 | Taiwan Strait | chokepoint11 | Typhoons and geopolitical tension; the busiest candidate |
| 7 | Baltimore | port103 | Sudden accident, which no news signal should predict (a check that the system does not claim to) |
| 8 | Panama Canal | chokepoint2 | Slow onset (drought), to show the limits of the label; optional |
| 9 | Malacca Strait | chokepoint5 | Quiet control |
| 10 | Dover Strait | chokepoint9 | Quiet control |

Together these give about 65 labelled disruptions of four kinds (conflict, weather, accident, slow onset) and two clean controls. That is enough for precision, recall and lead time by event type, and for a held-out period (2025–2026).

**Excluded**:
- Kerch: a chronic war state, not separate events.
- Low-traffic straits: noise.
- The other ports: no detectable disruption, or no traffic at all.
- Cape of Good Hope: traffic *rose* during the Red Sea crisis, and the label only detects drops.

**Open questions for the team**
- Keep Panama, and add a year-over-year label for slow declines? Or replace it with the Korea Strait (typhoons)?
- For each location, the gazetteer (FeatureIDs) still has to be built from the GDELT data once the full history is in HDFS.

## Decision (2026-12-04)

The team adopted the recommended 10. They are defined in [common/locations.yaml](../../common/locations.yaml). Bab el-Mandeb and Suez are carried over from the case study unchanged. The other 8 have provisional coordinates, radii and region boxes, and empty FeatureID lists until the gazetteer is built from the full history. Baltimore uses the port labelling settings (7-day mean, at most 60% of the baseline, at least 5 days).

**Evaluation caveat (screening vs. held-out test).** Because location selection inspected 2022–2026 PortWatch episodes across the full window to ensure disruption diversity (conflict, weather, accident, slow onset, and quiet controls), in-sample recall numbers across 2022–2024 reflect the chosen benchmark composition rather than a blind geographic sample. All rule/threshold tuning and gazetteer FeatureID expansion are therefore restricted to pre-2025 history, reserving 2025–2026 strictly for out-of-time evaluation.

## Gazetteer review (2026-12-04)

`tools/find_feature_ids.py` was run on the full canonical layer. Its output is kept in [feature_ids_2022-01-01_2026-12-03.txt](feature_ids_2022-01-01_2026-12-03.txt). The resulting changes in `common/locations.yaml`:

| Location | Change | Why |
| --- | --- | --- |
| Hormuz | + Gulf of Oman (Iran and Oman geocodes), Sirik, Jask, Fujairah | The approaches where tankers are seized or attacked, outside the 70 km circle. Dubai (42,612 events) stays out |
| Bosporus | Circle moved onto the "Bosphorus" geocode, 2 km; + that geocode | A 25 km circle took in the Istanbul city geocode: 31,992 events of city news against 471 for the strait |
| Luzon | + Bashi Channel (two geocodes), Batanes province, Balintang Channel | Batanes is a province-level geocode, so the circle cannot match it |
| Taiwan Strait | Radius 120 → 80 km; + "Taiwan Strait (general)", Kinmen | The inland cities of western Taiwan were inside. Kinmen (coast-guard incidents) is outside |
| Baltimore | Centre on the port, radius 25 → 10 km; + Patapsco River | Keeps the city geocode, where most port news lands. Drops the county, universities and suburbs |
| Panama | Circle moved onto the "Panama Canal" geocode, 10 km; + Miraflores Locks | Panama City (3,159 events of national news) outnumbered the canal (1,463) |
| Malacca | Radius 60 → 50 km | Excludes Puchong, a Kuala Lumpur suburb |
| Dover | No change | A quiet control; Dover and Folkestone are port towns |

The place counts confirm finding 1 of the case study: the named feature often carries the signal ("Taiwan Strait (general)": 5,954 events; "Gulf of Oman": 6,827).

**To finish (protocol)**
- **Rerun on pre-2025 data.** This review counted 2022–2026 geocodes. No disruption or alert information was used, only how often each place appears, but the protocol above reserves 2025–2026. Rerun with `--end 2024-12-31` and confirm the chosen FeatureIDs rank the same.
- **Look for the straits' own names.** No geocode named "Strait of Hormuz", "English Channel" or "Strait of Malacca" appeared, probably crowded out by cities. `--pattern` lists such names worldwide.

```bash
SPARK_EXECUTORS=8 SPARK_EXECUTOR_CORES=4 dataproc/submit.sh tools/find_feature_ids.py --config live/config_live.yaml \
  --events hdfs:///user/$USER/gdelt-risk/canonical/gdelt_events --start 2022-01-01 --end 2024-12-31 \
  --pattern "hormuz|persian gulf|arabian gulf|gulf of oman|bosphorus|bosporus|marmara|bashi|luzon strait|taiwan strait|kinmen|patapsco|key bridge|chesapeake|panama canal|gatun|miraflores|malacca|english channel|strait of dover" \
  2>/dev/null > ~/feature_ids_pre2025.txt
```
