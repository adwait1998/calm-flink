# Judge spot check (Phase 2 acceptance)

Run `p2-20261120-134203`: WSD_94's first 80%, static TimesFM, judge Claude Haiku 5.5 with prompt v1.
Twenty of the 1,237 verdicts, sampled 10 KEEP / 10 REMOVE (seed 7, `scripts\judge-spotcheck.cmd`),
each plotted with 80 points either side; the grey band is what the judge saw (±25), the green band the
forecast's IQR band, the cross the forecast. Reviewed by Claude (Opus 5.5) on 2026-11-20 by looking at
each plot and the judge's reasoning, using the paper's definitions: KEEP = the point belongs to a
sustained change in the pattern, REMOVE = a transient, one-off event. A second reviewer is welcome: the
plots are below.

## Result: 13 of 20 agree

| Verdicts | Agree |
|---|---|
| KEEP (10) | **10** |
| REMOVE (10) | **3** |
| All (20) | **13 (65%)** |

The sample is stratified, not proportional: the run had 878 KEEP and 359 REMOVE. Weighting the two
rates by those counts gives about 80% agreement over all 1,237 verdicts, but with ten points per
class that is a rough figure (the REMOVE rate alone could plausibly be anywhere from about 10% to 60%).

**Every KEEP is right.** They sit in the series' long trends and level shifts, where the static model's
forecast lags the data.

**Seven of ten REMOVEs are wrong, all the same way.** The level had already moved before the 25-point
window, so the points before and after the outlier look alike, and the judge reads "values return to the
behaviour before it" as REMOVE. But the flagged value is ordinary for its neighbours; what is off is the
forecast, which sits far from all of them (#5, #6, #12, #13, #16, #17, #19). These are exactly the points
a stale model should learn from, and REMOVE would replace them with that stale forecast (e.g. 535 → 1,586
in #12). The prompt gives the forecast and band, but nothing tells the judge that a forecast far from every
surrounding value means the model, not the point, is wrong.

The three right REMOVEs are genuine excursions that return (#7, #8, #18). Even there the replacement value
is the stale forecast (#18: a dip to 832 in a ~1,000 level would be replaced by 1,556), which matters for
Phase 3's cleaned stream.

## What to do about it

- It is a prompt problem, so it is cheap to test: a v2 that says how far the forecast is from the
  surrounding values, and defines REMOVE as "differs from its neighbours, which then carry on as before",
  re-run over the same 1,237 points (about $0.26 with an empty cache; v2 gets its own cache keys, so v1's
  verdicts stay replayable).
- Changing the prompt is tuning and changes the replication, so v1 stays through Phases 3 and 4 and v2 is
  the candidate for Phase 5's extension (D-25).

## The 20 verdicts

| # | Series @ ts | Judge | Conf. | My call | Agree | Why |
|---|---|---|---|---|---|---|
| 1 | WSD_94 @ 1346 | KEEP | 0.85 | KEEP | yes | inside a long down-trend (2,000 → 600); the forecast is still at the old level |
| 2 | WSD_94 @ 1371 | KEEP | 0.80 | KEEP | yes | same down-trend |
| 3 | WSD_94 @ 1393 | KEEP | 0.85 | KEEP | yes | same down-trend |
| 4 | WSD_94 @ 1879 | KEEP | 0.80 | KEEP | yes | ramp from ~1,000 to ~1,900; the point is part of the new level |
| 5 | WSD_94 @ 1890 | REMOVE | 0.80 | KEEP | **no** | 11 points later in the same new level as #4; the shift predates the ±25 window, so before and after look alike and the judge calls it REMOVE. Replacing it would write the stale forecast (~1,150) into a ~1,750 regime |
| 6 | WSD_94 @ 1900 | REMOVE | 0.80 | KEEP | **no** | same as #5 |
| 7 | WSD_94 @ 2112 | REMOVE | 0.85 | REMOVE | yes | a noise excursion in a ~1,900 level that returns at once |
| 8 | WSD_94 @ 2557 | REMOVE | 0.85 | REMOVE | yes | a spike in a noisy ~2,180 level |
| 9 | WSD_94 @ 4569 | KEEP | 0.80 | KEEP | yes | ramp from ~400 to ~1,000 |
| 10 | WSD_94 @ 5681 | KEEP | 0.85 | KEEP | yes | down-trend 1,700 → 550 |
| 11 | WSD_94 @ 5716 | KEEP | 0.80 | KEEP | yes | same down-trend |
| 12 | WSD_94 @ 5759 | REMOVE | 0.60 | KEEP | **no** | still in that down-trend (~550, forecast 1,586); the judge itself was unsure (0.60) |
| 13 | WSD_94 @ 6831 | REMOVE | 0.80 | KEEP (borderline) | **no** | a level drifting up from ~1,950 to ~2,050; the point is ordinary for it, the forecast (~1,700) is below all neighbours |
| 14 | WSD_94 @ 7164 | KEEP | 0.80 | KEEP | yes | down-trend |
| 15 | WSD_94 @ 11439 | KEEP | 0.80 | KEEP | yes | down-trend 1,700 → 550 |
| 16 | WSD_94 @ 12615 | REMOVE | 0.80 | KEEP | **no** | ordinary value in a ~1,860 level the forecast (1,590) has not caught up with |
| 17 | WSD_94 @ 12629 | REMOVE | 0.85 | KEEP | **no** | same level as #16; the value (1,826) is close to the local mean |
| 18 | WSD_94 @ 12886 | REMOVE | 0.85 | REMOVE | yes | a dip that recovers, inside a level drop 1,500 → 1,000 (but the forecast it would be replaced with, 1,556, is pre-drop) |
| 19 | WSD_94 @ 13289 | REMOVE | 0.85 | KEEP | **no** | ordinary value after a step up to ~1,200; forecast 940 |
| 20 | WSD_94 @ 13992 | KEEP | 0.72 | KEEP | yes | step up from ~1,600 to ~1,850, then a further rise |

## Plots and the judge's reasoning

**#1 — WSD_94 @ 1346: KEEP (0.85)**

![#1](img/judge/01-WSD_94-1346.png)

> Before the outlier the series averages about 1362 and drifts down near the end (1170, 1207, 1183, 1143, 1159). After the outlier the values sit at a lower level, mean about 1097, with no return to the earlier level of roughly 1360 or higher. The post-outlier values are consistently lower, which points to a sustained downward shift in level rather than a single spike. The flagged value of 1146 is itself consistent with the new lower regime, not a transient deviation from it. The forecast band was centred near 1800, far above any observed value, which is a sign the model had not yet adapted to the lower level. Because the change persists, the forecaster should learn from it.

**#2 — WSD_94 @ 1371: KEEP (0.80)**

![#2](img/judge/02-WSD_94-1371.png)

> Before the outlier the series hovers around 1109 (sd 62). The outlier at 859 is a drop below the forecast band, but the values after it do not return to the prior ~1100 level: they run around 960 (mean 959, sd 78), with most points between 826 and 1040. This is a level shift downward that persists across the 25 subsequent points rather than a single spike that reverts. The forecast model should learn the new lower level, so the point should be kept.

**#3 — WSD_94 @ 1393: KEEP (0.85)**

![#3](img/judge/03-WSD_94-1393.png)

> Before the outlier the series hovers around 974 (std about 78). The outlier at 828 is well below the forecast band, but the values after it do not return to the earlier ~970 level: they sit around 787 on average, with a clear downward drift (roughly 800s early, falling to 700s and 600s later). The post-outlier mean is about 190 lower than the pre-outlier mean, and the new level persists across the full 25 subsequent points. This indicates a sustained downward regime shift rather than a one-off spike, so the point should be kept so the forecaster can learn the new level.

**#4 — WSD_94 @ 1879: KEEP (0.80)**

![#4](img/judge/04-WSD_94-1879.png)

> Before the outlier the series hovers around 1581 (sd 126). After the outlier the level is around 1739 (sd 70), and the post-outlier values (1655 to 1868, mostly 1670 to 1800) stay above the pre-outlier mean and do not return to the ~1400-1550 range seen earlier. The outlier at 1715 sits within the post-shift level rather than being an isolated spike, and the series has been trending upward (pre-outlier recent values 1700 to 1750 already). This indicates a sustained upward regime change that the model should learn from.

**#5 — WSD_94 @ 1890: REMOVE (0.80)**

![#5](img/judge/05-WSD_94-1890.png)

> The series before the outlier fluctuates around a mean of about 1690 with std about 102. The outlier at 1720 is well within the local level, though above the forecast band (which was pulled low to 1146). After the outlier, values stay around 1727 with std about 59, essentially the same level as before (values 1681-1834, then 1627-1759). There is no new level, trend, or regime; the series returns to and continues its prior behaviour. The forecast was simply poorly calibrated, so the point is a transient deviation from the model's expectation, not a sustained shift.

**#6 — WSD_94 @ 1900: REMOVE (0.80)**

![#6](img/judge/06-WSD_94-1900.png)

> The series hovers around 1745 before the outlier with std about 69. The flagged value 1702 is actually well within the pattern (the forecast of 1150 was far off, but the value itself is typical of prior data). After the point, the mean is 1757 with similar levels, showing no new level, trend, or regime. The values return to the same range as before, so the point is a transient deviation from the model's forecast rather than a sustained shift.

**#7 — WSD_94 @ 2112: REMOVE (0.85)**

![#7](img/judge/07-WSD_94-2112.png)

> The outlier value 2090 at timestamp 2112 is a single spike well above the pre-outlier mean of about 1924 (std 75). The values immediately after it (1807, 1895, 1925, 1911, 1951, ...) fall back to the same level as before, with a post-outlier mean of 1907 and similar variability. Some later points (2133, 2104) are high, but they are followed by drops (1740), consistent with ordinary fluctuation around the same level rather than a new regime. No sustained level shift or trend change is evident, so the spike is transient.

**#8 — WSD_94 @ 2557: REMOVE (0.85)**

![#8](img/judge/08-WSD_94-2557.png)

> The outlier at 2335 sits above the forecast band, but the series before and after it fluctuates around the same level (~2180). The post-outlier mean (2186.08) is essentially unchanged from the pre-outlier mean (2180.32), and the values after it return to the earlier range (roughly 2120-2290) with no new level, trend, or regime. This is a transient spike, so it should be removed.

**#9 — WSD_94 @ 4569: KEEP (0.80)**

![#9](img/judge/09-WSD_94-4569.png)

> Before the outlier the series hovers around 548 (sd 53). After the outlier the values sit around 637 (sd 34), with the pre-outlier tail already trending upward (639, 639, 671 just before the spike). The post-outlier values do not return to the earlier ~520-550 level; they settle at a new, higher level and remain there across the next 25 points. This indicates a sustained upward level shift rather than a one-off spike, so the point should be kept for the forecaster to learn from.

**#10 — WSD_94 @ 5681: KEEP (0.85)**

![#10](img/judge/10-WSD_94-5681.png)

> Before the outlier the series hovers around 1100 (mean 1097.8). The outlier at 910 is a drop below that level, and the values after it do not return to the earlier ~1100 level; they stay around 875-950 and continue declining toward ~750-820 by the end. The post-outlier mean (875.9) is well below the pre-outlier mean, indicating a new lower regime and a downward trend rather than a one-off spike that reverts. Therefore the point marks the start of a sustained shift and should be kept for the forecasting model to learn from.

**#11 — WSD_94 @ 5716: KEEP (0.80)**

![#11](img/judge/11-WSD_94-5716.png)

> Before the outlier the series hovers around 834 (sd 50). The outlier at 829 is actually within the normal pre-outlier range, though the forecast expected about 1534, so the flag is relative to the forecast rather than the recent history. After the outlier the series settles at a lower level around 663 (sd 61), with values mostly in the 550-800 range and a downward drift, rather than returning to the ~834 level seen before. This indicates a sustained downward shift in level, so the point marks the start of a new regime the model should learn from.

**#12 — WSD_94 @ 5759: REMOVE (0.60)**

![#12](img/judge/12-WSD_94-5759.png)

> The outlier value 535 sits within the pre-outlier range of roughly 512-704 and is not an extreme spike; the forecast of 1585.6 was far off, reflecting the model's expectation rather than a real jump. Before the outlier the mean is about 610; after it the mean is about 550, a modest downward shift of roughly 60 units, but values after the outlier still overlap heavily with the earlier range (many values in 580-615 and 512-560 both before and after). The post-outlier series does not show a clear new trend or a jump to a distinctly different regime, and the level is comparable to earlier fluctuations. The point looks like a local low within the existing noisy pattern rather than a regime change, so it is best treated as a transient anomaly to remove, though the mild level drift adds some uncertainty.

**#13 — WSD_94 @ 6831: REMOVE (0.80)**

![#13](img/judge/13-WSD_94-6831.png)

> Before the outlier the series hovers around 1957 (sd ~90). The flagged value 2033 is only moderately above the pre-outlier mean and sits within the typical range. After it, values continue fluctuating around the same level (mean ~2013, sd ~124), with spikes like 2309 and dips like 1742 that are consistent with the existing noise. There is no new level, trend, or regime: the series returns to and stays near its prior behaviour, so the point is a transient fluctuation rather than a sustained shift.

**#14 — WSD_94 @ 7164: KEEP (0.80)**

![#14](img/judge/14-WSD_94-7164.png)

> Before the outlier the series hovers around 843 (sd 67), with a gently declining drift from ~900 to ~750-800 near the end. The outlier at 737 is only moderately below the pre-outlier level and is not an extreme spike relative to the trend. After the outlier, values settle at roughly 600-700 (mean 637, sd 42), well below the earlier mean of 843 and not returning to the prior ~850-900 range. The post-outlier data shows a persistent downward level shift that continues the pre-outlier decline, so the outlier marks the start of a sustained change rather than a one-off event.

**#15 — WSD_94 @ 11439: KEEP (0.80)**

![#15](img/judge/15-WSD_94-11439.png)

> Before the outlier the series hovers around 1100 (mean 1101, sd 105) with a gently declining trend toward roughly 960-1000 by the end. After the outlier the values sit around 850 (mean 852, sd 77) and do not return to the pre-outlier level of ~1100; the post-outlier window stays consistently lower, with no rebound toward the earlier mean. The drop at timestamp 11439 therefore marks a level shift that persists rather than a one-off spike, so the forecaster should learn the new regime.

**#16 — WSD_94 @ 12615: REMOVE (0.80)**

![#16](img/judge/16-WSD_94-12615.png)

> The outlier value 1950 at timestamp 12615 sits within the range of the surrounding series, which fluctuates roughly between 1600 and 2160 before and after it. Pre-outlier mean is 1859.48 and post-outlier mean is 1862.84, essentially unchanged, so there is no new level. Post-outlier values return to the same band (e.g., 1729, 1824, 1875, 1958, 1649) and show no trend or regime change. The spike is a transient fluctuation within existing behaviour, so it should be removed.

**#17 — WSD_94 @ 12629: REMOVE (0.85)**

![#17](img/judge/17-WSD_94-12629.png)

> The outlier value 1826 is only modestly above the forecast band upper limit (1803.54) and sits within the pre-outlier range (roughly 1649-2164, mean ~1901). Values after the outlier return quickly to the earlier level: 1978, 1845, 1861, 1896, 2004, 1760, and the post-outlier mean (1882) is nearly identical to the pre-outlier mean (1901). No sustained level shift, trend, or regime change is visible; the post-outlier series is actually less volatile but centered at the same level. The point appears to be a transient deviation that the series returns from.

**#18 — WSD_94 @ 12886: REMOVE (0.85)**

![#18](img/judge/18-WSD_94-12886.png)

> The outlier value 832 sits in a dip where the preceding values hover around 1005 with sd about 79. Immediately after, values are 853, 832, 994, 880, 933, 1011, and later values range roughly 890 to 1149 with mean about 1015, essentially the same level as before. The series returns to its prior behaviour rather than settling at a new level, so the point is transient and should be removed. The few low values right after (853, 832, 880) are part of normal fluctuation around the same mean.

**#19 — WSD_94 @ 13289: REMOVE (0.85)**

![#19](img/judge/19-WSD_94-13289.png)

> The series hovers around 1190 both before (mean 1193) and after (mean 1182) the outlier. The value 1206 is only modestly above the pre-outlier mean, well within the typical spread (values range roughly 1071 to 1266 before). Post-outlier values return to the same band (1128 to 1301) with no sustained level change, trend, or regime shift. The point is a single unremarkable excursion that the model's band was too narrow to accommodate, so it is a transient that should be removed.

**#20 — WSD_94 @ 13992: KEEP (0.72)**

![#20](img/judge/20-WSD_94-13992.png)

> Pre-outlier mean is about 1706 with SD about 105. Post-outlier mean is about 1814 with SD about 84, a shift of roughly 108, or about one pre-period standard deviation. The points right after the outlier (1980, 1960, 1850, 1763, 1903) sit high, and the later values (1742, 1729, 1699, 1748, 1797, 1766, 1833, 1754, 1711, 1792, 1807, 1904, 1671, 1824, 1859, 1809, 1915) stay mostly above the old mean of about 1706 and do not return to the earlier level. The post-period has a lower variance and a higher level, which points to a regime change rather than a single spike. The outlier at 1843 is also just the start of this elevated stretch, not an isolated jump. The shift is moderate and the data is noisy, so confidence is moderate.
