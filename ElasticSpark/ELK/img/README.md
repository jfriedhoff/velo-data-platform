# Screenshots S1 (Kibana)

The screenshots were taken before the Kibana objects were translated to English, so the titles and axis labels in them are still in Dutch.

## Assignment settings: 500 bikes, 1 measurement per minute

The same run as the S2 images in `ElasticSpark/SparkStreaming/img/`: for GELUID between 29/10 16:00 and 16:05 UTC, Elasticsearch and Spark both count 668 measurements.

| File | Contents |
|---|---|
| `q1_noise_over_time_groenplaats.png` | Question 1: Lens chart from the dashboard, period 28/10/2026 21:00 → 29/10/2026 21:00 local time (20:00 → 20:00 UTC). Within 100 m of Groenplaats, 500 bikes measure only 0 to ≈ 6 times per hour: many hours without a measurement (gaps in the line) and isolated points. During the day ≈ 45–49 dB. Cropped to the chart |
| `q2_heatmap_pm_5min.png` | Question 2: FIJNSTOF map, 29/10/2026 17:00 → 17:05 local time (16:00 → 16:05 UTC, the same window as the S2 maps). Zoom 14 = geotile precision 22 (≈ 36 m²). In 5 minutes only a few dozen cells in the centre, just like the zoomed-in S2 map. Every dot is one cell, drawn by Kibana as a dot of fixed size |
| `q2_heatmap_pm_24h_city.png` | Question 2 map zoomed out to the whole city (zoom 11), 28/10/2026 21:05 → 29/10/2026 21:05 local time (24 hours). Here Kibana uses `grid_precision` 8 per tile, so geotile precision 19 (≈ 48 m × 48 m ≈ 2,300 m²), not 22 as the label says. Compared with the S2 zones of 3 decimals in `COMPARISON.md` |

## Demo run (`demo/`)

Taken from the demo run with **10,000 bikes and 3 measurements per minute** (not the assignment's settings of 500 bikes and 1 measurement per minute). The same data as the S2 images in `ElasticSpark/SparkStreaming/img/demo/`: for GELUID between 28/10 16:00 and 16:05 UTC, Elasticsearch counts 42,599 measurements, the same as Spark.

Kibana shows times in the browser's time zone (Brussels, UTC+1). The S2 images are in UTC.

| File | Contents |
|---|---|
| `demo/q1_noise_over_time_groenplaats.png` | Question 1: Lens chart from the dashboard, average GELUID within 100 m of Groenplaats and number of measurements per hour. Period 28/10/2026 14:00 → 29/10/2026 14:00 local time (13:00 → 13:00 UTC). During the day ≈ 45–47 dB and 200–260 measurements per hour, at night ≈ 42–43 dB and 10–25 measurements per hour. Cropped to the chart |
| `demo/q2_heatmap_pm_5min.png` | Question 2: FIJNSTOF map, 28/10/2026 17:00 → 17:05 local time (16:00 → 16:05 UTC, the same window as the S2 maps). Zoom 14 = geotile precision 22 (≈ 36 m²). Every dot is one cell, drawn by Kibana as a dot of fixed size: this makes the map look fuller than the actual cell size |

## Notes

- For both screenshots the time was set manually in the time picker and **not saved**. The saved map still uses `now-12m` → `now-7m`, the dashboard `now-24h` → `now`.
- All map screenshots were taken before the map got an overview layer (06/11). The screenshots at zoom 14 still show what the map shows at zoom 14. `q2_heatmap_pm_24h_city.png` no longer does: at zoom 11 the current map shows squares of ≈ 766 m (geotile precision 15) instead of points of precision 19 (see `../README.md`, Question 2).
