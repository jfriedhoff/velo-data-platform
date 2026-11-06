# Screenshots S1 (Kibana)

## Instellingen van de opdracht: 500 fietsen, 1 meting per minuut

Dezelfde run als de S2-afbeeldingen in `ElasticSpark/SparkStreaming/img/`: voor GELUID tussen 29/10 16:00 en 16:05 UTC tellen Elasticsearch en Spark allebei 668 metingen.

| Bestand | Inhoud |
|---|---|
| `q1_evolutie_geluid_groenplaats.png` | Vraag 1: Lens-grafiek uit het dashboard, periode 28/10/2026 21:00 → 29/10/2026 21:00 lokale tijd (20:00 → 20:00 UTC). Binnen 100 m van Groenplaats meten 500 fietsen maar 0 tot ≈ 6 keer per uur: veel uren zonder meting (gaten in de lijn) en losse punten. Overdag ≈ 45–49 dB. Uitgesneden tot de grafiek |
| `q2_heatmap_fijnstof_5min.png` | Vraag 2: kaart FIJNSTOF, 29/10/2026 17:00 → 17:05 lokale tijd (16:00 → 16:05 UTC, hetzelfde window als de S2-kaarten). Zoom 14 = geotile-precisie 22 (≈ 36 m²). In 5 minuten maar enkele tientallen cellen in het centrum, net als de ingezoomde S2-kaart. Elke stip is één cel, door Kibana getekend als stip van vaste grootte |
| `q2_heatmap_fijnstof_24h_stad.png` | Vraag 2-kaart uitgezoomd op de hele stad (zoom 11), 28/10/2026 21:05 → 29/10/2026 21:05 lokale tijd (24 uur). Kibana gebruikt hier `grid_precision` 8 per tegel, dus geotile-precisie 19 (≈ 48 m × 48 m ≈ 2 300 m²), niet 22 zoals het label zegt. Vergelijking met de S2-zones van 3 decimalen in `VERGELIJKING.md` |

## Demorun (`demo/`)

Genomen uit de demorun met **10 000 fietsen en 3 metingen per minuut** (niet de instellingen van de opdracht: 500 fietsen, 1 meting per minuut). Dezelfde data als de S2-afbeeldingen in `ElasticSpark/SparkStreaming/img/demo/`: voor GELUID tussen 28/10 16:00 en 16:05 UTC telt Elasticsearch 42 599 metingen, evenveel als Spark.

Kibana toont tijden in de tijdzone van de browser (Brussel, UTC+1). De S2-afbeeldingen staan in UTC.

| Bestand | Inhoud |
|---|---|
| `demo/q1_evolutie_geluid_groenplaats.png` | Vraag 1: Lens-grafiek uit het dashboard, gemiddeld GELUID binnen 100 m van Groenplaats en aantal metingen per uur. Periode 28/10/2026 14:00 → 29/10/2026 14:00 lokale tijd (13:00 → 13:00 UTC). Overdag ≈ 45–47 dB en 200–260 metingen per uur, 's nachts ≈ 42–43 dB en 10–25 metingen per uur. Uitgesneden tot de grafiek |
| `demo/q2_heatmap_fijnstof_5min.png` | Vraag 2: kaart FIJNSTOF, 28/10/2026 17:00 → 17:05 lokale tijd (16:00 → 16:05 UTC, hetzelfde window als de S2-kaarten). Zoom 14 = geotile-precisie 22 (≈ 36 m²). Elke stip is één cel, door Kibana getekend als stip van vaste grootte: de kaart lijkt daardoor voller dan de werkelijke celgrootte |

## Aandachtspunten

- De tijd is voor beide screenshots handmatig ingesteld in de tijdkiezer en **niet opgeslagen**. De opgeslagen kaart gebruikt nog altijd `now-12m` → `now-7m`, het dashboard `now-24h` → `now`.
- Alle kaartscreenshots zijn genomen vóór de kaart een overzichtslaag kreeg (06/11). De screenshots op zoom 14 tonen nog altijd wat de kaart op zoom 14 toont. `q2_heatmap_fijnstof_24h_stad.png` niet meer: de huidige kaart toont op zoom 11 vakken van ≈ 766 m (geotile-precisie 15) in plaats van punten van precisie 19 (zie `../README.md`, Vraag 2).