# Vergelijking S1 (ELK) en S2 (Spark Structured Streaming)

S1 en S2 verwerken dezelfde MovingSense-metingen tot een heatmap per grootheid, met een andere aanpak. Dit document zet beide oplossingen naast elkaar: gelijkenissen, verschillen, voor- en nadelen, en wat we zelf gemeten en meegemaakt hebben.

## Inhoudstafel

1. [Overzicht](#1-overzicht)
2. [Gelijkenissen](#2-gelijkenissen)
3. [Verschillen per aspect](#3-verschillen-per-aspect)
4. [Voor- en nadelen](#4-voor--en-nadelen)
5. [Wat we zelf zagen](#5-wat-we-zelf-zagen)
6. [Wanneer welke aanpak](#6-wanneer-welke-aanpak)
7. [Conclusie](#7-conclusie)

## 1. Overzicht

```
                                  ┌─> Logstash ─> Elasticsearch (data stream) ─> Kibana        (S1)
Generator ─> Kafka (movingsense) ─┤
                                  └─> Spark Structured Streaming ─> Delta ─> folium-heatmap    (S2)
```

| | S1: ELK | S2: Spark Structured Streaming |
|---|---|---|
| Inlezen uit Kafka | Logstash, Kafka-input, consumer group `logstash_movingsense`, 3 threads (één per partitie) | Spark `readStream.format("kafka")`, offsets in de eigen checkpoint |
| Verwerking | Bericht ongewijzigd opslaan (`tijdstip` → `@timestamp`) | Parsen, zone (4 decimalen), tumbling window van 5 minuten, watermark van 3 minuten, gemiddelde |
| Opslag | Data stream `metrics-movingsense-default`, één document per meting | Delta-tabel `movingsense_zone_avg`, één rij per window, grootheid en zone |
| Schema | Index template met vaste mappings (`geo_point`, `keyword`, `scaled_float`, `date`) | Vast `StructType` bij het parsen, kolommen van de Delta-tabel |
| Analyse | Elasticsearch-aggregaties bij het bevragen (`geo_distance` + `date_histogram`, `geotile_grid`) | Aggregatie tijdens het binnenstromen; `S2_02` leest de definitieve resultaten |
| Visualisatie | Kibana: Lens (vraag 1) en Maps (vraag 2) | folium-kaart per grootheid in een notebook |
| Code | `ElasticSpark/ELK/` | `ElasticSpark/SparkStreaming/` |

## 2. Gelijkenissen

- **Zelfde bron.** Dezelfde generator, hetzelfde topic `movingsense` en hetzelfde bericht (`tijdstip`, `locatie`, `grootheid`, `meetwaarde`). Beide lezen alle berichten, want ze gebruiken elk hun eigen consumer group (Logstash) of eigen offsets (Spark).
- **Event time.** Beide plaatsen een meting op het moment van meten (`tijdstip`), niet op het moment van aankomst. Een te laat LoRa-bericht komt zo in de juiste periode.
- **Vast schema vooraf.** S1 legt de mappings vast in een index template vóór het eerste bericht, S2 parst met een vast `StructType`. Geen van beide laat het type raden.
- **Ruimtelijke cellen binnen 10–100 m².** S1: `geotile_grid` precisie 22 (≈ 6 m × 6 m ≈ 36 m²). S2: coördinaten afgerond op 4 decimalen (≈ 11 m × 7 m ≈ 78 m²).
- **Zelfde vraag.** Beide tonen een heatmap van één grootheid voor een periode van 5 minuten op een kaart van Antwerpen.
- **Opnieuw beginnen.** Beide moeten leeggemaakt worden als de generator opnieuw historiek stuurt (`reset.sh` voor Kafka en Delta, de data stream verwijderen voor Elasticsearch).

## 3. Verschillen per aspect

| Aspect | S1: ELK | S2: Spark |
|---|---|---|
| **Wanneer wordt er geaggregeerd** | Bij het bevragen: elke query rekent opnieuw over de ruwe metingen | Tijdens het binnenstromen: het gemiddelde per zone en window wordt één keer berekend |
| **Wat wordt bewaard** | Elke meting apart | Enkel het resultaat: één rij per window, grootheid en zone, met `n_readings` |
| **Resolutie** | Vrij te kiezen per query (`precision` 21, 22, 23, ...). In Kibana Maps volgt ze het zoomniveau en de instelling "Grid resolution" | Ligt vast bij het verwerken (4 decimalen). Grover kan nog later (zones gewogen samenvoegen), fijner niet meer |
| **Periode** | Vrij: elk tijdvenster, elke perimeter, elk interval | Vaste windows van 5 minuten. Langere periodes kunnen door windows gewogen samen te voegen (`S2_02`), kortere niet |
| **Te late berichten** | Altijd opgeslagen, ook 6 minuten te laat | Genegeerd zodra hun window gesloten is door de watermark (3 minuten na het einde van het window) |
| **Definitief of niet** | Een resultaat over een recente periode kan nog veranderen als er late berichten binnenkomen | Alles in Delta is definitief (append mode met watermark) en verandert nooit meer |
| **Vertraging tot zichtbaar** | Enkele seconden na het binnenkomen | 4 à 5 minuten na het einde van een window (watermark + generator die per minuut stuurt + trigger van 30 s) |
| **Historiek (backfill)** | Data stream aanvaardt oude tijdstippen (daarom geen time series data stream) | Wordt verwerkt in batches van maximaal 3 000 000 berichten, zodat een normale backfill (7 dagen met 500 fietsen ≈ 1,9 miljoen berichten) in één batch past. Kleinere batches zouden rijen doen wegvallen: Spark verdeelt een batch op offsets, de partities lopen dan minuten uit elkaar in `tijdstip`, en de watermark volgt de verste partitie. Binnen één grote batch telt Spark late berichten nog mee, want de watermark schuift alleen tussen batches op |
| **Fouttolerantie** | Logstash bewaart zijn offsets in Kafka (consumer group). Na een crash kunnen berichten opnieuw gelezen en dubbel opgeslagen worden (at-least-once) | Checkpoint met offsets en state, Delta schrijft elke batch exact één keer (exactly-once) |
| **Geheugen en schaal** | Elasticsearch op één node met 512 MB heap, Logstash 256 MB. Opschalen: meer nodes en shards | Eén lokale Spark-driver met 1 GB heap. De state van de open windows staat in RocksDB (op schijf), niet op de heap. Opschalen: meer executors |
| **Visualisatie** | Kibana: zonder code, interactief, filters en tijdkiezer ingebouwd | Zelf te bouwen (folium). Meer werk, maar volledige controle (bv. echte zonegrootte, gewogen gemiddelde over een periode) |
| **Beantwoorde vragen** | Vraag 1 (evolutie rond een coördinaat, perimeter 100 m) en vraag 2 (heatmap 5 minuten) | Heatmap 5 minuten. Vraag 1 kan enkel benaderend: de perimeter wordt een verzameling zones van 78 m² en de tijd stappen van 5 minuten |
| **Configuratie vs code** | Vooral configuratie: pipeline, index template, Kibana-objecten (`.ndjson`), queries als JSON | Python-code in notebooks: schema, zones, watermark, output mode, checkpoint, trigger |

## 4. Voor- en nadelen

### S1: ELK

| Voordelen | Nadelen |
|---|---|
| Ruwe metingen blijven bewaard: resolutie, perimeter en periode kies je pas bij het bevragen | Elke meting wordt apart opgeslagen: het volume groeit met elk bericht |
| Geen data verloren: ook late berichten worden opgeslagen | Aggregaties worden bij elke query opnieuw berekend: duurder bij veel data en veel gebruikers |
| Bijna realtime: een meting is binnen enkele seconden zichtbaar | Geen definitieve resultaten: een recente periode kan later nog veranderen door late berichten |
| Kibana: kaarten en grafieken zonder code, interactief zoomen en filteren | De resolutie in Kibana Maps hangt van het zoomniveau af: een vaste celgrootte vraagt extra aandacht |
| Geo-functies ingebouwd (`geo_point`, `geo_distance`, `geotile_grid`) | Te late berichten weglaten kan enkel met eigen logica op de klok (niet op de data), wat ook de historiek zou weggooien |
| Vooral configuratie, weinig code | At-least-once: na een crash zijn dubbele documenten mogelijk |

### S2: Spark Structured Streaming

| Voordelen | Nadelen |
|---|---|
| Resultaten worden één keer berekend en staan klaar in Delta | Zone en window liggen vooraf vast: een andere resolutie of periode vraagt herverwerking |
| Append mode met watermark: alles in Delta is definitief | Te late berichten worden genegeerd: definitief, maar niet volledig |
| Exactly-once naar Delta via checkpoint en transactielog | Vertraging van 4 à 5 minuten na het einde van een window |
| Delta-tabel is gewone data voor verdere verwerking (bv. een datawarehouse) | De state van de open windows moet bijgehouden worden: met de standaard state store (op de heap) liep de job vast bij veel data, daarom staat ze in RocksDB op schijf (zie [5](#5-wat-we-zelf-zagen)) |
| Volledige controle in code: watermark, gewogen gemiddelden, eigen visualisatie | Meer concepten om te beheersen (watermark, output modes, checkpoint, trigger) en meer code |
| Watermarking is ingebouwd en werkt op event time | De visualisatie moet zelf gebouwd worden en wordt traag met veel punten |

## 5. Wat we zelf zagen

| Waarneming | S1 | S2 |
|---|---|---|
| Zelfde data | Voor GELUID tussen 29/10 16:00 en 16:05 UTC: 668 metingen (demorun 28/10 16:00–16:05: 42 599) | Exact dezelfde aantallen in Delta: beide verwerken dezelfde berichten |
| Dichtheid van de data | Met 500 fietsen ≈ 300 metingen per minuut | In 5 minuten krijgen ≈ 1 500 à 2 000 zones een meting, `n_readings` is bijna altijd 1. Een langere periode of meer fietsen geeft een vollere kaart |
| Resolutie in de praktijk | Vanaf precisie 23 (≈ 9 m²) bevat bijna elke cel één meting: de kaart toont dan losse metingen in plaats van gemiddelden | Zelfde effect bij 78 m²: met 500 fietsen is het gemiddelde per zone meestal één meting |
| Te late berichten | Allemaal opgeslagen | Watermarktest: een bericht van 1 minuut oud stond in Delta (window 11:35–11:40, 99.9), een bericht van 15 minuten oud niet |
| Groot volume (≈ 310 000 berichten/min, ≈ 500 000 fietsen) | Niet getest | `OutOfMemoryError` in de Spark-driver (1 GB) met de standaard state store, die de state van ≈ 1 miljoen zonegroepen per window op de heap hield. Ook een batch van 2 000 000 berichten gaf zo een `OutOfMemoryError`. Daarom staat de state nu in RocksDB (op schijf) |
| Opnieuw beginnen | Data stream verwijderen en de index template opnieuw installeren | `reset.sh`: topic, Delta-tabel en checkpoint. Een gewijzigd aantal shuffle-partities werkt pas na een reset, het ligt vast in de checkpoint |

## 6. Wanneer welke aanpak

| Situatie | Beste keuze | Waarom |
|---|---|---|
| Verkennende analyses, vragen die nog veranderen | S1 | Ruwe data bewaard, alles kiezen bij de query |
| Elke meting moet bewaard blijven, ook late | S1 | Geen watermark, niets weggegooid |
| Direct zien wat er nu gebeurt | S1 | Seconden in plaats van minuten |
| Vaste, terugkerende aggregaties op grote volumes | S2 | Één keer rekenen, compacte resultaten |
| Resultaten moeten definitief en exact één keer opgeslagen zijn | S2 | Append mode met watermark, exactly-once naar Delta |
| De resultaten voeden verdere verwerking (bv. een datawarehouse) | S2 | Delta is een gewone tabel voor Spark |

Beide sluiten elkaar niet uit. Omdat Kafka elk consumer group alle berichten geeft, kunnen S1 en S2 naast elkaar draaien op hetzelfde topic: ELK voor verkenning en de laatste minuten, Spark voor de definitieve aggregaten.

## 7. Conclusie

Het grootste verschil is **wanneer** er gerekend wordt. S1 bewaart alles en rekent bij elke vraag: flexibel, volledig en snel zichtbaar, maar zonder definitieve resultaten en met een groeiend volume. S2 rekent tijdens het binnenstromen: compacte, definitieve resultaten die exact één keer weggeschreven worden, maar met vaste zones en windows, enkele minuten vertraging en zonder de berichten die na de watermark binnenkomen.

Voor de MovingSense-vraag (een heatmap per grootheid en per 5 minuten) geven beide een correct antwoord. Voor verkenning en veranderende vragen is S1 handiger; voor een vaste, schaalbare verwerking die verder gebruikt wordt, is S2 de betere basis.
