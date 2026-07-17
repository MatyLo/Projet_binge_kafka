package fr.esgi.kafka.binge;

import fr.esgi.kafka.binge.common.JsonSerdes;
import fr.esgi.kafka.binge.model.*;
import fr.esgi.kafka.binge.validation.PlaybackValidator;
import fr.esgi.kafka.binge.validation.PlaybackValidator.Outcome;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.*;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.SessionStore;
import org.apache.kafka.streams.state.WindowStore;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Topologie BINGE — on consomme binge.playback.events, on valide,
 * et on produit : DLQ, vues, trending, alertes QoE, sessions.
 */
public final class BingeTopology {

    private BingeTopology() {}

    /** Message brut + verdict de validation, pour garder le JSON original jusqu'à la DLQ. */
    private record Validated(String rawJson, Outcome outcome) {}

    // ====== Compteurs globaux pour les logs ======
    private static final AtomicLong rawCount = new AtomicLong(0);
    private static final AtomicLong validCount = new AtomicLong(0);
    private static final AtomicLong dlqCount = new AtomicLong(0);
    private static final AtomicLong playCount = new AtomicLong(0);
    private static final AtomicLong viewsEmitted = new AtomicLong(0);
    private static final AtomicLong trendingEmitted = new AtomicLong(0);
    private static final AtomicLong bufferingCount = new AtomicLong(0);
    private static final AtomicLong alertCount = new AtomicLong(0);
    private static final AtomicLong sessionEmitted = new AtomicLong(0);

    public static void build(StreamsBuilder builder) {

        System.out.println();
        System.out.println("╔══════════════════════════════════════════════════╗");
        System.out.println("║       BINGE — Démarrage de la topologie         ║");
        System.out.println("║       Groupe : " + Topics.GROUPE + "                              ║");
        System.out.println("╚══════════════════════════════════════════════════╝");
        System.out.println();

        // ==== BINGE-1 — Ingestion fiable (8 pts) ====

        // On lit en String/String car on ne sait pas si c'est du JSON valide.
        KStream<String, String> raw = builder.stream(
                Topics.PLAYBACK_EVENTS,
                Consumed.with(Serdes.String(), Serdes.String()));

        // LOG : compter les messages bruts reçus
        KStream<String, String> rawLogged = raw.peek((key, value) -> {
            long n = rawCount.incrementAndGet();
            if (n == 1) {
                System.out.println("[BINGE-1] 📥 Premier message reçu ! clé=" + key);
                System.out.println("[BINGE-1]    valeur=" + (value.length() > 100 ? value.substring(0, 100) + "..." : value));
            }
            if (n % 10000 == 0) {
                System.out.println("[BINGE-1] 📥 " + n + " messages lus | ✅ " + validCount.get() + " valides | ❌ " + dlqCount.get() + " DLQ");
            }
        });

        // parseTree() + validate() en une passe.
        // parseTree renvoie null au lieu de crasher (rempart contre le poison pill).
        // validate travaille sur le JsonNode brut pour diagnostiquer chaque champ.
        KStream<String, Validated> validated = rawLogged.mapValues(json -> {
            var node = JsonSerdes.parseTree(json);
            return new Validated(json, PlaybackValidator.validate(node));
        });

        // split() sépare valides / invalides (API Kafka 4.x, remplace branch())
        var branches = validated.split(Named.as("route-"))
                .branch((key, v) -> !v.outcome().isValid(), Branched.as("dlq"))
                .defaultBranch(Branched.as("ok"));

        // Invalides → DLQ avec raison + message original brut
        branches.get("route-dlq")
                .peek((key, v) -> {
                    long n = dlqCount.incrementAndGet();
                    if (n <= 5) {
                        System.out.println("[BINGE-1] ❌ DLQ #" + n + " : " + v.outcome().reason());
                        System.out.println("           raw=" + (v.rawJson().length() > 80 ? v.rawJson().substring(0, 80) + "..." : v.rawJson()));
                    }
                    if (n % 1000 == 0) {
                        double pct = 100.0 * n / (n + validCount.get());
                        System.out.printf("[BINGE-1] ❌ %d messages en DLQ (%.1f%% de rejet)%n", n, pct);
                    }
                })
                .mapValues(v -> JsonSerdes.toJson(Map.of("reason", v.outcome().reason(), "raw", v.rawJson())))
                .to(Topics.DLQ, Produced.with(Serdes.String(), Serdes.String()));

        // Valides → suite du pipeline
        KStream<String, PlaybackEvent> valid = branches.get("route-ok")
                .peek((key, v) -> {
                    long n = validCount.incrementAndGet();
                    if (n == 1) {
                        PlaybackEvent e = v.outcome().event();
                        System.out.println("[BINGE-1] ✅ Premier événement valide :");
                        System.out.println("           type=" + e.eventType() + " user=" + e.userId()
                                + " content=" + e.contentId() + " device=" + e.device()
                                + " region=" + e.region() + " ts=" + e.timestamp());
                    }
                    if (n % 20000 == 0) {
                        System.out.println("[BINGE-1] ✅ " + n + " événements valides traités sur " + rawCount.get() + " lus");
                    }
                })
                .mapValues(v -> v.outcome().event());

        // ==== BINGE-2 — Compteur de vues par contenu (2 pts) ====
        // On compte les PLAY par content_id avec dédoublonnage par event_id.
        // selectKey change la clé de user_id → content_id (repartitionnement automatique).

        KStream<String, PlaybackEvent> playsByContent = valid
                .filter((k, e) -> "PLAY".equals(e.eventType()))
                .peek((k, e) -> {
                    long n = playCount.incrementAndGet();
                    if (n <= 3) {
                        System.out.println("[BINGE-2] 🎬 PLAY #" + n + " : content=" + e.contentId() + " user=" + e.userId());
                    }
                    if (n % 5000 == 0) {
                        System.out.println("[BINGE-2] 🎬 " + n + " PLAY traités | " + viewsEmitted.get() + " mises à jour de compteur émises");
                    }
                })
                .selectKey((k, e) -> e.contentId());

        KTable<String, ViewCountAggregate> viewCounts = playsByContent
                .groupByKey(Grouped.with(Serdes.String(), JsonSerdes.of(PlaybackEvent.class)))
                .aggregate(
                        ViewCountAggregate::new,
                        (contentId, event, agg) -> { agg.setContentId(contentId); return agg.add(event.eventId()); },
                        Materialized.<String, ViewCountAggregate, KeyValueStore<Bytes, byte[]>>as("views-store")
                                .withKeySerde(Serdes.String())
                                .withValueSerde(JsonSerdes.of(ViewCountAggregate.class)));

        viewCounts.toStream()
                .peek((key, agg) -> {
                    long n = viewsEmitted.incrementAndGet();
                    if (n <= 3) {
                        System.out.println("[BINGE-2] 📊 Vue émise #" + n + " : " + key + " → count=" + agg.getCount());
                    }
                })
                .mapValues(a -> JsonSerdes.toJson(Map.of("content_id", a.getContentId(), "count", a.getCount())))
                .to(Topics.VIEWS_BY_TITLE, Produced.with(Serdes.String(), Serdes.String()));

        // ==== BINGE-3 — Top tendances par genre (3 pts) ====
        // Fenêtre hopping 10 min / avance 1 min + enrichissement via GlobalKTable.
        // GlobalKTable car : le catalogue est petit, répliqué partout, pas besoin
        // de co-partitionnement (la clé du flux est content_id, celle du catalogue aussi,
        // mais les partitions ne sont pas alignées). leftJoin car un contenu absent
        // du catalogue ne doit pas disparaître (→ "INCONNU").

        GlobalKTable<String, CatalogItem> catalog = builder.globalTable(
                Topics.CATALOG,
                Consumed.with(Serdes.String(), JsonSerdes.of(CatalogItem.class)));

        // On enrichit AVANT de grouper pour garder titre/genre dans l'agrégat
        final AtomicLong joinCount = new AtomicLong(0);
        final AtomicLong joinMissCount = new AtomicLong(0);
        KStream<String, EnrichedPlay> enriched = playsByContent.leftJoin(
                catalog,
                (key, event) -> event.contentId(),
                (event, cat) -> {
                    long n = joinCount.incrementAndGet();
                    if (cat == null) {
                        long miss = joinMissCount.incrementAndGet();
                        if (miss <= 3) {
                            System.out.println("[BINGE-3] ⚠️  Jointure catalogue MANQUÉE #" + miss + " : content=" + event.contentId() + " → INCONNU");
                        }
                    } else if (n <= 3) {
                        System.out.println("[BINGE-3] 🔗 Jointure catalogue #" + n + " : " + event.contentId() + " → \"" + cat.title() + "\" (" + cat.genre() + ")");
                    }
                    return new EnrichedPlay(
                            event.contentId(),
                            cat != null ? cat.title() : "INCONNU",
                            cat != null ? cat.genre() : "INCONNU");
                });

        TimeWindows hopping = TimeWindows
                .ofSizeAndGrace(Duration.ofMinutes(10), Duration.ofHours(3))
                .advanceBy(Duration.ofMinutes(1));

        enriched.groupByKey(Grouped.with(Serdes.String(), JsonSerdes.of(EnrichedPlay.class)))
                .windowedBy(hopping)
                .aggregate(
                        TrendingAgg::new,
                        (id, play, agg) -> { agg.add(play); return agg; },
                        Materialized.<String, TrendingAgg, WindowStore<Bytes, byte[]>>as("trending-store")
                                .withKeySerde(Serdes.String())
                                .withValueSerde(JsonSerdes.of(TrendingAgg.class)))
                .toStream()
                .peek((wk, agg) -> {
                    long n = trendingEmitted.incrementAndGet();
                    if (n <= 3) {
                        System.out.println("[BINGE-3] 📈 Trending #" + n + " : " + agg.title + " (" + agg.genre + ") → " + agg.count + " vues");
                    }
                    if (n % 1000 == 0) {
                        System.out.println("[BINGE-3] 📈 " + n + " entrées trending émises");
                    }
                })
                .map((wk, agg) -> KeyValue.pair(wk.key(), JsonSerdes.toJson(Map.of(
                        "content_id", agg.contentId, "title", agg.title,
                        "genre", agg.genre, "count", agg.count,
                        "window_start", wk.window().startTime().toString(),
                        "window_end", wk.window().endTime().toString()))))
                .to(Topics.TRENDING, Produced.with(Serdes.String(), Serdes.String()));

        // ==== BINGE-4 — Alerte buffering storm (3 pts) ====
        // Tumbling 1 min, seuil > 30 BUFFERING par (content_id, region).
        // count() suffit (pas besoin d'agrégat custom, pas de dédoublonnage demandé).
        // Grace 5 min : on tolère un retard raisonnable, au-delà on ignore.

        valid.filter((k, e) -> "BUFFERING".equals(e.eventType()))
                .peek((k, e) -> {
                    long n = bufferingCount.incrementAndGet();
                    if (n == 1) {
                        System.out.println("[BINGE-4] ⚠️  Premier BUFFERING : content=" + e.contentId() + " region=" + e.region());
                    }
                    if (n % 5000 == 0) {
                        System.out.println("[BINGE-4] ⚠️  " + n + " BUFFERING traités | " + alertCount.get() + " alertes émises");
                    }
                })
                .selectKey((k, e) -> e.contentId() + "|" + e.region())
                .groupByKey(Grouped.with(Serdes.String(), JsonSerdes.of(PlaybackEvent.class)))
                .windowedBy(TimeWindows.ofSizeAndGrace(Duration.ofMinutes(1), Duration.ofMinutes(5)))
                .count(Materialized.<String, Long, WindowStore<Bytes, byte[]>>as("buffering-store")
                        .withKeySerde(Serdes.String()).withValueSerde(Serdes.Long()))
                .toStream()
                .filter((wk, count) -> count != null && count > 30)
                .peek((wk, count) -> {
                    long n = alertCount.incrementAndGet();
                    String[] parts = wk.key().split("\\|", 2);
                    System.out.println("[BINGE-4] 🚨 ALERTE #" + n + " : " + parts[0] + " / " + (parts.length > 1 ? parts[1] : "?") + " → " + count + " BUFFERING en 1 min !");
                })
                .map((wk, count) -> {
                    String[] parts = wk.key().split("\\|", 2);
                    return KeyValue.pair(wk.key(), JsonSerdes.toJson(Map.of(
                            "content_id", parts[0],
                            "region", parts.length > 1 ? parts[1] : "INCONNU",
                            "buffering_count", count,
                            "window_start", wk.window().startTime().toString(),
                            "window_end", wk.window().endTime().toString())));
                })
                .to(Topics.ALERTS_QOE, Produced.with(Serdes.String(), Serdes.String()));

        // ==== BINGE-5 — Sessions de visionnage (2 pts) ====
        // Session windows avec gap 30 min. La fenêtre grandit tant que des événements
        // arrivent, se ferme après 30 min de silence. Le sessionMerger fusionne deux
        // sessions quand un événement comble le trou entre elles.
        // NoGrace : un retardataire ne doit pas rouvrir une session fermée.

        valid.groupByKey(Grouped.with(Serdes.String(), JsonSerdes.of(PlaybackEvent.class)))
                .windowedBy(SessionWindows.ofInactivityGapWithNoGrace(Duration.ofMinutes(30)))
                .aggregate(
                        SessionAggregate::new,
                        (userId, event, agg) -> agg.add(userId, event.timestamp(), event.contentId()),
                        (key, s1, s2) -> SessionAggregate.merge(s1, s2),
                        Materialized.<String, SessionAggregate, SessionStore<Bytes, byte[]>>as("sessions-store")
                                .withKeySerde(Serdes.String())
                                .withValueSerde(JsonSerdes.of(SessionAggregate.class)))
                .toStream()
                .filter((wk, agg) -> agg != null && agg.getEventCount() > 0)
                .peek((wk, agg) -> {
                    long n = sessionEmitted.incrementAndGet();
                    if (n <= 5) {
                        long durMin = agg.durationSeconds() / 60;
                        System.out.println("[BINGE-5] 👤 Session #" + n + " : user=" + agg.getUserId()
                                + " | " + agg.getEventCount() + " events"
                                + " | durée=" + durMin + "min " + (agg.durationSeconds() % 60) + "s"
                                + " | contenu=" + agg.getLastContentId());
                    }
                    if (n % 2000 == 0) {
                        System.out.println("[BINGE-5] 👤 " + n + " sessions émises");
                    }
                })
                .map((wk, agg) -> KeyValue.pair(wk.key(), JsonSerdes.toJson(Map.of(
                        "user_id", agg.getUserId(),
                        "session_start", String.valueOf(agg.getSessionStart()),
                        "session_end", String.valueOf(agg.getSessionEnd()),
                        "duration_seconds", agg.durationSeconds(),
                        "events", agg.getEventCount(),
                        "last_content_id", agg.getLastContentId()))))
                .to(Topics.SESSIONS, Produced.with(Serdes.String(), Serdes.String()));

        // ====== Résumé final (thread séparé) ======
        new Thread(() -> {
            try {
                Thread.sleep(5000);  // attendre 5 sec que le pipeline démarre
                while (true) {
                    Thread.sleep(15000);  // résumé toutes les 15 sec
                    long rawTotal = rawCount.get();
                    if (rawTotal == 0) continue;
                    System.out.println();
                    System.out.println("╔══════════════════════════════════════════════════╗");
                    System.out.println("║              RÉSUMÉ PIPELINE BINGE               ║");
                    System.out.println("╠══════════════════════════════════════════════════╣");
                    System.out.printf( "║ 📥 Messages lus         : %,8d               ║%n", rawTotal);
                    System.out.printf( "║ ✅ Valides (BINGE-1)    : %,8d               ║%n", validCount.get());
                    System.out.printf( "║ ❌ DLQ (BINGE-1)        : %,8d               ║%n", dlqCount.get());
                    System.out.printf( "║ 🎬 PLAY (BINGE-2)       : %,8d               ║%n", playCount.get());
                    System.out.printf( "║ 📊 Vues émises (BINGE-2): %,8d               ║%n", viewsEmitted.get());
                    System.out.printf( "║ 📈 Trending (BINGE-3)   : %,8d               ║%n", trendingEmitted.get());
                    System.out.printf( "║ ⚠️  BUFFERING (BINGE-4)  : %,8d               ║%n", bufferingCount.get());
                    System.out.printf( "║ 🚨 Alertes (BINGE-4)    : %,8d               ║%n", alertCount.get());
                    System.out.printf( "║ 👤 Sessions (BINGE-5)   : %,8d               ║%n", sessionEmitted.get());
                    System.out.println("╚══════════════════════════════════════════════════╝");
                    System.out.println();
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }, "binge-summary").start();
    }

    // --- Types internes (le minimum nécessaire) ---

    /** PLAY enrichi avec titre/genre du catalogue (pour BINGE-3). */
    record EnrichedPlay(
            @com.fasterxml.jackson.annotation.JsonProperty("content_id") String contentId,
            @com.fasterxml.jackson.annotation.JsonProperty("title") String title,
            @com.fasterxml.jackson.annotation.JsonProperty("genre") String genre) {}

    /** Agrégat trending : compteur + métadonnées du catalogue (pour BINGE-3). */
    static class TrendingAgg {
        @com.fasterxml.jackson.annotation.JsonProperty("content_id") public String contentId = "";
        @com.fasterxml.jackson.annotation.JsonProperty("title") public String title = "";
        @com.fasterxml.jackson.annotation.JsonProperty("genre") public String genre = "";
        @com.fasterxml.jackson.annotation.JsonProperty("count") public long count = 0;
        public TrendingAgg() {}
        public void add(EnrichedPlay p) { contentId = p.contentId(); title = p.title(); genre = p.genre(); count++; }
    }
}
