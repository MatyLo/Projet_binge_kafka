package fr.esgi.kafka.binge;

import fr.esgi.kafka.binge.common.JsonSerdes;
import fr.esgi.kafka.binge.model.*;
import fr.esgi.kafka.binge.validation.PlaybackValidator;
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

/**
 * Topologie BINGE — on consomme binge.playback.events, on valide,
 * et on produit : DLQ, vues, trending, alertes QoE, sessions.
 */
public final class BingeTopology {

    private BingeTopology() {}

    public static void build(StreamsBuilder builder) {

        // ==== BINGE-1 — Ingestion fiable (8 pts) ====

        // On lit en String/String car on ne sait pas si c'est du JSON valide.
        KStream<String, String> raw = builder.stream(
                Topics.PLAYBACK_EVENTS,
                Consumed.with(Serdes.String(), Serdes.String()));

        // Parse + validation en une seule passe.
        // parseOrNull évite le poison pill : retourne null au lieu de crasher.
        KStream<String, ParseResult> parsed = raw.mapValues(rawJson -> {
            PlaybackEvent event = JsonSerdes.parseOrNull(rawJson, PlaybackEvent.class);
            if (event == null) {
                return new ParseResult(null, "JSON illisible ou tronqué", rawJson);
            }
            String error = PlaybackValidator.validate(event);
            if (error != null) {
                return new ParseResult(null, error, rawJson);
            }
            return new ParseResult(event, null, rawJson);
        });

        // split() sépare valides / invalides (API Kafka 4.x, remplace branch())
        var branches = parsed.split(Named.as("route-"))
                .branch((key, pr) -> pr.event() == null, Branched.as("dlq"))
                .defaultBranch(Branched.as("ok"));

        // Invalides → DLQ avec raison + message original brut
        branches.get("route-dlq")
                .mapValues(pr -> JsonSerdes.toJson(new DlqMessage(pr.error(), pr.raw())))
                .to(Topics.DLQ, Produced.with(Serdes.String(), Serdes.String()));

        // Valides → suite du pipeline
        KStream<String, PlaybackEvent> valid = branches.get("route-ok")
                .mapValues(ParseResult::event);

        // ==== BINGE-2 — Compteur de vues par contenu (2 pts) ====
        // On compte les PLAY par content_id avec dédoublonnage par event_id.
        // selectKey change la clé de user_id → content_id (repartitionnement automatique).

        KStream<String, PlaybackEvent> playsByContent = valid
                .filter((k, e) -> "PLAY".equals(e.eventType()))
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
        KStream<String, EnrichedPlay> enriched = playsByContent.leftJoin(
                catalog,
                (key, event) -> event.contentId(),
                (event, cat) -> new EnrichedPlay(
                        event.contentId(),
                        cat != null ? cat.title() : "INCONNU",
                        cat != null ? cat.genre() : "INCONNU"));

        TimeWindows hopping = TimeWindows
                .ofSizeAndGrace(Duration.ofMinutes(10), Duration.ofMinutes(5))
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
                .selectKey((k, e) -> e.contentId() + "|" + e.region())
                .groupByKey(Grouped.with(Serdes.String(), JsonSerdes.of(PlaybackEvent.class)))
                .windowedBy(TimeWindows.ofSizeAndGrace(Duration.ofMinutes(1), Duration.ofMinutes(5)))
                .count(Materialized.<String, Long, WindowStore<Bytes, byte[]>>as("buffering-store")
                        .withKeySerde(Serdes.String()).withValueSerde(Serdes.Long()))
                .toStream()
                .filter((wk, count) -> count != null && count > 30)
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
                .map((wk, agg) -> KeyValue.pair(wk.key(), JsonSerdes.toJson(Map.of(
                        "user_id", agg.getUserId(),
                        "session_start", String.valueOf(agg.getSessionStart()),
                        "session_end", String.valueOf(agg.getSessionEnd()),
                        "duration_seconds", agg.durationSeconds(),
                        "events", agg.getEventCount(),
                        "last_content_id", agg.getLastContentId()))))
                .to(Topics.SESSIONS, Produced.with(Serdes.String(), Serdes.String()));
    }

    // --- Types internes (le minimum nécessaire) ---

    /** Résultat du parsing+validation. event != null = valide. */
    record ParseResult(PlaybackEvent event, String error, String raw) {}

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
