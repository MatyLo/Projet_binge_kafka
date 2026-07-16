package fr.esgi.kafka.binge;
 
import com.fasterxml.jackson.databind.JsonNode;
import fr.esgi.kafka.binge.common.JsonSerdes;
import fr.esgi.kafka.binge.dedup.EventIdDeduplicationProcessor;
import fr.esgi.kafka.binge.model.PlaybackEvent;
import fr.esgi.kafka.binge.model.ViewCount;
import fr.esgi.kafka.binge.validation.PlaybackEventValidator;
import fr.esgi.kafka.binge.validation.PlaybackEventValidator.Outcome;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Branched;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.KTable;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Named;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.state.Stores;

import fr.esgi.kafka.binge.model.CatalogItem;
import fr.esgi.kafka.binge.model.TrendingEntry;
import org.apache.kafka.streams.kstream.GlobalKTable;
import org.apache.kafka.streams.kstream.TimeWindows;
import org.apache.kafka.streams.kstream.Windowed;

import java.time.Duration;
import java.time.Instant;
 
import java.util.Map;

/**
 * Construisez ici la topologie du projet BINGE.
 * Chaque ticket du backlog (README, section Backlog) correspond a un
 * bloc a implementer ci-dessous. Rien n'est code pour vous : les
 * commentaires rappellent seulement l'objectif et les APIs candidates.
 */
public final class BingeTopology {

    private BingeTopology() {
    }

    /** Message + son verdict de validation, pour garder le JSON brut jusqu'à la DLQ. */
    private record Validated(String rawJson, Outcome outcome) {
    }

    private record DlqEnvelope(String reason, String raw) {
    }

    public static void build(StreamsBuilder builder) {

        // Flux brut : la valeur est du JSON... quand tout va bien.
        KStream<String, String> raw = builder.stream(
                Topics.PLAYBACK_EVENTS,
                Consumed.with(Serdes.String(), Serdes.String()));

<<<<<<< HEAD

=======
        // Sanity check de demarrage : verifiez la connexion au cluster,
        // puis SUPPRIMEZ ce peek (il pollue les logs et coute cher).
        //raw.peek((key, value) -> System.out.println("[binge] " + key + " -> " + value));
>>>>>>> d380503 (b2)

        // -----------------------------------------------------------------
        // BINGE-1 - Ingestion fiable
        //   Parser chaque message (model.PlaybackEvent), le valider, puis
        //   router : valides -> suite du pipeline, invalides -> Topics.DLQ
        //   (conserver le message original et ajouter la raison du rejet).
        //   Pistes : split()/branch(), JsonSerdes.parseOrNull(...).
        // -----------------------------------------------------------------
        KStream<String, Validated> validated = raw.mapValues(json -> {
            JsonNode node = JsonSerdes.parseTree(json);
            return new Validated(json, PlaybackEventValidator.validate(node));
        });

        Map<String, KStream<String, Validated>> branches = validated
                .split(Named.as("validation-"))
                .branch((key, v) -> v.outcome().isValid(), Branched.as("valid"))
                .defaultBranch(Branched.as("invalid"));

        KStream<String, PlaybackEvent> validEvents = branches.get("validation-valid")
                .mapValues(v -> v.outcome().event());

        branches.get("validation-invalid")
                .mapValues(v -> JsonSerdes.toJson(new DlqEnvelope(v.outcome().reason(), v.rawJson())))
                .to(Topics.DLQ);

        // BINGE-2 - Compteur de vues par contenu        -> Topics.VIEWS_BY_TITLE

        // -----------------------------------------------------------------
        // Deduplication par event_id, faite une seule fois pour tout le
        // pipeline (BINGE-2, mais aussi BINGE-3/4/5 qui doivent en beneficier).
        // Voir EventIdDeduplicationProcessor pour le detail du choix
        // (WindowStore fault-tolerant plutot qu'un Set en memoire).
        // -----------------------------------------------------------------
        builder.addStateStore(Stores.windowStoreBuilder(
                Stores.persistentWindowStore(
                        EventIdDeduplicationProcessor.STORE_NAME,
                        EventIdDeduplicationProcessor.RETENTION,
                        EventIdDeduplicationProcessor.RETENTION,
                        false),
                Serdes.String(),
                Serdes.Long()));
 
        KStream<String, PlaybackEvent> deduplicated = validEvents.process(
                EventIdDeduplicationProcessor::new,
                EventIdDeduplicationProcessor.STORE_NAME);
 
        // -----------------------------------------------------------------
        // BINGE-2 - Compteur de vues par contenu -> Topics.VIEWS_BY_TITLE
        //   Un PLAY = une vue. On regroupe par content_id (repartitionnement
        //   induit par groupBy, cf. README) puis on compte via une KTable.
        // -----------------------------------------------------------------
        KTable<String, Long> viewsByTitle = deduplicated
                .filter((userId, event) -> "PLAY".equals(event.eventType()))
                .groupBy(
                        (userId, event) -> event.contentId(),
                        Grouped.with(Serdes.String(), JsonSerdes.of(PlaybackEvent.class)))
                .count(Materialized.as("views-by-title-store"));
 
        viewsByTitle.toStream()
                .map((contentId, count) -> KeyValue.pair(
                        contentId,
                        JsonSerdes.toJson(new ViewCount(contentId, count))))
                .to(Topics.VIEWS_BY_TITLE, Produced.with(Serdes.String(), Serdes.String()));
        
        
        // BINGE-3 - Top tendances par genre (fenetres + jointure catalogue)
        //                                               -> Topics.TRENDING

        // Fenêtres hopping 10 min / avance 1 min, grace period 3h (retard max
        // documenté = 180 min). Même flux dédupliqué + filtré PLAY que BINGE-2.
        KTable<Windowed<String>, Long> windowedViews = deduplicated
                .filter((userId, event) -> "PLAY".equals(event.eventType()))
                .groupBy(
                        (userId, event) -> event.contentId(),
                        Grouped.with(Serdes.String(), JsonSerdes.of(PlaybackEvent.class)))
                .windowedBy(TimeWindows
                        .ofSizeAndGrace(Duration.ofMinutes(10), Duration.ofHours(3))
                        .advanceBy(Duration.ofMinutes(1)))
                .count(Materialized.as("trending-window-store"));

        // Référentiel répliqué sur chaque instance : pas de co-partitionnement
        // requis, jointure locale, n'importe quelle clé côté flux.
        GlobalKTable<String, CatalogItem> catalog = builder.globalTable(
                Topics.CATALOG,
                Consumed.with(Serdes.String(), JsonSerdes.of(CatalogItem.class)));

        windowedViews.toStream()
                .leftJoin(
                        catalog,
                        (windowedKey, count) -> windowedKey.key(),           // sélecteur de clé pour le GlobalKTable
                        (windowedKey, count, catalogItem) -> JsonSerdes.toJson(new TrendingEntry(
                                windowedKey.key(),
                                catalogItem != null ? catalogItem.title() : "UNKNOWN",
                                catalogItem != null ? catalogItem.genre() : "UNKNOWN",
                                Instant.ofEpochMilli(windowedKey.window().start()).toString(),
                                Instant.ofEpochMilli(windowedKey.window().end()).toString(),
                                count)))
                .map((windowedKey, json) -> KeyValue.pair(windowedKey.key(), json))
                .to(Topics.TRENDING, Produced.with(Serdes.String(), Serdes.String()));
        // BINGE-4 - Alerte qualite "buffering storm"    -> Topics.ALERTS_QOE
        // BINGE-5 - Sessions utilisateur (session windows) -> Topics.SESSIONS
        // BINGE-6 (bonus) - API REST Interactive Queries (cf. README)
    }
}
