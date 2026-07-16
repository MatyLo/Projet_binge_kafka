package fr.esgi.kafka.binge.dedup;

import fr.esgi.kafka.binge.model.PlaybackEvent;
import org.apache.kafka.streams.processor.api.Processor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.state.WindowStore;
import org.apache.kafka.streams.state.WindowStoreIterator;

import java.time.Duration;
import java.time.Instant;

/**
 * Déduplique le flux d'événements valides sur {@code event_id}, avant toute
 * agrégation métier (BINGE-2, mais aussi BINGE-3/4/5 qui en héritent).
 *
 * <p>Pattern "event deduplication" (Confluent) : on garde, pour chaque
 * event_id, la trace de son dernier passage dans un {@link WindowStore}
 * fault-tolerant (backé par un changelog topic, donc résiste à un restart
 * de l'appli — contrairement à un simple Set en mémoire). Si l'event_id a
 * déjà été vu dans la fenêtre de rétention, le message est un doublon exact
 * et on le laisse tomber ; sinon on l'enregistre et on le laisse passer.
 *
 * <p>La fenêtre de rétention (4h) est volontairement plus large que le
 * retard maximum documenté dans le README (jusqu'à 180 min) : un doublon
 * arrivant en retard doit encore trouver la trace de l'original.
 */
public class EventIdDeduplicationProcessor
        implements Processor<String, PlaybackEvent, String, PlaybackEvent> {

    public static final String STORE_NAME = "playback-event-id-dedup-store";

    /** Retard max documenté = 180 min ; marge de sécurité incluse. */
    public static final Duration RETENTION = Duration.ofHours(4);

    private ProcessorContext<String, PlaybackEvent> context;
    private WindowStore<String, Long> dedupStore;

    @Override
    public void init(ProcessorContext<String, PlaybackEvent> context) {
        this.context = context;
        this.dedupStore = context.getStateStore(STORE_NAME);
    }

    @Override
    public void process(Record<String, PlaybackEvent> record) {
        String eventId = record.value().eventId();
        long timestamp = record.timestamp();

        if (isDuplicate(eventId, timestamp)) {
            // Doublon exact : on ne compte pas, on ne forward pas.
            return;
        }

        dedupStore.put(eventId, timestamp, timestamp);
        context.forward(record);
    }

    private boolean isDuplicate(String eventId, long timestamp) {
        Instant from = Instant.ofEpochMilli(timestamp - RETENTION.toMillis());
        Instant to = Instant.ofEpochMilli(timestamp + RETENTION.toMillis());
        try (WindowStoreIterator<Long> matches = dedupStore.fetch(eventId, from, to)) {
            return matches.hasNext();
        }
    }

    @Override
    public void close() {
        // Rien à libérer : le store est géré par Kafka Streams.
    }
}
