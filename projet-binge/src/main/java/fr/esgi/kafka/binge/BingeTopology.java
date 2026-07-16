package fr.esgi.kafka.binge;

import com.fasterxml.jackson.databind.JsonNode;
import fr.esgi.kafka.binge.common.JsonSerdes;
import fr.esgi.kafka.binge.model.PlaybackEvent;
import fr.esgi.kafka.binge.validation.PlaybackEventValidator;
import fr.esgi.kafka.binge.validation.PlaybackEventValidator.Outcome;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Branched;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Named;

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

        // Sanity check de demarrage : verifiez la connexion au cluster,
        // puis SUPPRIMEZ ce peek (il pollue les logs et coute cher).
        raw.peek((key, value) -> System.out.println("[binge] " + key + " -> " + value));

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
        // BINGE-3 - Top tendances par genre (fenetres + jointure catalogue)
        //                                               -> Topics.TRENDING
        // BINGE-4 - Alerte qualite "buffering storm"    -> Topics.ALERTS_QOE
        // BINGE-5 - Sessions utilisateur (session windows) -> Topics.SESSIONS
        // BINGE-6 (bonus) - API REST Interactive Queries (cf. README)
    }
}
