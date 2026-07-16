package fr.esgi.kafka.binge.validation;

import com.fasterxml.jackson.databind.JsonNode;
import fr.esgi.kafka.binge.model.PlaybackEvent;

import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.Set;

/**
 * Validateur métier pour les événements de lecture vidéo.
 *
 * Travaille sur un {@link JsonNode} (arbre JSON brut) plutôt que sur un
 * objet déjà désérialisé. Avantage : on peut diagnostiquer précisément
 * le champ fautif même quand le type est incorrect (ex. "position_seconds": "douze").
 *
 * Retourne un {@link Outcome} encapsulant soit l'événement valide,
 * soit la raison du rejet — jamais les deux à la fois.
 */
public final class PlaybackValidator {

    private PlaybackValidator() {
    }

    private static final Set<String> VALID_EVENT_TYPES =
            Set.of("PLAY", "PAUSE", "HEARTBEAT", "BUFFERING", "STOP");

    private static final Set<String> VALID_DEVICES =
            Set.of("TV", "MOBILE", "WEB", "CONSOLE");

    private static final Set<String> VALID_REGIONS =
            Set.of("EU-FR", "EU-DE", "EU-ES", "US-EAST", "US-WEST", "APAC");

    /**
     * Résultat de la validation. Exactement un des deux champs est non-null.
     *   - event non-null → message valide, prêt pour le pipeline.
     *   - reason non-null → message invalide, à router vers la DLQ.
     */
    public record Outcome(PlaybackEvent event, String reason) {
        public boolean isValid() { return reason == null; }
        public static Outcome ok(PlaybackEvent e) { return new Outcome(e, null); }
        public static Outcome rejected(String r) { return new Outcome(null, r); }
    }

    /**
     * Valide un arbre JSON brut.
     * @param node résultat de {@code JsonSerdes.parseTree(rawJson)}, peut être null.
     * @return Outcome valide ou raison de rejet.
     */
    public static Outcome validate(JsonNode node) {
        if (node == null) {
            return Outcome.rejected("JSON illisible ou tronqué");
        }

        // --- Champs textuels requis (présent, non-null, de type string, non vide) ---
        String err;
        if ((err = checkRequiredText(node, "event_id")) != null) return Outcome.rejected(err);
        if ((err = checkRequiredText(node, "event_type")) != null) return Outcome.rejected(err);
        if ((err = checkRequiredText(node, "user_id")) != null) return Outcome.rejected(err);
        if ((err = checkRequiredText(node, "content_id")) != null) return Outcome.rejected(err);
        if ((err = checkRequiredText(node, "device")) != null) return Outcome.rejected(err);
        if ((err = checkRequiredText(node, "region")) != null) return Outcome.rejected(err);

        // --- Enums (le champ existe déjà, on vérifie la valeur) ---
        String eventType = node.get("event_type").asText();
        if (!VALID_EVENT_TYPES.contains(eventType))
            return Outcome.rejected("Enum inconnue pour event_type : " + eventType);

        String device = node.get("device").asText();
        if (!VALID_DEVICES.contains(device))
            return Outcome.rejected("Enum inconnue pour device : " + device);

        String region = node.get("region").asText();
        if (!VALID_REGIONS.contains(region))
            return Outcome.rejected("Enum inconnue pour region : " + region);

        // --- position_seconds : entier ≥ 0 ---
        if ((err = checkPositionSeconds(node)) != null) return Outcome.rejected(err);

        // --- timestamp : chaîne parsable en ISO-8601 ---
        if ((err = checkTimestamp(node)) != null) return Outcome.rejected(err);

        // --- bitrate_kbps (optionnel mais doit être un entier si présent) ---
        Integer bitrateKbps = null;
        JsonNode brNode = node.get("bitrate_kbps");
        if (brNode != null && !brNode.isNull()) {
            if (!brNode.isIntegralNumber())
                return Outcome.rejected("Mauvais type : bitrate_kbps");
            bitrateKbps = brNode.asInt();
        }

        // --- Construction de l'objet validé ---
        PlaybackEvent event = new PlaybackEvent(
                node.get("event_id").asText(),
                eventType,
                node.get("user_id").asText(),
                node.get("content_id").asText(),
                device,
                region,
                node.get("position_seconds").asInt(),
                bitrateKbps,
                node.get("timestamp").asText());

        return Outcome.ok(event);
    }

    /** Vérifie qu'un champ est présent, non-null, de type texte et non vide. */
    private static String checkRequiredText(JsonNode node, String field) {
        if (!node.has(field)) return "Champ requis absent : " + field;
        JsonNode value = node.get(field);
        if (value.isNull()) return "Champ requis null : " + field;
        if (!value.isTextual()) return "Mauvais type pour " + field;
        if (value.asText().isBlank()) return "Champ requis vide : " + field;
        return null;
    }

    /** Vérifie position_seconds : présent, entier, ≥ 0. */
    private static String checkPositionSeconds(JsonNode node) {
        if (!node.has("position_seconds")) return "Champ requis absent : position_seconds";
        JsonNode value = node.get("position_seconds");
        if (value.isNull()) return "Champ requis null : position_seconds";
        if (!value.isIntegralNumber()) return "Mauvais type : position_seconds";
        if (value.asInt() < 0) return "Valeur hors bornes : position_seconds = " + value.asInt();
        return null;
    }

    /** Vérifie timestamp : présent, texte, parsable ISO-8601. */
    private static String checkTimestamp(JsonNode node) {
        if (!node.has("timestamp")) return "Champ requis absent : timestamp";
        JsonNode value = node.get("timestamp");
        if (value.isNull()) return "Champ requis null : timestamp";
        if (!value.isTextual()) return "Mauvais type : timestamp";
        try {
            Instant.parse(value.asText());
        } catch (DateTimeParseException e) {
            return "Timestamp illisible (non ISO-8601) : " + value.asText();
        }
        return null;
    }
}
