package fr.esgi.kafka.binge.validation;

import com.fasterxml.jackson.databind.JsonNode;
import fr.esgi.kafka.binge.model.PlaybackEvent;

import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.Set;

public final class PlaybackEventValidator {

    private static final Set<String> EVENT_TYPES = Set.of("PLAY", "PAUSE", "HEARTBEAT", "BUFFERING", "STOP");
    private static final Set<String> DEVICES = Set.of("TV", "MOBILE", "WEB", "CONSOLE");
    private static final Set<String> REGIONS = Set.of("EU-FR", "EU-DE", "EU-ES", "US-EAST", "US-WEST", "APAC");

    private PlaybackEventValidator() {
    }

    /** Exactement un des deux champs est non-null. */
    public record Outcome(PlaybackEvent event, String reason) {
        public boolean isValid() {
            return reason == null;
        }

        public static Outcome ok(PlaybackEvent e) {
            return new Outcome(e, null);
        }

        public static Outcome rejected(String reason) {
            return new Outcome(null, reason);
        }
    }

    public static Outcome validate(JsonNode node) {
        if (node == null) {
            return Outcome.rejected("JSON illisible, vide ou tronqué");
        }

        String err;
        if ((err = checkRequiredText(node, "event_id")) != null) return Outcome.rejected(err);
        if ((err = checkRequiredText(node, "event_type")) != null) return Outcome.rejected(err);
        if ((err = checkRequiredText(node, "user_id")) != null) return Outcome.rejected(err);
        if ((err = checkRequiredText(node, "content_id")) != null) return Outcome.rejected(err);
        if ((err = checkRequiredText(node, "device")) != null) return Outcome.rejected(err);
        if ((err = checkRequiredText(node, "region")) != null) return Outcome.rejected(err);
        if ((err = checkPositionSeconds(node)) != null) return Outcome.rejected(err);
        if ((err = checkTimestamp(node)) != null) return Outcome.rejected(err);

        String eventType = node.get("event_type").asText();
        if (!EVENT_TYPES.contains(eventType)) return Outcome.rejected("event_type inconnu: " + eventType);

        String device = node.get("device").asText();
        if (!DEVICES.contains(device)) return Outcome.rejected("device inconnu: " + device);

        String region = node.get("region").asText();
        if (!REGIONS.contains(region)) return Outcome.rejected("region inconnue: " + region);

        Integer bitrateKbps = null;
        JsonNode bitrateNode = node.get("bitrate_kbps");
        if (bitrateNode != null && !bitrateNode.isNull()) {
            if (!bitrateNode.isIntegralNumber()) return Outcome.rejected("mauvais type: bitrate_kbps");
            bitrateKbps = bitrateNode.asInt();
        }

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

    private static String checkRequiredText(JsonNode node, String field) {
        if (!node.has(field)) return "champ manquant: " + field;
        JsonNode value = node.get(field);
        if (value.isNull()) return "champ null: " + field;
        if (!value.isTextual()) return "mauvais type: " + field;
        if (value.asText().isBlank()) return "champ vide: " + field;
        return null;
    }

    private static String checkPositionSeconds(JsonNode node) {
        if (!node.has("position_seconds")) return "champ manquant: position_seconds";
        JsonNode value = node.get("position_seconds");
        if (value.isNull()) return "champ null: position_seconds";
        if (!value.isIntegralNumber()) return "mauvais type: position_seconds";
        if (value.asInt() < 0) return "position_seconds hors bornes: " + value.asInt();
        return null;
    }

    private static String checkTimestamp(JsonNode node) {
        if (!node.has("timestamp")) return "champ manquant: timestamp";
        JsonNode value = node.get("timestamp");
        if (value.isNull()) return "champ null: timestamp";
        if (!value.isTextual()) return "mauvais type: timestamp";
        try {
            Instant.parse(value.asText());
        } catch (DateTimeParseException e) {
            return "timestamp illisible: " + value.asText();
        }
        return null;
    }
}