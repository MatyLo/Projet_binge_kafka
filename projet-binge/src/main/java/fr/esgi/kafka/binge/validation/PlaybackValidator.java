package fr.esgi.kafka.binge.validation;

import fr.esgi.kafka.binge.model.PlaybackEvent;

import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.Set;

/**
 * Validateur métier pour les événements de lecture vidéo.
 * Vérifie la présence et la cohérence de chaque champ selon les spécifications
 * du README (section Topics et formats / Anomalies).
 *
 * Retourne null si l'événement est valide, ou un message d'erreur descriptif sinon.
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
     * Valide un PlaybackEvent déjà parsé (non null).
     *
     * @return null si valide, sinon le message d'erreur
     */
    public static String validate(PlaybackEvent event) {
        // --- Champs requis non null et non vides ---
        if (isBlank(event.eventId())) {
            return "Champ requis absent ou vide : event_id";
        }
        if (isBlank(event.eventType())) {
            return "Champ requis absent ou vide : event_type";
        }
        if (isBlank(event.userId())) {
            return "Champ requis absent ou vide : user_id";
        }
        if (isBlank(event.contentId())) {
            return "Champ requis absent ou vide : content_id";
        }
        if (isBlank(event.device())) {
            return "Champ requis absent ou vide : device";
        }
        if (isBlank(event.region())) {
            return "Champ requis absent ou vide : region";
        }
        if (isBlank(event.timestamp())) {
            return "Champ requis absent ou vide : timestamp";
        }

        // --- Enums ---
        if (!VALID_EVENT_TYPES.contains(event.eventType())) {
            return "Enum inconnue pour event_type : " + event.eventType();
        }
        if (!VALID_DEVICES.contains(event.device())) {
            return "Enum inconnue pour device : " + event.device();
        }
        if (!VALID_REGIONS.contains(event.region())) {
            return "Enum inconnue pour region : " + event.region();
        }

        // --- Bornes numériques ---
        if (event.positionSeconds() != null && event.positionSeconds() < 0) {
            return "Valeur hors bornes : position_seconds = " + event.positionSeconds();
        }

        // --- Timestamp ISO-8601 parsable ---
        try {
            Instant.parse(event.timestamp());
        } catch (DateTimeParseException e) {
            return "Timestamp illisible (non ISO-8601) : " + event.timestamp();
        }

        return null; // valide
    }

    private static boolean isBlank(String s) {
        return s == null || s.isBlank();
    }
}
