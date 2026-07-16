package fr.esgi.kafka.binge.model;

import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * Enveloppe pour les messages envoyés dans la Dead Letter Queue (DLQ).
 * Contient la raison du rejet et le message original brut.
 */
public record DlqMessage(
        @JsonProperty("reason") String reason,
        @JsonProperty("raw") String raw) {
}
