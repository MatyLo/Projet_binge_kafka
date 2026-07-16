package fr.esgi.kafka.binge.model;

import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.HashSet;
import java.util.Set;

/**
 * Agrégat pour le comptage de vues par contenu (BINGE-2).
 *
 * Dédoublonnage : on maintient un Set des event_id déjà comptés.
 * Quand un doublon arrive (même event_id), on le reconnaît et on
 * n'incrémente pas le compteur.
 *
 * Limites connues : le Set grandit indéfiniment. À l'échelle du projet
 * (~50 PLAYs par contenu), c'est négligeable. En production, on
 * remplacerait par un BloomFilter probabiliste ou un state store
 * séparé avec politique d'expiration (TTL).
 */
public class ViewCountAggregate {

    @JsonProperty("content_id")
    private String contentId;

    @JsonProperty("count")
    private long count;

    @JsonProperty("seen_event_ids")
    private Set<String> seenEventIds;

    public ViewCountAggregate() {
        this.contentId = "";
        this.count = 0;
        this.seenEventIds = new HashSet<>();
    }

    /**
     * Tente d'ajouter un PLAY. Si l'event_id est déjà dans le Set,
     * c'est un doublon : on ne compte pas.
     */
    public ViewCountAggregate add(String eventId) {
        if (seenEventIds.contains(eventId)) {
            return this; // doublon → on ignore
        }
        seenEventIds.add(eventId);
        count++;
        return this;
    }

    public String getContentId() { return contentId; }
    public void setContentId(String contentId) { this.contentId = contentId; }
    public long getCount() { return count; }
    public void setCount(long count) { this.count = count; }
    public Set<String> getSeenEventIds() { return seenEventIds; }
    public void setSeenEventIds(Set<String> seenEventIds) { this.seenEventIds = seenEventIds; }
}
