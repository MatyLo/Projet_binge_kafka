package fr.esgi.kafka.binge.model;

import com.fasterxml.jackson.annotation.JsonProperty;

/** Valeur publiée dans <grp>.binge.views.by-title (BINGE-2). */
public record ViewCount(
        @JsonProperty("content_id") String contentId,
        @JsonProperty("view_count") long viewCount) {
}
