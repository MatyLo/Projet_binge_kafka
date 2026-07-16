package fr.esgi.kafka.binge.model;

import com.fasterxml.jackson.annotation.JsonProperty;

/** Valeur publiée dans <grp>.binge.trending (BINGE-3). */
public record TrendingEntry(
        @JsonProperty("content_id") String contentId,
        @JsonProperty("title") String title,
        @JsonProperty("genre") String genre,
        @JsonProperty("window_start") String windowStart,
        @JsonProperty("window_end") String windowEnd,
        @JsonProperty("view_count") long viewCount) {
}