package fr.esgi.kafka.binge.model;

import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * Agrégat pour les sessions de visionnage par utilisateur (BINGE-5).
 * Utilisé dans des session windows avec un gap d'inactivité de 30 min.
 *
 * Le sessionMerger fusionne deux sessions lorsqu'un événement arrive
 * entre deux sessions existantes.
 */
public class SessionAggregate {

    @JsonProperty("user_id")
    private String userId;

    @JsonProperty("session_start")
    private String sessionStart;

    @JsonProperty("session_end")
    private String sessionEnd;

    @JsonProperty("event_count")
    private long eventCount;

    @JsonProperty("last_content_id")
    private String lastContentId;

    public SessionAggregate() {
        this.userId = "";
        this.eventCount = 0;
        this.lastContentId = "";
    }

    public SessionAggregate(String userId, String sessionStart, String sessionEnd,
                            long eventCount, String lastContentId) {
        this.userId = userId;
        this.sessionStart = sessionStart;
        this.sessionEnd = sessionEnd;
        this.eventCount = eventCount;
        this.lastContentId = lastContentId;
    }

    /** Ajoute un événement à la session. */
    public SessionAggregate add(String userId, String timestamp, String contentId) {
        this.userId = userId;
        if (this.sessionStart == null || timestamp.compareTo(this.sessionStart) < 0) {
            this.sessionStart = timestamp;
        }
        if (this.sessionEnd == null || timestamp.compareTo(this.sessionEnd) > 0) {
            this.sessionEnd = timestamp;
            this.lastContentId = contentId;
        }
        this.eventCount++;
        return this;
    }

    /** Fusionne deux sessions (appelé par le sessionMerger de Kafka Streams). */
    public static SessionAggregate merge(SessionAggregate s1, SessionAggregate s2) {
        String start = s1.sessionStart;
        String end = s1.sessionEnd;
        String lastContent = s1.lastContentId;

        if (s2.sessionStart != null && (start == null || s2.sessionStart.compareTo(start) < 0)) {
            start = s2.sessionStart;
        }
        if (s2.sessionEnd != null && (end == null || s2.sessionEnd.compareTo(end) > 0)) {
            end = s2.sessionEnd;
            lastContent = s2.lastContentId;
        }

        return new SessionAggregate(
                s1.userId.isEmpty() ? s2.userId : s1.userId,
                start,
                end,
                s1.eventCount + s2.eventCount,
                lastContent
        );
    }

    /** Durée de la session en secondes. */
    public long durationSeconds() {
        if (sessionStart == null || sessionEnd == null) return 0;
        try {
            var startInstant = java.time.Instant.parse(sessionStart);
            var endInstant = java.time.Instant.parse(sessionEnd);
            return java.time.Duration.between(startInstant, endInstant).getSeconds();
        } catch (Exception e) {
            return 0;
        }
    }

    public String getUserId() { return userId; }
    public void setUserId(String userId) { this.userId = userId; }
    public String getSessionStart() { return sessionStart; }
    public void setSessionStart(String sessionStart) { this.sessionStart = sessionStart; }
    public String getSessionEnd() { return sessionEnd; }
    public void setSessionEnd(String sessionEnd) { this.sessionEnd = sessionEnd; }
    public long getEventCount() { return eventCount; }
    public void setEventCount(long eventCount) { this.eventCount = eventCount; }
    public String getLastContentId() { return lastContentId; }
    public void setLastContentId(String lastContentId) { this.lastContentId = lastContentId; }
}
