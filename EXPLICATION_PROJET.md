# 📖 Projet BINGE — Tout comprendre pour l'oral

## Vue d'ensemble

On a une plateforme VOD (type Netflix). Les lecteurs vidéo envoient des événements
(`PLAY`, `PAUSE`, `HEARTBEAT`, `BUFFERING`, `STOP`) dans un topic Kafka.
Notre appli Java lit ces événements et produit 5 résultats dans 5 topics de sortie.

```
                         binge.playback.events
                                │
                         ┌──────┴──────┐
                         │  Notre app  │
                         └──┬──┬──┬──┬─┘
                            │  │  │  │
            ┌───────────────┤  │  │  └──────────────┐
            ▼               ▼  ▼  ▼                 ▼
       grpXX.binge.    .views  .trending  .alerts   .sessions
           dlq        .by-title           .qoe
```

---

## Les fichiers — qui fait quoi

```
Fichiers fournis (on n'y touche pas) :
  BingeApplication.java   → lance l'appli, configure Kafka
  Topics.java             → noms des topics (entrées + sorties)
  JsonSerdes.java         → utilitaire pour lire/écrire du JSON
  PlaybackEvent.java      → structure d'un événement vidéo
  CatalogItem.java        → structure d'une fiche catalogue

Fichiers qu'on a écrits :
  BingeTopology.java      → ★ LE fichier principal, tout le pipeline
  PlaybackValidator.java  → vérifie que chaque champ est correct
  DlqMessage.java         → format des messages rejetés
  ViewCountAggregate.java → compteur de vues avec dédoublonnage
  SessionAggregate.java   → reconstruction des sessions utilisateur
```

---

## Fichier par fichier, annoté

---

### 1. `DlqMessage.java` — le format des rejets (BINGE-1)

```java
public record DlqMessage(
        @JsonProperty("reason") String reason,   // ← pourquoi on rejette
        @JsonProperty("raw") String raw) {        // ← le message original tel quel
}
```

**C'est quoi ?** Un record Java (comme un objet avec 2 champs, immuable).
Quand on rejette un message, on met dans la DLQ :
- `reason` : la raison du rejet (ex: "Champ requis absent : user_id")
- `raw` : le message original brut (pour pouvoir le re-traiter plus tard)

**Exemple de sortie :**
```json
{"reason": "Enum inconnue pour event_type : PLAYY", "raw": "{\"event_id\":\"ev-123\", ...}"}
```

---

### 2. `PlaybackValidator.java` — la validation métier (BINGE-1)

Ce fichier vérifie qu'un événement est correct **après** avoir réussi le parsing JSON.

```java
// Les valeurs autorisées pour chaque enum (copiées du README)
Set.of("PLAY", "PAUSE", "HEARTBEAT", "BUFFERING", "STOP")  // event_type
Set.of("TV", "MOBILE", "WEB", "CONSOLE")                    // device
Set.of("EU-FR", "EU-DE", "EU-ES", "US-EAST", "US-WEST", "APAC")  // region
```

**Ce qu'il vérifie, dans l'ordre :**

| Vérification | Exemple de rejet |
|---|---|
| `event_id` présent et non vide | `"event_id": null` |
| `event_type` présent et non vide | champ absent |
| `user_id` présent et non vide | `"user_id": ""` |
| `content_id` présent et non vide | champ absent |
| `device` présent et non vide | `"device": null` |
| `region` présent et non vide | champ absent |
| `timestamp` présent et non vide | champ absent |
| `event_type` dans la liste autorisée | `"event_type": "PLAYY"` |
| `device` dans la liste autorisée | `"device": "PHONE"` |
| `region` dans la liste autorisée | `"region": "MARS"` |
| `position_seconds >= 0` (si présent) | `"position_seconds": -1` |
| `timestamp` lisible en ISO-8601 | `"timestamp": "hier a 15h"` |

**Retourne :** `null` si tout va bien, ou le message d'erreur sinon.

---

### 3. `BingeTopology.java` — le pipeline complet

C'est **LE** fichier important. Il contient toute la logique des 5 tickets.
Je le découpe bloc par bloc :

---

#### BINGE-1 — Ingestion fiable (8 pts)

> **But :** lire les messages, séparer les bons des mauvais, envoyer les mauvais en DLQ.

```java
// ① On lit le flux brut. La clé c'est le user_id, la valeur c'est du JSON (ou pas).
//    On lit en String parce qu'on ne sait PAS ENCORE si c'est du JSON valide.
KStream<String, String> raw = builder.stream(
        Topics.PLAYBACK_EVENTS,
        Consumed.with(Serdes.String(), Serdes.String()));
```

```java
// ② Pour chaque message, on essaie de le parser puis de le valider.
//    parseOrNull = si le JSON est cassé, retourne null au lieu de CRASHER.
//    C'est ça qui nous protège du "poison pill".
KStream<String, ParseResult> parsed = raw.mapValues(rawJson -> {
    PlaybackEvent event = JsonSerdes.parseOrNull(rawJson, PlaybackEvent.class);
    if (event == null) {
        // JSON cassé, tronqué, vide → on note l'erreur
        return new ParseResult(null, "JSON illisible ou tronqué", rawJson);
    }
    String error = PlaybackValidator.validate(event);
    if (error != null) {
        // JSON lisible MAIS champ invalide → on note l'erreur
        return new ParseResult(null, error, rawJson);
    }
    // Tout est bon !
    return new ParseResult(event, null, rawJson);
});
```

> **`ParseResult`** c'est juste un conteneur avec 3 champs :
> - `event` = l'événement parsé (ou null si invalide)
> - `error` = la raison du rejet (ou null si valide)
> - `raw` = le message original brut (toujours présent)

```java
// ③ On sépare en 2 branches : les invalides vont en DLQ, les valides continuent.
//    split() est la nouvelle API de Kafka 4.x (l'ancienne branch() a disparu).
var branches = parsed.split(Named.as("route-"))
        .branch((key, pr) -> pr.event() == null, Branched.as("dlq"))  // event null = invalide
        .defaultBranch(Branched.as("ok"));                             // sinon = valide

// ④ Les invalides → DLQ
branches.get("route-dlq")
        .mapValues(pr -> JsonSerdes.toJson(new DlqMessage(pr.error(), pr.raw())))
        .to(Topics.DLQ, ...);

// ⑤ Les valides → on extrait l'événement pour la suite
KStream<String, PlaybackEvent> valid = branches.get("route-ok")
        .mapValues(ParseResult::event);
```

> **Vocabulaire :**
> - **DLQ** = Dead Letter Queue = la poubelle propre. On y met les messages rejetés avec la raison.
> - **Poison pill** = un message qui fait crasher l'appli en boucle si on ne le gère pas.
> - **split()** = séparer un flux en plusieurs branches selon une condition.

---

#### BINGE-2 — Compteur de vues (2 pts)

> **But :** compter combien de fois chaque vidéo a été lancée (PLAY), sans compter les doublons.

```java
// ① On ne garde que les PLAY et on change la clé : user_id → content_id
//    Pourquoi changer la clé ? Parce qu'on veut grouper PAR VIDÉO, pas par user.
//    selectKey déclenche un "repartitionnement" = Kafka redistribue les messages
//    pour que tous les messages du même content_id atterrissent sur la même partition.
KStream<String, PlaybackEvent> playsByContent = valid
        .filter((k, e) -> "PLAY".equals(e.eventType()))   // que les PLAY
        .selectKey((k, e) -> e.contentId());                // clé = content_id

// ② On groupe par content_id et on agrège avec un compteur qui dédoublonne.
//    aggregate() nous permet d'utiliser notre ViewCountAggregate (un objet custom).
//    Pourquoi pas count() ? Parce que count() ne sait pas dédoublonner.
KTable<String, ViewCountAggregate> viewCounts = playsByContent
        .groupByKey(...)
        .aggregate(
            ViewCountAggregate::new,           // au début c'est un compteur vide
            (contentId, event, agg) -> {       // pour chaque PLAY qui arrive :
                agg.setContentId(contentId);
                return agg.add(event.eventId()); // on tente d'ajouter l'event_id
            },
            Materialized.as("views-store")...  // stocké dans un state store nommé
        );

// ③ On publie le résultat dans le topic de sortie
viewCounts.toStream()
        .mapValues(a -> JsonSerdes.toJson(Map.of(
            "content_id", a.getContentId(),
            "count", a.getCount())))           // juste content_id + count
        .to(Topics.VIEWS_BY_TITLE, ...);
```

> **Vocabulaire :**
> - **KTable** = une table qui se met à jour à chaque message (comme un tableau vivant)
> - **aggregate** = accumuler un résultat au fur et à mesure (ici : un compteur)
> - **state store** = l'endroit où Kafka Streams stocke l'état de la KTable (sur disque)
> - **Materialized.as("views-store")** = on nomme le state store pour pouvoir le requêter

---

### `ViewCountAggregate.java` — le dédoublonnage (BINGE-2)

```java
public class ViewCountAggregate {
    private String contentId;             // quelle vidéo
    private long count;                   // combien de vues
    private Set<String> seenEventIds;     // les event_id déjà comptés

    public ViewCountAggregate add(String eventId) {
        if (seenEventIds.contains(eventId)) {
            return this;               // ← DOUBLON : on ne compte PAS
        }
        seenEventIds.add(eventId);     // on note qu'on l'a vu
        count++;                       // on incrémente
        return this;
    }
}
```

**Comment ça marche ?** On garde en mémoire tous les `event_id` qu'on a déjà comptés
dans un `HashSet`. Quand un doublon arrive (même `event_id`), on le reconnaît et on
n'incrémente pas le compteur. Simple et efficace.

**Limite :** le Set grandit sans fin. À l'échelle du projet (~50 PLAYs par vidéo),
ça ne pose aucun problème. En production, on utiliserait un BloomFilter ou un state
store avec TTL.

---

#### BINGE-3 — Top tendances par genre (3 pts)

> **But :** toutes les minutes, savoir quelles vidéos sont les plus vues, avec titre et genre.

```java
// ① On charge le catalogue comme GlobalKTable.
//    GlobalKTable = une copie COMPLÈTE du catalogue répliquée sur chaque instance.
//    Pourquoi Global et pas KTable ? Parce que notre flux a pour clé content_id
//    mais le catalogue a ses propres partitions — pas de co-partitionnement possible.
GlobalKTable<String, CatalogItem> catalog = builder.globalTable(
        Topics.CATALOG, ...);

// ② On enrichit chaque PLAY avec le titre et le genre du catalogue.
//    leftJoin = si la vidéo n'est PAS dans le catalogue, on met "INCONNU"
//    (au lieu de perdre silencieusement l'événement avec un join normal).
KStream<String, EnrichedPlay> enriched = playsByContent.leftJoin(
        catalog,
        (key, event) -> event.contentId(),    // on joint sur content_id
        (event, cat) -> new EnrichedPlay(
                event.contentId(),
                cat != null ? cat.title() : "INCONNU",   // titre ou INCONNU
                cat != null ? cat.genre() : "INCONNU"));  // genre ou INCONNU

// ③ Fenêtre hopping : taille 10 min, avance 1 min, grâce 5 min.
//    Hopping = fenêtres qui se CHEVAUCHENT.
//    → À chaque minute, on a "le top des 10 dernières minutes".
//    Grace 5 min = on accepte les événements en retard de max 5 min.
TimeWindows hopping = TimeWindows
        .ofSizeAndGrace(Duration.ofMinutes(10), Duration.ofMinutes(5))
        .advanceBy(Duration.ofMinutes(1));

// ④ On agrège : on compte les PLAY par content_id dans chaque fenêtre,
//    en gardant titre + genre dans l'agrégat (sinon on les perd après count()).
enriched.groupByKey(...)
        .windowedBy(hopping)
        .aggregate(TrendingAgg::new, ...)   // TrendingAgg stocke contentId+title+genre+count
        .toStream()
        .map(...)   // on sort : content_id, title, genre, count, window_start, window_end
        .to(Topics.TRENDING, ...);
```

> **`TrendingAgg`** = un petit objet qui stocke `contentId`, `title`, `genre`, `count`.
> À chaque PLAY, on incrémente `count` et on garde les infos du catalogue.
> C'est tout.

> **Vocabulaire :**
> - **Hopping window** = fenêtre glissante qui se chevauche. Taille 10 min, avance 1 min = chaque événement tombe dans 10 fenêtres.
> - **Tumbling window** = fenêtre fixe qui ne se chevauche PAS.
> - **Grace period** = combien de temps on tolère un retardataire avant de fermer la fenêtre.
> - **GlobalKTable** = table répliquée partout ≠ **KTable** = table partitionnée.

---

#### BINGE-4 — Alerte buffering storm (3 pts)

> **But :** alerter quand une vidéo a plus de 30 bufferings en 1 minute dans une région.

```java
// ① On garde que les BUFFERING
// ② On crée une clé composite content_id|region (ex: "c-0007|EU-FR")
// ③ Fenêtre tumbling 1 min = une fenêtre par minute, pas de chevauchement
// ④ count() = on compte simplement (pas besoin de dédoublonnage ici)
// ⑤ filter : on ne garde que les fenêtres où count > 30
// ⑥ On publie l'alerte

valid.filter((k, e) -> "BUFFERING".equals(e.eventType()))       // ① que les BUFFERING
    .selectKey((k, e) -> e.contentId() + "|" + e.region())       // ② clé composite
    .groupByKey(...)
    .windowedBy(TimeWindows.ofSizeAndGrace(                      // ③ tumbling 1 min
        Duration.ofMinutes(1), Duration.ofMinutes(5)))
    .count(...)                                                   // ④ compter
    .toStream()
    .filter((wk, count) -> count != null && count > 30)           // ⑤ seuil > 30
    .map((wk, count) -> {
        String[] parts = wk.key().split("\\|", 2);               // ⑥ extraire content_id et region
        return KeyValue.pair(wk.key(), JsonSerdes.toJson(Map.of(
                "content_id", parts[0],
                "region", parts[1],
                "buffering_count", count,
                "window_start", wk.window().startTime().toString(),
                "window_end", wk.window().endTime().toString())));
    })
    .to(Topics.ALERTS_QOE, ...);
```

> **Pourquoi `count()` suffit ici et pas pour BINGE-2 ?**
> Parce qu'on n'a pas besoin de dédoublonner les BUFFERING (la consigne ne le demande pas).
> `count()` est plus simple qu'un agrégat custom.

> **Pourquoi tumbling et pas hopping ?**
> La consigne dit "30 par minute". Tumbling = 1 fenêtre par minute, c'est la traduction directe.

---

#### BINGE-5 — Sessions de visionnage (2 pts)

> **But :** reconstituer quand un utilisateur s'assoit pour regarder et quand il part.
> Une session se ferme après 30 min sans activité.

```java
// La clé du flux est déjà user_id → pas besoin de selectKey !

valid.groupByKey(...)
    .windowedBy(SessionWindows.ofInactivityGapWithNoGrace(  // gap 30 min, pas de grâce
        Duration.ofMinutes(30)))
    .aggregate(
        SessionAggregate::new,                               // objet session vide au début
        (userId, event, agg) ->                              // pour chaque événement :
            agg.add(userId, event.timestamp(), event.contentId()),
        (key, s1, s2) -> SessionAggregate.merge(s1, s2),     // ← FUSION de sessions
        Materialized.as("sessions-store")...)
    .toStream()
    .filter((wk, agg) -> agg != null && agg.getEventCount() > 0)
    .map(...)   // on sort : user_id, session_start, session_end, duration_seconds, events
    .to(Topics.SESSIONS, ...);
```

> **Qu'est-ce qu'une session window ?**
> Pas de taille fixe. La fenêtre grandit à chaque événement. Elle se ferme quand
> rien n'arrive pendant 30 min.
>
> **Exemple :** PLAY à 20h00, HEARTBEAT à 20h01, STOP à 20h05, puis silence.
> → Session de 20h00 à 20h05 (5 min, 3 événements). Elle se ferme à 20h35.
>
> **Pourquoi un merger ?** Si un événement arrive entre deux sessions existantes,
> Kafka Streams les fusionne en une seule. Le merger combine les deux agrégats.
>
> **Pourquoi NoGrace ?** Un événement vieux de 2h ne doit pas rouvrir une session
> fermée. Sans grâce = on l'ignore. C'est le comportement souhaité.

---

### `SessionAggregate.java` — reconstruction de sessions (BINGE-5)

```java
public class SessionAggregate {
    private String userId;          // qui regarde
    private String sessionStart;    // début de session (plus ancien timestamp)
    private String sessionEnd;      // fin de session (plus récent timestamp)
    private long eventCount;        // nombre d'événements dans la session
    private String lastContentId;   // dernière vidéo regardée

    // Ajoute un événement à la session
    public SessionAggregate add(String userId, String timestamp, String contentId) {
        this.userId = userId;
        // Si ce timestamp est AVANT le début actuel → nouveau début
        if (this.sessionStart == null || timestamp < this.sessionStart)
            this.sessionStart = timestamp;
        // Si ce timestamp est APRÈS la fin actuelle → nouvelle fin
        if (this.sessionEnd == null || timestamp > this.sessionEnd) {
            this.sessionEnd = timestamp;
            this.lastContentId = contentId;  // dernière vidéo = celle du timestamp le plus récent
        }
        this.eventCount++;
        return this;
    }

    // Fusionne deux sessions (quand Kafka Streams les combine)
    public static SessionAggregate merge(SessionAggregate s1, SessionAggregate s2) {
        return new SessionAggregate(
            userId,
            min(s1.start, s2.start),           // début = le plus ancien
            max(s1.end, s2.end),               // fin = le plus récent
            s1.eventCount + s2.eventCount,     // on additionne les compteurs
            lastContent                        // celui du timestamp le plus récent
        );
    }

    // Calcule la durée de la session en secondes
    public long durationSeconds() {
        return Duration.between(
            Instant.parse(sessionStart),
            Instant.parse(sessionEnd)
        ).getSeconds();
    }
}
```

---

## Résumé : ticket → code → topic de sortie

| Ticket | Points | Fichiers concernés | Topic de sortie | Ce que ça produit |
|---|---|---|---|---|
| BINGE-1 | **8** | BingeTopology (lignes 28-61), PlaybackValidator, DlqMessage | `grpXX.binge.dlq` | Messages rejetés avec raison |
| BINGE-2 | +2 | BingeTopology (lignes 63-82), ViewCountAggregate | `grpXX.binge.views.by-title` | `{"content_id": "c-0007", "count": 42}` |
| BINGE-3 | +3 | BingeTopology (lignes 84-122), EnrichedPlay, TrendingAgg | `grpXX.binge.trending` | `{"content_id": "c-0007", "title": "Apnee", "genre": "THRILLER", "count": 15, "window_start": "...", "window_end": "..."}` |
| BINGE-4 | +3 | BingeTopology (lignes 124-146) | `grpXX.binge.alerts.qoe` | `{"content_id": "c-0007", "region": "EU-FR", "buffering_count": 45, ...}` |
| BINGE-5 | +2 | BingeTopology (lignes 148-172), SessionAggregate | `grpXX.binge.sessions` | `{"user_id": "u-0042", "duration_seconds": 300, "events": 12, ...}` |

---

## Glossaire rapide pour l'oral

| Terme | Signification simple |
|---|---|
| **KStream** | Un flux de messages (comme un tuyau où les messages passent) |
| **KTable** | Un tableau qui se met à jour à chaque message |
| **GlobalKTable** | Un tableau copié en entier sur chaque instance de l'appli |
| **Topic** | Une file de messages dans Kafka (comme un dossier de mails) |
| **Partition** | Un morceau d'un topic (pour paralléliser) |
| **State store** | Un stockage local où Kafka Streams garde ses agrégats |
| **Serde** | Serializer + Deserializer = comment transformer un objet en bytes et vice-versa |
| **DLQ** | Dead Letter Queue = poubelle propre pour les messages rejetés |
| **Poison pill** | Message qui fait crasher l'appli en boucle si mal géré |
| **Grace period** | Temps toléré pour les retardataires avant de fermer une fenêtre |
| **Repartitionnement** | Quand on change la clé (`selectKey`), Kafka redistribue les messages |
| **Tumbling window** | Fenêtre fixe (ex: [0-1min], [1-2min]) — pas de chevauchement |
| **Hopping window** | Fenêtre glissante (ex: taille 10min, avance 1min) — chevauchement |
| **Session window** | Fenêtre qui grandit tant qu'il y a de l'activité, se ferme après un silence |
| **`split()`** | Séparer un flux en branches (remplace `branch()` supprimé en Kafka 4.0) |
| **`leftJoin`** | Jointure qui garde les messages même si la table n'a pas de correspondance |
| **`aggregate`** | Accumuler un résultat au fur et à mesure (compteur, somme, etc.) |
