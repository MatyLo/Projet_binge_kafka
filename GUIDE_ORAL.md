# 🎤 Guide de soutenance — Projet BINGE

> Pour chaque ticket : ce que le code fait, POURQUOI il le fait comme ça,
> et comment répondre aux questions du jury.

---

## Structure du projet

```
src/main/java/fr/esgi/kafka/binge/
├── BingeApplication.java          ← Point d'entrée + serveur HTTP (BINGE-6)
├── BingeTopology.java             ← ★ Toute la logique métier est ici
├── Topics.java                    ← Constantes des noms de topics (grp14)
├── common/
│   └── JsonSerdes.java            ← parseTree, parseOrNull, toJson, of()
├── model/
│   ├── PlaybackEvent.java         ← Record événement de lecture (fourni)
│   ├── CatalogItem.java           ← Record fiche catalogue (fourni)
│   ├── DlqMessage.java            ← ★ Record DLQ : {reason, raw}
│   ├── ViewCountAggregate.java    ★ Agrégat BINGE-2 avec dédoublonnage
│   └── SessionAggregate.java      ★ Agrégat BINGE-5 avec session merge
└── validation/
    └── PlaybackValidator.java     ★ Validation métier des champs
```

Les fichiers marqués ★ sont ceux qu'on a créés.

---

## BINGE-1 — Ingestion fiable (8 pts)

### Ce que fait le code

1. On lit le flux brut en `KStream<String, String>` (clé = user_id, valeur = JSON brut)
2. `mapValues` : `parseTree()` parse en `JsonNode`, puis `PlaybackValidator.validate()` vérifie chaque champ
3. `split()` sépare en deux branches : valides → suite, invalides → DLQ
4. La DLQ reçoit `{"reason": "...", "raw": "..."}` avec le message original brut

### Questions probables et réponses

**Q : Qu'est-ce qu'un poison pill ?**
> Un message que le désérialiseur ne peut pas lire (JSON tronqué, vide, non-JSON). Si on utilise un Serde typé directement, l'exception tue la tâche Kafka Streams qui redémarre et retombe sur le même message → boucle infinie. `parseTree()` l'évite en consommant en String, parsant en `JsonNode`, et en renvoyant `null` au lieu de crasher.

**Q : Pourquoi `parseTree()` + `JsonNode` plutôt que `parseOrNull()` directement ?**
> Avec `parseOrNull(PlaybackEvent.class)`, si un champ a le mauvais type (ex: `"position_seconds": "douze"`), Jackson échoue et on obtient juste "JSON illisible" — pas très utile. Avec `parseTree()`, on obtient un `JsonNode` (arbre brut) et on vérifie chaque champ avec `isTextual()`, `isIntegralNumber()`, etc. → messages d'erreur précis ("Mauvais type : position_seconds").

**Q : Pourquoi `split()` et pas `branch()` ?**
> L'ancienne API `branch(Predicate...)` a été supprimée en Kafka 4.0. La nouvelle API `split().branch(...).defaultBranch(...)` retourne un `Map<String, KStream>` — plus propre et typé.

**Q : Quelles anomalies gérez-vous ?**
> Toutes celles listées dans le tableau du README :
> - JSON tronqué/vide/non-JSON → `parseTree()` retourne null
> - Champ requis absent ou null → validateur vérifie avec `checkRequiredText()`
> - Mauvais type JSON (ex: `"position_seconds": "douze"`) → `isIntegralNumber()` détecte
> - Enum inconnue → on vérifie event_type ∈ {PLAY, PAUSE, HEARTBEAT, BUFFERING, STOP}
> - Valeur hors bornes → `position_seconds >= 0`
> - Timestamp illisible → `Instant.parse()` en try-catch
> - bitrate_kbps (optionnel mais doit être entier si présent)

**Q : Et les retardataires ? Les doublons ?**
> Les retardataires sont des événements **valides** (tous les champs sont corrects), ils ne vont pas en DLQ. Pour les fenêtres, c'est le **grace period** qui décide si on les accepte ou pas. Les doublons sont gérés dans BINGE-2 (par event_id).

---

## BINGE-2 — Compteur de vues (2 pts)

### Ce que fait le code

1. `filter` : on garde uniquement les `PLAY`
2. `selectKey` : on change la clé de `user_id` à `content_id` (→ repartitionnement)
3. `groupByKey().aggregate()` : on incrémente un compteur avec dédoublonnage
4. Le `ViewCountAggregate` stocke un `Set<String>` des event_id déjà vus

### Questions probables et réponses

**Q : Pourquoi `selectKey` et pas `groupBy` directement ?**
> `selectKey` change la clé **avant** le groupement. `groupBy` fait pareil mais dans un seul appel. Les deux déclenchent un repartitionnement (topic interne `-repartition`). J'utilise `selectKey` + `groupByKey` car le même flux rekeyed (`playsByContent`) est réutilisé par BINGE-3. Avec `groupBy`, il faudrait rekeyer deux fois.

**Q : Comment marche votre dédoublonnage ?**
> L'agrégat contient un `HashSet<String>` avec tous les event_id déjà comptés. Quand un doublon arrive, `seenEventIds.contains(eventId)` retourne `true` et on n'incrémente pas. Le Set est sérialisé dans le state store avec l'agrégat.

**Q : Le Set grandit indéfiniment, c'est un problème ?**
> À l'échelle du projet (~50 PLAYs par contenu), c'est négligeable. En production, on remplacerait par un **BloomFilter** (probabiliste, taille fixe) ou par un **state store séparé avec TTL** (les doublons n'arrivent jamais 24h plus tard).

**Q : Pourquoi `aggregate` et pas `count()` ?**
> `count()` ne sait pas dédoublonner. Il faut un `aggregate` avec état custom pour stocker les event_id vus.

---

## BINGE-3 — Top tendances (3 pts)

### Ce que fait le code

1. `GlobalKTable` sur `binge.catalog` pour avoir titre + genre
2. `leftJoin` entre les PLAYs (clé = content_id) et le catalogue
3. Fenêtre hopping : taille 10 min, avance 1 min → une « photo » toutes les minutes
4. `aggregate` pour compter ET conserver titre + genre dans le résultat

### Questions probables et réponses

**Q : GlobalKTable ou KTable ? Pourquoi ?**
> **GlobalKTable**. Trois raisons :
> 1. La clé du flux (user_id, puis content_id après selectKey) et la clé du catalogue (content_id) n'ont pas les mêmes partitions → pas de co-partitionnement possible avec KTable
> 2. GlobalKTable est répliquée sur toutes les instances → jointure locale, pas de réseau
> 3. Le catalogue est petit (576 entrées) → la réplication ne coûte rien en mémoire
>
> KTable serait un mauvais choix ici car elle exige un co-partitionnement strict.

**Q : Pourquoi `leftJoin` et pas `join` ?**
> Un contenu absent du catalogue (ex: nouveau contenu pas encore dans le topic compacté) ne doit pas disparaître. Avec `join`, il serait silencieusement perdu. Avec `leftJoin`, il ressort avec titre/genre = "INCONNU".

**Q : Pourquoi enrichir AVANT de grouper ?**
> Après `groupByKey().windowedBy().count()`, on n'a plus que `(Windowed<content_id>, Long)`. Le titre et le genre sont perdus. Il faut enrichir avant pour les transporter dans l'agrégat.

**Q : Fenêtre hopping vs tumbling ?**
> **Tumbling** : fenêtres disjointes, chaque événement dans exactement 1 fenêtre. Ex: [0-10min], [10-20min].
> **Hopping** : fenêtres qui se chevauchent. Taille 10 min, avance 1 min → un événement à t=5 est dans les fenêtres [0-10], [1-11], [2-12], [3-13], [4-14], [5-15]. Plus lisse pour un « top tendances ».

---

## BINGE-4 — Alerte buffering storm (3 pts)

### Ce que fait le code

1. `filter` : uniquement les `BUFFERING`
2. `selectKey` : clé composite `content_id|region`
3. Fenêtre tumbling 1 min + `count()`
4. `filter` : on ne garde que les fenêtres > 30
5. On émet l'alerte dans `Topics.ALERTS_QOE`

### Questions probables et réponses

**Q : Pourquoi tumbling et pas hopping ?**
> La consigne dit « 30 BUFFERING par minute ». Tumbling 1 min = une fenêtre par minute, pas de chevauchement. C'est la traduction directe. Hopping ajouterait du lissage non demandé et des alertes en doublon.

**Q : Pourquoi `count()` suffit ici et pas pour BINGE-2 ?**
> Pas besoin de dédoublonner les BUFFERING (la consigne ne le mentionne pas — ce n'est pas de la facturation). Et `count()` est plus simple qu'un agrégat custom : moins de code, moins de bugs, plus facile à expliquer.

**Q : Grace period de 5 min, pourquoi ?**
> Les événements en retard de 30 à 180 min existent dans le flux. Avec `ofSizeAndGrace(1 min, 5 min)`, on accepte les retards de 0-5 min (ils finissent dans la bonne fenêtre) et on ignore les retards > 5 min (trop tard pour être utiles dans un comptage à la minute). Compromis entre précision et latence.

**Q : `suppress()` — vous l'utilisez ?**
> Non. Sans `suppress`, chaque mise à jour de la fenêtre émet un message. Pour une alerte, c'est souhaitable : on veut savoir **dès que** le seuil est franchi, pas attendre la fin de la fenêtre. `suppress` ajouterait de la latence sans bénéfice ici.

---

## BINGE-5 — Sessions de visionnage (2 pts)

### Ce que fait le code

1. Tous les événements valides (pas seulement PLAY), groupés par user_id (déjà la clé)
2. `SessionWindows.ofInactivityGapWithNoGrace(30 min)`
3. `aggregate` avec un `SessionAggregate` qui stocke début, fin, compteur, dernier content_id
4. `sessionMerger` pour fusionner deux sessions quand un événement comble le trou

### Questions probables et réponses

**Q : Comment marche une fenêtre de session ?**
> Pas de taille fixe. La fenêtre **grandit** à chaque événement. Elle se ferme quand aucun événement n'arrive pendant 30 min (le gap). Si un événement arrive entre deux sessions existantes, Kafka Streams les **fusionne** en une seule → c'est le rôle du `sessionMerger`.

**Q : Démontrez que STOP + PLAY 40 min plus tard = 2 sessions**
> Avec un gap de 30 min : le STOP ouvre/étend la session 1. 40 min passent sans événement → session 1 est fermée. Le PLAY crée la session 2. 40 > 30 donc pas de fusion.

**Q : Pourquoi `NoGrace` pour les sessions ?**
> Un retardataire (événement vieux de 90 min) ne doit pas rouvrir une session fermée. Avec `NoGrace`, les événements en retard sont simplement ignorés. C'est le comportement souhaité : un événement qui arrive 90 min après les faits n'a rien à faire dans une session passée.

**Q : Le `sessionMerger`, que fait-il exactement ?**
> Il combine deux `SessionAggregate` : additionne les compteurs, prend le min des débuts et le max des fins, garde le dernier content_id. C'est `SessionAggregate.merge()`.

---

## Product Owner twists possibles

Voici les modifications en direct les plus probables :

| Twist | Comment réagir |
|---|---|
| « Changez le seuil de buffering storm à 50 » | Changer `BUFFERING_STORM_THRESHOLD` de 30 à 50 |
| « Ajoutez le device dans l'alerte QoE » | Modifier le selectKey pour inclure device, adapter la sortie |
| « Comptez aussi les HEARTBEAT comme vues » | Modifier le filtre BINGE-2 : `PLAY` ou `HEARTBEAT` |
| « Session gap de 15 min au lieu de 30 » | Changer `Duration.ofMinutes(30)` en `Duration.ofMinutes(15)` |
| « Alerte si un user regarde > 4h d'affilée » | Filtrer les sessions dont `durationSeconds > 14400` |
| « Ajoutez un champ `is_binge_watcher` » | Ajouter un booléen dans SessionOutput basé sur durée ou nb events |
