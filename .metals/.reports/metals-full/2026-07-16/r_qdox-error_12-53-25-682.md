error id: file://<WORKSPACE>/projet-binge/src/main/java/fr/esgi/kafka/binge/common/JsonSerdes.java
file://<WORKSPACE>/projet-binge/src/main/java/fr/esgi/kafka/binge/common/JsonSerdes.java
### com.thoughtworks.qdox.parser.ParseException: syntax error @[81,15]

error in qdox parser
file content:
```java
offset: 2676
uri: file://<WORKSPACE>/projet-binge/src/main/java/fr/esgi/kafka/binge/common/JsonSerdes.java
text:
```scala
package fr.esgi.kafka.binge.common;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.serialization.Serializer;

/** Serdes JSON generiques (fournis). */
public final class JsonSerdes {

    private static final ObjectMapper MAPPER = new ObjectMapper()
            .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);

    private JsonSerdes() {
    }

    /** Serde type pour les etapes internes du pipeline (apres validation). */
    public static <T> Serde<T> of(Class<T> type) {
        Serializer<T> ser = (topic, data) -> {
            if (data == null) {
                return null;
            }
            try {
                return MAPPER.writeValueAsBytes(data);
            } catch (Exception e) {
                throw new RuntimeException("Serialisation JSON impossible", e);
            }
        };
        Deserializer<T> de = (topic, bytes) -> {
            if (bytes == null) {
                return null;
            }
            try {
                return MAPPER.readValue(bytes, type);
            } catch (Exception e) {
                throw new RuntimeException("JSON invalide", e);
            }
        };
        return Serdes.serdeFrom(ser, de);
    }

    /**
     * Parse "sur" : renvoie null si le JSON est illisible au lieu de lever
     * une exception. Utile pour trier valide / invalide (DLQ) sans faire
     * tomber l'application sur un poison pill.
     * Attention : un JSON lisible n'est pas forcement un evenement VALIDE
     * (champs manquants, valeurs hors bornes...) - cette partie de la
     * validation vous appartient.
     */
    public static <T> T parseOrNull(String json, Class<T> type) {
        if (json == null) {
            return null;
        }
        try {
            return MAPPER.readValue(json, type);
        } catch (Exception e) {
            return null;
        }
    }

    public static String toJson(Object value) {
        try {
            return MAPPER.writeValueAsString(value);
        } catch (Exception e) {
            throw new RuntimeException("Serialisation JSON impossible", e);
        }
    }
}

// à ajouter dans JsonSerdes.java

import com.fasterxml.jackson.databind.JsonNode;

/**
 * Parse en arbre JSON générique, sans jamais lever d'exception.
 * Renvoie null uniquement si le JSON est syntaxiquement cassé
 * (tronqué, vide, non-JSON) — c'est le rempart contre le poison pill.
 */
public static J@@sonNode parseTree(String json) {
    if (json == null || json.isBlank()) {
        return null;
    }
    try {
        return MAPPER.readTree(json);
    } catch (Exception e) {
        return null;
    }
}
```

```



#### Error stacktrace:

```
com.thoughtworks.qdox.parser.impl.Parser.yyerror(Parser.java:2025)
	com.thoughtworks.qdox.parser.impl.Parser.yyparse(Parser.java:2147)
	com.thoughtworks.qdox.parser.impl.Parser.parse(Parser.java:2006)
	com.thoughtworks.qdox.library.SourceLibrary.parse(SourceLibrary.java:232)
	com.thoughtworks.qdox.library.SourceLibrary.parse(SourceLibrary.java:190)
	com.thoughtworks.qdox.library.SourceLibrary.addSource(SourceLibrary.java:94)
	com.thoughtworks.qdox.library.SourceLibrary.addSource(SourceLibrary.java:89)
	com.thoughtworks.qdox.library.SortedClassLibraryBuilder.addSource(SortedClassLibraryBuilder.java:162)
	com.thoughtworks.qdox.JavaProjectBuilder.addSource(JavaProjectBuilder.java:174)
	scala.meta.internal.mtags.JavaMtags.indexRoot(JavaMtags.scala:49)
	scala.meta.internal.metals.SemanticdbDefinition$.foreachWithReturnMtags(SemanticdbDefinition.scala:99)
	scala.meta.internal.metals.Indexer.indexSourceFile(Indexer.scala:560)
	scala.meta.internal.metals.Indexer.$anonfun$reindexWorkspaceSources$3(Indexer.scala:691)
	scala.meta.internal.metals.Indexer.$anonfun$reindexWorkspaceSources$3$adapted(Indexer.scala:688)
	scala.collection.IterableOnceOps.foreach(IterableOnce.scala:630)
	scala.collection.IterableOnceOps.foreach$(IterableOnce.scala:628)
	scala.collection.AbstractIterator.foreach(Iterator.scala:1313)
	scala.meta.internal.metals.Indexer.reindexWorkspaceSources(Indexer.scala:688)
	scala.meta.internal.metals.MetalsLspService.$anonfun$onChange$2(MetalsLspService.scala:940)
	scala.runtime.java8.JFunction0$mcV$sp.apply(JFunction0$mcV$sp.scala:18)
	scala.concurrent.Future$.$anonfun$apply$1(Future.scala:691)
	scala.concurrent.impl.Promise$Transformation.run(Promise.scala:500)
	java.base/java.util.concurrent.ThreadPoolExecutor.runWorker(ThreadPoolExecutor.java:1144)
	java.base/java.util.concurrent.ThreadPoolExecutor$Worker.run(ThreadPoolExecutor.java:642)
	java.base/java.lang.Thread.run(Thread.java:1583)
```
#### Short summary: 

QDox parse error in file://<WORKSPACE>/projet-binge/src/main/java/fr/esgi/kafka/binge/common/JsonSerdes.java