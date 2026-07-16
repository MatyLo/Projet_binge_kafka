package fr.esgi.kafka.binge;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;

import com.sun.net.httpserver.HttpServer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StoreQueryParameters;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.state.QueryableStoreTypes;
import org.apache.kafka.streams.state.ReadOnlyKeyValueStore;

import fr.esgi.kafka.binge.model.ViewCountAggregate;

/**
 * Point d'entree (fourni). La logique metier se construit dans
 * {@link BingeTopology}. Lancement :
 *
 *   GROUPE=grp07 KAFKA_BOOTSTRAP=localhost:29092 mvn compile exec:java
 */
public final class BingeApplication {

    private BingeApplication() {
    }

    public static void main(String[] args) throws InterruptedException {
        String bootstrap = System.getenv()
                .getOrDefault("KAFKA_BOOTSTRAP", "localhost:29092");

        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "binge-" + Topics.GROUPE);
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG,
                Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG,
                Serdes.String().getClass());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        // Bonus fiabilite : processing.guarantee=exactly_once_v2 (cf. README)

        StreamsBuilder builder = new StreamsBuilder();
        BingeTopology.build(builder);
        Topology topology = builder.build();
        System.out.println(topology.describe());

        KafkaStreams streams = new KafkaStreams(topology, props);
        final HttpServer[] httpRef = {null};
        CountDownLatch latch = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            streams.close();
            if (httpRef[0] != null) httpRef[0].stop(0);
            latch.countDown();
        }));
        streams.start();

        // ================================================================
        // BINGE-6 — API Interactive Queries (+2 pts)
        //
        // Serveur HTTP minimaliste (com.sun.net.httpserver.HttpServer)
        // qui expose GET /views/{contentId} pour lire le state store
        // "views-store" du ticket BINGE-2.
        //
        // Interactive Queries = lire le state store SANS passer par un
        // topic Kafka. Le state store est local à l'instance Streams.
        // ================================================================
        try {
            HttpServer server = HttpServer.create(new InetSocketAddress(9999), 0);
            httpRef[0] = server;
            server.createContext("/views/", exchange -> {
                if (!"GET".equals(exchange.getRequestMethod())) {
                    exchange.sendResponseHeaders(405, -1);
                    return;
                }
                // Extraire le contentId depuis l'URL : /views/c-0007 → c-0007
                String path = exchange.getRequestURI().getPath();
                String contentId = path.substring("/views/".length());

                String response;
                int status;
                try {
                    ReadOnlyKeyValueStore<String, ViewCountAggregate> store =
                            streams.store(StoreQueryParameters.fromNameAndType(
                                    "views-store", QueryableStoreTypes.keyValueStore()));
                    ViewCountAggregate agg = store.get(contentId);
                    if (agg != null) {
                        response = "{\"content_id\":\"" + contentId
                                + "\",\"count\":" + agg.getCount() + "}";
                        status = 200;
                    } else {
                        response = "{\"error\":\"content_id introuvable\",\"content_id\":\""
                                + contentId + "\"}";
                        status = 404;
                    }
                } catch (Exception e) {
                    response = "{\"error\":\"" + e.getMessage() + "\"}";
                    status = 503;
                }

                exchange.getResponseHeaders().set("Content-Type", "application/json");
                byte[] bytes = response.getBytes();
                exchange.sendResponseHeaders(status, bytes.length);
                try (OutputStream os = exchange.getResponseBody()) {
                    os.write(bytes);
                }
            });
            server.setExecutor(null);
            server.start();
            System.out.println("API Interactive Queries : http://localhost:9999/views/{contentId}");
        } catch (IOException e) {
            System.err.println("Impossible de demarrer le serveur HTTP : " + e.getMessage());
        }

        latch.await();
    }
}

