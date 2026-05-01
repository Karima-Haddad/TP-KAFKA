package tn.utm.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.Instant;
import java.util.*;

public class SimulateurCaisse {

    private static final List<String> VILLES =
            Arrays.asList("Tunis", "Sousse", "Sfax", "Bizerte", "Gabes");

    private static final List<String> PRODUITS =
            Arrays.asList("pain", "lait", "fromage", "eau", "pates", "sucre", "cafe", "riz");

    private static final Random random = new Random();

    public static void main(String[] args) throws Exception {

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);

        ObjectMapper mapper = new ObjectMapper();

        System.out.println("🚀 SimulateurCaisse lancé...");

        try (Producer<String, String> producer = new KafkaProducer<>(props)) {
            while (true) {

            String ville = VILLES.get(random.nextInt(VILLES.size()));

            double p = random.nextDouble();
            String type;

            if (p < 0.70) {
                type = "VENTE";
            } else if (p < 0.80) {
                type = "RETOUR";
            } else {
                type = "OUVERTURE";
            }

            Map<String, Object> event = new LinkedHashMap<>();
            event.put("type", type);
            event.put("idCaisse", "CAISSE-" + ville.toUpperCase() + "-0" + (random.nextInt(5) + 1));
            event.put("ville", ville);
            event.put("timestamp", Instant.now().toString());

            if (type.equals("VENTE") || type.equals("RETOUR")) {
                double montant = 5 + (500 - 5) * random.nextDouble();
                event.put("montant", Math.round(montant * 100.0) / 100.0);
                event.put("produits", genererProduits());
            } else {
                event.put("montant", 0.0);
                event.put("produits", Collections.emptyList());
            }

            String json = mapper.writeValueAsString(event);

            ProducerRecord<String, String> record =
                    new ProducerRecord<>("pos-events", ville, json);

            producer.send(record, (metadata, exception) -> {
                if (exception == null) {
                    System.out.printf(
                            "✔ Envoyé | ville=%s | partition=%d | offset=%d | %s%n",
                            ville,
                            metadata.partition(),
                            metadata.offset(),
                            json
                    );
                } else {
                    System.err.println("❌ Erreur d'envoi : " + exception.getMessage());
                }
            });

            Thread.sleep(100 + random.nextInt(401));
            }
        } catch (Exception e) {
            System.err.println("❌ Erreur SimulateurCaisse : " + e.getMessage());
            e.printStackTrace();
        }
    }

    private static List<String> genererProduits() {
        int nombreProduits = 1 + random.nextInt(4);
        List<String> copie = new ArrayList<>(PRODUITS);
        Collections.shuffle(copie);
        return copie.subList(0, nombreProduits);
    }
}