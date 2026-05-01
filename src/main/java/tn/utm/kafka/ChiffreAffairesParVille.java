package tn.utm.kafka;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.time.Instant;
import java.util.*;

public class ChiffreAffairesParVille {

    public static void main(String[] args) {
        try {
            runConsumer();
        } catch (Exception e) {
            System.err.println("❌ Erreur ChiffreAffairesParVille : " + e.getMessage());
            e.printStackTrace();
        }
    }

    private static void runConsumer() {
        Properties props = new Properties();

        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "ca-1");

        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        // Commit manuel
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);

        Map<String, Double> chiffreAffaires = new HashMap<>();
        ObjectMapper mapper = new ObjectMapper();

        Instant dernierAffichage = Instant.now();

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {

            consumer.subscribe(Collections.singletonList("pos-events"));

            System.out.println("📊 Consumer ChiffreAffairesParVille lancé...");
            System.out.println("⏳ En attente des événements...\n");

            while (true) {

                ConsumerRecords<String, String> records =
                        consumer.poll(Duration.ofMillis(500));

                for (ConsumerRecord<String, String> record : records) {

                    try {
                        JsonNode event = mapper.readTree(record.value());

                        String type = event.get("type").asText();
                        String ville = event.get("ville").asText();

                        if (type.equals("VENTE") || type.equals("RETOUR")) {

                            double montant = event.get("montant").asDouble();

                            chiffreAffaires.putIfAbsent(ville, 0.0);

                            if (type.equals("VENTE")) {
                                chiffreAffaires.put(ville, chiffreAffaires.get(ville) + montant);
                            } else {
                                chiffreAffaires.put(ville, chiffreAffaires.get(ville) - montant);
                            }
                        }

                    } catch (Exception e) {
                        System.err.println("❌ Erreur traitement message : " + e.getMessage());
                    }
                }

                if (!records.isEmpty()) {
                    consumer.commitSync();
                }

                if (Duration.between(dernierAffichage, Instant.now()).getSeconds() >= 5) {
                    afficherCA(chiffreAffaires);
                    dernierAffichage = Instant.now();
                }
            }
        } catch (Exception e) {
            System.err.println("❌ Erreur lors du traitement : " + e.getMessage());
            e.printStackTrace();
        }
    }

    private static void afficherCA(Map<String, Double> chiffreAffaires) {
        System.out.println("\n==============================");
        System.out.println("💰 Chiffre d'affaires par ville");
        System.out.println("==============================");

        if (chiffreAffaires.isEmpty()) {
            System.out.println("Aucune vente/retour traité pour le moment.");
        } else {
            chiffreAffaires.forEach((ville, total) ->
                    System.out.printf("%-10s : %.2f DT%n", ville, total)
            );
        }

        System.out.println("==============================\n");
    }
}