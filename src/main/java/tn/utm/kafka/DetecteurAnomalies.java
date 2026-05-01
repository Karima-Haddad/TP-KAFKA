package tn.utm.kafka;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Properties;

public class DetecteurAnomalies {

    public static void main(String[] args) {

        ObjectMapper mapper = new ObjectMapper();

        // Configuration du consumer
        Properties consumerProps = new Properties();
        consumerProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        consumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, "alerte-1");
        consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consumerProps.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);

        // Configuration du producer d'alertes
        Properties producerProps = new Properties();
        producerProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        producerProps.put(ProducerConfig.ACKS_CONFIG, "all");
        producerProps.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);

        try (
                KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProps);
                KafkaProducer<String, String> producer = new KafkaProducer<>(producerProps)
        ) {
            consumer.subscribe(Collections.singletonList("pos-events"));

            System.out.println("🚨 DetecteurAnomalies lancé...");
            System.out.println("⏳ Surveillance des retours > 200 DT...\n");

            while (true) {

                ConsumerRecords<String, String> records =
                        consumer.poll(Duration.ofMillis(500));

                for (ConsumerRecord<String, String> record : records) {

                    try {
                        JsonNode event = mapper.readTree(record.value());

                        String type = event.get("type").asText();

                        if (type.equals("RETOUR")) {

                            double montant = event.get("montant").asDouble();

                            if (montant > 200) {

                                String ville = event.get("ville").asText();
                                String idCaisse = event.get("idCaisse").asText();
                                String timestamp = event.get("timestamp").asText();

                                Map<String, Object> alerte = new LinkedHashMap<>();
                                alerte.put("typeAlerte", "RETOUR_ANORMAL");
                                alerte.put("message", "Retour supérieur à 200 DT détecté");
                                alerte.put("ville", ville);
                                alerte.put("idCaisse", idCaisse);
                                alerte.put("montant", montant);
                                alerte.put("timestampEvenement", timestamp);
                                alerte.put("timestampAlerte", Instant.now().toString());

                                String jsonAlerte = mapper.writeValueAsString(alerte);

                                ProducerRecord<String, String> alertRecord =
                                        new ProducerRecord<>("alertes-retours", ville, jsonAlerte);

                                producer.send(alertRecord, (metadata, exception) -> {
                                    if (exception == null) {
                                        System.out.printf(
                                                "⚠️ Alerte envoyée | ville=%s | partition=%d | offset=%d | %s%n",
                                                ville,
                                                metadata.partition(),
                                                metadata.offset(),
                                                jsonAlerte
                                        );
                                    } else {
                                        System.err.println("❌ Erreur envoi alerte : " + exception.getMessage());
                                    }
                                });
                            }
                        }

                    } catch (Exception e) {
                        System.err.println("❌ Erreur traitement message : " + e.getMessage());
                    }
                }

                if (!records.isEmpty()) {
                    producer.flush();
                    consumer.commitSync();
                }
            }
        }
    }
}