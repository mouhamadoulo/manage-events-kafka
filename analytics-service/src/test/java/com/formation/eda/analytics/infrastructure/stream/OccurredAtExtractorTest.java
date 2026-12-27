package com.formation.eda.analytics.infrastructure.stream;

import com.formation.eda.events.EventEnvelope;
import com.formation.eda.events.order.OrderChannel;
import com.formation.eda.events.order.OrderLine;
import com.formation.eda.events.order.OrderPlaced;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Le temps des fenetres vient de l'enveloppe, pas du record. */
class OccurredAtExtractorTest {

    private final OccurredAtExtractor extractor = new OccurredAtExtractor();

    private static ConsumerRecord<Object, Object> recordOf(Object value, long recordTimestamp) {
        ConsumerRecord<Object, Object> record = new ConsumerRecord<>(
                "shop.order.events.v1", 0, 42L, "order-1", value);
        // Le timestamp du record est volontairement DIFFERENT de l'occurredAt : c'est tout
        // l'objet de l'extracteur. Le constructeur a 5 arguments pose -1 ; on le force ici par
        // un record complet pour que la difference soit visible dans le test.
        return new ConsumerRecord<>(
                record.topic(), record.partition(), record.offset(),
                recordTimestamp, org.apache.kafka.common.record.TimestampType.CREATE_TIME,
                -1, -1, record.key(), record.value(),
                new org.apache.kafka.common.header.internals.RecordHeaders(),
                java.util.Optional.empty());
    }

    private static OrderPlaced placedAt(Instant occurredAt) {
        return new OrderPlaced(
                new EventEnvelope(UUID.randomUUID(), "OrderPlaced", occurredAt,
                        "corr-1", null, "order-1", 2),
                "order-1", "customer-1",
                List.of(new OrderLine("SKU-1", 1, new BigDecimal("120.00"))),
                new BigDecimal("120.00"), "EUR", OrderChannel.WEB);
    }

    @Test
    void ittakesOccurredAtAndNotTheRecordTimestamp() {
        Instant occurredAt = Instant.parse("2026-12-27T10:15:30Z");
        ConsumerRecord<Object, Object> record =
                recordOf(placedAt(occurredAt), Instant.parse("2026-12-27T11:00:00Z").toEpochMilli());

        long extracted = extractor.extract(record, 0L);

        assertThat(extracted).isEqualTo(occurredAt.toEpochMilli());
        assertThat(extracted)
                .as("le timestamp du record, l'heure de publication, ne doit pas gagner")
                .isNotEqualTo(record.timestamp());
    }

    /**
     * Valeur nulle : repli sur le temps de la partition, et surtout PAS une valeur negative.
     *
     * <p>Un timestamp negatif fait lever le moteur et arrete le thread : le service ne consomme
     * plus rien, sur un seul record anormal.
     */
    @Test
    void atombstoneFallsBackToPartitionTime() {
        long partitionTime = Instant.parse("2026-12-27T09:00:00Z").toEpochMilli();

        long extracted = extractor.extract(recordOf(null, 123L), partitionTime);

        assertThat(extracted).isEqualTo(partitionTime);
        assertThat(extracted).isNotNegative();
    }

    /**
     * Pourquoi l'extracteur n'a PAS a se proteger d'un {@code occurredAt} nul.
     *
     * <p>Premiere version de ce test : construire un evenement sans {@code occurredAt} et
     * verifier le repli. Impossible — {@link EventEnvelope} refuse la valeur nulle a la
     * construction, et un record desserialise passe par ce meme constructeur canonique. Le
     * garde-fou vit donc dans le contrat, une couche plus bas, et le dupliquer dans l'extracteur
     * aurait donne du code mort qui se presente comme une precaution.
     *
     * <p>Ce test fige l'invariant dont l'extracteur depend : s'il tombait, l'extracteur devrait
     * retrouver sa verification.
     */
    @Test
    void theenvelopeItselfForbidsAMissingOccurredAt() {
        assertThatThrownBy(() -> new EventEnvelope(
                UUID.randomUUID(), "OrderPlaced", null, "corr-1", null, "order-1", 2))
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("occurredAt");
    }
}
