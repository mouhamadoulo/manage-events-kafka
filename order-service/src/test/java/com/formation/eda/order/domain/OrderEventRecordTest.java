package com.formation.eda.order.domain;

import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * La ligne d'histoire de l'event store, <b>sans base</b> (P10-T1).
 *
 * <p><b>Pourquoi tester un constructeur compact.</b> Ces six gardes sont la derniere frontiere
 * avant une histoire illisible : une ligne acceptee ici est relue par {@link Order} pendant des
 * annees, et un event store ne se corrige pas — on ne reecrit pas le passe, on le compense. Un
 * {@code payload} vide, une {@code sequence} a 0, un {@code eventType} absent passeraient
 * l'insertion sans un mot et ne se manifesteraient qu'au repli, loin de leur cause.
 *
 * <p>Le cas de la <b>sequence</b> est celui qui compte le plus : elle commence a 1 pour que
 * « {@code lastSequence + 1} » soit la prochaine a ecrire sans cas particulier pour un agregat
 * neuf, dont {@code lastSequence} vaut 0. Accepter une sequence 0 ferait donc entrer en collision
 * la premiere ligne d'une histoire et l'absence d'histoire.
 */
@DisplayName("OrderEventRecord, une ligne d'histoire")
class OrderEventRecordTest {

    private static final Instant T0 = Instant.parse("2026-12-29T10:00:00Z");

    @Test
    @DisplayName("une ligne complete est acceptee telle quelle")
    void aCompleteRecordIsAccepted() {
        UUID eventId = UUID.randomUUID();
        OrderEventRecord record = new OrderEventRecord(
                "order-1", 1, "OrderPlaced", eventId, T0, "{\"envelope\":{}}");

        assertThat(record.aggregateId()).isEqualTo("order-1");
        assertThat(record.sequence()).isEqualTo(1);
        assertThat(record.eventType()).isEqualTo("OrderPlaced");
        assertThat(record.eventId()).isEqualTo(eventId);
        // L'instant range est celui du FAIT, pas celui de l'insertion : c'est lui qui sert de temps
        // d'evenement a tout l'aval, le rejeu compris.
        assertThat(record.occurredAt()).isEqualTo(T0);
        // Le payload ressort tel quel : l'event store ne connait pas le catalogue des types.
        assertThat(record.payload()).isEqualTo("{\"envelope\":{}}");
    }

    @Test
    @DisplayName("la sequence 0 est refusee : elle se confondrait avec l'ABSENCE d'histoire")
    void sequenceZeroIsRejected() {
        assertThatThrownBy(() -> new OrderEventRecord(
                "order-1", 0, "OrderPlaced", UUID.randomUUID(), T0, "{}"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("sequence commence a 1");
    }

    @Test
    @DisplayName("une sequence negative est refusee")
    void aNegativeSequenceIsRejected() {
        assertThatThrownBy(() -> new OrderEventRecord(
                "order-1", -1, "OrderPlaced", UUID.randomUUID(), T0, "{}"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("-1");
    }

    @Test
    @DisplayName("un aggregateId vide ou blanc est refuse, pas seulement null")
    void aBlankAggregateIdIsRejected() {
        // WHY le blanc et pas seulement le null : l'aggregateId est la cle de partition ET la cle
        // de l'histoire. Une chaine d'espaces passerait un simple test de nullite, porterait son
        // propre fil d'histoire, et se lirait comme vide a l'ecran.
        for (String blank : new String[] {null, "", "   "}) {
            assertThatThrownBy(() -> new OrderEventRecord(
                    blank, 1, "OrderPlaced", UUID.randomUUID(), T0, "{}"))
                    .as("aggregateId = %s", blank == null ? "null" : "\"" + blank + "\"")
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("aggregateId");
        }
    }

    @Test
    @DisplayName("un eventType vide ou blanc est refuse : le payload seul ne dit pas quoi relire")
    void aBlankEventTypeIsRejected() {
        for (String blank : new String[] {null, "", "  "}) {
            assertThatThrownBy(() -> new OrderEventRecord(
                    "order-1", 1, blank, UUID.randomUUID(), T0, "{}"))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("eventType");
        }
    }

    @Test
    @DisplayName("un eventId absent est refuse : c'est l'identite publiee dans Kafka")
    void aMissingEventIdIsRejected() {
        // Sans eventId, l'idempotence des consumers n'a plus de cle : le meme fait relivre serait
        // traite deux fois, et la ligne d'histoire ne pourrait plus etre rapprochee du message.
        assertThatThrownBy(() -> new OrderEventRecord(
                "order-1", 1, "OrderPlaced", null, T0, "{}"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("eventId");
    }

    @Test
    @DisplayName("un occurredAt absent est refuse")
    void aMissingOccurredAtIsRejected() {
        assertThatThrownBy(() -> new OrderEventRecord(
                "order-1", 1, "OrderPlaced", UUID.randomUUID(), null, "{}"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("occurredAt");
    }

    @Test
    @DisplayName("un payload vide ou blanc est refuse : une histoire ne porte pas de trou")
    void aBlankPayloadIsRejected() {
        // Une chaine vide serait rangee sans erreur et ne leverait qu'au repli, des mois plus tard,
        // sur un JSON vide — et il n'y aurait alors plus aucun moyen de retrouver ce qui aurait du
        // s'y trouver.
        for (String blank : new String[] {null, "", " "}) {
            assertThatThrownBy(() -> new OrderEventRecord(
                    "order-1", 1, "OrderPlaced", UUID.randomUUID(), T0, blank))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("payload");
        }
    }
}
