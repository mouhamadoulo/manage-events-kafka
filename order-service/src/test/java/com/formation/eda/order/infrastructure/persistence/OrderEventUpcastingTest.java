package com.formation.eda.order.infrastructure.persistence;

import com.formation.eda.events.order.OrderChannel;
import com.formation.eda.events.order.OrderPlaced;
import com.formation.eda.order.domain.CorruptedHistoryException;
import com.formation.eda.order.domain.Order;
import com.formation.eda.order.domain.OrderEventRecord;
import com.formation.eda.order.domain.OrderEventUpcaster;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * L'upcasting d'evenements au chargement (P8-T8).
 *
 * <p>Le cas nominal — relire un payload v1 avec du code v2 — est le plus facile a faire passer et le
 * moins interessant. Ce qui compte ici est ce qui doit <b>echouer</b> : un payload sans version, un
 * upcaster qui n'avance pas, deux upcasters pour la meme marche, et surtout un {@code OrderPlaced}
 * qui arriverait au domaine sans canal parce qu'un upcaster manque.
 */
@DisplayName("Upcasting d'evenements au chargement")
class OrderEventUpcastingTest {

    private static final ObjectMapper MAPPER = JsonMapper.builder().build();

    /** Le payload tel que la v1 du code l'ecrivait : pas de champ {@code channel}, version 1. */
    private static final String PAYLOAD_V1 = """
            {
              "envelope": {
                "eventId": "11111111-1111-1111-1111-111111111111",
                "eventType": "OrderPlaced",
                "occurredAt": "2026-12-01T10:00:00Z",
                "correlationId": "corr-1",
                "causationId": null,
                "aggregateId": "order-a",
                "version": 1
              },
              "orderId": "order-a",
              "customerId": "customer-7",
              "lines": [{"sku": "SKU-1", "quantity": 2, "unitPrice": 10.00}],
              "totalAmount": 20.00,
              "currency": "EUR"
            }
            """;

    private static OrderEventRecord record(String payload) {
        return new OrderEventRecord("order-a", 1, OrderPlaced.TYPE,
                UUID.fromString("11111111-1111-1111-1111-111111111111"),
                Instant.parse("2026-12-01T10:00:00Z"), payload);
    }

    @Test
    @DisplayName("un payload v1 se relit en v2, canal UNKNOWN")
    void av1PayloadIsReadAsV2() {
        OrderPlaced decoded = (OrderPlaced) new JacksonOrderEventDecoder(MAPPER).decode(record(PAYLOAD_V1));

        assertThat(decoded.channel()).isEqualTo(OrderChannel.UNKNOWN);
        assertThat(decoded.envelope().version()).isEqualTo(2);
        // Le reste du payload est intact : un upcaster ne doit toucher qu'a ce qu'il fait evoluer.
        assertThat(decoded.customerId()).isEqualTo("customer-7");
        assertThat(decoded.totalAmount()).isEqualTo(new java.math.BigDecimal("20.00"));
        assertThat(decoded.lines()).hasSize(1);
    }

    @Test
    @DisplayName("UNKNOWN et non WEB : le defaut dit ce qui etait vrai, pas ce qui est commode")
    void thedefaultSaysWhatWasTrue() {
        // Le test qui garde la DECISION, pas le mecanisme. Poser WEB serait confortable — c'est le
        // canal majoritaire — et fabriquerait une donnee que personne n'a observee : tout le passe
        // gonflerait le web sans qu'une ligne de code ne mente visiblement.
        OrderPlaced decoded = (OrderPlaced) new JacksonOrderEventDecoder(MAPPER).decode(record(PAYLOAD_V1));

        assertThat(decoded.channel())
                .isEqualTo(OrderChannel.UNKNOWN)
                .isNotEqualTo(OrderChannel.WEB);
    }

    @Test
    @DisplayName("un payload DEJA en v2 traverse l'upcasting sans etre touche")
    void anupToDatePayloadIsLeftAlone() {
        OrderPlaced v2 = OrderPlaced.of("order-a", "customer-7",
                List.of(new com.formation.eda.events.order.OrderLine("SKU-1", 1,
                        new java.math.BigDecimal("10.00"))), "EUR", OrderChannel.MOBILE);

        OrderPlaced decoded = (OrderPlaced) new JacksonOrderEventDecoder(MAPPER)
                .decode(record(MAPPER.writeValueAsString(v2)));

        assertThat(decoded.channel()).isEqualTo(OrderChannel.MOBILE);
        assertThat(decoded.envelope().version()).isEqualTo(2);
    }

    @Test
    @DisplayName("un payload SANS version d'enveloppe est refuse")
    void apayloadWithoutAnEnvelopeVersionIsRefused() {
        // Sans version, impossible de savoir quelle forme on relit. Deviner d'apres les champs
        // presents marche jusqu'a la premiere version qui en RETIRE un, et echoue alors en silence
        // en choisissant le mauvais upcaster.
        String sansVersion = PAYLOAD_V1.replace("\"version\": 1", "\"inconnu\": 1");

        assertThatThrownBy(() -> new JacksonOrderEventDecoder(MAPPER).decode(record(sansVersion)))
                .isInstanceOf(CorruptedHistoryException.class)
                .hasMessageContaining("sans version d'enveloppe");
    }

    @Test
    @DisplayName("un upcaster qui n'avance pas est arrete par la borne, pas par une boucle infinie")
    void anupcasterThatDoesNotAdvanceIsStopped() {
        // Le defaut le plus probable en ecrivant un upcaster : transformer le payload et oublier de
        // mettre a jour l'enveloppe. Sans borne, le decodeur boucle — et une boucle infinie dans un
        // decodeur bloque la partition du consumer qui l'appelle.
        OrderEventUpcaster immobile = new OrderEventUpcaster() {
            @Override public String eventType() { return OrderPlaced.TYPE; }
            @Override public int from() { return 1; }
            @Override public ObjectNode upcast(ObjectNode payload) {
                payload.put("channel", OrderChannel.UNKNOWN.name());
                return payload;   // enveloppe NON mise a jour
            }
        };

        assertThatThrownBy(() -> new JacksonOrderEventDecoder(MAPPER, List.of(immobile))
                .decode(record(PAYLOAD_V1)))
                .isInstanceOf(CorruptedHistoryException.class)
                .hasMessageContaining("ne met probablement pas a jour l'enveloppe");
    }

    @Test
    @DisplayName("deux upcasters pour la MEME marche sont refuses au cablage")
    void twoUpcastersForTheSameStepAreRefused() {
        // Lequel s'appliquerait ? Le resultat dependrait de l'ordre de la liste, donc de l'ordre de
        // declaration d'une configuration : une histoire qui se relit differemment selon un detail
        // de cablage. Le refus est au DEMARRAGE, pas au premier evenement.
        assertThatThrownBy(() -> new JacksonOrderEventDecoder(MAPPER,
                List.of(new OrderPlacedV1ToV2Upcaster(), new OrderPlacedV1ToV2Upcaster())))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("deux upcasters pour OrderPlaced depuis la version 1");
    }

    @Test
    @DisplayName("sans upcaster, un payload v1 est REFUSE par le domaine — pas accepte en silence")
    void withoutAnUpcasterTheDomainRefusesTheV1Payload() {
        // LA propriete qui rend l'oubli d'un upcaster visible. OrderPlaced tolere un channel null,
        // parce que les topics portent des messages v1 que quatre services relisent avec cette
        // classe. Le domaine, lui, ne le tolere pas : un agregat replie sans canal signale un
        // upcaster manquant, et le dire fort vaut mieux qu'un UNKNOWN pose par commodite — qui
        // ferait croire que l'upcasting a tourne.
        JacksonOrderEventDecoder sansUpcaster = new JacksonOrderEventDecoder(MAPPER, List.of());
        OrderEventRecord v1 = record(PAYLOAD_V1);

        OrderPlaced decoded = (OrderPlaced) sansUpcaster.decode(v1);
        assertThat(decoded.channel()).isNull();

        assertThatThrownBy(() -> Order.rebuild(List.of(v1), sansUpcaster))
                .isInstanceOf(CorruptedHistoryException.class)
                .hasMessageContaining("Un upcaster manque pour la version 1");
    }

    @Test
    @DisplayName("replie avec upcasting, l'agregat porte le canal")
    void thefoldedAggregateCarriesTheChannel() {
        Order order = Order.rebuild(List.of(record(PAYLOAD_V1)), new JacksonOrderEventDecoder(MAPPER))
                .orElseThrow();

        assertThat(order.channel()).isEqualTo(OrderChannel.UNKNOWN);
        assertThat(order.version()).isEqualTo(1);
    }
}
