package com.formation.eda.analytics.infrastructure.stream;

import com.formation.eda.analytics.domain.CustomerBurst;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;

@DisplayName("serde de la rafale de commandes")
class CustomerBurstSerdeTest {

    private final CustomerBurstSerde serde = new CustomerBurstSerde();
    private static final Instant T0 = Instant.parse("2026-12-19T12:16:05Z");

    @Test
    @DisplayName("un aller-retour conserve l'agregat")
    void theRoundTripPreservesTheAggregate() {
        CustomerBurst burst = CustomerBurst.empty("cust-lat2")
                .with("order-a", T0).with("order-b", T0.plusSeconds(30));

        byte[] bytes = serde.serializer().serialize("t", burst);

        assertThat(serde.deserializer().deserialize("t", bytes)).isEqualTo(burst);
    }

    @Test
    @DisplayName("le JSON porte EXACTEMENT les champs du record, sans count derive")
    void theJsonCarriesExactlyTheComponents() {
        // WHY ce test : un accesseur derive d'un record fuit dans le JSON — le piege paye en
        // phase 2 avec isRoot(). count() est @JsonIgnore, et seul un test de la liste EXACTE
        // des champs le garde ; verifier la seule presence des quatre attendus passerait aussi
        // avec un cinquieme champ fantome.
        byte[] bytes = serde.serializer().serialize("t",
                CustomerBurst.empty("cust-1").with("order-a", T0));

        JsonNode node = JsonMapper.builder().build().readTree(bytes);

        assertThat(node.propertyNames())
                .containsExactlyInAnyOrder("customerId", "orderIds", "total", "firstAt",
                        "lastAt");
    }

    @Test
    @DisplayName("null passe des deux cotes")
    void nullSurvivesBothWays() {
        assertThat(serde.serializer().serialize("t", null)).isNull();
        assertThat(serde.deserializer().deserialize("t", null)).isNull();
    }
}
