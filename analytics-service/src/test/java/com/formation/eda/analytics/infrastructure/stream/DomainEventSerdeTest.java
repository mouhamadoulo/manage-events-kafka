package com.formation.eda.analytics.infrastructure.stream;

import com.formation.eda.kafka.json.EventJsonSchemaSerializer;
import com.formation.eda.kafka.json.EventTypeRoutingDeserializer;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Le serde est fait des deux moities de {@code common-kafka}, et c'est ce qui compte.
 *
 * <p>Sans broker ni registre : ce test ne verifie pas que la serialisation fonctionne — elle est
 * deja couverte dans {@code common-kafka} — mais que ce sont bien CES classes qui sont montees.
 * C'est la seule chose qui empeche la reintroduction du piege du type unique.
 */
class DomainEventSerdeTest {

    @Test
    void itreusesTheRoutingDeserializer() {
        try (DomainEventSerde serde = new DomainEventSerde()) {
            assertThat(serde.deserializer()).isInstanceOf(EventTypeRoutingDeserializer.class);
        }
    }

    /**
     * Le serialiseur est present bien que la topologie de P9-T1 ne publie rien.
     *
     * <p>Un serde est indivisible : la premiere agregation ecrite dans un changelog ou un topic
     * de sortie passera par lui. Un {@code null} ici ne se verrait qu'a ce moment-la.
     */
    @Test
    void itcarriesTheSerializerToo() {
        try (DomainEventSerde serde = new DomainEventSerde()) {
            assertThat(serde.serializer()).isInstanceOf(EventJsonSchemaSerializer.class);
        }
    }
}
