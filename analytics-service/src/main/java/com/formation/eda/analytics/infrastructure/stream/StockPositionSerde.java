package com.formation.eda.analytics.infrastructure.stream;

import com.formation.eda.analytics.domain.StockPosition;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serializer;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

/**
 * Serde de la position de stock, pour le changelog de son state store.
 *
 * <p>Memes raisons que {@link RevenueSnapshotSerde}, qu'il faut lire pour le detail : un etat
 * interne a la topologie n'entre pas au Schema Registry, sous peine de faire d'un changement
 * d'agregat une evolution de contrat a negocier.
 *
 * <p>Pas de {@code WRITE_BIGDECIMAL_AS_PLAIN} ici : cette position ne porte que des entiers. Un
 * stock est un comptage d'unites, pas une grandeur continue — et c'est aussi pourquoi un
 * {@code int} convient la ou un montant exige un {@code BigDecimal}.
 */
public final class StockPositionSerde implements Serde<StockPosition> {

    private static final ObjectMapper MAPPER = JsonMapper.builder().build();

    @Override
    public Serializer<StockPosition> serializer() {
        return (topic, position) -> position == null ? null : MAPPER.writeValueAsBytes(position);
    }

    @Override
    public Deserializer<StockPosition> deserializer() {
        return (topic, bytes) -> {
            if (bytes == null) {
                return null;
            }
            try {
                return MAPPER.readValue(bytes, StockPosition.class);
            } catch (RuntimeException e) {
                throw new SerializationException(
                        "position de stock illisible depuis le changelog de " + topic
                                + " — la forme de l'agregat a-t-elle change sans que "
                                + "l'application.id ait suivi ?", e);
            }
        };
    }
}
