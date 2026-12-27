package com.formation.eda.analytics.infrastructure.stream;

import com.formation.eda.analytics.domain.OrderLineDemand;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serializer;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

/**
 * Serde des lignes de commande re-clees par SKU, pour le topic de repartition de P9-T4.
 *
 * <p>Memes raisons de rester hors du Schema Registry que {@link RevenueSnapshotSerde} et
 * {@link StockPositionSerde}, qu'il faut lire pour le detail.
 *
 * <p><b>Ici le serde sert un topic de REPARTITION, pas un changelog</b>, et la difference compte
 * sur un point : un changelog est compacte et relu au demarrage, donc un changement de forme se
 * paie au prochain demarrage ; un topic de repartition est consomme puis purge, donc un
 * changement de forme ne gene que les records en vol. C'est la seule des trois formes qu'on peut
 * faire evoluer sans effacer quoi que ce soit — a condition que le service soit arrete.
 *
 * <p><b>Dette assumee</b> : ce fichier est le troisieme serde interne de forme identique
 * (cf. les deux cites plus haut). La triple repetition appelle un {@code InternalJsonSerde<T>}
 * generique ; elle est laissee telle quelle ici pour que les trois se lisent pareil, et notee
 * dans {@code docs/TASKS.md} comme nettoyage.
 */
public final class OrderLineDemandSerde implements Serde<OrderLineDemand> {

    private static final ObjectMapper MAPPER = JsonMapper.builder().build();

    @Override
    public Serializer<OrderLineDemand> serializer() {
        return (topic, demand) -> demand == null ? null : MAPPER.writeValueAsBytes(demand);
    }

    @Override
    public Deserializer<OrderLineDemand> deserializer() {
        return (topic, bytes) -> {
            if (bytes == null) {
                return null;
            }
            try {
                return MAPPER.readValue(bytes, OrderLineDemand.class);
            } catch (RuntimeException e) {
                throw new SerializationException(
                        "ligne de commande illisible depuis " + topic
                                + " — la forme a-t-elle change alors que des records etaient "
                                + "encore en vol dans la repartition ?", e);
            }
        };
    }
}
