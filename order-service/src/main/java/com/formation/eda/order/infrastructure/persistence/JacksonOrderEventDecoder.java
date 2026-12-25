package com.formation.eda.order.infrastructure.persistence;

import com.formation.eda.events.DomainEvent;
import com.formation.eda.events.order.OrderCancelled;
import com.formation.eda.events.order.OrderCompleted;
import com.formation.eda.events.order.OrderPlaced;
import com.formation.eda.order.domain.CorruptedHistoryException;
import com.formation.eda.order.domain.OrderEventDecoder;
import com.formation.eda.order.domain.OrderEventRecord;
import tools.jackson.databind.ObjectMapper;

import java.util.Map;

/**
 * Le decodeur de l'event store : d'un {@code event_type} et d'un payload JSON vers un evenement du
 * contrat.
 *
 * <p><b>WHY un catalogue explicite et non le nom de classe.</b> Stocker
 * {@code com.formation.eda.events.order.OrderPlaced} dans la colonne {@code event_type} ferait de
 * chaque renommage de classe, et de chaque deplacement de paquet, une migration de donnees — et
 * d'un refactoring anodin une histoire illisible. Le nom <b>logique</b> ({@code OrderPlaced.TYPE})
 * est deja decorrele du nom de classe dans {@code common-events}, pour la meme raison, et c'est
 * lui que la table garde.
 *
 * <p><b>WHY le mapper de l'application et non un mapper a nous.</b> Le payload de l'event store est
 * ecrit par le meme Jackson 3 que celui de l'outbox. Un second mapper, regle autrement, relirait
 * autrement — et le depot a deja paye deux fois qu'un detail de mapper change silencieusement la
 * valeur d'un champ (l'echelle d'un {@code BigDecimal}, le format d'un {@code Instant}).
 *
 * <p>C'est ici que vivra l'upcasting de P8-T8 : relire une histoire ecrite par une version
 * anterieure du code est une affaire de <b>decodage</b>, et l'agregat n'a pas a en savoir quoi que
 * ce soit.
 */
public class JacksonOrderEventDecoder implements OrderEventDecoder {

    /**
     * Les types que cet agregat sait replier. La liste est volontairement la <b>meme</b> que celle
     * du {@code switch} de {@code Order.apply} : un type present ici et absent la-bas serait decode
     * puis refuse, ce qui est bruyant et donc sans danger — l'inverse est impossible, le decodage
     * venant d'abord.
     */
    private static final Map<String, Class<? extends DomainEvent>> CATALOG = Map.of(
            OrderPlaced.TYPE, OrderPlaced.class,
            OrderCompleted.TYPE, OrderCompleted.class,
            OrderCancelled.TYPE, OrderCancelled.class);

    private final ObjectMapper objectMapper;

    public JacksonOrderEventDecoder(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    @Override
    public DomainEvent decode(OrderEventRecord record) {
        Class<? extends DomainEvent> type = CATALOG.get(record.eventType());
        if (type == null) {
            // Ne JAMAIS rendre null ni un evenement neutre : un evenement saute produit un etat
            // plausible et faux. Un deploiement plus ancien lisant une histoire ecrite par un plus
            // recent doit refuser de repondre, pas repondre de travers.
            throw new CorruptedHistoryException(
                    "histoire de %s : type d'evenement inconnu %s en sequence %d"
                            .formatted(record.aggregateId(), record.eventType(), record.sequence()));
        }
        try {
            return objectMapper.readValue(record.payload(), type);
        } catch (RuntimeException e) {
            // Jackson 3 leve des RuntimeException ; l'envelopper garde a l'appelant un seul type
            // d'echec a traiter, et surtout le marque comme DEFINITIF — relire le meme payload
            // donnera le meme resultat, donc un reessai ne sert a rien.
            throw new CorruptedHistoryException(
                    "histoire de %s : payload illisible en sequence %d (%s)"
                            .formatted(record.aggregateId(), record.sequence(), record.eventType()), e);
        }
    }
}
