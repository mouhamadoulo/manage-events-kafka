package com.formation.eda.analytics.infrastructure.stream;

import com.formation.eda.events.DomainEvent;
import com.formation.eda.kafka.json.EventJsonSchemaSerializer;
import com.formation.eda.kafka.json.EventTypeRoutingDeserializer;
import org.apache.kafka.common.serialization.Serdes;

/**
 * Le {@link org.apache.kafka.common.serialization.Serde} des evenements metier, pour Kafka
 * Streams.
 *
 * <p><b>Pourquoi une classe et non un bean.</b> Le binder Kafka Streams instancie le serde
 * nomme par {@code default.value.serde} <b>par reflexion</b>, puis l'appelle avec la
 * configuration fusionnee du binder — c'est par la que {@code schema.registry.url} arrive
 * jusqu'au delegue Confluent. Il lui faut donc un constructeur public sans argument et un nom
 * de classe stable. Un {@code @Bean Serde<DomainEvent>} n'aurait pas de nom a mettre dans la
 * configuration, et un serde construit a la main ne serait jamais configure.
 *
 * <p><b>Pourquoi reutiliser les deux moities de {@code common-kafka} telles quelles.</b> Le
 * format sur le fil est le meme que pour les cinq services de la saga : octet magique, id de
 * schema, puis le JSON (phase 2). Reecrire un serde ici ferait diverger la lecture de
 * l'ecriture sur un detail — et le detail le plus couteux est deja connu :
 * {@code json.value.type} ne designe qu'UNE classe, alors que {@code shop.order.events.v1}
 * transporte {@code OrderPlaced}, {@code OrderCancelled} et {@code OrderCompleted} depuis la
 * phase 6 (CLAUDE.md §5). {@link EventTypeRoutingDeserializer} aiguille sur l'en-tete
 * {@code eventType}, avec repli sur {@code envelope.eventType} : c'est exactement ce dont une
 * topologie a besoin, puisqu'elle lit le topic en entier et non un type choisi.
 *
 * <p><b>Pourquoi etendre {@code WrapperSerde}.</b> Son {@code configure(Map, boolean)} propage
 * aux deux moities — verifie au bytecode (`javap -c`), pas de memoire : il appelle
 * {@code serializer.configure} puis {@code deserializer.configure}. Sans cette propagation,
 * le delegue Confluent n'aurait pas d'URL de registre et echouerait au premier message.
 *
 * <p>Le serialiseur est presente alors que cette topologie-ci ne produit rien : un serde est
 * indivisible, et des la premiere agregation ecrite dans un topic ou un changelog, c'est lui
 * qui ecrira. Le laisser absent donnerait un {@code null} au premier {@code to()}.
 */
public final class DomainEventSerde extends Serdes.WrapperSerde<DomainEvent> {

    public DomainEventSerde() {
        super(new EventJsonSchemaSerializer(), new EventTypeRoutingDeserializer());
    }
}
