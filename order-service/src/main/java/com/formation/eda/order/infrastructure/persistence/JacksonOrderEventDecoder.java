package com.formation.eda.order.infrastructure.persistence;

import com.formation.eda.events.DomainEvent;
import com.formation.eda.events.order.OrderCancelled;
import com.formation.eda.events.order.OrderCompleted;
import com.formation.eda.events.order.OrderPlaced;
import com.formation.eda.order.domain.CorruptedHistoryException;
import com.formation.eda.order.domain.OrderEventDecoder;
import com.formation.eda.order.domain.OrderEventRecord;
import com.formation.eda.order.domain.OrderEventUpcaster;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.cfg.JsonNodeFeature;
import tools.jackson.databind.node.ObjectNode;

import java.util.HashMap;
import java.util.List;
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
 * <p><b>C'est ici que vit l'upcasting (P8-T8)</b> : relire une histoire ecrite par une version
 * anterieure du code est une affaire de <b>decodage</b>, et l'agregat n'a pas a en savoir quoi que
 * ce soit. Le payload est transforme en <b>JSON</b>, avant toute deserialisation : passer par la
 * classe courante supposerait qu'elle sache representer la forme ancienne, ce qui n'est vrai que
 * pour un ajout de champ et faux des le premier renommage.
 *
 * <p><b>La chaine est bornee par un compteur, et non par la confiance.</b> Chaque upcaster rend un
 * payload d'une version superieure, donc la boucle termine — a condition qu'il mette a jour
 * l'enveloppe. Un upcaster qui l'oublierait ferait tourner cette boucle indefiniment sur un
 * payload qui ne change plus : la borne transforme ce blocage en erreur lisible.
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

    /**
     * Borne du nombre d'upcastings enchaines sur un seul payload.
     *
     * <p>Genereuse a dessein : elle n'est pas la pour limiter le nombre de versions du contrat,
     * mais pour transformer un upcaster qui n'avance pas en erreur lisible plutot qu'en boucle
     * infinie — et une boucle infinie dans un decodeur bloque la partition du consumer qui l'appelle.
     */
    private static final int MAX_UPCAST_STEPS = 50;

    private final ObjectMapper objectMapper;

    /**
     * Le mapper du passage par l'arbre JSON, derive de celui de l'application.
     *
     * <p><b>POURQUOI UN MAPPER A PART, ET CE QU'IL CHANGE.</b> Lire un payload en arbre puis le
     * reserialiser doit etre une operation <b>neutre</b> sur tout ce que l'upcaster ne touche pas.
     * Elle ne l'est pas par defaut : {@code 20.00} devient un {@code double}, puis repart en
     * {@code 20.0}. Le JSON reste valide, le nombre reste juste, et <b>l'echelle monetaire est
     * perdue</b> — le piege deja paye deux fois dans ce depot, ici sur un chemin neuf. Deux
     * reglages l'evitent : lire les decimaux en {@code BigDecimal}, et ne pas en retirer les zeros
     * de fin.
     *
     * <p>Il est <b>derive</b> de celui de l'application ({@code rebuild()}) et non construit a
     * neuf : tout le reste de la configuration — modules de date, strategies de nommage — doit
     * rester identique, sinon la relecture differerait de l'ecriture sur un autre detail.
     */
    private final ObjectMapper treeMapper;

    /** Les upcasters, indexes par type logique puis par version de depart. */
    private final Map<String, Map<Integer, OrderEventUpcaster>> upcasters;

    public JacksonOrderEventDecoder(ObjectMapper objectMapper) {
        this(objectMapper, List.of(new OrderPlacedV1ToV2Upcaster()));
    }

    public JacksonOrderEventDecoder(ObjectMapper objectMapper, List<OrderEventUpcaster> upcasters) {
        this.objectMapper = objectMapper;
        this.treeMapper = objectMapper.rebuild()
                .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
                .disable(JsonNodeFeature.STRIP_TRAILING_BIGDECIMAL_ZEROES)
                .build();
        Map<String, Map<Integer, OrderEventUpcaster>> indexed = new HashMap<>();
        for (OrderEventUpcaster upcaster : upcasters) {
            Map<Integer, OrderEventUpcaster> byVersion =
                    indexed.computeIfAbsent(upcaster.eventType(), key -> new HashMap<>());
            OrderEventUpcaster previous = byVersion.put(upcaster.from(), upcaster);
            if (previous != null) {
                // Deux upcasters pour la meme marche : lequel s'applique ? Le resultat dependrait
                // de l'ordre de la liste, donc de l'ordre de declaration d'une configuration —
                // une histoire qui se relit differemment selon un detail de cablage.
                throw new IllegalArgumentException(
                        "deux upcasters pour %s depuis la version %d"
                                .formatted(upcaster.eventType(), upcaster.from()));
            }
        }
        this.upcasters = Map.copyOf(indexed);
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
            return objectMapper.readValue(upcastedPayload(record), type);
        } catch (CorruptedHistoryException e) {
            throw e;
        } catch (RuntimeException e) {
            // Jackson 3 leve des RuntimeException ; l'envelopper garde a l'appelant un seul type
            // d'echec a traiter, et surtout le marque comme DEFINITIF — relire le meme payload
            // donnera le meme resultat, donc un reessai ne sert a rien.
            throw new CorruptedHistoryException(
                    "histoire de %s : payload illisible en sequence %d (%s)"
                            .formatted(record.aggregateId(), record.sequence(), record.eventType()), e);
        }
    }

    /**
     * Fait remonter le payload jusqu'a la version courante du contrat, une marche a la fois.
     *
     * <p>Un payload deja a jour ne traverse aucun upcaster et n'est pas reserialise : le chemin
     * nominal ne paie donc qu'une lecture de l'enveloppe.
     */
    private String upcastedPayload(OrderEventRecord record) {
        Map<Integer, OrderEventUpcaster> byVersion = upcasters.get(record.eventType());
        if (byVersion == null || byVersion.isEmpty()) {
            return record.payload();
        }

        ObjectNode payload = (ObjectNode) treeMapper.readTree(record.payload());
        int steps = 0;
        while (true) {
            int version = payloadVersion(record, payload);
            OrderEventUpcaster upcaster = byVersion.get(version);
            if (upcaster == null) {
                // Plus d'upcaster pour cette version : soit le payload est a jour, soit il vient
                // d'un code PLUS RECENT que celui-ci. Les deux se lisent pareil ici, et c'est la
                // deserialisation qui tranchera — un champ en trop fera echouer la classe courante,
                // ce qui est le bon comportement : refuser de repondre plutot que repondre de
                // travers.
                return steps == 0 ? record.payload() : payload.toString();
            }
            if (++steps > MAX_UPCAST_STEPS) {
                throw new CorruptedHistoryException(
                        ("histoire de %s : upcasting de %s bloque en version %d apres %d etapes. "
                                + "Un upcaster ne met probablement pas a jour l'enveloppe.")
                                .formatted(record.aggregateId(), record.eventType(), version, steps - 1));
            }
            payload = upcaster.upcast(payload);
        }
    }

    private static int payloadVersion(OrderEventRecord record, ObjectNode payload) {
        JsonNode envelope = payload.get("envelope");
        JsonNode version = envelope == null ? null : envelope.get("version");
        if (version == null || !version.isIntegralNumber()) {
            // Sans version, impossible de savoir quelle forme on relit. Deviner d'apres les champs
            // presents marche jusqu'a la premiere version qui en RETIRE un — et echoue alors en
            // silence, en choisissant le mauvais upcaster.
            throw new CorruptedHistoryException(
                    "histoire de %s : payload sans version d'enveloppe en sequence %d (%s)"
                            .formatted(record.aggregateId(), record.sequence(), record.eventType()));
        }
        return version.asInt();
    }
}
