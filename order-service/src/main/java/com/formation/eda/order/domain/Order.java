package com.formation.eda.order.domain;

import com.formation.eda.events.DomainEvent;
import com.formation.eda.events.order.OrderCancelled;
import com.formation.eda.events.order.OrderChannel;
import com.formation.eda.events.order.OrderCompleted;
import com.formation.eda.events.order.OrderLine;
import com.formation.eda.events.order.OrderPlaced;

import java.math.BigDecimal;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * L'agregat {@code Order}, obtenu en <b>repliant</b> son histoire (P8-T2).
 *
 * <p>Ce n'est pas une entite : rien ne le charge, rien ne le sauvegarde. Il n'existe que comme
 * resultat de {@link #rebuild}, et chaque {@code apply} rend une <b>nouvelle</b> instance. L'etat
 * n'est plus la verite — il n'en est qu'un resume, recalculable a tout moment depuis
 * {@code order_events}.
 *
 * <p><b>Ce que cet agregat ne sait PAS encore, et pourquoi.</b> Les etats intermediaires
 * {@code PENDING_STOCK} et {@code PENDING_SHIPMENT} sont <b>inatteignables</b> par ce repli, et
 * c'est exact : {@code order-service} ne publie que trois faits sur la commande
 * ({@code OrderPlaced}, {@code OrderCompleted}, {@code OrderCancelled}). Les transitions
 * intermediaires sont aujourd'hui des reactions a des evenements d'<b>autres</b> services
 * ({@code PaymentAuthorized}, {@code StockReserved}), ecrites directement dans la table
 * {@code orders} de la saga sans jamais devenir des faits de la commande. Les rendre visibles ici
 * suppose d'en faire des evenements a part entiere — ce qui touche ce que la saga publie, pas la
 * facon de replier. La table {@code orders} reste donc la verite de la saga jusqu'a P8-T4.
 *
 * @param version la sequence du <b>dernier</b> evenement applique. C'est elle que P8-T3 comparera
 *                pour le controle de concurrence optimiste : « j'ai lu la version n, j'ecris en
 *                n+1 ». La deduire de la taille de l'histoire serait faux des qu'une sequence
 *                manque — et une sequence qui manque est justement refusee ici.
 */
public record Order(
        String orderId,
        String customerId,
        OrderStatus status,
        List<OrderLine> lines,
        BigDecimal totalAmount,
        String currency,
        String shipmentId,
        String cancellationReason,
        OrderChannel channel,
        long version) {

    public Order {
        lines = lines == null ? List.of() : List.copyOf(lines);
        // LE DOMAINE EXIGE le canal, la ou le contrat de transport le tolere absent (P8-T8).
        //
        // C'est la repartition voulue : OrderPlaced accepte un channel null parce que les topics
        // portent des messages v1 que quatre services relisent avec cette classe. Ici, en aval de
        // l'upcasting, un null ne peut plus vouloir dire « pas encore upcaste » — il voudrait dire
        // qu'un upcaster manque, et le silence ferait un etat plausible et faux. UNKNOWN est une
        // valeur ; null est une erreur de cablage.
        Objects.requireNonNull(channel, "channel : un agregat replie sans canal signale un upcaster manquant");
    }

    /**
     * Reconstruit l'agregat a partir de son histoire, telle que l'event store la rend.
     *
     * <p>Les refus ci-dessous ne sont pas de la defiance envers l'appelant : ils sont la seule
     * facon de distinguer « cet etat est le bon » de « cet etat est ce que j'ai pu bricoler avec
     * ce que j'ai lu ». Un repli permissif ne leve jamais, et c'est precisement le probleme.
     *
     * @param history les lignes d'histoire, <b>triees par sequence croissante</b> — ce que
     *                {@code OrderEventStore.load} garantit
     * @return vide si l'histoire est vide : « cette commande n'existe pas » n'est pas « cette
     *         commande est vide »
     * @throws CorruptedHistoryException si les sequences ne sont pas contigues a partir de 1, si
     *         l'histoire ne commence pas par un {@code OrderPlaced}, si un type est inconnu, ou si
     *         un evenement suit un etat terminal
     */
    public static Optional<Order> rebuild(List<OrderEventRecord> history, OrderEventDecoder decoder) {
        if (history == null || history.isEmpty()) {
            return Optional.empty();
        }

        Order order = null;
        long expected = 1;
        for (OrderEventRecord record : history) {
            // WHY verifier la contiguite ICI, et pas faire confiance au store : un evenement
            // manquant ne se voit pas. Le repli produirait un etat parfaitement coherent, et faux
            // — une commande annulee affichee « en attente de paiement ». Rien ne leverait.
            if (record.sequence() != expected) {
                throw new CorruptedHistoryException(
                        "histoire de %s discontinue : sequence %d attendue, %d lue"
                                .formatted(record.aggregateId(), expected, record.sequence()));
            }
            expected++;

            DomainEvent event = decoder.decode(record);
            order = order == null ? create(record, event) : order.apply(record, event);
        }
        return Optional.of(order);
    }

    /**
     * Reprend le repli a partir d'une photographie (P8-T7).
     *
     * <p><b>Ce que cette methode NE verifie PAS, et c'est delibere.</b> {@link #rebuild} exige que
     * l'histoire commence a la sequence 1 par un {@code OrderPlaced} — les deux seules facons de
     * savoir que l'etat obtenu est complet. Ici, la photo <b>est</b> ce debut : exiger un
     * {@code OrderPlaced} rendrait la reprise impossible. La contrepartie est que la photo doit
     * etre digne de confiance, d'ou la verification de son empreinte de forme <b>avant</b> d'entrer
     * ici.
     *
     * <p>Ce qui reste verifie, en revanche, est la <b>contiguite</b> : la suite doit commencer
     * exactement a {@code base.version() + 1}. Un trou entre la photo et la suite produirait un etat
     * coherent et faux, exactement comme un trou dans une histoire complete.
     *
     * @param base la photo, dont le {@code version} est la sequence du dernier evenement contenu
     * @param tail les evenements <b>strictement posterieurs</b>, tries par sequence croissante
     * @throws CorruptedHistoryException si la suite n'enchaine pas sur la photo, si un type est
     *         inconnu, ou si un evenement suit un etat terminal
     */
    public static Order resume(Order base, List<OrderEventRecord> tail, OrderEventDecoder decoder) {
        Order order = base;
        long expected = base.version() + 1;
        for (OrderEventRecord record : tail) {
            if (record.sequence() != expected) {
                throw new CorruptedHistoryException(
                        "histoire de %s : la photo s'arrete en %d, sequence %d attendue, %d lue"
                                .formatted(record.aggregateId(), base.version(), expected,
                                        record.sequence()));
            }
            expected++;
            order = order.apply(record, decoder.decode(record));
        }
        return order;
    }

    private static Order create(OrderEventRecord record, DomainEvent event) {
        if (!(event instanceof OrderPlaced placed)) {
            // Une histoire qui commence ailleurs qu'a sa creation n'est pas une histoire partielle
            // qu'on pourrait completer : c'est une histoire dont on a perdu le debut, donc les
            // lignes, le montant et le client.
            throw new CorruptedHistoryException(
                    "histoire de %s : le premier evenement est %s, un OrderPlaced etait attendu"
                            .formatted(record.aggregateId(), record.eventType()));
        }
        if (placed.channel() == null) {
            // Un OrderPlaced arrive ici sans canal : l'upcasting ne l'a pas traite. Refuser est la
            // seule reponse juste — un UNKNOWN pose ici ferait croire que l'upcasting a tourne, et
            // le jour ou un upcaster v2 -> v3 manquera, c'est un champ de plus qui disparaitra en
            // silence.
            throw new CorruptedHistoryException(
                    ("histoire de %s : OrderPlaced sans canal en sequence %d. "
                            + "Un upcaster manque pour la version %d du contrat.")
                            .formatted(record.aggregateId(), record.sequence(),
                                    placed.envelope().version()));
        }
        return new Order(
                placed.orderId(),
                placed.customerId(),
                OrderStatus.PENDING_PAYMENT,
                placed.lines(),
                placed.totalAmount(),
                placed.currency(),
                null,
                null,
                placed.channel(),
                record.sequence());
    }

    /**
     * Applique un evenement et rend le nouvel etat.
     *
     * <p>Le {@code switch} est <b>exhaustif par refus</b> et non par defaut : un type inconnu leve.
     * Un {@code default -> this} serait le piege central du pattern — un deploiement plus ancien
     * lisant une histoire ecrite par un plus recent afficherait des commandes livrees comme etant
     * en attente, sans une erreur et sans un log.
     */
    private Order apply(OrderEventRecord record, DomainEvent event) {
        if (status.isTerminal()) {
            // Un etat terminal ne se rouvre jamais (docs/saga-commande.md §6.4). Si l'histoire en
            // contient un quand meme, c'est l'ECRITURE qui a eu tort, et replier en silence
            // reviendrait a cacher la corruption plutot qu'a la signaler.
            throw new CorruptedHistoryException(
                    "histoire de %s : %s en sequence %d suit l'etat terminal %s"
                            .formatted(record.aggregateId(), record.eventType(),
                                    record.sequence(), status));
        }

        return switch (event) {
            case OrderCompleted completed -> new Order(
                    orderId, customerId, OrderStatus.COMPLETED, lines, totalAmount, currency,
                    completed.shipmentId(), null, channel, record.sequence());

            case OrderCancelled cancelled -> new Order(
                    orderId, customerId, OrderStatus.CANCELLED, lines, totalAmount, currency,
                    shipmentId, cancelled.reason(), channel, record.sequence());

            case OrderPlaced ignored -> throw new CorruptedHistoryException(
                    "histoire de %s : un second OrderPlaced en sequence %d"
                            .formatted(record.aggregateId(), record.sequence()));

            default -> throw new CorruptedHistoryException(
                    "histoire de %s : type d'evenement inconnu %s en sequence %d"
                            .formatted(record.aggregateId(), record.eventType(), record.sequence()));
        };
    }
}
