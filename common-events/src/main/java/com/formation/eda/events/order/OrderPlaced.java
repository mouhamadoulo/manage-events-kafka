package com.formation.eda.events.order;

import com.formation.eda.events.DomainEvent;
import com.formation.eda.events.EventEnvelope;

import java.math.BigDecimal;
import java.util.List;
import java.util.Objects;

/**
 * Premier evenement de la saga : une commande a ete acceptee par order-service.
 *
 * <p>Nom au passe (CLAUDE.md §4) : c'est un fait, pas une demande. Aucun consumer n'est
 * oblige d'y reagir, et order-service ne sait pas qui ecoute. C'est toute la difference
 * avec un appel REST a payment-service.
 *
 * <p>L'evenement est <b>autoportant</b> : il contient tout ce dont payment-service,
 * inventory-service et shipping-service ont besoin. Un consumer qui devrait rappeler
 * order-service pour completer l'information recreerait le couplage temporel qu'on cherche
 * a supprimer.
 */
public record OrderPlaced(
        EventEnvelope envelope,
        String orderId,
        String customerId,
        List<OrderLine> lines,
        BigDecimal totalAmount,
        String currency,
        OrderChannel channel) implements DomainEvent {

    /**
     * Version du contrat. Passee a 2 en P8-T8 : ajout de {@link #channel}.
     *
     * <p>C'est cette valeur, portee par l'enveloppe de chaque evenement <b>deja ecrit</b>, qui
     * permet a l'upcasting de savoir quelle forme il relit. Elle n'est donc pas decorative : sans
     * elle, distinguer un payload v1 d'un payload v2 reviendrait a deviner d'apres les champs
     * presents — ce qui marche jusqu'a la premiere v3 qui en retire un.
     */
    public static final int VERSION = 2;

    /** Nom logique, utilise par les consumers pour router. Decorrele du nom de classe. */
    public static final String TYPE = "OrderPlaced";

    public OrderPlaced {
        Objects.requireNonNull(envelope, "envelope");
        requireText(orderId, "orderId");
        requireText(customerId, "customerId");
        requireText(currency, "currency");
        Objects.requireNonNull(lines, "lines");
        if (lines.isEmpty()) {
            throw new IllegalArgumentException("une commande sans ligne n'a pas de sens");
        }
        // Copie defensive : un record n'est immuable que si ses composants le sont, et une
        // List passee par l'appelant peut etre modifiee apres construction.
        lines = List.copyOf(lines);
        Objects.requireNonNull(totalAmount, "totalAmount");
        if (totalAmount.signum() <= 0) {
            throw new IllegalArgumentException("totalAmount doit etre > 0, recu : " + totalAmount);
        }
        // channel N'EST PAS exige, et c'est le seul composant de ce record a ne pas l'etre.
        //
        // WHY : ce record est deserialise depuis DEUX sources, et l'une des deux contient
        // deja des messages sans ce champ. Les topics portent des OrderPlaced v1 pour toute la
        // duree de retention, et les quatre consumers de la saga les relisent avec CETTE classe.
        // Exiger le champ ferait echouer la deserialisation de chaque message v1 — c'est-a-dire
        // casser quatre services sans qu'une ligne de leur code ne change, le piege deja paye en
        // P6-T5 avec l'ajout d'un TYPE sur un topic.
        //
        // La rigueur est donc deplacee la ou elle ne casse rien : le DOMAINE refuse null
        // (Order.create), et l'upcasting garantit qu'une histoire v1 y arrive en UNKNOWN. Ici,
        // null se lit « payload v1, canal pas encore upcaste » — jamais « pas de canal ».
    }

    /**
     * Fabrique un evenement racine : total calcule, enveloppe generee.
     *
     * <p>Le total est calcule ici et stocke dans l'evenement plutot que recalcule par chaque
     * consumer : si la regle de calcul change (remise, taxe), les evenements deja publies
     * doivent garder le montant sur lequel le client s'est engage.
     */
    public static OrderPlaced of(String orderId, String customerId, List<OrderLine> lines,
                                 String currency, OrderChannel channel) {
        Objects.requireNonNull(lines, "lines");
        Objects.requireNonNull(channel, "channel");
        BigDecimal total = lines.stream()
                .map(OrderLine::lineTotal)
                .reduce(BigDecimal.ZERO, BigDecimal::add);
        return new OrderPlaced(
                EventEnvelope.root(TYPE, orderId, VERSION),
                orderId,
                customerId,
                lines,
                total,
                currency,
                channel);
    }

    /**
     * Fabrique un evenement dont le canal n'est pas connu de l'appelant.
     *
     * <p>Reservee aux chemins qui n'ont <b>reellement</b> pas l'information : le laboratoire, la
     * demonstration de double ecriture, et les tests. {@link OrderChannel#UNKNOWN} y est un constat
     * exact, pas une commodite — le chemin de production
     * ({@code PlaceOrderService}) passe le canal recu dans la requete.
     */
    public static OrderPlaced of(String orderId, String customerId, List<OrderLine> lines, String currency) {
        return of(orderId, customerId, lines, currency, OrderChannel.UNKNOWN);
    }

    /**
     * Cle de partition = orderId.
     *
     * <p>WHY: tous les evenements d'une commande doivent arriver dans l'ordre ou ils se sont
     * produits ({@code OrderPlaced} avant {@code OrderCancelled}). Meme cle = meme partition
     * = ordre garanti. Cle nulle = repartition round-robin = desordre possible sur une meme
     * commande, donc interdite sur un topic metier (CLAUDE.md §2, regle d'or).
     */
    @Override
    public String partitionKey() {
        return orderId;
    }

    private static void requireText(String value, String field) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(field + " ne peut pas etre vide");
        }
    }
}
