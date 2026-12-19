package com.formation.eda.events.inventory;

import com.formation.eda.events.DomainEvent;
import com.formation.eda.events.EventEnvelope;

import java.util.Objects;

/**
 * Le stock d'un article ne permet pas de servir une commande.
 *
 * <p><b>Un seul evenement, et rien d'autre.</b> Si une seule ligne manque, la reservation entiere
 * est refusee (elle est tout ou rien), donc aucune ligne n'a ete posee : il n'y a <b>rien a
 * liberer</b> sur ce chemin. C'est ce qui rend la compensation simple — {@code order-service}
 * annule la commande, et seul le paiement est a rembourser
 * ({@code docs/saga-commande.md} §5.2).
 *
 * <p>La cle de partition est le {@code sku} fautif, comme pour {@link StockReserved} : le fait
 * appartient au stock de cet article.
 *
 * <p><b>Ce n'est pas une panne.</b> Un stock insuffisant est un resultat metier : il se publie, il
 * ne se reessaie pas. Le reessayer dix fois ne ferait pas apparaitre de marchandise, et finirait
 * par mettre la commande en DLT, ou personne ne la verrait.
 *
 * @param requested quantite demandee par la commande
 * @param available quantite reellement disponible au moment de la decision. Volontairement dans
 *                  l'evenement : sans elle, le lecteur sait qu'il a echoue mais pas de combien, et
 *                  ne peut ni proposer un reliquat ni diagnostiquer un stock negatif.
 */
public record StockUnavailable(
        EventEnvelope envelope,
        String orderId,
        String sku,
        int requested,
        int available) implements DomainEvent {

    public static final int VERSION = 1;
    public static final String TYPE = "StockUnavailable";

    public StockUnavailable {
        Objects.requireNonNull(envelope, "envelope");
        requireText(orderId, "orderId");
        requireText(sku, "sku");
        if (requested <= 0) {
            throw new IllegalArgumentException("requested doit etre > 0, recu : " + requested);
        }
        if (available < 0) {
            throw new IllegalArgumentException("available ne peut pas etre negatif, recu : " + available);
        }
        if (available >= requested) {
            // WHY cette verification : un StockUnavailable dont le disponible couvre le demande
            // est un bug de calcul qui se lirait comme une rupture de stock. Il ferait annuler une
            // commande servable, et le diagnostic partirait chercher le probleme dans le stock.
            throw new IllegalArgumentException(
                    "available (" + available + ") couvre requested (" + requested
                            + ") : ce n'est pas une rupture");
        }
    }

    /** @param cause l'enveloppe du {@code PaymentAuthorized} qui a provoque la tentative. */
    public static StockUnavailable causedBy(EventEnvelope cause,
                                            String orderId,
                                            String sku,
                                            int requested,
                                            int available) {
        return new StockUnavailable(
                EventEnvelope.causedBy(TYPE, sku, VERSION, cause),
                orderId,
                sku,
                requested,
                available);
    }

    @Override
    public String partitionKey() {
        return sku;
    }

    private static void requireText(String value, String field) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(field + " ne peut pas etre vide");
        }
    }
}
