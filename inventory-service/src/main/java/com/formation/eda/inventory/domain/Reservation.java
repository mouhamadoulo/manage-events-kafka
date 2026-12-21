package com.formation.eda.inventory.domain;

import java.time.Instant;

/**
 * La decision de reservation d'une commande. Une ligne par commande, definitive.
 *
 * <p>Elle repond a « cette commande a-t-elle deja consomme du stock ? », ce que
 * {@code processed_event} ne peut pas dire : celui-la repond « ai-je deja vu cet evenement, dans ce
 * groupe », sa fenetre se purge au bout de 30 jours, et un rejeu manuel depuis la DLT la contourne.
 * Sur du stock, la difference n'est pas theorique : une double reservation fait disparaitre de la
 * marchandise sans qu'aucune commande ne l'explique.
 *
 * @param status {@link #RESERVED} ou {@link #UNAVAILABLE}
 * @param sku    l'article fautif sur un refus, {@code null} sur une reservation reussie
 */
public record Reservation(String orderId, String status, String sku, Instant decidedAt) {

    public static final String RESERVED = "RESERVED";
    public static final String UNAVAILABLE = "UNAVAILABLE";
    /** La reservation a ete rendue au stock : la commande a ete annulee (P6-T7, §5.3). */
    public static final String RELEASED = "RELEASED";
    /**
     * La commande a ete annulee <b>avant</b> toute decision de stock (§6.4). Ce n'est pas une
     * decision de ce service : c'est la memoire qu'il n'y en aura pas.
     */
    public static final String CANCELLED = "CANCELLED";

    public static Reservation reserved(String orderId, Instant decidedAt) {
        return new Reservation(orderId, RESERVED, null, decidedAt);
    }

    public static Reservation unavailable(String orderId, String sku, Instant decidedAt) {
        return new Reservation(orderId, UNAVAILABLE, sku, decidedAt);
    }

    public static Reservation cancelled(String orderId, Instant decidedAt) {
        return new Reservation(orderId, CANCELLED, null, decidedAt);
    }

    public boolean isReserved() {
        return RESERVED.equals(status);
    }

    public boolean isCancelled() {
        return CANCELLED.equals(status);
    }
}
