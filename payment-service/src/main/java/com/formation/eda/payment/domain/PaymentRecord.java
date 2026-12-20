package com.formation.eda.payment.domain;

import java.math.BigDecimal;
import java.time.Instant;

/**
 * L'etat du paiement d'une commande, du point de vue de ce service.
 *
 * <p>Une ligne par commande, et elle ne change plus une fois ecrite (le remboursement de P6-T6
 * ajoutera une colonne, pas une seconde ligne). C'est la reponse a « ai-je deja engage cette
 * ressource ? », qui n'est pas la meme question que « ai-je deja vu cet evenement ? » — a
 * laquelle repond {@code processed_event} (cf. ADR-004 §4).
 *
 * @param status          {@link #AUTHORIZED} ou {@link #DECLINED}
 * @param authorizationId reference de l'autorisation, {@code null} sur un refus. C'est elle
 *                        qu'un remboursement annulera : sans elle, il n'y a rien a compenser.
 * @param declineReason   motif, {@code null} sur une autorisation
 */
public record PaymentRecord(
        String orderId,
        String customerId,
        String status,
        BigDecimal amount,
        String currency,
        String authorizationId,
        String declineReason,
        Instant decidedAt) {

    public static final String AUTHORIZED = "AUTHORIZED";
    public static final String DECLINED = "DECLINED";
    /**
     * La commande a ete annulee <b>avant</b> toute decision de paiement (P6-T7, §6.4). Ce n'est
     * pas une decision de ce service : c'est la memoire qu'il n'y en aura pas.
     */
    public static final String CANCELLED = "CANCELLED";

    public boolean isAuthorized() {
        return AUTHORIZED.equals(status);
    }

    public boolean isCancelled() {
        return CANCELLED.equals(status);
    }

    /**
     * La ligne de memoire d'une commande annulee avant toute decision.
     *
     * <p>Ni montant ni devise : ce service ne les connait pas — {@code OrderCancelled} n'en
     * transporte pas, justement parce que c'est lui qui les possede.
     */
    public static PaymentRecord cancelled(String orderId, String customerId, Instant decidedAt) {
        return new PaymentRecord(orderId, customerId, CANCELLED, null, null, null, null,
                decidedAt);
    }
}
