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

    public boolean isAuthorized() {
        return AUTHORIZED.equals(status);
    }
}
