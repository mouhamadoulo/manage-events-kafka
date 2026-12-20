package com.formation.eda.events.payment;

import com.formation.eda.events.DomainEvent;
import com.formation.eda.events.EventEnvelope;

import java.math.BigDecimal;
import java.util.Objects;

/**
 * Une autorisation de paiement a ete annulee : le client est rembourse.
 *
 * <p><b>C'est la compensation au sens strict</b> ({@code docs/saga-commande.md} §5.2) : une action
 * inverse, visible, qui laisse une trace — et non un {@code rollback}. Rien n'est « annule » au
 * sens d'une transaction : le debit a eu lieu, il reste dans l'historique du client, et un second
 * mouvement le compense. C'est toute la difference entre une saga et une transaction distribuee,
 * et elle est <b>visible du client</b>, qui verra deux lignes sur son relevé.
 *
 * <p><b>Il porte le montant alors que l'{@code OrderCancelled} qui l'a cause ne le portait pas.</b>
 * Ce n'est pas une incoherence : {@code payment-service} est <b>proprietaire</b> de cette
 * information, et c'est precisement pour cela qu'il la publie — l'annulation demande de defaire,
 * le remboursement dit ce qui a ete defait.
 *
 * @param authorizationId l'autorisation compensee. Sans elle, le remboursement serait un virement
 *                        sans origine, impossible a rapprocher chez le prestataire.
 * @param refundId        la reference du remboursement lui-meme. Distincte de l'autorisation :
 *                        c'est un second mouvement, pas la disparition du premier.
 */
public record PaymentRefunded(
        EventEnvelope envelope,
        String orderId,
        String customerId,
        BigDecimal amount,
        String currency,
        String authorizationId,
        String refundId) implements DomainEvent {

    public static final int VERSION = 1;
    public static final String TYPE = "PaymentRefunded";

    public PaymentRefunded {
        Objects.requireNonNull(envelope, "envelope");
        requireText(orderId, "orderId");
        requireText(customerId, "customerId");
        requireText(authorizationId, "authorizationId");
        requireText(refundId, "refundId");
        Objects.requireNonNull(amount, "amount");
        if (amount.signum() <= 0) {
            // Un remboursement de zero n'est pas un remboursement : c'est un bug de calcul qui se
            // lirait comme une compensation reussie.
            throw new IllegalArgumentException("amount doit etre > 0, recu : " + amount);
        }
        if (currency == null || currency.length() != 3) {
            throw new IllegalArgumentException("currency doit etre un code ISO-4217, recu : " + currency);
        }
    }

    /** @param cause l'enveloppe de l'{@code OrderCancelled} qui a demande de defaire. */
    public static PaymentRefunded causedBy(EventEnvelope cause,
                                           String orderId,
                                           String customerId,
                                           BigDecimal amount,
                                           String currency,
                                           String authorizationId,
                                           String refundId) {
        return new PaymentRefunded(
                EventEnvelope.causedBy(TYPE, orderId, VERSION, cause),
                orderId,
                customerId,
                amount,
                currency,
                authorizationId,
                refundId);
    }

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
