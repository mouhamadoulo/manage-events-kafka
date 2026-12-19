package com.formation.eda.payment.domain;

import java.util.Optional;

/**
 * Le registre des decisions de paiement.
 *
 * <p>WHY une interface alors qu'il n'y aura qu'une implementation : le cas d'usage se teste
 * ainsi sans Postgres, et surtout le contrat de {@link #claim} se <b>lit</b> — « la premiere
 * ecriture gagne » — au lieu d'etre une propriete cachee d'un {@code on conflict do nothing}
 * enfoui dans du SQL.
 */
public interface PaymentLedger {

    /**
     * Reserve la decision de cette commande.
     *
     * <p>C'est une operation <b>atomique de prise</b>, pas une ecriture : elle repond « est-ce moi
     * qui decide ? ». Implementee par {@code insert ... on conflict (order_id) do nothing}.
     *
     * <p>WHY pas un {@code find} suivi d'un {@code insert} : entre les deux, une autre instance du
     * meme groupe — ou le meme evenement arrive par un etage de retry — peut inserer. Les deux
     * verraient « rien en base », les deux autoriseraient, et le client serait debite deux fois.
     * La verification et l'ecriture doivent etre <b>la meme</b> operation.
     *
     * @return vrai si cette ligne vient d'etre ecrite ; faux si la commande avait deja une
     *         decision, auquel cas rien n'a ete modifie.
     */
    boolean claim(PaymentRecord record);

    Optional<PaymentRecord> find(String orderId);
}
