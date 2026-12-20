package com.formation.eda.payment.domain;

import java.time.Instant;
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

    /**
     * Inscrit le remboursement de cette commande, si personne ne l'a deja fait.
     *
     * <p>Meme forme que {@link #claim} et pour la meme raison : la <b>verification</b> et
     * l'<b>ecriture</b> sont une seule instruction. Un {@code find} suivi d'un {@code update}
     * laisserait deux consumers du meme groupe conclure tous les deux « pas encore rembourse », et
     * le client serait credite deux fois — le symetrique exact du double debit.
     *
     * <p>C'est ce qui rend la compensation <b>idempotente par construction</b> (§5.3), et une
     * compensation qui ne l'est pas ne vaut rien : {@code OrderCancelled} peut etre relivre, et le
     * sera.
     *
     * @return vrai si ce remboursement vient d'etre inscrit ; faux si la ligne en portait deja un,
     *         ou si cette commande n'a aucune autorisation a defaire.
     */
    boolean refund(String orderId, String refundId, Instant refundedAt);

    Optional<PaymentRecord> find(String orderId);
}
