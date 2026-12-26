package com.formation.eda.order.domain;

import java.util.Optional;

/**
 * Le cache de photographies d'agregats (P8-T7).
 *
 * <p><b>Ce port est celui d'un CACHE.</b> Aucune de ses methodes n'est necessaire a la correction
 * du systeme : vider la table entiere ne fait perdre que du temps de calcul. C'est ce qui autorise
 * {@link #save} a echouer sans consequence — et c'est pourquoi l'appelant <b>avale</b> son echec au
 * lieu de le propager. Un cache qui fait echouer une lecture est pire que pas de cache.
 */
public interface OrderSnapshotStore {

    /**
     * Ecrit ou remplace la photo d'une commande.
     *
     * <p>Sans condition sur la version, contrairement a {@code OrderSummaryStore.save} : il n'y a
     * pas de lecteur a proteger d'un retour en arriere, seulement une photo a remplacer. Au pire,
     * une photo plus ancienne ecrase une plus recente et la prochaine lecture replie quelques
     * evenements de plus.
     */
    void save(String aggregateId, OrderSnapshot snapshot);

    /**
     * @return la photo, ou vide s'il n'y en a pas. Une photo <b>illisible</b> (payload corrompu)
     *         rend egalement vide : le cache n'a pas le droit de faire echouer une lecture que le
     *         repli integral saurait servir
     */
    Optional<OrderSnapshot> find(String aggregateId);

    /** Vide le cache. Sans effet sur la correction du systeme — c'est tout l'interet. */
    int clear();
}
