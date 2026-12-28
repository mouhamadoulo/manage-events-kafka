package com.formation.eda.inventory.domain;

import java.util.List;
import java.util.Map;
import java.util.Optional;

/** Le stock et les decisions de reservation. */
public interface InventoryLedger {

    /**
     * Verrouille les lignes de stock des articles demandes et rend leur disponible.
     *
     * <p><b>WHY un verrou et pas une simple lecture</b> : entre « il reste 1 » et « j'en prends
     * 1 », une autre transaction peut en prendre 1. Sans {@code for update}, deux commandes
     * concurrentes sur le dernier article reussissent toutes les deux et le stock passe a -1.
     *
     * <p><b>WHY l'ordre des skus est impose a l'appelant</b> : deux commandes qui partagent deux
     * articles et les verrouillent en sens inverse se bloquent mutuellement. Postgres detecte
     * l'interblocage et tue l'une des deux — donc une commande part en retry pour une raison qui
     * n'a rien a voir avec le stock, et de facon intermittente. Verrouiller toujours dans le meme
     * ordre rend l'interblocage <b>impossible</b>, au lieu de le rendre rare.
     *
     * @param skus les articles, <b>tries</b>, sans doublon
     * @return le disponible par article. Un article inconnu du stock rend 0 : c'est une rupture,
     *         pas une panne.
     */
    Map<String, Integer> lockAvailable(List<String> skus);

    /**
     * Deduit la quantite du disponible et l'ajoute au reserve. A appeler sous le verrou.
     *
     * @return l'etat de l'article APRES le mouvement, rendu par l'instruction elle-meme
     *         ({@code update ... returning}). C'est lui qui part dans
     *         {@code StockStateChanged} : voir {@link StockState}.
     */
    StockState reserve(String sku, int quantity);

    /**
     * Enregistre la decision de cette commande, si elle n'en avait pas.
     *
     * @return vrai si la decision vient d'etre ecrite ; faux si la commande en avait deja une.
     */
    boolean claim(Reservation reservation);

    /**
     * Rend au stock une quantite qui avait ete reservee (P6-T7).
     *
     * <p>L'inverse exact de {@link #reserve} : {@code available} remonte, {@code reserved}
     * redescend. Les deux mouvements dans la MEME instruction, parce que la somme des deux est
     * ce que la table garantit — les ecrire separement laisserait, entre les deux, un etat ou
     * l'article existe en double ou pas du tout.
     *
     * @return l'etat de l'article APRES le mouvement, comme {@link #reserve}.
     */
    StockState release(String sku, int quantity);

    /**
     * Marque la reservation d'une commande comme rendue.
     *
     * <p>Une seule instruction conditionnee sur l'etat {@code RESERVED}, et c'est ELLE qui decide
     * s'il reste quelque chose a faire : une lecture suivie d'une ecriture libererait deux fois
     * le stock d'un {@code OrderCancelled} relivre.
     *
     * @return {@code true} si cette livraison est celle qui libere, {@code false} si c'etait
     *         deja fait ou s'il n'y avait rien de reserve
     */
    boolean markReleased(String orderId);

    /**
     * Retient qu'une commande est annulee alors qu'aucune decision de stock n'a ete prise
     * (§6.4).
     *
     * <p>C'est le MEME {@code claim} : la memoire occupe la ligne de la commande, donc une
     * reservation qui arriverait apres se heurte a la cle primaire et echoue d'elle-meme.
     *
     * @return {@code true} si la memoire a ete posee, {@code false} si la commande avait deja
     *         une ligne
     */
    default boolean rememberCancellation(String orderId, java.time.Instant cancelledAt) {
        return claim(Reservation.cancelled(orderId, cancelledAt));
    }

    Optional<Reservation> find(String orderId);

    /**
     * Tout le stock, trie par {@code sku} : la photographie que l'amorcage du topic compacte
     * publie (P9-T10).
     *
     * <p>WHY cette methode existe. Une table d'etats ne connait que les cles dont elle a vu
     * passer un record : un article qui n'a pas bouge depuis la creation du topic y est
     * <b>absent</b>, pas a zero. Or la base, elle, le connait depuis toujours. Amorcer un topic
     * d'etat avec l'existant fait donc partie du pattern, au meme titre que publier les
     * mouvements suivants.
     *
     * <p>WHY <b>sans</b> {@code for update} : une photographie n'a rien a empecher. Verrouiller
     * tout le stock bloquerait toutes les reservations le temps de la publication, et pour rien
     * — un etat publie puis immediatement perime par un mouvement concurrent est corrige par
     * l'evenement de ce mouvement, qui porte une sequence d'outbox plus grande sur le meme
     * agregat.
     */
    List<StockState> allStock();
}
