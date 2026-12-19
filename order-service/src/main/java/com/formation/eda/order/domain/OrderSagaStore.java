package com.formation.eda.order.domain;

import java.util.Optional;
import java.util.Set;

/**
 * L'etat de la saga d'une commande, et son comptage de reservations.
 *
 * <p>Un seul port pour les trois tables ({@code orders}, {@code order_line},
 * {@code order_reservation}) parce qu'elles ne se lisent jamais separement : chaque transition
 * verrouille la commande, compte, et ecrit. Les repartir sur trois ports laisserait croire qu'on
 * peut les interroger hors de cette transaction.
 */
public interface OrderSagaStore {

    /**
     * Lit l'etat de la commande <b>en verrouillant sa ligne</b> jusqu'a la fin de la transaction.
     *
     * <p><b>WHY un verrou et non une lecture simple.</b> {@code order-service} consomme trois
     * topics, donc jusqu'a trois threads de conteneur peuvent traiter en meme temps trois
     * evenements de la <b>meme</b> commande — ils viennent de partitions differentes, rien ne les
     * serialise. Deux d'entre eux liraient {@code PENDING_STOCK}, compteraient tous les deux la
     * derniere reservation manquante, et publieraient tous les deux la transition. Le verrou de
     * ligne est ce qui rend la lecture et l'ecriture indivisibles.
     *
     * <p><b>Sans {@code skip locked}</b>, contrairement a l'outbox : la commande est <b>nommee</b>.
     * Sauter une ligne verrouillee ferait conclure a une commande inexistante alors qu'elle est
     * seulement occupee — exactement la distinction deja faite entre l'outbox et le stock
     * (CLAUDE.md §5).
     *
     * @return vide si la commande n'existe pas. Ce n'est <b>pas</b> un desordre a reessayer :
     *         {@code order-service} ecrit lui-meme cette ligne avant de publier
     *         {@code OrderPlaced}, donc une commande inconnue designe un evenement etranger a ce
     *         service.
     */
    Optional<OrderSaga> lock(String orderId);

    /**
     * Fait passer la commande a {@code next}, en exigeant qu'elle soit encore dans {@code expected}.
     *
     * <p>La condition sur l'etat attendu est une <b>ceinture</b> : l'appelant tient deja le verrou,
     * donc elle ne devrait jamais echouer. Elle est la pour que la transition echoue bruyamment si
     * un chemin de code oubliait le verrou, plutot que d'ecraser un etat terminal en silence.
     *
     * @return {@code true} si la ligne a ete modifiee
     */
    boolean advance(String orderId, OrderStatus expected, OrderStatus next);

    /**
     * Note qu'un article est reserve pour cette commande.
     *
     * @return {@code true} si c'est la premiere fois, {@code false} si l'article etait deja note —
     *         un {@code StockReserved} relivre, donc le cas <b>normal</b> apres un rejeu
     */
    boolean recordReservation(String orderId, String sku, int quantity);

    /** Les articles distincts attendus par la commande. Vide si la commande est inconnue. */
    Set<String> expectedSkus(String orderId);

    /** Les articles distincts deja reserves. Vide si aucun. */
    Set<String> reservedSkus(String orderId);
}
