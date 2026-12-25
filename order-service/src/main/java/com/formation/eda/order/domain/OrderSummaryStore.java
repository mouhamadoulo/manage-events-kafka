package com.formation.eda.order.domain;

import java.util.Optional;

/**
 * Le cote LECTURE : la projection des commandes (P8-T4).
 *
 * <p>Port separe de {@link OrderEventStore} parce que les deux cotes n'ont ni le meme contrat ni la
 * meme duree de vie. L'event store s'allonge et ne se corrige pas ; cette projection, elle,
 * s'ecrase, se purge et se reconstruit — et c'est pour cela qu'elle a le droit d'avoir un
 * {@code clear()} que l'autre n'aura jamais.
 */
public interface OrderSummaryStore {

    /**
     * Ecrit la projection, <b>sauf</b> si celle deja en place reflete une version plus recente.
     *
     * <p><b>C'est tout le mecanisme d'idempotence de la tache</b>, et il tient dans une garde
     * monotone plutot que dans une memoire de ce qui a ete traite : appliquer deux fois le meme
     * evenement ne change rien, et appliquer un evenement <b>plus ancien</b> que ce que la ligne
     * reflete ne la fait pas revenir en arriere. La projection devient donc insensible a l'ordre
     * <b>et</b> au nombre de livraisons, sans table de deduplication — qui serait ici une seconde
     * source de verite a tenir a jour.
     *
     * @return {@code true} si la ligne a ete ecrite ou mise a jour, {@code false} si elle refletait
     *         deja une version au moins aussi recente. {@code false} n'est <b>pas</b> une erreur :
     *         c'est la reponse normale a une redelivrance, et la confondre avec un echec ferait
     *         partir en DLT un evenement parfaitement valide
     */
    boolean save(OrderSummary summary);

    /** @return vide si aucune projection n'existe pour cette commande */
    Optional<OrderSummary> find(String orderId);

    /**
     * Efface toute la projection, pour la reconstruire (P8-T6).
     *
     * <p>Sans danger par construction : cette table ne contient rien qui ne soit derive de
     * {@code order_events}. C'est la propriete qui definit une projection, et la seule raison pour
     * laquelle une methode pareille peut exister dans ce depot.
     *
     * @return le nombre de lignes effacees
     */
    int clear();

    /**
     * Le nombre de lignes de projection, sans les lire.
     *
     * <p><b>WHY une requete de comptage plutot que de se fier au retour de {@link #clear()}</b> :
     * un garde-fou qui purge d'abord et annule ensuite par rollback n'est pas testable la ou les
     * tests construisent le service au {@code new}, donc <b>sans proxy Spring et sans transaction
     * du tout</b> (CLAUDE.md §5). Il passerait pour un garde-fou en etant un effacement. La
     * verification doit donc avoir lieu <b>avant</b> la purge.
     */
    int count();
}
