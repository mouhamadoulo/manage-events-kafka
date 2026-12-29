package com.formation.eda.order.application;

/**
 * Ce qu'une ecriture dans l'histoire a reellement fait.
 *
 * <p>Vocabulaire distinct de {@code AppendOutcome}, qui est celui de l'event store : ce dernier ne
 * connait que « la ligne est entree » ou « elle y etait deja ». Le troisieme cas ci-dessous ne
 * vient pas de la base, il vient d'une decision prise avant de l'appeler — et donner les deux sens
 * au meme enum rendrait sa valeur dependante de qui la rend.
 */
public enum HistoryOutcome {

    /** L'histoire a grandi d'un evenement. */
    RECORDED,

    /** L'evenement y etait deja : rejeu. Rien n'a ete ajoute, la projection a ete rafraichie. */
    ALREADY_RECORDED,

    /**
     * L'agregat n'a pas d'histoire, et cet evenement ne peut pas en commencer une.
     *
     * <p>Le cas est reel et borne dans le temps : les commandes creees <b>avant</b> que l'ecriture
     * de l'histoire ne soit branchee n'ont aucun {@code OrderPlaced} en base. Quand l'une d'elles
     * s'acheve ou s'annule, l'evenement terminal arrive sur une histoire vide.
     *
     * <p>L'ecrire quand meme le placerait en <b>sequence 1</b>, et l'histoire dirait alors que la
     * commande a commence par s'achever. Le repli refuserait — « le premier evenement est
     * OrderCompleted, un OrderPlaced etait attendu » — donc la commande deviendrait
     * <b>illisible</b>, et l'evenement partirait en DLT en se faisant passer pour une panne alors
     * qu'il est parfaitement valide. C'est le symptome le plus trompeur de ce depot, deja paye deux
     * fois.
     *
     * <p>Et le reconstituer serait pire : personne ne peut inventer le {@code OrderPlaced} qui
     * n'a pas ete ecrit. Une histoire fabriquee a posteriori est precisement ce qu'un event store
     * existe pour rendre impossible.
     *
     * <p>Donc on n'ecrit rien, on le journalise en WARN, et la saga continue : l'etat et l'outbox,
     * eux, sont a jour. Ces commandes restent sans histoire et {@code GET /orders/{orderId}} rend
     * 404 pour elles — ce qu'il faisait deja.
     */
    SKIPPED_WITHOUT_HISTORY
}
