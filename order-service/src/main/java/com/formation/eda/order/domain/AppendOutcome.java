package com.formation.eda.order.domain;

/**
 * Ce qu'une ecriture a l'event store a REELLEMENT fait (P8-T3).
 *
 * <p><b>WHY deux valeurs plutot qu'un booleen.</b> {@code append} rend {@code false} pour deux
 * situations que rien ne distingue, et qui n'appellent pas du tout la meme suite : le meme
 * evenement reecrit (rejeu, redelivrance — il n'y a rien a faire), ou un <b>autre</b> evenement qui
 * a pris la place (l'etat sur lequel on a decide est perime). Le second cas n'est pas une valeur de
 * retour mais une exception, {@link OptimisticConcurrencyException} : il interrompt ce que
 * l'appelant etait en train de faire, alors qu'un doublon le laisse continuer.
 */
public enum AppendOutcome {

    /** L'evenement a ete ecrit : la sequence attendue etait libre. */
    APPENDED,

    /**
     * Cet evenement <b>exact</b> etait deja a cette sequence — meme {@code eventId}. C'est le cas
     * normal d'un rejeu, et ce n'est pas une panne : l'appelant n'a rien a refaire, et surtout rien
     * a signaler. Lever ici ferait partir en DLT un evenement parfaitement valide, en se faisant
     * passer pour une panne.
     */
    DUPLICATE
}
