package com.formation.eda.order.domain;

/**
 * Ce qu'une projection a REELLEMENT fait (P8-T4).
 *
 * <p><b>WHY trois valeurs et non un booleen</b> : c'est la meme lecon que pour
 * {@link AppendOutcome}. « Rien n'a change » recouvre deux situations qui n'appellent pas du tout
 * la meme suite — la projection etait deja a jour (normal, c'est une redelivrance), ou l'agregat
 * n'a aucune histoire (anormal des qu'on projette a la suite d'un evenement : il devrait y en
 * avoir une). Les confondre derriere un {@code false} ferait passer le second cas pour le premier,
 * et une commande absente du modele de lecture n'aurait alors aucune trace.
 */
public enum ProjectionOutcome {

    /** La projection a ete ecrite ou mise a jour. */
    PROJECTED,

    /**
     * La projection refletait deja une version au moins aussi recente. Cas normal d'une
     * redelivrance ou d'un evenement rejoue hors d'ordre : il n'y a rien a faire, et surtout rien
     * a signaler comme une panne.
     */
    UNCHANGED,

    /**
     * L'agregat n'a aucune histoire : il n'y a rien a projeter. Attendu lors d'une reconstruction
     * sur un identifiant inconnu, <b>suspect</b> a la suite d'un evenement — d'ou une valeur a
     * part, que l'appelant doit traiter explicitement.
     */
    NO_HISTORY
}
