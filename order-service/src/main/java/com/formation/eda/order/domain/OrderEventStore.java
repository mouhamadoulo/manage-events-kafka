package com.formation.eda.order.domain;

import java.util.List;

/**
 * L'histoire des commandes : une suite d'evenements immuables, par agregat.
 *
 * <p><b>Ce que ce port n'offre pas, et volontairement.</b> Aucune methode ne modifie ni ne supprime
 * un evenement. Un event store ne se corrige pas, il s'allonge : une decision erronee se repare
 * par un evenement de compensation, jamais par un {@code UPDATE}. C'est la propriete qui distingue
 * cette table de {@code orders}, et la retirer suffirait a reperdre tout ce que la phase 8 apporte.
 *
 * <p>Le repli de cette histoire en un agregat est l'objet de P8-T2 ; le controle de concurrence
 * optimiste par sequence attendue, celui de P8-T3. Ce port se contente d'ecrire et de relire.
 */
public interface OrderEventStore {

    /**
     * Ajoute un evenement a l'histoire de son agregat.
     *
     * <p><b>WHY un booleen et non une exception</b> quand la sequence est deja prise : au rejeu —
     * et un rejeu est le cas <b>normal</b> dans ce depot, chaque consumer pouvant relire un
     * evenement deja traite — reecrire un evenement deja stocke n'est pas une panne. L'appelant
     * doit pouvoir le constater sans lire un message d'erreur, et sans que sa transaction soit
     * annulee.
     *
     * <p>L'arbitre est la cle primaire {@code (aggregate_id, sequence)}, et c'est le seul index
     * unique de la table. Une seconde contrainte unique ferait <b>lever</b> l'instruction sous
     * concurrence au lieu de rendre {@code false} (CLAUDE.md §5) : l'invariant est verifie par
     * {@code OrderEventStoreIT}, pas seulement commente ici.
     *
     * @return {@code true} si l'evenement a ete ecrit, {@code false} si cette sequence etait deja
     *         prise pour cet agregat — quelqu'un d'autre a gagne, ou c'est un rejeu
     */
    boolean append(OrderEventRecord event);

    /**
     * Toute l'histoire d'un agregat, <b>triee par sequence croissante</b>.
     *
     * @return vide si l'agregat n'a pas d'histoire. Ce n'est pas une erreur : c'est la reponse a
     *         « cette commande n'existe pas (encore) »
     */
    List<OrderEventRecord> load(String aggregateId);

    /**
     * Le rang du dernier evenement de cet agregat.
     *
     * @return {@code 0} si l'agregat n'a aucune histoire — et non un {@code Optional} vide : la
     *         prochaine sequence a ecrire vaut {@code lastSequence + 1} dans les deux cas, donc un
     *         agregat neuf cesse d'etre un cas particulier pour l'appelant
     */
    long lastSequence(String aggregateId);
}
