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

    /** Deduit la quantite du disponible et l'ajoute au reserve. A appeler sous le verrou. */
    void reserve(String sku, int quantity);

    /**
     * Enregistre la decision de cette commande, si elle n'en avait pas.
     *
     * @return vrai si la decision vient d'etre ecrite ; faux si la commande en avait deja une.
     */
    boolean claim(Reservation reservation);

    Optional<Reservation> find(String orderId);
}
