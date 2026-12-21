package com.formation.eda.inventory.domain;

/**
 * Une ligne de commande, telle que ce service a besoin de la connaitre.
 *
 * <p>WHY une classe a part et non {@code OrderLine} de {@code common-events} : la ligne du contrat
 * porte un prix unitaire, dont le stock n'a <b>rien</b> a faire. Recopier le contrat dans la base
 * d'un service, c'est se condamner a migrer la base a chaque evolution du contrat, y compris pour
 * un champ que le service ignore.
 */
public record OrderLineSnapshot(String sku, int quantity) {

    public OrderLineSnapshot {
        if (sku == null || sku.isBlank()) {
            throw new IllegalArgumentException("sku ne peut pas etre vide");
        }
        if (quantity <= 0) {
            throw new IllegalArgumentException("quantity doit etre > 0, recu : " + quantity);
        }
    }
}
