package com.formation.eda.inventory.domain;

/**
 * L'etat du stock d'un article, tel que la base le porte APRES un mouvement.
 *
 * <p><b>Pourquoi un retour et non une relecture.</b> {@code reserve} et {@code release} rendent
 * cet etat parce que les deux instructions SQL le connaissent deja : un
 * {@code update ... returning} le donne dans le <b>meme aller-retour</b> que la modification.
 * Relire la ligne ensuite ajouterait une requete, et surtout rouvrirait la question de savoir ce
 * qu'on relit — la transaction tient le verrou, donc la reponse serait juste, mais elle le serait
 * par un raisonnement au lieu de l'etre par construction.
 *
 * <p>C'est cet etat, et lui seul, qui part dans
 * {@code StockStateChanged} : publier des valeurs calculees cote application (« disponible moins
 * la quantite ») ferait diverger le topic de la base des que les deux se mettraient a compter
 * differemment, et rien ne le signalerait.
 */
public record StockState(String sku, int available, int reserved) {

    public StockState {
        if (sku == null || sku.isBlank()) {
            throw new IllegalArgumentException("sku ne peut pas etre vide");
        }
    }
}
