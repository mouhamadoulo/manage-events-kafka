package com.formation.eda.order.domain;

import java.math.BigDecimal;
import java.util.Optional;

/**
 * Source du prix, cote serveur.
 *
 * <p>WHY un port dans le domaine plutot qu'un appel direct a la base depuis le service : le prix
 * est une <b>regle metier</b> (« le prix est celui du catalogue, pas celui qu'on demande »), et
 * elle doit pouvoir etre eprouvee sans Postgres. L'implementation JDBC vit dans
 * {@code infrastructure.persistence}.
 *
 * <p>Ce port ne rend pas un prix par defaut, et c'est deliberé : un article inconnu n'a pas un
 * prix de zero, il n'a <b>pas</b> de prix. Rendre {@code BigDecimal.ZERO} ferait passer une
 * commande gratuite pour une commande valide — la meme faute que le prix fourni par le client,
 * par l'autre bout.
 */
public interface ProductCatalog {

    /**
     * Le prix de vente d'un article, s'il en a un.
     *
     * <p>Un article <b>retire de la vente</b> est absent de ce resultat au meme titre qu'un
     * article inconnu : du point de vue de « puis-je commander ceci ? », les deux se repondent
     * non. La distinction reste lisible en base pour l'exploitation, pas ici.
     */
    Optional<CatalogPrice> priceOf(String sku);

    /**
     * Le prix du catalogue et sa devise.
     *
     * <p>La devise fait partie du prix : « 19,90 » ne veut rien dire seul. C'est ce couple qui
     * permet de refuser une commande qui demanderait a payer en JPY un article tarife en EUR.
     */
    record CatalogPrice(String sku, BigDecimal unitPrice, String currency) {
    }
}
