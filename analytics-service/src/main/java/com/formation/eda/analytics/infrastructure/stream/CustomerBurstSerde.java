package com.formation.eda.analytics.infrastructure.stream;

import com.formation.eda.analytics.domain.CustomerBurst;

/**
 * Serde de la rafale de commandes d'un client, pour le changelog de sa fenetre glissante.
 *
 * <p>Le detail du choix est dans {@link InternalJsonSerde}. Premier agregat de cette famille
 * dont la taille n'est <b>pas bornee par construction</b> : il retient un identifiant par
 * commande, donc un client tres actif produit un etat plus gros. C'est la fenetre qui le borne,
 * pas le type.
 */
public final class CustomerBurstSerde extends InternalJsonSerde<CustomerBurst> {

    public CustomerBurstSerde() {
        super(CustomerBurst.class, "rafale de commandes");
    }
}
