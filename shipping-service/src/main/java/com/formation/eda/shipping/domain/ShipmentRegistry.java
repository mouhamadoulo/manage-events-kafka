package com.formation.eda.shipping.domain;

import java.util.Optional;

/** Le registre des expeditions deja creees. Une commande, au plus un colis. */
public interface ShipmentRegistry {

    /**
     * Pose l'expedition si la commande n'en a pas.
     *
     * @return {@code true} si cet appel l'a posee, {@code false} si elle existait deja. Le
     *         {@code false} n'est pas une erreur : c'est le cas normal au deuxieme passage du
     *         dernier {@code StockReserved}.
     */
    boolean claim(Shipment shipment);

    Optional<Shipment> find(String orderId);
}
