package com.formation.eda.order.domain;

import java.time.Duration;

/**
 * Une commande que le temps a abandonnee : non terminale, et sans changement d'etat depuis trop
 * longtemps.
 *
 * <p>Distinct d'{@link OrderSaga} par ce qu'il porte en plus — la correlation et l'age. Les deux
 * ne servent qu'ici : la correlation parce qu'une expiration n'a aucune enveloppe d'ou partir, et
 * l'age parce qu'il est la seule chose a dire dans le {@code detail} de l'annulation. Les mettre
 * sur {@code OrderSaga} les ferait charger a chaque transition du chemin nominal, qui n'en a que
 * faire.
 *
 * @param stuckFor depuis combien de temps l'etat n'a pas change
 */
public record ExpiredSaga(
        String orderId,
        String customerId,
        OrderStatus status,
        String correlationId,
        Duration stuckFor) {
}
