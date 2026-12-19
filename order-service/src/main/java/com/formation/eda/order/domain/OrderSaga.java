package com.formation.eda.order.domain;

/**
 * Ce que l'agregat sait de lui-meme quand un evenement de la saga arrive.
 *
 * @param orderId    l'identite, qui est aussi la cle de partition
 * @param customerId le client, porte par {@code OrderCompleted} pour que
 *                   {@code notification-service} n'ait pas a lire cette base
 * @param status     ou en est la saga
 */
public record OrderSaga(String orderId, String customerId, OrderStatus status) {
}
