package com.formation.eda.payment.infrastructure.kafka;

import com.formation.eda.events.Topics;
import com.formation.eda.events.order.OrderPlaced;
import com.formation.eda.payment.application.OrderPaymentHandler;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Premier participant de la saga : payment-service lit {@code shop.order.events.v1} et y reagit.
 *
 * <p><b>Il ne repond pas a order-service.</b> Il publie sur son propre topic, et ce que
 * order-service en fait ne le regarde pas. C'est toute la difference avec un appel : personne ne
 * lui a demande d'autoriser un paiement, il a observe qu'une commande existait.
 *
 * <p>Son groupe de consumers lui est propre, et c'est ce qui fait que notification-service recoit
 * les <b>memes</b> evenements sans que les deux se les partagent : les partitions se repartissent
 * entre les membres d'un meme groupe, pas entre groupes differents.
 *
 * <p>WHY {@code containerFactory} explicite : la fabrique par defaut de Boot n'a ni intercepteur
 * d'idempotence, ni gestionnaire d'erreur. Le nommer ici rend visible, a la lecture du listener,
 * qu'il est protege — et cette protection est ce qui autorise la saga a reessayer sans produire
 * deux paiements.
 */
@Component
public class OrderEventsListener {

    private final OrderPaymentHandler handler;

    public OrderEventsListener(OrderPaymentHandler handler) {
        this.handler = handler;
    }

    @KafkaListener(
            topics = Topics.ORDER_EVENTS,
            groupId = "${spring.kafka.consumer.group-id}",
            containerFactory = "mainContainerFactory")
    public void onOrderEvent(ConsumerRecord<String, OrderPlaced> record) {
        handler.handle(record);
    }
}
