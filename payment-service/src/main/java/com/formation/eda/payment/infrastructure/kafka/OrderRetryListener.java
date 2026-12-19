package com.formation.eda.payment.infrastructure.kafka;

import com.formation.eda.events.Topics;
import com.formation.eda.events.order.OrderPlaced;
import com.formation.eda.kafka.reliability.ConsumerReliabilityProperties;
import com.formation.eda.kafka.reliability.RetryStageSupport;
import com.formation.eda.payment.application.OrderPaymentHandler;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Les etages de retry de payment-service, sur les memes topics derives que les autres consumers
 * de {@code shop.order.events.v1}.
 *
 * <p>Les topics {@code .retry-n} sont <b>partages</b> entre tous les consumers du topic principal,
 * et ce n'est pas un probleme : chaque service y lit dans son propre groupe, donc chacun recoit
 * tout. Ce qui serait un probleme, c'est de les oublier — un service qui publie en
 * {@code .retry-1} sans l'ecouter laisse ses echecs dans un topic que personne ne lit.
 *
 * <p>La seule chose que ces methodes ajoutent est {@link RetryStageSupport#requireDue} : le delai
 * de l'etage se compte depuis la publication d'origine, et un record arrive trop tot doit
 * <b>lever</b> pour que sa partition soit mise en pause — sortir normalement le perdrait en
 * silence, puisque l'intercepteur d'idempotence a deja pose sa marque.
 */
@Component
public class OrderRetryListener {

    private static final Logger log = LoggerFactory.getLogger(OrderRetryListener.class);

    /**
     * Nombre d'etages reellement ecoutes par cette classe. Doit rester egal au nombre de methodes
     * {@code @KafkaListener} ci-dessous.
     */
    static final int LISTENED_STAGES = 2;

    private final OrderPaymentHandler handler;
    private final RetryStageSupport retryStageSupport;

    public OrderRetryListener(OrderPaymentHandler handler,
                              RetryStageSupport retryStageSupport,
                              ConsumerReliabilityProperties properties) {
        // Echoue au DEMARRAGE si la configuration declare un nombre d'etages different de celui
        // qu'on ecoute : un etage configure sans listener bloque sa partition, un listener sans
        // delai configure envoie en DLT sans attendre. Les deux sont silencieux a l'execution.
        properties.requireStageCount(LISTENED_STAGES);
        this.handler = handler;
        this.retryStageSupport = retryStageSupport;
    }

    @KafkaListener(
            topics = Topics.ORDER_EVENTS_RETRY_1,
            groupId = "${spring.kafka.consumer.group-id}",
            containerFactory = "retryContainerFactory")
    public void onFirstRetryStage(ConsumerRecord<String, OrderPlaced> record) {
        process(record);
    }

    @KafkaListener(
            topics = Topics.ORDER_EVENTS_RETRY_2,
            groupId = "${spring.kafka.consumer.group-id}",
            containerFactory = "retryContainerFactory")
    public void onSecondRetryStage(ConsumerRecord<String, OrderPlaced> record) {
        process(record);
    }

    private void process(ConsumerRecord<String, OrderPlaced> record) {
        retryStageSupport.requireDue(record);
        log.info("reessai depuis {} partition={} offset={}",
                record.topic(), record.partition(), record.offset());
        handler.handle(record);
    }
}
