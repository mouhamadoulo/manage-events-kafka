package com.formation.eda.order.infrastructure.persistence;

import com.formation.eda.kafka.reliability.JdbcProcessedEventStore;
import com.formation.eda.kafka.reliability.ProcessedEventStore;
import com.formation.eda.order.application.EventSourcedOrders;
import com.formation.eda.order.application.OrderEventAppender;
import com.formation.eda.order.application.OrderProjector;
import com.formation.eda.order.application.ProjectionRebuildService;
import com.formation.eda.order.domain.OrderEventDecoder;
import com.formation.eda.order.domain.OrderEventStore;
import com.formation.eda.order.domain.OrderSagaStore;
import com.formation.eda.order.domain.OrderSnapshotStore;
import com.formation.eda.order.domain.OrderSummaryStore;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.simple.JdbcClient;
import tools.jackson.databind.ObjectMapper;

/**
 * Les registres que la saga ajoute a ce service, branches sur la base {@code orders}.
 *
 * <p>WHY ces beans sont declares ici et non dans {@code common-kafka} : le registre d'idempotence
 * depend de la persistance du service, et {@code spring-boot-starter-jdbc} y est {@code optional} —
 * les services sans base ne doivent pas le voir.
 *
 * <p>Les cinq tables — {@code processed_event}, {@code outbox}, {@code orders},
 * {@code order_line}, {@code order_reservation} — vivent dans la <b>meme</b> base, et ce n'est pas
 * un detail : la marque d'idempotence, le changement d'etat, la note de reservation et la ligne
 * d'outbox sont ecrits dans une seule transaction.
 */
@Configuration(proxyBeanMethods = false)
public class SagaPersistenceConfiguration {

    @Bean
    ProcessedEventStore processedEventStore(JdbcClient jdbcClient) {
        return new JdbcProcessedEventStore(jdbcClient);
    }

    @Bean
    OrderSagaStore orderSagaStore(JdbcClient jdbcClient) {
        return new JdbcOrderSagaStore(jdbcClient);
    }

    /**
     * L'event store de la phase 8 (P8-T1).
     *
     * <p>Il vit dans la <b>meme</b> base que les tables ci-dessus, et c'est la condition pour que
     * P8-T2 puisse ecrire l'histoire de l'agregat et sa ligne d'outbox dans une seule transaction.
     * Aucun code ne l'alimente encore : P8-T1 pose le stockage, pas son usage.
     */
    @Bean
    OrderEventStore orderEventStore(JdbcClient jdbcClient) {
        return new JdbcOrderEventStore(jdbcClient);
    }

    /**
     * Le decodage de l'histoire (P8-T2).
     *
     * <p>Il recoit le mapper de l'<b>application</b>, celui-la meme qui serialise le payload de
     * l'outbox : un second mapper regle autrement relirait autrement, et ce depot a deja paye deux
     * fois qu'un detail de mapper change silencieusement la valeur d'un champ.
     */
    @Bean
    OrderEventDecoder orderEventDecoder(ObjectMapper objectMapper) {
        return new JacksonOrderEventDecoder(objectMapper);
    }

    /**
     * La lecture d'une commande par rejeu de son histoire (P8-T2).
     *
     * <p>Aucun appelant pour l'instant : P8-T3 s'en servira pour decider avant d'ecrire, P8-T5
     * lira la projection et non ceci.
     */
    /**
     * Le cache de photographies (P8-T7). Il prend le mapper Jackson 3 de l'application : l'etat
     * replie n'est jamais publie sur un topic, donc il n'a pas a passer par le mapper Jackson 2 du
     * serialiseur Confluent.
     */
    @Bean
    OrderSnapshotStore orderSnapshotStore(JdbcClient jdbcClient, ObjectMapper objectMapper) {
        return new JdbcOrderSnapshotStore(jdbcClient, objectMapper);
    }

    @Bean
    EventSourcedOrders eventSourcedOrders(OrderEventStore orderEventStore,
                                          OrderEventDecoder orderEventDecoder,
                                          OrderSnapshotStore orderSnapshotStore) {
        return new EventSourcedOrders(orderEventStore, orderEventDecoder, orderSnapshotStore);
    }

    /**
     * Le cote LECTURE (P8-T4) : la projection, et ce qui l'alimente.
     *
     * <p>Deux beans et non un, parce que les deux cotes se separent jusque dans le cablage — P8-T5
     * lira {@code orderSummaryStore} sans jamais toucher a l'event store, et P8-T6 appellera
     * {@code orderProjector} sans savoir lire.
     */
    @Bean
    OrderSummaryStore orderSummaryStore(JdbcClient jdbcClient) {
        return new JdbcOrderSummaryStore(jdbcClient);
    }

    @Bean
    OrderProjector orderProjector(EventSourcedOrders eventSourcedOrders,
                                  OrderSummaryStore orderSummaryStore) {
        return new OrderProjector(eventSourcedOrders, orderSummaryStore);
    }

    /**
     * La reconstruction complete de la projection (P8-T6).
     *
     * <p>Elle est ici, et non dans une configuration a part, parce qu'elle ne fait que composer les
     * trois beans ci-dessus. Son {@code @Transactional} suppose un gestionnaire de transactions de
     * base — celui de JPA dans ce service, verifie par {@code OrderServiceApplicationTest}.
     */
    /**
     * Le point unique par lequel l'histoire se remplit.
     *
     * <p>Il est dans cette configuration, et non dans celle de la saga, parce qu'il compose
     * exactement les beans ci-dessus : l'event store d'un cote, la projection de l'autre. Ses
     * quatre appelants — {@code PlaceOrderService}, les deux chemins d'{@code AdvanceOrderService}
     * et {@code SagaTimeoutService} — sont tous deja {@code @Transactional}, ce dont son garde-fou
     * de transaction depend.
     */
    @Bean
    OrderEventAppender orderEventAppender(OrderEventStore orderEventStore,
                                          OrderProjector orderProjector,
                                          ObjectMapper objectMapper) {
        return new OrderEventAppender(orderEventStore, orderProjector, objectMapper);
    }

    @Bean
    ProjectionRebuildService projectionRebuildService(OrderEventStore orderEventStore,
                                                      OrderSummaryStore orderSummaryStore,
                                                      OrderProjector orderProjector) {
        return new ProjectionRebuildService(orderEventStore, orderSummaryStore, orderProjector);
    }
}
