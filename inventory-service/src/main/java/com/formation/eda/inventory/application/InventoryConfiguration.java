package com.formation.eda.inventory.application;

import com.formation.eda.inventory.domain.InventoryLedger;
import com.formation.eda.inventory.domain.OrderLinesProjection;
import com.formation.eda.kafka.outbox.OutboxWriter;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Clock;

/**
 * Cablage du metier du stock.
 *
 * <p>WHY des beans declares et non des {@code @Service} annotes : ces deux services n'ont aucune
 * dependance a Spring, et c'est ce qui les rend testables sans contexte.
 */
@Configuration(proxyBeanMethods = false)
public class InventoryConfiguration {

    @Bean
    ReserveStockService reserveStockService(OrderLinesProjection lines,
                                            InventoryLedger ledger,
                                            OutboxWriter outbox) {
        return new ReserveStockService(lines, ledger, outbox, Clock.systemUTC());
    }

    @Bean
    ReleaseStockService releaseStockService(OrderLinesProjection lines,
                                            InventoryLedger ledger,
                                            OutboxWriter outbox) {
        return new ReleaseStockService(lines, ledger, outbox, Clock.systemUTC());
    }

    /**
     * L'amorcage du topic d'etat (P9-T10). Declare ici comme les autres, meme s'il n'est appele
     * que par un endpoint du profil {@code lab} : c'est un cas d'usage du stock, pas un outil
     * d'interface.
     */
    @Bean
    PublishStockStateService publishStockStateService(InventoryLedger ledger,
                                                      OutboxWriter outbox) {
        return new PublishStockStateService(ledger, outbox);
    }

    @Bean
    RememberOrderLinesService rememberOrderLinesService(OrderLinesProjection lines) {
        return new RememberOrderLinesService(lines);
    }
}
