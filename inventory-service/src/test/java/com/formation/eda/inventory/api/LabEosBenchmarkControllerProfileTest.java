package com.formation.eda.inventory.api;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContext;
import org.springframework.test.context.ActiveProfiles;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Le pendant positif de {@code theEosBenchmarkIsAbsentWithoutTheLabProfile}.
 *
 * <p>WHY ce test, et pas seulement le negatif : un {@code @Profile("lab")} mal orthographie rendrait
 * le negatif vert <b>pour la mauvaise raison</b> — le controleur serait absent partout, et la mesure
 * P7-T5 ne pourrait pas etre menee. Il verifie en plus que les {@code @Value} se resolvent, en
 * particulier {@code spring.kafka.producer.transaction-id-prefix} : sans cette propriete, le banc ne
 * pourrait pas se donner un prefixe transactionnel distinct, et la panne n'apparaitrait qu'a
 * l'instant de la mesure.
 */
@SpringBootTest(properties = {
        "spring.flyway.enabled=false",
        "spring.kafka.listener.auto-startup=false",
        "eda.outbox.initial-delay=1h"
})
@ActiveProfiles("lab")
@DisplayName("LabEosBenchmarkController sous profil lab")
class LabEosBenchmarkControllerProfileTest {

    @Autowired
    private ApplicationContext context;

    @Test
    @DisplayName("le controleur est present, et ses proprietes se resolvent")
    void theControllerIsPresentUnderTheLabProfile() {
        assertThat(context.getBeansOfType(LabEosBenchmarkController.class)).hasSize(1);
    }
}
