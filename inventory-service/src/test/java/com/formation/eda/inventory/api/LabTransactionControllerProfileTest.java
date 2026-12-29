package com.formation.eda.inventory.api;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContext;
import org.springframework.test.context.ActiveProfiles;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Le pendant positif de {@code theTransactionLabIsAbsentWithoutTheLabProfile}.
 *
 * <p>WHY un contexte de plus, et pas seulement le test negatif : un {@code @Profile("lab")} mal
 * orthographie rendrait le test negatif vert <b>pour la mauvaise raison</b> — le controleur serait
 * absent partout, y compris sous profil {@code lab}, et l'experience P7-T4 ne pourrait tout
 * simplement pas etre menee. Ce test verifie en plus que les {@code @Value} du controleur se
 * resolvent, ce qui, sans lui, n'echouerait qu'au moment de lancer l'experience.
 */
@SpringBootTest(properties = {
        "spring.flyway.enabled=false",
        "spring.kafka.listener.auto-startup=false",
        "eda.outbox.initial-delay=1h"
})
@ActiveProfiles("lab")
@DisplayName("LabTransactionController sous profil lab")
class LabTransactionControllerProfileTest {

    @Autowired
    private ApplicationContext context;

    @Test
    @DisplayName("le controleur est present, et ses proprietes se resolvent")
    void theControllerIsPresentUnderTheLabProfile() {
        assertThat(context.getBeansOfType(LabTransactionController.class)).hasSize(1);
    }
}
