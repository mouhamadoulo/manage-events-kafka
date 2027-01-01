package com.formation.eda.shipping.api;

import com.formation.eda.kafka.security.ApiSurfaceAuthenticationContract;
import org.junit.jupiter.api.DisplayName;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.context.ApplicationContext;
import org.springframework.test.web.servlet.MockMvc;

import java.util.List;

/**
 * Surface HTTP de {@code shipping-service} : refus par defaut (P12-T9).
 *
 * <p>Comme {@code payment-service}, aucun controleur — seule la sonde d'actuator, hors registre,
 * rend ce contrat non trivial.
 *
 * <p>Tout le contenu du contrat vit dans {@code common-kafka} : voir
 * {@link ApiSurfaceAuthenticationContract}. Ce fichier ne fait que fournir un contexte et dire
 * quelles routes la sonde doit voir — si le contrat etait recopie ici, une protection pourrait
 * s'appliquer a cinq services sur six sans que rien ne le signale (P12-T9).
 */
@SpringBootTest(properties = {
        "spring.flyway.enabled=false",
        "spring.kafka.listener.auto-startup=false",
        // Un fixedDelay part IMMEDIATEMENT au demarrage du contexte (CLAUDE.md §5).
        "eda.outbox.initial-delay=1h"})
@AutoConfigureMockMvc
@DisplayName("surface HTTP de shipping-service")
class ApiSurfaceAuthenticationTest implements ApiSurfaceAuthenticationContract {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ApplicationContext context;

    @Override
    public MockMvc mockMvc() {
        return mockMvc;
    }

    @Override
    public ApplicationContext context() {
        return context;
    }
}
