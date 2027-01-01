package com.formation.eda.order.api;

import com.formation.eda.kafka.security.ApiSurfaceAuthenticationContract;
import org.junit.jupiter.api.DisplayName;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.context.ApplicationContext;
import org.springframework.test.web.servlet.MockMvc;

import java.util.List;

/**
 * Surface HTTP d'{@code order-service} : refus par defaut.
 *
 * <p>Ce test a ete ecrit en P12-T8 et son contenu est parti dans {@code common-kafka} en P12-T9 :
 * voir {@link ApiSurfaceAuthenticationContract}. La raison du deplacement est l'enonce meme de
 * P12-T9 — « un en-tete ajoute a moitie ne casse rien et ne se voit nulle part » —, et six copies
 * d'un garde-fou sont precisement la forme ou il s'applique a cinq services sur six en silence.
 */
@SpringBootTest(properties = {
        "spring.flyway.enabled=false",
        "spring.kafka.listener.auto-startup=false",
        "eda.saga.initial-delay=1h",
        "eda.outbox.initial-delay=1h",
        // La route d'administration de l'outbox est absente par defaut (P12-T5) : on l'allume ici
        // pour que la sonde la VOIE, sinon ce test ne dirait rien d'un endpoint d'ecriture.
        "eda.outbox.admin.enabled=true"})
@AutoConfigureMockMvc
@DisplayName("surface HTTP d'order-service")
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

    @Override
    public List<String> routesThatMustBeSeen() {
        return List.of("/orders", "/orders/sonde",
                "/admin/projections/order-summary/rebuild", "/admin/outbox/requeue");
    }

    @Override
    public List<String> routesForbiddenToPlainCustomers() {
        return List.of("/admin/projections/order-summary/rebuild", "/admin/outbox/requeue");
    }
}
