package com.formation.eda.inventory.api;

import com.formation.eda.kafka.security.ApiSurfaceAuthenticationContract;
import org.junit.jupiter.api.DisplayName;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.context.ApplicationContext;
import org.springframework.test.web.servlet.MockMvc;

import java.util.List;

/**
 * Surface HTTP d'{@code inventory-service} : refus par defaut (P12-T9).
 *
 * <p>C'est le service a la surface la plus dangereuse du depot apres la DLT : {@code /lab/eos}
 * ecrit des centaines de milliers de records par appel et {@code /lab/transactions/hang} fige le
 * LSO d'une partition. Le profil {@code lab} est actif ici, sans quoi ces routes n'existeraient
 * pas et la sonde ne verrait rien.
 *
 * <p>Tout le contenu du contrat vit dans {@code common-kafka} : voir
 * {@link ApiSurfaceAuthenticationContract}. Ce fichier ne fait que fournir un contexte et dire
 * quelles routes la sonde doit voir — si le contrat etait recopie ici, une protection pourrait
 * s'appliquer a cinq services sur six sans que rien ne le signale (P12-T9).
 */
@SpringBootTest(properties = {
        "spring.flyway.enabled=false",
        "spring.kafka.listener.auto-startup=false",
        "eda.outbox.initial-delay=1h"})
@ActiveProfiles("lab")
@AutoConfigureMockMvc
@DisplayName("surface HTTP d'inventory-service")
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
        return List.of("/lab/eos/produce", "/lab/transactions/hang", "/lab/inventory/state/snapshot");
    }

    @Override
    public List<String> routesForbiddenToPlainCustomers() {
        return List.of("/lab/eos/produce", "/lab/transactions/hang",
                "/lab/inventory/state/snapshot");
    }
}
