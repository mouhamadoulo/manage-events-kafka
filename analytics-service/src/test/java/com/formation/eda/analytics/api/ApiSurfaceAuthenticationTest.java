package com.formation.eda.analytics.api;

import com.formation.eda.kafka.security.ApiSurfaceAuthenticationContract;
import org.junit.jupiter.api.DisplayName;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.context.ApplicationContext;
import org.springframework.test.web.servlet.MockMvc;

import java.util.List;

/**
 * Surface HTTP d'{@code analytics-service} : refus par defaut (P12-T9).
 *
 * <p>{@code /stores/**} lit les state stores : stock par SKU, chiffre d'affaires par fenetre, et
 * les rafales de commandes <b>par client</b>. Un agregat n'est pas moins sensible que ses termes,
 * d'ou son classement parmi les routes d'operateur.
 *
 * <p>Herite d'{@code OfflineStreamsTest}, qui neutralise le moteur Streams — sans quoi ce test
 * consommerait pour de vrai des que le broker du poste tourne (CLAUDE.md §5).
 *
 * <p>Tout le contenu du contrat vit dans {@code common-kafka} : voir
 * {@link ApiSurfaceAuthenticationContract}. Ce fichier ne fait que fournir un contexte et dire
 * quelles routes la sonde doit voir — si le contrat etait recopie ici, une protection pourrait
 * s'appliquer a cinq services sur six sans que rien ne le signale (P12-T9).
 */
@AutoConfigureMockMvc
@DisplayName("surface HTTP d'analytics-service")
class ApiSurfaceAuthenticationTest extends com.formation.eda.analytics.OfflineStreamsTest implements ApiSurfaceAuthenticationContract {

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
        return List.of("/stores/stock", "/stores/stock/sonde", "/stores/bursts/sonde");
    }

    @Override
    public List<String> routesForbiddenToPlainCustomers() {
        return List.of("/stores/stock", "/stores/bursts/sonde");
    }
}
