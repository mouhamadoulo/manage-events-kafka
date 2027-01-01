package com.formation.eda.notification.api;

import com.formation.eda.kafka.security.ApiSurfaceAuthenticationContract;
import org.junit.jupiter.api.DisplayName;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.context.ApplicationContext;
import org.springframework.test.web.servlet.MockMvc;

import java.util.List;

/**
 * Surface HTTP de {@code notification-service} : refus par defaut (P12-T9).
 *
 * <p>Ce service porte {@code POST /admin/dlt/replay}, la route la plus dangereuse du depot — elle
 * republie un message abandonne dans un topic metier, donc le fait rejouer a cinq services. Le
 * contrat verifie ici qu'un jeton de client ordinaire n'y arrive pas, ce que
 * {@code DltAdminSecurityTest} eprouve aussi a la main : l'un derive la liste du registre, l'autre
 * nomme la route. La redondance est voulue — un renommage de prefixe ferait tomber la seconde.
 */
@SpringBootTest(properties = {
        "spring.flyway.enabled=false",
        "spring.kafka.listener.auto-startup=false"})
@AutoConfigureMockMvc
@DisplayName("surface HTTP de notification-service")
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
        return List.of("/admin/dlt", "/admin/dlt/replay", "/stats", "/stats/reset");
    }

    @Override
    public List<String> routesForbiddenToPlainCustomers() {
        return List.of("/admin/dlt", "/admin/dlt/replay", "/stats", "/stats/reset");
    }
}
