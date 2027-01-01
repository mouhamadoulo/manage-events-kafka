package com.formation.eda.notification.api;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;

import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.jwt;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * {@code POST /admin/dlt/replay} est la route la plus dangereuse du depot (P12-T8).
 *
 * <p>Elle republie un message abandonne <b>dans un topic metier</b> : l'appeler, c'est faire
 * rejouer un evenement a cinq services. Jusqu'ici elle n'etait protegee que par le bind loopback
 * de CLAUDE.md §1, dont P11-T2 a mesure qu'il ne protege pas d'un conteneur sur Docker Desktop.
 *
 * <p>Ce test vit ici, et pas seulement aupres de la regle : la regle {@code /admin/**} est
 * declaree dans {@code common-kafka}, a trois modules de cette route. Un renommage de prefixe
 * — {@code /dlt} au lieu de {@code /admin/dlt} — la ferait retomber sous le simple
 * {@code authenticated()}, et tout client authentifie pourrait rejouer la DLT. Rien ne le
 * signalerait : la route repondrait 200.
 */
@SpringBootTest(properties = {
        "spring.flyway.enabled=false",
        "spring.kafka.listener.auto-startup=false"
})
@AutoConfigureMockMvc
@DisplayName("POST /admin/dlt/replay, authentifie")
class DltAdminSecurityTest {

    private static final String BODY = """
            {"topic":"shop.order.events.v1.dlt","max":1}
            """;

    @Autowired
    private MockMvc mockMvc;

    @Test
    @DisplayName("sans jeton : 401")
    void withoutATokenItIsRefused() throws Exception {
        mockMvc.perform(post("/admin/dlt/replay")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(BODY))
                .andExpect(status().isUnauthorized());
    }

    @Test
    @DisplayName("avec un jeton de client ordinaire : 403")
    void anOrdinaryCustomerTokenIsNotEnough() throws Exception {
        mockMvc.perform(post("/admin/dlt/replay")
                        .with(jwt().jwt(token -> token.subject("customer-7")))
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(BODY))
                .andExpect(status().isForbidden());
    }

    @Test
    @DisplayName("la lecture de la DLT est fermee aussi, pas seulement le rejeu")
    void readingTheDeadLetterTopicIsClosedToo() throws Exception {
        // Lire la DLT expose des payloads metier entiers — clients, montants, articles. Proteger
        // le seul POST laisserait la fuite ouverte en GET, et c'est le genre d'asymetrie qu'on
        // n'a aucune raison de remarquer : la route « dangereuse » est celle qui ecrit.
        mockMvc.perform(get("/admin/dlt"))
                .andExpect(status().isUnauthorized());
    }

    @Test
    @DisplayName("POST /stats/reset : un jeton de client ne suffit pas")
    void resettingTheCountersNeedsTheAdminRole() throws Exception {
        // Ajoute apres la revue de securite du commit cf7be44, qui a eu raison : cette route
        // n'etait que `authenticated()`. Elle efface des compteurs que ce depot lit ensuite comme
        // des FAITS (§6.6 : une tache n'est faite qu'apres avoir colle la sortie de sa
        // verification), donc l'ouvrir a tout porteur de jeton, c'est ouvrir l'instrument de
        // mesure. Le 403 ne tient a rien d'ecrit ici : il vient d'OPERATOR_ROUTES, trois modules
        // plus loin — d'ou ce test au point d'usage, comme celui de /admin/dlt.
        mockMvc.perform(post("/stats/reset")
                        .with(jwt().jwt(builder -> builder.subject("customer-7"))))
                .andExpect(status().isForbidden());
    }

    @Test
    @DisplayName("GET /stats : la lecture des compteurs aussi")
    void readingTheCountersNeedsTheAdminRoleToo() throws Exception {
        // WHY la lecture et pas seulement l'ecriture : les compteurs agregent le trafic metier de
        // toute la saga. Ce n'est pas une donnee de client.
        mockMvc.perform(get("/stats")
                        .with(jwt().jwt(builder -> builder.subject("customer-7"))))
                .andExpect(status().isForbidden());
    }
}
