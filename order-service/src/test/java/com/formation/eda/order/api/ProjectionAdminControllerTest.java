package com.formation.eda.order.api;

import com.formation.eda.order.application.ProjectionRebuildService;
import com.formation.eda.order.application.ProjectionRebuildService.RebuildReport;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

import java.util.List;

import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.jwt;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * {@code POST /admin/projections/order-summary/rebuild} (P8-T6).
 *
 * <p>Deux proprietes, et la seconde compte autant que la premiere : que l'appel reconstruit, et
 * qu'il <b>refuse le GET</b>. Cet endpoint purge une table — un GET qui mute se declenche par une
 * balise {@code <img src="...">}, sans formulaire et sans script. Tester seulement que le POST
 * marche laisserait passer une methode annotee des deux.
 */
// Meme forme que OrderQueryControllerTest : @WebMvcTest ne tient pas sur ce service (les
// configurations de common-kafka exigent un ProducerFactory), et les deux initial-delay=1h evitent
// qu'un fixedDelay parti au demarrage du contexte ne publie les lignes d'outbox en attente de la
// base de developpement et n'annule ses commandes (CLAUDE.md §5).
@SpringBootTest(properties = {
        "spring.flyway.enabled=false",
        "spring.kafka.listener.auto-startup=false",
        "eda.saga.initial-delay=1h",
        "eda.outbox.initial-delay=1h"})
@AutoConfigureMockMvc
@DisplayName("POST /admin/projections/order-summary/rebuild")
class ProjectionAdminControllerTest {

    @Autowired
    private MockMvc mockMvc;

    @MockitoBean
    private ProjectionRebuildService rebuildService;

    @Test
    @DisplayName("le POST reconstruit et rend le rapport")
    void postRebuildsAndReturnsTheReport() throws Exception {
        when(rebuildService.rebuildAll())
                .thenReturn(new RebuildReport(3, 2, 1, List.of("order-b"), 3, 42));

        mockMvc.perform(post("/admin/projections/order-summary/rebuild").with(adminToken()))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.aggregates").value(3))
                .andExpect(jsonPath("$.projected").value(2))
                .andExpect(jsonPath("$.failed").value(1))
                .andExpect(jsonPath("$.failedIds[0]").value("order-b"))
                .andExpect(jsonPath("$.purged").value(3));
    }

    @Test
    @DisplayName("le GET est REFUSE : un GET qui purge une table se declenche par une balise img")
    void getIsRefused() throws Exception {
        mockMvc.perform(get("/admin/projections/order-summary/rebuild").with(adminToken()))
                .andExpect(status().isMethodNotAllowed());

        // Et surtout : rien n'a ete reconstruit. Un 405 rendu APRES l'effet ne servirait a rien.
        verify(rebuildService, never()).rebuildAll();
    }

    @Test
    @DisplayName("un refus de reconstruction rend 409, et non 500")
    void arefusedRebuildGives409() throws Exception {
        // 500 dirait « mon service a un bug » et laisserait croire a un etat indetermine. Ici le
        // service va bien, rien n'a ete purge, et c'est l'etat du systeme qui interdit l'operation.
        when(rebuildService.rebuildAll())
                .thenThrow(new IllegalStateException("reconstruction refusee, la projection n'a pas ete touchee"));

        mockMvc.perform(post("/admin/projections/order-summary/rebuild").with(adminToken()))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.title").value("Reconstruction refusee"))
                .andExpect(jsonPath("$.detail").value(
                        org.hamcrest.Matchers.containsString("n'a pas ete touchee")));
    }
    @Test
    @DisplayName("sans le role admin, la reconstruction est refusee en 403")
    void withoutTheAdminRoleTheRebuildIsRefused() throws Exception {
        // WHY ce test ICI et pas seulement dans OrderApiSecurityTest : la regle `/admin/**` vit
        // dans common-kafka, loin de cette route. Un refactoring qui deplacerait cette route hors
        // de `/admin` — vers `/projections`, par exemple — la ferait retomber sous le simple
        // `authenticated()`, et n'importe quel client pourrait reconstruire la projection. Rien
        // ne le signalerait : la route repondrait 200, ce qu'un test de reconstruction attend.
        mockMvc.perform(post("/admin/projections/order-summary/rebuild")
                        .with(jwt().jwt(token -> token.subject("client-ordinaire"))))
                .andExpect(status().isForbidden());

        verifyNoInteractions(rebuildService);
    }

    /** Un jeton d'operateur : sujet quelconque, et le role que `/admin/**` exige. */
    private static org.springframework.test.web.servlet.request.RequestPostProcessor adminToken() {
        return jwt().jwt(token -> token.subject("operateur-1"))
                .authorities(new SimpleGrantedAuthority("ROLE_admin"));
    }

}
