package com.formation.eda.notification.api;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
// Boot 4 : AutoConfigureMockMvc n'est plus dans spring-boot-test-autoconfigure ni dans
// org.springframework.boot.test.autoconfigure.web.servlet. Voir le commentaire du pom.
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.web.servlet.MockMvc;

import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.jwt;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * {@code /stats/reset} change un etat : il doit etre en {@code POST}, et <b>ne doit pas</b>
 * repondre en {@code GET}.
 *
 * <p>WHY un test pour une annotation : un GET qui mute n'est pas seulement incorrect au sens de
 * HTTP, il est declenchable par une simple balise {@code <img src="...">} sur n'importe quelle page
 * ouverte dans un navigateur de cette machine — sans formulaire, sans script, et sans qu'aucune
 * protection CSRF classique n'y change quoi que ce soit, puisqu'elles ne couvrent pas les GET. Le
 * defaut est invisible a la relecture (le code fonctionne parfaitement) et une refactorisation qui
 * remettrait {@code @GetMapping} « parce que c'est plus pratique a appeler depuis un navigateur »
 * ne casserait rien d'autre.
 *
 * <p>Le test assert donc les <b>deux</b> moities : que POST marche, et que GET est refuse. La
 * premiere seule laisserait passer une methode annotee des deux.
 */
@SpringBootTest(properties = {
        "spring.flyway.enabled=false",
        "spring.kafka.listener.auto-startup=false"
})
@AutoConfigureMockMvc
@DisplayName("StatsController : methodes HTTP")
class StatsControllerMethodTest {

    @Autowired
    private MockMvc mockMvc;

    @Test
    @DisplayName("/stats/reset repond en POST")
    void resetAnswersToPost() throws Exception {
        mockMvc.perform(post("/stats/reset").with(operator())).andExpect(status().isOk());
    }

    @Test
    @DisplayName("/stats/reset REFUSE le GET : un GET qui mute se declenche par une balise img")
    void resetRefusesGet() throws Exception {
        mockMvc.perform(get("/stats/reset").with(operator())).andExpect(status().isMethodNotAllowed());
    }

    @Test
    @DisplayName("/stats, qui ne change rien, reste en GET")
    void statsStaysOnGet() throws Exception {
        // Le pendant du test precedent : la regle est « ce qui mute est en POST », pas « tout passe
        // en POST ». Sans ce test, passer /stats en POST pour « faire pareil » serait invisible.
        mockMvc.perform(get("/stats").with(operator())).andExpect(status().isOk());
    }

    /**
     * Un jeton d'OPERATEUR.
     *
     * <p>Depuis la revue du commit cf7be44, {@code /stats/**} est dans {@code OPERATOR_ROUTES} :
     * les compteurs agregent le trafic de toute la saga et servent de preuve, donc ils ne sont pas
     * une donnee de client. Ce test-ci porte sur les VERBES acceptes, pas sur l'autorisation —
     * d'ou un jeton qui passe la regle, pour que 405 reste 405 et ne devienne pas un 403 qui
     * aurait l'air de prouver la meme chose.
     */
    private static org.springframework.test.web.servlet.request.RequestPostProcessor operator() {
        return jwt().authorities(
                new org.springframework.security.core.authority.SimpleGrantedAuthority(
                        "ROLE_admin"));
    }
}
