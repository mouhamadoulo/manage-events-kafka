package com.formation.eda.order.api;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.context.ApplicationContext;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.web.servlet.mvc.method.RequestMappingInfo;
import org.springframework.web.servlet.mvc.method.annotation.RequestMappingHandlerMapping;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;

/**
 * Toute route de ce service exige un jeton, sauf celles qui sont ouvertes <b>nommement</b>.
 *
 * <p>WHY ce test en plus de {@code OrderApiSecurityTest} : celui-la eprouve les routes qu'on a
 * pensé a lui donner. Celui-ci derive la liste des routes du <b>registre des mappings</b>, donc il
 * couvre aussi celle que quelqu'un ajoutera demain sans y penser. C'est la meme methode que pour
 * les etages de retry en P7-T2 : deriver du fait, jamais d'une liste parallele — une liste figee
 * ne verifie que le passe.
 *
 * <p>La chaine de filtres s'execute <b>avant</b> le dispatch, donc un GET sur une route qui
 * n'accepte que POST rend 401 et non 405 tant qu'on n'est pas authentifie. C'est ce qui permet de
 * sonder toute la surface avec un seul verbe.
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
@DisplayName("surface HTTP : refus par defaut")
class ApiSurfaceAuthenticationTest {

    /**
     * Les seules routes dont on accepte qu'elles repondent sans jeton, et pourquoi.
     *
     * <p>Toute entree ajoutee ici est une decision a defendre : c'est le seul endroit du service
     * ou « ouvert a tous » s'ecrit.
     */
    private static final Map<String, String> OPEN = new LinkedHashMap<>(Map.of(
            "/actuator/health", "un orchestrateur n'a pas de jeton",
            "/actuator/health/liveness", "idem, et un 401 ferait redemarrer le conteneur",
            "/actuator/health/readiness", "idem",
            "/actuator/prometheus", "le collecteur de P11-T2 scrute sans jeton"));

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ApplicationContext context;

    @Test
    @DisplayName("chaque route mappee refuse un appel sans jeton")
    void everyMappedRouteRefusesAnAnonymousCall() throws Exception {
        Set<String> ouvertesSansRaison = new TreeSet<>();

        for (String route : mappedRoutes()) {
            int status = mockMvc.perform(get(route)).andReturn().getResponse().getStatus();
            if (status != 401 && !OPEN.containsKey(route)) {
                ouvertesSansRaison.add(route + " -> " + status);
            }
        }

        assertThat(ouvertesSansRaison)
                .as("routes joignables sans jeton et absentes de la liste OPEN")
                .isEmpty();
    }

    @Test
    @DisplayName("les routes ouvertes repondent bien, elles, sans jeton")
    void theOpenRoutesDoAnswerWithoutAToken() throws Exception {
        // Le pendant du test precedent. Sans lui, une chaine de filtres qui refuserait TOUT le
        // passerait : « aucune route ouverte sans raison » est trivialement vrai quand rien
        // n'est ouvert — le meme trou que `containsAll` sur un ensemble vide (P6-T5).
        for (Map.Entry<String, String> open : OPEN.entrySet()) {
            int status = mockMvc.perform(get(open.getKey()))
                    .andReturn().getResponse().getStatus();
            assertThat(status)
                    .as("%s doit rester ouverte (%s)", open.getKey(), open.getValue())
                    .isNotIn(401, 403);
        }
    }

    @Test
    @DisplayName("la sonde voit bien les routes d'ecriture du service")
    void theProbeActuallySeesTheWriteRoutes() {
        // Troisieme garde, et il garde les deux autres : si `mappedRoutes()` rendait une liste
        // vide — registre renomme, bean injecte par type alors qu'il y en a DEUX avec l'actuator
        // (piege consigne en §5) — les deux tests ci-dessus passeraient au vert sans rien sonder.
        assertThat(mappedRoutes())
                .contains("/orders", "/admin/projections/order-summary/rebuild",
                        "/admin/outbox/requeue")
                .hasSizeGreaterThan(5);
    }

    /**
     * Les routes telles que le registre les connait.
     *
     * <p>Injection <b>par son nom</b> : avec l'actuator, le contexte porte deux
     * {@code RequestMappingHandlerMapping}, et l'injection par type echoue sur « expected single
     * matching bean but found 2 » (piege paye en P9-T9).
     */
    private List<String> mappedRoutes() {
        RequestMappingHandlerMapping mappings = context.getBean(
                "requestMappingHandlerMapping", RequestMappingHandlerMapping.class);

        return mappings.getHandlerMethods().keySet().stream()
                .map(RequestMappingInfo::getPathPatternsCondition)
                .filter(java.util.Objects::nonNull)
                .flatMap(condition -> condition.getPatternValues().stream())
                // Une variable de chemin n'est pas une route sondable telle quelle.
                .map(pattern -> pattern.replaceAll("\\{[^}]+\\}", "sonde"))
                .distinct()
                .sorted()
                .toList();
    }
}
