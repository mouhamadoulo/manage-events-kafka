package com.formation.eda.kafka.security;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.context.ApplicationContext;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.util.AntPathMatcher;
import org.springframework.web.servlet.mvc.method.RequestMappingInfo;
import org.springframework.web.servlet.mvc.method.annotation.RequestMappingHandlerMapping;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.jwt;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;

/**
 * Le contrat de surface HTTP, identique pour les six services (P12-T9).
 *
 * <p><b>WHY une interface et non une classe de base</b> : {@code analytics-service} fait deja
 * heriter ses tests d'{@code OfflineStreamsTest}, qui neutralise le moteur Kafka Streams, et Java
 * n'a qu'un parent. JUnit 5 execute les methodes {@code default} d'une interface, donc le contrat
 * se compose avec n'importe quelle hierarchie.
 *
 * <p><b>WHY dans le test-jar de {@code common-kafka}</b> : l'enonce de P12-T9 demande qu'« un
 * en-tete ajoute a moitie » se voie. Six copies de ce fichier, c'est exactement la forme ou une
 * protection s'applique a cinq services sur six sans que rien ne le signale — le defaut des deux
 * scripts de creation de topics, qui a coute {@code shop.fraud.events.v1} pendant cinq taches.
 * Une seule declaration, six implementations d'une ligne.
 *
 * <p><b>Et le CSRF, que cette tache etait censee fermer ?</b> Il n'a rien a proteger ici, et ce
 * n'est pas une dispense : une attaque CSRF exige une <b>credential ambiante</b>, que le
 * navigateur joint tout seul. Ce depot n'en a aucune — ni cookie, ni session (la politique est
 * {@code STATELESS}), ni authentification basique, ni configuration CORS. L'identite voyage dans
 * {@code Authorization}, que le navigateur ne joint jamais de lui-meme et qu'une requete
 * <b>simple</b> cross-site ne peut pas poser : l'ajouter declenche un pre-vol, qu'aucune
 * configuration CORS n'autorise ici. Autrement dit « l'en-tete convenu » de l'enonce existe,
 * c'est {@code Authorization}, et il est verifie cryptographiquement plutot que seulement present.
 * La seule difference avec l'enonce est le code rendu : <b>401</b>, pas 403.
 */
public interface ApiSurfaceAuthenticationContract {

    /**
     * Les seules routes dont on accepte qu'elles repondent sans jeton, et pourquoi.
     *
     * <p>Toute entree ajoutee ici est une decision a defendre : c'est le seul endroit du depot ou
     * « ouvert a tous » s'ecrit.
     */
    Map<String, String> OPEN = new LinkedHashMap<>(Map.of(
            "/actuator/health", "un orchestrateur n'a pas de jeton",
            "/actuator/health/liveness", "idem, et un 401 ferait redemarrer le conteneur",
            "/actuator/health/readiness", "idem",
            "/actuator/prometheus", "le collecteur de P11-T2 scrute sans jeton"));

    MockMvc mockMvc();

    ApplicationContext context();

    /**
     * Des routes de CONTROLEUR que la sonde doit voir dans ce service.
     *
     * <p>Sans cela, un registre rendu vide ferait passer le reste au vert : « aucune route
     * ouverte sans raison » est trivialement vrai quand on ne sonde rien.
     *
     * <p>Vide pour {@code payment-service} et {@code shipping-service}, qui n'ont <b>aucun</b>
     * controleur — et c'est justement pourquoi {@link #exposedActuatorRoutesNeedAToken()} existe :
     * le registre des mappings ne contient <b>pas</b> les routes de l'actuator (elles vivent dans
     * {@code WebMvcEndpointHandlerMapping}, un autre bean), donc sans sonde hors registre ces deux
     * services auraient un contrat entierement trivial — exactement le trou de {@code containsAll}
     * sur un ensemble vide, paye en P6-T5.
     */
    default List<String> routesThatMustBeSeen() {
        return List.of();
    }

    @Test
    @DisplayName("chaque route mappee refuse un appel sans jeton")
    default void everyMappedRouteRefusesAnAnonymousCall() throws Exception {
        Set<String> ouvertesSansRaison = new TreeSet<>();

        for (String route : mappedRoutes()) {
            int status = mockMvc().perform(get(route)).andReturn().getResponse().getStatus();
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
    default void theOpenRoutesDoAnswerWithoutAToken() throws Exception {
        // Le pendant du test precedent. Sans lui, une chaine de filtres qui refuserait TOUT le
        // passerait : le meme trou que `containsAll` sur un ensemble vide (P6-T5).
        for (Map.Entry<String, String> open : OPEN.entrySet()) {
            int status = mockMvc().perform(get(open.getKey()))
                    .andReturn().getResponse().getStatus();
            assertThat(status)
                    .as("%s doit rester ouverte (%s)", open.getKey(), open.getValue())
                    .isNotIn(401, 403);
        }
    }

    /**
     * Les routes de ce service qu'un simple jeton de client ne doit PAS atteindre.
     *
     * <p><b>WHY cette liste ici, et non derivee d'{@code OPERATOR_ROUTES}</b> : la premiere
     * version de ce contrat selectionnait les routes a controler en les confrontant a
     * {@code OPERATOR_ROUTES}, donc elle tirait la liste de ce qu'elle devait verifier de la
     * chose meme qu'elle verifiait. Retirer {@code /lab/**} de la constante ne faisait pas echouer
     * la boucle : elle cessait simplement de regarder ces routes, et le test restait vert.
     * Mesure : deux sabotages sur huit sont passes ainsi. C'est la tautologie de
     * {@code SchemaCoherenceTest} (P9-T5), et elle est pire que pas de controle du tout puisqu'elle
     * fait croire la question reglee.
     *
     * <p>Une liste par service est une declaration parallele, donc un risque ; mais elle vit dans
     * un AUTRE fichier que la regle, et c'est precisement ce qui lui permet de la contredire.
     */
    default List<String> routesForbiddenToPlainCustomers() {
        return List.of();
    }

    @Test
    @DisplayName("les routes d'operateur refusent un jeton de client ordinaire")
    default void operatorRoutesRefuseAPlainCustomerToken() throws Exception {
        Set<String> trop = new TreeSet<>();

        for (String route : routesForbiddenToPlainCustomers()) {
            int status = mockMvc().perform(get(route)
                            .with(jwt().jwt(builder -> builder.subject("customer-sonde"))))
                    .andReturn().getResponse().getStatus();
            if (status != 403) {
                trop.add(route + " -> " + status);
            }
        }

        assertThat(trop)
                .as("routes d'operateur atteintes par un simple jeton de client")
                .isEmpty();
    }

    @Test
    @DisplayName("et ces routes existent vraiment dans ce service")
    default void theForbiddenRoutesAreRealRoutes() {
        // Sinon la liste ci-dessus pourrait nommer n'importe quoi : une route inexistante sous un
        // prefixe d'operateur rend 403 elle aussi, l'autorisation se prononcant AVANT le routage.
        // Le test passerait donc au vert en ne prouvant rien — deuxieme facon, apres la
        // tautologie, de ne rien verifier en ayant l'air de tout verifier.
        AntPathMatcher matcher = new AntPathMatcher();
        for (String route : routesForbiddenToPlainCustomers()) {
            assertThat(mappedRoutes())
                    .as("%s doit etre une route reellement mappee", route)
                    .anyMatch(mappee -> mappee.equals(route) || matcher.match(mappee, route));
        }
    }

    @Test
    @DisplayName("les routes d'actuator exposees exigent un jeton, sauf les sondes nommees")
    default void exposedActuatorRoutesNeedAToken() throws Exception {
        // Hors registre, donc vrai meme pour un service sans le moindre controleur. L'exposition
        // est `health,info,metrics,prometheus` dans les six application.yml : `health` et
        // `prometheus` sont ouverts nommement, les deux autres ne doivent pas l'etre. `metrics`
        // n'est pas anodin — il enumere les noms de metriques, donc les topics et les groupes de
        // consumers du service.
        for (String route : List.of("/actuator/metrics", "/actuator/info")) {
            assertThat(mockMvc().perform(get(route)).andReturn().getResponse().getStatus())
                    .as("%s doit exiger un jeton", route)
                    .isEqualTo(401);
        }
    }

    @Test
    @DisplayName("la sonde voit bien les routes qu'elle pretend garder")
    default void theProbeActuallySeesItsRoutes() {
        // Troisieme garde, et il garde les autres : si `mappedRoutes()` rendait une liste vide —
        // registre renomme, bean injecte par type alors qu'il y en a DEUX avec l'actuator (piege
        // consigne en §5) — tout ce qui precede passerait au vert sans rien sonder.
        assertThat(mappedRoutes()).containsAll(routesThatMustBeSeen());
    }

    /**
     * Les routes telles que le registre les connait.
     *
     * <p>Injection <b>par son nom</b> : avec l'actuator, le contexte porte deux
     * {@code RequestMappingHandlerMapping}, et l'injection par type echoue sur « expected single
     * matching bean but found 2 » (piege paye en P9-T9).
     */
    private List<String> mappedRoutes() {
        RequestMappingHandlerMapping mappings = context().getBean(
                "requestMappingHandlerMapping", RequestMappingHandlerMapping.class);

        return mappings.getHandlerMethods().keySet().stream()
                .map(RequestMappingInfo::getPathPatternsCondition)
                .filter(Objects::nonNull)
                .flatMap(condition -> condition.getPatternValues().stream())
                // Une variable de chemin n'est pas une route sondable telle quelle.
                .map(pattern -> pattern.replaceAll("\\{[^}]+\\}", "sonde"))
                .distinct()
                .sorted()
                .toList();
    }
}
