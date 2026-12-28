package com.formation.eda.analytics.api;

import com.formation.eda.analytics.OfflineStreamsTest;
import java.util.Set;
import java.util.stream.Collectors;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.core.env.Environment;
import org.springframework.web.servlet.mvc.method.RequestMappingInfo;
import org.springframework.web.servlet.mvc.method.annotation.RequestMappingHandlerMapping;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Les endpoints sont-ils reellement MAPPES ?
 *
 * <p>Un contrôleur qui compile, se construit et ne repond pas est le defaut silencieux de cette
 * couche : une annotation oubliee, un paquet hors du balayage de composants, et l'endpoint rend
 * 404 sans qu'une ligne de journal ni un test ne bronche. La liste est donc derivee du
 * {@link RequestMappingHandlerMapping} — ce que Spring a vraiment enregistre — et non d'une
 * declaration parallele qui se contenterait de redire le code.
 */
class ApiWiringTest extends OfflineStreamsTest {

    /**
     * Qualifie par son NOM : l'actuator en apporte un second,
     * {@code controllerEndpointHandlerMapping}, et une injection par type echoue sur
     * {@code expected single matching bean but found 2}.
     */
    @Autowired
    @Qualifier("requestMappingHandlerMapping")
    private RequestMappingHandlerMapping mappings;

    @Autowired
    private Environment environment;

    @Test
    @DisplayName("les cinq endpoints de state store sont mappes")
    void theStateStoreEndpointsAreMapped() {
        Set<String> patterns = this.mappings.getHandlerMethods().keySet().stream()
                .map(RequestMappingInfo::getPathPatternsCondition)
                .filter(condition -> condition != null)
                .flatMap(condition -> condition.getPatternValues().stream())
                .collect(Collectors.toSet());

        assertThat(patterns).contains(
                "/stores/stock",
                "/stores/stock/{sku}",
                "/stores/bursts/{customerId}",
                // P9-T10 : la table d'etats, a lire en regard de /stores/stock. Les deux chemins
                // se ressemblent et ne disent pas la meme chose — l'un rend un mouvement net
                // replie depuis des deltas, l'autre un stock absolu.
                "/stores/stock-state",
                "/stores/stock-state/{sku}");
    }

    @Test
    @DisplayName("le service reste lie au loopback")
    void theServiceStaysOnLoopback() {
        // WHY: ces endpoints exposent des positions de stock et des rafales NOMINATIVES, sans
        // authentification (phase 12). Le bind loopback est donc la seule chose qui les separe
        // du reseau local — il est verifie ici parce que P9-T6 est la tache qui, la premiere,
        // donne des endpoints a ce module.
        assertThat(this.environment.getProperty("server.address")).isEqualTo("127.0.0.1");
    }
}
