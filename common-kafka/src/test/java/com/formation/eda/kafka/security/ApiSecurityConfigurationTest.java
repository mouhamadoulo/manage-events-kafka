package com.formation.eda.kafka.security;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Ce que la configuration de securite promet, epingle au plus pres de sa declaration.
 *
 * <p>Ces assertions sont volontairement petites : le comportement est eprouve par
 * {@code OrderApiSecurityTest} et {@code ApiSurfaceAuthenticationTest}, sur un vrai contexte. Ce
 * qui se joue ici est autre chose — rendre <b>couteux</b> d'ouvrir une route, en obligeant a
 * toucher un test pour le faire.
 */
@DisplayName("configuration de securite de l'API")
class ApiSecurityConfigurationTest {

    @Test
    @DisplayName("la liste des routes ouvertes ne contient que des sondes")
    void theOpenRouteListOnlyHoldsProbes() {
        // WHY asserter une constante : ajouter "/orders" a OPEN_ROUTES est une ligne, elle passe
        // en revue sans bruit, et elle rouvre exactement le trou que P12-T8 ferme. Ici elle casse
        // un test dont le nom dit ce qu'elle viole.
        assertThat(ApiSecurityConfiguration.OPEN_ROUTES)
                .allSatisfy(route -> assertThat(route).startsWith("/actuator/"))
                .containsExactly("/actuator/health", "/actuator/health/**",
                        "/actuator/prometheus");
    }

    @Test
    @DisplayName("le secret de laboratoire tient la longueur minimale de HS256")
    void theLabSecretIsLongEnoughForHs256() {
        // 256 bits, sinon Nimbus refuse de construire le decodeur — et l'echec arriverait au
        // DEMARRAGE du service, pas ici.
        assertThat(ApiSecurityConfiguration.LAB_SECRET.getBytes(
                java.nio.charset.StandardCharsets.UTF_8).length).isGreaterThanOrEqualTo(32);
    }

    @Test
    @DisplayName("le role d'administration n'est pas prefixe a la main")
    void theAdminRoleIsNotPrefixedByHand() {
        // hasRole() ajoute ROLE_ lui-meme : ecrire "ROLE_admin" ici ferait chercher
        // ROLE_ROLE_admin, donc un 403 sur un jeton pourtant correct, sans que rien ne designe
        // le double prefixe.
        assertThat(ApiSecurityConfiguration.ADMIN_ROLE).isEqualTo("admin");
    }
}
