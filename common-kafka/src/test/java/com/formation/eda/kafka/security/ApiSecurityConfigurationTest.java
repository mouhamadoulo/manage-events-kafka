package com.formation.eda.kafka.security;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;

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

    @Test
    @DisplayName("le script de frappe lit EXACTEMENT la variable que le service lit")
    void theMintingScriptReadsTheVariableTheServiceBinds() throws Exception {
        // WHY derivee et non ecrite : c'est le defaut trouve par la revue de securite du commit
        // cf7be44. Le service lie `eda.security.jwt.secret`, donc la variable est
        // EDA_SECURITY_JWT_SECRET ; le message d'erreur ET le script annoncaient EDA_JWT_SECRET,
        // qui se lie a `eda.jwt.secret` — une clef que personne ne lit. L'operateur qui la posait
        // faisait signer le script avec le nouveau secret pendant que le service verifiait avec
        // l'ancien : tous les jetons en 401, et aucune erreur pour le dire.
        String script = Files.readString(
                repositoryRoot().resolve("infra/secure/mint-token.ps1"), StandardCharsets.UTF_8);

        assertThat(ApiSecurityConfiguration.SECRET_ENV_VAR)
                .as("la variable derivee de la propriete")
                .isEqualTo("EDA_SECURITY_JWT_SECRET");
        assertThat(script)
                .as("le script lit la variable que le service lit")
                .contains("$env:" + ApiSecurityConfiguration.SECRET_ENV_VAR);
        assertThat(script.replace("$env:" + ApiSecurityConfiguration.SECRET_ENV_VAR, ""))
                .as("et aucune AUTRE variable EDA_*, qui serait la divergence d'hier")
                .doesNotContain("$env:EDA_");
    }

    @Test
    @DisplayName("les routes d'operateur exigent le role admin, pas seulement un jeton")
    void operatorRoutesRequireTheAdminRole() {
        // /lab/** ecrit des evenements arbitraires dans les topics metier — donc peut falsifier
        // les preuves de ce depot — et /stats/reset efface des compteurs lus ensuite comme des
        // faits. Les laisser derriere un simple authenticated() etait le defaut signale par la
        // revue du commit cf7be44.
        assertThat(ApiSecurityConfiguration.OPERATOR_ROUTES)
                .containsExactly("/admin/**", "/lab/**", "/stats/**");
    }

    private static Path repositoryRoot() {
        Path current = Paths.get(System.getProperty("user.dir")).toAbsolutePath();
        while (current != null) {
            if (Files.isRegularFile(current.resolve("pom.xml"))
                    && Files.isDirectory(current.resolve("infra"))) {
                return current;
            }
            current = current.getParent();
        }
        throw new IllegalStateException("racine du depot introuvable depuis "
                + System.getProperty("user.dir"));
    }
}
