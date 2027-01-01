package com.formation.eda.kafka.security;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.env.Environment;
import org.springframework.mock.env.MockEnvironment;

import java.lang.reflect.Parameter;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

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

    /**
     * WHY un dossier temporaire : le secret de laboratoire est desormais tire dans un FICHIER, et
     * un test qui laisserait le decodeur viser l'emplacement par defaut ecrirait dans le depot —
     * donc un test a effet de bord, dont le resultat dependrait de ce qu'un lancement precedent a
     * laisse. Le fichier est injecte, jamais resolu ici.
     */
    @TempDir
    private Path dossierSecret;

    private LabSecretFile labSecret() {
        return new LabSecretFile(dossierSecret.resolve("jwt-secret"));
    }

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
        // /stores/** ajoute en P12-T9 : la lecture des state stores d'analytics agrege les
        // commandes de TOUS les clients, rafales par customerId comprises. Un agregat n'est pas
        // moins sensible que ses termes, et l'ouvrir a tout porteur de jeton referait l'IDOR de
        // GET /orders/{id} en plus large.
        assertThat(ApiSecurityConfiguration.OPERATOR_ROUTES)
                .containsExactly("/admin/**", "/lab/**", "/stats/**", "/stores/**");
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

    @Test
    @DisplayName("sans secret et sans opt-in, le service NE DEMARRE PAS")
    void withoutASecretAndWithoutTheOptInTheServiceRefusesToStart() {
        // P12-T9. Avant, la cle de laboratoire arrivait comme valeur par DEFAUT d'une propriete
        // absente : elle etait donc utilisee par quelqu'un qui n'avait rien choisi. La seule
        // garde etait une DEDUCTION a partir de server.address — « il ecoute sur le loopback,
        // donc il est d'accord pour signer avec une cle publiee sur GitHub ». Un controle qui
        // infere une intention d'un reglage voisin est ce que ce depot demonte ailleurs.
        MockEnvironment env = new MockEnvironment().withProperty("server.address", "127.0.0.1");

        assertThatThrownBy(() -> new ApiSecurityConfiguration().jwtDecoder("", false, env, labSecret()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(ApiSecurityConfiguration.SECRET_ENV_VAR)
                .hasMessageContaining(ApiSecurityConfiguration.ALLOW_LAB_SECRET_PROPERTY);
    }

    @Test
    @DisplayName("l'opt-in ne couvre QUE le loopback")
    void theOptInDoesNotCoverANonLoopbackBind() {
        // Les deux conditions sont independantes : accepter une cle publique n'est pas accepter
        // de l'exposer. C'est la raison pour laquelle l'opt-in s'AJOUTE au bind et ne le remplace
        // pas — exactement comme SASL s'ajoute au bind loopback du broker securise (CLAUDE.md §1).
        MockEnvironment expose = new MockEnvironment().withProperty("server.address", "0.0.0.0");

        assertThatThrownBy(() -> new ApiSecurityConfiguration().jwtDecoder("", true, expose, labSecret()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("0.0.0.0");
    }

    @Test
    @DisplayName("un vrai secret rend l'opt-in et le bind sans objet")
    void aRealSecretNeedsNeitherTheOptInNorTheLoopback() {
        // Le pendant des deux precedents. Sans lui, un garde-fou qui refuserait TOUT les
        // passerait : « ca leve » est trivialement vrai quand rien ne demarre jamais.
        MockEnvironment expose = new MockEnvironment().withProperty("server.address", "0.0.0.0");

        assertThat(new ApiSecurityConfiguration()
                .jwtDecoder("un-secret-bien-a-nous-de-32-octets-au-moins", false, expose, labSecret()))
                .isNotNull();
    }

    @Test
    @DisplayName("les six services declarent l'opt-in, ou aucun ne demarrerait")
    void everyServiceDeclaresTheOptIn() throws Exception {
        // Derive des FICHIERS : un service ajoute demain sans cette ligne ne demarrera pas, et il
        // vaut mieux l'apprendre ici qu'au premier lancement.
        for (String service : new String[]{"order-service", "payment-service", "inventory-service",
                "shipping-service", "notification-service", "analytics-service"}) {
            Path yml = repositoryRoot().resolve(service).resolve("src/main/resources/application.yml");
            assertThat(withoutComments(Files.readString(yml, StandardCharsets.UTF_8)))
                    .as("%s doit declarer l'opt-in a la cle de laboratoire", service)
                    .contains("allow-lab-secret: true");
        }
    }

    /**
     * WHY retirer les commentaires : un garde-fou satisfait par le commentaire qui l'explique est
     * un garde-fou qui garde sa documentation — paye en P11-T3, et ce depot commente chacun de ses
     * reglages juste au-dessus de lui-meme, donc la probabilite est elevee.
     */
    private static String withoutComments(String yaml) {
        StringBuilder sb = new StringBuilder();
        for (String line : yaml.split("\n", -1)) {
            int hash = line.indexOf('#');
            sb.append(hash < 0 ? line : line.substring(0, hash)).append('\n');
        }
        return sb.toString();
    }

    @Test
    @DisplayName("les VALEURS PAR DEFAUT des deux proprietes, lues dans l'annotation")
    void theAnnotatedDefaultsShipNoUsableKeyAndNoImplicitOptIn() throws Exception {
        // WHY par reflexion : un defaut de @Value vit dans une chaine d'annotation, donc aucun
        // test qui APPELLE la methode ne peut le voir — les trois tests ci-dessus passent
        // `allowLab` en argument et resteraient verts si le defaut passait a true. Mesure : ce
        // sabotage exact est passe au travers de la premiere campagne de P12-T9.
        Parameter[] parametres = ApiSecurityConfiguration.class
                .getDeclaredMethod("jwtDecoder", String.class, boolean.class,
                        Environment.class, LabSecretFile.class)
                .getParameters();

        assertThat(parametres[0].getAnnotation(Value.class).value())
                .as("le secret n'a AUCUNE valeur par defaut utilisable : une cle qui arrive toute "
                        + "seule est une cle que personne n'a choisie")
                .isEqualTo("${" + ApiSecurityConfiguration.SECRET_PROPERTY + ":}");
        assertThat(parametres[1].getAnnotation(Value.class).value())
                .as("l'opt-in a la cle de laboratoire est REFUSE par defaut")
                .isEqualTo("${" + ApiSecurityConfiguration.ALLOW_LAB_SECRET_PROPERTY + ":false}");
    }

    @Test
    @DisplayName("un secret DECLARE mais vide ne retombe PAS sur la cle de laboratoire")
    void aDeclaredButEmptySecretIsRefusedRatherThanReplaced() {
        // Revue de securite du commit 72a694b. Le @Value rend la meme chaine vide qu'une propriete
        // absente, donc la premiere version traitait les deux pareil : elle remplacait par la cle
        // publiee dans le depot un secret que quelqu'un avait VOULU poser. Substitution non
        // resolue, secret monte vide, ligne `EDA_SECURITY_JWT_SECRET=` : l'operateur croit avoir
        // configure, et le service signe avec une cle que tout le monde a lue.
        MockEnvironment declare = new MockEnvironment()
                .withProperty("server.address", "127.0.0.1")
                .withProperty(ApiSecurityConfiguration.SECRET_PROPERTY, "");

        // Meme avec l'opt-in : il dit « j'accepte la cle de laboratoire », pas « remplace la
        // mienne par elle si elle se perd ».
        assertThatThrownBy(() -> new ApiSecurityConfiguration().jwtDecoder("", true, declare, labSecret()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("DECLARE mais vide");
    }

    @Test
    @DisplayName("et une propriete ABSENTE reste le cas du laboratoire, pas une erreur de l'operateur")
    void anAbsentSecretIsStillTheLabCase() {
        // Le pendant du precedent : sans lui, durcir le cas « vide » pourrait durcir les deux, et
        // plus aucun `./mvnw spring-boot:run` de CLAUDE.md §3 ne demarrerait.
        MockEnvironment absent = new MockEnvironment().withProperty("server.address", "127.0.0.1");

        assertThat(new ApiSecurityConfiguration().jwtDecoder("", true, absent, labSecret())).isNotNull();
    }
}
