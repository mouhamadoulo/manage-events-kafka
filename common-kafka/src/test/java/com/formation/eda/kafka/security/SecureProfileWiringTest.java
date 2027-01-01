package com.formation.eda.kafka.security;

import com.formation.eda.kafka.observability.ObservabilityWiringTest;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Stream;

import static com.formation.eda.kafka.observability.AlertingRulesTest.withoutComments;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Garde-fous du profil securise (P12-T4) : SASL/SCRAM + TLS.
 *
 * <p>Quatre faits que rien d'autre ne garde.
 *
 * <p><b>1. SASL et TLS sont INDEPENDANTS, et quatre configurations fausses sur cinq se taisent.</b>
 * Mesure sur l'infra reelle, cinq facons de se presenter au listener {@code SASL_SSL} : en clair,
 * avec un mauvais mot de passe, avec le bon mot de passe mais sans TLS, avec TLS mais sans magasin
 * de confiance, et correctement. Une seule donne un message qui nomme la cause — le mauvais mot de
 * passe, {@code SaslAuthenticationException: Authentication failed ... invalid credentials with
 * SASL mechanism SCRAM-SHA-512}. Les deux erreurs de protocole rendent un
 * {@code TimeoutException: The AdminClient thread has exited}, qui ne nomme ni SASL, ni TLS, ni le
 * port : un client mal configure ressemble a un broker absent. D'ou l'interet d'epingler la
 * configuration cliente plutot que de compter sur le diagnostic a l'execution.
 *
 * <p><b>2. Un profil recopie par service diverge en silence.</b> P12-T2 l'a paye :
 * {@code shop.fraud.events.v1} a manque a {@code create-topics.ps1} pendant cinq taches, et seul
 * le script qu'on ne lance pas etait complet. Six copies d'un profil auraient le meme sort, et le
 * service oublie serait celui qui tenterait de parler en clair a un broker qui exige SASL — donc
 * celui qui rendrait un timeout muet. Le profil vit en UN exemplaire, dans {@code common-kafka}.
 *
 * <p><b>3. L'amorcage SCRAM est un probleme d'oeuf et de poule.</b> On ne peut pas creer le premier
 * utilisateur par un client, qui devrait etre authentifie pour cela. {@code kafka-storage format
 * --add-scram} est la seule reponse, et l'image {@code apache/kafka} ne l'expose par AUCUNE
 * variable d'environnement : son wrapper de formatage ne la connait pas. D'ou un point d'entree
 * a nous. Si cet appel disparait, le broker demarre quand meme et c'est l'inter-broker qui reste
 * muet.
 *
 * <p><b>4. L'authentification ne remplace pas le bind loopback.</b> CLAUDE.md §1 l'impose pour
 * tout port, et un port SASL_SSL ouvert au reseau local resterait une surface : force brute sur
 * SCRAM, et tout ce que le broker repond avant authentification.
 */
@DisplayName("Profil securise : SASL/SCRAM + TLS (P12-T4)")
class SecureProfileWiringTest {

    private static final String PROFIL = "application-secure.yml";
    private static final String GABARIT = "infra/secure/server.properties.template";
    private static final String ENTRYPOINT = "infra/secure/entrypoint.sh";
    private static final String COMPOSE = "infra/docker-compose.yml";

    @Test
    @DisplayName("le profil securise existe en un seul exemplaire, dans common-kafka")
    void theSecureProfileExistsExactlyOnce() throws IOException {
        Path racine = ObservabilityWiringTest.repositoryRoot();
        List<Path> copies;
        try (Stream<Path> fichiers = Files.walk(racine)) {
            copies = fichiers
                    .filter(p -> p.getFileName().toString().equals(PROFIL))
                    .filter(p -> !p.toString().contains("target"))
                    .toList();
        }

        assertThat(copies)
                .as("un profil recopie par service diverge en silence : un seul exemplaire")
                .hasSize(1);
        assertThat(relative(copies.get(0)))
                .as("il doit vivre dans common-kafka, que les six services ont au classpath")
                .isEqualTo("common-kafka/src/main/resources/" + PROFIL);
    }

    @Test
    @DisplayName("le profil pose l'identite ET le transport, pas l'un des deux")
    void theSecureProfileSetsBothMechanisms() throws IOException {
        String yaml = withoutComments(profil());

        assertThat(yaml)
                .as("SASL_SSL : identite par SASL, transport par TLS")
                .contains("protocol: SASL_SSL");
        assertThat(yaml)
                .as("le mecanisme doit etre celui amorce au formatage du broker")
                .contains("sasl.mechanism: SCRAM-SHA-512");
        assertThat(yaml)
                .as("sans magasin de confiance, la poignee de main echoue sur PKIX")
                .contains("trust-store-location:")
                .contains("trust-store-type: PKCS12");
        assertThat(yaml)
                .as("le credential doit etre celui du module de connexion SCRAM")
                .contains("ScramLoginModule required");
        assertThat(yaml)
                .as("le broker securise ecoute sur un autre port que celui en clair")
                .contains("9094");
    }

    @Test
    @DisplayName("le binder Kafka Streams a sa propre branche de configuration")
    void theStreamsBinderGetsItsOwnBranch() throws IOException {
        String yaml = withoutComments(profil());

        // Le binder ne lit PAS spring.kafka.* : piege deja paye en P9 sur use-native-decoding et
        // start-offset, ou les deux reglages etaient permutes entre les deux branches, donc tous
        // deux inertes pendant trois phases. Une cle inconnue n'est pas rejetee, seulement ignoree.
        int binder = yaml.indexOf("binder:");
        assertThat(binder).as("analytics-service a besoin de sa branche").isGreaterThan(-1);

        String brancheBinder = yaml.substring(binder);
        assertThat(brancheBinder)
                .as("la branche du binder porte ses propres cles, en notation Kafka")
                .contains("security.protocol: SASL_SSL")
                .contains("sasl.mechanism: SCRAM-SHA-512")
                .contains("ssl.truststore.location:");
    }

    @Test
    @DisplayName("aucun listener client du broker n'est en clair, et le nom d'hote est verifie")
    void theBrokerTemplateDemandsSaslOnEveryClientListener() throws IOException {
        String properties = withoutComments(lire(GABARIT));

        String carte = valeurDe(properties, "listener.security.protocol.map");
        assertThat(carte).as("la carte des protocoles doit etre declaree").isNotNull();

        // Le CONTROLLER reste en PLAINTEXT, et c'est le seul droit a l'etre : son quorum ne sort
        // pas du conteneur (voters = localhost) et son port n'est publie nulle part. Tout autre
        // listener en clair serait un contournement de l'authentification, pas une exception.
        for (String entree : carte.split(",")) {
            String[] paire = entree.trim().split(":");
            if (paire[0].equals("CONTROLLER")) {
                continue;
            }
            assertThat(paire[1])
                    .as("le listener %s sert des clients : il doit exiger SASL et TLS", paire[0])
                    .isEqualTo("SASL_SSL");
        }

        assertThat(valeurDe(properties, "sasl.enabled.mechanisms")).isEqualTo("SCRAM-SHA-512");
        assertThat(valeurDe(properties, "sasl.mechanism.inter.broker.protocol"))
                .as("le broker est client de lui-meme sur le listener inter-broker")
                .isEqualTo("SCRAM-SHA-512");
        assertThat(valeurDe(properties, "ssl.endpoint.identification.algorithm"))
                .as("vide cote broker par defaut : accepterait tout certificat signe par l'autorite")
                .isEqualTo("https");
        assertThat(valeurDe(properties, "ssl.enabled.protocols"))
                .as("le defaut [TLSv1.2, TLSv1.3] laisse negocier en 1.2 sans rien dire")
                .isEqualTo("TLSv1.3");
    }

    @Test
    @DisplayName("le seul listener en clair n'ecoute que sur le loopback")
    void thePlaintextListenerIsBoundToLoopback() throws IOException {
        String properties = withoutComments(lire(GABARIT));

        String carte = valeurDe(properties, "listener.security.protocol.map");
        String listeners = valeurDe(properties, "listeners");
        assertThat(listeners).as("les listeners doivent etre declares").isNotNull();

        // « Non publie » ne veut pas dire « injoignable » : un listener en clair lie a 0.0.0.0
        // reste atteignable depuis tout conteneur du reseau Docker, et P11-T2 a mesure que les
        // conteneurs de ce poste atteignent tout. La regle de CLAUDE.md §1 vaut donc aussi pour
        // un listener interne, ce qui ne va pas de soi — et c'est pourquoi rien ne le garde.
        for (String entree : carte.split(",")) {
            String[] paire = entree.trim().split(":");
            if (!paire[1].equals("PLAINTEXT")) {
                continue;
            }
            String prefixe = paire[0] + "://";
            String adresse = Stream.of(listeners.split(","))
                    .map(String::trim)
                    .filter(l -> l.startsWith(prefixe))
                    .map(l -> l.substring(prefixe.length()))
                    .findFirst()
                    .orElse(null);
            assertThat(adresse)
                    .as("le listener %s doit figurer dans listeners", paire[0])
                    .isNotNull();
            assertThat(adresse.split(":")[0])
                    .as("%s est en clair : il ne doit ecouter que sur le loopback", paire[0])
                    .isIn("localhost", "127.0.0.1");
        }
    }

    @Test
    @DisplayName("aucun mot de passe n'est ecrit dans le gabarit du broker")
    void noPasswordIsWrittenInTheTemplate() throws IOException {
        String properties = lire(GABARIT);

        // Les marqueurs doivent rester des marqueurs : c'est l'entrypoint qui substitue, depuis
        // l'environnement du compose. Les remplacer « pour simplifier » mettrait un mot de passe
        // dans le depot, et le defaut ne se verrait nulle part — tout continuerait de marcher.
        assertThat(properties).contains("__ADMIN_PASSWORD__").contains("__SSL_PASSWORD__");
        assertThat(valeurDe(withoutComments(properties), "ssl.keystore.password"))
                .isEqualTo("__SSL_PASSWORD__");
        assertThat(valeurDe(withoutComments(properties), "ssl.truststore.password"))
                .isEqualTo("__SSL_PASSWORD__");
    }

    @Test
    @DisplayName("le point d'entree amorce les credentials SCRAM au formatage")
    void theEntrypointBootstrapsScramAtFormat() throws IOException {
        String script = sansCommentairesShell(lire(ENTRYPOINT));

        assertThat(script)
                .as("sans --add-scram, l'inter-broker n'a personne a qui s'authentifier")
                .contains("--add-scram");
        assertThat(script)
                .as("admin porte l'inter-broker et les outils")
                .contains("name=admin");
        assertThat(script)
                .as("eda-app porte les six services ; P12-T5 l'eclatera par service")
                .contains("name=eda-app");
        assertThat(script)
                .as("le formatage n'a lieu qu'au premier demarrage, sinon il efface tout")
                .contains("meta.properties");
    }

    @Test
    @DisplayName("le broker securise est derriere son profil et lie au loopback")
    void theSecureBrokerIsLoopbackAndBehindItsProfile() throws IOException {
        String compose = withoutComments(lire(COMPOSE));

        int service = compose.indexOf("kafka-secure:");
        assertThat(service).as("le service doit exister").isGreaterThan(-1);
        String bloc = compose.substring(service, compose.indexOf("\n  schema-registry:", service));

        assertThat(bloc)
                .as("sans profil, il demarrerait toujours — et §3 de CLAUDE.md doit rester vrai")
                .contains("profiles: [\"secure\"]");
        assertThat(bloc)
                .as("l'authentification ne remplace pas le bind loopback (CLAUDE.md §1)")
                .contains("\"127.0.0.1:9094:9094\"");
        assertThat(bloc)
                .as("les magasins ne sont pas dans l'image : ils sont montes en lecture seule")
                .contains("/etc/kafka/secrets/kafka.keystore.p12:ro")
                .contains("/etc/kafka/secrets/kafka.truststore.p12:ro");
    }

    @Test
    @DisplayName("aucun magasin de cles n'entre dans le depot")
    void noKeystoreIsTracked() throws IOException {
        String ignores = lire(".gitignore");
        assertThat(ignores)
                .as("une cle privee dans un depot est une habitude, pas un incident")
                .contains("infra/secure/certs/");

        Path certs = ObservabilityWiringTest.repositoryRoot().resolve("infra/secure/certs");
        if (Files.isDirectory(certs)) {
            // Le dossier existe sur un poste ou les certificats ont ete generes : il doit alors
            // etre ignore, et c'est l'assertion ci-dessus qui le garantit. On verifie en plus que
            // les deux scripts qui le produisent existent tous les DEUX — §3 fait lancer les
            // commandes en PowerShell, et P12-T2 a montre que le script non lance est celui qui
            // manque une entree.
            assertThat(ObservabilityWiringTest.repositoryRoot().resolve("infra/secure/generate-certs.sh"))
                    .exists();
            assertThat(ObservabilityWiringTest.repositoryRoot().resolve("infra/secure/generate-certs.ps1"))
                    .exists();
        }
    }

    @Test
    @DisplayName("les deux scripts de topics savent parler au broker authentifie")
    void bothTopicScriptsCarryTheSameAuthOption() throws IOException {
        // Deux declarations paralleles divergent : ici le risque est qu'un seul des deux sache
        // creer les topics du broker securise, donc qu'un poste amorce par l'autre se retrouve
        // sans topic — et auto.create.topics.enable vaut false.
        for (String script : List.of("infra/topics/create-topics.sh", "infra/topics/create-topics.ps1")) {
            String texte = lire(script);
            assertThat(texte)
                    .as("%s doit accepter un fichier de proprietes client", script)
                    .contains("KAFKA_COMMAND_CONFIG")
                    .contains("--command-config");
        }
    }

    // --- outillage -------------------------------------------------------------------------

    private static String profil() throws IOException {
        return lire("common-kafka/src/main/resources/" + PROFIL);
    }

    private static String lire(String chemin) throws IOException {
        return Files.readString(
                ObservabilityWiringTest.repositoryRoot().resolve(chemin), StandardCharsets.UTF_8);
    }

    /** Retire les commentaires d'un script shell, sans toucher au shebang. */
    private static String sansCommentairesShell(String script) {
        return script.lines()
                .filter(l -> !l.stripLeading().startsWith("#"))
                .reduce("", (a, b) -> a + b + "\n");
    }

    /**
     * Valeur d'une cle d'un fichier .properties, cle exacte en debut de ligne.
     *
     * <p>Pas une recherche de sous-chaine : {@code contains("ssl.enabled.protocols=TLSv1.3")}
     * serait satisfait par une ligne voisine ou par un commentaire qui cite le reglage — le defaut
     * paye trois fois dans ce depot (P11-T3 sur un commentaire, P11-T4 sur la declaration d'une
     * methode d'assistance, P11-T6 sur un reglage sans rapport).
     */
    private static String valeurDe(String properties, String cle) {
        return properties.lines()
                .map(String::strip)
                .filter(l -> l.startsWith(cle + "="))
                .map(l -> l.substring(cle.length() + 1).strip())
                .findFirst()
                .orElse(null);
    }

    private static String relative(Path p) {
        return ObservabilityWiringTest.repositoryRoot().relativize(p).toString().replace('\\', '/');
    }
}
