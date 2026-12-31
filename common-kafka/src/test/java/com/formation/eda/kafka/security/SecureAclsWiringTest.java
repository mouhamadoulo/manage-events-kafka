package com.formation.eda.kafka.security;

import com.formation.eda.kafka.observability.ObservabilityWiringTest;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Garde-fous des ACLs du broker securise (P12-T5).
 *
 * <p>Ce test existe parce qu'une liste d'ACLs est le type de declaration que rien ne verifie. Une
 * ACL <b>en trop</b> ne provoque jamais d'erreur : elle elargit silencieusement un service, et le
 * cloisonnement que la tache pretend etablir n'existe plus sans qu'une ligne ne change. Une ACL
 * <b>manquante</b> ne se voit qu'au premier usage du droit, qui peut etre une republication en
 * DLT — donc le jour d'une panne, ou le refus d'ecrire se melange aux symptomes de la panne
 * elle-meme. Les deux defauts sont muets, et ils sont de sens opposes.
 *
 * <p>La seule facon de ne pas se mentir est de <b>deriver la matrice du code</b> et de refuser
 * toute difference dans les DEUX sens. {@code create-acls.sh} est la declaration, les sources Java
 * et les {@code application.yml} des six services sont le fait. Meme methode que
 * {@code SchemaCoherenceTest} apres la tautologie de P9-T5 : partir de ce que la declaration ne
 * controle pas.
 *
 * <p><b>Ce que la derivation attrape et qu'une relecture ne voit pas.</b> Un service ecrit les
 * etages de retry et la DLT de <b>chaque topic qu'il consomme</b> — c'est le
 * {@code DeadLetterPublishingRecoverer} qui derive la destination du topic SOURCE, donc rien dans
 * le code du service ne les nomme. Ajouter un {@code @KafkaListener} ajoute donc TROIS droits
 * d'ecriture invisibles, et le test est seul a le dire.
 *
 * <p><b>Et ce que les ACLs revelent du code.</b> {@code /admin/dlt/replay} prend son topic en
 * parametre et n'accepte qu'une forme ({@code shop.*.dlt}) : sans ACL, ce service lit la DLT de
 * n'importe quel autre et y republie. Mesure sur l'infra reelle avec son identite :
 * {@code shop.order.events.v1.dlt} lisible, {@code shop.payment.events.v1.dlt} refuse. Le broker
 * dit ce qu'une validation d'entree ne peut que promettre.
 */
class SecureAclsWiringTest {

    private static final String SCRIPT_SH = "infra/secure/create-acls.sh";
    private static final String SCRIPT_PS1 = "infra/secure/create-acls.ps1";
    private static final String GABARIT = "infra/secure/server.properties.template";

    private static final List<String> SERVICES = List.of(
            "order-service", "payment-service", "inventory-service",
            "shipping-service", "notification-service", "analytics-service");

    // -------------------------------------------------------------------------------------
    // Les droits que le CODE reclame
    // -------------------------------------------------------------------------------------

    @Test
    @DisplayName("chaque service lit exactement les topics que son code consomme")
    void everyServiceGrantsExactlyWhatItsCodeReads() throws IOException {
        Map<String, Acl> declare = aclsDuScript();
        for (String service : SERVICES) {
            assertThat(declare).as("aucune ACL declaree pour %s", service).containsKey(service);
            assertThat(declare.get(service).lectures)
                    .as("topics lus par %s : la declaration doit egaler le code, dans les deux sens",
                            service)
                    .isEqualTo(topicsLus(service));
        }
    }

    @Test
    @DisplayName("chaque service ecrit exactement ses topics, etages de retry et DLT compris")
    void everyServiceGrantsExactlyWhatItsCodeWrites() throws IOException {
        Map<String, Acl> declare = aclsDuScript();
        for (String service : SERVICES) {
            assertThat(declare.get(service).ecritures)
                    .as("topics ecrits par %s : son topic metier ET les .retry-N/.dlt de chaque "
                            + "topic qu'il consomme, que rien dans son code ne nomme", service)
                    .isEqualTo(topicsEcrits(service));
        }
    }

    @Test
    @DisplayName("chaque service lit son groupe de consumers, et celui d'aucun autre")
    void everyServiceGrantsItsOwnConsumerGroupAndNobodyElses() throws IOException {
        Map<String, Acl> declare = aclsDuScript();
        for (String service : SERVICES) {
            assertThat(declare.get(service).groupes)
                    .as("groupes de %s : un service qui lit le groupe d'un autre lui vole ses "
                            + "partitions, et le symptome est un consumer qui ne recoit plus rien",
                            service)
                    .isEqualTo(groupesAttendus(service));
        }
    }

    @Test
    @DisplayName("seul le service transactionnel recoit un transactional-id, et par prefixe")
    void onlyTheTransactionalServiceGetsATransactionalId() throws IOException {
        Map<String, Acl> declare = aclsDuScript();
        for (String service : SERVICES) {
            String prefixe = prefixeTransactionnel(service);
            if (prefixe == null) {
                assertThat(declare.get(service).transactionnels)
                        .as("%s ne pose pas transaction-id-prefix : aucun droit transactionnel",
                                service)
                        .isEmpty();
            } else {
                assertThat(declare.get(service).transactionnels)
                        .as("le prefixe doit etre celui de l'application.yml de %s, et le motif "
                                + "PREFIXE : le suffixe est tire par instance, donc une ACL "
                                + "litterale ne couvrirait que la premiere", service)
                        .containsExactly(prefixe + " (prefixed)");
            }
        }
    }

    @Test
    @DisplayName("le service Kafka Streams recoit un prefixe par application.id, et rien de global")
    void theStreamsServiceGetsPrefixedRightsOnItsInternalTopics() throws IOException {
        String script = lire(SCRIPT_SH);
        Set<String> identifiants = applicationIds("analytics-service");

        assertThat(identifiants)
                .as("chaque fonction du binder est une instance KafkaStreams a part : sans un "
                        + "application.id par fonction, deux topologies se volent leurs partitions")
                .hasSizeGreaterThan(1);
        for (String app : identifiants) {
            assertThat(script)
                    .as("Kafka Streams cree SES topics internes : il lui faut un droit prefixe "
                            + "sur %s, et non un droit de creation global", app)
                    .contains("--topic \"$app\" --resource-pattern-type prefixed");
            assertThat(script).contains(app);
        }
        assertThat(script)
                .as("aucun droit sur la ressource Cluster : create-topics.sh tourne sous admin, et "
                        + "auto.create.topics.enable vaut false")
                .doesNotContain("--cluster");
    }

    // -------------------------------------------------------------------------------------
    // Les deux scripts, et le broker
    // -------------------------------------------------------------------------------------

    @Test
    @DisplayName("les deux scripts d'ACLs accordent les memes droits")
    void bothAclScriptsGrantTheSameRights() throws IOException {
        // WHY pas un containment des topics derives : les deux scripts construisent les
        // .retry-N et .dlt par une fonction, donc ces noms n'apparaissent litteralement dans aucun
        // des deux. Ce qui se compare est ce que chacun NOMME : topics, principaux, groupes.
        Set<String> sh = nomsDe(sansCommentairesShell(lire(SCRIPT_SH)));
        Set<String> ps1 = nomsDe(sansCommentairesShell(lire(SCRIPT_PS1)));

        assertThat(ps1)
                .as("les deux scripts sont deux declarations paralleles, et CLAUDE.md §5 consigne "
                        + "qu'ils ont deja diverge : shop.fraud.events.v1 etait dans le bash et "
                        + "absent du PowerShell pendant quatre taches, et seul celui qu'on ne "
                        + "lance pas etait complet")
                .isEqualTo(sh);
        for (String service : SERVICES) {
            assertThat(sh).as("principal de %s", service).contains("User:" + service);
        }
    }

    /**
     * WHY : sans cela, le garde-fou garde sa propre DOCUMENTATION. Mesure — le sabotage qui
     * remplacait {@code shop.fraud.events.v1} par un autre topic dans le script PowerShell est
     * passe au VERT, l'en-tete du fichier citant ce topic pour expliquer que les deux scripts ont
     * deja diverge. Troisieme occurrence dans ce depot apres P11-T3 et P11-T6, et la plus ironique :
     * le commentaire qui raconte la divergence passee empechait d'en voir une nouvelle.
     */
    private static String sansCommentairesShell(String script) {
        StringBuilder sb = new StringBuilder();
        for (String ligne : script.replace("\r\n", "\n").split("\n")) {
            if (!ligne.trim().startsWith("#")) {
                sb.append(ligne).append('\n');
            }
        }
        return sb.toString();
    }

    /** Ce qu'un script d'ACLs nomme : topics, principaux, groupes, prefixes transactionnels. */
    private static Set<String> nomsDe(String script) {
        Set<String> noms = new TreeSet<>();
        Matcher m = Pattern.compile("(shop\\.[a-z0-9.\\-]+|User:[a-z-]+|analytics-service[a-z-]*"
                + "|inventory-tx-)").matcher(script);
        while (m.find()) {
            noms.add(m.group(1));
        }
        return noms;
    }

    @Test
    @DisplayName("l'authorizer est actif et refuse par defaut")
    void theAuthorizerIsActiveAndDeniesByDefault() throws IOException {
        String bloc = ligneDe(lire(GABARIT), "allow.everyone.if.no.acl.found");

        assertThat(ligneDe(lire(GABARIT), "authorizer.class.name"))
                .as("sans authorizer, SCRAM ne fait que repondre « qui es-tu » : tout le monde "
                        + "peut tout")
                .isEqualTo("org.apache.kafka.metadata.authorizer.StandardAuthorizer");
        assertThat(bloc)
                .as("la valeur par DEFAUT est true, et elle est evaluee PAR RESSOURCE : un cluster "
                        + "sans aucune ACL se comporte alors comme un cluster sans authorizer, et "
                        + "le jour ou une ACL est posee sur un topic, ce topic devient le seul "
                        + "protege pendant que les autres restent ouverts")
                .isEqualTo("false");
    }

    @Test
    @DisplayName("le listener du controleur a une identite, et c'est le sujet entier du certificat")
    void theControllerPrincipalIsTheFullCertificateSubject() throws IOException {
        String gabarit = lire(GABARIT);
        String carte = ligneDe(gabarit, "listener.security.protocol.map");
        String superUsers = ligneDe(gabarit, "super.users");

        assertThat(carte)
                .as("des qu'un authorizer existe, un listener en PLAINTEXT authentifie comme "
                        + "User:ANONYMOUS, et il faut decider ce qu'ANONYMOUS a le droit de faire. "
                        + "En faire un super-utilisateur annulerait toute la tache")
                .doesNotContain("PLAINTEXT");
        assertThat(ligneDe(gabarit, "listener.name.controller.ssl.client.auth"))
                .as("c'est le certificat CLIENT qui donne son identite au controleur")
                .isEqualTo("required");
        assertThat(superUsers)
                .as("un principal mTLS est le sujet COMPLET du certificat au format RFC 2253, pas "
                        + "son CN : le reduire fait refuser au broker l'acces a lui-meme, sur un "
                        + "ClusterAuthorizationException qui ne nomme aucun des deux noms")
                .contains("User:CN=localhost,OU=");
        assertThat(superUsers)
                .as("les super-utilisateurs se separent par un point-virgule, justement parce "
                        + "qu'un DN contient des virgules")
                .contains(";");
    }

    // -------------------------------------------------------------------------------------
    // Derivation : le script
    // -------------------------------------------------------------------------------------

    /** Les droits tels que {@code create-acls.sh} les declare, par principal. */
    private static Map<String, Acl> aclsDuScript() throws IOException {
        String script = lire(SCRIPT_SH);
        Map<String, Acl> parPrincipal = new LinkedHashMap<>();

        // La boucle finale de analytics-service : les valeurs de $app, pour pouvoir la derouler.
        List<String> apps = new ArrayList<>();
        Matcher boucle = Pattern.compile("for app in ([^;]*);\\s*do", Pattern.DOTALL).matcher(script);
        if (boucle.find()) {
            for (String mot : boucle.group(1).replace("\\\n", " ").trim().split("\\s+")) {
                if (!mot.isBlank() && !mot.equals("do")) {
                    apps.add(mot);
                }
            }
        }

        for (String bloc : script.split("(?=acl --allow-principal)")) {
            if (!bloc.startsWith("acl --allow-principal")) {
                continue;
            }
            String commande = bloc.substring(0, bloc.indexOf('\n') >= 0
                    ? finDeCommande(bloc) : bloc.length());
            Matcher p = Pattern.compile("User:(\\S+)").matcher(commande);
            if (!p.find()) {
                continue;
            }
            Acl acl = parPrincipal.computeIfAbsent(p.group(1), k -> new Acl());
            boolean lecture = commande.contains("--operation Read");
            boolean ecriture = commande.contains("--operation Write")
                    || commande.contains("--operation All");
            boolean prefixe = commande.contains("--resource-pattern-type prefixed");

            for (String topic : valeursDe(commande, "--topic")) {
                for (String resolu : resoudre(topic, apps)) {
                    if (prefixe) {
                        acl.prefixes.add(resolu);
                    } else if (lecture) {
                        acl.lectures.add(resolu);
                    } else if (ecriture) {
                        acl.ecritures.add(resolu);
                    }
                }
            }
            for (String groupe : valeursDe(commande, "--group")) {
                acl.groupes.addAll(resoudre(groupe, apps));
            }
            for (String tx : valeursDe(commande, "--transactional-id")) {
                acl.transactionnels.add(tx + (prefixe ? " (prefixed)" : ""));
            }
            // $(derives a b c) : les etages de retry et la DLT, que le recoverer derive du topic
            // source. Le script les ecrit par une fonction, donc le test doit la derouler aussi.
            Matcher d = Pattern.compile("\\$\\(derives ([^)]*)\\)").matcher(commande);
            while (d.find()) {
                for (String source : d.group(1).trim().split("\\s+")) {
                    if (source.isBlank()) {
                        continue;
                    }
                    acl.ecritures.add(source + ".retry-1");
                    acl.ecritures.add(source + ".retry-2");
                    acl.ecritures.add(source + ".dlt");
                }
            }
        }
        return parPrincipal;
    }

    /** Fin de la commande : la derniere ligne continuee par une barre oblique inverse. */
    private static int finDeCommande(String bloc) {
        int i = 0;
        String[] lignes = bloc.split("\n", -1);
        for (String ligne : lignes) {
            i += ligne.length() + 1;
            if (!ligne.endsWith("\\")) {
                break;
            }
        }
        return Math.min(i, bloc.length());
    }

    private static List<String> valeursDe(String commande, String option) {
        List<String> valeurs = new ArrayList<>();
        Matcher m = Pattern.compile(Pattern.quote(option) + " \"?([^\"\\s]+)\"?").matcher(commande);
        while (m.find()) {
            valeurs.add(m.group(1));
        }
        return valeurs;
    }

    private static List<String> resoudre(String valeur, List<String> apps) {
        return valeur.equals("$app") ? apps : List.of(valeur);
    }

    // -------------------------------------------------------------------------------------
    // Derivation : le code des services
    // -------------------------------------------------------------------------------------

    /** Les topics que {@code service} consomme, lus dans ses sources et son application.yml. */
    private static Set<String> topicsLus(String service) throws IOException {
        Set<String> lus = new TreeSet<>();
        for (String source : sources(service)) {
            Matcher m = Pattern.compile("topics\\s*=\\s*Topics\\.(\\w+)").matcher(source);
            while (m.find()) {
                lus.add(constante(m.group(1)));
            }
        }
        lus.addAll(destinations(service, "in"));
        lus.addAll(deadLettersDeSonApi(service));
        return lus;
    }

    /**
     * Les DLT qu'un service lit par un consumer construit A L'EXECUTION, et non par un
     * {@code @KafkaListener} : le controleur de rejeu recoit son topic en parametre, avec une DLT
     * pour defaut. Aucune annotation ne le declare, donc la derivation doit le chercher la ou il
     * est — dans le paquet {@code api} du service.
     */
    private static Set<String> deadLettersDeSonApi(String service) throws IOException {
        Set<String> dlt = new TreeSet<>();
        Path api = ObservabilityWiringTest.repositoryRoot().resolve(service)
                .resolve("src/main/java");
        if (!Files.isDirectory(api)) {
            return dlt;
        }
        try (Stream<Path> fichiers = Files.walk(api)) {
            for (Path p : fichiers.filter(f -> f.toString().contains("api")
                    && f.toString().endsWith(".java")).toList()) {
                Matcher m = Pattern.compile("Topics\\.([A-Z][A-Z0-9_]+)")
                        .matcher(sansCommentaires(Files.readString(p, StandardCharsets.UTF_8)));
                while (m.find()) {
                    String topic = constante(m.group(1));
                    if (topic.endsWith(".dlt")) {
                        dlt.add(topic);
                    }
                }
            }
        }
        return dlt;
    }

    /**
     * Les topics que {@code service} publie : ceux que son code nomme, PLUS les etages de retry et
     * la DLT de chaque topic qu'il consomme. Un service sans {@code @KafkaListener} n'a pas de
     * DLT — c'est le cas de Kafka Streams, qui gere ses echecs autrement.
     */
    private static Set<String> topicsEcrits(String service) throws IOException {
        Set<String> ecrits = new TreeSet<>();
        for (String source : sources(service)) {
            Set<String> pourLire = new LinkedHashSet<>();
            Matcher lecture = Pattern.compile("topics\\s*=\\s*Topics\\.(\\w+)").matcher(source);
            while (lecture.find()) {
                pourLire.add(lecture.group(1));
            }
            Matcher tous = Pattern.compile("Topics\\.([A-Z][A-Z0-9_]+)").matcher(source);
            while (tous.find()) {
                if (!pourLire.contains(tous.group(1))) {
                    ecrits.add(constante(tous.group(1)));
                }
            }
        }
        ecrits.addAll(destinations(service, "out"));
        // Un service qui LIT une DLT la rejoue, et un rejeu republie sur le topic d'ORIGINE, lu
        // dans un en-tete du record : aucune constante ne le nomme, donc seule cette regle le
        // derive. Oublier ce droit rendrait l'endpoint de rejeu muet au premier usage.
        for (String dlt : deadLettersDeSonApi(service)) {
            ecrits.add(dlt.substring(0, dlt.length() - ".dlt".length()));
        }
        ecrits.removeAll(deadLettersDeSonApi(service));
        for (String consomme : topicsLus(service)) {
            if (consomme.matches(".*\\.(retry-\\d+|dlt)$") || !aDesListeners(service)) {
                continue;
            }
            ecrits.add(consomme + ".retry-1");
            ecrits.add(consomme + ".retry-2");
            ecrits.add(consomme + ".dlt");
        }
        return ecrits;
    }

    private static boolean aDesListeners(String service) throws IOException {
        for (String source : sources(service)) {
            if (source.contains("@KafkaListener")) {
                return true;
            }
        }
        return false;
    }

    private static Set<String> groupesAttendus(String service) throws IOException {
        Set<String> groupes = new TreeSet<>(applicationIds(service));
        Matcher m = Pattern.compile("group-id:\\s*\\$\\{CONSUMER_GROUP:([^}]+)}")
                .matcher(applicationYml(service));
        if (m.find()) {
            groupes.add(m.group(1).trim());
        }
        return groupes;
    }

    private static Set<String> applicationIds(String service) throws IOException {
        Set<String> ids = new TreeSet<>();
        Matcher m = Pattern.compile("application-id:\\s*(\\S+)").matcher(applicationYml(service));
        while (m.find()) {
            ids.add(m.group(1).trim());
        }
        return ids;
    }

    private static String prefixeTransactionnel(String service) throws IOException {
        Matcher m = Pattern.compile("transaction-id-prefix:\\s*\\$\\{[^:]+:([^}]+)}")
                .matcher(applicationYml(service));
        return m.find() ? m.group(1).trim() : null;
    }

    /** Les destinations d'un binding Spring Cloud Stream, par sens ({@code in} ou {@code out}). */
    private static Set<String> destinations(String service, String sens) throws IOException {
        Set<String> topics = new TreeSet<>();
        boolean dansLeBonSens = false;
        for (String ligne : applicationYml(service).replace("\r\n", "\n").split("\n")) {
            String nu = ligne.trim();
            if (nu.matches("\\w+-(in|out)-\\d:")) {
                dansLeBonSens = nu.contains("-" + sens + "-");
            } else if (dansLeBonSens && nu.startsWith("destination:")) {
                topics.add(nu.substring("destination:".length()).trim());
            }
        }
        return topics;
    }

    /** Les constantes de {@code Topics}, litterales et derivees par concatenation. */
    private static String constante(String nom) throws IOException {
        if (CONSTANTES.isEmpty()) {
            String source = lire("common-events/src/main/java/com/formation/eda/events/Topics.java");
            Matcher litterales = Pattern.compile("String\\s+(\\w+)\\s*=\\s*\"([^\"]+)\"")
                    .matcher(source);
            while (litterales.find()) {
                CONSTANTES.put(litterales.group(1), litterales.group(2));
            }
            Matcher derivees = Pattern.compile("String\\s+(\\w+)\\s*=\\s*(\\w+)\\s*\\+\\s*\"([^\"]+)\"")
                    .matcher(source);
            while (derivees.find()) {
                String base = CONSTANTES.get(derivees.group(2));
                if (base != null) {
                    CONSTANTES.put(derivees.group(1), base + derivees.group(3));
                }
            }
        }
        String valeur = CONSTANTES.get(nom);
        assertThat(valeur).as("Topics.%s est introuvable", nom).isNotNull();
        return valeur;
    }

    private static final Map<String, String> CONSTANTES = new LinkedHashMap<>();

    /** Les sources Java d'un service, commentaires retires. */
    private static List<String> sources(String service) throws IOException {
        Path racine = ObservabilityWiringTest.repositoryRoot().resolve(service)
                .resolve("src/main/java");
        if (!Files.isDirectory(racine)) {
            return List.of();
        }
        try (Stream<Path> fichiers = Files.walk(racine)) {
            List<Path> java = fichiers.filter(p -> p.toString().endsWith(".java")).toList();
            List<String> contenus = new ArrayList<>();
            for (Path p : java) {
                contenus.add(sansCommentaires(Files.readString(p, StandardCharsets.UTF_8)));
            }
            return contenus;
        }
    }

    /**
     * WHY : un {@code Topics.X} cite dans un javadoc deviendrait un droit d'ecriture. La moitie
     * des classes de ce depot explique le topic qu'elle ne touche pas.
     */
    private static String sansCommentaires(String source) {
        String sansBlocs = source.replaceAll("(?s)/\\*.*?\\*/", "");
        StringBuilder sb = new StringBuilder();
        for (String ligne : sansBlocs.split("\n", -1)) {
            if (!ligne.trim().startsWith("//")) {
                sb.append(ligne).append('\n');
            }
        }
        return sb.toString();
    }

    private static String applicationYml(String service) throws IOException {
        return lire(service + "/src/main/resources/application.yml");
    }

    private static String lire(String chemin) throws IOException {
        return Files.readString(ObservabilityWiringTest.repositoryRoot().resolve(chemin),
                StandardCharsets.UTF_8);
    }

    /**
     * La valeur d'une clef, la clef devant commencer la ligne. WHY : chercher la chaine dans tout
     * le fichier se fait satisfaire par un commentaire ou par une ligne voisine — trois fois paye
     * dans ce depot (P11-T3, P11-T4, P11-T6).
     */
    private static String ligneDe(String properties, String cle) {
        for (String ligne : properties.replace("\r\n", "\n").split("\n")) {
            if (ligne.startsWith(cle + "=")) {
                return ligne.substring(cle.length() + 1).trim();
            }
        }
        return null;
    }

    /** Les droits d'un principal, tels que le script les declare. */
    private static final class Acl {
        private final Set<String> lectures = new TreeSet<>();
        private final Set<String> ecritures = new TreeSet<>();
        private final Set<String> groupes = new TreeSet<>();
        private final Set<String> prefixes = new TreeSet<>();
        private final Set<String> transactionnels = new TreeSet<>();
    }
}
