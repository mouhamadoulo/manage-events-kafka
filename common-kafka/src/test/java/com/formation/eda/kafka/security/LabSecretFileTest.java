package com.formation.eda.kafka.security;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Le secret de laboratoire tire par poste (P12-T9, apres revue de securite).
 */
@DisplayName("secret de laboratoire tire par poste")
class LabSecretFileTest {

    @Test
    @DisplayName("tire une cle qui tient la longueur minimale de HS256")
    void itGeneratesAKeyLongEnoughForHs256(@TempDir Path dossier) {
        // 256 bits, sinon Nimbus refuse de construire le decodeur — et l'echec arriverait au
        // DEMARRAGE du service, pas ici. C'est l'assertion que portait la constante du code source
        // avant qu'elle ne disparaisse ; elle a suivi la cle.
        String secret = new LabSecretFile(dossier.resolve("jwt-secret")).readOrCreate();

        assertThat(secret.getBytes(StandardCharsets.UTF_8).length).isGreaterThanOrEqualTo(32);
    }

    @Test
    @DisplayName("deux appels rendent la MEME cle, sinon les jetons deja frappes tomberaient")
    void itIsStableAcrossCalls(@TempDir Path dossier) {
        LabSecretFile fichier = new LabSecretFile(dossier.resolve("jwt-secret"));

        assertThat(fichier.readOrCreate()).isEqualTo(fichier.readOrCreate());
    }

    @Test
    @DisplayName("deux postes tirent des cles DIFFERENTES")
    void twoMachinesGetDifferentKeys(@TempDir Path un, @TempDir Path deux) {
        // Le coeur du remede : c'est parce que la cle n'est pas la meme partout qu'avoir lu le
        // depot ne permet plus de signer un jeton admin pour le poste de quelqu'un d'autre.
        assertThat(new LabSecretFile(un.resolve("jwt-secret")).readOrCreate())
                .isNotEqualTo(new LabSecretFile(deux.resolve("jwt-secret")).readOrCreate());
    }

    @Test
    @DisplayName("aucune cle publiee dans le depot n'est acceptee")
    void theOldPublishedKeyIsGone() throws IOException {
        // Garde-fou de non-retour, derive des FICHIERS et non d'une declaration : l'ancienne
        // constante a vecu dans CINQ endroits a la fois — la configuration, deux tests, le script
        // PowerShell et un javadoc. Une chaine recopiee cinq fois revient par le site qu'on oublie,
        // et un test qui ne regarderait que la classe corrigee ne le verrait pas.
        //
        // Et l'aiguille ne doit exister nulle part en UN SEUL morceau, commentaires compris : la
        // premiere version de ce test citait la chaine dans cette note meme, donc il s'est signale
        // lui-meme — piege de P11-T3 et P11-T4, dans son sens inoffensif. Le reflexe serait de
        // retirer les commentaires avant d'asserter ; ce serait un angle mort (un « // » dans une
        // chaine couperait la ligne) la ou ce garde-fou ne doit en avoir aucun. On concatene.
        //
        // CE QUE CETTE SONDE NE PEUT PAS VOIR, et il faut le savoir plutot que de s'y fier : une
        // reintroduction elle aussi CONCATENEE. Mesure : le sabotage qui reecrit la cle en
        // « "labo-eda-jwt" + ... » passe au vert, celui qui la reecrit en litteral nu est attrape.
        // C'est structurel a toute sonde textuelle, et c'est acceptable ici parce que les deux
        // formes n'ont pas le meme auteur : un retour ACCIDENTEL s'ecrit en litteral (les deux
        // premiers declenchements de ce test, sur des javadoc, le prouvent), un retour concatene
        // est une dissimulation deliberee, contre laquelle aucun test du depot ne protege.
        Path racine = repositoryRoot();
        List<Path> sources;
        try (var chemins = Files.walk(racine)) {
            sources = chemins
                    .filter(Files::isRegularFile)
                    .filter(p -> !p.toString().contains(java.io.File.separator + "target"
                            + java.io.File.separator))
                    .filter(p -> !p.toString().contains(java.io.File.separator + ".git"
                            + java.io.File.separator))
                    .filter(p -> {
                        String nom = p.getFileName().toString();
                        return nom.endsWith(".java") || nom.endsWith(".ps1") || nom.endsWith(".sh")
                                || nom.endsWith(".yml");
                    })
                    .collect(Collectors.toList());
        }

        // Concatene, sinon ce test se signale lui-meme — le piege du garde-fou satisfait par son
        // propre texte, paye en P11-T3 et P11-T4.
        String interdit = "labo-eda-jwt-secret" + "-a-remplacer-32o+";
        for (Path source : sources) {
            assertThat(Files.readString(source, StandardCharsets.UTF_8))
                    .as("%s porte encore la cle publiee", racine.relativize(source))
                    .doesNotContain(interdit);
        }
        assertThat(sources).as("la sonde doit voir des fichiers").hasSizeGreaterThan(100);
    }

    @Test
    @DisplayName("un fichier present mais VIDE est refuse, pas remplace en silence")
    void anEmptyFileIsRefused(@TempDir Path dossier) throws IOException {
        // Meme raisonnement que pour la propriete declaree a vide : remplacer ferait diverger ce
        // service de ceux qui avaient deja lu l'ancienne cle, donc des 401 sans cause nommee.
        Path fichier = dossier.resolve("jwt-secret");
        Files.writeString(fichier, "   ", StandardCharsets.UTF_8);

        assertThatThrownBy(() -> new LabSecretFile(fichier).readOrCreate())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("VIDE");
    }

    @Test
    @DisplayName("une cle trop courte est refusee ici plutot qu'au demarrage du service")
    void aTooShortKeyIsRefused(@TempDir Path dossier) throws IOException {
        Path fichier = dossier.resolve("jwt-secret");
        Files.writeString(fichier, "trop-court", StandardCharsets.UTF_8);

        assertThatThrownBy(() -> new LabSecretFile(fichier).readOrCreate())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("32 octets");
    }

    @Test
    @DisplayName("huit lecteurs concurrents obtiennent tous la MEME cle")
    void concurrentReadersAllGetTheSameKey(@TempDir Path dossier) throws Exception {
        // Les six services demarrent souvent ensemble. Deux qui ecriraient chacun leur cle au meme
        // endroit laisseraient un jeton frappe pour l'un rejete par l'autre, en 401, sans que rien
        // ne nomme la cause. Le deplacement sans REPLACE_EXISTING donne au perdant la seule
        // conduite juste : relire la cle du gagnant.
        Path fichier = dossier.resolve("jwt-secret");
        List<Callable<String>> travaux = IntStream.range(0, 8)
                .<Callable<String>>mapToObj(i -> () -> new LabSecretFile(fichier).readOrCreate())
                .toList();

        try (ExecutorService pool = Executors.newFixedThreadPool(8)) {
            Set<String> obtenus = pool.invokeAll(travaux).stream()
                    .map(LabSecretFileTest::valeur)
                    .collect(Collectors.toSet());

            assertThat(obtenus).as("une seule cle pour huit lecteurs").hasSize(1);
        }
    }

    @Test
    @DisplayName("l'emplacement par defaut est dans le depot, et ignore par git")
    void theDefaultLocationIsGitIgnored() throws IOException {
        LabSecretFile defaut = LabSecretFile.atDefaultLocation();
        Path racine = repositoryRoot();

        assertThat(defaut.path()).isEqualTo(racine.resolve("infra").resolve("secure")
                .resolve("jwt-secret"));
        // Sans cette seconde moitie, le remede serait pire que le mal : une cle tiree par poste
        // mais COMMITEE serait publiee au premier push, et avec la confiance en plus.
        assertThat(Files.readString(racine.resolve(".gitignore"), StandardCharsets.UTF_8))
                .contains("infra/secure/jwt-secret");
    }

    @Test
    @DisplayName("les blancs de bordure sont nettoyes, sinon les deux lecteurs divergeraient")
    void surroundingWhitespaceIsStripped(@TempDir Path dossier) throws IOException {
        // Le lecteur PowerShell fait .Trim() et celui-ci fait .strip() : c'est ce qui les accorde.
        // Un editeur qui ajoute un saut de ligne final suffirait a les desaccorder si un seul des
        // deux nettoyait, et le symptome serait un 401 sur un jeton frappe a l'instant, sans que
        // rien ne nomme un espace. L'ecriture, elle, ne pose deliberement aucun saut de ligne.
        Path fichier = dossier.resolve("jwt-secret");
        String cle = "cle-de-test-assez-longue-pour-hs256-0123";
        Files.writeString(fichier, "  " + cle + "\r\n", StandardCharsets.UTF_8);

        assertThat(new LabSecretFile(fichier).readOrCreate()).isEqualTo(cle);
    }

    @Test
    @DisplayName("et rien n'est ecrit avec un saut de ligne final")
    void nothingIsWrittenWithATrailingNewline(@TempDir Path dossier) throws IOException {
        Path fichier = dossier.resolve("jwt-secret");
        String secret = new LabSecretFile(fichier).readOrCreate();

        assertThat(Files.readString(fichier, StandardCharsets.UTF_8)).isEqualTo(secret);
    }

    @Test
    @DisplayName("un ancetre qui porte un .git mais PAS ce projet est ignore")
    void aForeignGitAncestorIsNotMistakenForTheRepository(@TempDir Path faux) throws IOException {
        // Revue de securite du 2027-01-01. Le cas n'est pas theorique : beaucoup versionnent leur
        // repertoire personnel pour leurs fichiers de configuration, et une remontee qui se
        // contente d'un .git y tomberait des qu'on lance depuis un dossier hors du depot. Le
        // secret irait alors dans un AUTRE fichier, deux services signeraient avec deux cles, et
        // le symptome serait un 401 sur un jeton frappe a l'instant, sans que rien ne nomme le
        // chemin — la panne la plus couteuse a diagnostiquer de toute cette tache.
        Files.createDirectories(faux.resolve(".git"));
        Files.writeString(faux.resolve("pom.xml"),
                "<project><artifactId>tout-autre-chose</artifactId></project>",
                StandardCharsets.UTF_8);
        Path dessous = Files.createDirectories(faux.resolve("un").resolve("sous").resolve("dossier"));

        assertThat(LabSecretFile.resolveRoot(dessous)).isNull();
    }

    @Test
    @DisplayName("la racine de CE projet est reconnue, .git et marqueur reunis")
    void theRealRepositoryRootIsFound(@TempDir Path faux) throws IOException {
        // Le pendant du precedent : sans lui, une resolution qui ne trouverait JAMAIS rien
        // passerait — et le secret irait en silence dans le profil de l'utilisateur, donc ailleurs
        // que la ou mint-token.ps1 le cherche.
        Files.createDirectories(faux.resolve(".git"));
        Files.writeString(faux.resolve("pom.xml"),
                "<project>" + LabSecretFile.MARQUEUR + "</project>", StandardCharsets.UTF_8);
        Path dessous = Files.createDirectories(faux.resolve("common-kafka"));

        assertThat(LabSecretFile.resolveRoot(dessous)).isEqualTo(faux);
    }

    @Test
    @DisplayName("le marqueur designe bien le pom racine de ce depot")
    void theMarkerMatchesTheRealRootPom() throws IOException {
        // Sinon les deux tests ci-dessus seraient vrais d'un marqueur imaginaire, et la resolution
        // reelle se rabattrait sur le profil de l'utilisateur sans que rien ne le dise.
        assertThat(Files.readString(repositoryRoot().resolve("pom.xml"), StandardCharsets.UTF_8))
                .contains(LabSecretFile.MARQUEUR);
    }

    private static String valeur(Future<String> f) {
        try {
            return f.get();
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private static Path repositoryRoot() {
        Path p = Path.of("").toAbsolutePath();
        while (p != null && !Files.isDirectory(p.resolve(".git"))) {
            p = p.getParent();
        }
        if (p == null) {
            throw new IllegalStateException("racine du depot introuvable");
        }
        return p;
    }
}
