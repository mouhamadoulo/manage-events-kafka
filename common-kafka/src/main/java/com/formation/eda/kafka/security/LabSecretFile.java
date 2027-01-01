package com.formation.eda.kafka.security;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.attribute.PosixFilePermission;
import java.security.SecureRandom;
import java.util.Base64;
import java.util.Set;

/**
 * Le secret de signature du laboratoire, tire au hasard <b>par poste</b> et garde dans un fichier
 * ignore par git.
 *
 * <p><b>WHY</b> : jusqu'au 2027-01-01 ce secret etait une constante du code source, donc quiconque
 * avait lu le depot pouvait signer un jeton {@code admin} pour n'importe quel poste.
 * {@code LabSecretFileTest} interdit desormais cette chaine dans tout le depot, et le javadoc ne la
 * cite pas : un garde-fou qui s'excepterait pour laisser passer sa propre documentation aurait
 * besoin d'un analyseur de commentaires, donc d'un angle mort la ou il doit n'en avoir aucun. Le garde-fou du bind loopback limitait les degats
 * sans supprimer la cause, et la revue de securite l'a signale deux fois. Ici la cause disparait :
 * aucune cle de signature valide n'est publiee, et le laboratoire demarre quand meme sans une seule
 * variable d'environnement — ce que chaque commande de CLAUDE.md §3 suppose.
 *
 * <p>Ce n'est pas pour autant un secret de production : il vit en clair sur le disque, il est
 * partage par les six services, et rien ne le fait tourner. D'ou le maintien du garde-fou du bind,
 * et de l'avertissement au demarrage.
 *
 * <p><b>Ce que ce fichier n'est pas</b> : un cache. Le supprimer invalide tous les jetons deja
 * frappes, ce qui est exactement ce qu'on veut d'une rotation faite a la main.
 */
public final class LabSecretFile {

    private static final Logger log = LoggerFactory.getLogger(LabSecretFile.class);

    /** 32 octets : le plancher de HS256, que Nimbus refuse d'abaisser. */
    private static final int OCTETS = 32;

    static final String NOM = "jwt-secret";

    /** Ce qui distingue la racine de CE projet d'un ancetre qui porterait un {@code .git}. */
    static final String MARQUEUR = "<artifactId>manage-events-kafka</artifactId>";

    private final Path fichier;

    public LabSecretFile(Path fichier) {
        this.fichier = fichier;
    }

    /**
     * {@code <racine du depot>/infra/secure/jwt-secret}, a cote des certificats du profil securise,
     * qui sont ignores par git pour la meme raison.
     *
     * <p>La racine est trouvee en REMONTANT depuis le repertoire courant jusqu'a un {@code .git},
     * et non en supposant un chemin : {@code spring-boot:run} place le repertoire courant dans le
     * MODULE ({@code ${project.basedir}}), un test d'integration ailleurs encore, et un jeton frappe
     * par {@code mint-token.ps1} doit tomber sur le meme fichier que le service. Hors d'un depot —
     * un jar deploye — on se rabat sur le profil de l'utilisateur, ce qui reste un secret par poste.
     */
    public static LabSecretFile atDefaultLocation() {
        Path racine = resolveRoot(Paths.get("").toAbsolutePath());
        if (racine != null) {
            return new LabSecretFile(racine.resolve("infra").resolve("secure").resolve(NOM));
        }
        return new LabSecretFile(Paths.get(System.getProperty("user.home"))
                .resolve(".manage-events-kafka").resolve(NOM));
    }

    /**
     * La racine de CE depot au-dessus de {@code depart}, ou {@code null}.
     *
     * <p><b>WHY un marqueur propre au projet et non le seul {@code .git}</b> (revue de securite du
     * 2027-01-01) : un {@code .git} peut exister chez un ANCETRE quelconque — le cas le plus
     * courant etant un repertoire personnel lui-meme versionne, ce que beaucoup font pour leurs
     * fichiers de configuration. Lance depuis un dossier hors du depot, la remontee tomberait alors
     * sur cet ancetre et irait lire ou ecrire un AUTRE fichier de secret ; deux services partis de
     * deux endroits differents signeraient avec deux cles, et le symptome serait un 401 sur un
     * jeton frappe a l'instant, sans que rien ne nomme le chemin. Le marqueur retenu est le
     * {@code pom.xml} racine de ce projet, que l'ancetre fortuit n'a aucune raison de porter.
     */
    static Path resolveRoot(Path depart) {
        Path racine = depart;
        while (racine != null) {
            if (Files.isDirectory(racine.resolve(".git")) && isProjectRoot(racine)) {
                return racine;
            }
            racine = racine.getParent();
        }
        return null;
    }

    private static boolean isProjectRoot(Path candidat) {
        Path pom = candidat.resolve("pom.xml");
        if (!Files.isRegularFile(pom)) {
            return false;
        }
        try {
            return Files.readString(pom, StandardCharsets.UTF_8).contains(MARQUEUR);
        } catch (IOException illisible) {
            return false;
        }
    }

    public Path path() {
        return fichier;
    }

    /**
     * Le secret, cree au premier appel et relu ensuite.
     *
     * <p><b>WHY le deplacement sans REPLACE_EXISTING</b> : les six services demarrent souvent
     * ensemble, et deux qui generent chacun leur cle pour l'ecrire au meme endroit se retrouveraient
     * avec des secrets differents — un jeton frappe pour l'un serait rejete par l'autre, en 401,
     * sans que rien ne nomme la cause. Le deplacement atomique qui ECHOUE sur un fichier existant
     * donne au perdant la seule conduite juste : relire la cle du gagnant. C'est la forme du
     * {@code on conflict do nothing} suivi d'une relecture, dont P7-T6 a mesure qu'elle est fiable
     * par construction — quand on arrive a la relecture, plus aucune ecriture n'est en vol.
     */
    public String readOrCreate() {
        try {
            String existant = lire();
            if (existant != null) {
                return existant;
            }

            Files.createDirectories(fichier.getParent());
            byte[] tire = new byte[OCTETS];
            new SecureRandom().nextBytes(tire);
            String secret = Base64.getUrlEncoder().withoutPadding().encodeToString(tire);

            Path temporaire = Files.createTempFile(fichier.getParent(), NOM, ".tmp");
            // WHY pas de saut de ligne : la cle est le CONTENU du fichier. Un « \n » final ferait
            // diverger un lecteur qui nettoie d'un lecteur qui ne nettoie pas, donc deux secrets
            // differents pour un meme fichier. Les deux lecteurs nettoient, et personne n'ecrit.
            Files.writeString(temporaire, secret, StandardCharsets.UTF_8);
            restreindre(temporaire);

            try {
                Files.move(temporaire, fichier);
                log.info("secret JWT de laboratoire tire au hasard et ecrit dans {} — "
                        + "le supprimer invalide les jetons deja frappes", fichier);
                return secret;
            } catch (FileAlreadyExistsException course) {
                Files.deleteIfExists(temporaire);
                String gagnant = lire();
                if (gagnant == null) {
                    throw new IllegalStateException(
                            "course perdue sur " + fichier + ", et le fichier du gagnant est "
                                    + "illisible ou vide", course);
                }
                return gagnant;
            }
        } catch (IOException e) {
            throw new UncheckedIOException("secret JWT de laboratoire illisible : " + fichier, e);
        }
    }

    private String lire() throws IOException {
        if (!Files.isRegularFile(fichier)) {
            return null;
        }
        String contenu = Files.readString(fichier, StandardCharsets.UTF_8).strip();
        if (contenu.isEmpty()) {
            // Meme raisonnement que pour la propriete declaree a vide : un fichier present et vide
            // n'est pas « pas de secret », c'est un secret perdu. Le remplacer en silence ferait
            // diverger ce service de ceux qui avaient lu l'ancien.
            throw new IllegalStateException(
                    fichier + " existe mais est VIDE. Ce n'est pas l'absence d'un secret, c'est un "
                            + "secret perdu : les jetons deja frappes ne vaudront plus rien. "
                            + "Supprimer le fichier pour en tirer un neuf, en connaissance de cause.");
        }
        if (contenu.getBytes(StandardCharsets.UTF_8).length < OCTETS) {
            throw new IllegalStateException(
                    fichier + " porte une cle de moins de " + OCTETS + " octets, que HS256 refuse.");
        }
        return contenu;
    }

    /**
     * Restreint le fichier a son proprietaire, et le DIT quand elle n'y arrive pas.
     *
     * <p>Sans POSIX — donc sur Windows, ou ce depot vit — le fichier herite des droits de son
     * dossier. Dans un profil utilisateur c'est deja restreint ; sur un partage reseau ou a la
     * racine d'un disque, pas forcement, et rien ne l'indiquait : le message etait en DEBUG, que
     * personne ne lit (revue de securite du 2027-01-01). Il est en WARN, une fois au demarrage.
     *
     * <p><b>Pourquoi pas une ACL Windows</b> : {@code AclFileAttributeView} permettrait de poser
     * des droits proprietaire seul, mais une ACL a moitie juste — mauvais principal, heritage mal
     * coupe — se lit exactement comme une bonne, et pourrait rendre le fichier illisible pour les
     * services eux-memes. Un avertissement exact vaut mieux qu'une protection approximative que
     * personne ne verifie ; la question est posee, pas tranchee a tort.
     */
    private static void restreindre(Path p) {
        try {
            Files.setPosixFilePermissions(p, Set.of(PosixFilePermission.OWNER_READ,
                    PosixFilePermission.OWNER_WRITE));
        } catch (IOException | UnsupportedOperationException sansPosix) {
            log.warn("droits proprietaire-seul NON applicables sur {} ({}) : le secret herite des "
                    + "droits de son dossier. Sur un profil utilisateur c'est restreint, sur un "
                    + "partage reseau non — verifier si ce poste n'est pas pour vous seul.",
                    p, sansPosix.getClass().getSimpleName());
        }
    }
}
