package com.formation.eda.kafka.security;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.oauth2.jose.jws.MacAlgorithm;
import org.springframework.security.oauth2.jwt.JwtDecoder;
import org.springframework.security.oauth2.jwt.NimbusJwtDecoder;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationConverter;
import org.springframework.security.oauth2.server.resource.authentication.JwtGrantedAuthoritiesConverter;
import org.springframework.security.web.SecurityFilterChain;

import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;

/**
 * Authentification de l'API HTTP (P12-T8).
 *
 * <p>Jusqu'ici aucun endpoint de ce depot n'etait authentifie, et la seule protection etait le
 * bind loopback de CLAUDE.md §1 — dont P11-T2 a mesure qu'il <b>ne protege pas d'un conteneur</b>
 * sur Docker Desktop : {@code host.docker.internal} atteint un service lie a {@code 127.0.0.1}.
 * Tout ce qui tourne dans Docker sur ce poste pouvait donc passer une commande au nom de
 * n'importe qui, et rejouer n'importe quel message de la DLT dans un topic metier.
 *
 * <h2>Pourquoi un jeton, et pas un mot de passe</h2>
 *
 * <p>Le defaut que cette tache corrige n'est pas « il manque un mot de passe » : c'est que
 * <b>le corps de la requete affirmait l'identite</b>. Un jeton signe deplace cette affirmation
 * dans un champ que le client ne peut pas forger sans la cle. Le {@code customerId} d'une
 * commande est desormais le <b>sujet</b> du jeton, et le corps n'a plus de champ pour le dire.
 *
 * <h2>Pourquoi HS256 et un secret partage</h2>
 *
 * <p>Un laboratoire n'a pas de serveur d'autorisation. HS256 permet de signer et de verifier avec
 * le meme secret, donc de fabriquer un jeton depuis un script
 * ({@code infra/secure/mint-token.ps1}) sans monter d'infrastructure. Le prix est explicite :
 * <b>qui peut verifier peut signer</b>, donc ce secret est une cle d'administration, pas une cle
 * publique. En production on attend un {@code jwk-set-uri} et des signatures asymetriques, ou le
 * service ne detient que de quoi verifier.
 *
 * <h2>Pourquoi CSRF est desactive, et ce que cela ne dit pas</h2>
 *
 * <p>La protection CSRF existe parce qu'un navigateur joint <b>automatiquement</b> les cookies
 * d'un site a une requete declenchee par un autre. Un jeton porte dans l'en-tete
 * {@code Authorization} n'est jamais joint automatiquement : il n'y a donc rien a contrefaire
 * ici, et la session est sans etat. Cela ne regle <b>pas</b> P12-T9, qui porte sur les endpoints
 * d'ecriture des services ou cette configuration n'est pas encore active.
 */
@Configuration
public class ApiSecurityConfiguration {

    private static final Logger log = LoggerFactory.getLogger(ApiSecurityConfiguration.class);

    /**
     * La propriete qui remplace le secret de laboratoire.
     *
     * <p>Publique, et ce n'en est pas une par negligence : un NOM de propriete n'est pas un secret,
     * et c'est la portee paquet qui avait fait recopier le secret lui-meme dans {@code saga-e2e}
     * (« la vraie raison est la visibilite »). Une chaine qu'on ne peut pas importer se retrouve
     * ecrite deux fois, et deux declarations paralleles finissent par diverger.
     */
    public static final String SECRET_PROPERTY = "eda.security.jwt.secret";

    /**
     * L'opt-in EXPLICITE au secret de laboratoire (P12-T9).
     *
     * <p>WHY cette propriete alors que le bind loopback gardait deja la porte : parce que le
     * garde-fou <b>deduisait</b> une intention d'un reglage voisin. « Le service ecoute sur
     * 127.0.0.1 » ne veut pas dire « j'accepte de signer avec une cle publiee dans un depot
     * git » ; cela veut dire ce que cela dit, et rien de plus. Un controle qui infere est
     * exactement ce que ce depot demonte ailleurs — la constante {@code LISTENED_STAGES} de la
     * phase 7 deduisait la couverture d'un <b>nombre</b>, et se laissait contredire par les faits.
     *
     * <p>Desormais il faut DEUX conditions, et la premiere est une ligne que quelqu'un a ecrite :
     * cette propriete a {@code true} dans l'{@code application.yml} du service, plus le bind
     * loopback. Sans elle, un service sans secret configure <b>ne demarre pas</b> — ce qui est le
     * comportement recherche le jour ou ce depot sert de base a autre chose qu'un labo. La
     * supprimer est un geste visible dans un diff ; l'absence d'une valeur par defaut ne l'etait
     * pas.
     */
    static final String ALLOW_LAB_SECRET_PROPERTY = "eda.security.jwt.allow-lab-secret";

    /**
     * La variable d'environnement qui alimente {@link #SECRET_PROPERTY}, <b>derivee</b> de lui.
     *
     * <p>WHY la deriver plutot que l'ecrire : la liaison relachee de Spring mappe
     * {@code EDA_SECURITY_JWT_SECRET} sur {@code eda.security.jwt.secret}, majuscules et points
     * vers soulignes. La premiere redaction annoncait {@code EDA_JWT_SECRET} — qui se lie a
     * {@code eda.jwt.secret}, une clef que <b>personne ne lit</b>. L'effet n'etait pas « la
     * variable est ignoree » mais bien pire : {@code mint-token.ps1} la lisait, lui, donc un
     * operateur qui la posait signait avec le nouveau secret pendant que le service verifiait
     * toujours avec l'ancien — <b>tous les jetons en 401</b>, et le service continuant d'annoncer
     * que le secret de laboratoire est en place. Deux declarations paralleles d'un meme nom, le
     * defaut que ce depot paye depuis les scripts de topics. Derivee, la divergence est
     * impossible.
     */
    static final String SECRET_ENV_VAR = SECRET_PROPERTY.toUpperCase(java.util.Locale.ROOT)
            .replace('.', '_');

    /** Le role que {@code /admin/**} exige. Prefixe {@code ROLE_} ajoute par Spring Security. */
    static final String ADMIN_ROLE = "admin";

    /**
     * Les seules routes ouvertes, et chacune pour une raison nommee.
     *
     * <p>{@code /actuator/health} et ses sondes : un orchestrateur n'a pas de jeton, et une sonde
     * de vivacite qui repondrait 401 ferait redemarrer le conteneur en boucle. {@code prometheus}
     * : le collecteur de P11-T2 scrute sans jeton — c'est un choix, pas un oubli, et il expose
     * des noms de topics et des volumetries a qui atteint le port.
     */
    static final String[] OPEN_ROUTES = {
            "/actuator/health", "/actuator/health/**", "/actuator/prometheus"
    };

    /**
     * Les routes reservees au role {@code admin}.
     *
     * <p>{@code /admin/**} va de soi. Les deux autres moins, et c'est pour cela qu'elles etaient
     * restees derriere un simple {@code authenticated()} : {@code /lab/**} ecrit des evenements
     * <b>arbitraires</b> dans les topics metier — c'est l'instrument de mesure du depot, donc ce
     * qui peut falsifier ses preuves — et {@code /stats/reset} efface des compteurs que l'on lit
     * ensuite comme des faits. Ni l'une ni l'autre n'est une action de client.
     *
     * <p>{@code /stores/**} (P12-T9) est la lecture des state stores d'{@code analytics-service} :
     * stock par SKU, chiffre d'affaires par fenetre, rafales de commandes <b>par client</b>. C'est
     * une lecture, donc la tentation est de la laisser a tout porteur de jeton — et ce serait
     * refaire l'IDOR de {@code GET /orders/{id}} en plus large, puisque ces agregats portent sur
     * les commandes de TOUS les clients. Un agregat n'est pas moins sensible que ses termes.
     *
     * <p>L'objection est juste et ne change rien : le secret etant dans le depot, quiconque peut
     * se frapper un jeton client peut s'en frapper un admin. Mais c'est exactement le raisonnement
     * qu'on a refuse cote broker en P12-T5 — laisser {@code allow.everyone.if.no.acl.found} a
     * {@code true} parce que « de toute facon c'est un labo ». Le role exprime QUI devrait pouvoir
     * appeler ; la force du secret est une question separee.
     */
    static final String[] OPERATOR_ROUTES =
            {"/admin/**", "/lab/**", "/stats/**", "/stores/**"};

    @Bean
    SecurityFilterChain apiSecurityFilterChain(HttpSecurity http,
                                               JwtAuthenticationConverter converter)
            throws Exception {
        return http
                .authorizeHttpRequests(routes -> routes
                        .requestMatchers(OPEN_ROUTES).permitAll()
                        // WHY /admin/** avant anyRequest : l'ordre des regles est celui de
                        // l'evaluation, et la premiere qui correspond gagne. Poser
                        // anyRequest().authenticated() en premier rendrait la regle admin
                        // inatteignable — sans erreur, et tout aurait l'air protege.
                        .requestMatchers(OPERATOR_ROUTES).hasRole(ADMIN_ROLE)
                        // Refus par defaut. C'est ce qui fait qu'un endpoint ajoute demain est
                        // couvert sans qu'on y pense : l'inverse, une liste d'endpoints proteges,
                        // laisse passer tout ce qu'on oublie d'y mettre — exactement le defaut
                        // d'`allow.everyone.if.no.acl.found` cote broker (P12-T5).
                        .anyRequest().authenticated())
                .csrf(csrf -> csrf.disable())
                .sessionManagement(session -> session
                        .sessionCreationPolicy(SessionCreationPolicy.STATELESS))
                .oauth2ResourceServer(oauth2 -> oauth2
                        .jwt(jwt -> jwt.jwtAuthenticationConverter(converter)))
                .build();
    }

    /**
     * Les roles sont lus dans la revendication {@code roles}.
     *
     * <p>WHY pas le defaut : le convertisseur par defaut lit {@code scope} / {@code scp} et
     * prefixe {@code SCOPE_}. Un {@code hasRole("admin")} cherche alors {@code ROLE_admin} et ne
     * trouve jamais rien — la regle est correcte, le jeton est correct, et l'appel est refuse en
     * 403 sans que rien ne designe le convertisseur.
     */
    @Bean
    JwtAuthenticationConverter jwtAuthenticationConverter() {
        JwtGrantedAuthoritiesConverter authorities = new JwtGrantedAuthoritiesConverter();
        authorities.setAuthoritiesClaimName("roles");
        authorities.setAuthorityPrefix("ROLE_");

        JwtAuthenticationConverter converter = new JwtAuthenticationConverter();
        converter.setJwtGrantedAuthoritiesConverter(authorities);
        return converter;
    }

    /**
     * Decodeur HS256.
     *
     * <p>Le garde-fou n'est pas decoratif, meme depuis que le secret de laboratoire est
     * {@linkplain LabSecretFile tire au hasard par poste} plutot qu'ecrit dans le code : il vit en
     * clair sur le disque, les six services le partagent et rien ne le renouvelle. Tant que le
     * service n'ecoute que sur le loopback, c'est la meme surface que celle qu'on avait deja. Des
     * que {@code server.address} s'en ecarte, le service refuse de demarrer plutot que d'exposer
     * une authentification que personne n'a vraiment configuree.
     */
    @Bean
    LabSecretFile labSecretFile() {
        return LabSecretFile.atDefaultLocation();
    }

    @Bean
    JwtDecoder jwtDecoder(@Value("${" + SECRET_PROPERTY + ":}") String configured,
                          @Value("${" + ALLOW_LAB_SECRET_PROPERTY + ":false}") boolean allowLab,
                          Environment environment,
                          LabSecretFile labSecret) {
        // Pas de valeur par defaut dans le @Value : une cle utilisable qui arrive toute seule est
        // une cle que personne n'a choisie. Absente, soit l'opt-in est declare, soit on s'arrete.
        String secret = configured;
        boolean duLaboratoire = false;

        // WHY distinguer « absente » de « declaree et vide » : le @Value rend la meme chaine vide
        // dans les deux cas, mais les deux situations n'ont rien a voir. Une propriete ABSENTE
        // veut dire que personne n'a encore configure ce service. Une propriete PRESENTE et vide
        // veut dire que quelqu'un a voulu poser un secret et que sa valeur s'est perdue en route —
        // substitution de variable non resolue, secret monte vide par l'orchestrateur, ligne
        // `EDA_SECURITY_JWT_SECRET=` sans rien derriere. Retomber alors sur la cle du depot est un
        // fail-open sur le chemin meme de celui qui croyait avoir configure : c'est la famille du
        // nom de variable faux (§5), ou l'operateur pose quelque chose et rien ne se produit.
        // `containsProperty` voit la liaison relachee, donc la variable d'environnement aussi.
        if ((secret == null || secret.isBlank()) && environment.containsProperty(SECRET_PROPERTY)) {
            throw new IllegalStateException(
                    SECRET_PROPERTY + " est DECLARE mais vide. Ce n'est pas « pas de secret » : "
                            + "c'est un secret qui s'est perdu en route. Le service refuse de "
                            + "retomber sur le secret de laboratoire du poste, qui ferait "
                            + "accepter d'autres jetons que les siens — verifier la valeur de "
                            + SECRET_ENV_VAR + ", ou retirer la cle pour assumer le laboratoire.");
        }

        if (secret == null || secret.isBlank()) {
            if (!allowLab) {
                throw new IllegalStateException(
                        "aucun secret JWT configure : poser " + SECRET_ENV_VAR + ", ou declarer "
                                + "explicitement " + ALLOW_LAB_SECRET_PROPERTY + ": true pour "
                                + "accepter la cle de laboratoire publiee dans le depot");
            }
            // Tire au hasard par poste depuis le 2027-01-01, et non plus une constante du code
            // source : plus rien de publie dans ce depot n'est une cle de signature valide.
            secret = labSecret.readOrCreate();
            duLaboratoire = true;
        }

        if (duLaboratoire) {
            String address = environment.getProperty("server.address", "");
            if (!isLoopback(address)) {
                throw new IllegalStateException(
                        "le secret JWT de laboratoire est encore en place alors que le service "
                                + "ecoute sur « " + address + " » : poser "
                                + SECRET_ENV_VAR + ", ou revenir a server.address=127.0.0.1 "
                                + "(CLAUDE.md §1). L'opt-in " + ALLOW_LAB_SECRET_PROPERTY
                                + " ne couvre QUE le loopback : il dit qu'on accepte une cle "
                                + "publique, pas qu'on accepte de l'exposer.");
            }
            log.warn("secret JWT de LABORATOIRE en place, tire au hasard dans {} : il n'est pas "
                    + "publie, mais il est en clair sur le disque, partage par les six services et "
                    + "jamais renouvele. Acceptable uniquement lie au loopback.", labSecret.path());
        }

        SecretKeySpec key = new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8),
                "HmacSHA256");
        return NimbusJwtDecoder.withSecretKey(key).macAlgorithm(MacAlgorithm.HS256).build();
    }

    private static boolean isLoopback(String address) {
        return "127.0.0.1".equals(address) || "localhost".equals(address) || "::1".equals(address);
    }
}
