package com.formation.eda.order.api;

import com.formation.eda.order.application.PlaceOrderService;
import com.formation.eda.order.application.PlaceOrderService.PlacedOrder;
import com.formation.eda.order.domain.RequestedLine;
import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.jose.JWSHeader;
import com.nimbusds.jose.crypto.MACSigner;
import com.nimbusds.jwt.JWTClaimsSet;
import com.nimbusds.jwt.SignedJWT;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Date;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.jwt;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * {@code POST /orders} est authentifie, et l'identite vient du jeton (P12-T8).
 *
 * <p>Ce que ces tests tiennent n'est pas « l'endpoint demande un mot de passe » : c'est que
 * <b>le corps ne peut plus affirmer qui commande ni a quel prix</b>. Les deux champs ont ete
 * retires, donc un corps qui les porte encore est refuse — et c'est cela qu'il faut eprouver,
 * parce qu'un champ simplement ignore laisserait un client croire qu'il a commande pour un tiers.
 *
 * <p>Deux familles de tests, et elles ne prouvent pas la meme chose. Le post-processeur
 * {@code jwt()} <b>court-circuite le decodeur</b> : il pose une authentification toute faite, donc
 * il eprouve les regles d'autorisation et rien d'autre. Les deux derniers tests portent un vrai
 * en-tete {@code Authorization} avec un jeton HS256 signe ici meme : eux seuls prouvent que le
 * decodeur, la cle et la conversion des roles sont cables.
 */
@SpringBootTest(properties = {
        "spring.flyway.enabled=false",
        "spring.kafka.listener.auto-startup=false",
        "eda.saga.initial-delay=1h",
        "eda.outbox.initial-delay=1h",
        // WHY un secret pose ici plutot que celui du laboratoire : depuis le 2027-01-01 le secret
        // de laboratoire est tire au hasard par poste dans un fichier, donc un test ne peut plus
        // le recopier — et c'est le but. Le poser explicitement eprouve en prime le chemin le plus
        // proche de la production, celui du secret configure, au lieu du chemin de repli.
        "eda.security.jwt.secret=" + OrderApiSecurityTest.SECRET})
@AutoConfigureMockMvc
@DisplayName("POST /orders, authentifie")
class OrderApiSecurityTest {

    /**
     * La cle avec laquelle ce test signe, et que le contexte verifie : les deux viennent de cette
     * constante, donc elles ne peuvent pas diverger. Assez longue pour HS256 (32 octets minimum,
     * sinon Nimbus refuse de construire le decodeur, au DEMARRAGE et non ici).
     */
    static final String SECRET = "secret-de-test-order-api-security-32o+";

    private static final String VALID_BODY = """
            {"lines":[{"sku":"SKU-1","quantity":2}],"currency":"EUR"}
            """;

    @Autowired
    private MockMvc mockMvc;

    @MockitoBean
    private PlaceOrderService placeOrderService;

    private void serviceAccepts() {
        when(placeOrderService.placeOrder(anyString(), any(), anyString(), any()))
                .thenReturn(new PlacedOrder("order-test", UUID.randomUUID(), 1L));
    }

    @Test
    @DisplayName("sans jeton : 401, et le service n'est jamais appele")
    void withoutATokenItIsRefused() throws Exception {
        mockMvc.perform(post("/orders")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(VALID_BODY))
                .andExpect(status().isUnauthorized());

        verify(placeOrderService, never()).placeOrder(anyString(), any(), anyString(), any());
    }

    @Test
    @DisplayName("le customerId de la commande est le SUJET du jeton")
    void theCustomerIdIsTheTokenSubject() throws Exception {
        serviceAccepts();

        mockMvc.perform(post("/orders")
                        .with(jwt().jwt(token -> token.subject("customer-7")))
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(VALID_BODY))
                .andExpect(status().isAccepted());

        ArgumentCaptor<String> customer = ArgumentCaptor.forClass(String.class);
        verify(placeOrderService).placeOrder(customer.capture(), any(), anyString(), any());
        assertThat(customer.getValue()).isEqualTo("customer-7");
    }

    @Test
    @DisplayName("un corps qui porte encore customerId est refuse en 400")
    void aBodyStillCarryingACustomerIdIsRefused() throws Exception {
        // WHY ce test, et pourquoi il est le coeur de la tache : Jackson ignore les proprietes
        // inconnues PAR DEFAUT. Sans `ignoreUnknown = false`, ce corps serait accepte en silence,
        // la commande partirait au nom de l'appelant, et le client croirait avoir commande pour
        // quelqu'un d'autre. Le 400 est la seule reponse qui le detrompe.
        mockMvc.perform(post("/orders")
                        .with(jwt().jwt(token -> token.subject("customer-7")))
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"customerId":"quelqu-un-d-autre",
                                 "lines":[{"sku":"SKU-1","quantity":2}],"currency":"EUR"}
                                """))
                .andExpect(status().isBadRequest());

        verify(placeOrderService, never()).placeOrder(anyString(), any(), anyString(), any());
    }

    @Test
    @DisplayName("un corps qui porte encore un prix est refuse en 400")
    void aBodyStillCarryingAPriceIsRefused() throws Exception {
        mockMvc.perform(post("/orders")
                        .with(jwt().jwt(token -> token.subject("customer-7")))
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"lines":[{"sku":"SKU-1","quantity":2,"unitPrice":0.01}],
                                 "currency":"EUR"}
                                """))
                .andExpect(status().isBadRequest());

        verify(placeOrderService, never()).placeOrder(anyString(), any(), anyString(), any());
    }

    @Test
    @DisplayName("un jeton sans sujet est refuse en 403, et ne commande pour personne")
    void aTokenWithoutASubjectIsRefused() throws Exception {
        mockMvc.perform(post("/orders")
                        .with(jwt().jwt(token -> token.claim("sub", null)))
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(VALID_BODY))
                .andExpect(status().isForbidden());

        verify(placeOrderService, never()).placeOrder(anyString(), any(), anyString(), any());
    }

    @Test
    @DisplayName("un sujet porteur d'un saut de ligne est refuse en 403")
    void aSubjectCarryingANewlineIsRefused() throws Exception {
        // Le sujet devient le customerId : cle de partition de shop.fraud.events.v1, colonne de
        // trois tables, et valeur journalisee par cinq services. Une signature prouve l'origine
        // du jeton, pas la forme de son sujet.
        mockMvc.perform(post("/orders")
                        .with(jwt().jwt(token -> token.subject("customer-7\nWARN forge")))
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(VALID_BODY))
                .andExpect(status().isForbidden());

        verify(placeOrderService, never()).placeOrder(anyString(), any(), anyString(), any());
    }

    @Test
    @DisplayName("/admin/** exige le role admin : un jeton de client recoit 403")
    void adminRoutesNeedTheAdminRole() throws Exception {
        mockMvc.perform(post("/admin/projections/order-summary/rebuild")
                        .with(jwt().jwt(token -> token.subject("customer-7"))))
                .andExpect(status().isForbidden());
    }

    @Test
    @DisplayName("/admin/** accepte un jeton portant roles: [admin]")
    void adminRoutesAcceptTheAdminRole() throws Exception {
        // L'assertion porte sur l'AUTORISATION, pas sur le travail du handler : ce qui compte ici
        // est que la requete passe la chaine de filtres. Exiger un 200 ferait dependre ce test du
        // service de reconstruction, qui a ses propres tests.
        int status = mockMvc.perform(post("/admin/projections/order-summary/rebuild")
                        .with(jwt().jwt(token -> token.subject("operateur-1"))
                                .authorities(new org.springframework.security.core.authority
                                        .SimpleGrantedAuthority("ROLE_admin"))))
                .andReturn().getResponse().getStatus();

        assertThat(status).isNotIn(401, 403);
    }

    @Test
    @DisplayName("les sondes de sante restent ouvertes, sans jeton")
    void healthProbesStayOpen() throws Exception {
        // Un orchestrateur n'a pas de jeton, et une sonde de vivacite qui repondrait 401 ferait
        // redemarrer le conteneur en boucle (P11-T6 : DOWN est une INSTRUCTION).
        mockMvc.perform(get("/actuator/health/liveness"))
                .andExpect(status().isOk());
    }

    @Test
    @DisplayName("un VRAI jeton signe avec le secret du service est accepte")
    void aRealSignedTokenIsAccepted() throws Exception {
        serviceAccepts();

        mockMvc.perform(post("/orders")
                        .header("Authorization", "Bearer " + signedToken("customer-9", SECRET))
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(VALID_BODY))
                .andExpect(status().isAccepted());

        ArgumentCaptor<String> customer = ArgumentCaptor.forClass(String.class);
        verify(placeOrderService).placeOrder(customer.capture(), any(), anyString(), any());
        assertThat(customer.getValue()).isEqualTo("customer-9");
    }

    @Test
    @DisplayName("un VRAI jeton signe avec un autre secret est refuse en 401")
    void aRealTokenSignedWithAnotherSecretIsRefused() throws Exception {
        // C'est le seul test qui prouve que la signature est VERIFIEE. Les autres posent une
        // authentification toute faite : ils passeraient meme si le decodeur acceptait tout.
        mockMvc.perform(post("/orders")
                        .header("Authorization", "Bearer "
                                + signedToken("customer-9", "un-autre-secret-de-32-octets-au-moins"))
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(VALID_BODY))
                .andExpect(status().isUnauthorized());

        verify(placeOrderService, never()).placeOrder(anyString(), any(), anyString(), any());
    }

    @Test
    @DisplayName("un VRAI jeton portant roles: [admin] ouvre /admin/**")
    void aRealTokenCarryingTheAdminRoleOpensAdminRoutes() throws Exception {
        // WHY ce test en plus de celui qui pose les autorites a la main : le post-processeur
        // `jwt().authorities(...)` COURT-CIRCUITE la conversion des revendications. Sans ce
        // cas-ci, supprimer le JwtAuthenticationConverter ne casserait aucun test — et le
        // convertisseur par defaut lit `scope` en prefixant SCOPE_, donc hasRole("admin")
        // chercherait ROLE_admin et ne trouverait jamais rien. Le jeton serait correct, la regle
        // aussi, et l'appel refuse en 403 sans que rien ne designe le convertisseur.
        int status = mockMvc.perform(post("/admin/projections/order-summary/rebuild")
                        .header("Authorization", "Bearer "
                                + signedToken("operateur-1", SECRET, List.of("admin"))))
                .andReturn().getResponse().getStatus();

        assertThat(status).isNotIn(401, 403);
    }

    /** Un jeton HS256, signe ici : c'est exactement ce que fait {@code mint-token.ps1}. */
    private static String signedToken(String subject, String secret) throws Exception {
        return signedToken(subject, secret, List.of("customer"));
    }

    private static String signedToken(String subject, String secret, List<String> roles)
            throws Exception {
        JWTClaimsSet claims = new JWTClaimsSet.Builder()
                .subject(subject)
                .claim("roles", roles)
                .issueTime(Date.from(Instant.now()))
                .expirationTime(Date.from(Instant.now().plusSeconds(600)))
                .build();
        SignedJWT jwt = new SignedJWT(new JWSHeader(JWSAlgorithm.HS256), claims);
        jwt.sign(new MACSigner(secret.getBytes(StandardCharsets.UTF_8)));
        return jwt.serialize();
    }
}
