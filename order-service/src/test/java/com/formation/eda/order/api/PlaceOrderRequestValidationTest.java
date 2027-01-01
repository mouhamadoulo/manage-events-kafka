package com.formation.eda.order.api;

import jakarta.validation.Validation;
import jakarta.validation.Validator;
import jakarta.validation.ValidatorFactory;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Validation du contrat d'entree de {@code POST /orders}.
 *
 * <p>Ecrit en P9-T4 pour le {@code sku} : il n'etait contraint que par
 * {@code @NotBlank @Size(max = 64)}, donc un saut de ligne passait. La valeur traversait alors le
 * REST, la table {@code orders} et le topic pour arriver telle quelle dans les journaux
 * d'{@code analytics-service}, ou elle fabriquait une ligne entiere — et dans ce depot les
 * journaux servent de preuve (CLAUDE.md §6.6).
 *
 * <p><b>Ce test ne remplace pas {@code LogSafe}</b>, il le complete : {@code LabProducerController}
 * ecrit directement dans les topics sans passer par cette classe, et les evenements deja ecrits
 * ne repasseront jamais par ici. Une validation d'entree ferme la porte principale ; le
 * nettoyage au point de journalisation couvre les autres.
 */
@DisplayName("validation de la requete de commande")
class PlaceOrderRequestValidationTest {

    private static ValidatorFactory factory;
    private static Validator validator;

    @BeforeAll
    static void openValidator() {
        factory = Validation.buildDefaultValidatorFactory();
        validator = factory.getValidator();
    }

    @AfterAll
    static void closeValidator() {
        factory.close();
    }

    private static PlaceOrderRequest withSku(String sku) {
        // Ni customerId ni prix depuis P12-T8 : le premier vient du jeton, le second du
        // catalogue. Ce test ne porte plus que sur ce que le client a encore le droit de dire.
        return new PlaceOrderRequest(
                List.of(new PlaceOrderRequest.Line(sku, 1)),
                "EUR", null);
    }

    private static long violationsOnSku(PlaceOrderRequest request) {
        return validator.validate(request).stream()
                .filter(v -> v.getPropertyPath().toString().endsWith("sku"))
                .count();
    }

    @Test
    @DisplayName("accepte les SKU du domaine")
    void theRealSkusAreAccepted() {
        // Les 10 SKU presents dans l'historique du topic, verifies avant d'ajouter la contrainte :
        // aucun n'est rejete, donc le motif ne casse rien de ce qui existe.
        for (String sku : List.of("SKU-1", "SKU-9", "SKU-VIDE", "SKU-P6T2", "SKU-P6T3",
                "SKU-LIVE", "ref.123", "a_b-c.d", "A", "0123456789")) {
            assertThat(violationsOnSku(withSku(sku)))
                    .as("SKU legitime refuse : %s", sku)
                    .isZero();
        }
    }

    @Test
    @DisplayName("refuse un SKU porteur d'un saut de ligne")
    void theNewlineIsRejected() {
        assertThat(violationsOnSku(withSku("SKU-1\nINFO [STOCK] SKU-FAUX net=999")))
                .as("un saut de ligne doit etre refuse en 400, pas voyager jusqu'aux journaux")
                .isPositive();
    }

    @Test
    @DisplayName("refuse retour chariot, tabulation et echappement ANSI")
    void theOtherControlCharactersAreRejected() {
        assertThat(violationsOnSku(withSku("SKU\r1"))).isPositive();
        assertThat(violationsOnSku(withSku("SKU\t1"))).isPositive();
        assertThat(violationsOnSku(withSku("SKU\u001b[2J1"))).isPositive();
    }

    @Test
    @DisplayName("refuse un SKU vide ou trop long")
    void theLengthBoundsStillHold() {
        // WHY: @Size reste necessaire a cote du motif. Les deux disent des choses differentes,
        // et un motif sans borne de longueur laisserait passer 10 000 caracteres conformes.
        assertThat(violationsOnSku(withSku(""))).isPositive();
        assertThat(violationsOnSku(withSku("S".repeat(65)))).isPositive();
        assertThat(violationsOnSku(withSku("S".repeat(64)))).isZero();
    }
}
