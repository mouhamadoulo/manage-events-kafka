package com.formation.eda.order.infrastructure.persistence;

import com.formation.eda.order.domain.ProductCatalog;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;

import java.math.BigDecimal;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Le catalogue, contre une VRAIE base.
 *
 * <p>WHY cet IT alors que {@code PlaceOrderPricingTest} couvre deja les regles : le faux en
 * memoire ne peut pas prouver le {@code and active} de la requete, ni l'echelle que la colonne
 * rend. Un faux qui ne reproduit qu'une partie d'une contrainte de table laisse passer des
 * scenarios impossibles — le depot l'a paye en P9-T10 sur le stock, et c'est le premier code qui
 * lit la vraie colonne qui le decouvre.
 *
 * <p>Les articles inseres ici portent un prefixe a eux et sont effaces apres chaque test : cet IT
 * tourne contre la base de developpement, comme les autres de ce module.
 */
@SpringBootTest(properties = {
        "spring.kafka.bootstrap-servers=localhost:59092",
        "spring.kafka.properties.schema.registry.url=mock://product-catalog"
})
class JdbcProductCatalogIT {

    private static final String ACTIF = "SKU-IT-ACTIF";
    private static final String RETIRE = "SKU-IT-RETIRE";

    @Autowired
    private ProductCatalog catalogue;

    @Autowired
    private JdbcClient jdbc;

    @AfterEach
    void cleanUp() {
        jdbc.sql("delete from product where sku in (?, ?)").params(ACTIF, RETIRE).update();
    }

    private void insert(String sku, String price, String currency, boolean active) {
        jdbc.sql("insert into product (sku, unit_price, currency, active) values (?, ?, ?, ?)")
                .params(sku, new BigDecimal(price), currency, active)
                .update();
    }

    @Test
    @DisplayName("un article actif rend son prix, avec son echelle")
    void anActiveProductReturnsItsPrice() {
        insert(ACTIF, "19.90", "EUR", true);

        assertThat(catalogue.priceOf(ACTIF)).hasValueSatisfying(price -> {
            // isEqualByComparingTo ne verrait PAS une echelle perdue : 19.9 et 19.90 y sont
            // egaux. Pour de la monnaie l'echelle fait partie de l'information (§5), donc on
            // compare la representation.
            assertThat(price.unitPrice().toPlainString()).isEqualTo("19.90");
            assertThat(price.currency()).isEqualTo("EUR");
        });
    }

    @Test
    @DisplayName("un article retire de la vente est ABSENT, pas tarife")
    void aRetiredProductIsAbsent() {
        insert(RETIRE, "19.90", "EUR", false);

        // C'est le `and active` de la requete qui est teste ici, et lui seul : la ligne existe,
        // son prix est valide, et le port doit pourtant ne rien rendre. Le retirer ferait
        // revendre un article retire, sans une erreur.
        assertThat(catalogue.priceOf(RETIRE)).isEmpty();
    }

    @Test
    @DisplayName("un article inconnu est absent lui aussi")
    void anUnknownProductIsAbsent() {
        assertThat(catalogue.priceOf("SKU-IT-JAMAIS-INSERE")).isEmpty();
    }

    @Test
    @DisplayName("les dix articles de l'historique sont tarifes par la migration")
    void theTenHistoricalProductsArePriced() {
        // Sans cet amorcage, toute commande rejouant un SKU connu serait refusee en 400 et la
        // saga ne passerait plus : le catalogue serait correct, et le labo mort.
        assertThat(catalogue.priceOf("SKU-1")).isPresent();
        assertThat(catalogue.priceOf("SKU-RARE")).hasValueSatisfying(price ->
                assertThat(price.unitPrice().toPlainString()).isEqualTo("9.90"));
        assertThat(jdbc.sql("select count(*) from product where active").query(Integer.class)
                .single()).isGreaterThanOrEqualTo(10);
    }
}
