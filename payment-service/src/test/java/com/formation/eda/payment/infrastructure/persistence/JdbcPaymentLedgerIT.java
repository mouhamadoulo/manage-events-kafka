package com.formation.eda.payment.infrastructure.persistence;

import com.formation.eda.events.payment.PaymentDeclined;
import com.formation.eda.payment.domain.PaymentLedger;
import com.formation.eda.payment.domain.PaymentRecord;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.postgresql.PostgreSQLContainer;

import javax.sql.DataSource;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Le registre des paiements, contre un vrai Postgres.
 *
 * <p>Trois choses ne se verifient pas sans la base : que {@code on conflict (order_id) do nothing}
 * rend bien 0 ligne au second appel — c'est ce qui empeche un double paiement —, que les
 * contraintes de forme refusent une autorisation sans reference ou un refus sans motif, et que les
 * deux migrations partagees cohabitent avec la migration locale {@code V100}.
 */
class JdbcPaymentLedgerIT {

    @SuppressWarnings("resource")
    private static final PostgreSQLContainer POSTGRES =
            new PostgreSQLContainer("postgres:18-alpine")
                    .withDatabaseName("payments")
                    .withUsername("eda")
                    .withPassword("eda");

    private static JdbcClient jdbc;
    private static PaymentLedger ledger;

    @BeforeAll
    static void migrate() {
        POSTGRES.start();
        DataSource dataSource = dataSource();
        // Les MEMES emplacements que l'application : recopier le DDL ici validerait un schema que
        // la production n'a pas.
        Flyway.configure()
                .dataSource(dataSource)
                .locations("classpath:db/migration/shared", "classpath:db/migration/payment")
                .load()
                .migrate();
        jdbc = JdbcClient.create(dataSource);
        ledger = new JdbcPaymentLedger(jdbc);
    }

    @AfterAll
    static void stop() {
        POSTGRES.stop();
    }

    @BeforeEach
    void clean() {
        jdbc.sql("truncate table payment").update();
    }

    private static DataSource dataSource() {
        DriverManagerDataSource dataSource = new DriverManagerDataSource();
        dataSource.setUrl(POSTGRES.getJdbcUrl());
        dataSource.setUsername(POSTGRES.getUsername());
        dataSource.setPassword(POSTGRES.getPassword());
        return dataSource;
    }

    private static PaymentRecord authorized(String orderId) {
        return new PaymentRecord(orderId, "customer-7", PaymentRecord.AUTHORIZED,
                new BigDecimal("120.00"), "EUR", "auth-1", null, Instant.now());
    }

    @Test
    @DisplayName("les migrations partagees et la migration locale cohabitent")
    void theSharedAndLocalMigrationsCoexist() {
        List<String> applied = jdbc
                .sql("select script from flyway_schema_history order by installed_rank")
                .query(String.class).list();

        assertThat(applied).containsExactly(
                "V1__processed_event.sql", "V2__outbox.sql", "V100__payment.sql");
    }

    @Test
    @DisplayName("la premiere prise gagne, la seconde ne change rien")
    void theFirstClaimWinsAndTheSecondChangesNothing() {
        assertThat(ledger.claim(authorized("order-1"))).isTrue();

        // Deuxieme prise, avec une AUTRE reference d'autorisation : elle doit etre refusee sans
        // erreur, et surtout sans ecraser la premiere. C'est ce qui rend le traitement du meme
        // OrderPlaced repetable — et le retry etage de la phase 4 garantit qu'il se repete.
        PaymentRecord second = new PaymentRecord("order-1", "customer-7", PaymentRecord.AUTHORIZED,
                new BigDecimal("120.00"), "EUR", "auth-2", null, Instant.now());

        assertThat(ledger.claim(second)).isFalse();
        assertThat(ledger.find("order-1").orElseThrow().authorizationId()).isEqualTo("auth-1");
        assertThat(jdbc.sql("select count(*) from payment").query(Long.class).single()).isEqualTo(1L);
    }

    @Test
    @DisplayName("un refus se relit avec son motif et sans reference d'autorisation")
    void aDeclineIsReadBackWithItsReason() {
        ledger.claim(new PaymentRecord("order-2", "customer-7", PaymentRecord.DECLINED,
                new BigDecimal("900.00"), "EUR", null, PaymentDeclined.LIMIT_EXCEEDED,
                Instant.now()));

        PaymentRecord stored = ledger.find("order-2").orElseThrow();
        assertThat(stored.isAuthorized()).isFalse();
        assertThat(stored.declineReason()).isEqualTo(PaymentDeclined.LIMIT_EXCEEDED);
        assertThat(stored.authorizationId()).isNull();
        assertThat(stored.amount()).isEqualByComparingTo("900.00");
    }

    @Test
    @DisplayName("une commande inconnue ne rend rien, sans lever")
    void anUnknownOrderYieldsNothing() {
        assertThat(ledger.find("order-inconnu")).isEmpty();
    }

    @Test
    @DisplayName("la base refuse une autorisation sans reference, et un refus sans motif")
    void theDatabaseRefusesIncoherentRows() {
        // WHY ces contraintes dans la base et pas seulement dans le code : une ligne incoherente
        // ne se verrait qu'a la compensation, trois etapes de saga plus loin — au moment ou l'on
        // chercherait quelle autorisation annuler et ou l'on ne trouverait rien.
        assertThatThrownBy(() -> ledger.claim(new PaymentRecord(
                "order-3", "customer-7", PaymentRecord.AUTHORIZED,
                new BigDecimal("10.00"), "EUR", null, null, Instant.now())))
                .hasMessageContaining("payment_authorized_shape");

        assertThatThrownBy(() -> ledger.claim(new PaymentRecord(
                "order-4", "customer-7", PaymentRecord.DECLINED,
                new BigDecimal("10.00"), "EUR", null, null, Instant.now())))
                .hasMessageContaining("payment_authorized_shape");

        // CONSTAT de ce test : un statut inconnu echoue sur payment_authorized_shape, PAS sur
        // payment_status_known. Postgres evalue les contraintes dans l'ordre de leur declaration
        // et s'arrete a la premiere violee ; or 'EN_COURS' ne satisfait aucune des deux branches
        // de la contrainte de forme, qui est declaree avant. Les deux contraintes se recouvrent
        // donc partiellement — garder la seconde n'en reste pas moins utile : c'est elle qui
        // NOMME la liste des statuts admis, et un lecteur du schema la trouve la.
        assertThatThrownBy(() -> ledger.claim(new PaymentRecord(
                "order-5", "customer-7", "EN_COURS",
                new BigDecimal("10.00"), "EUR", null, null, Instant.now())))
                .hasMessageContaining("violates check constraint");
    }

    @Test
    @DisplayName("l'index partiel sert la recherche par motif de refus")
    void thePartialIndexServesTheDeclineReasonLookup() {
        for (int i = 0; i < 200; i++) {
            ledger.claim(authorized("order-vrac-" + i));
        }
        ledger.claim(new PaymentRecord("order-refus", "customer-7", PaymentRecord.DECLINED,
                new BigDecimal("900.00"), "EUR", null, PaymentDeclined.LIMIT_EXCEEDED,
                Instant.now()));
        jdbc.sql("analyze payment").update();

        String query = """
                explain select order_id from payment
                 where status = 'DECLINED' and decline_reason = 'LIMIT_EXCEEDED'
                """;

        // CONSTAT : a 201 lignes, le planificateur choisit un Seq Scan, et il a RAISON — la table
        // tient dans une poignee de pages, lire l'index puis la table couterait plus cher. Un
        // index n'est pas une garantie d'utilisation, c'est une possibilite offerte au
        // planificateur. Asserter l'inverse ici aurait fige une illusion : le test aurait vire au
        // rouge le jour ou la table grossit, c'est-a-dire le jour ou l'index devient utile.
        assertThat(String.join("\n", jdbc.sql(query).query(String.class).list()))
                .contains("Seq Scan on payment");

        // Ce qui se verifie vraiment : que l'index EXISTE et qu'il PEUT servir cette requete —
        // donc que son predicat partiel et ses colonnes correspondent bien a ce qu'on cherche.
        // enable_seqscan=off retire l'autre option au planificateur, le temps de la mesure.
        //
        // PIEGE rencontre ici : « set enable_seqscan = off » passe par jdbc.sql(...) n'a eu AUCUN
        // effet. DriverManagerDataSource ouvre une connexion NEUVE a chaque instruction, et un SET
        // est de portee session : il etait annule avant l'EXPLAIN suivant. Les deux instructions
        // doivent donc partager une connexion, prise explicitement.
        assertThat(planWithSequentialScansDisabled(query))
                .contains("payment_declined_reason_idx");
    }
    /** Le plan de {@code query} sur une connexion ou le balayage sequentiel est desactive. */
    private static String planWithSequentialScansDisabled(String query) {
        StringBuilder plan = new StringBuilder();
        try (java.sql.Connection connection = dataSource().getConnection();
             java.sql.Statement statement = connection.createStatement()) {
            statement.execute("set enable_seqscan = off");
            try (java.sql.ResultSet rs = statement.executeQuery(query)) {
                while (rs.next()) {
                    plan.append(rs.getString(1)).append('\n');
                }
            }
        } catch (java.sql.SQLException e) {
            throw new IllegalStateException("plan illisible", e);
        }
        return plan.toString();
    }
}
