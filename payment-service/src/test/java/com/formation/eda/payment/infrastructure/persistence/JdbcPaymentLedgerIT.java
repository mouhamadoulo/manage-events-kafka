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
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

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
                "V1__processed_event.sql", "V2__outbox.sql", "V3__outbox_traceparent.sql",
                "V4__outbox_next_attempt.sql",
                "V5__outbox_progress_repair.sql",
                "V100__payment.sql",
                "V101__payment_refund.sql", "V102__payment_cancellation.sql");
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
    // --- le remboursement (P6-T6) ----------------------------------------------------------

    @Test
    @DisplayName("un remboursement s'inscrit une fois, le second appel ne change rien")
    void arefundIsWrittenOnceAndOnlyOnce() {
        ledger.claim(authorized("order-r1"));

        assertThat(ledger.refund("order-r1", "refund-1", Instant.parse("2026-12-19T12:00:00Z")))
                .isTrue();
        // Le second appel rend FAUX, il ne leve pas et n'ecrase pas : c'est le cas normal d'un
        // OrderCancelled relivre, et c'est ce qui empeche de crediter le client deux fois.
        assertThat(ledger.refund("order-r1", "refund-2", Instant.parse("2026-12-19T13:00:00Z")))
                .isFalse();

        assertThat(jdbc.sql("select refund_id from payment where order_id = 'order-r1'")
                .query(String.class).single())
                .isEqualTo("refund-1");
    }

    @Test
    @DisplayName("le statut d'autorisation survit au remboursement")
    void theAuthorizedStatusSurvivesTheRefund() {
        ledger.claim(authorized("order-r2"));
        ledger.refund("order-r2", "refund-3", Instant.parse("2026-12-19T12:00:00Z"));

        // Une compensation n'est pas un rollback : le debit a eu lieu, il reste dans l'historique
        // du client, et un second mouvement le compense. Ecraser le statut effacerait le premier.
        PaymentRecord relu = ledger.find("order-r2").orElseThrow();
        assertThat(relu.status()).isEqualTo(PaymentRecord.AUTHORIZED);
        assertThat(relu.authorizationId()).isEqualTo("auth-1");
    }

    @Test
    @DisplayName("un refus de paiement n'a rien a rembourser")
    void adeclinedPaymentCannotBeRefunded() {
        ledger.claim(declined("order-r3"));

        // Rend FAUX plutot que de lever : pour l'appelant, « rien a defaire » et « deja defait »
        // appellent la meme reponse — ne rien publier.
        assertThat(ledger.refund("order-r3", "refund-4", Instant.parse("2026-12-19T12:00:00Z")))
                .isFalse();
    }

    @Test
    @DisplayName("une commande inconnue ne se rembourse pas")
    void anUnknownOrderCannotBeRefunded() {
        assertThat(ledger.refund("order-absente", "refund-5", Instant.EPOCH)).isFalse();
    }

    @Test
    @DisplayName("la base refuse un remboursement a moitie ecrit")
    void thedatabaseRefusesAHalfWrittenRefund() {
        ledger.claim(authorized("order-r4"));

        // La contrainte est dans la base et pas seulement dans le code : une reference de
        // remboursement sans date, ou l'inverse, est un remboursement dont on ne peut plus dire
        // s'il a eu lieu. Il doit echouer la ou il s'ecrit.
        assertThatThrownBy(() -> jdbc
                .sql("update payment set refund_id = 'refund-6' where order_id = 'order-r4'")
                .update())
                .hasMessageContaining("payment_refund_shape");
    }

    @Test
    @DisplayName("payment n'a qu'UNE contrainte unique : celle que le on conflict arbitre")
    void paymentHasExactlyOneUniqueIndex() {
        // PIEGE CLAUDE.md §5, paye sur shipment en P6-T4 : « on conflict (x) do nothing » ne
        // designe qu'UN arbitre, et une seconde contrainte unique fait LEVER l'instruction sous
        // concurrence, au lieu d'ecrire 0 ligne. L'index de refund_id doit donc rester NON unique.
        List<String> uniqueIndexes = jdbc.sql("""
                select indexname from pg_indexes
                 where tablename = 'payment' and indexdef like '%UNIQUE%'
                 order by indexname
                """).query(String.class).list();

        assertThat(uniqueIndexes).containsExactly("payment_pkey");
    }

    // --- P6-T7 : la memoire d'une annulation arrivee avant toute decision ------------------

    private static final Instant DECIDED_AT = Instant.parse("2026-12-20T10:00:00Z");

    @Test
    @DisplayName("la memoire d'annulation s'ecrit sans montant ni devise")
    void thecancellationMemoNeedsNoAmount() {
        // Ce service ne connait ni le montant ni la devise d'une commande qu'il n'a jamais vue :
        // OrderCancelled n'en transporte pas, justement parce que c'est LUI qui les possede.
        // V102 rend donc ces colonnes nullables, et la contrainte de forme l'exige pour ce
        // statut — un montant sur une ligne CANCELLED serait une invention.
        assertThat(ledger.rememberCancellation("order-memo", "customer-7", DECIDED_AT)).isTrue();

        PaymentRecord memo = ledger.find("order-memo").orElseThrow();
        assertThat(memo.status()).isEqualTo(PaymentRecord.CANCELLED);
        assertThat(memo.amount()).isNull();
        assertThat(memo.currency()).isNull();
        assertThat(memo.authorizationId()).isNull();
        assertThat(memo.declineReason()).isNull();
    }

    @Test
    @DisplayName("une autorisation arrivee apres la memoire est refusee par la cle primaire")
    void analateAuthorizationIsRefusedByThePrimaryKey() {
        // §6.4, et c'est TOUT le point de garder la memoire dans cette table : le refus ne vient
        // pas d'une verification, qui laisserait une fenetre entre lire et ecrire, mais de la
        // cle primaire. Il ne peut pas y avoir deux gagnants.
        ledger.rememberCancellation("order-memo", "customer-7", DECIDED_AT);

        assertThat(ledger.claim(authorized("order-memo"))).isFalse();

        assertThat(ledger.find("order-memo").orElseThrow().status())
                .isEqualTo(PaymentRecord.CANCELLED);
    }

    @Test
    @DisplayName("une memoire posee apres une decision ne l'ecrase pas")
    void amemoAfterADecisionDoesNotOverwriteIt() {
        ledger.claim(authorized("order-1"));

        assertThat(ledger.rememberCancellation("order-1", "customer-7", DECIDED_AT)).isFalse();

        // L'histoire de ce qui a ete engage reste lisible : c'est elle qui dit qu'il y a un
        // remboursement a faire.
        assertThat(ledger.find("order-1").orElseThrow().status())
                .isEqualTo(PaymentRecord.AUTHORIZED);
    }

    @Test
    @DisplayName("une ligne annulee n'a rien a rembourser")
    void acancelledRowHasNothingToRefund() {
        ledger.rememberCancellation("order-memo", "customer-7", DECIDED_AT);

        // La clause `status = 'AUTHORIZED'` du remboursement le dit deja, mais c'est exactement
        // le genre d'invariant qui se perd a la premiere reecriture de la requete.
        assertThat(ledger.refund("order-memo", "refund-1", DECIDED_AT)).isFalse();
    }

    @Test
    @DisplayName("une memoire et une autorisation concurrentes : une seule gagne")
    void concurrentMemoAndAuthorizationLeaveOneWinner() throws Exception {
        // Le defaut que la conception evite : deux threads — l'un sur OrderCancelled, l'autre
        // sur l'OrderPlaced sorti de .retry-1 — qui liraient tous deux « rien en base ». Avec
        // une verification prealable, les deux ecriraient : l'argent debite, et une annulation
        // que plus personne ne relie a lui. Seul un test CONCURRENT sur une vraie base le voit.
        int tours = 8;
        for (int tour = 0; tour < tours; tour++) {
            String orderId = "order-course-" + tour;
            CountDownLatch top = new CountDownLatch(1);
            AtomicInteger gagnants = new AtomicInteger();
            AtomicReference<Exception> echec = new AtomicReference<>();

            Runnable memo = () -> {
                try {
                    top.await();
                    if (ledger.rememberCancellation(orderId, "customer-7", DECIDED_AT)) {
                        gagnants.incrementAndGet();
                    }
                } catch (Exception e) {
                    echec.compareAndSet(null, e);
                }
            };
            Runnable autorisation = () -> {
                try {
                    top.await();
                    if (ledger.claim(authorized(orderId))) {
                        gagnants.incrementAndGet();
                    }
                } catch (Exception e) {
                    echec.compareAndSet(null, e);
                }
            };

            Thread un = new Thread(memo);
            Thread deux = new Thread(autorisation);
            un.start();
            deux.start();
            top.countDown();
            un.join(10_000);
            deux.join(10_000);

            // Le perdant rend false, il ne LEVE pas : c'est ce que `on conflict (order_id) do
            // nothing` garantit tant qu'il n'y a qu'UNE contrainte unique sur la table
            // (CLAUDE.md §5 — une seconde ferait lever, et seulement sous concurrence).
            assertThat(echec.get()).isNull();
            assertThat(gagnants.get()).as("tour %s", tour).isEqualTo(1);
            assertThat(jdbc.sql("select count(*) from payment where order_id = ?")
                    .param(1, orderId).query(Long.class).single()).isEqualTo(1L);
        }
    }

    private static PaymentRecord declined(String orderId) {
        return new PaymentRecord(orderId, "customer-7", PaymentRecord.DECLINED,
                new BigDecimal("120.00"), "EUR", null, "LIMIT_EXCEEDED", Instant.EPOCH);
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
