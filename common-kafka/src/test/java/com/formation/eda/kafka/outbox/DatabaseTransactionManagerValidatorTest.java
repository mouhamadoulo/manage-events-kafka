package com.formation.eda.kafka.outbox;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.support.JdbcTransactionManager;
import org.springframework.kafka.transaction.KafkaTransactionManager;
import org.springframework.transaction.PlatformTransactionManager;

import javax.sql.DataSource;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;

/**
 * Le garde-fou qui empeche qu'un {@code @Transactional} non qualifie ouvre une transaction Kafka.
 *
 * <p>Ces tests portent sur une regle de <b>cablage</b>, qui ne se compile pas : rien d'autre ne la
 * garde. Le defaut qu'elle vise s'est produit pour de vrai en P7-T1, sur {@code inventory-service}.
 */
class DatabaseTransactionManagerValidatorTest {

    @Test
    @DisplayName("le gestionnaire Kafka en defaut, avec une base : echec au demarrage")
    void aKafkaManagerAsTheDefaultWithADatabaseFails() {
        DatabaseTransactionManagerValidator validator = validator(
                mock(DataSource.class), mock(KafkaTransactionManager.class));

        assertThatThrownBy(validator::validate)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("auto-commit")
                .hasMessageContaining("transaction-id-prefix");
    }

    @Test
    @DisplayName("plusieurs gestionnaires sans @Primary : echec au demarrage, pas au premier evenement")
    void severalManagersWithoutAPrimaryFail() {
        // getIfUnique() rend null dans ce cas. Sans ce controle, l'echec arriverait a l'EXECUTION,
        // sur NoUniqueBeanDefinitionException, donc au premier evenement consomme.
        DatabaseTransactionManagerValidator validator = validator(mock(DataSource.class), null);

        assertThatThrownBy(validator::validate)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("@Primary");
    }

    @Test
    @DisplayName("le gestionnaire JDBC en defaut : rien a signaler")
    void aJdbcManagerAsTheDefaultPasses() {
        DatabaseTransactionManagerValidator validator = validator(
                mock(DataSource.class), mock(JdbcTransactionManager.class));

        assertThatCode(validator::validate).doesNotThrowAnyException();
    }

    @Test
    @DisplayName("un service SANS base n'a aucun @Transactional a proteger")
    void aServiceWithoutADatabaseIsNotChecked() {
        // Sans DataSource, le gestionnaire Kafka en defaut est legitime : il n'y a pas d'ecriture
        // SQL a rendre atomique. Lever ici empecherait un tel service de demarrer sans raison.
        DatabaseTransactionManagerValidator validator = validator(
                null, mock(KafkaTransactionManager.class));

        assertThatCode(validator::validate).doesNotThrowAnyException();
    }

    private static DatabaseTransactionManagerValidator validator(DataSource dataSource,
                                                                 PlatformTransactionManager manager) {
        return new DatabaseTransactionManagerValidator(() -> dataSource, () -> manager);
    }
}
