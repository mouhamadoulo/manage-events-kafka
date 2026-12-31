package com.formation.eda.kafka.observability;

import static org.assertj.core.api.Assertions.assertThat;

import com.formation.eda.events.EventHeaders;
import java.nio.charset.StandardCharsets;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.slf4j.MDC;

/**
 * Le contrat du {@code correlationId} en MDC (P11-T5).
 *
 * <p>Tout ce qui est teste ici est du nettoyage. La pose est triviale et se verrait tout de
 * suite ; ce qui ne se voit pas est un MDC qui garde la valeur du record <b>precedent</b>, parce
 * qu'un thread de conteneur en traite des milliers a la suite. Le journal est alors faux et
 * plausible a la fois : l'identifiant existe, il designe une vraie commande, ce n'est pas la
 * bonne — et plus rien, dans la ligne, ne permet de s'en apercevoir.
 */
@DisplayName("le correlationId dans le MDC")
class CorrelationIdRecordInterceptorTest {

    private final CorrelationIdRecordInterceptor interceptor = new CorrelationIdRecordInterceptor();

    @AfterEach
    void clearMdc() {
        MDC.clear();
    }

    @Test
    @DisplayName("pose la valeur du header, et la retire apres le record")
    void putsThenRemoves() {
        interceptor.intercept(recordWith("corr-42"), null);
        assertThat(MDC.get(CorrelationIdRecordInterceptor.MDC_KEY)).isEqualTo("corr-42");

        interceptor.afterRecord(recordWith("corr-42"), null);
        assertThat(MDC.get(CorrelationIdRecordInterceptor.MDC_KEY)).isNull();
    }

    @Test
    @DisplayName("un record sans header n'herite pas du correlationId du precedent")
    void doesNotInheritFromThePreviousRecord() {
        // LE scenario qui compte. Sans le nettoyage inconditionnel d'afterRecord, la seconde
        // ligne porterait « corr-42 » : un header manquant deviendrait un identifiant ERRONE,
        // ce qui est strictement pire qu'un champ absent.
        interceptor.intercept(recordWith("corr-42"), null);
        interceptor.afterRecord(recordWith("corr-42"), null);

        interceptor.intercept(recordWithoutHeader(), null);
        assertThat(MDC.get(CorrelationIdRecordInterceptor.MDC_KEY))
                .as("le correlationId du record precedent a survecu")
                .isNull();
    }

    @Test
    @DisplayName("un header vide ne pose rien plutot que de poser du vide")
    void blankHeaderPutsNothing() {
        // Meme contrat que le causationId absent : « pas de correlationId » et « correlationId
        // vide » se liraient differemment dans une requete jq, et le second est un mensonge.
        interceptor.intercept(recordWith("   "), null);
        assertThat(MDC.get(CorrelationIdRecordInterceptor.MDC_KEY)).isNull();
    }

    @Test
    @DisplayName("un saut de ligne dans le header ne forge pas une seconde ligne de journal")
    void aNewlineCannotForgeALogLine() {
        // La valeur vient d'un PRODUCTEUR et part dans une ligne de journal. Dans ce depot une
        // ligne de journal sert de preuve (cf. phase 9), donc un retour chariot n'est pas une
        // question d'hygiene : c'est une fabrication d'evidence.
        interceptor.intercept(recordWith("corr\n2026-12-30 INFO faux"), null);
        assertThat(MDC.get(CorrelationIdRecordInterceptor.MDC_KEY))
                .doesNotContain("\n")
                .startsWith("corr_");
    }

    @Test
    @DisplayName("le nettoyage du thread est un filet, pas une alternative")
    void clearThreadStateAlsoCleans() {
        interceptor.intercept(recordWith("corr-42"), null);
        interceptor.clearThreadState(null);
        assertThat(MDC.get(CorrelationIdRecordInterceptor.MDC_KEY)).isNull();
    }

    private static ConsumerRecord<String, Object> recordWith(String correlationId) {
        ConsumerRecord<String, Object> record = recordWithoutHeader();
        record.headers().add(EventHeaders.CORRELATION_ID,
                correlationId.getBytes(StandardCharsets.UTF_8));
        return record;
    }

    private static ConsumerRecord<String, Object> recordWithoutHeader() {
        return new ConsumerRecord<>("shop.order.events.v1", 0, 0L, "order-1", new Object());
    }
}
