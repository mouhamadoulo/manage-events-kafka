package com.formation.eda.kafka.reliability;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.kafka.core.KafkaOperations;
import org.springframework.kafka.listener.ListenerExecutionFailedException;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.BiFunction;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

/**
 * Un message abandonne doit laisser une trace lisible.
 *
 * <p>Ce test existe a cause d'un constat de P6-T3 : un evenement orphelin a traverse le topic
 * principal, les deux etages de retry puis la DLT, et la trace du service ne contenait
 * <b>aucun</b> WARN ni ERROR (comptes exacts : 0 et 0). spring-kafka journalise ces decisions en
 * DEBUG, et personne ne tourne en DEBUG en production.
 *
 * <p>WHY asserter sur le journal, ce qui est inhabituel : ici, le journal <b>est</b> le livrable.
 * Ce composant ne fait rien d'autre qu'ecrire une ligne avant de deleguer — tester qu'il delegue
 * sans tester ce qu'il ecrit reviendrait a ne rien tester du tout.
 */
class LoggingDeadLetterPublishingRecovererTest {

    private ListAppender<ILoggingEvent> appender;
    private ch.qos.logback.classic.Logger logger;

    @BeforeEach
    void captureLogs() {
        logger = (ch.qos.logback.classic.Logger)
                LoggerFactory.getLogger(LoggingDeadLetterPublishingRecoverer.class);
        appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);
    }

    @AfterEach
    void releaseLogs() {
        logger.detachAppender(appender);
        appender.stop();
    }

    /**
     * Un recoverer dont la publication est neutralisee : seul le journal nous interesse, et
     * publier exigerait un broker.
     */
    private LoggingDeadLetterPublishingRecoverer recoverer(String destination) {
        BiFunction<ConsumerRecord<?, ?>, Exception, TopicPartition> destinations =
                (record, exception) -> new TopicPartition(destination, -1);
        Map<Class<?>, KafkaOperations<?, ?>> templates = new LinkedHashMap<>();
        // La classe mere exige au moins un template (« At least one template is required »). Celui-ci
        // n'est jamais appele : accept() est redefini ci-dessous pour ne faire que journaliser.
        templates.put(Object.class, mock(KafkaOperations.class));
        // WHY neutraliser publish() et NON accept() : accept() est precisement ce qu'on teste. Le
        // conteneur appelle la version a TROIS arguments, dont celle a deux n'est qu'un default qui
        // delegue — redefinir la mauvaise donne une classe qui compile, se teste verte, et ne
        // journalise rien en production. C'est arrive ici. Le test doit donc entrer par le meme
        // point que le framework ; seule la publication, qui exigerait un broker, est coupee.
        return new LoggingDeadLetterPublishingRecoverer(templates, destinations) {
            @Override
            protected void publish(ProducerRecord<Object, Object> outRecord,
                                   KafkaOperations<Object, Object> template,
                                   ConsumerRecord<?, ?> inRecord) {
                // La publication reelle est couverte par RetryChainTest, contre un vrai broker.
            }
        };
    }

    private static ConsumerRecord<String, String> record() {
        return new ConsumerRecord<>("shop.payment.events.v1", 2, 17L, "order-1", "payload");
    }

    private static Exception wrapped(Exception cause) {
        // Le conteneur enveloppe toujours l'exception du listener : c'est la forme reelle.
        return new ListenerExecutionFailedException("listener en echec", cause);
    }

    @Test
    @DisplayName("un report vers un etage de retry est un WARN, pas un DEBUG")
    void aRetryHandoffIsAWarning() {
        // Par le point d'entree du CONTENEUR : accept a TROIS arguments. Un appel par la version a
        // deux arguments passerait meme si seule celle-la etait redefinie — donc ne prouverait rien.
        recoverer("shop.payment.events.v1.retry-1").accept(record(), (Consumer<?, ?>) null,
                wrapped(new TransientProcessingException("lignes de la commande order-1 inconnues")));

        ILoggingEvent event = onlyEvent();
        assertThat(event.getLevel()).isEqualTo(Level.WARN);
        assertThat(event.getFormattedMessage())
                .contains("shop.payment.events.v1.retry-1")
                .contains("order-1")
                .contains("offset=17")
                // La cause RACINE, pas l'enveloppe du conteneur : sinon toutes les lignes du
                // journal seraient identiques.
                .contains("TransientProcessingException")
                .contains("lignes de la commande order-1 inconnues")
                .doesNotContain("ListenerExecutionFailedException");
    }

    @Test
    @DisplayName("un abandon en DLT est un ERROR : plus personne ne reprendra le message")
    void aDeadLetterIsAnError() {
        recoverer("shop.payment.events.v1.dlt").accept(record(), (Consumer<?, ?>) null,
                wrapped(new NonRetryableEventException("contrat inconnu", null)));

        ILoggingEvent event = onlyEvent();
        assertThat(event.getLevel()).isEqualTo(Level.ERROR);
        assertThat(event.getFormattedMessage())
                .contains("ABANDON")
                .contains("shop.payment.events.v1.dlt")
                .contains("NonRetryableEventException");
    }

    @Test
    @DisplayName("l'entree a deux arguments journalise aussi, par delegation")
    void theTwoArgumentEntryPointLogsToo() {
        // L'autre sens : un appelant qui ne connait que ConsumerRecordRecoverer doit obtenir la
        // meme ligne. C'est le default de ConsumerAwareRecordRecoverer qui s'en charge, et ce test
        // dit que l'on compte dessus.
        recoverer("shop.payment.events.v1.dlt").accept(record(),
                wrapped(new IllegalStateException("panne")));

        assertThat(onlyEvent().getLevel()).isEqualTo(Level.ERROR);
    }

    private ILoggingEvent onlyEvent() {
        List<ILoggingEvent> events = appender.list;
        assertThat(events).hasSize(1);
        return events.getFirst();
    }
}
