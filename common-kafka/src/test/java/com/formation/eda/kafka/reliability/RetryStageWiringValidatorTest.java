package com.formation.eda.kafka.reliability;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.ListenerContainerRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;

import java.time.Duration;
import java.util.Arrays;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Le cablage des etages de retry, verifie au demarrage contre le registre des conteneurs.
 *
 * <p>Ces tests remplacent la constante {@code LISTENED_STAGES = 2} que les cinq services
 * portaient chacun de leur cote. Le defaut qu'ils attrapent et qu'elle ne pouvait pas attraper :
 * un nombre juste et des topics faux.
 */
class RetryStageWiringValidatorTest {

    private static final String ORDER = "shop.order.events.v1";
    private static final String PAYMENT = "shop.payment.events.v1";

    private static final ConsumerReliabilityProperties DEUX_ETAGES =
            new ConsumerReliabilityProperties(
                    List.of(Duration.ofSeconds(5), Duration.ofSeconds(30)),
                    2, Duration.ofMillis(200), 2.0, Duration.ofMillis(50));

    @Test
    @DisplayName("un topic metier avec ses deux etages passe")
    void aCompleteTopicPasses() {
        assertThatCode(() -> validator(DEUX_ETAGES,
                ORDER, ORDER + ".retry-1", ORDER + ".retry-2").validate())
                .doesNotThrowAnyException();
    }

    @Test
    @DisplayName("un etage declare sans listener echoue au demarrage, et le message le nomme")
    void aDeclaredStageWithoutListenerFails() {
        // Le cas le plus grave : un echec dans .retry-1 est republie vers .retry-2, qui existe
        // dans l'infra mais que personne ne lit. Le message y dort pour toujours.
        assertThatThrownBy(() -> validator(DEUX_ETAGES, ORDER, ORDER + ".retry-1").validate())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(ORDER + ".retry-2")
                .hasMessageContaining("partition bloquee");
    }

    @Test
    @DisplayName("un listener sur un etage sans delai declare echoue aussi")
    void aListenedStageWithoutDelayFails() {
        // Le symetrique : delayOfStage(3) leverait a CHAQUE record, et tout .retry-3 partirait
        // en DLT en se faisant passer pour une panne.
        assertThatThrownBy(() -> validator(DEUX_ETAGES,
                ORDER, ORDER + ".retry-1", ORDER + ".retry-2", ORDER + ".retry-3").validate())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(ORDER + ".retry-3")
                .hasMessageContaining("aucun delai n'est declare");
    }

    @Test
    @DisplayName("deux topics metier : celui dont il manque un etage est nomme, l'autre non")
    void onlyTheIncompleteTopicIsReported() {
        // LE defaut que la constante ne pouvait pas voir. Ce service ecoute 2 topics et declare
        // 4 methodes de retry sur 4 attendues... mais pas les bonnes : deux pour l'un, zero pour
        // l'autre. Un compte d'etages vaut 2 des deux cotes, et tout a l'air juste.
        assertThatThrownBy(() -> validator(DEUX_ETAGES,
                ORDER, ORDER + ".retry-1", ORDER + ".retry-2",
                PAYMENT, PAYMENT + ".retry-1").validate())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(PAYMENT + ".retry-2")
                .hasMessageNotContaining(ORDER + ".retry-1")
                .hasMessageNotContaining(ORDER + ".retry-2");
    }

    @Test
    @DisplayName("aucun listener enregistre : rien a verifier")
    void noListenerAtAllIsNotAFailure() {
        // Le profil cloud-stream de notification-service est volontairement nu : c'est le temoin
        // de l'experience P4-T6. Exiger des etages la casserait.
        assertThatCode(() -> validator(DEUX_ETAGES).validate()).doesNotThrowAnyException();
    }

    @Test
    @DisplayName("un dead letter topic ecoute n'est pas compte comme un etage")
    void deadLetterTopicsAreIgnored() {
        // stageOf rend -1 pour une DLT. La compter rendrait le cablage « incomplet » des qu'un
        // service relirait sa DLT, alors qu'une DLT n'a pas d'echeance a respecter.
        assertThatCode(() -> validator(DEUX_ETAGES,
                ORDER, ORDER + ".retry-1", ORDER + ".retry-2", ORDER + ".dlt").validate())
                .doesNotThrowAnyException();
    }

    @Test
    @DisplayName("des etages ecoutes sans leur topic metier n'exigent rien")
    void retryStagesWithoutTheirMainTopicAreNotRequiredToBeComplete() {
        // Un service qui ne reprendrait que des reessais n'existe pas dans ce depot. L'exiger
        // inventerait une regle que rien ne justifie, et ferait echouer un cablage legitime.
        assertThatCode(() -> validator(DEUX_ETAGES, ORDER + ".retry-1").validate())
                .doesNotThrowAnyException();
    }

    @Test
    @DisplayName("un conteneur sans liste de topics (abonnement par motif) est ignore")
    void containersWithoutAnExplicitTopicListAreSkipped() {
        // getTopics() rend null quand le conteneur s'abonne par topicPattern ou par
        // topicPartitions. Lire la liste sans se garder la ferait echouer sur un NPE au
        // demarrage, donc transformerait une verification en panne.
        MessageListenerContainer patternContainer = mock(MessageListenerContainer.class);
        ContainerProperties properties = mock(ContainerProperties.class);
        when(properties.getTopics()).thenReturn(null);
        when(patternContainer.getContainerProperties()).thenReturn(properties);

        ListenerContainerRegistry registry = mock(ListenerContainerRegistry.class);
        when(registry.getAllListenerContainers()).thenReturn(List.of(patternContainer));

        assertThatCode(() -> new RetryStageWiringValidator(() -> registry, DEUX_ETAGES).validate())
                .doesNotThrowAnyException();
    }

    /** Un conteneur par topic, comme spring-kafka en cree un par methode {@code @KafkaListener}. */
    private static RetryStageWiringValidator validator(ConsumerReliabilityProperties props,
                                                       String... topics) {
        List<MessageListenerContainer> containers = Arrays.stream(topics)
                .map(RetryStageWiringValidatorTest::containerFor)
                .toList();

        ListenerContainerRegistry registry = mock(ListenerContainerRegistry.class);
        when(registry.getAllListenerContainers()).thenReturn(containers);
        return new RetryStageWiringValidator(() -> registry, props);
    }

    private static MessageListenerContainer containerFor(String topic) {
        MessageListenerContainer container = mock(MessageListenerContainer.class);
        when(container.getContainerProperties()).thenReturn(new ContainerProperties(topic));
        return container;
    }
}
