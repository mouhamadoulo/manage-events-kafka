package com.formation.eda.kafka.reliability;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;

import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@DisplayName("ConsumerIsolationLevelValidator")
class ConsumerIsolationLevelValidatorTest {

    private static ConsumerIsolationLevelValidator validatorFor(String isolationLevel) {
        Map<String, Object> configs = new HashMap<>();
        configs.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        if (isolationLevel != null) {
            configs.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, isolationLevel);
        }
        ConsumerFactory<String, String> factory = new DefaultKafkaConsumerFactory<>(configs);
        return new ConsumerIsolationLevelValidator(() -> factory);
    }

    @Test
    @DisplayName("le defaut de Kafka est refuse : il livre les records abandonnes")
    void theKafkaDefaultIsRejected() {
        // WHY ce cas d'abord : l'absence de la propriete est le cas REEL. Personne n'ecrit
        // read_uncommitted a la main ; on oublie simplement la ligne, et Kafka comme Boot
        // choisissent read_uncommitted sans un mot.
        assertThatThrownBy(() -> validatorFor(null).validate())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("le defaut (read_uncommitted)")
                .hasMessageContaining("propriete de LECTURE")
                .hasMessageContaining("spring.kafka.consumer.isolation-level");
    }

    @Test
    @DisplayName("read_uncommitted pose explicitement est refuse aussi")
    void anExplicitReadUncommittedIsRejected() {
        assertThatThrownBy(() -> validatorFor("read_uncommitted").validate())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("'read_uncommitted'");
    }

    @Test
    @DisplayName("read_committed passe")
    void readCommittedPasses() {
        ConsumerIsolationLevelValidator validator = validatorFor("read_committed");

        validator.start();

        assertThat(validator.isRunning()).isTrue();
    }

    @Test
    @DisplayName("la liaison relachee de Boot est acceptee : READ-COMMITTED vaut read_committed")
    void bootRelaxedBindingSpellingsAreAccepted() {
        // WHY : Boot lie un enum, donc 'read-committed' (tiret) et 'READ_COMMITTED' sont des
        // ecritures legitimes de la meme valeur. Un garde-fou qui comparerait la chaine brute
        // refuserait une configuration correcte — un faux positif qui coute plus cher que le
        // defaut qu'il cherche, puisqu'il empeche le service de demarrer.
        validatorFor("READ-COMMITTED").validate();
        validatorFor("  read_committed  ").validate();
    }

    @Test
    @DisplayName("la fabrique n'est resolue que dans start(), jamais au constructeur")
    void theConsumerFactoryIsOnlyResolvedWhenStarting() {
        // WHY : DefaultLifecycleProcessor.doStart demarre d'abord les DEPENDANCES du bean, quelle
        // que soit leur phase. Une fabrique injectee au constructeur serait une dependance
        // declaree, donc demarree avant la verification. Le Supplier est ce qui garde la phase
        // maitresse de l'ordre (piege paye en P6-T9 sur RetryStageWiringValidator).
        boolean[] resolved = {false};
        ConsumerIsolationLevelValidator validator = new ConsumerIsolationLevelValidator(() -> {
            resolved[0] = true;
            return new DefaultKafkaConsumerFactory<>(
                    Map.of(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed"));
        });

        assertThat(resolved[0]).as("rien ne doit etre resolu a la construction").isFalse();

        validator.start();

        assertThat(resolved[0]).isTrue();
    }
}
