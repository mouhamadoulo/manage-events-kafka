package com.formation.eda.analytics.infrastructure.stream;

import com.formation.eda.events.Topics;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.ApplicationContext;

import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Garde-fous de CONFIGURATION.
 *
 * <p>Une configuration ne se compile pas. Rien d'autre qu'un test ne garde ces quatre faits, et
 * chacun casse en silence : le service demarre, repond {@code UP}, et ne fait pas son travail.
 */
class StreamWiringTest extends com.formation.eda.analytics.OfflineStreamsTest {

    @Autowired
    private ApplicationContext context;

    /**
     * Le nom declare dans {@code spring.cloud.function.definition} designe une vraie fonction.
     *
     * <p>C'est le couplage discret signale dans le javadoc de {@link OrderEventsTopology} :
     * renommer la methode {@code @Bean} ne casse aucune compilation, mais la definition pointe
     * alors dans le vide et plus rien n'est consomme. Ce test fait echouer le build a la place.
     */
    @Test
    void thedeclaredFunctionExists() {
        String definition = context.getEnvironment()
                .getProperty("spring.cloud.function.definition");

        assertThat(definition)
                .as("spring.cloud.function.definition absent : avec plusieurs beans "
                        + "fonctionnels, le binder ne saurait pas lequel brancher")
                .isNotBlank();
        assertThat(context.containsBean(definition))
                .as("spring.cloud.function.definition vaut '%s', mais aucun bean ne porte ce "
                        + "nom : la fonction a ete renommee sans la configuration", definition)
                .isTrue();
        assertThat(context.getBean(definition)).isInstanceOf(Consumer.class);
    }

    /**
     * Le binding d'entree vise le topic metier, par la constante partagee.
     *
     * <p>Une faute de frappe ici ne cree pas de topic fantome — le broker refuse la creation
     * implicite — mais elle fait echouer la consommation, pas le demarrage.
     */
    @Test
    void thebindingReadsTheOrderEventsTopic() {
        assertThat(context.getEnvironment().getProperty(
                "spring.cloud.stream.bindings.orderEventsAnalytics-in-0.destination"))
                .isEqualTo(Topics.ORDER_EVENTS);
    }

    /**
     * Le serde de valeur est celui qui AIGUILLE sur le type.
     *
     * <p>Y substituer {@code KafkaJsonSchemaSerde} compile, demarre, et marche tant que le topic
     * ne porte qu'un type. Le jour ou il en porte deux — c'est deja le cas depuis la phase 6 —
     * un evenement valide leve et se fait passer pour une panne (CLAUDE.md §5). Le test fige
     * donc la classe, pas seulement la presence d'un serde.
     */
    @Test
    void thevalueSerdeRoutesOnEventType() {
        assertThat(context.getEnvironment().getProperty(
                "spring.cloud.stream.kafka.streams.binder.configuration.default.value.serde"))
                .isEqualTo(DomainEventSerde.class.getName());
    }

    /**
     * Le service est lie au loopback (CLAUDE.md §1).
     *
     * <p>Il a ete le seul des six a ne pas l'etre, parce qu'il n'avait aucun endpoint quand la
     * regle a ete posee. Un module sans endpoint ne se remarque pas dans une revue : d'ou ce
     * test, qui tiendra quand P9-T6 exposera les Interactive Queries.
     */
    @Test
    void theserverStaysOnLoopback() {
        assertThat(context.getEnvironment().getProperty("server.address"))
                .isEqualTo("127.0.0.1");
    }
}
