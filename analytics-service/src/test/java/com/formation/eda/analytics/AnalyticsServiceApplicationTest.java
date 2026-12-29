package com.formation.eda.analytics;

import com.formation.eda.analytics.infrastructure.stream.OrderEventsTopology;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.ApplicationContext;
import org.springframework.kafka.config.StreamsBuilderFactoryBean;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifie que le contexte Spring demarre, binder Kafka Streams compris.
 *
 * <p>Aucun broker requis : {@link OfflineStreamsTest} empeche le moteur Streams de demarrer.
 * Sans cela, ce test consommerait pour de vrai des que le broker du poste tourne.
 */
class AnalyticsServiceApplicationTest extends OfflineStreamsTest {

    @Autowired
    private ApplicationContext context;

    @Test
    void contextLoads() {
        assertThat(context.getBean(OrderEventsTopology.class)).isNotNull();
    }

    /**
     * Le binder a bien construit une topologie.
     *
     * <p>C'est le garde-fou de CABLAGE de cette tache. Une fonction qui n'est pas branchee ne
     * provoque aucune erreur : le service demarre, l'actuator repond {@code UP}, et rien n'est
     * consomme — le defaut se presente comme un topic vide, donc comme un probleme de
     * producteur. Meme famille que le {@code @Scheduled} sans {@code @EnableScheduling}
     * (CLAUDE.md §5) : l'absence de travail ne leve pas.
     */
    @Test
    void thetopologyIsActuallyWired() {
        assertThat(context.getBeansOfType(StreamsBuilderFactoryBean.class))
                .as("aucun StreamsBuilderFactoryBean : la fonction n'est pas branchee sur le "
                        + "binder, et le service tournerait sans rien consommer")
                .isNotEmpty();
    }
}
