package com.formation.eda.analytics;

import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.cloud.stream.binder.kafka.streams.StreamsBuilderFactoryManager;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

/**
 * Base des tests de contexte : le contexte complet, mais <b>aucun moteur Kafka Streams</b>.
 *
 * <p><b>Pourquoi neutraliser le MANAGER et pas le factory bean.</b> Premiere tentative :
 * {@code setAutoStartup(false)} sur chaque {@code StreamsBuilderFactoryBean}, via un
 * {@code BeanPostProcessor}. Les tests passaient. Ils consommaient quand meme : le groupe
 * {@code analytics-service} s'est retrouve avec des offsets commites en fin de log sur deux
 * partitions du vrai broker.
 *
 * <p>La raison est dans le bytecode de {@link StreamsBuilderFactoryManager#start()} : il
 * parcourt les factory beans du catalogue et appelle {@code StreamsBuilderFactoryBean.start()}
 * <b>directement</b>, sans jamais consulter {@code isAutoStartup()}. Le drapeau n'est lu que
 * par le cycle de vie de Spring, que le manager court-circuite. Un garde-fou qui ne garde rien
 * tout en ayant l'air de garder — la meme famille que la constante {@code LISTENED_STAGES}
 * de la phase 6 (CLAUDE.md §5), et le pire cas, puisqu'il fait croire la question reglee.
 *
 * <p>Le manager est donc remplace par un mock. Tout le reste du contexte est reel : les
 * factory beans sont construits, les bindings resolus, les proprietes lues — ce que les tests
 * de cablage verifient. Seul le demarrage du moteur disparait.
 *
 * <p>A verifier apres coup, et pas en lisant le code : apres un {@code mvn test}, le groupe
 * {@code analytics-service} ne doit avoir <b>aucun</b> offset commite.
 */
@SpringBootTest
@MockitoBean(types = StreamsBuilderFactoryManager.class)
public abstract class OfflineStreamsTest {
}
