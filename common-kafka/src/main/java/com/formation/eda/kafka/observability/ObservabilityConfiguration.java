package com.formation.eda.kafka.observability;

import io.micrometer.tracing.Tracer;
import io.micrometer.tracing.propagation.Propagator;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Les beans d'observabilite partages par les six services (P11-T4).
 *
 * <p><b>WHY une configuration a part, importee par les deux autres.</b> {@link TracePropagation}
 * est utilisee par l'outbox (quatre services) <b>et</b> par le rejeu depuis la DLT
 * (notification-service, qui n'importe pas l'outbox). La declarer dans l'une ou l'autre
 * laisserait un service sans le bean ; la declarer dans les deux serait une declaration
 * parallele de plus, a tenir a la main. Spring dedoublonne les {@code @Import}, donc une
 * configuration importee par les deux donne le bean exactement une fois, quel que soit le
 * sous-ensemble importe par un service — y compris un service futur qui n'importerait que l'une
 * des deux.
 */
@Configuration(proxyBeanMethods = false)
public class ObservabilityConfiguration {

    /**
     * WHY {@code ObjectProvider} : {@code common-kafka} est importe par les six services, et rien
     * n'oblige un service a avoir du tracing. Exiger {@code Tracer} empecherait de demarrer un
     * service qui n'en a pas — meme choix que pour {@code MeterRegistry} en P11-T1. Sans tracing,
     * la propagation devient muette et l'outbox continue de publier.
     */
    /**
     * WHY ici et non dans {@code ConsumerReliabilityConfiguration}, ou il est utilise : il
     * appartient a l'observabilite, pas a la fiabilite. La configuration de fiabilite l'INJECTE,
     * ce qui rend la dependance visible dans sa signature plutot que cachee dans un {@code new}.
     */
    @Bean
    CorrelationIdRecordInterceptor correlationIdRecordInterceptor() {
        return new CorrelationIdRecordInterceptor();
    }

    @Bean
    TracePropagation tracePropagation(ObjectProvider<Tracer> tracers,
            ObjectProvider<Propagator> propagators) {
        return new TracePropagation(tracers.getIfAvailable(), propagators.getIfAvailable());
    }
}
