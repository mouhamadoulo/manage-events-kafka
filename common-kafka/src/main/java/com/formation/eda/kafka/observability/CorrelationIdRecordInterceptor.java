package com.formation.eda.kafka.observability;

import com.formation.eda.events.EventHeaders;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.slf4j.MDC;
import org.springframework.kafka.listener.RecordInterceptor;

import java.nio.charset.StandardCharsets;

/**
 * Pose le {@code correlationId} du record dans le MDC, le temps du traitement (P11-T5).
 *
 * <p><b>Pourquoi, alors que la trace relie deja les six services.</b> Le {@code traceId} de
 * P11-T4 identifie une <i>execution</i> ; le {@code correlationId} identifie une <i>affaire</i>,
 * et les deux ne coincident pas. Rejouer un evenement depuis la DLT trois jours plus tard, ou
 * reprendre une saga expiree, produit une execution nouvelle — donc un {@code traceId} nouveau —
 * pour la meme affaire. Un operateur qui cherche « tout ce qui s'est passe pour cette commande »
 * veut le second. Et l'enveloppe le porte depuis la phase 1, ce que Jaeger ne sait pas lire.
 *
 * <p><b>WHY un {@link RecordInterceptor} et non un filtre dans chaque listener.</b> Meme
 * raisonnement que pour la deduplication : le point d'extension existe, il couvre tous les
 * listeners d'une fabrique, et il encadre le traitement des deux cotes — y compris les lignes
 * que spring-kafka lui-meme journalise.
 *
 * <h2>Les deux pieges de cette classe</h2>
 *
 * <p><b>Le MDC est par THREAD, et un thread de conteneur traite des milliers de records.</b> Ne
 * pas nettoyer ne laisse pas un champ vide : cela laisse le {@code correlationId} du record
 * PRECEDENT sur les lignes du suivant. Un journal faux est pire qu'un journal muet, et celui-ci
 * serait faux de facon plausible — l'identifiant existe, il designe une vraie commande, ce n'est
 * simplement pas la bonne. D'ou {@link #afterRecord}, appele apres succes <b>comme</b> apres
 * echec, et {@link #clearThreadState} en filet.
 *
 * <p><b>Et il faut nettoyer meme quand on n'a rien pose.</b> Un record sans header laisse le MDC
 * intact ; si le precedent y avait laisse quelque chose, l'absence de nettoyage transforme un
 * header manquant en identifiant errone. {@code remove} sur une cle absente ne coute rien : le
 * nettoyage est donc inconditionnel, contrairement a la pose.
 */
public class CorrelationIdRecordInterceptor implements RecordInterceptor<String, Object> {

    /**
     * La cle du MDC, donc le nom du champ dans le journal JSON.
     *
     * <p>Identique au nom du header : les deux designent la meme chose, et un nom different
     * obligerait a le traduire mentalement en lisant un journal a cote d'un message.
     */
    public static final String MDC_KEY = EventHeaders.CORRELATION_ID;

    @Override
    public ConsumerRecord<String, Object> intercept(ConsumerRecord<String, Object> record,
            Consumer<String, Object> consumer) {
        // WHY lire le HEADER et non le payload : un record dont la deserialisation a echoue n'a
        // pas de payload — et c'est precisement le record qu'on cherchera dans le journal.
        Header header = record.headers().lastHeader(EventHeaders.CORRELATION_ID);
        if (header != null && header.value() != null) {
            String correlationId = new String(header.value(), StandardCharsets.UTF_8);
            if (!correlationId.isBlank()) {
                // WHY assainir : la valeur vient d'un producteur, et elle va etre RENDUE dans une
                // ligne de journal. Un saut de ligne y forgerait une seconde ligne — defaut deja
                // paye en phase 9 sur le `sku`, ou une ligne de journal sert de PREUVE.
                MDC.put(MDC_KEY, LogSafe.oneLine(correlationId));
            }
        }
        return record;
    }

    @Override
    public void afterRecord(ConsumerRecord<String, Object> record, Consumer<String, Object> consumer) {
        // Appele apres succes comme apres echec, et AUSSI quand un intercepteur precedent a rendu
        // null (verifie au bytecode du conteneur : la branche « record saute » acquitte, appelle
        // success() puis afterRecord()). C'est ce qui rend le nettoyage sur : il n'existe pas de
        // chemin ou le record est traite sans que cette methode ne soit appelee.
        MDC.remove(MDC_KEY);
    }

    @Override
    public void clearThreadState(Consumer<?, ?> consumer) {
        // Filet : appele quand le conteneur rend la main sur le thread. Redondant avec
        // afterRecord dans le cas normal, et c'est voulu — la redondance est le filet.
        MDC.remove(MDC_KEY);
    }
}
