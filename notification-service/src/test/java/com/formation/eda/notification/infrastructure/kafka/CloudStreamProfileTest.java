package com.formation.eda.notification.infrastructure.kafka;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.env.YamlPropertySourceLoader;
import org.springframework.core.env.PropertySource;
import org.springframework.core.io.ClassPathResource;

import java.io.IOException;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Garde le profil {@code cloud-stream}, qu'aucun autre test ne regarde.
 *
 * <p><b>Pourquoi ce test existe.</b> Ce profil est le banc de comparaison entre le modele
 * {@code @KafkaListener} et le modele fonctionnel de Spring Cloud Stream (ADR-002). Personne ne
 * le lance : il est la pour etre lu et compare. Il a donc garde pendant trois phases un
 * {@code json.value.type} epingle a {@code OrderPlaced}, alors que {@code shop.order.events.v1}
 * porte trois types depuis P6-T5 — le defaut exact deja paye en P6-T6 sur le profil principal, et
 * consigne en CLAUDE.md §5 sous « ajouter un type a un topic ne touche a aucune ligne du code de
 * ses consumers ». Corrige en P9-T2.
 *
 * <p><b>Pourquoi il ne monte pas de contexte Spring.</b> Activer ce profil creerait de vrais
 * consumers sur un topic metier des que le broker du poste tourne. P9-T1 a deja paye cette
 * facture une fois ({@code setAutoStartup(false)} qui ne neutralisait rien, le groupe
 * {@code analytics-service} s'etant retrouve avec des offsets commites en fin de log). Un test
 * qui ne fait que lire un fichier de configuration n'a aucune raison de demarrer quoi que ce
 * soit : il charge le YAML directement.
 */
@DisplayName("profil cloud-stream de notification-service")
class CloudStreamProfileTest {

    private static final String CONSUMER_PROPS =
            "spring.cloud.stream.kafka.binder.consumer-properties.";

    private PropertySource<?> profile() throws IOException {
        List<PropertySource<?>> sources = new YamlPropertySourceLoader()
                .load("cloud-stream", new ClassPathResource("application-cloud-stream.yml"));
        assertThat(sources).as("le profil cloud-stream doit etre sur le classpath").isNotEmpty();
        return sources.getFirst();
    }

    @Test
    @DisplayName("aiguille sur eventType, et n'epingle AUCUNE classe")
    void theValueDeserializerRoutesOnEventType() throws IOException {
        PropertySource<?> profile = profile();

        assertThat(profile.getProperty(CONSUMER_PROPS + "value.deserializer"))
                .as("""
                        le deserialiseur doit aiguiller sur l'en-tete eventType. \
                        shop.order.events.v1 porte OrderPlaced, OrderCancelled et OrderCompleted : \
                        un deserialiseur qui ne sait construire qu'une classe fait partir les deux \
                        autres en DLT en se faisant passer pour une panne.""")
                .isEqualTo("com.formation.eda.kafka.json.EventTypeRoutingDeserializer");

        assertThat(profile.getProperty(CONSUMER_PROPS + "json.value.type"))
                .as("""
                        json.value.type ne designe qu'UNE classe : le reposer annulerait \
                        l'aiguillage sans provoquer la moindre erreur au demarrage.""")
                .isNull();
    }

    @Test
    @DisplayName("valide le contrat a la lecture et tolere les champs ajoutes")
    void theSchemaContractIsStillEnforced() throws IOException {
        PropertySource<?> profile = profile();

        // WHY: defaut false. Sans cela un message hors contrat est accepte en silence.
        assertThat(profile.getProperty(CONSUMER_PROPS + "json.fail.invalid.schema"))
                .isEqualTo(true);

        // WHY: defaut true. A false, un consumer qui n'a pas encore le nouveau schema ignore les
        // champs ajoutes — c'est ce qui rend l'evolution BACKWARD supportable (P2-T5).
        assertThat(profile.getProperty(CONSUMER_PROPS + "json.fail.unknown.properties"))
                .isEqualTo(false);
    }

    private static final String GENERIC = "spring.cloud.stream.bindings.onOrderPlaced-in-0.consumer.";
    private static final String KAFKA = "spring.cloud.stream.kafka.bindings.onOrderPlaced-in-0.consumer.";

    /**
     * Les deux reglages de binding de ce fichier etaient exactement <b>permutes</b>, et donc tous
     * deux sans aucun effet (P9-T2).
     *
     * <p>Le binder lit chaque cle dans une classe differente, et ignore en silence celle qui
     * n'appartient pas a la branche ou elle est posee. Verifie par {@code javap} :
     * {@code useNativeDecoding} n'existe que sur {@code ConsumerProperties} (branche generique,
     * 2 occurrences, 0 cote Kafka) et {@code startOffset} que sur
     * {@code KafkaConsumerProperties} (branche Kafka, 2 occurrences, 0 cote generique).
     *
     * <p>Ce que cela coutait si le profil tournait : il ne serait pas parti du debut du topic, et
     * le {@code MessageConverter} de Spring Messaging aurait tente de convertir un payload
     * precede de l'octet 0 et de l'id du schema — les 5 octets parasites que le commentaire du
     * fichier dit justement vouloir eviter. Aucune erreur de demarrage dans les deux cas : une
     * configuration ne se compile pas.
     *
     * <p>Le test epingle donc les deux chemins <b>et</b> l'absence aux mauvais : sans ce second
     * volet, un rangement bien intentionne pourrait les redeplacer sans rien casser de visible.
     */
    @Test
    @DisplayName("chaque reglage est dans la branche que le binder lit")
    void theBindingPropertiesSitInTheBranchTheirClassBindsTo() throws IOException {
        PropertySource<?> profile = profile();

        assertThat(profile.getProperty(GENERIC + "use-native-decoding"))
                .as("useNativeDecoding vit sur ConsumerProperties, donc sous .bindings")
                .isEqualTo(true);
        assertThat(profile.getProperty(KAFKA + "use-native-decoding"))
                .as("sous .kafka.bindings, KafkaConsumerProperties ne la porte pas : inerte")
                .isNull();

        assertThat(profile.getProperty(KAFKA + "start-offset"))
                .as("startOffset vit sur KafkaConsumerProperties, donc sous .kafka.bindings")
                .isEqualTo("earliest");
        assertThat(profile.getProperty(GENERIC + "start-offset"))
                .as("sous .bindings, ConsumerProperties ne la porte pas : inerte")
                .isNull();
    }
}
