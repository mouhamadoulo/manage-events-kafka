package com.formation.eda.kafka.outbox;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.annotation.Propagation;
import java.util.Arrays;
import java.lang.reflect.Modifier;
import java.lang.reflect.Method;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Ce qui arrive à une ligne qui échoue, et à celle qui n'y arrivera jamais.
 *
 * <p>Sans ce mécanisme, une seule ligne impossible à publier arrête son agrégat <b>pour
 * toujours</b> sans laisser de trace de la cause. Les cas sont réels dans ce dépôt : payload
 * refusé par {@code json.fail.invalid.schema=true}, {@code event_type} absent du registre,
 * sujet non enregistré au Schema Registry.
 */
class OutboxQuarantineTest {

    private static final int MAX_ATTEMPTS = 3;

    private RecordingRepository repository;
    private OutboxQuarantine quarantine;

    @BeforeEach
    void setUp() {
        repository = new RecordingRepository();
        quarantine = new OutboxQuarantine(repository, new OutboxProperties(
                java.time.Duration.ofMillis(500), 100, MAX_ATTEMPTS, java.time.Duration.ofDays(7),
                java.time.Duration.ofSeconds(1), java.time.Duration.ofMinutes(1),
                java.time.Duration.ZERO));
    }

    @Test
    @DisplayName("un echec incremente les tentatives et enregistre la cause")
    void aFailureIncrementsAttemptsAndRecordsTheCause() {
        quarantine.recordFailure(row(1, 0), new IllegalStateException("broker injoignable"));

        assertThat(repository.failures).hasSize(1);
        assertThat(repository.failures.get(0).id()).isEqualTo(1L);
        assertThat(repository.failures.get(0).cause()).contains("broker injoignable");
        assertThat(repository.quarantined).isEmpty();
    }

    @Test
    @DisplayName("une trace enorme est tronquee avant d'etre stockee")
    void ahugeStackTraceIsTruncatedBeforeBeingStored() {
        // Sans troncature, l'ecriture de l'erreur echoue elle-meme : la trace est perdue, et la
        // ligne reboucle sans jamais atteindre max-attempts.
        String enorme = "x".repeat(50_000);

        quarantine.recordFailure(row(1, 0), new IllegalStateException(enorme));

        assertThat(repository.failures.get(0).cause().length())
                .isLessThanOrEqualTo(OutboxQuarantine.MAX_ERROR_LENGTH);
    }

    @Test
    @DisplayName("la cause nommee est la racine, pas l'enveloppe")
    void thereportedCauseIsTheRootNotTheWrapper() {
        Exception root = new IllegalArgumentException("payload hors contrat");
        Exception wrapped = new RuntimeException("echec de publication", root);

        quarantine.recordFailure(row(1, 0), wrapped);

        // Une pile d'enveloppes ne dit rien a l'operateur. La racine, si.
        assertThat(repository.failures.get(0).cause()).contains("payload hors contrat");
    }

    @Test
    @DisplayName("atteindre max-attempts met la ligne en quarantaine")
    void reachingMaxAttemptsQuarantinesTheRow() {
        // La ligne a deja echoue MAX_ATTEMPTS - 1 fois : cet echec est le dernier.
        quarantine.recordFailure(row(1, MAX_ATTEMPTS - 1), new IllegalStateException("encore"));

        assertThat(repository.quarantined).containsExactly(1L);
    }

    @Test
    @DisplayName("sous le seuil, la ligne reste retentable")
    void belowTheThresholdTheRowStaysRetryable() {
        quarantine.recordFailure(row(1, MAX_ATTEMPTS - 2), new IllegalStateException("encore"));

        assertThat(repository.quarantined).isEmpty();
    }

    @Test
    @DisplayName("un type d'evenement inconnu est mis en quarantaine immediatement")
    void anUnknownEventTypeIsQuarantinedImmediately() {
        // Reessayer n'a aucun sens : le deploiement courant ne sait pas construire cet
        // evenement, et il ne le saura pas davantage dans 500 ms. Attendre max-attempts ne
        // ferait que retarder le signalement de dix tours.
        quarantine.recordFailure(row(1, 0),
                new TransactionalOutboxRowPublisher.UnknownEventTypeException("OrderShippedV7"));

        assertThat(repository.quarantined).containsExactly(1L);
    }

    @Test
    @DisplayName("un publisher occupe n'est pas un echec")
    void abusyPublisherIsNotAFailure() {
        // Une autre instance detient le verrou : rien n'a echoue, le tour suivant reessaiera.
        // Compter cela comme un echec enverrait des lignes saines en quarantaine.
        quarantine.recordFailure(row(1, 0), new TransactionalOutboxRowPublisher.PublisherBusyException());

        assertThat(repository.failures).isEmpty();
        assertThat(repository.quarantined).isEmpty();
    }

    @Test
    @DisplayName("un echec transitoire ne met JAMAIS la ligne en quarantaine")
    void atransientFailureNeverQuarantinesTheRow() {
        // Le defaut de P11-T7 : 22,7 s de broker coupe suffisaient a detruire un evenement
        // accepte en 202. Le budget de tentatives n'a aucun sens face a une panne d'infra —
        // il mesure une duree de panne, pas une malformation.
        quarantine.recordFailure(row(1, MAX_ATTEMPTS - 1), new org.apache.kafka.common.errors
                .TimeoutException("Topic shop.order.events.v1 not present in metadata after 2000 ms."));

        assertThat(repository.quarantined).isEmpty();
        assertThat(repository.failures).hasSize(1);
    }

    @Test
    @DisplayName("une panne longue ne quarantaine toujours pas, meme tres au-dela du seuil")
    void along0utageStillDoesNotQuarantineFarBeyondTheThreshold() {
        // Un redemarrage roulant de broker dure plus longtemps que maxAttempts x le delai :
        // c'est le cas NORMAL, pas le cas extreme.
        for (int tentative = 0; tentative < MAX_ATTEMPTS * 5; tentative++) {
            quarantine.recordFailure(row(1, tentative), new org.apache.kafka.common.errors
                    .TimeoutException("Topic non present"));
        }

        assertThat(repository.quarantined).isEmpty();
    }

    @Test
    @DisplayName("un echec transitoire reporte la ligne, un echec definitif ne la reporte pas")
    void atransientFailureDefersTheRowAndADefinitiveOneDoesNot() {
        quarantine.recordFailure(row(1, 1), new org.apache.kafka.common.errors
                .TimeoutException("Topic non present"));
        quarantine.recordFailure(row(2, 1), new IllegalStateException("bug applicatif"));

        // WHY le report ne vaut que pour le transitoire : une ligne definitive doit atteindre
        // maxAttempts VITE, pour etre signalee vite. La reporter retarderait son signalement.
        assertThat(repository.failures.get(0).nextAttemptAt()).isNotNull();
        assertThat(repository.failures.get(1).nextAttemptAt()).isNull();
    }

    @Test
    @DisplayName("un type d'evenement inconnu reste en quarantaine immediate malgre le report")
    void anUnknownEventTypeStaysImmediatelyQuarantinedDespiteTheDeferral() {
        // Regression : cet echec-la ne passe PAS par la frontiere transitoire.
        quarantine.recordFailure(row(1, 0),
                new TransactionalOutboxRowPublisher.UnknownEventTypeException("OrderShippedV7"));

        assertThat(repository.quarantined).containsExactly(1L);
    }

    private static OutboxRecord row(long id, int attempts) {
        return new OutboxRecord(id, "order-1", 1, "OrderPlaced", java.util.UUID.randomUUID(),
                "corr-1", "order-1", "shop.order.events.v1", "{\"a\":1}", attempts, null);
    }

    private record Failure(long id, String cause, java.time.Instant nextAttemptAt) {
    }

    private static final class RecordingRepository implements OutboxRepository {

        private final List<Failure> failures = new ArrayList<>();
        private final List<Long> quarantined = new ArrayList<>();

        @Override
        public long nextSequenceFor(String aggregateId) {
            throw new UnsupportedOperationException();
        }

        @Override
        public long insert(OutboxRecord record) {
            throw new UnsupportedOperationException();
        }

        @Override
        public java.util.OptionalLong lastPublishedSequence(String aggregateId) {
            return java.util.OptionalLong.empty();
        }

        @Override
        public List<OutboxRecord> pendingCandidates(int limit) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void recordFailure(long id, String cause, java.time.Instant nextAttemptAt) {
            failures.add(new Failure(id, cause, nextAttemptAt));
        }

        @Override
        public void quarantine(long id, String cause) {
            quarantined.add(id);
        }
    }

    @Test
    @DisplayName("les deux entrees publiques portent REQUIRES_NEW")
    void bothPublicEntriesAreRequiresNew() {
        // WHY ce test : le 2026-12-31, inserer une methode JUSTE AVANT `recordFailure` a glisse
        // le nouveau javadoc ENTRE son annotation et sa signature. L'annotation est restee la,
        // parfaitement lisible, mais elle portait desormais sur l'autre methode : recordFailure
        // n'avait plus de transaction a elle, donc sa trace d'echec aurait ete annulee avec la
        // transaction de publication — `attempts` n'augmentant jamais, la ligne aurait reboucle
        // pour toujours sans atteindre le seuil, ce que le javadoc de la methode decrit mot pour
        // mot. Aucun test ne pouvait le voir : les doubles de ce fichier appellent les methodes
        // SANS proxy Spring, donc sans transaction du tout, et le code compile.
        //
        // Le controle part des METHODES PUBLIQUES de la classe, et non d'une liste de noms : une
        // troisieme entree ajoutee demain est couverte sans qu'on y pense.
        List<Method> publiques = Arrays.stream(OutboxQuarantine.class.getDeclaredMethods())
                .filter(m -> Modifier.isPublic(m.getModifiers()))
                .filter(m -> !m.isSynthetic())
                .toList();

        assertThat(publiques).extracting(Method::getName)
                .containsExactlyInAnyOrder("recordFailure", "sequenceFellBehind");
        assertThat(publiques).allSatisfy(m -> {
            Transactional annotation = m.getAnnotation(Transactional.class);
            assertThat(annotation)
                    .as("%s ecrit apres l'echec de la transaction de publication : sans "
                            + "REQUIRES_NEW, son ecriture serait annulee avec elle", m.getName())
                    .isNotNull();
            assertThat(annotation.propagation()).isEqualTo(Propagation.REQUIRES_NEW);
        });
    }
}
