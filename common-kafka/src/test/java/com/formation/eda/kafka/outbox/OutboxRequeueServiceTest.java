package com.formation.eda.kafka.outbox;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * La reprise d'une ligne mise en quarantaine, sans base.
 *
 * <p>Ce qui se verifie ici est ce que le SQL ne dit pas : <b>quand la reprise est refusee</b>.
 * Une quarantaine n'est pas une file d'attente — c'est une decision, et la defaire republie des
 * evenements. Les trois refus sont donc le contenu de cette classe ; le succes n'en est que le
 * cas restant.
 */
class OutboxRequeueServiceTest {

    private FakeRepository repository;
    private OutboxRequeueService service;

    @BeforeEach
    void setUp() {
        repository = new FakeRepository();
        service = new OutboxRequeueService(repository);
    }

    @Test
    @DisplayName("une ligne introuvable est refusee")
    void anUnknownRowIsRefused() {
        OutboxRequeueService.RequeueReport rapport = service.requeue(404L);

        assertThat(rapport.requeued()).isFalse();
        assertThat(rapport.reason()).contains("introuvable");
        assertThat(repository.requeued).isEmpty();
    }

    @Test
    @DisplayName("une ligne qui n'est pas en quarantaine est refusee")
    void aRowThatIsNotQuarantinedIsRefused() {
        // WHY un refus et non un succes muet : repondre « c'est fait » sur une ligne qui n'avait
        // rien a defaire ferait croire a l'operateur qu'il a debloque quelque chose. Le reflexe
        // suivant est de rafraichir et de conclure que la reprise ne marche pas.
        repository.rows.add(row(7, "SKU-1", 3, null, null));

        OutboxRequeueService.RequeueReport rapport = service.requeue(7);

        assertThat(rapport.requeued()).isFalse();
        assertThat(rapport.reason()).contains("pas en quarantaine");
        assertThat(repository.requeued).isEmpty();
    }

    @Test
    @DisplayName("une ligne deja publiee n'est jamais rouverte")
    void aPublishedRowIsNeverReopened() {
        // Une ligne publiee ET marquee en quarantaine ne devrait pas exister, mais la rouvrir
        // republierait l'evenement une seconde fois : le consumer le dedupliquerait, et c'est
        // exactement la propriete sur laquelle il ne faut pas se reposer depuis l'exterieur.
        repository.rows.add(row(8, "SKU-1", 3, Instant.now(), Instant.now()));

        OutboxRequeueService.RequeueReport rapport = service.requeue(8);

        assertThat(rapport.requeued()).isFalse();
        assertThat(rapport.reason()).contains("deja publiee");
        assertThat(repository.requeued).isEmpty();
    }

    @Test
    @DisplayName("une sequence retombee sous la marque de progres est refusee, avec ses chiffres")
    void aSequenceBelowItsProgressMarkIsRefused() {
        // Le refus qui justifie ce service. Remettre cette ligne en attente serait inutile ET
        // trompeur : le publisher la condamnerait de nouveau au tour suivant — en 500 ms — par
        // le garde-fou de sequence, et l'operateur verrait la quarantaine « revenir toute
        // seule ». Le controle se derive du FAIT (la marque de progres), jamais du texte de
        // last_error : une reprise ne doit pas dependre d'une chaine de caracteres.
        repository.rows.add(row(9, "SKU-9", 1, Instant.now(), null));
        repository.progress.put("SKU-9", 6L);

        OutboxRequeueService.RequeueReport rapport = service.requeue(9);

        assertThat(rapport.requeued()).isFalse();
        assertThat(rapport.reason())
                .as("le refus doit porter les deux chiffres, sinon il n'apprend rien")
                .contains("1").contains("6");
        assertThat(repository.requeued).isEmpty();
    }

    @Test
    @DisplayName("une ligne en quarantaine dont la sequence tient est remise en attente")
    void aQuarantinedRowWhoseSequenceHoldsIsRequeued() {
        repository.rows.add(row(10, "SKU-1", 3, Instant.now(), null));
        repository.progress.put("SKU-1", 2L);

        OutboxRequeueService.RequeueReport rapport = service.requeue(10);

        assertThat(rapport.requeued()).isTrue();
        assertThat(repository.requeued).containsExactly(10L);
        assertThat(rapport.previousError())
                .as("la cause de la condamnation doit survivre dans le rapport : la colonne, elle,"
                        + " est effacee, sinon une ligne de nouveau en attente porterait une erreur")
                .isEqualTo("TimeoutException : Topic ... not present in metadata");
        assertThat(rapport.previousAttempts()).isEqualTo(10);
    }

    @Test
    @DisplayName("un agregat neuf, sans marque de progres, ne bloque pas la reprise")
    void anAggregateWithoutAProgressMarkDoesNotBlockRequeue() {
        // Pas de marque : la sequence 1 est bien celle qu'on attend. Un refus ici empecherait de
        // reprendre le tout premier evenement d'un agregat — le cas le plus frequent apres une
        // panne de broker, puisque c'est l'OrderPlaced qui ouvre la saga.
        repository.rows.add(row(11, "SKU-NEUF", 1, Instant.now(), null));

        assertThat(service.requeue(11).requeued()).isTrue();
    }

    @Test
    @DisplayName("le endpoint traduit les trois verdicts en 200, 404 et 409")
    void theEndpointMapsTheThreeOutcomes() {
        // Le controleur est teste ICI, par le VRAI service sur le meme double : un test qui
        // simulerait le service ne verifierait que le switch, c'est-a-dire la seule partie qui
        // ne peut pas se tromper. Ce qui compte est qu'un refus d'ETAT ne sorte pas en 400 —
        // l'operateur chercherait alors l'erreur dans son appel, et non dans la base.
        OutboxAdminController controleur = new OutboxAdminController(service);
        repository.rows.add(row(20, "SKU-1", 3, Instant.now(), null));
        repository.progress.put("SKU-1", 2L);
        repository.rows.add(row(21, "SKU-1", 4, null, null));

        assertThat(controleur.requeue(new OutboxAdminController.RequeueBody(20L)).getStatusCode())
                .isEqualTo(org.springframework.http.HttpStatus.OK);
        assertThat(controleur.requeue(new OutboxAdminController.RequeueBody(404L)).getStatusCode())
                .as("une ligne absente est un 404, pas un conflit")
                .isEqualTo(org.springframework.http.HttpStatus.NOT_FOUND);
        assertThat(controleur.requeue(new OutboxAdminController.RequeueBody(21L)).getStatusCode())
                .as("une ligne qui n'est pas en quarantaine existe : son ETAT interdit l'action")
                .isEqualTo(org.springframework.http.HttpStatus.CONFLICT);
    }

    @Test
    @DisplayName("un id absent du corps est une erreur de requete, pas un 404")
    void aMissingIdIsABadRequest() {
        OutboxAdminController controleur = new OutboxAdminController(service);

        assertThatThrownBy(() -> controleur.requeue(new OutboxAdminController.RequeueBody(null)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("id est obligatoire");
        assertThat(controleur.onInvalidRequest(new IllegalArgumentException("limit doit etre >= 1"))
                .getStatusCode())
                .isEqualTo(org.springframework.http.HttpStatus.BAD_REQUEST);
    }

    @Test
    @DisplayName("limit est borne des DEUX cotes")
    void theLimitIsBoundedOnBothSides() {
        // Le plancher protege d'un appel absurde, le plafond d'un appel HOSTILE : limit vient
        // d'un parametre de requete, et la methode charge chaque ligne en memoire puis les
        // serialise. Sur un service bloque, la table en porte des milliers.
        assertThatThrownBy(() -> service.quarantined(0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> service.quarantined(OutboxRequeueService.MAX_ROWS_PER_CALL + 1))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(String.valueOf(OutboxRequeueService.MAX_ROWS_PER_CALL));
        assertThat(service.quarantined(OutboxRequeueService.MAX_ROWS_PER_CALL)).isEmpty();
    }

    @Test
    @DisplayName("la route HTTP est optionnelle, et ABSENTE par defaut")
    void theHttpRouteIsOffByDefault() throws Exception {
        // Derive du FAIT — l'annotation portee par la methode @Bean — et non d'une declaration
        // parallele. Ces deux routes republient des evenements metier sans authentification :
        // le defaut doit etre de ne pas les avoir. matchIfMissing a false est la moitie qui
        // compte, et c'est celle qu'une refactorisation « simplifions » emporterait.
        ConditionalOnProperty garde = OutboxConfiguration.class
                .getDeclaredMethod("outboxAdminController", OutboxRequeueService.class)
                .getAnnotation(ConditionalOnProperty.class);

        assertThat(garde).as("la route doit rester conditionnelle").isNotNull();
        assertThat(garde.value()).containsExactly("eda.outbox.admin.enabled");
        assertThat(garde.matchIfMissing()).as("une cle absente vaut desactive").isFalse();
    }

    @Test
    @DisplayName("la vue d'une ligne ne porte PAS le payload")
    void theRowViewCarriesNoPayload() {
        // Cette vue part dans une reponse HTTP, et le payload d'un evenement metier porte un
        // client, des articles et un montant. Le controle se derive des COMPOSANTS du record :
        // un champ ajoute demain par commodite le ferait echouer, ce qui est le but.
        assertThat(OutboxRowState.class.getRecordComponents())
                .extracting(java.lang.reflect.RecordComponent::getName)
                .containsExactly("id", "aggregateId", "aggregateSequence", "eventType",
                        "attempts", "lastError", "quarantinedAt", "publishedAt");
    }

    private static OutboxRowState row(long id, String aggregateId, long sequence,
                                      Instant quarantinedAt, Instant publishedAt) {
        return new OutboxRowState(id, aggregateId, sequence, "StockReserved", 10,
                "TimeoutException : Topic ... not present in metadata", quarantinedAt, publishedAt);
    }

    private static final class FakeRepository implements OutboxRepository {

        private final List<OutboxRowState> rows = new ArrayList<>();
        private final java.util.Map<String, Long> progress = new java.util.HashMap<>();
        private final List<Long> requeued = new ArrayList<>();

        @Override
        public List<OutboxRowState> quarantinedRows(int limit) {
            // Le double rend CE que la vue promet : les lignes condamnees, bornees. Sans cet
            // override, la methode par defaut de l'interface leve, et le test du plafond
            // echouait sur la preparation plutot que sur ce qu'il mesure.
            return rows.stream()
                    .filter(ligne -> ligne.quarantinedAt() != null)
                    .limit(limit)
                    .toList();
        }

        @Override
        public long nextSequenceFor(String aggregateId) {
            throw new UnsupportedOperationException();
        }

        @Override
        public long insert(OutboxRecord record) {
            throw new UnsupportedOperationException();
        }

        @Override
        public OptionalLong lastPublishedSequence(String aggregateId) {
            Long mark = progress.get(aggregateId);
            return mark == null ? OptionalLong.empty() : OptionalLong.of(mark);
        }

        @Override
        public List<OutboxRecord> pendingCandidates(int limit) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Optional<OutboxRowState> rowState(long id) {
            return rows.stream().filter(r -> r.id() == id).findFirst();
        }

        @Override
        public boolean requeue(long id) {
            requeued.add(id);
            return true;
        }
    }
}
