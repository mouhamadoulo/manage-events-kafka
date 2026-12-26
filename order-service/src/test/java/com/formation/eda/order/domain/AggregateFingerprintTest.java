package com.formation.eda.order.domain;

import com.formation.eda.events.order.OrderChannel;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * L'empreinte de forme d'un agregat (P8-T7).
 *
 * <p>Ce test porte sur la propriete qui rend les photographies sures : <b>la forme change,
 * l'empreinte change</b>. On ne peut pas l'eprouver en modifiant {@link Order}, donc la fonction est
 * generique sur une {@code Class} et les cas se jouent sur des records locaux qui different d'un
 * seul detail chacun. C'est aussi ce qui documente ce que l'empreinte voit et ce qu'elle ne voit pas.
 */
@DisplayName("Empreinte de la forme d'un agregat")
class AggregateFingerprintTest {

    record Ligne(String sku, int quantite) {
    }

    record LigneAvecPrix(String sku, int quantite, BigDecimal prix) {
    }

    record Base(String id, List<Ligne> lignes) {
    }

    record ChampAjoute(String id, List<Ligne> lignes, String note) {
    }

    record ChampRenomme(String identifiant, List<Ligne> lignes) {
    }

    record ChampRetype(long id, List<Ligne> lignes) {
    }

    record ImbriqueModifie(String id, List<LigneAvecPrix> lignes) {
    }

    enum Etat { A, B }

    enum EtatRenomme { A, C }

    record AvecEtat(String id, Etat etat) {
    }

    record AvecEtatRenomme(String id, EtatRenomme etat) {
    }

    @Test
    @DisplayName("stable : deux appels sur le meme type rendent la meme empreinte")
    void itIsStable() {
        // Sans cela, chaque demarrage invaliderait toutes les photos — un cache qui ne sert jamais.
        assertThat(AggregateFingerprint.of(Order.class))
                .isEqualTo(AggregateFingerprint.of(Order.class))
                .isNotBlank();
    }

    @Test
    @DisplayName("un champ AJOUTE change l'empreinte")
    void anAddedFieldChangesIt() {
        // LE cas qui justifie tout : un champ ajoute arrive a null dans les photos anterieures, et
        // les evenements qui l'auraient renseigne sont justement ceux que la photo fait sauter.
        assertThat(AggregateFingerprint.of(ChampAjoute.class))
                .isNotEqualTo(AggregateFingerprint.of(Base.class));
    }

    @Test
    @DisplayName("un champ RENOMME change l'empreinte")
    void arenamedFieldChangesIt() {
        assertThat(AggregateFingerprint.of(ChampRenomme.class))
                .isNotEqualTo(AggregateFingerprint.of(Base.class));
    }

    @Test
    @DisplayName("un champ RETYPE change l'empreinte")
    void aretypedFieldChangesIt() {
        assertThat(AggregateFingerprint.of(ChampRetype.class))
                .isNotEqualTo(AggregateFingerprint.of(Base.class));
    }

    @Test
    @DisplayName("un champ ajoute DANS UN TYPE IMBRIQUE change l'empreinte")
    void achangeInsideANestedTypeChangesIt() {
        // Le cas qu'une empreinte de surface raterait : « java.util.List<...Ligne> » ne bouge pas
        // quand Ligne gagne un champ. Les photos garderaient alors l'ancienne forme des lignes, et
        // rien ne le signalerait.
        assertThat(AggregateFingerprint.of(ImbriqueModifie.class))
                .isNotEqualTo(AggregateFingerprint.of(Base.class));
    }

    @Test
    @DisplayName("une constante d'enum RENOMMEE change l'empreinte")
    void arenamedEnumConstantChangesIt() {
        // Une photo contient « status: B ». Renommer B casse sa relecture aussi surement qu'un
        // champ disparu, et Jackson echouerait au mieux, deserialiserait a null au pire.
        assertThat(AggregateFingerprint.of(AvecEtatRenomme.class))
                .isNotEqualTo(AggregateFingerprint.of(AvecEtat.class));
    }

    @Test
    @DisplayName("l'empreinte d'Order est celle que OrderSnapshot declare courante")
    void theOrderFingerprintIsTheCurrentFormat() {
        assertThat(OrderSnapshot.currentFormat()).isEqualTo(AggregateFingerprint.of(Order.class));
    }

    @Test
    @DisplayName("une photo prise sur la forme courante est utilisable, une autre ne l'est pas")
    void onlyACurrentFormatSnapshotIsUsable() {
        Order order = new Order("order-a", "customer-7", OrderStatus.PENDING_PAYMENT,
                List.of(), new BigDecimal("10.00"), "EUR", null, null, OrderChannel.WEB, 1);

        assertThat(OrderSnapshot.of(order).isUsable()).isTrue();
        assertThat(new OrderSnapshot(order, "forme-d-avant").isUsable()).isFalse();
    }
}
