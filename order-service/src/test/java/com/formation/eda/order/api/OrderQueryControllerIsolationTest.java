package com.formation.eda.order.api;

import com.formation.eda.order.application.EventSourcedOrders;
import com.formation.eda.order.application.OrderProjector;
import com.formation.eda.order.domain.OrderEventDecoder;
import com.formation.eda.order.domain.OrderEventRecord;
import com.formation.eda.order.domain.OrderEventStore;
import com.formation.eda.order.domain.OrderSummaryStore;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.InputStream;
import java.lang.reflect.Constructor;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * « La lecture ne touche JAMAIS l'event store » — verifie, et non commente (P8-T5).
 *
 * <p>C'est l'exigence meme de la tache, et elle a la forme exacte d'un invariant qui se perd : rien
 * dans le compilateur ne relie le cote lecture au cote ecriture, donc rien n'empeche une prochaine
 * tache d'injecter {@code EventSourcedOrders} « juste pour distinguer un 404 d'un retard ». Le
 * depot a deja paye qu'une constante accompagnee d'un commentaire « doit rester egale a » est un
 * invariant NON verifie qui se presente comme une verification (CLAUDE.md §5). On derive donc le
 * fait de la source de verite : la classe compilee elle-meme.
 *
 * <p><b>Ce que ce test prouve, et ce qu'il ne prouve pas.</b> Il prouve que le controleur ne
 * <b>nomme</b> aucun type du cote ecriture — ce qui couvre l'injection par constructeur, par champ,
 * un appel statique ou une variable locale, bien au-dela d'un controle de signature. Il ne prouve
 * pas que rien de ce que le controleur appelle ne lise l'event store : un bean intermediaire y
 * echapperait. L'invariant tenu ici est donc « le cote lecture ne connait pas le cote ecriture »,
 * et pas « aucun evenement n'est relu pendant un GET » — ce second point est tenu, lui, par
 * {@code OrderQueryControllerTest.readingNeverTriggersAProjection}.
 */
@DisplayName("Le cote lecture ignore le cote ecriture")
class OrderQueryControllerIsolationTest {

    /**
     * Les types du chemin d'ecriture et de l'event store. Nommes par leur {@code Class}, et non par
     * une chaine : un renommage casse alors la compilation du test au lieu de le rendre vert a
     * tort — c'est la difference entre un garde-fou et un commentaire.
     */
    private static final List<Class<?>> WRITE_SIDE = List.of(
            OrderEventStore.class,
            OrderEventRecord.class,
            OrderEventDecoder.class,
            EventSourcedOrders.class,
            OrderProjector.class);

    @Test
    @DisplayName("la classe compilee ne NOMME aucun type du cote ecriture")
    void theCompiledClassDoesNotMentionTheWriteSide() throws Exception {
        byte[] bytecode = bytecodeOf(OrderQueryController.class);
        String constants = new String(bytecode, StandardCharsets.ISO_8859_1);

        for (Class<?> forbidden : WRITE_SIDE) {
            assertThat(constants)
                    .as("OrderQueryController ne doit pas connaitre %s", forbidden.getSimpleName())
                    .doesNotContain(forbidden.getName().replace('.', '/'));
        }
    }

    @Test
    @DisplayName("le controleur ne depend que de la projection")
    void theControllerOnlyDependsOnTheProjection() {
        // Redondant avec le test ci-dessus, et garde quand meme : celui-ci enonce ce que la classe
        // DOIT avoir, l'autre ce qu'elle ne doit pas. Une dependance retiree par megarde rendrait
        // le premier test vert et celui-ci rouge.
        Constructor<?>[] constructors = OrderQueryController.class.getDeclaredConstructors();
        assertThat(constructors).hasSize(1);

        assertThat(Arrays.asList(constructors[0].getParameterTypes()))
                .containsExactly(OrderSummaryStore.class);
    }

    private static byte[] bytecodeOf(Class<?> type) throws Exception {
        String resource = type.getName().replace('.', '/') + ".class";
        try (InputStream in = type.getClassLoader().getResourceAsStream(resource)) {
            assertThat(in).as("la classe compilee de %s doit etre lisible", type).isNotNull();
            return in.readAllBytes();
        }
    }
}
