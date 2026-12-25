package com.formation.eda.inventory.api;

import java.util.ArrayList;
import java.util.List;

/**
 * Le resultat d'un scenario de mesure : plusieurs essais, et de quoi juger si leur ecart avec un
 * autre scenario veut dire quelque chose.
 *
 * <p><b>WHY ce type existe plutot qu'un simple {@code messagesPerSecond}.</b> Le piege de la phase
 * 3 (CLAUDE.md §5) est une erreur de conclusion, pas de calcul : « la dispersion entre essais d'un
 * meme scenario depasse souvent l'ecart entre scenarios ». Un endpoint qui rend un seul chiffre
 * invite donc a conclure a l'envers, et il le fait sans qu'aucune erreur n'apparaisse. Les champs
 * {@link #spreadPercent()} et {@link #messagesPerSecond()} sont la pour que le bruit soit
 * <b>dans le resultat</b>, a cote du chiffre qu'on voudrait citer seul.
 *
 * <p><b>WHY la mediane et non la moyenne.</b> Sur trois a cinq essais, un seul ralenti par une
 * pause de GC, un fsync du broker ou l'ordonnanceur de Windows suffit a deplacer la moyenne de plus
 * que l'effet mesure. La mediane l'ignore ; le maximum, lui, reste visible a cote.
 *
 * @param count          nombre de messages par essai (identique pour tous les essais du scenario)
 * @param runs           nombre d'essais retenus (les essais d'echauffement en sont exclus)
 * @param durationsMs    duree de chaque essai, dans l'ordre d'execution
 * @param messagesPerSecond debit de chaque essai, dans le meme ordre
 * @param spreadPercent  {@code (max - min) / mediane} du debit, en pourcent : la dispersion a
 *                       laquelle tout ecart entre scenarios doit etre compare
 */
public record ThroughputStats(
        int count,
        int runs,
        List<Long> durationsMs,
        List<Long> messagesPerSecond,
        long minDurationMs,
        long medianDurationMs,
        long maxDurationMs,
        long minMessagesPerSecond,
        long medianMessagesPerSecond,
        long maxMessagesPerSecond,
        long spreadPercent) {

    public static ThroughputStats of(int count, List<Long> rawDurationsMs) {
        // WHY lever au lieu de rendre des zeros : « 0 msg/s » se lit comme une mesure — le scenario
        // passerait pour infiniment lent — alors qu'aucun essai n'a eu lieu. Une absence qui se
        // presente comme un resultat est le defaut le plus cher de ce depot (cf. `containsAll` sur
        // un ensemble vide, CLAUDE.md §5).
        if (rawDurationsMs == null || rawDurationsMs.isEmpty()) {
            throw new IllegalArgumentException("aucun essai mesure : il n'y a rien a resumer");
        }
        if (count < 1) {
            throw new IllegalArgumentException("count doit etre strictement positif");
        }

        // Plancher a 1 ms : un compteur en millisecondes rend 0 pour tout essai plus court, et la
        // division par zero donnerait un debit infini la ou il n'y a qu'une horloge trop grossiere.
        List<Long> durations = new ArrayList<>(rawDurationsMs.size());
        List<Long> throughput = new ArrayList<>(rawDurationsMs.size());
        for (long raw : rawDurationsMs) {
            long ms = Math.max(1L, raw);
            durations.add(ms);
            throughput.add(count * 1000L / ms);
        }

        long medianThroughput = median(throughput);
        long minThroughput = throughput.stream().mapToLong(Long::longValue).min().orElseThrow();
        long maxThroughput = throughput.stream().mapToLong(Long::longValue).max().orElseThrow();

        return new ThroughputStats(
                count,
                durations.size(),
                List.copyOf(durations),
                List.copyOf(throughput),
                durations.stream().mapToLong(Long::longValue).min().orElseThrow(),
                median(durations),
                durations.stream().mapToLong(Long::longValue).max().orElseThrow(),
                minThroughput,
                medianThroughput,
                maxThroughput,
                medianThroughput == 0 ? 0 : (maxThroughput - minThroughput) * 100L / medianThroughput);
    }

    private static long median(List<Long> values) {
        List<Long> sorted = values.stream().sorted().toList();
        int size = sorted.size();
        if (size % 2 == 1) {
            return sorted.get(size / 2);
        }
        return (sorted.get(size / 2 - 1) + sorted.get(size / 2)) / 2;
    }
}
