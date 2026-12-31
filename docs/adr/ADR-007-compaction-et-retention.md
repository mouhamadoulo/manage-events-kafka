# ADR-007 — Compaction et rétention : un état par clé, jamais un passé

- **Statut** : accepté
- **Date** : 2026-12-31
- **Tâche** : P12-T2
- **Remplace** : rien. **Corrige** l'étiquette « event store » posée sur `shop.order.store.v1`
  depuis la phase 0, et complète la moitié « KTable » de la compaction, qui n'existait pas.

---

## Le problème

L'énoncé de la tâche dit : *« log compacté pour l'event store et les KTable, rétention pour le
reste »*. Les trois morceaux semblaient faits. `shop.order.store.v1` et `shop.inventory.state.v1`
sont créés en `cleanup.policy=compact`, les treize autres topics métier en `delete` avec une durée,
et les changelogs de Kafka Streams sont compactés par le moteur lui-même. Il n'y avait, en
apparence, qu'à vérifier.

Deux choses étaient fausses, et aucune des deux ne produisait de symptôme.

La première est une **erreur de conception** : un journal d'événements ne se compacte pas. La
compaction ne conserve que la **dernière** valeur par clé ; un journal existe précisément pour
garder les autres. Le tableau de `CLAUDE.md` §2, les deux scripts d'amorçage et le commentaire qui
les accompagne annonçaient tous trois « event store » en face d'un `compact`. Personne ne l'a payé,
parce que ce topic est **vide** : aucun producteur, aucun consumer, depuis quatre phases. C'est la
forme la plus durable d'une erreur — celle qu'aucune exécution ne contredit.

La seconde est une **lacune de réglage** : la compaction d'un topic de laboratoire n'arrive pas
toute seule. Les deux topics métier compactés reçoivent `segment.ms` et
`min.cleanable.dirty.ratio` de leur script de création ; les changelogs, non — Streams les crée
lui-même, par l'AdminClient, et ils héritaient des défauts du broker.

---

## Décision

1. **Un topic compacté porte un état par clé. Jamais un passé.** Le journal d'événements de
   `order-service` reste en base (`order_events`, clé primaire `(aggregate_id, sequence)`), où
   l'arbitre est le **couple** et non l'agrégat. Un journal porté sur Kafka demanderait la même
   clé composite — et alors la compaction ne retirerait plus rien, ce qui revient à ne pas
   compacter.
2. **`shop.order.store.v1` est le topic des snapshots d'agrégat**, et il est documenté comme tel.
   Il n'est pas supprimé : la compaction est exactement la bonne politique pour un snapshot, et la
   place est prête pour une publication que la phase 8 n'a pas faite. Tant qu'elle n'existe pas, le
   topic est **vide**, et la documentation le dit.
3. **Tout topic compacté reçoit `segment.ms` et `min.cleanable.dirty.ratio`.** Sans cela la
   politique est posée et la compaction n'arrive pas : un segment **actif** n'est jamais compacté,
   et le ratio par défaut de 0,5 attend que la moitié du log soit sale.
4. **Les topics internes de Kafka Streams reçoivent les mêmes réglages**, par
   `spring.cloud.stream.kafka.streams.binder.configuration.topic.*` pour ceux à venir et par
   `infra/topics/align-internal-topics.{sh,ps1}` pour ceux qui existent déjà — la configuration ne
   vaut qu'à la **création**.
5. **Aucune rétention par durée sur un topic compacté.** Les deux ensemble se lisent « on garde
   l'état courant, mais pas plus de N jours » : l'état d'une clé inactive disparaîtrait, et la
   table que le topic sert à reconstruire perdrait ses articles les moins mouvementés.

---

## Ce que la mesure a montré

### Compacter un journal ne perd pas la moitié des événements : il perd la moitié qui explique l'autre

Les 228 événements réellement en base, rejoués dans un topic compacté de mêmes réglages que
`shop.order.store.v1`, avec les deux formes de clé :

| Clé du record | Avant | Après compaction | Ce qui survit |
|---|---|---|---|
| `aggregate_id` (ce que le tableau prescrivait) | 228 | **114** | 114 `OrderCancelled`, **zéro** `OrderPlaced` |
| `aggregate_id:sequence` | 228 | **228** | 114 `OrderPlaced` + 114 `OrderCancelled` |

Le segment fermé passe de 14 817 à 7 680 octets dans le premier cas, et ne bouge pas d'un octet
dans le second — le nettoyeur y est pourtant passé (`cleaner-offset-checkpoint` à 228 pour les
deux), il n'a simplement rien trouvé à retirer.

Les 114 survivants du premier cas sont **tous** des `OrderCancelled`. L'événement perdu est
`OrderPlaced`, celui qui porte les lignes, le client et le montant : plus aucun agrégat n'est
reconstructible. La compaction garde la réponse et jette la question.

### Un segment actif n'est jamais compacté, et `segment.ms` ne s'y substitue pas

`shop.inventory.state.v1`, partition 0, réglée depuis P9-T10 en `segment.ms=60000` et
`min.cleanable.dirty.ratio=0.1` :

```
API (--time -2 / --time -1) : debut 0, fin 55           -> on lit « 55 records »
sur le disque               : 2 segments
  00000000000000000000.log  : 1 807 o, FERME  ->  3 records (offsets 1, 6, 31)
  00000000000000000032.log  : 14 861 o, ACTIF -> 23 records, UNE SEULE cle (SKU-2)
```

Le segment fermé est parfaitement compacté : 32 records entrés, 3 sortis, un par clé. Le segment
actif garde ses 23 versions de `SKU-2`, et les gardera **pour toujours** : un segment ne roule
qu'à l'arrivée d'un record après l'expiration de `segment.ms`, et plus rien n'est écrit sur ce
topic depuis le 30 décembre. Sur un laboratoire, « l'écriture s'arrête » est la règle, pas
l'exception.

Et l'on ne peut pas contourner par la taille : `segment.bytes` a un **plancher de 1 048 576 octets**
en Kafka 4.4 (`Invalid value 4096 for configuration segment.bytes: Value must be at least
1048576`). Le seul levier est `segment.ms`, qui ne s'applique qu'à l'écriture suivante.

### `--time -2` ne recule pas sur un topic compacté

Le même relevé le montre : l'API annonce un début à 0, alors que l'offset 0 **n'existe plus** —
le segment fermé commence à l'offset 1. La compaction réécrit les segments sans toucher au
`log-start-offset` ; seule la rétention `delete` l'avance (et elle le fait : `shop.order.events.v1`
commence à 6 665). Donc `fin - début` surestime un topic compacté, ici 55 contre 26 réels. Mesurer
un topic compacté se fait au **disque** (`kafka-dump-log.sh`), pas aux offsets — exactement comme
P9-T7 l'avait appris pour les topics de repartition, par l'autre bout.

### La moitié « KTable » n'existait pas, et elle ne s'est pas réparée toute seule

Avant correction, les sept topics internes d'`analytics-service` n'avaient **ni** `segment.ms`
**ni** `min.cleanable.dirty.ratio`. Conséquence directe : les deux changelogs de KTable n'avaient
qu'**un seul segment**, l'actif, sur quatre partitions sur six — donc incompactables par
construction. `analytics-service-stock-state-stock-state-by-sku-changelog` n'apparaissait même pas
dans `cleaner-offset-checkpoint` : le nettoyeur ne l'avait jamais regardé.

Et la correction par configuration ne suffit pas. Après avoir posé `topic.segment.ms` et
`topic.min.cleanable.dirty.ratio` et **redémarré le service en entier**, les sept topics internes
n'avaient toujours rien reçu. Ces clés ne valent qu'à la **création** du topic : Streams ne
réapplique rien à un topic interne qui existe déjà. D'où le script d'alignement, qui a aligné les
quatre changelogs compactés (et laissé les trois topics de repartition, qui sont en `delete`).

Ce script ne contient **aucun nom de topic** : il demande la liste au broker et filtre sur le
suffixe `changelog`. Les noms dérivent des `application.id`, donc les écrire en dur ferait une
déclaration parallèle de plus, qui divergerait au premier renommage.

---

## Ce qu'une politique de nettoyage ne peut pas promettre

- **La compaction ne borne pas la taille d'un topic.** Elle borne le nombre de records *par clé*,
  à un. Un topic compacté dont la cardinalité de clés croît croît avec elle, et rien ne l'arrête —
  `shop.inventory.state.v1` est borné parce que les SKU le sont (8 distincts en base), pas parce
  qu'il est compacté.
- **La compaction ne garantit pas qu'un record ancien a disparu.** Elle garantit qu'il
  *disparaîtra*, un jour, si une version plus récente de sa clé existe et si le segment qui le
  porte se ferme. Pour une obligation d'effacement, c'est `delete.retention.ms` et une pierre
  tombale, pas la compaction.
- **La rétention `delete`, elle, tient sa promesse**, et c'est le seul des trois mécanismes dont la
  mesure n'a rien révélé : les sept jours de `shop.order.events.v1` ont bien avancé le début du log
  à 6 665.

---

## Conséquences

- Le tableau de `CLAUDE.md` §2, les deux scripts d'amorçage et le javadoc de `Topics.ORDER_STORE`
  disent maintenant la même chose : snapshots, pas journal. `TopicCleanupPolicyCoherenceTest`
  (six tests) tient les trois déclarations ensemble et refuse qu'« event store », « journal » ou
  « historique » revienne en face d'un `compact` — l'étiquette est ce qui a tenu quatre phases, et
  un garde-fou sur le seul mot-clé `compact` la laisserait revenir.
- La lecture des trois fichiers vit désormais dans `BootstrapScripts`, partagée avec
  `TopicPartitionCoherenceTest` (P12-T1) : leur faire recopier chacun ses motifs aurait
  reconstruit le défaut qu'ils surveillent.
- `align-internal-topics.{sh,ps1}` s'ajoute aux scripts d'infrastructure, avec le même risque de
  divergence que `create-topics.{sh,ps1}` — d'où un test qui compare leurs deux valeurs.
- Publier un jour les snapshots d'agrégat sur `shop.order.store.v1` reste ouvert, et relève de la
  phase 8, pas d'ici. Ce qui est décidé, c'est que ce topic ne recevra **pas** le journal.
- Les trois topics de repartition gardent `retention.ms=-1` et leur purge par `deleteRecords`
  (P9-T7) : ils ne sont pas compactés, et ne doivent pas l'être — un record de repartition n'a pas
  d'état, il a un tour de traitement.
