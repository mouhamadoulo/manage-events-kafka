# 09 — Kafka Streams : le temps du flux, et pourquoi il ne rejoue pas le passé

> Phase 9. Code : `analytics-service`, et en particulier
> `infrastructure/stream/OccurredAtExtractor.java`, `OrderEventsTopology`,
> `StockEnrichmentTopology`, `FraudDetectionTopology`, plus la configuration commentée de
> `analytics-service/src/main/resources/application.yml`.
> Tests : `OccurredAtExtractorTest`, `FraudDetectionTopologyTest`, `StockEnrichmentTopologyTest`,
> `StreamWiringTest`, `OfflineStreamsTest`.
> À lire après [01 — partitions, clés, groupes](01-partitions-cles-groupes.md), dont le
> co-partitionnement commande toute la forme des topologies de cette phase.

---

## Le problème

Une topologie Kafka Streams fenêtrée pose une question dont la réponse dépend d'une horloge. Et il
y en a **trois**, qui ne sont jamais d'accord :

| Horloge | Ce qu'elle mesure | Qui la pose |
|---|---|---|
| **temps d'événement** | quand le fait s'est produit | le producteur, dans `envelope.occurredAt` |
| **temps d'ingestion** | quand le record a été écrit dans le log | le producteur à l'envoi, ou le broker selon `message.timestamp.type` |
| **temps de traitement** | quand la topologie l'a lu | l'horloge murale de la machine qui consomme |

Le défaut n'est pas de choisir la mauvaise : c'est de croire qu'en choisissant la bonne, le
problème est réglé. **Le temps d'événement rend une agrégation juste sur un flux vivant. Il ne
reconstitue pas le passé** — et toute la phase 9 a consisté à payer cette phrase, trois fois, par
trois chemins différents.

Dans ce dépôt l'écart entre les deux premières horloges n'a rien de théorique : un événement naît
en base (outbox, fiche 05) et n'est publié qu'au tour de polling suivant, voire bien plus tard s'il
a traversé un étage de retry. Le timestamp du record est donc l'heure de **publication**. Agréger
là-dessus mesurerait le débit du publisher, pas l'activité commerciale.

---

## Le mécanisme — le *stream time*

Kafka Streams n'a pas d'horloge. Il a un **stream time** par tâche, qui est le **maximum** des
timestamps vus, et qui **ne recule jamais**.

```
records lus :   t=10 ─► t=12 ─► t=11 ─► t=40 ─► t=13
stream time :     10      12      12      40      40
                                   ▲               ▲
                       n'a pas reculé    le record t=13 est VIEUX de 27
                                         par rapport au temps du flux
```

Une fenêtre est fermée dès que le stream time dépasse `fin + grace`. Tout record plus ancien
arrive alors **trop tard** et il est **écarté** — pas mis en erreur, pas routé ailleurs : écarté,
avec un WARN sous le logger `KStreamWindowAggregate`, et l'agrégat qui en résulte est simplement
plus petit.

Deux conséquences qu'on ne tire pas spontanément :

**1. Le stream time avance avec les données, donc un flux arrêté ne ferme plus rien.** Pas de
record, pas d'avancement : les fenêtres restent ouvertes indéfiniment. C'est pourquoi `suppress()`
— qui n'émet qu'à la fermeture — ne produit jamais rien sur un flux qui s'est tu.

**2. « En retard » est relatif au maximum vu, pas à l'horloge murale.** Un seul record très récent
suffit à faire expirer tous ses voisins anciens. C'est le mécanisme exact de toutes les pertes
mesurées dans cette phase.

Le choix du temps d'événement se fait par un `TimestampExtractor` :

```java
public long extract(ConsumerRecord<Object, Object> record, long partitionTime) {
    if (record.value() instanceof DomainEvent event) {
        return event.envelope().occurredAt().toEpochMilli();
    }
    // WHY partitionTime et non -1 : une valeur negative fait LEVER Streams et arrete le thread.
    return partitionTime;   // laisse passer sans faire RECULER le stream time
}
```

---

## Les messages en retard : trois mesures, un seul mécanisme

### P9-T2 — le re-clage suffit à tout casser

L'agrégation du chiffre d'affaires groupe par **devise**, une clé que `shop.order.events.v1` ne
porte pas. Il faut donc re-cler, donc passer par un topic de **repartition** — et les records y
sont réécrits dans l'ordre de **traitement** des trois partitions sources, pas dans l'ordre de
leurs `occurredAt`. Les horodatages y zigzaguent sur toute l'étendue de l'historique.

Résultat du rejeu : des dizaines de records écartés (`Skipping record for expired window`), avec
un écart stream time / record allant jusqu'à **5,29 jours**. Et un détail qui est lui-même la
leçon : **le compte des rejets n'est pas plus reproductible que le résultat** — la même tâche a
relevé 83 puis 93 sur le même historique, selon l'entrelacement des partitions.

Pire que « tout est perdu » : le rejeu en garde une **partie**, donc le total reste plausible.
Rien ne distingue « peu de ventes » de « beaucoup de records écartés ».

### P9-T5 — la tolérance ne dégrade pas le résultat, elle décide s'il y en a un

Même code, mêmes données, seul `eda.analytics.fraud.grace` change :

| tolérance | records écartés | alertes | compte max atteint |
|---|---|---|---|
| 5 min, 1ʳᵉ exécution | 17 | 4 | 4 |
| 5 min, 2ᵉ exécution | 110 | **0** | — |
| 720 h | 0 *(dans cette topologie)* | 6 | **5** |

Les 5 commandes de `cust-lat2` tiennent en **3,3 secondes**, donc largement dans une seule fenêtre
d'une minute. À 5 minutes de tolérance, aucune fenêtre n'en a jamais vu 5 ; à la seconde
exécution, **la détection avait entièrement disparu** — sans une erreur, le flux restant `RUNNING`.

C'est la forme la plus dangereuse de ce défaut, parce que **l'alerte existe et sous-estime**. Une
alerte à 4 commandes pour une rafale de 5 a toutes les apparences d'un résultat complet, et passe
sous un filtre de gravité réglé sur 5.

**Un chiffre tiré d'un rejeu ne veut rien dire sans sa tolérance.** D'où un réglage et non une
constante : court par défaut (`PT5M`), poussé au-delà de l'étendue des données pour un rejeu
(`FRAUD_GRACE=PT720H`).

### P9-T4 — le join stream-table lit la table au temps de *traitement*

Troisième chemin vers le même mur. Un join stream-table correct demanderait de lire la table
**telle qu'elle était à l'instant de l'événement**, ce qui est le rôle d'un *versioned state
store*. Or `org.apache.kafka.streams.state.Stores` n'en offre qu'une forme,
`persistentVersionedKeyValueStore`, adossée à `RocksDbVersionedKeyValueBytesStoreSupplier` :
**aucune variante en mémoire**, et RocksDB ne se charge pas sur ce poste ARM64 (voir plus bas).

Le join lit donc toujours l'état courant de la table. Observé dans les verdicts : des
`preuve_agee_de_s` **négatifs** jusqu'à **-160 321 s**, la position de stock étant plus récente
que la commande qu'elle qualifie.

Et le choix `join` / `leftJoin` s'est tranché sur la mesure, pas sur le goût :

```
SKU-2      inner= 0  left= 4  perdues=4  <- aucune position
SKU-4      inner= 0  left= 1  perdues=1  <- aucune position
SKU-7      inner= 0  left= 2  perdues=2  <- aucune position
SKU-LIVE   inner= 0  left= 1  perdues=1  <- aucune position
SKU-9      inner= 6  left= 7  perdues=1  <- A UNE position, et pourtant perdues
SKU-P6T2   inner= 1  left= 4  perdues=3  <- A UNE position, et pourtant perdues
TOTAL                        perdues=12   (34 lignes contre 46)
```

Huit pertes sont **structurelles** : un SKU sans aucune position ne produit rien en join interne —
et c'est déjà le mauvais choix, puisqu'un article commandé dont l'inventaire n'a jamais rien dit
est l'anomalie la plus intéressante du lot. Mais **quatre pertes frappent des SKU qui ONT une
position** : la ligne a été traitée avant que la table n'atteigne cette clé. C'est une **course
entre les deux entrées** au rejeu, donc le jeu de lignes perdues change d'une exécution à l'autre.

Un `leftJoin` plus un verdict qui **nomme** l'absence (`SANS_POSITION`) est la seule forme où la
perte se voit. Aucun test unitaire ne reproduit la course : seule la comparaison des deux comptes
sur de vraies données l'attrape.

---

## Choisir sa fenêtre — « glissante » est un mot ambigu

Les deux topologies fenêtrées de la phase ont fait des choix opposés, et pour des raisons qui ne
sont pas interchangeables.

| | P9-T2 — chiffre d'affaires | P9-T5 — rafale de commandes |
|---|---|---|
| question posée | « le CA des 5 dernières minutes, rafraîchi souvent » | « ces commandes sont-elles à moins d'une minute l'une de l'autre » |
| nature de la question | un **pas régulier** | un **écart** entre records |
| fenêtre | `TimeWindows.ofSizeAndGrace(5min, 1min).advanceBy(1min)` — sautante à chevauchement | `SlidingWindows.ofTimeDifferenceAndGrace(1min, grace)` |
| découpage | fixe, arbitraire par rapport aux événements | créé **par** les records |

Le piège du découpage fixe sur une question d'écart : trois commandes à 11:59:50, 11:59:55 et
12:00:05 sont une rafale évidente que deux tranches couperaient en 2 + 1. Inversement, une fenêtre
glissante pour un indicateur donnerait des fenêtres aux bornes imprévisibles, illisibles sur un
graphique.

**La sémantique exacte d'une fenêtre glissante**, épinglée par les Interactive Queries de P9-T6 —
pour `cust-lat2`, **9 fenêtres** là où le topic d'alertes n'en portait que 5 :

```
[12:15:05.343 -> 12:16:05.343] n=1
[12:15:06.318 -> 12:16:06.318] n=2
[12:15:07.098 -> 12:16:07.098] n=3   <- alerte
[12:15:07.863 -> 12:16:07.863] n=4   <- alerte
[12:15:08.632 -> 12:16:08.632] n=5   <- alerte
[12:16:05.344 -> 12:17:05.344] n=4   <- alerte
[12:16:06.319 -> 12:17:06.319] n=3   <- alerte
[12:16:07.099 -> 12:17:07.099] n=2
[12:16:07.864 -> 12:17:07.864] n=1
```

Chaque record crée **deux** fenêtres : une *arrière* `[t - taille, t]` et une *avant*
`[t + 1 ms, t + 1 ms + taille]`. Les arrière montent 1→5, les avant redescendent 4→1. Et cette
milliseconde n'est pas décorative : la fenêtre `[12:16:05.344 → …]` exclut la commande de
`12:16:05.`**`343`**. Sémantique, pas défaut — mais c'est ce qui avait fait plafonner un compte à
4 et s'était d'abord lu comme un bug.

**Corollaire sur le compte d'alertes** : une fenêtre franchit le seuil, émet, puis grandit et émet
de nouveau. Sans `suppress()`, le seuil est donc franchi plusieurs fois par rafale. Avec, on
n'émet qu'à la fermeture de la fenêtre — donc jamais sur un flux qui n'avance plus. Il n'y a pas
de bon choix par défaut : il y a un choix à faire, et à dire.

---

## KTable ou agrégation : ce que la sémantique de remplacement exige

Le libellé d'origine de P9-T3 disait « KTable repliée depuis `shop.inventory.events.v1` », et il
était faux sur deux points qui changent la conception.

**Le topic n'est pas compacté** (`cleanup.policy=delete`, 7 jours — seul `shop.order.store.v1` est
compacté dans ce dépôt). Et surtout **ses trois événements sont des deltas** : `StockReserved` dit
« 3 ont été réservés », jamais « il en reste 3 ». La source de vérité du stock est la table
`stock` de `inventory-service`.

Or `builder.table()` a une sémantique de **remplacement** — dernière valeur par clé — qui n'a de
sens que pour un **état**. Appliquée à des deltas, elle ne rendrait pas un stock mais la dernière
réservation vue. Compacter ce topic serait destructeur pour exactement la même raison.

D'où `groupByKey().aggregate()`, qui **rend aussi une KTable** — matérialisée dans un store dont
le changelog est, lui, réellement compacté. KTable et compaction sont donc au programme sans
toucher au topic source.

| | `builder.table()` | `groupByKey().aggregate()` |
|---|---|---|
| le topic porte | un **état** par clé | des **deltas** |
| le topic doit être | compacté | indifférent |
| une valeur nouvelle | remplace | se combine à l'ancienne |
| coût | aucun topic interne de plus | un changelog, et une repartition si on re-cle |

Le patron canonique — un vrai événement d'état sur un topic compacté, lu par `builder.table()` —
a été ajouté en **P9-T10**, précisément pour comparer les deux lectures côte à côte.
`inventory-service` publie désormais, dans la **même transaction** que chaque mouvement, un delta
sur `shop.inventory.events.v1` *et* un état sur `shop.inventory.state.v1` (compacté) ;
`analytics-service` lit le second par `builder.table()` et l'expose en `/stores/stock-state`, à
lire en regard de `/stores/stock`.

Trois choses que cette seconde lecture rend visibles, et qu'aucune n'est un détail d'API :

- **une table ne connaît que les clés dont elle a vu passer un record.** Un article qui n'a pas
  bougé depuis la création du topic y est **absent**, pas à zéro — d'où un amorçage
  (`POST /lab/inventory/state/snapshot`) qui publie l'existant, et qui fait partie du pattern. Un
  topic d'événements raconte ce qui s'est passé depuis qu'il existe ; un topic d'état prétend dire
  ce qui **est**, donc sa complétude fait partie du contrat ;
- **`KTable.filter` supprime la clé** dont le prédicat rend faux, au lieu d'ignorer le record. Une
  garde de type écrite *contre* ce défaut l'a donc provoqué : un delta arrivé sur le topic d'état
  retirait le SKU de la table, et le symptôme était un `Failed to flush cache of store` dont la
  cause racine était un `NullPointerException` dans le `peek` suivant. Sur un flux
  (`toStream().filter(...).toTable(...)`), un record écarté est simplement écarté ;
- **rien dans la configuration ne dit qu'une entrée est une table.** Le binding d'un
  `Consumer<KTable<…>>` est identique à celui d'un `Consumer<KStream<…>>` : c'est le **type du
  paramètre** que le binder lit pour appeler `builder.table()`. Le remplacer par `KStream`
  compile, démarre, et change la sémantique de toute la topologie.

**Et un chiffre non borné à zéro, volontairement.** Avec 7 jours de rétention, une libération dont
la réservation est tombée hors du log arrive seule et fait passer le net **sous zéro**. Un
`Math.max(0, …)` rendrait le chiffre crédible en toute circonstance et effacerait le seul signal
qui dit « cette agrégation a commencé au milieu de l'histoire ». **Un nombre négatif est un aveu
lisible ; un zéro est un mensonge plausible.** Même raisonnement pour `lastKnownAvailable`, laissé
`null` tant qu'aucun `StockUnavailable` n'a été vu.

---

## Ce que l'état coûte, côté broker

Mesuré en P9-T7, ardoise propre puis un démarrage : **24 → 30 topics**, nommés
`<application.id>-<nom>-{changelog,repartition}`.

**Ils ne vont pas par paires**, et c'est le premier contresens à défaire. Un topic de repartition
naît d'un **re-clage** ; un changelog naît d'un **store**. Deux étapes sans rapport — la topologie
`stock` a un `order-lines-by-sku-repartition` pour le re-clage des lignes **et** un
`stock-by-sku-changelog` pour la KTable, aucun des deux n'impliquant l'autre.

| topic | cleanup.policy | retention.ms | segment.bytes |
|---|---|---|---|
| changelog de KTable | `compact` | *(aucune)* | défaut |
| changelog fenêtré | `compact,delete` | **calculée** | défaut |
| repartition | `delete` | **-1** | **52 428 800** |

La politique renseigne sur la nature du store : une fenêtre **expire**, donc son entrée doit
pouvoir être supprimée malgré la compaction ; une clé de KTable n'a pas de date de péremption.

**La rétention d'un changelog fenêtré est calculée, et la formule tombe sur la mesure :**

```
revenue : 5 min (fenêtre) + 1 min (grace) + 24 h = 86 760 000 ms     mesuré 86 760 000
fraude  : 2 × 1 min       + 720 h (grace) + 24 h = 2 678 520 000 ms  mesuré 2 678 520 000
```

Les 24 h sont `windowstore.changelog.additional.retention.ms` (défaut `86400000L`, vérifié au
bytecode). Deux enseignements. Une fenêtre **glissante** compte **2 ×** sa `timeDifference`, pas
une fois. Et surtout : le `FRAUD_GRACE=PT720H` posé en P9-T5 pour rendre un rejeu reproductible a
fait passer la rétention de ce topic de ~1 jour à **~31 jours**. **Un réglage applicatif fixe en
silence une rétention côté broker**, et rien dans la configuration du service ne le dit. Toute
discussion sur la tolérance au retard est donc aussi une discussion sur le stockage.

**Et l'offset de fin ment sur un topic de repartition.** Il naît avec `retention.ms=-1` : le
broker n'en effacera jamais rien, c'est Kafka Streams qui purge par `deleteRecords` après commit,
et un purge avance le **début** du log.

```
fraud-orders-by-customer-repartition   début=35  fin=35  ->  0 record présent, 8 712 o sur disque
stock-order-lines-by-sku-repartition   début=46  fin=46  ->  0 record présent, 11 785 o
stock-by-sku-changelog                 début=0   fin=6   ->  6 records,         1 116 o
```

Lire le seul `--time -1` (le défaut) annonce « 35 records » là où il n'en reste **aucun**. Les
octets, eux, restent : `deleteRecords` ne libère que des **segments entiers**, et le segment actif
n'est jamais supprimable — d'où le `segment.bytes` à 50 Mo au lieu du 1 Go du broker. Sur un labo
le segment ne roule jamais, donc le coût disque ne retombe jamais à zéro. Corollaire inquiétant :
**si Streams s'arrête, plus personne ne purge**, et `retention.ms=-1` dit que le broker ne prendra
pas le relais.

**Le coût global** : pour lire 46 923 o d'événements, les trois topologies ont écrit **40 785 o**
de topics internes, soit **87 %** du volume source, et **18 partitions ajoutées** contre 6 lues.
Sur un vrai cluster c'est la partition, pas l'octet, qui coûte.

---

## Comment le casser, pour voir l'échec

**1. Baisser la tolérance sous l'étendue des données.** `FRAUD_GRACE=PT5M` sur l'historique
complet : 110 records écartés, **0 alerte**, service `RUNNING`, aucune erreur. C'est la
démonstration la plus économique de toute la phase — un réglage, et la fonctionnalité disparaît
sans laisser de trace ailleurs que dans un WARN que personne ne lit.

**2. Remettre `join` à la place de `leftJoin`** dans `StockEnrichmentTopology` : **3 échecs sur 5**
dans `StockEnrichmentTopologyTest`, les 6 tests de fraude restant verts dans le même run. Le
sabotage prouve que les tests protègent bien la décision de P9-T4, et pas autre chose.

**3. Retirer `default.timestamp.extractor`** : la topologie repasse au temps du record, donc au
débit de l'outbox. Les tests de fenêtrage deviennent **silencieusement faux** — ils passent, ils ne
mesurent plus la même chose. Même effet si on l'oublie dans la configuration d'un
`TopologyTestDriver`.

**4. Donner le même `application-id` à deux fonctions.** Chaque fonction du binder est une instance
`KafkaStreams` **distincte** ; partager l'identifiant les met dans le même groupe avec des
topologies différentes, et le second à s'abonner réécrit la souscription du groupe. Constaté en
P9-T3 : la table de stock fonctionnait, l'agrégation du CA ne recevait plus rien — **0 ligne
`[CA]`, 0 ERROR, 0 WARN**, service `RUNNING`. Et le symptôme était *partiel*, la topologie
survivante ne voyant que 3 des 6 SKU, donc un résultat plausible. Seul `--describe` du groupe
trahissait le défaut, en ne listant qu'un des deux topics métier.

**5. Supprimer le groupe de consumers juste après avoir tué le service.** `--delete --group` est
refusé tant que `session.timeout.ms` n'a pas expiré (**35 s** mesurées), et en redirigeant stderr
on ne voit rien. Le service redémarre alors sur les offsets commités en fin de log, ne rejoue
rien, et **aucune** topologie ne produit une ligne. Cela s'est lu une fois comme une régression du
code. Ce qui tranche : regarder les **offsets du groupe**, et attendre l'état `Empty` en bouclant.

---

## Comment vérifier

Hors broker, les deux topologies principales tournent en **0,85 s** avec `TopologyTestDriver` :

```powershell
./mvnw -pl analytics-service test -Dtest='*TopologyTest' -Dsurefire.failIfNoSpecifiedTests=false
```

```powershell
./mvnw -pl analytics-service test
```

Avec le broker, la vérification est une lecture de journal — c'est la méthode du dépôt (CLAUDE.md
§6.6), et c'est aussi pourquoi `LogSafe.oneLine()` existe au point de rendu de chaque topologie :
un `sku` porteur d'un saut de ligne ne salirait pas la trace, il **fabriquerait la preuve**.

```powershell
$env:FRAUD_GRACE = "PT720H"; ./mvnw -pl analytics-service spring-boot:run
```

Puis, sur le service lancé, les Interactive Queries rendent l'état sans attendre le prochain
événement :

```powershell
Invoke-RestMethod http://localhost:8096/stores/stock
```

```powershell
Invoke-RestMethod "http://localhost:8096/stores/bursts/cust-lat2?lookback=PT24H"
```

Trois contrôles valent mieux qu'un `UP` :

- **l'état du client Streams**, dans les lignes `State transition` — l'actuator répond `UP` même
  avec un moteur en `ERROR` ;
- **les topics internes**, aux **deux** bornes (`--time -2` *et* `--time -1`), sans quoi le compte
  de records est faux sur une repartition ;
- **les records écartés** : `Skipping record for expired window` sous `KStreamWindowAggregate`, à
  compter avant de croire un agrégat.

---

## Les pièges payés, et ce qui les rend invisibles

Tous sont consignés dans `CLAUDE.md` §5 ; ce qui suit est ce qu'ils ont en commun.

| Piège | Pourquoi il ne se voit pas |
|---|---|
| `setAutoStartup(false)` n'empêche pas un `StreamsBuilderFactoryBean` de démarrer | les tests passent — **et consomment**, offsets commités à l'appui |
| RocksDB absent sur Windows ARM64 | actuator `UP`, repartition qui se remplit, **seul le changelog reste à zéro** |
| Deux fonctions, un seul `application-id` | aucune erreur, et la topologie survivante rend un résultat plausible |
| Une clé de binding dans la mauvaise branche (`.bindings` vs `.kafka.bindings`) | le binder l'ignore **en silence** ; une configuration ne se compile pas |
| `InteractiveQueryService` filtre par **nom du thread** | depuis un thread HTTP, ça ne marche que par un repli interne |
| `UnknownStateStoreException` hérite de `InvalidStateStoreException` | un défaut de câblage se présente en 503 « revenez plus tard » |
| Rétention de changelog fixée par un réglage d'application | rien dans l'`application.yml` ne parle du broker |
| Le nombre d'alertes dépend du **cache de records** | le broker en montrait 5, le driver en émet 6 pour les mêmes 5 fenêtres |

Ce dernier mérite sa phrase : **le nombre d'émissions d'une agrégation fenêtrée n'est pas une
propriété de la topologie**, c'est un artefact de cache. Un test écrit d'après les chiffres du
broker figerait l'artefact. N'asserter que l'**état final par fenêtre** — sauf à vouloir
précisément épingler la duplication, auquel cas c'est le driver qui fait foi, pas le broker.

Le dénominateur commun de toute la liste : **en Kafka Streams, le mode d'échec normal est le
silence.** Un record écarté, une partition perdue, un store qui ne charge pas, une clé de
configuration ignorée — rien ne lève, tout continue, et le résultat reste plausible. C'est
pourquoi cette phase a produit deux garde-fous de câblage (`StreamWiringTest`, `ApiWiringTest`),
une base de test qui coupe le moteur pour de bon (`OfflineStreamsTest`, qui neutralise le
`StreamsBuilderFactoryManager`) et onze tests `TopologyTestDriver`, plutôt que des paragraphes.

---

## Ce que cette phase ne couvre pas

- **Un rejeu fidèle de l'historique.** Il demanderait de rejouer dans l'ordre des `occurredAt` —
  ce que Kafka ne garantit qu'**au sein d'une partition** — ou une grace de la taille de
  l'historique, ce qui n'est plus un réglage métier mais un aveu. Les vérifications de cette phase
  se font donc sur des événements **frais**, et les chiffres tirés d'un rejeu sont toujours cités
  avec leur tolérance.
- **Un join stream-table temporellement correct**, faute de *versioned store* en mémoire. À
  documenter, pas à corriger ici.
- **La durabilité locale de l'état.** Stores en mémoire : au redémarrage, l'état se reconstruit
  depuis le changelog — plus lent à chaud, rigoureusement aussi correct. Le vrai risque est la
  **mémoire**, et rien ne borne un store en mémoire : c'est pourquoi `CustomerBurst` retient au
  plus 20 identifiants et compte séparément le total.
- **Les Interactive Queries à plusieurs instances.** Une requête ne voit que les partitions
  **locales** ; un `404` mentirait sur une clé hébergée ailleurs. L'aiguillage
  (`getKeyQueryMetadata` plus un RPC) est à la charge de l'application, et n'est pas fait.
- **La durée de vie d'un article.** Le topic d'état n'accepte aucune pierre tombale dans ce dépôt :
  la table honore une suppression si elle en reçoit une, mais rien ne retire jamais un article du
  catalogue. C'est un choix par défaut, pas une décision.
- **L'authentification**, phase 12. `analytics-service` expose ses stores en lecture sur le
  loopback, sans contrôle d'accès.
