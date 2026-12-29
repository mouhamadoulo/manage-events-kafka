# 10 — Tester de l'asynchrone : le troisième état d'un test

> Phase 10. Tests : `EmbeddedRoundTripTest`, `IntegrationStack`, `RealRegistryContractIT`,
> `SharedMigrationsIT`, `SchemaEvolutionIT`, `NoSleepInTestsTest`, `SagaStack`, `SagaEndToEndIT`,
> plus les deux tests de verrou réécrits, `JdbcInventoryLedgerIT` et `JdbcOrderSagaStoreIT`.
> CI : `.github/workflows/schema-compatibility.yml`.
> À lire après [04 — retry, DLQ, idempotence](04-retry-dlq-idempotence.md) et
> [06 — saga chorégraphiée](06-saga-choregraphiee.md) : ce sont les propriétés de ces deux fiches
> que la phase cherche à établir sans se mentir.

---

## Le problème

Un test synchrone a deux états : il passe, ou il échoue. Un test asynchrone en a **trois** — il
passe, il échoue, ou **il passe sans rien prouver**. Et le troisième ne se distingue du premier par
aucun signe : même sortie, même durée, même couleur dans le rapport. C'est le seul mode de panne de
toute cette phase, et il a été payé à chacune de ses sept tâches.

Ce n'est pas une question de rigueur, c'est structurel. Vérifier une propriété asynchrone demande
trois choses dont aucune n'est donnée :

1. **savoir quand regarder** — l'effet n'est pas là au retour de l'appel ;
2. **savoir où regarder** — l'effet est ailleurs, dans un autre processus, une autre base, un log ;
3. **savoir à quoi comparer** — la référence, pour une propriété d'évolution ou d'ordre, n'est pas
   dans le test.

Rater la première donne une attente par durée. Rater la deuxième donne une sonde qui tronque ou qui
lit l'artefact d'avant. Rater la troisième donne une tautologie. **Les trois sont vertes.**

---

## Cinq niveaux, et ce que chacun est seul à pouvoir dire

La question n'est pas « quel niveau est le bon » mais **quelle propriété n'existe qu'à ce
niveau-là**. Un test placé un cran trop bas ne teste pas la chose ; un cran trop haut, il la teste
cent fois plus lentement et en masquant la cause.

| Niveau | Ce qui n'existe qu'ici | Coût mesuré |
|---|---|---|
| **domaine pur** — ni Kafka, ni Spring, ni base | les invariants et la **détermination** : rejouer la même histoire redonne le même résultat | 36 tests de P10-T1, invisibles dans le temps de build |
| **broker embarqué, sans contexte** (`@EmbeddedKafka` seul) | le **choix de la partition** à partir de la clé, la survie des en-têtes, le fait qu'un second groupe relise tout | **0,66 s / test** |
| **broker embarqué + contexte** (`@SpringBootTest`) | le **câblage** : étages de retry, DLT, transactions, polling d'outbox | 1,00 à 2,35 s / test |
| **Testcontainers** — vrai broker, vrai registre, vrai Postgres | ce qu'un simulacre ne sait pas dire : codes HTTP du registre, règles de compatibilité, dialecte SQL, version du serveur | 3 conteneurs, démarrés **une fois pour la JVM** |
| **quatre processus** (`saga-e2e`) | qu'une commande traverse quatre services que **personne n'orchestre** | 33,8 s pour 2 tests, quatre JVM comprises |

Deux choses à retenir de cette table, toutes deux mesurées plutôt que supposées.

**Le « rapide » du niveau 2 ne vient pas du broker embarqué : il vient de l'absence de contexte.**
`@EmbeddedKafka` n'exige pas `@SpringBootTest` — `EmbeddedKafkaCondition` est une
`ExecutionCondition` **et** un `ParameterResolver` JUnit 5, donc sur une classe ordinaire elle
démarre le broker et l'injecte en paramètre. Mais le coût fixe reste le **broker** : une classe qui
l'amortit sur 18 tests s'en sort mieux qu'une qui en porte 3, et chaque jeu de propriétés distinct
crée un contexte **et un broker** de plus.

**Le niveau 5 n'est pas « le niveau 3 avec plus de services ».** Quatre contextes Spring dans une
JVM ne sont pas quatre services : leurs `application.yml` sont au **même chemin de classpath**, donc
un seul est visible. Les quatre ont lu celui d'`order-service`, ses migrations sont parties dans la
base `payments`, et le seul symptôme a été un `Port 8091 is already in use` au quatrième démarrage —
qui ne désigne ni la configuration ni le classpath. D'où quatre **processus**, `java -jar`, chacun
avec le sien.

---

## Savoir quand regarder : attendre le fait, jamais une durée

C'est la règle de la phase, et son énoncé usuel — « remplacer `Thread.sleep` par Awaitility » — en
rate le sens. Le dépôt ne comptait que **deux** `Thread.sleep`, et aucun des deux n'était une
attente : tous deux **tenaient un verrou de base** 600 ms, « le temps que l'autre transaction
arrive ». Un `await()` autour de l'assertion aurait été faux, ce n'est pas l'assertion qui attendait.

Ce que ces deux lignes cachaient est le troisième état, dans sa forme la plus pure : la **prémisse**
du test — « la seconde transaction a attendu le verrou » — n'était jamais vérifiée. Mesuré, en
reconstituant l'ancienne forme et en faisant arriver la seconde transaction **après** le commit :
**16 tests verts**. La seconde lisait zéro pour une tout autre raison, et l'assertion finale restait
vraie.

**Aucune durée ne peut établir cette prémisse, parce qu'une durée mesure la machine, pas le
verrou.** Le second test en donnait la preuve par l'autre bout : il l'exprimait en millisecondes
(`attente > holdMillis / 2`), donc il échouait sur une propriété parfaitement respectée dès que la
machine était chargée. Trop court, le test ne prouve rien ; trop long, il devient instable. Il n'y a
pas de bonne valeur, parce que la grandeur n'est pas la bonne.

Postgres, lui, publie le fait : un backend bloqué porte `wait_event_type = 'Lock'` dans
`pg_stat_activity`.

```java
await().atMost(Duration.ofSeconds(10)).until(() -> backendsBlockedOnALock() >= 1);
secondWasReallyBlocked.set(true);
connection.commit();
...
assertThat(secondWasReallyBlocked.get())
        .as("la seconde doit avoir ETE BLOQUEE sur le verrou, pas arrivee apres le commit")
        .isTrue();
```

La forme générale : **le fait cherché doit être observable, et il doit être asserté.** L'attendre
sans l'asserter laisse le test vert quand la condition est remplie pour une mauvaise raison — par
exemple quand elle était déjà vraie avant.

---

## Savoir où regarder : lire un topic sans se mentir

Un lecteur de test « écrit simplement » ment, et il ment comme un **fait sur Kafka**. Deux formes
naïves ont été payées en phase 7, l'une après l'autre, la seconde étant même *confirmée* par un test
passé au vert :

- **un seul `poll()` après `seekToBeginning` rend un lot, pas le topic.** Correct tant qu'il y a un
  ou deux records, puis il tronque en silence ;
- **boucler `while (position < endOffsets)` semble corriger cela et introduit une course** : la
  borne est lue une fois, juste après l'écriture, vaut encore 0, la boucle ne s'exécute pas, la
  méthode rend une liste **vide**.

Il n'existe d'ailleurs aucune borne d'offset fiable : les offsets des records abandonnés et des
marqueurs de contrôle ne sont jamais livrés. La forme qui tient sonde **jusqu'à N lots vides
d'affilée**, bornée par le temps, et enveloppe toute assertion de présence dans un `await` — le
retour d'`executeInTransaction` dit que le broker a accepté le commit, pas qu'un consumer neuf le
voit déjà.

Deuxième piège du même ordre, payé en P10-T2 : **`@EmbeddedKafka` démarre un broker pour toute la
classe, et rien n'efface les topics entre deux tests.** Une sonde qui lit « LE record » lit ceux des
tests précédents — `Expected size: 1 but was: 4`, après que les premiers tests de la classe sont
passés au vert, donc on soupçonne le dernier écrit. Deux réponses, et le choix est un arbitrage :
filtrer par **clé** (chaque test la sienne), ou un topic par test — plus propre, plus lent. C'est le
prix du broker partagé, c'est-à-dire de sa rapidité.

Enfin, une règle qui relève du même « où regarder » : **n'asserter que la garantie, pas la vérité
instable.** « Le record abandonné est visible en `read_uncommitted` » est vrai, et s'est révélé
instable — vert en 12 s sur un module seul, en timeout à 20 s dans le build complet, sans rien de
changé. Un test instable sur une propriété vraie est pire qu'inutile : il finit désactivé, et il
emporte les assertions voisines qui, elles, tiennent. On n'asserte donc que l'absence en
`read_committed`, rendue non triviale par une **sentinelle commitée après** l'abandon — la voir
prouve que la lecture a dépassé l'offset du record abandonné, sans quoi « ne contient pas » serait
vrai d'une lecture qui n'a rien lu.

---

## Savoir à quoi comparer : la tautologie, et comment elle se présente

C'est le troisième état sous sa forme la plus coûteuse, parce qu'un garde-fou tautologique est
**pire que pas de garde-fou du tout** : il fait croire la question réglée. Le dépôt en a produit
quatre, et la phase 10 en a ajouté un cinquième avant de le corriger.

| Garde-fou | Ce qu'il promettait | Ce qu'il comparait |
|---|---|---|
| `LISTENED_STAGES = 2` (phase 7) | aucun étage de retry orphelin | une constante à un commentaire qui dit de la garder égale |
| `SchemaCoherenceTest` (phase 9) | aucun schéma orphelin | les clés de `subjects.properties` à `subjects.properties` |
| `setAutoStartup(false)` (phase 9) | le moteur Streams ne consomme pas en test | un drapeau que le manager du binder ne lit pas |
| `rank()).isEqualTo(status.rank())` (P10-T1) | deux états n'ont pas le même rang | une expression à elle-même |
| `SchemaEvolutionIT`, 1ʳᵉ version (P10-T6) | aucun schéma ne devient cassant | le fichier du disque au **jar installé** de la version d'avant |

Le dernier est le plus instructif, parce qu'il a été écrit *en connaissant* les quatre autres.
`SchemaCatalog` lit le schéma par `ClassPathResource`, donc `target/classes` — ou, si le module n'a
pas été reconstruit, le jar du dépôt local. Premier sabotage : `currency` passé à `number` sur le
disque, `./mvnw -pl common-kafka verify` → **4 tests verts**, le garde-fou tout neuf comparant une
version saine de `common-events` à elle-même. Le symptôme ne dépend pas du code mais de l'**ordre de
build** : en `verify -Pintegration` complet, les ressources sont recopiées d'abord, donc il mord.

**La règle qui sort de ces cinq cas : dériver du fait, depuis une source que la chose contrôlée ne
peut pas éditer.** Et les sources disponibles sont peu nombreuses.

| Ce qu'on veut garder | La source qui ne se déclare pas |
|---|---|
| les étages de retry réellement écoutés | le registre des conteneurs, `ListenerContainerRegistry`, par topic métier |
| les schémas présents | `Files.list` du répertoire, jamais la table des sujets |
| la forme des tests (pas de `sleep`) | le système de fichiers, `*/src/test/java` de chaque module |
| l'évolution d'un contrat | l'**historique git** — `git show <base>:<fichier>` |
| l'état d'une saga | les **quatre bases**, pas les topics qu'on vient d'écrire |

Et trois détails qui font la différence entre un garde-fou et une tautologie, tous payés :

- **un plancher**. `NoSleepInTestsTest` exige 60 fichiers explorés, sans quoi un chemin faux
  rendrait le test vert. De même, `SchemaEvolutionIT` échoue si **zéro** schéma a pu être comparé au
  point de base — le mode de panne d'un garde-fou fondé sur l'historique, et il est muet.
- **un motif construit**. `"Thread" + ".sleep("`, pour que le garde-fou se couvre lui-même au lieu
  de devoir s'exclure — un trou par lequel la forme interdite revient.
- **les commentaires retirés avant analyse**. La première version a signalé… le commentaire qui
  explique pourquoi les `sleep` ont été retirés. Un contrôle qui interdit d'écrire *au sujet* de ce
  qu'il interdit se contourne en ne documentant plus rien.

---

## Une mesure fausse vaut moins qu'aucune mesure

Ce dépôt écrit « mesuré » plutôt que « sans doute », et cette discipline a produit son propre
défaut. CLAUDE.md §5 a porté pendant six tâches l'affirmation suivante, présentée comme une mesure :
ajouter un champ `required` à un schéma est jugé **compatible** par `cp-schema-registry:8.4.1`.

C'est faux. Remesuré en P10-T6, verbose à l'appui : `testCompatibility` rend **false**, sur
`REQUIRED_PROPERTY_ADDED_TO_UNOPEN_CONTENT_MODEL` — et le refus ne tient pas à
`additionalProperties: false`, le même schéma ouvert étant refusé pareillement. Ce qui est logique :
BACKWARD exige que le nouveau schéma relise les anciens messages, qui n'ont pas le champ.

**La mesure d'origine portait sur une mutation par `String.replace` dont l'ancre n'avait pas trouvé
sa cible** — donc sur le schéma intact, que le registre juge compatible et ré-enregistre sans créer
de version (`getAllVersions` reste `[1]`, mesuré). Autrement dit : le défaut que la puce décrivait
*en corollaire* était la cause de son propre contre-exemple, et personne ne l'a vu parce que le
résultat était surprenant et que la surprise tient lieu d'intérêt.

Deux conséquences de méthode, qui dépassent les schémas :

1. **toute mutation soumise à un système externe est précédée d'un `isNotEqualTo` sur le texte
   d'origine.** `SchemaEvolutionIT` épingle désormais le mécanisme lui-même, dans un test nommé
   « un schéma **inchangé** est jugé compatible », pour que la prochaine personne le découvre en
   20 ms plutôt qu'en revue de déploiement ;
2. **une affirmation « mesure à l'appui » n'est une mesure que si la chose mesurée a eu lieu.** Le
   `isNotEqualTo` n'est pas un détail de test : c'est ce qui distingue une mesure d'une croyance.

---

## Comment le casser, pour voir l'échec

Toutes ces vérifications ont été faites, et c'est leur **résultat** qui est consigné, pas leur
intention. Un garde-fou dont on n'a pas vu l'échec n'est pas un garde-fou.

| Sabotage | Ce qui s'est passé |
|---|---|
| seconde transaction qui ne prend plus le verrou | `ConditionTimeoutException` après 10 s — là où le `sleep` passait au vert |
| ancienne forme du test, seconde transaction arrivant **après** le commit | **16 tests verts** : l'angle mort du `sleep`, prouvé plutôt que supposé |
| `Thread.sleep(600)` planté dans un test de `shipping-service` | échec nommant le fichier ; retiré → vert |
| la saga lancée **sans `payment-service`** | `ConditionTimeoutException` au bout des 60 s d'attente : le test exige bien les quatre services |
| `currency` passé à `number` dans `OrderPlaced.json` (candidat lu du **classpath**) | **4 tests verts** — le défaut du garde-fou, pas du schéma |
| la même édition, candidat lu du **disque** | échec nommant le schéma, la règle du registre, le point de base, les 10 comparés et les 2 sans prédécesseur |
| la ligne de sujet retirée pour un nouveau type (phase 9) | **seul** le nouveau test échoue, les quatre anciens restent verts : la tautologie mesurée au lieu d'être supposée |

Le dernier mérite d'être la forme standard : pour vérifier qu'un garde-fou neuf n'est pas redondant,
on casse ce qu'il garde et on regarde **lesquels** des tests échouent. Si les anciens restent verts,
le nouveau couvre bien ce qu'il annonce.

---

## Comment vérifier

```powershell
./mvnw test -fae
```

576 tests unitaires, 9 modules, aucun conteneur, aucun broker du poste.

```powershell
./mvnw verify -Pintegration -fae
```

177 tests d'intégration en plus, 10 modules, 3 min 45 : les conteneurs sont démarrés **une fois pour
la JVM de test** de chaque module (*singleton container pattern*, et non `@Testcontainers`, qui les
arrêterait à chaque classe).

```powershell
./mvnw -B -pl common-kafka -am verify -Pintegration -Dit.test=SchemaEvolutionIT -Dtest=SchemaCoherenceTest -Deda.schema.baseline=main
```

La seule vérification qui a besoin d'un **point de comparaison** : 20,5 s, et c'est à l'identique ce
que lance `.github/workflows/schema-compatibility.yml` sur une pull request, avec
`origin/<base_ref>` et `fetch-depth: 0`. Sans cette profondeur, le commit du point de base n'est pas
dans le clone — et le test échoue alors **franchement**, ce qui était le but : un garde-fou
d'historique doit refuser de tourner plutôt que passer à vide.

---

## Les pièges payés, et ce qui les rend invisibles

| Piège | Pourquoi on ne le voit pas |
|---|---|
| une attente par durée | le test est vert, et le rester est précisément le problème |
| `@EmbeddedKafka` partagé par la classe | l'échec arrive **après** que les premiers tests sont passés |
| un seul `poll()` pour lire un topic | juste tant qu'il y a un ou deux records |
| `while (position < endOffsets)` | la borne est lue avant que l'écriture ne soit visible |
| quatre contextes Spring dans une JVM | le symptôme est un conflit de **port** |
| `SpringApplicationBuilder.properties()` | « properties » désigne les **défauts**, donc l'`application.yml` gagne |
| un identifiant de test tombant dans un marqueur métier (`-ko`) | le test voit bien une commande annulée, par **l'autre** chemin |
| un garde-fou qui lit le classpath | son verdict dépend de l'ordre de build, pas du code |
| une mesure tirée d'une mutation qui n'a pas eu lieu | le résultat est surprenant, et la surprise tient lieu d'intérêt |
| un rapport surefire d'un module non rejoué | les chiffres de la **fois d'avant** sont indiscernables d'un vrai résultat |

Le dernier est de méthode plus que de code, et il a failli faire partir une conclusion inverse dans
un rapport : un réacteur Maven arrêté au premier module en échec laisse les rapports des modules
**suivants** dans leur état précédent. `-fae` quand on veut l'état de tous les modules, et afficher
l'**âge** du fichier à côté de chaque chiffre lu.

---

## Ce que cette phase ne couvre pas

- **Le workflow de CI n'a jamais tourné sur un runner.** Ce dépôt n'a pas de remote GitHub : ce qui
  est vérifié est la **commande** que le workflow lance, à l'identique, en local. Le fichier le dit
  lui-même, et c'est exactement le genre de déclaration non vérifiée que le reste de cette fiche
  passe son temps à démonter — mieux vaut l'écrire que le laisser croire.
- **Les deux schémas sans prédécesseur.** `FraudSuspected` et `StockStateChanged` sont nés après le
  point de base : rien à comparer, et le test le **dit** dans son message plutôt que de les compter
  comme un succès. Ils entreront dans la garde à la première fusion.
- **Le test de bout en bout ne couvre que deux chemins.** Nominal et compensation par rupture de
  stock. La compensation par refus de paiement, l'expiration d'une commande, le rejeu depuis la DLT
  et la détection de fraude ne sont vérifiés qu'à leur propre niveau.
- **Aucune mesure de performance n'est un test.** Les chiffres de débit des phases 3 et 7 vivent
  dans `docs/TASKS.md`, pas dans une assertion : un seuil de débit dans un test échoue sur une
  machine chargée, et c'est le même défaut que le seuil en millisecondes de P10-T4.
- **La couverture n'est pas mesurée.** Aucun JaCoCo, aucun seuil. Une couverture élevée dit qu'une
  ligne a été exécutée, pas qu'une propriété a été établie — et toute cette fiche porte sur l'écart
  entre les deux.
- **Les tests ne vérifient pas l'absence d'authentification**, qui est un choix assumé jusqu'à la
  phase 12 : tout est en PLAINTEXT sur le loopback.
