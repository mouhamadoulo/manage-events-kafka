# TASKS.md — suivi d'avancement

**Source de vérité de l'avancement du projet.** Toute tâche terminée est cochée ici, datée, avec sa commande de vérification exécutée.

Dernière mise à jour : **2026-12-29**

## Légende

| Symbole | État |
|---|---|
| `[ ]` | à faire |
| `[~]` | en cours |
| `[x]` | fait + vérifié |
| `[-]` | abandonné (raison en note) |

Convention d'ID : `P<phase>-T<tâche>`. Les tâches se réfèrent par leur ID dans les commits et les ADR.

---

## Tableau de bord

| Phase | Thème | Tâches | Fait | État |
|---|---|---|---|---|
| 0 | Socle & infra | 9 | 9 | **terminée** |
| 1 | Producer / Consumer fondamentaux | 8 | 8 | **terminée** |
| 2 | Contrats & JSON Schema | 7 | 7 | **terminée** |
| 3 | Fiabilité producer | 6 | 6 | **terminée** |
| 4 | Fiabilité consumer : retry, DLQ, idempotence | 8 | 8 | **terminée** |
| 5 | Outbox transactionnel | 6 | 6 | **terminée** |
| 6 | Saga chorégraphiée & compensation | 9 | 9 | **terminée** |
| 7 | Transactions Kafka & exactly-once | 6 | 6 | **terminée** |
| 8 | Event sourcing & CQRS | 10 | 10 | **terminée** |
| 9 | Kafka Streams | 10 | 10 | **terminée** |
| 10 | Stratégie de test | 7 | 7 | **terminée** |
| 11 | Observabilité & exploitation | 8 | 8 | **terminée** |
| 12 | Prod-readiness & sécurité | 9 | 5 | **en cours** |
| 13 | Synthèse & restitution | 5 | 0 | à faire |
| | **Total** | **108** | **99** | |

---

## Phase 0 — Socle & infra

Objectif : un broker KRaft qui tourne, un build multi-module qui passe, de quoi observer.

- [x] **P0-T1** Installer JDK 25, pointer `JAVA_HOME`.
      *Vérif* : Microsoft OpenJDK **25.0.2+10 LTS** déjà présent à
      `C:\Users\mouha\Documents\WorkspaceJAVA\1-MesJDKs\MicrosoftOpenJDKs\jdk-25.0.2+10`.
      Le JDK du `PATH` reste un 21 → `JAVA_HOME` à positionner par session (cf. README).
- [x] **P0-T2** `git init`, `.gitignore` Java/Maven/IDE, premier commit.
      *Vérif* : `git status` propre.
- [x] **P0-T3** Parent `pom.xml` : Boot 4.2.0, BOM Spring Cloud 2026.0.0, `release=25`, repo `packages.confluent.io`, modules déclarés.
      *Vérif* : `./mvnw -N validate`.
- [x] **P0-T4** Maven wrapper 3.9.13 committé.
      *Vérif* : `./mvnw -version`.
- [x] **P0-T5** `infra/docker-compose.yml` : `apache/kafka:4.4.0` en **KRaft** mono-nœud, `confluentinc/cp-schema-registry:8.4.1`, `kafbat/kafka-ui:v1.5.1`, `postgres:18-alpine`.
      *Vérif* : `docker compose up -d --wait` → **4 services healthy**. Schema Registry répond
      `compatibilityLevel = BACKWARD`, Kafka UI renvoie HTTP 200, Postgres expose les 5 bases
      (`orders`, `payments`, `inventory`, `shipping`, `notifications`).
      Deux corrections nécessaires, documentées dans CLAUDE.md §5 : volume Postgres 18 sur
      `/var/lib/postgresql` (et non `.../data`), et préfixe `PLAINTEXT://` — non `INTERNAL://` —
      pour `SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS`.
- [x] **P0-T6** Script `infra/topics/create-topics.sh` : tous les topics du tableau de CLAUDE.md §2, partitions et politique de nettoyage incluses.
      *Vérif* : **17 topics créés**. `--describe` confirme
      `shop.order.events.v1` → `PartitionCount: 3, cleanup.policy=delete, retention.ms=604800000`
      et `shop.order.store.v1` → `PartitionCount: 3, cleanup.policy=compact`.
      Variante PowerShell fournie (`create-topics.ps1`). Piège Git Bash corrigé :
      `MSYS_NO_PATHCONV=1`, sinon `docker exec` sort en 127 (cf. CLAUDE.md §5).
- [x] **P0-T7** Modules vides `common-events`, `common-kafka` + squelettes des 6 services, chacun avec Actuator et son port.
      *Vérif* : `./mvnw clean verify` → **BUILD SUCCESS**, 9 modules, 6 tests de contexte verts
      (`Tests run: 1, Failures: 0, Errors: 0` par service), 6 jars Boot produits.
- [x] **P0-T8** `docs/adr/ADR-001-choix-stack.md` : pourquoi KRaft, JSON Schema plutôt qu'Avro, saga chorégraphiée plutôt qu'orchestrée.
- [x] **P0-T9** `docs/patterns/00-pourquoi-event-driven.md` : couplage temporel vs logique, ce que Kafka apporte, ce qu'il coûte.

---

## Phase 1 — Producer / Consumer fondamentaux

Objectif : sentir physiquement partitions, clés, groupes et offsets.

- [x] **P1-T1** `OrderPlaced` en record dans `common-events` avec l'enveloppe complète (`eventId`, `occurredAt`, `correlationId`, …).
      *Vérif* : `./mvnw -pl common-events test` → **11 tests verts**. `EventEnvelope.root()` /
      `causedBy()` testés sur une chaîne de 4 événements. Aller-retour JSON sans perte et
      champs exacts du contrat vérifiés. Commit `cf2e803`.
      Décision : `version` = version du **contrat**, pas la séquence de l'agrégat (champ
      distinct en phase 8). `isRoot()` est `@JsonIgnore` — un accesseur préfixé `is` ajoutait
      un champ `"root"` non déclaré au JSON.
- [x] **P1-T2** `order-service` : `POST /orders` → publication `OrderPlaced` sur `shop.order.events.v1`, clé = `orderId`.
      *Vérif* : `POST /orders` → **202 Accepted**, `{"partition":0,"offset":0}`.
      `kafka-console-consumer --property print.key=true --property print.headers=true`
      affiche `cle=order-7f7f4283-…`, headers `eventId/eventType/correlationId`, et **aucun**
      header `__TypeId__`. Commit `685cefd`.
      Durcissement après revue de sécurité : `@Positive`, `@Digits(7,2)` et bornes de taille
      sur l'entrée (POST avec 2000 décimales → 400). Prix et `customerId` fournis par le
      client restent des limites assumées du labo → **P12-T8**.
- [x] **P1-T3** `notification-service` : consumer `@KafkaListener`, log de l'événement.
      *Vérif* : `partitions assigned: [shop.order.events.v1-0, -1, -2]` au démarrage, puis
      `recu #1 OrderPlaced cle=order-7f7f4283-… partition=0 offset=0`. `GET /stats` →
      `{"received":1,"byPartition":{"0":1}}`. Commit `6cb3252`.
      Le `JacksonJsonDeserializer` reste **nu** jusqu'à la phase 4 : un message illisible
      bloque la partition. Commenté dans l'`application.yml`, c'est la démonstration à faire
      en P4.
- [x] **P1-T4** **Expérience partitions** : publier 100 commandes sur 3 partitions, observer la répartition par clé.
      *Vérif* : `infra/experiments/p1-t4-partitions.ps1` → **33 % / 30 % / 37 %** sur 100 clés
      distinctes. Même clé 5 fois → **toujours la partition 2**. Commit `251f07d`.
      Piège trouvé en route : un BOM UTF-8 ajouté par un pipe PowerShell change la clé
      (`\uFEFForder-A`) et donc la partition, à affichage identique.
- [x] **P1-T5** **Expérience consumer group** : lancer 2 puis 4 instances de `notification-service`, observer l'assignation et le rebalancing.
      *Vérif* : `infra/experiments/p1-t5-rebalancing.ps1` + `--describe` → 1 instance : 3
      partitions ; 2 : 2+1 ; 3 : 1 chacune ; **4 : une instance sans partition, 0 événement**.
      L'instance écartée n'est pas la dernière démarrée. Commit `50066c9`.
- [x] **P1-T6** **Expérience offsets** : reset d'offset sur un groupe, rejeu complet, puis `--to-datetime`.
      *Vérif* : `infra/experiments/p1-t6-offsets.ps1` → reset refusé sur groupe actif
      (`current state is Stable`) ; `--to-earliest` → offsets 0, LAG 86/95/91, **272
      événements retraités** ; `--to-datetime` → offsets 31/39/31, **171 événements**.
      Mesure notable : **47 s** avant que le groupe passe à `Empty` après un `kill` (pas de
      `LeaveGroup`, expiration de `session.timeout.ms`). Commit `251ae8e`.
- [x] **P1-T7** Comparer `@KafkaListener` (spring-kafka) et binding fonctionnel Spring Cloud Stream 5.1.0 sur le même cas ; décider l'usage par module.
      *Vérif* : `infra/experiments/p1-t7-deux-modeles.ps1` → les deux consomment 5/5 ;
      démarrage 4,3 s contre 3,7 s ; 180 contre 599 lignes de log. `./mvnw clean verify` →
      BUILD SUCCESS, 9 modules. Commit `2627259`.
      Décision (ADR-002) : **spring-kafka** pour les 5 services de la saga, **Spring Cloud
      Stream** pour `analytics-service` (Kafka Streams). Le profil `cloud-stream` de
      `notification-service` reste en état de marche comme terrain de comparaison.
- [x] **P1-T8** `docs/patterns/01-partitions-cles-groupes.md` + `docs/adr/ADR-002-spring-kafka-vs-cloud-stream.md`.
      *Vérif* : les deux fiches écrites avec les mesures réelles des expériences T4 à T7, et
      un tableau « comment le casser pour voir l'échec ».

---

## Phase 2 — Contrats & JSON Schema

Objectif : des événements versionnés, validés au broker, qui évoluent sans casser les consumers.

- [x] **P2-T1** JSON Schemas de tous les événements dans `common-events/src/main/resources/schemas/`.
      *Vérif* : `OrderPlaced.json` porte les contraintes que le record Java ne sait pas
      exprimer (`^[A-Z]{3}$` sur la devise, `minItems`, `format: date-time`). Un test vérifie
      que le titre du schéma est bien l'`eventType`, puisque c'est lui qui forme le sujet.
      `subjects.properties` dit sur quel topic chaque schéma circule. Commit `6b38dda`.
- [x] **P2-T2** `KafkaJsonSchemaSerializer` / `Deserializer` 8.4.1 configurés, `auto.register.schemas=false` (enregistrement explicite).
      *Vérif* : `./mvnw -pl common-kafka -am test` → **8 tests verts**. De bout en bout :
      3 `POST /orders` → 3 événements consommés. `od -c` sur le topic montre
      `        004 {` — octet magique 0, id de schéma 4, puis le JSON.
      Commits `6b38dda`, `8fd1a34`.
      `EventJsonSchemaSerializer` impose le schéma du fichier (le schéma dérivé de la classe
      s'appellerait `"Order Placed"`), `json.fail.invalid.schema=true` (défaut `false` : un
      message hors contrat partait sans un mot) et `TopicRecordNameStrategy`.
- [x] **P2-T3** Enregistrement des schémas au build (plugin Maven ou script), avec stratégie de sujet `TopicRecordNameStrategy`.
      *Vérif* : `infra/schemas/register-schemas.ps1` → **4 sujets** (topic de base, retry-1,
      retry-2, DLT), tous `id=4` — les ids de schéma sont globaux, les sujets ne sont que des
      pointeurs. Commit `8fd1a34`.
      Découvert par un test : le nom du topic faisant partie du sujet, les topics dérivés ont
      besoin de leur propre enregistrement, sinon `Error retrieving latest version`.
- [x] **P2-T4** Compatibilité `BACKWARD` imposée sur tous les sujets.
      *Vérif* : `Invoke-RestMethod http://localhost:8081/config/<sujet>` → `BACKWARD` sur les
      4 sujets, et `BACKWARD` en global. Commit `8fd1a34`.
- [x] **P2-T5** **Expérience évolution** : ajouter un champ optionnel → passe. Ajouter un champ requis → rejeté. Documenter les deux.
      *Vérif* : `infra/schemas/p2-t5-evolution.ps1`, sur un sujet de laboratoire supprimé à la
      fin (le contrat réel reste en v1). Commit `6b11f80`.
      A champ optionnel → **compatible** ; B champ requis → refusé
      (`REQUIRED_PROPERTY_ADDED_TO_UNOPEN_CONTENT_MODEL`) ; C retrait d'un champ → refusé
      (`PROPERTY_REMOVED_FROM_CLOSED_CONTENT_MODEL`).
      C n'était pas prévu : c'est le coût d'`additionalProperties: false`. Le modèle fermé
      attrape les fautes de frappe **et** rigidifie l'évolution.
- [x] **P2-T6** Résoudre le conflit Jackson 2 / Jackson 3 si les serdes Confluent le déclenchent.
      *Vérif* : `./mvnw -pl common-kafka dependency:tree` → `tools.jackson.core:jackson-databind:3.1.8`
      et `com.fasterxml.jackson.core:jackson-databind:2.21.8` cohabitent. Commit `6b38dda`.
      Il n'y a pas de conflit de versions, les packages différant. Le vrai problème est que
      les serdes Confluent sérialisent en Jackson 2, qui écrit un `Instant` en timestamp
      décimal là où la phase 1 produisait de l'ISO-8601 : le type d'un champ du contrat
      changeait silencieusement. Corrigé par un mapper Jackson 2 explicite.
- [x] **P2-T7** `docs/patterns/02-schema-registry-evolution.md`.
      *Vérif* : fiche écrite avec les mesures réelles, les codes d'erreur du registre, et les
      trois incidents rencontrés — `Unknown magic byte!` (un changement de format est une
      migration, pas une évolution), `error code: 40403` (supprimer un schéma casse le passé),
      et le format des dates selon la bibliothèque qui sérialise.

---

## Phase 3 — Fiabilité producer

Objectif : savoir exactement ce qu'un `send()` garantit, et ce qu'il ne garantit pas.

- [x] **P3-T1** `acks=all`, `enable.idempotence=true`, `max.in.flight=5`, `retries` — expliquer chaque valeur en commentaire.
      *Vérif* : `order-service/src/main/resources/application.yml`, section `producer` — chaque
      valeur commentée avec ce qu'elle garantit et ce que valent les autres choix. Deux points
      notés : sur un labo mono-nœud `acks=all` ne protège de rien (une seule replica), et
      `max.in.flight=5` ne préserve l'ordre que **grâce** à l'idempotence. Commit `289a516`.
- [x] **P3-T2** Gestion du `CompletableFuture` de `send()` : callback d'échec, pas de fire-and-forget silencieux.
      *Vérif* : `publish()` déballe la `CompletionException`, journalise la cause Kafka réelle
      et lève `EventPublicationFailedException` → **503** avec un message générique.
      `publishAsync()` impose un `whenComplete`. Commit `289a516`.
      Durcissement après revue de sécurité : le 503 ne renvoie plus le message du client
      Kafka, qui nomme l'hôte du broker, celui du registre, le sujet et les timeouts.
- [x] **P3-T3** **Expérience perte de message** : `acks=0`, tuer le broker pendant un envoi en rafale, compter les messages perdus.
      *Vérif* : `infra/experiments/p3-t3-perte.ps1`, 200 000 messages, `docker kill` à 4 s.
      Commit `b641905`.
      `acks=0` → 7 481 déclarés envoyés, **6 231 dans le topic : 1 250 perdus en silence**.
      `acks=all` → 62 769 déclarés, 62 769 stockés, **écart nul**, et 3 978 échecs comptés
      donc visibles.
- [x] **P3-T4** **Expérience duplication** : désactiver l'idempotence, forcer un timeout de retry, constater le doublon.
      *Vérif* : `infra/experiments/p3-t4-doublons.ps1`, `request.timeout.ms=5` pour que
      l'accusé arrive toujours trop tard. Commit `b641905`.
      Sans idempotence : **47 156 records pour 20 000 `eventId` distincts** (+135,8 %). Avec :
      20 000 records, 0 doublon.
      Trois impasses documentées, dont `docker pause` qui ne duplique pas — geler le broker
      l'empêche aussi bien d'écrire que d'accuser.
- [x] **P3-T5** Tuning `linger.ms` / `batch.size` / `compression.type` ; mesurer le débit avant/après.
      *Vérif* : `infra/experiments/p3-t5-debit.ps1`, 3 000 messages, 3 essais, médiane, après
      échauffement. Commit `289a516`.
      **Conclusion inverse de celle attendue** : la dispersion entre essais d'un même scénario
      (11 583 à 26 548 msg/s) dépasse l'écart entre scénarios. Les trois réglages ne sont pas
      mesurables ici ; seule la validation JSON Schema déplace la médiane (x1,48).
      Sans échauffement, le scénario de référence tombait à 773 msg/s et **tous les écarts
      étaient faux**, dans le sens flatteur.
- [x] **P3-T6** `docs/patterns/03-garanties-producer.md`.
      *Vérif* : fiche écrite avec les trois mesures, les quatre horloges du producteur
      (`max.block.ms`, `request.timeout.ms`, `delivery.timeout.ms`, `linger.ms`) et ce que
      l'idempotence producteur ne couvre pas.

---

## Phase 4 — Fiabilité consumer : retry, DLQ, idempotence

Objectif : un consumer qui survit à un message empoisonné et à un rejeu.

- [x] **P4-T1** Table `processed_event` + intercepteur d'idempotence réutilisable dans `common-kafka`.
      *Vérif* : `./mvnw -pl common-kafka -am test` → **64 tests verts**.
      `JdbcProcessedEventStoreIT` sous `-Pintegration` → **7 tests** contre un vrai Postgres
      18.7 (Testcontainers 2.0.5) : premier `insert` 1 ligne affectée, second 0.
      Commits `2d92e16`, `a055544`.
      Clé primaire **composite** `(event_id, consumer_group)`, écart avec CLAUDE.md §4 validé
      par l'utilisateur et §4 corrigé : les 5 services de la saga liront les mêmes topics dans
      5 groupes. `source_topic` hors de la clé, sinon chaque étage de retry rejouerait l'effet.
      Correctif de sécurité `a055544` : `failure()` ne défait que la marque posée par
      `intercept()`. Sans cela, une copie illisible d'un événement effaçait la marque d'un
      travail déjà fait, et la livraison suivante rejouait l'effet métier.
- [x] **P4-T2** Test : rejouer deux fois le même `eventId` → un seul effet métier.
      *Vérif* : `IdempotentRecordInterceptorTest` (10 tests, écrits avant l'implémentation) et
      `RetryChainTest.twoDeliveriesOfTheSameEventIdProduceASingleEffect` de bout en bout sur
      broker embarqué — les **deux** records sont dans le topic, le compteur métier reste à 1.
      C'est le consumer qui déduplique, pas le producteur : l'idempotence producteur de la
      phase 3 ne couvre pas ce cas.
- [x] **P4-T3** `DefaultErrorHandler` + `ExponentialBackOff`, distinction erreurs **retryables** / **non-retryables**.
      *Vérif* : `ErrorClassificationTest` → **8 tests**. Non-retryable → recoverer au 1er échec ;
      transitoire → 3 tentatives puis recoverer. Commit `319aa68`.
      `javap -c` sur `ExceptionClassifier` montre que spring-kafka classe déjà 6 exceptions
      non-retryables par défaut : on les redéclare pour que le classement se **lise**.
      `ExponentialBackOff` de spring-core 7.1.0 et non `ExponentialBackOffWithMaxRetries` —
      seul le premier a `setJitter`.
- [x] **P4-T4** Topics de retry étagés (`retry-1`, `retry-2`) avec délais croissants, puis DLT.
      *Vérif* : `RetryTopologyTest` 9 tests, `RetryStageSupportTest` 11 tests. Horodatages
      réels relevés dans `RetryChainTest` (délais ramenés à 400 ms / 900 ms) :
      échec à `20:15:46.177` → retraité depuis `.retry-1` à `46.752`, depuis `.retry-2` à
      `47.305`. Commits `67daae8`, `a1bbcf5`.
      Le différé **lève** `NotYetDueException` au lieu de sortir normalement : la première
      version faisait `pause` + `seek` + retour normal et **perdait tous les messages en
      attente**, sans une ligne de log (`failure()` n'étant appelé que sur exception, la marque
      d'idempotence restait en place).
      Trouvaille : `ContainerPausingBackOffHandler` met en pause **tout le conteneur**, pas la
      partition — d'où un handler maison et une `TopicPartition` portée par l'exception.
      Correctif de sécurité `a1bbcf5` : `x-origin-timestamp` vient du producteur, donc
      l'attente est bornée par le délai de l'étage (une valeur très future suspendait la
      partition pour des années, une valeur négative débordait).
- [x] **P4-T5** `DeadLetterPublishingRecoverer` : headers de cause, stacktrace, topic/partition/offset d'origine.
      *Vérif* : `DiagnosticHeadersTest` 5 tests, `DeadLetterRoutingTest` 7 tests. En réel,
      `GET /admin/dlt` renvoie `originTopic`, `retryStage`, `exceptionType`, `failedAt`.
      Commit `a38a8c2`.
      `x-origin-topic` et `x-origin-timestamp` sont posés **une seule fois** : les
      `kafka_dlt-original-*` du framework sont réécrits à chaque étage et désignent `.retry-1`
      au bout de deux étages.
- [x] **P4-T6** **Expérience poison message** : publier un payload invalide, vérifier qu'il ne bloque pas la partition.
      *Vérif* : `infra/experiments/p4-t6-poison.ps1`, les deux runs. Commit `956f5a4`.
      **Protégé** : 20 valides publiés, **20 traités**, 1 message en `.dlt`, 0 en `.retry-1`,
      lag 0. **Témoin** (sans `ErrorHandlingDeserializer`) : 20 publiés, **10 traités**, 0 en
      `.dlt`, **lag 11, offset figé à 6641** — celui du message empoisonné.
      `.retry-1` à 0 côté protégé : un échec de désérialisation est non-retryable.
      Cette expérience a seule révélé que `org.flywaydb:flyway-core` **n'applique aucune
      migration** sans `spring-boot-starter-flyway` (auto-configurations découpées en modules
      en Boot 4) — en silence, et chaque événement partait en DLT sur
      `BadSqlGrammarException`.
- [x] **P4-T7** Endpoint d'administration de rejeu depuis la DLT (sélectif, idempotent).
      *Vérif* : `DltReplayTest` 9 tests, puis en réel sur l'infra Docker —
      `{"republished":1}` aux **deux** appels, compteur métier 0 → 1 → **1**.
      Commits `058b4e2`, `7fe711f`.
      La propriété vraie n'est pas « un rejeu est sauté » (faux : la marque a été effacée par
      l'échec) mais **« deux rejeux, un seul effet »**. C'est le consumer qui déduplique.
      Trois garde-fous testés : destination lue dans le **message** (`x-origin-topic`, sinon le
      rejeu republierait sur `.dlt` et bouclerait), bornes du log lues avant de chercher, borne
      dure à 100 offsets. Lecture par `assign` + `seek` **sans `group.id`**, vérifiée par
      `Admin.listGroups()`.
      Deux correctifs : `offsets:[null]` rendait 500 au lieu de 400, et les services sont
      désormais liés au **loopback** — le javadoc affirmait `127.0.0.1` alors que Spring Boot
      écoute sur `0.0.0.0` (CLAUDE.md §1 ne couvrait que les ports Docker).
- [x] **P4-T8** `docs/patterns/04-retry-dlq-idempotence.md`.
      *Vérif* : fiche écrite avec les mesures réelles des trois expériences, les huit façons de
      casser le mécanisme et ce qu'on voit alors, et la comparaison avec `@RetryableTopic`
      (dont le décalage de nommage est mesuré par `javap`). CLAUDE.md §1, §3, §4 corrigés et
      10 pièges ajoutés en §5.

---

## Phase 5 — Outbox transactionnel

Objectif : résoudre le dual-write problem — base et Kafka ne peuvent pas partager une transaction.

- [x] **P5-T1** **Démontrer le problème** : commit base + crash avant `send()` → événement perdu. Reproductible par test.
      *Vérif (2026-11-28)* : `DualWriteLossIT` → **2 tests verts**, les deux moitiés du
      problème prouvées — état commité sans événement, puis événement publié sans état.
      Commit `10910d9`.
      Trois précautions sans lesquelles le test serait vert sans rien prouver : un
      `TransactionTemplate` **fermé** avant l'envoi (sinon l'exception du publisher annulerait
      l'écriture et le test démontrerait l'inverse), une vérification lue depuis une **autre**
      connexion, et un `@BeforeEach` qui remet le double à zéro — il avait manqué, et le test
      était effectivement vert par accident.
- [x] **P5-T2** Table `outbox` (`id`, `aggregate_id`, `event_type`, `payload`, `headers`, `created_at`, `published_at`).
      *Écart acté le 2026-11-28* : la colonne `headers` est remplacée par des colonnes
      explicites — `event_id`, `correlation_id`, `partition_key`, `topic`. Un blob de headers
      sérialisés n'est ni interrogeable ni vérifiable, et les trois headers de contrat sont
      connus et stables (`EventHeaders`). S'ajoutent `aggregate_sequence` (la garantie d'ordre :
      `id` est attribué à l'`INSERT`, pas au `COMMIT`, donc il ne la donne pas), `attempts` /
      `last_error` / `quarantined_at` (une ligne impossible à publier arrêterait sinon toute
      l'outbox sans trace), et une table `outbox_progress` qui porte la borne de contiguïté —
      elle ne peut pas vivre dans `outbox`, que la purge vide.
      *Vérif (2026-11-28)* : `OutboxSchemaIT` → **7 tests verts**. Les index partiels sont
      vérifiés par `explain`, et non par leur simple existence : celui du polling porte sur
      `(aggregate_id, aggregate_sequence)` et ne sert **pas** `min(created_at)`. Commit `db2e5b8`.
- [x] **P5-T3** Écriture état + outbox dans **une seule** transaction JPA.
      *Vérif (2026-12-06)* : `SingleTransactionIT` → **3 tests verts** ; `./mvnw clean verify`
      → 9 modules, **128 tests**, 0 échec. Commit `6919992`.
      `@Transactional` est **public** par nécessité : Spring ignore en silence l'annotation sur
      une méthode non publique, et les deux écritures tomberaient chacune dans sa propre
      transaction sans aucun signal. Le test force un `flush()` avant l'échec — sans lui,
      l'`INSERT orders` resterait dans le contexte de persistance et le test ne distinguerait
      pas un rollback réussi d'une écriture jamais partie. `POST /orders` ne renvoie plus
      partition ni offset (ils n'existent pas encore) mais `outboxSequence`.
- [x] **P5-T4** Publisher par polling (`@Scheduled` + `FOR UPDATE SKIP LOCKED`), au moins une fois.
      *Vérif (2026-12-13)* : `OutboxPublisherIT` → **5 tests verts** ; `./mvnw clean verify` →
      9 modules, **139 tests**, 0 échec. 20 événements d'un même agrégat : l'ordre des offsets
      Kafka est **identique** à l'ordre des séquences, et `occurredAt` part bien en ISO-8601.
      Commit `6a74c03`.
      Deux beans et non deux méthodes : l'auto-invocation d'un `publishOne()` annoté
      contournerait le proxy et la transaction par ligne **n'existerait pas**, sans signal.
      `pg_try_advisory_xact_lock` et non un verrou de **session** : celui-ci survit au retour de
      la connexion dans le pool Hikari et bloquerait l'outbox définitivement. `SKIP LOCKED`
      empêche le doublon, **pas** le désordre.
- [x] **P5-T5** Purge des lignes publiées + métrique d'âge de la plus vieille ligne non publiée.
      *Vérif (2026-12-18)* : `./mvnw clean verify -Pintegration` → **BUILD SUCCESS**, 9 modules,
      **188 tests**, 0 échec — dont `OutboxQuarantineTest` (7), `OutboxMaintenanceIT` (9),
      `ProcessedEventMaintenanceTest` (3), `JdbcProcessedEventStoreIT` (10). Commit `3ce0e4b`.
      Sur **infra réelle** (compose + `order-service` en profil `lab`) : les trois gauges
      répondent sur `/actuator/metrics`. Ligne insérée avec un **trou de séquence** (2 sans 1)
      et `created_at` à −600 s → `eda.outbox.oldest.unpublished.age.seconds = 612,39`,
      `eda.outbox.pending = 1`, et `attempts` **reste à 0**. Ligne supprimée → retour à 0.
      *Correction apportée le 2026-12-19* : ce `attempts = 0` avait été lu comme « le publisher
      attend la séquence manquante ». C'était faux — **le publisher ne tournait pas du tout**
      (`@EnableScheduling` manquant, cf. P5-T6). Les deux causes donnent exactement la même
      observation, ce qui est précisément le piège. Le comportement d'attente est désormais
      vérifié avec un publisher vivant (mesures dans la fiche 05).
      *Écart acté le 2026-12-18* : la tâche ne prévoyait que purge + métrique d'âge. S'ajoutent
      (a) **deux métriques** de plus, `eda.outbox.pending` et `eda.outbox.quarantined` —
      l'âge seul ne distingue pas une file vide d'une file arrêtée ; (b) `OutboxQuarantine`,
      qui compte les échecs et met une ligne définitivement de côté au-delà de `maxAttempts`
      (immédiatement pour un `event_type` inconnu). Sans elle, les colonnes `attempts` /
      `last_error` / `quarantined_at` créées en P5-T2 n'étaient jamais écrites : la purge
      aurait donc tourné pendant qu'une seule ligne impossible arrêtait son agrégat **sans
      trace de la cause**. Sortir de quarantaine reste une opération humaine — l'équivalent du
      rejeu DLT de la phase 4 n'est pas au périmètre ; (c) la purge de `processed_event`, qui
      vit dans `notification-service` et non dans `common-kafka` : ce qui est spécifique au
      service n'est pas le SQL mais son **ordonnancement**.
      Piège trouvé en route, et il ne pouvait pas l'être plus tôt : `order-service` refusait de
      démarrer sur une base **ayant un passé** —
      `FlywayValidateException: Detected resolved migration not applied to database: 2`. `V1` et
      `V100` étaient appliquées depuis le 2026-11-28, `V2__outbox.sql` est née après, en P5-T2.
      Le découpage « 1-99 partagé / ≥ 100 local » garantit donc que toute **nouvelle** migration
      partagée arrive sous le `V100` déjà appliqué. Les tests d'intégration partent d'une base
      vierge et ne peuvent pas voir ce défaut. Corrigé par `spring.flyway.out-of-order: true`,
      sans danger ici : une migration partagée ne dépend jamais d'une locale.
- [x] **P5-T6** `docs/patterns/05-outbox-transactionnel.md` + `docs/adr/ADR-003-outbox-polling-vs-cdc.md` (pourquoi pas Debezium ici).
      *Vérif (2026-12-19)* : `./mvnw clean verify -Pintegration` → **BUILD SUCCESS**, 9 modules,
      **189 tests**, 0 échec. Commits `3195b57` (le correctif) et `b68a31e` (la fiche et l'ADR).
      **Défaut majeur trouvé en écrivant la fiche**, et c'est la raison d'être de l'exigence
      « vérifier sur l'infra réelle » : `order-service` ne portait **pas** `@EnableScheduling`.
      Les deux `@Scheduled` de la phase — le polling (P5-T4) et la purge (P5-T5) — étaient donc
      **inertes et muets** depuis quatre tâches. Observé : `POST /orders` → 202, ligne d'outbox
      écrite, `attempts = 0`, âge qui monte, **topic vide**, aucun log. Aucun test ne pouvait le
      voir : tous appellent `publishPending()` directement. Corrigé, plus un test de câblage
      (`theOutboxPollingAndPurgeAreActuallyScheduled`) qui échoue sans l'annotation.
      *Effet de bord de cette correction, trouvé dans la foulée* : un `fixedDelay` part
      **immédiatement** au démarrage du contexte, donc `./mvnw test` a publié dans le vrai
      broker une ligne en attente de la base de développement. D'où `eda.outbox.initial-delay`,
      poussé à `1h` par ce test — la tâche reste enregistrée, donc vérifiable, mais ne part pas.
      Mesures de la fiche, toutes prises sur l'infra réelle avec un publisher vivant :
      latence de publication **110–385 ms** (moyenne 242 ms ≈ la moitié de l'intervalle de
      500 ms) ; trou de séquence → agrégat arrêté, `attempts` à 0, puis les deux lignes publiées
      **dans le même tour** à 40 ms d'écart, séquence 1 à l'offset 6715 et séquence 2 à l'offset
      6716 alors que son `occurredAt` est **18 s antérieur** (l'ordre des offsets suit la
      séquence, pas l'horodatage) ; `event_type` inconnu → quarantaine **immédiate**
      (`attempts = 1`, pas 10), `eda.outbox.quarantined = 1`, et la séquence 2 pourtant valide
      reste bloquée ; reprise manuelle → les deux publiées dans l'ordre, gauge de retour à 0.
      Coût d'un tour à vide, `explain (analyze, buffers)` : **1 page lue, 0,088 ms**, par
      `outbox_pending_idx` — l'index **partiel** est ce qui rend le polling constant quand la
      table grossit, et donc ce qui rend l'ADR-003 valide.

---

## Phase 6 — Saga chorégraphiée & compensation

Objectif : le cœur du fil rouge. Une transaction métier répartie sur 4 services, sans coordinateur.

- [x] **P6-T1** Cartographier la saga : états, événements, transitions, compensations. Schéma dans `docs/`.
      *Vérif (2026-12-19)* : [docs/saga-commande.md](saga-commande.md) et
      [ADR-004](adr/ADR-004-compensation-par-evenements.md) écrits **avant** tout listener. Contrôles
      exécutés : les 4 topics cités existent tous dans `Topics.java` et dans
      `infra/topics/create-topics.sh` ; les 6 liens relatifs des deux documents résolvent ; état du
      code confirmé par lecture — seul `OrderPlaced` existe, les 3 participants sont des squelettes
      (`@SpringBootApplication` + Actuator). Aucun code produit par cette tâche, donc aucun test :
      la vérification porte sur la cohérence, pas sur un build. Commit `d48f429`.
      La carte fixe **5 états** (`PENDING_PAYMENT`, `PENDING_STOCK`, `PENDING_SHIPMENT`,
      `COMPLETED`, `CANCELLED` — seul le premier existe en base aujourd'hui), **10 événements** dont
      1 écrit, les 3 chemins de compensation, et les 5 pièges d'ordre partiel que P6-T5 devra
      absorber (aucune garantie d'ordre **entre** topics ; n réponses de stock sur n partitions ;
      comptage idempotent obligatoire ; réponse en retard après un état terminal ; 1 événement lu
      par 3 groupes).
      *Écarts actés le 2026-12-19* : (a) **`RefundPayment` n'existera pas** — une commande à
      l'impératif sur un topic d'événements viole CLAUDE.md §4, et un `order-service` qui commande
      aux autres est un orchestrateur écrit sans le dire. Remplacée par le fait `PaymentRefunded`,
      déclenché par `OrderCancelled` (ADR-004) ; (b) **`StockReleased` s'ajoute** aux événements
      prévus : sans lui, une commande annulée après une réservation réussie laisse du stock réservé
      pour toujours ; (c) **deux états intermédiaires** au lieu d'un : « faire avancer l'agrégat »
      suppose de savoir où il en est, et « attend le stock » ne se compense pas comme « attend
      l'expédition ».
- [x] **P6-T2** `payment-service` : consomme `OrderPlaced`, publie `PaymentAuthorized` / `PaymentDeclined`.
      *Vérif (2026-12-19)* : `./mvnw clean verify -Pintegration` → **BUILD SUCCESS**, 9 modules,
      0 échec, 02:18 min, dont `AuthorizationPolicyTest` 5, `AuthorizePaymentServiceTest` 5,
      `PaymentServiceApplicationTest` 6 et `JdbcPaymentLedgerIT` 6 (Testcontainers). Tests écrits
      **avant** l'implémentation (CLAUDE.md §6 règle 5).
      Vérification sur l'infra réelle, les deux services lancés : les 12 sujets du Schema Registry
      enregistrés (`register-schemas.ps1`, 4 suffixes de topic × 3 types) ; 3 commandes posées par
      `POST /orders` → `AUTHORIZED` 120,00 / `DECLINED LIMIT_EXCEEDED` 600,00 /
      `DECLINED INSUFFICIENT_FUNDS` 10,00 en base `payments`, et les 3 événements correspondants
      lus sur `shop.payment.events.v1` avec le `correlationId` de la commande et le `causationId`
      pointant son `eventId`. Latence outbox mesurée : **0,416 / 0,445 / 0,447 s** (polling 500 ms).
      Au démarrage, le groupe neuf a rejoué l'historique du topic : **11 autorisées, 1
      « déjà décidée »** — l'idempotence métier (`on conflict (order_id) do nothing`) s'est donc
      vérifiée sur un doublon réel, pas sur un cas forgé.
      Deux défauts trouvés en chemin, tous deux **silencieux**, corrigés et documentés en
      CLAUDE.md §5 : (a) importer l'outbox **et** la fiabilité donne deux beans
      `KafkaTemplate<String, Object>` — `payment-service` est le premier service dans ce cas, et le
      contexte refusait de démarrer ; le résoudre par `@Primary` aurait fait publier l'outbox avec
      les horloges longues de la DLT ; (b) `valueToTree` d'un `BigDecimal` perd l'échelle
      (`JsonNodeFactory` appelle `stripTrailingZeros`) : 120,00 EUR partait en `"amount":1.2E+2`,
      valide au regard du schéma et parfaitement muet.
      **Hors périmètre, actré** : le listener `OrderCancelled` → `PaymentRefunded`, annoncé par la
      carte de P6-T1, passe en P6-T6 — rien ne publie encore `OrderCancelled`, et un topic portant
      deux types exige d'abord un désérialiseur qui aiguille sur l'en-tête `eventType`
      ([docs/saga-commande.md](saga-commande.md) §7). La colonne `authorization_id` et la
      contrainte `payment_authorized_shape` sont déjà en place pour lui.
- [x] **P6-T3** `inventory-service` : consomme `PaymentAuthorized`, publie `StockReserved` / `StockUnavailable`.
      *Fait le 2026-12-19* — commit `8962754`.
      Réservation **tout ou rien** dans une seule transaction Postgres (`stock` verrouillé
      `for update`, sans `skip locked`, `order by sku`), un fait **par article** clé sur `sku`, et
      `StockUnavailable` nommant l'article fautif, le demandé et le disponible.
      *Vérif* : `./mvnw clean verify -Pintegration` → **BUILD SUCCESS, 9 modules, Total time
      01:58 min** (inventory-service 11 tests + 9 IT, common-kafka 102, common-events 31).
      Sur l'infra réelle : rejeu de l'historique par le nouveau groupe → **15 commandes retenues,
      6 réservées, 7 en rupture, 0 erreur** ; puis deux commandes neuves → la servie publie
      **2** `StockReserved` (clés `SKU-1`, `SKU-P6T3`), celle en rupture publie **1**
      `StockUnavailable` et **ne touche pas** au stock de sa ligne servie (tout ou rien vérifié en
      base).
      Deux tests qu'aucun test unitaire ne peut rendre : deux connexions Postgres concurrentes sur
      le dernier article (la seconde attend le verrou puis lit **0**), et un `PaymentAuthorized`
      orphelin rejoué, qui traverse `.retry-1`, `.retry-2` puis la DLT.
      **Trois défauts trouvés en vérifiant** : (a) `json.value.type` ne désigne qu'une classe, donc
      `PaymentDeclined` serait parti en DLT en se faisant passer pour une panne → nouveau
      `EventTypeRoutingDeserializer`, qui aiguille sur l'en-tête `eventType` ; (b) un message
      abandonné ne laissait **aucune** trace (`WARN : 0, ERROR : 0` sur la trace complète, alors que
      la DLT recevait bien le message) → `LoggingDeadLetterPublishingRecoverer`, WARN pour un
      report et ERROR pour un abandon ; (c) redéfinir `accept(record, exception)` sur un
      `DeadLetterPublishingRecoverer` ne fait **rien** — le conteneur appelle la version à trois
      arguments —, défaut payé deux fois et désormais couvert par un test qui entre par le même
      point que le framework.
      **Décision structurante** :
      [ADR-005](adr/ADR-005-projection-locale-et-attente-causale.md) — projection locale des lignes
      de commande, et attente d'un événement causal par les étages de retry plutôt que par un
      tampon en mémoire. Y est noté que le délai d'un étage est une **échéance** et non une durée :
      un événement vieux d'une heure traverse les deux étages et la DLT en **40 ms**, donc rejouer
      `shop.order.events.v1` avant les topics qui en dépendent.
- [x] **P6-T4** `shipping-service` : consomme `StockReserved`, publie `ShipmentCreated`.
      *Fait le 2026-12-19* — commit `72382b1`.
      **Premier traitement de la saga qui naisse d'un COMPTAGE** et non d'un fait unique : une
      commande de n articles produit n `StockReserved`, sur jusqu'a n partitions, dans un ordre
      quelconque. L'expedition ne nait qu'au dernier. Le comptage se fait sur des `sku`
      **distincts** (cle primaire `(order_id, sku)` + `on conflict do nothing`), jamais par un
      compteur incremente — un compteur atteindrait le total avec moins d'articles des qu'un
      evenement est rejoue, et rien ne le dirait. Trois tables locales : `expected_line` (la
      projection des articles attendus, alimentee par `OrderPlaced`), `reserved_line` (le comptage)
      et `shipment` (un colis par commande).
      *Verif build* : `./mvnw clean verify -Pintegration` → **BUILD SUCCESS, 9 modules, Total time
      02:13 min**, dont `CreateShipmentServiceTest` 6, `ShippingServiceApplicationTest`
      5 et `JdbcShippingIT` 8 (Testcontainers). Tests ecrits **avant** l'implementation.
      *Verif sur l'infra reelle*, les 4 services lances : les **24** sujets du Schema Registry
      enregistres (`register-schemas.ps1`, 4 suffixes de topic x 6 types). Le groupe neuf a rejoue
      l'historique : **7 expeditions creees, 1 commande en attente, 0 erreur**. Puis une commande
      neuve de **3 lignes** → les 3 `StockReserved` sont arrives des partitions **2, 0 puis 1** (le
      desordre de §6.2, constate et non suppose) et le service a journalise `WAITING` 1/3,
      `WAITING` 2/3, puis `CREATED` : **un seul** `ShipmentCreated`, cle `orderId`. Latence de bout
      en bout **2,4 s** du `POST /orders` a la publication, soit 4 sauts d'outbox a 500 ms de
      polling.
      **Le rejeu qui justifie la table `shipment`** : les 38 marques `processed_event` du groupe
      effacees (ce qu'un rejeu manuel depuis la DLT fait de fait), offsets de
      `shop.inventory.events.v1` remis a `earliest`, service redemarre → **11
      `ALREADY_SHIPPED`, 0 `WARN`, 0 `ERROR`**, offsets du topic d'expedition **inchanges**
      (1/5/2), 8 colis, 8 lignes d'outbox. La deduplication par evenement contournee, c'est la cle
      primaire sur `order_id` qui a tenu.
      **Defaut trouve en verifiant, et silencieux en sequentiel** : `on conflict (order_id) do
      nothing` ne designe qu'**un** arbitre, et la table portait une **seconde** contrainte unique
      (`shipment_id ... unique`, qui ne faisait que redire ce que la cle primaire garantit deja,
      `shipmentId` etant derive de l'`orderId`). En sequentiel : rien a signaler. En concurrence :
      les deux insertions passent la pre-verification sur l'arbitre, les deux inserent, et la
      perdante leve `duplicate key value violates unique constraint "shipment_shipment_id_key"` au
      lieu d'ecrire 0 ligne — donc transaction annulee et trajet par les etages de retry pour une
      situation normale. Vu **uniquement** par le test concurrent sur vraie base
      (`twoConcurrentLastArticlesCreateOneShipment`). Contrainte retiree, index non unique a la
      place, et un test garde-fou verifie par `pg_indexes` que `shipment` n'a qu'un seul index
      unique. Note en CLAUDE.md §5.
      **Hors perimetre, acte** : `StockUnavailable` ne declenche **rien** ici et sort normalement —
      aucun colis n'a ete engage, donc rien a defaire ; l'annulation est le travail d'`order-service`
      (P6-T5) et les compensations partent d'`OrderCancelled` (ADR-004). Et les six listeners
      (2 topics x 3 etages) repetent ceux d'`inventory-service` : la factorisation attend P6-T9 et
      les cinq services ecrits, l'attribut `topics` d'un `@KafkaListener` exigeant des constantes de
      compilation.
- [x] **P6-T5** `order-service` consomme les retours et fait avancer l'agrégat jusqu'à `OrderCompleted`.
      *Fait le 2026-12-19* — commit `7f23b44`.
      **La boucle de la saga se ferme** : `order-service` cesse d'etre seulement producteur. Il
      consomme les **trois** topics des trois autres domaines (9 listeners : 3 topics x 3 etages),
      fait avancer l'agregat `PENDING_PAYMENT` -> `PENDING_STOCK` -> `PENDING_SHIPMENT` ->
      `COMPLETED`, et publie `OrderCompleted` dans la **meme transaction** que le changement d'etat.
      **Une machine a etats, pas une sequence.** Chaque reponse est classee par rapport a l'etat
      courant, et il n'y a que trois cas : l'etat vise est celui qu'on a (on applique), il est
      **devant** (evenement arrive trop tot : on **leve** une exception transitoire, et l'attente
      devient un etage de retry), il est **derriere** (relivraison : rien a faire, sortie normale).
      C'est la dissymetrie qui compte — sortir normalement d'un chemin ou il reste du travail
      laisserait la marque d'idempotence en place et bloquerait la commande pour toujours, tandis
      que lever sur une relivraison enverrait un evenement sain en DLT en le faisant passer pour une
      panne.
      Trois tables ajoutees par `V101__order_saga.sql` : `order_line` (ce que la commande attend,
      ecrit par `PlaceOrderService` dans la transaction de la commande), `order_reservation` (le
      comptage, cle primaire `(order_id, sku)`) et la colonne `status_changed_at`, que P6-T7 lira.
      Les transitions passent par `select ... for update` **sans** `skip locked` : trois threads de
      conteneur peuvent traiter trois evenements de la **meme** commande en parallele.
      *Verif build* : `./mvnw clean verify -Pintegration` → **BUILD SUCCESS, 9 modules, Total time
      02:16 min**, dont `AdvanceOrderServiceTest` 13, `OrderCompletedTest` 5,
      `OrderServiceApplicationTest` 7 et `JdbcOrderSagaStoreIT` 8 (Testcontainers). Tests ecrits
      **avant** l'implementation.
      *Verif sur l'infra reelle*, les 4 services lances : **28** sujets au Schema Registry (4
      suffixes x 7 types). Commande neuve de **3 lignes** → `ADVANCED` sur `PaymentAuthorized`,
      puis `WAITING` 1/3, `WAITING` 2/3, `ADVANCED` au 3e article, puis `ADVANCED` sur
      `ShipmentCreated` : **COMPLETED**, un seul `OrderCompleted` publie, **2,9 s** de bout en bout
      (5 sauts d'outbox a 500 ms). Les trois reponses sont arrivees sur **trois threads de
      conteneur differents** (`#7` paiement, `#6` stock, `#8` expedition) — la concurrence que le
      verrou de ligne protege, constatee et non supposee. Le `correlationId` de l'`OrderCompleted`
      publie est **l'`eventId` de l'`OrderPlaced` racine** : la trace survit a 4 services, 3 topics
      et 2 changements de cle de partition.
      **Le desordre entre topics, observe pour de vrai** : au rejeu des trois topics par le groupe
      neuf, **40** reports « arrive trop tot » et des `ShipmentCreated` traversant
      `shop.shipping.events.v1.retry-1` (**8**) puis `.retry-2` (**8**) — exactement le chemin
      qu'ADR-005 decrit, sur des evenements reels et non forges.
      **Defaut trouve en ecrivant le garde-fou, et qui serait parti en production** : « contient
      tous les articles attendus » est trivialement **vrai** quand il n'y en a aucun. Une commande
      sans `order_line` serait donc passee a `PENDING_SHIPMENT` des la premiere reservation venue,
      puis a `COMPLETED`, et un `OrderCompleted` serait parti pour une commande dont **rien** n'a
      ete servi. Le cas n'est pas theorique : les **16** commandes de la base de developpement sont
      anterieures a cette tache et n'ont pas de lignes. Au rejeu, le garde-fou a refuse **11**
      `StockReserved` (`NonRetryableEventException` → DLT), ce qui est exactement ce qu'il doit
      faire.
      **Hors perimetre, acte** : `PaymentDeclined` et `StockUnavailable` **levent** une
      `NonRetryableEventException` nommant P6-T6 (10 au rejeu), au lieu de sortir normalement. WHY :
      les marquer traites les rendrait **irrecuperables** quand la branche d'annulation existera —
      la commande resterait en `PENDING_PAYMENT` et seul le timeout de P6-T7 la ramasserait, sans
      jamais dire pourquoi. En DLT, ils sont visibles et rejouables (`POST /admin/dlt/replay`). Une
      reponse arrivant apres `CANCELLED` leve de meme (§6.4 : ni ignorer, ni rouvrir, mais
      compenser). Ce service **n'ecoute pas** son propre topic : il n'a rien a apprendre de ses
      propres faits — c'est la phase 8 qui l'y abonnera.
- [x] **P6-T6** Branche de compensation : `StockUnavailable` → `RefundPayment` → `OrderCancelled`.
      *Fait le 2026-12-20* — commit `6d210ba`.
      **Le contrat de la tache etait faux, et ADR-004 l'avait deja corrige** : il n'y a pas de
      commande `RefundPayment`. Une commande nommerait son destinataire, donc recreerait le
      couplage que la choregraphie supprime, et obligerait `order-service` a savoir **qui** a
      engage quoi — c'est-a-dire a tenir une copie de l'etat des autres services, le travail d'un
      orchestrateur. La forme reelle est un **fait** : `OrderCancelled`, que chaque participant lit
      pour decider seul de ce qu'il a a defaire.
      **Les deux chemins d'echec se rejoignent sur un seul evenement.** `PaymentDeclined` et
      `StockUnavailable` font tous deux passer la commande a `CANCELLED` et publient un
      `OrderCancelled` portant un motif **enumere** — le motif decide de ce qu'il y a a compenser,
      donc il ne peut pas etre du texte libre. Le `detail`, lui, est libre et n'est jamais lu par
      une machine : c'est ce qui permet de le changer sans casser personne.
      **La classification d'une reponse d'echec n'est PAS celle d'une reponse nominale**, et c'est
      pourquoi le code n'est pas partage avec P6-T5. Une reponse d'echec n'a pas d'etat « deja
      depasse » : au-dela de l'etat qu'elle vise, elle est une **contradiction** (un refus de
      paiement sur une commande deja payee, une rupture sur un article deja servi), et aucun
      reessai ne rendra coherents deux faits qui s'excluent — DLT, et bruyamment. Le seul etat ou
      l'annulation ne fait rien est `CANCELLED` lui-meme, et c'est le cas **normal** d'une commande
      a plusieurs lignes manquantes.
      **`OrderCancelled` ne porte ni montant ni reference d'autorisation.** `payment-service` les a
      dans sa propre table ; les recopier donnerait au message plus d'autorite qu'a la ligne de
      base qui dit ce qui a reellement ete engage. Le `PaymentRefunded` qu'il publie, lui, les
      porte — l'annulation demande de defaire, le remboursement dit ce qui a ete defait.
      **Une compensation n'est pas un rollback.** La ligne de `payment` garde son statut
      `AUTHORIZED` et gagne `refund_id` / `refunded_at` (`V101__payment_refund.sql`) : le debit a eu
      lieu, il reste dans l'historique du client, et un second mouvement le compense. Ecraser le
      statut effacerait le premier mouvement, que le releve bancaire du client portera toujours.
      L'idempotence vient d'**une seule instruction SQL** (`update ... where status = 'AUTHORIZED'
      and refund_id is null`), jamais d'une lecture suivie d'une ecriture : deux consumers du meme
      groupe concluraient tous deux « pas encore rembourse », et le client serait credite deux fois.
      **REGRESSION DE P6-T5 TROUVEE ET REPAREE.** `payment-service` et `notification-service`
      etaient epingles a `json.value.type: OrderPlaced`, et `shop.order.events.v1` porte trois types
      depuis que P6-T5 y publie `OrderCompleted` : le 2026-12-19 a **19:06:02.969**, un
      `OrderCompleted` parfaitement valide est parti dans `shop.order.events.v1.dlt` **en se faisant
      passer pour une panne**. Le piege etait deja ecrit dans CLAUDE.md §5 et il a quand meme ete
      paye — parce qu'ajouter un type a un topic ne touche a aucune ligne du code des consumers.
      Les cinq services aiguillent maintenant sur l'en-tete `eventType`, et un test de
      **configuration** le garde dans `PaymentServiceApplicationTest` : une configuration ne se
      compile pas.
      *Verif build* : `./mvnw clean verify -Pintegration` → **BUILD SUCCESS, 9 modules, 02:21 min**.
      Tests ecrits **avant** l'implementation : `OrderCancelledTest` 7, `PaymentRefundedTest` 7,
      `AdvanceOrderServiceTest` 21 (8 neufs), `RefundPaymentServiceTest` 5,
      `JdbcPaymentLedgerIT` 12 (6 neufs, Testcontainers), `PaymentServiceApplicationTest` 8.
      **36** sujets au Schema Registry (9 types × 4 suffixes).
      *Verif sur l'infra reelle*, les 4 services lances :
      — **§5.1, paiement refuse** : commande a 600,00 EUR → `DECLINED` → `ADVANCED` cote commande
      (`PENDING_PAYMENT` → `CANCELLED`), `OrderCancelled(PAYMENT_DECLINED)` publie, puis
      `NOTHING_TO_REFUND` — rien n'a ete engage, rien n'a ete publie en retour.
      — **§5.2, stock indisponible** : commande de 2 lignes dont `SKU-VIDE` → `AUTHORIZED` →
      `UNAVAILABLE` → `OrderCancelled(STOCK_UNAVAILABLE)` avec le detail `SKU-VIDE : 3 demandes, 0
      disponibles` → `REFUNDED` → `PaymentRefunded` de **120.00 EUR** → `compensation confirmee`
      cote commande. Le stock de `SKU-1` est reste a **93/7** : la reservation est tout ou rien,
      donc il n'y avait rien a liberer — §5.2 verifiee, et non supposee.
      — **Le `correlationId` publie sur le `PaymentRefunded` est l'`eventId` de l'`OrderPlaced`
      racine** : la trace survit a 5 evenements, 3 topics et 2 changements de cle de partition. Et
      le montant part en `120.00`, pas en `1.2E+2` : l'echelle tient.
      — **Idempotence de la compensation, sur donnees reelles** : marques de deduplication
      supprimees (24), offsets de `payment-service` remis a `earliest` sur `shop.order.events.v1`,
      service redemarre → **22 `ALREADY_DECIDED`, 1 `ALREADY_REFUNDED`, 1 `NOTHING_TO_REFUND`,
      0 WARN, 0 ERROR**. Les offsets de `shop.payment.events.v1` n'ont **pas bouge** (5/11/6) et
      `refund_id` est reste le meme : rien n'a ete republie, personne n'a ete credite deux fois.
      Au passage, l'`OrderCompleted` du meme topic a ete **ignore par son nom** au lieu de partir en
      DLT — la regression ci-dessus, constatee reparee.
      **Hors perimetre, acte** : `StockReleased` n'existe pas encore, et ce n'est pas un oubli —
      §5.2 l'exclut explicitement (reservation tout ou rien : quand une ligne manque, aucune n'a ete
      posee). Il n'apparait que sur le chemin de l'**expiration** (§5.3), avec P6-T7. De meme, une
      annulation qui arriverait **avant** toute decision de paiement leve une
      `NonRetryableEventException` nommant P6-T7 : c'est la memoire d'annulation, et seule
      l'expiration peut devancer le paiement. Enfin, `notification-service` ignore encore
      `OrderCompleted` et `OrderCancelled` au lieu de prevenir le client — il ne fait, en P6-T6, que
      cesser de s'etouffer dessus.
- [x] **P6-T7** Timeout de saga : commande bloquée en `PENDING_PAYMENT` au-delà de N minutes → annulation. *(2026-12-20, commit `b56c445`)*
      Le **seul changement d'état du projet qu'aucun événement ne déclenche**. Toute la saga est faite
      de réactions à des faits ; ici le fait est qu'il ne s'est **rien** passé, et une chorégraphie n'a
      personne pour le constater. Chaque agrégat surveille donc son propre abandon — c'est précisément
      ce que coûte l'absence d'orchestrateur.
      `SagaTimeoutService.sweep()`, appelé par un `@Scheduled(fixedDelay)` sur son **propre**
      ordonnanceur (`sagaScheduler`) : le poser sur `outboxScheduler`, qui n'a qu'un thread parce que
      c'est ce qui fait que l'ordre des séquences est l'ordre de publication, ferait attendre la
      publication derrière une transaction qui verrouille jusqu'à cent lignes — et le balayage **écrit**
      dans l'outbox.
      `lockExpired` prend `for update skip locked`, l'**inverse** du verrou de `lock()` : celui-ci vise
      une commande *nommée* par un événement, la sauter ferait conclure qu'elle n'existe pas ; ici
      n'importe quelle commande expirée fait l'affaire, et celle qu'une autre instance tient déjà sera
      annulée par elle. Le prédicat est exactement celui de l'index partiel `orders_unfinished_idx`
      créé en P6-T5, et la borne est lue avec l'horloge de la **base** (`clock_timestamp() - ?::interval`) :
      deux instances dont les horloges dérivent annuleraient sinon à des âges différents.
      **Tous** les états non terminaux expirent, pas seulement `PENDING_PAYMENT` : une commande payée
      dont le stock ne répond jamais est **pire** qu'une commande sans paiement, le client est débité.
      `V102__order_correlation.sql` ajoute `correlation_id` sur `orders`, parce qu'une expiration n'a
      **aucune enveloppe d'où partir** — « il ne s'est rien passé pendant N minutes » n'est pas un fait
      publié. D'où `EventEnvelope.continuing(...)` et `OrderCancelled.byTimeout(...)` : la correlation
      est conservée, le `causationId` reste **nul**, ce qui est la vérité. Réutiliser `causedBy` avec
      l'enveloppe de l'`OrderPlaced` désignerait comme cause l'événement qui a lancé tout le chemin
      nominal, celui-là même qui n'a pas abouti.
      Nouvel événement `StockReleased` (clé = `sku`, un fait par article, comme `StockReserved`), et
      `ReleaseStockService` : `markReleased` en **une** instruction conditionnée sur l'état, parce
      qu'une lecture suivie d'une écriture rendrait deux fois le stock d'un `OrderCancelled` relivré,
      et l'article apparaîtrait en double dans l'inventaire. Le même tri par `sku` qu'à la réservation,
      seule chose qui rend l'interblocage impossible entre une annulation et une réservation
      concurrentes sur les mêmes articles.
      **La mémoire d'annulation (§6.4)**, côté paiement comme côté stock, vit dans la table **existante**
      (`payment`, `reservation`) et non dans une table à part : c'est ainsi que la **clé primaire**
      arbitre. Une vérification préalable laisserait une fenêtre entre lire et écrire, et deux threads —
      l'un sur `OrderCancelled`, l'autre sur un `OrderPlaced` sorti de `.retry-1` — pourraient tous deux
      ne rien lire puis écrire chacun leur ligne : l'argent débité **et** la commande annulée, sans plus
      aucun événement pour les relier. Le `on conflict (order_id) do nothing` déjà en place refuse donc
      l'autorisation tardive sans une ligne de code de plus (`V102__payment_cancellation.sql`,
      `V102__reservation_release.sql`).
      *Verif build* : `./mvnw clean verify -Pintegration` → **BUILD SUCCESS, 9 modules, Total time
      02:12 min**, dont `SagaTimeoutServiceTest` 7, `StockReleasedTest` 5, `OrderCancelledTest` 8,
      `JdbcOrderSagaStoreIT` 12, `RefundPaymentServiceTest` 8, `AuthorizePaymentServiceTest` 6,
      `JdbcPaymentLedgerIT` 17, `ReleaseStockServiceTest` 9, `ReserveStockServiceTest` 7,
      `JdbcInventoryLedgerIT` 16. Tests écrits **avant** l'implémentation (règle §6.5).
      *Verif registre* : `register-schemas.ps1` → **40 sujets** (10 types × 4 suffixes), dont les
      quatre `StockReleased`.
      *Verif infra réelle, balayage du passif* : order + payment + inventory démarrés (`SAGA_TIMEOUT=45s`,
      `SAGA_SWEEP_INTERVAL=15s`), shipping volontairement arrêté. Premier tour à 12:36:41 :
      **16 commandes annulées en un lot**, toutes antérieures (« expirée après 17 heures en
      PENDING_STOCK »), et **la commande `COMPLETED` n'a pas été touchée** — l'invariant qui compte.
      Suites : **14 `REFUNDED`** + 2 `NOTHING_TO_REFUND` (les paiements refusés), **7 `RELEASED`** +
      6 `NOTHING_TO_RELEASE` (les ruptures, où le tout-ou-rien n'avait rien posé) et
      **3 `CANCELLATION_REMEMBERED`** côté stock — le chemin §6.4 s'est donc produit **tout seul** sur
      des données réelles. `ERROR : 0` dans les trois services, aucun `ABANDON vers`, et les quatre DLT
      inchangées (25 / 11 / 38 / 16).
      *Verif infra réelle, commande neuve* : `order-be1474da…`, 2 articles, 35,00 EUR, shipping arrêté.
      `PENDING_PAYMENT → PENDING_STOCK → PENDING_SHIPMENT` en 0,8 s, puis expiration à 12:38:57
      (54 s plus tard) : `OrderCancelled(TIMEOUT)` → `PaymentRefunded` 35,00 EUR →
      `StockReleased` × 2 (`SKU-1` quantité 2, `SKU-2` quantité 3), et order-service a journalisé les
      **trois** compensations. En base : commande `CANCELLED`, `correlation_id` = l'`eventId` de
      l'`OrderPlaced` (`5b7613db…`), paiement resté `AUTHORIZED` **avec** `refund_id` (une compensation
      n'est pas un rollback), réservation `RELEASED`, et stock **exactement** revenu à son état d'avant
      la commande (`SKU-1` 99/1, `SKU-2` 98/2).
      *Verif infra réelle, §6.4 dans l'ordre inverse* : commande `order-e7cd6ee6…` placée payment et
      inventory **arrêtés**, expirée en `PENDING_PAYMENT`. `OrderPlaced` à l'offset 6734, `OrderCancelled`
      à 6735 ; groupe `payment-service` remis à **6735** (`--reset-offsets --to-offset`), donc l'annulation
      est vue **avant** la demande : `CANCELLATION_REMEMBERED`, ligne `CANCELLED` avec montant, devise,
      autorisation et motif **tous nuls**. Groupe ensuite rembobiné à **6734** : l'`OrderPlaced` arrive
      après la mémoire → `ORDER_ALREADY_CANCELLED`, **0 événement publié**, ligne inchangée, `ERROR : 0`.
      *Limite assumée* : shipping-service ignore `OrderCancelled`. §5.3 ne lui demande rien — une
      expiration en `PENDING_SHIPMENT` signifie que le `ShipmentCreated` n'est jamais arrivé. Un colis
      créé dont l'événement traînerait dans un étage de retry ne serait donc pas annulé : c'est un trou
      connu, hors du périmètre de §5.3, à traiter si la phase 7 donne un état au colis.
- [x] **P6-T8** Propagation `correlationId` / `causationId` sur toute la chaîne, via headers Kafka.
      *Vérif* : tracer une commande de bout en bout par son `correlationId` dans Kafka UI.
      **Fait le 2026-12-21**, commit `3664d6e`.
      *Ce qui manquait* : des quatre champs de l'enveloppe, trois étaient en headers depuis la phase 3
      et le **`causationId` n'y était pas**. `correlationId` seul donne le **groupe** d'une saga ;
      il faut `causationId` pour en avoir l'**arbre** — qui a réagi à quoi. Sans lui, reconstituer
      l'enchaînement oblige à désérialiser chaque message, donc à résoudre son schéma, donc à disposer
      de la classe Java : impossible depuis Kafka UI ou un script.
      *Le header est ABSENT, jamais vide, quand il n'y a pas de cause* (`EventHeaders.CAUSATION_ID`).
      L'absence **est** l'information : une chaîne vide se lirait « cause inconnue » — une cause existe,
      on l'a perdue — alors qu'il n'y en a réellement aucune, ni pour une racine (`EventEnvelope.root`)
      ni pour une expiration (`EventEnvelope.continuing`, P6-T7). C'est aussi ce qui permet au filtre
      « header absent » d'isoler les débuts de trace.
      *Trou trouvé par l'audit* : `DltReplayService.republish()` **reconstruit** le `ProducerRecord` à la
      main et recopiait trois headers. Le nouveau aurait été perdu à chaque rejeu depuis la DLT, et la
      trace de la saga aurait montré une **racine de plus** là où il n'y a eu qu'un échec rejoué. Rien
      n'aurait échoué : le message repart, il est traité. Même risque dans `LabProducerController`, qui
      recopie la liste lui aussi — l'appel y est désormais présent, inerte (un `OrderPlaced` est une
      racine) mais présent, pour que la liste ne diverge plus.
      *Ce qui n'a PAS été ajouté, et pourquoi* : pas de colonne `causation_id` dans l'outbox. Les
      colonnes `event_id` / `correlation_id` y sont une dénormalisation de diagnostic, et aucune
      décision n'en dépend — le publisher pose les headers depuis l'enveloppe du **payload désérialisé**.
      Une colonne `causation_id` ne servirait qu'à regrouper, or c'est `correlation_id` qui regroupe :
      le `causationId` *ordonne* à l'intérieur d'un groupe, ce qu'`aggregate_sequence` fait déjà ici,
      mieux et par agrégat. Raison notée dans le javadoc d'`OutboxRecord`, **pas** dans
      `V2__outbox.sql` : Flyway calcule la somme de contrôle sur le fichier entier, commentaires
      compris (cf. CLAUDE.md §5).
      *Verif build* : `./mvnw clean verify -Pintegration` → **BUILD SUCCESS, 9 modules, Total time
      02:25 min**. Nouveaux tests : `SagaChainTest` 8 (les trois chemins de §5 + l'expiration, montés
      de bout en bout : un seul `correlationId`, une seule racine, chaque `causationId` résolu dans la
      saga, et la remontée de l'arbre depuis `OrderCompleted`), `KafkaEventPublisherRecordTest` 6
      (ce que le publisher pose **vraiment** sur le `ProducerRecord` — rien nulle part ne le vérifiait :
      `KafkaEventPublisherHeadersTest` compare des constantes entre elles et resterait vert si
      `send()` ne posait aucun header). Étendus : `EventHeadersTest` 3, `RetryChainTest` 5 (les quatre
      headers de contrat survivent aux deux étages **et** à la DLT), `DltReplayTest` 18 (le rejeu
      republie les quatre headers de contrat **et eux seuls** — complétude et exclusion).
      *Ce que le test de `SagaChainTest` a corrigé tout de suite* : la première version faisait causer
      `StockReserved` par `OrderPlaced`. C'est `PaymentAuthorized` — `inventory-service` projette les
      lignes à la lecture d'`OrderPlaced` mais ne réserve qu'au paiement autorisé. L'erreur venait de
      la mémoire, pas du code ; elle aurait été invisible sans un test qui monte la chaîne entière.
      *Verif infra réelle, chemin nominal* : commande `order-19819da1…` (2 articles, 35,00 EUR),
      `COMPLETED` en 1,3 s. Filtre CEL `record.headers["correlationId"] == "5e1ab132…"` appliqué aux
      **quatre** topics via Kafka UI : **6 messages retenus sur 143 lus**, et l'arbre se remonte
      uniquement avec des headers —
      `OrderPlaced`(5e1ab132, *cause absente*) → `PaymentAuthorized`(5a94c208) →
      `StockReserved`(7560e352, `SKU-1`, p2) **et** `StockReserved`(28896927, `SKU-3`, p1), frères de
      même cause → `ShipmentCreated`(bb4db4d4, causé par le **dernier** des deux) →
      `OrderCompleted`(2233ceba). Les deux `StockReserved` sont sur des partitions **différentes**
      (la clé est le `sku`) : l'arbre dit qu'ils sont frères, ce que l'ordre des offsets ne peut pas dire.
      Dans l'écran Kafka UI, l'onglet *Headers* du message racine montre exactement
      `eventId`, `correlationId`, `eventType` — **pas** de `causationId`.
      *Verif infra réelle, §5.1 (refus de paiement)* : `customer-p6t8-ko` → `OrderPlaced`(5f89dd2d,
      cause absente) → `PaymentDeclined`(7b2fd969) → `OrderCancelled`(dbaed062). 3 retenus.
      *Verif infra réelle, §5.2 (rupture de stock)* : `SKU-VIDE` → `OrderPlaced`(a14e53a6, cause
      absente) → `PaymentAuthorized`(d166afbb) → `StockUnavailable`(472bad7b) →
      `OrderCancelled`(24e5890b) → `PaymentRefunded`(7e82330b). **5 retenus sur 151 lus**, chaque
      `causationId` résolu. Le remboursement est causé par l'**annulation**, pas par la rupture :
      `payment-service` n'a jamais lu `StockUnavailable`, et la chaîne dit donc qui a parlé à qui.
      *Verif infra réelle, expiration (§5.3, cas de §6.4)* : shipping arrêté, `SAGA_TIMEOUT=45s`. `OrderPlaced`
      (9e2c1f49, cause absente) → `PaymentAuthorized`(2aa73a31) → `StockReserved`(88d35e90), puis 58 s
      plus tard `OrderCancelled`(33682e66) **avec header `causationId` absent** → `PaymentRefunded`
      (32c54913) et `StockReleased`(f9426d96), tous deux causés par elle. 6 retenus.
      C'est le **seul** événement non racine sans cause du système, et la trace le montre comme tel
      tout en le gardant dans l'affaire.
      *Bruit* : `ERROR : 0` partout, sauf 2 `ABANDON vers shop.shipping.events.v1.dlt` au démarrage
      d'order-service — des `ShipmentCreated` du passif de P6-T7, pour des commandes déjà `CANCELLED`.
      Antérieurs à cette tâche, sans rapport avec elle.
      *Hors périmètre, noté* : le `correlationId` ne descend pas encore dans le MDC des logs. §4 de
      l'enveloppe le renvoie à la phase 11 (observabilité), et la vérification demandée ici est
      « dans Kafka UI ».
- [x] **P6-T9** `docs/patterns/06-saga-choregraphiee.md` : comparaison chorégraphie / orchestration, pièges d'ordre partiel.
      *Fait le 2026-12-21* — commit `6221e65`.
      **La fiche** ([docs/patterns/06-saga-choregraphiee.md](patterns/06-saga-choregraphiee.md), 367
      lignes) : un tableau chorégraphie / orchestration ligne à ligne, le mécanisme (des faits
      jamais des commandes, les compensations aussi, l'ordre des étapes choisi au **coût des
      compensations**, la machine à états à trois cas), puis les **huit pièges d'ordre partiel**
      payés pendant la phase, chacun avec son symptôme réel : aucun ordre entre topics, n lignes →
      n réponses sur n partitions, `containsAll` d'un ensemble vide, la réponse en retard après un
      état terminal, l'arbitre unique d'`on conflict`, les cinq groupes de consumers, le type
      ajouté à un topic, le `@Scheduled` qui lève. Plus un tableau « comment le casser » de sept
      sabotages et ce qu'on observe de chacun.
      **La factorisation annoncée depuis P6-T3 est faite, et elle n'a PAS touché aux 27
      déclarations `@KafkaListener`** : l'attribut `topics` exige des constantes de compilation,
      donc ni boucle, ni liste calculée, ni héritage ne les réduisent. Ce qui se redisait sans être
      vérifié, en revanche, est parti :
      — **le corps d'un étage de retry** → `RetryStageSupport.processRetryRecord`, avec une
      interface `DomainEventHandler` qui nomme la signature que les cinq handlers avaient écrite
      chacun de son côté. Trois lignes recopiées cinq fois n'était pas le problème ; le problème
      est que la **règle** l'était avec elles — un sixième service qui appellerait son handler sans
      `requireDue` compilerait, passerait ses tests, et les étages n'attendraient plus rien, sans
      une erreur nulle part.
      — **la vérification du câblage** → `RetryStageWiringValidator`, qui lit le registre des
      conteneurs. Les cinq `LISTENED_STAGES = 2` et leur commentaire « doit rester égal au nombre
      de méthodes de retry » étaient un **invariant que personne ne vérifiait** : supprimer une
      méthode laissait la constante à 2, le contrôle passait, et l'étage orphelin bloquait sa
      partition — le défaut même que la constante prétendait empêcher. Et un nombre ne dit rien de
      **quels** topics : écouter deux topics métier en oubliant le `.retry-2` de l'un des deux
      compte toujours deux étages. Le nouveau contrôle vérifie **par topic métier** et nomme les
      topics fautifs.
      **Le défaut trouvé en vérifiant, et qui se faisait passer pour une réussite.** Première
      version : `SmartLifecycle` de phase 0, registre injecté au constructeur. Le garde-fou levait
      bien, et l'erreur était la bonne — mais **après** que les neuf conteneurs se soient abonnés
      (neuf `Subscribed to topic` sur `main`, puis l'échec, dans une trace de **2 185** lignes).
      `DefaultLifecycleProcessor.doStart` démarre d'abord les **dépendances** du bean, quelle que
      soit leur phase. Le message d'erreur étant juste, rien n'invitait à regarder l'ordre.
      Remède : résoudre le registre **dans** `start()` (`ObjectProvider` côté configuration,
      `Supplier` côté bean) — trace de démarrage ramenée à **124 lignes**, **0 abonnement** avant
      l'échec. Noté en CLAUDE.md §5.
      *Verif build* : `./mvnw clean verify -Pintegration` → **BUILD SUCCESS, 9 modules, Total time
      06:51 min**, **0 échec sur 412 tests** (common-events 71, common-kafka **117** dont les 8 du
      nouveau `RetryStageWiringValidatorTest`, order 38 + 38 IT, payment 27 + 17, inventory 21 + 16,
      shipping 11 + 8, notification 37 + 10, analytics 1). Les deux nouveaux tests ont été **prouvés
      mordants** en sabotant le code : validateur neutralisé → 3 échecs sur 8
      (`aDeclaredStageWithoutListenerFails`, `aListenedStageWithoutDelayFails`,
      `onlyTheIncompleteTopicIsReported`) ; `requireDue` retiré de `processRetryRecord` → 1 échec
      (`processRetryRecordDoesNotCallTheHandlerBeforeTheDeadline`). Sans cette vérification, un
      test vert ne prouve rien d'un garde-fou.
      *Verif sur l'infra réelle*, `order-service` lancé sur le vrai broker, **sans toucher au
      code** — le sabotage passe par une variable d'environnement :
      `RETRY_STAGE_DELAYS=5s` (un seul délai) → le contexte **ne démarre pas**,
      `Failed to start bean 'retryStageWiringValidator'`, et le message nomme les **trois** topics
      fautifs (`shop.payment`, `shop.inventory`, `shop.shipping` `.events.v1.retry-2`) là où
      l'ancien `requireStageCount` n'aurait su dire que « 1 déclaré, 2 écoutés ».
      Configuration nominale → `cablage des etages de retry verifie : 2 etage(s) declare(s) pour
      [shop.payment.events.v1, shop.shipping.events.v1, shop.inventory.events.v1]` en **ligne 73**,
      premier abonnement en ligne 292, `Started OrderServiceApplication in 14.838 seconds`,
      **ERROR : 0**, 1 `WARN` (`HHH90000025`, Hibernate, préexistant).
      *Corrigé au passage* : l'entrée P6-T8 citait §5.2 / §5.3 / §6.4 de `saga-commande.md` avec un
      cran de décalage — les chemins sont §5.1 (paiement refusé), §5.2 (stock indisponible) et §5.3
      (expiration).
      *Hors périmètre, noté* : la factorisation des 27 `@KafkaListener` eux-mêmes est **impossible**
      sans quitter l'annotation, et la quitter pour un `MessageListenerContainer` construit à la
      main échangerait 27 déclarations lisibles contre une fabrique à expliquer. Non fait, et non
      reporté : il n'y a rien à reporter.

---

## Phase 7 — Transactions Kafka & exactly-once

Objectif : comprendre ce que l'EOS couvre vraiment, et ce qu'il coûte.

- [x] **P7-T1** `KafkaTransactionManager` + `transactional.id` sur `inventory-service`. — 2026-12-22, commit [`fb5444a`](../../../commit/fb5444aa60e05adb1d211f792ce1861ffe6aae12)
      **Une seule propriété, et cinq pièges** — dont le plus grave relevé par la revue de sécurité *après* le premier commit. `spring.kafka.producer.transaction-id-prefix` suffit à tout : Boot
      auto-configure alors un `KafkaTransactionManager`, son bean étant `@ConditionalOnProperty` sur cette clé exacte
      (vérifié par `javap -v` sur `KafkaAutoConfiguration`). Les deux livrables de la tâche sont donc **une ligne** —
      et c'est tout ce qui est simple dans cette tâche.

      **Piège 1 — le contexte ne démarre plus.** `eventDltTemplate` reçoit la fabrique de Boot *elle-même*, donc il
      devient transactionnel avec elle ; `byteArrayDltTemplate` et `outboxKafkaTemplate` recopient par
      `getConfigurationProperties()`, qui ne rend **pas** `transactional.id` (seul `copyWithConfigurationOverride` le
      reporte, et c'est le *constructeur* de `DefaultKafkaProducerFactory` qui lit la clé, appelle
      `setTransactionIdPrefix`, puis la retire de la map). Le `DeadLetterPublishingRecoverer` reçoit une map des deux
      templates et refuse le désaccord : `IllegalArgumentException: All templates must have the same setting for
      transactional`, levée à la création du bean — **aucun** test du service ne passait plus. Le framework attrape donc
      le défaut, franchement, ce qui vaut mieux qu'une DLT muette en production.

      **Piège 2 — le remède évident est le mauvais.** Rendre `eventDltTemplate` non transactionnel à son tour (une
      fabrique à part, comme la binaire) ferait démarrer le contexte et interdirait à la publication en DLT de
      **rejoindre** une transaction de conteneur : en P7-T2, un abandon republierait un doublon en DLT au réessai. Retenu
      à la place : les deux templates transactionnels, `setAllowNonTransactional(true)` des deux côtés — cela ne lève que
      l'*exigence* d'une transaction, pas la possibilité d'en rejoindre une, donc le rejeu depuis `/admin/dlt/replay`
      continue de fonctionner hors transaction.

      **Piège 3 — même préfixe, barrièrement mutuel, dans une seule JVM.** Le suffixe de `transactional.id` est tiré par
      un `DefaultTransactionIdSuffixStrategy` **par fabrique**, donc deux fabriques du même préfixe mintent toutes deux
      `prefix-0` : la seconde à appeler `initTransactions()` barrière la première. D'où `inventory-tx-dlt-` pour la DLT
      binaire, distinct de `inventory-tx-` du service, et un test qui l'assert.

      **Piège 4 — l'ordre de deux lignes.** `KafkaTemplate` lit `transactionCapable()` dans son **constructeur** et le
      fige. Poser le préfixe sur la fabrique *après* avoir construit le template laisse un template non transactionnel
      sur une fabrique transactionnelle — et le message reçu est celui du recoverer, qui ne désigne ni ce bean ni l'ordre.
      Payé une fois ici.

      **Piège 5 — le plus grave, et le seul que le framework ne signale pas.**
      `DataSourceTransactionManagerAutoConfiguration` est `@ConditionalOnMissingBean(TransactionManager.class)` :
      l'apparition du `KafkaTransactionManager` l'avait **désactivée**. Le contexte ne contenait plus **qu'un seul**
      gestionnaire, celui de Kafka, et `context.getBean(PlatformTransactionManager.class)` le rendait. Or tous les
      `@Transactional` du dépôt sont non qualifiés : chaque instruction SQL de `reserve()` serait partie en
      **auto-commit** à l'intérieur d'une transaction de producteur Kafka. Le mouvement de stock et sa ligne d'outbox
      n'auraient plus été écrits ensemble — la propriété même pour laquelle le pattern existe — et les verrous
      `for update` auraient été relâchés à chaque instruction. Aucune erreur, aucun log, et **aucun test ne pouvait le
      voir** : les tests unitaires appellent les services sans proxy Spring, donc sans transaction du tout, et les tests
      d'intégration de l'outbox vivent dans `order-service`, qui n'est pas transactionnel. Le javadoc de
      `PersistenceConfiguration` continuait pendant ce temps d'affirmer que les quatre tables sont écrites dans une
      seule transaction : la documentation est devenue fausse sans qu'une ligne ne change. Remède :
      `@Bean @Primary JdbcTransactionManager transactionManager(DataSource)` dans le service — le
      `KafkaTransactionManager` reste présent et injectable par son nom pour P7-T2. Et comme le défaut se représentera
      **à chaque service** qui deviendra transactionnel, `DatabaseTransactionManagerValidator` (`SmartLifecycle`
      phase 0, dans `common-kafka`) lève au démarrage si le gestionnaire par défaut est celui de Kafka alors qu'une
      `DataSource` existe, ou si plusieurs coexistent sans `@Primary` — ce dernier cas échouerait sinon au premier
      événement consommé, sur `NoUniqueBeanDefinitionException`. Commit `1645b41`.

      **Ce que le test de comportement a coûté, et appris.** `KafkaTransactionTest` (broker embarqué) a produit **deux
      conclusions fausses sur Kafka** avant d'être juste. Le lecteur ne faisait qu'un `poll()`, donc ne rendait que le
      premier lot : le record abandonné semblait absent, ce qui a d'abord fait conclure que `abortTransaction()` jette
      le lot avant l'envoi, puis qu'un `flush()` est nécessaire — et ajouter ce `flush()` faisait **passer** le test,
      donc confirmait la mauvaise explication. Le lecteur boucle maintenant jusqu'à `endOffsets`. Fait vérifié : un
      record abandonné **est écrit**, sans aucun `flush`, et seul `isolation.level` du consumer le cache. Observation
      non expliquée, laissée telle quelle : avec une transaction commitée qui le précède dans le même test, le record
      abandonné n'était toujours pas visible en `read_uncommitted` après 20 s — ce test reste donc seul dans son test et
      n'assert comme *garantie* que l'absence en `read_committed`.

      **Tension d'architecture à trancher en P7-T2.** `inventory-service` publie par l'**outbox**, donc une transaction
      Kafka ne peut pas englober son écriture Postgres, et son listener ne produit rien directement. Le seul vrai
      consume-process-produce de ce dépôt est le chemin de **republication** (étages de retry, DLT). Le périmètre de
      P7-T2 est donc un choix à faire explicitement, pas une évidence — et découvrir que cette architecture laisse à
      l'EOS très peu à couvrir est précisément la leçon de P7-T6.

      *Vérif* : `./mvnw clean verify` → **BUILD SUCCESS**, `Total time: 02:45 min`,
      **337 tests, 0 échec** sur les 9 modules (common-events 71, common-kafka 121, order 38, payment 27, inventory 31,
      shipping 11, notification 37, analytics 1). Deux sabotages, chacun rejoué sur le code final. Propriété
      `transaction-id-prefix` commentée → **4 échecs**
      de câblage (`theProducerIsTransactionalWithTheConfiguredPrefix`,
      `bootAutoConfiguresTheTransactionManagerOnTheServiceFactory`,
      `theDeadLetterTemplateToleratesNonTransactionalSends`,
      `bothDeadLetterTemplatesAgreeOnTransactionalWithDistinctPrefixes`) **+ 3** sur `KafkaTransactionTest`. Bean
      `@Primary JdbcTransactionManager` retiré → `ApplicationContextException: Failed to start bean
      'databaseTransactionManagerValidator'`, **les 12 tests** du service en erreur, message nommant l'auto-commit et
      `transaction-id-prefix`. Restaurations vérifiées après chacun. **Non vérifié** : les tests d'intégration Testcontainers et la vérification sur l'infra
      réelle — le moteur Docker local répond `500 Internal Server Error` sur chaque appel de son API depuis le milieu de
      cette tâche (`docker ps` ne rend plus la main), panne indépendante de ce changement.
- [x] **P7-T2** Pattern consume-process-produce atomique (offsets commités dans la transaction). — 2026-12-24, commit [`fac68a9`](../../../commit/fac68a9bc6b43b93f1db6a03bb6cd95481eb5bca)
      **Le périmètre est le vrai sujet de cette tâche.** Dans ce dépôt, un listener de la saga ne produit
      *presque* rien : l'événement métier part par l'**outbox**, donc par une tâche ordonnancée, sur un autre
      thread, hors de toute transaction du listener. La seule production qui vive réellement dans le cycle
      consommer-traiter-produire est la **republication** — étage de retry suivant, ou DLT. C'est donc elle,
      plus le commit d'offset, que cette tâche rend atomiques. Découvrir que cette architecture laisse à l'EOS
      si peu à couvrir n'est pas un contretemps : c'est la leçon que P7-T6 doit écrire.

      **Le câblage tient en un setter**, posé sur les deux fabriques de conteneurs
      (`mainContainerFactory` et `retryContainerFactory`, les étages de retry republiant eux aussi) :
      `getContainerProperties().setKafkaAwareTransactionManager(...)`. C'est ce réglage, et lui seul, qui met les
      offsets dans la transaction — le conteneur appelle `sendOffsetsToTransaction()` à chaque acquittement,
      gardé par un `ifnull` sur son champ `producer` (vérifié par `javap -c` sur
      `KafkaMessageListenerContainer$ListenerConsumer`), et ce producteur vient du gestionnaire Kafka-aware.
      Conséquence : un abandon laisse l'offset non commité, donc le record est redistribué, et le record
      republié en DLT n'est jamais livré à un lecteur `read_committed`.

      **Piège — les deux setters.** `ContainerProperties` expose aussi
      `setTransactionManager(PlatformTransactionManager)`, qui accepte n'importe quel gestionnaire. Y poser celui
      de la base compile, démarre et fonctionne, mais donne un **tout autre pattern** : une transaction de base
      autour du listener, les offsets commités normalement à côté, aucune atomicité entre les deux. Rien ne
      distingue les deux lignes à la lecture.

      **Câblage conditionnel, et c'est structurel.** `ConsumerReliabilityConfiguration` est importée par les
      **cinq** services de la saga, et un seul pose `transaction-id-prefix` ; ailleurs le bean
      `kafkaTransactionManager` n'existe même pas, étant `@ConditionalOnProperty`. L'exiger empêcherait les quatre
      autres de démarrer. D'où l'`ObjectProvider`, et un test **négatif** sur `payment-service` qui fige la
      condition — sans lui, la prochaine main qui « simplifie » en injection directe casse quatre services.

      **La limite, écrite noir sur blanc.** L'écriture en base du listener reste dans sa propre transaction JDBC,
      imbriquée dans celle de Kafka : elle commite **avant** elle. Entre les deux commits, une panne laisse la base
      écrite et l'offset non commité, donc le record redistribué — et c'est `processed_event`, elle seule, qui
      empêche l'effet de se reproduire. L'exactly-once de Kafka ne couvre que Kafka ; la couture avec une autre
      ressource reste un *best effort 1PC*. C'est précisément pourquoi l'outbox ne disparaît pas.

      *Vérif* : `./mvnw clean verify` → **BUILD SUCCESS**, `Total time: 02:39 min`, **339 tests, 0 échec**
      (common-events 71, common-kafka 121, order 38, payment 28, inventory 32, shipping 11, notification 37,
      analytics 1). Test écrit avant l'implémentation : il échouait sur `expected ... to be same as` tant que le
      setter n'était pas posé. Sabotage des deux appels à `applyProducerTransaction` → `inventory-service` en
      échec sur `theListenerContainersRunInsideAProducerTransaction`, `payment-service` toujours vert — la
      dissymétrie attendue. Restauration vérifiée (2 sites). **Non vérifié** : le comportement sur un vrai broker.
      C'est l'objet de **P7-T4** (crash au milieu d'une transaction), et l'infra locale reste indisponible — le
      moteur Docker répond `500` sur `_ping`, y compris à `docker compose up`.
- [x] **P7-T3** `isolation.level=read_committed` côté consumers aval. — 2026-12-24, commit [`512f5fe`](../../../commit/512f5fe81cc5dcd1116ef2709f48d3b6a6bf5983)
      **« Aval » ne veut pas dire ce qu'on croit.** `inventory-service` republie transactionnellement vers
      `shop.order.events.v1.retry-N` et `shop.payment.events.v1.retry-N` — des topics qui ne sont pas à lui :
      `shop.order.events.v1.retry-1` est consommé par **quatre** services (inventory, notification, payment,
      shipping), chacun dans son groupe. Un service qui ne produit rien de transactionnel est donc quand même
      lecteur d'un producteur transactionnel, et il le devient **sans qu'une ligne de son code ne change**. Le
      raisonnement « ce service n'a pas de transactions, donc pas besoin de `read_committed` » est faux par
      construction. D'où : les **cinq** services de la saga, pas le seul producteur.

      **Pourquoi c'est la seule chose qui rende P7-T1 et P7-T2 observables.** Un record abandonné n'est pas effacé
      du log : il y est écrit, et un marqueur d'abandon le cache — aux seuls lecteurs `read_committed`. Le défaut
      de Kafka, et de Boot, est `read_uncommitted` : sans ce réglage, tout le travail des deux tâches précédentes
      ne produit **aucune garantie observable**, et l'échec est parfaitement muet, rien ne distinguant un record
      abandonné d'un record normal une fois passé au listener.

      **Garde-fou plutôt que cinq assertions.** `ConsumerIsolationLevelValidator` (`SmartLifecycle` phase 0, dans
      `common-kafka`, donc présent dans les cinq services) lit
      `ConsumerFactory.getConfigurationProperties()` et refuse le démarrage si la valeur n'est pas
      `read_committed`. Il lit la **fabrique**, pas le fichier : vérifier que la ligne est dans l'`application.yml`
      ne prouverait que l'existence de la ligne, alors que ce qui compte est ce que le consumer reçoit après
      liaison relâchée de Boot et après tout `spring.kafka.consumer.properties.*`. Comme pour
      `RetryStageWiringValidator`, la fabrique est résolue **dans** `start()` via un `Supplier` et non injectée —
      `DefaultLifecycleProcessor.doStart` démarre d'abord les dépendances déclarées, quelle que soit leur phase.

      **Découverte au passage** : Boot émet **toujours** la clé `isolation.level`
      (`KafkaProperties$IsolationLevel`, défaut `read-uncommitted`). Dans une application Boot, le défaut arrive
      donc *explicitement* — un garde-fou qui n'aurait testé que l'absence de la clé n'aurait jamais rien vu.

      **Portée assumée** : `analytics-service` est laissé de côté, n'étant encore qu'une coquille sans consumer ;
      Kafka Streams règle cela par `processing.guarantee`, et c'est l'affaire de la phase 9. La preuve
      *comportementale* de la garantie existe déjà depuis P7-T1 —
      `KafkaTransactionTest.anAbortedRecordIsNeverDeliveredToCommittedReaders`, avec sa sentinelle commitée après
      l'abandon pour que « ne contient pas » ne soit pas vrai d'une lecture qui n'a rien lu.

      *Vérif* : phase **rouge** obtenue avant l'implémentation — le garde-fou posé, les services sans la propriété
      refusent de démarrer (`order-service` : 8 tests, 8 erreurs,
      `IllegalStateException: isolation.level vaut 'read_uncommitted', et doit valoir read_committed`), puis verts
      une fois la propriété posée. `./mvnw clean verify` → **BUILD SUCCESS**, `Total time: 02:29 min`,
      **344 tests, 0 échec** (common-events 71, common-kafka 126, order 38, payment 28, inventory 32, shipping 11,
      notification 37, analytics 1). Sabotage sur `notification-service`, celui qui ne produit **rien** de
      transactionnel et qu'on serait tenté d'exempter → 5 tests, 5 erreurs,
      `Failed to start bean 'consumerIsolationLevelValidator'`, `shipping-service` resté vert dans le même run.
      Restauration vérifiée. **Non vérifié** : le comportement sur un vrai broker (P7-T4), le moteur Docker
      répondant toujours `500` sur `_ping`.
- [x] **P7-T4** **Expérience** : crash au milieu d'une transaction → vérifier qu'aucun aval ne voit le message abandonné. — 2026-12-24, commit [`95cdb39`](../../../commit/95cdb39193eb53145fc3b99d4c35b83b63813948)
      **Il y a DEUX façons de ne pas commiter, et les tutoriels n'en montrent qu'une.** C'est le résultat
      principal de cette expérience, et il n'était pas prévu au départ.

      - **L'abandon propre** (`abortTransaction`) écrit un *marqueur d'abandon*. Le dernier offset stable (LSO)
        avance aussitôt, et un lecteur `read_committed` saute les records sans attendre une seconde.
      - **Le vrai crash** laisse la transaction **ouverte**. Aucun marqueur n'est écrit. Le LSO reste collé
        **avant** les records, et le lecteur `read_committed` n'est pas seulement privé d'eux : il est privé de
        **tout ce qui les suit**, y compris d'un record **non transactionnel** écrit après par un autre
        producteur. Ce dernier point est le plus parlant — un record commité par nature, invisible à cause de la
        transaction ouverte d'un processus mort.

      **Mesures, infra réelle** (`shop.lab.transactions.v1`, 1 partition, `transaction.timeout.ms` = 30 000) :

      | Ce qui est écrit | `read_uncommitted` | `read_committed` |
      |---|---|---|
      | 3 records abandonnés proprement | visibles | **absents** |
      | 1 sentinelle commitée juste après l'abandon | visible | **visible** — la lecture a bien dépassé leur offset |
      | 3 records d'une transaction laissée ouverte, processus tué | visibles tout de suite | **absents, pour toujours** |
      | 1 record **non transactionnel** écrit après ce crash | visible tout de suite | **retenu 23 s**, puis livré |

      Les 3 records de la transaction ouverte restent invisibles **pour toujours** : le broker a écrit le marqueur
      d'abandon à la place du producteur disparu. **Un crash ne fait pas perdre la garantie, il la fait
      attendre** — et cette attente est le coût réel de l'EOS, celui que P7-T5 doit chiffrer.

      **La sentinelle n'est pas un détail de confort.** « `read_committed` ne contient pas les records
      abandonnés » serait vrai aussi d'une lecture qui n'a rien lu du tout. Un record commité *après* l'abandon,
      et vu, est ce qui prouve que la lecture a dépassé leur offset. Même raisonnement que dans
      `KafkaTransactionTest` depuis P7-T1.

      **Outillage** : `LabTransactionController` (`@Profile("lab")`) produit les trois fins possibles d'une
      transaction — `/commit`, `/abort`, et `/hang` qui la laisse ouverte et rend son propre PID pour qu'on
      puisse tuer le processus pendant ce temps. Préfixe transactionnel distinct (deux fabriques qui partagent un
      préfixe se barrièrent dans la même JVM) et topic de laboratoire à part : abandonner des records et laisser
      une transaction pendante sur un topic métier y figerait le LSO et bloquerait les consumers
      `read_committed` de la saga. Script : `infra/experiments/p7-t4-crash-transaction.ps1`.

      **Deux pièges payés en chemin**, tous deux consignés dans `CLAUDE.md` §5.
      `DefaultKafkaProducerFactory.createProducer()` appelle **déjà** `initTransactions()` quand la fabrique a un
      préfixe transactionnel : le second appel levait, et l'endpoint répondait `500` avec un corps de réponse
      **vide** — rien à lire ni dans la réponse ni dans un test, seuls la trace du service ou le bytecode
      répondent. Et le processus **fils** de `spring-boot:run` ne peut pas être trouvé par le nom du module : le
      plugin passe le classpath par un fichier `@argfile`, donc `inventory-service` n'apparaît nulle part dans sa
      ligne de commande. Un « arrêt » déclaré réussi (`restants : 0`) a laissé le service répondre sur
      `/actuator/health` — troisième occurrence de ce piège, et sa forme exacte cette fois.

      *Vérif* : expérience menée sur l'infra réelle, **8 verdicts sur 8 au vert** (3 pour l'abandon propre,
      5 pour le crash), déblocage mesuré à **23 s** pour un `transaction.timeout.ms` de 30 s.
      `./mvnw clean verify` → **BUILD SUCCESS**, **346 tests, 0 échec**, et
      `./mvnw clean verify -Pintegration` → **BUILD SUCCESS**, `Total time: 02:26 min`, **89 tests d'intégration
      Testcontainers, 0 échec** sur 10 classes (inventory 16, payment 17, order 38 sur 6 classes, notification 10,
      shipping 8) — ce qui **lève la réserve** ouverte en P7-T1 et P7-T2, où le moteur Docker rendait ces tests
      impossibles. L'infra a d'abord dû être réparée : le
      moteur Docker était mort depuis P7-T1, d'abord parce que le service WSL répondait
      `RPC_S_CALL_FAILED`, puis parce que les arrêts forcés avaient laissé des sockets AF_UNIX orphelines que
      plus rien ne pouvait supprimer (piège §5).
- [x] **P7-T5** Mesurer le coût : débit avec et sans transactions. — 2026-12-25, commit [`6f99830`](../../../commit/6f9983056d9f02587df5dec89b161e3443d8d521)
      **Une transaction coûte environ 2 ms, et ce coût ne dépend pas du nombre de records qu'elle
      contient.** Tout le reste du tableau découle de cette seule phrase. Le coût est **fixe par
      transaction** — un `AddPartitionsToTxn`, un `EndTxn`, et un marqueur de contrôle écrit par le
      coordinateur **pour chaque partition touchée** — donc le coût *par record* est
      `2 ms / txSize`. Citer « le débit avec transactions » sans dire combien de records il y a dans
      une transaction, c'est citer un nombre au hasard entre 507 et 256 410.

      **Mesures, infra réelle** (`shop.lab.throughput.v1`, 3 partitions, 20 000 records par essai,
      valeur de 200 octets, compression désactivée, 1 essai d'échauffement + 3 essais mesurés) :

      | Scénario | `acks` | idempotence | tx / essai | médiane msg/s | dispersion | coût vs témoin |
      |---|---|---|---|---|---|---|
      | `PLAIN` | `1` | non | — | **250 000** | 37 % | — |
      | `IDEMPOTENT` *(témoin)* | `all` | oui | — | **253 164** | 10 % | — |
      | `TRANSACTIONAL` txSize=1 | `all` | oui | 20 000 | **507** | 14 % | **−99,8 %** |
      | `TRANSACTIONAL` txSize=10 | `all` | oui | 2 000 | **4 903** | 19 % | **−98 %** |
      | `TRANSACTIONAL` txSize=100 | `all` | oui | 200 | **46 838** | 2 % | **−81 %** |
      | `TRANSACTIONAL` txSize=1000 | `all` | oui | 20 | **256 410** | 45 % | **0 %**, dans le bruit |

      Le coût par transaction déduit de la pente est remarquablement plat : **1,85 ms** (txSize=1,
      20 000 transactions en 36 999 ms), **1,90 ms** (txSize=10), **2,13 ms** (txSize=100). À
      txSize=1000 il n'est plus mesurable : 20 transactions × 2 ms = 40 ms à comparer aux ~79 ms que
      coûtent déjà les 20 000 records eux-mêmes.

      **Le point d'équilibre se calcule.** Un record coûte `1 / 253 164 s` = **3,95 µs** ; l'en-tête
      d'une transaction coûte `2 000 µs / txSize` par record. Les deux s'égalisent à
      **txSize ≈ 500**. Au-delà, les transactions sont gratuites ; en deçà, elles dominent tout.
      Ce seuil n'est pas une curiosité : la saga commite **une transaction par lot de poll**, et
      `max.poll.records` vaut **500** par défaut — personne ne l'a réglé dans ce dépôt. Le pattern
      consume-process-produce de P7-T2 tombe donc, par accident de configuration, exactement au
      point où l'EOS cesse de se payer. **Une transaction par événement** — le réflexe naturel quand
      on veut « être sûr » — plafonnerait le service à **507 msg/s**, soit 500 fois moins.

      **« Sans transactions » ne désigne pas un scénario, mais deux, et c'est la décision de méthode
      la plus importante de cette tâche.** Un producteur transactionnel **force**
      `enable.idempotence=true`, donc `acks=all`, `retries>0` et `max.in.flight<=5`. Comparer un
      producteur transactionnel à un producteur par défaut aurait donc mis sur le dos des
      transactions le coût de la **durabilité** et de la **déduplication**. D'où un témoin
      (`IDEMPOTENT`) qui ne diffère de `TRANSACTIONAL` que par les transactions, et un plancher
      (`PLAIN`) pour voir ce que la durabilité coûte séparément. Réponse : **rien de mesurable ici**
      — 250 000 contre 253 164 msg/s, soit moins que la dispersion de `PLAIN` lui-même. **C'est un
      résultat local, pas une vérité** : avec `replication.factor=1` sur un broker unique en
      loopback, `acks=all` n'attend qu'un seul fsync sans aucun réseau. Sur un cluster à 3
      réplicas, cet écart serait le premier à réapparaître.

      **Côté consumer, `read_committed` ne coûte rien — tant que rien n'est en cours.** Relecture
      complète du même log (483 500 records, 3 partitions), deux fois chaque niveau :

      | Niveau d'isolation | Records livrés | Durée | Débit |
      |---|---|---|---|
      | `read_uncommitted` | 483 500 | 1 299 / 1 143 ms | 372 209 / 423 009 rec/s |
      | `read_committed` | 483 500 | 1 108 / 1 110 ms | 436 371 / 435 585 rec/s |

      Comptes **identiques**, débits identiques au bruit près — et l'ordre est même inversé, ce qui
      dit seulement que l'écart est nul. Les marqueurs de contrôle occupent le log mais ne sont
      jamais livrés au client. **Le coût de `read_committed` n'est pas un coût de débit, c'est un
      coût d'attente, et il est conditionnel** : il n'apparaît qu'au moment où une transaction est
      ouverte — les 23 s mesurées en P7-T4. Un banc de débit ne peut pas le voir ; c'est pour cela
      que les deux tâches étaient nécessaires.

      **Outillage** : `LabEosBenchmarkController` (`@Profile("lab")`), `/lab/eos/{produce,sweep,read}`,
      et `ThroughputStats`, qui rend la **dispersion** obligatoire à lire. Le piège de la phase 3 est
      une erreur de conclusion, pas de calcul — « la dispersion entre essais d'un même scénario
      dépasse souvent l'écart entre scénarios » — et il s'est vérifié ici : la pire dispersion
      interne est de **45 %**, donc l'écart `PLAIN` → `IDEMPOTENT` (1 %) ne veut **rien dire**, alors
      que celui vers txSize=100 (81 %) en veut un. La réponse de `/sweep` porte cet avertissement
      dans son propre corps. Échauffement obligatoire par défaut (`warmup=1`), médiane et non
      moyenne, et producteur créé **hors** de la zone chronométrée puisque `createProducer()` appelle
      déjà `initTransactions()`. Topic de banc **séparé** de celui de P7-T4 : 483 500 records y
      rendraient illisible le topic où l'on compte des offsets à la main. 3 partitions et non 1,
      sinon un commit n'écrirait qu'un marqueur au lieu de trois et sous-estimerait ce qu'on mesure.
      Script : `infra/experiments/p7-t5-eos-debit.ps1`.

      **Infra réparée d'abord**, et le remède de la phase 7 n'a pas suffi : `cmd /c rmdir /s /q` sur
      les dossiers de sockets AF_UNIX orphelines a échoué à son tour, Docker pourtant arrêté et WSL
      éteint. Ce qui marche est de **renommer le dossier parent** — le renommage d'un dossier
      réussit là où la suppression de la socket qu'il contient échoue, et renommer la socket
      elle-même échoue aussi. Complété dans `CLAUDE.md` §5.

      *Vérif* : `./mvnw clean verify` → **BUILD SUCCESS**, `Total time: 01:28 min`, **356 tests,
      0 échec** (346 en P7-T4, plus les 10 de cette tâche : 8 sur `ThroughputStats`, et les deux
      gardes de profil du banc).
      Mesures menées sur l'infra réelle, 24 essais de production (6 scénarios × 4) et 4 relectures
      complètes du log ; chiffres ci-dessus repris tels quels de la sortie de `/lab/eos/sweep`.
- [x] **P7-T6** `docs/patterns/07-transactions-exactly-once.md` : pourquoi l'EOS ne couvre pas les effets de bord externes (mail, appel HTTP). — 2026-12-25, commit [`f7d3ce5`](../../../commit/f7d3ce5dead84b8e8293bd969017375262f52f7e)
      **Le mot promet une chose et en livre une autre**, et c'est la fiche entière. Ce qu'« exactly-once »
      fait entendre : *l'effet se produit exactement une fois*. Ce que Kafka garantit : *les records d'une
      transaction sont visibles en tout-ou-rien pour un lecteur qui le demande, et les offsets consommés se
      déplacent avec eux*. La première est une propriété du **monde**, la seconde une propriété de **records
      dans un cluster** — et Kafka n'a aucune prise sur la première.

      **Trois frontières**, structurées par ce que la transaction ne franchit pas :

      1. **La base de données.** Deux gestionnaires, deux commits successifs, une fenêtre entre les deux, et
         pas de 2PC possible. La seule sortie reste l'outbox. C'est aussi là que vit la panne la plus
         silencieuse de la phase : poser `transaction-id-prefix` **supprime** le gestionnaire de transaction
         de la base, et tout part en auto-commit sans une erreur.
      2. **Les effets de bord externes** — la frontière que la tâche nomme. `abortTransaction()` ne rappelle
         pas un mail. Un record est annulable, rejouable sans effet et atomique avec le reste ; un mail n'est
         aucun des trois. La seule parade est **à l'autre bout** (clé d'idempotence reconnue par le
         destinataire), ou une table d'effets relue par un processus séparé — soit une outbox appliquée à
         autre chose que Kafka.
      3. **La chaîne de lecture.** L'atomicité est une propriété de *lecture* : un seul consumer resté en
         `read_uncommitted` et la garantie tombe. Elle se configure donc chez des services qui ne produisent
         rien de transactionnel, et que rien dans leur code ne désigne.

      **Ce qu'il reste à l'EOS dans cette architecture : presque rien, et c'est le résultat.** Les quatre
      services qui publient le font par l'outbox, qui règle déjà l'atomicité base ↔ Kafka ; il reste la jambe
      *consommer → republier* (étages de retry, DLT) et les offsets qui vont avec. La fiche l'écrit tel quel,
      avec le tableau qui montre que outbox, transactions Kafka et idempotence consumer couvrent **trois
      périmètres adjacents, jamais le même** — aucun ne remplace l'autre, aucun ne peut être retiré. Arriver
      en phase 7 avec peu à gagner est le signe que le choix de la phase 5 était le bon, et cette phase est ce
      qui permet de le dire **avec un chiffre** plutôt qu'avec une intuition.

      **Le dénominateur commun des huit pièges de la phase**, mis en tableau : une transaction mal câblée **ne
      lève pas, elle dégrade**. Le système continue de fonctionner, simplement sans la propriété pour laquelle
      on a payé — `setTransactionManager` au lieu de `setKafkaAwareTransactionManager` compile, démarre et
      fonctionne ; le gestionnaire de base évincé laisse les écritures réussir une par une. D'où trois
      garde-fous qui lèvent au démarrage (`DatabaseTransactionManagerValidator`,
      `ConsumerIsolationLevelValidator`, `RetryStageWiringValidator`) plutôt que trois paragraphes de
      documentation — et la fiche rappelle qu'un garde-fou qu'on n'a jamais vu lever est une hypothèse, pas
      une vérification.

      *Vérif* : `./mvnw clean verify` → **BUILD SUCCESS**, **359 tests, 0 échec**. Affirmations de la fiche
      vérifiées contre le code et non contre la mémoire : `inventory-service` est bien le **seul** service à
      poser `transaction-id-prefix`, et les **quatre** services producteurs importent bien
      `OutboxConfiguration`.

---

## Phase 8 — Event sourcing & CQRS (greffe projet 3)

Objectif : `order-service` ne stocke plus un état, mais son histoire.

- [x] **P8-T1** Event store : table `order_events` (`aggregate_id`, `sequence`, `event_type`, `payload`), contrainte d'unicité `(aggregate_id, sequence)`. — 2026-12-25, commit [`c4c69cb`](../../../commit/c4c69cbe829c17cc4756d10a9214c1da1c2b5c8d)
      **La contrainte d'unicité demandée est la CLÉ PRIMAIRE, et c'est une décision, pas un raccourci.**
      Le réflexe aurait été un `id bigserial primary key` plus un `unique (aggregate_id, sequence)` à
      côté — c'est exactement la forme qui a cassé `shipment` en phase 6 : `on conflict (x) do nothing`
      ne désigne qu'**un** arbitre, et une seconde contrainte unique fait **lever** l'instruction au
      lieu de ne rien faire. Le défaut n'apparaît que sous **concurrence** — en séquentiel la
      pré-vérification trouve la ligne et ne fait rien, donc tous les tests restent verts. D'où une
      seule contrainte, et un test qui compte les index `UNIQUE` de la table (`pg_indexes`) pour que
      l'invariant soit vérifié et non commenté.

      **Pas de compteur global, et le raisonnement est déjà écrit dans `V2__outbox.sql`.** Un
      `bigserial` partagé serait un point de contention entre toutes les commandes, et surtout il
      n'ordonnerait rien : il est attribué à l'**INSERT**, pas au **COMMIT**. Deux transactions
      concurrentes (T1 prend 1, T2 prend 2, T2 committe d'abord) et un lecteur qui tombe entre les
      deux commits voit 2 sans 1 — la ligne 1 n'est pas verrouillée, elle est **invisible**. La seule
      séquence qui ordonne vraiment est celle attribuée dans la transaction métier, **par agrégat**.

      **Le payload reste une chaîne, et le store ignore les types d'événements.** Désérialiser au
      chargement obligerait l'event store à connaître le catalogue des types, donc à changer à chaque
      événement ajouté — et rendrait impossible de relire une histoire écrite par une version
      antérieure du code, qui est précisément ce que P8-T8 (upcasting) devra faire. `jsonb` et non
      `text` : Postgres valide que c'est du JSON et on peut interroger dedans. Piège déjà payé sur
      l'outbox, reposé ici : tout `INSERT` porte `?::jsonb`, sinon « column is of type jsonb but
      expression is of type character varying ».

      **`occurred_at` et `recorded_at` sont deux colonnes, pas une.** Quand le fait a eu lieu n'est
      pas quand on l'a rangé, et les deux divergent dès qu'un rejeu ou un retard s'en mêle. Les
      confondre ferait raconter à l'histoire une chronologie qui n'est pas la sienne.

      **`lastSequence` rend `0` et non un `Optional` vide** : « la prochaine séquence à écrire vaut
      `lastSequence + 1` » reste alors vrai sans cas particulier pour un agrégat neuf. Côté SQL c'est
      le `coalesce(max(sequence), 0)` qui fait le travail — `max()` sur un ensemble vide rend `null`,
      et l'oublier donnerait un `NullPointerException` au **premier** événement d'une commande, donc
      sur le chemin le plus fréquent.

      **`append` rend un booléen, pas une exception.** Au rejeu — le cas **normal** dans ce dépôt —
      réécrire un événement déjà stocké n'est pas une panne, et une exception annulerait la
      transaction de l'appelant pour une situation ordinaire. C'est la même distinction que sur
      `shipment` : « quelqu'un d'autre a gagné » n'est pas un échec à faire remonter aux étages de
      retry.

      **Le port n'offre ni modification ni suppression**, et c'est l'invariant du pattern : un event
      store ne se corrige pas, il s'allonge. Une décision erronée se répare par un événement de
      compensation, jamais par un `UPDATE`. C'est ce qui distingue cette table de `orders` (V100), qui
      reste en place — la saga de la phase 6 s'appuie dessus, et la remplacer est l'objet de P8-T4
      (projection) et P8-T5 (lecture).

      **Un test existant a échoué, et il avait raison.** `JdbcOrderSagaStoreIT.allMigrationsCoexist`
      assert la liste **exacte** des migrations appliquées : V103 l'a fait échouer. L'assertion a été
      complétée, pas relâchée — une migration apparue sans qu'on la remarque est exactement ce que ce
      test existe pour empêcher.

      **Ce que cette tâche ne fait PAS** : rien n'alimente encore la table. P8-T1 pose le stockage ;
      le repli en agrégat est P8-T2, le contrôle de concurrence optimiste par séquence attendue est
      P8-T3 — la clé primaire en est déjà le mécanisme, il lui manque l'API.

      *Vérif* : `./mvnw clean verify -Pintegration` → **BUILD SUCCESS**, `Total time: 03:05 min`,
      **359 tests unitaires + 99 tests d'intégration, 0 échec** (89 auparavant, plus les 10
      d'`OrderEventStoreIT`). Dont **le test concurrent à 8 threads** : une seule écriture de la même
      séquence passe, les sept autres reçoivent `false` **sans exception** — seul un test concurrent
      sur une vraie base voit ce défaut.
- [x] **P8-T2** Agrégat `Order` reconstruit par `apply()` sur la suite de ses événements. — 2026-12-25, commit [`1f45b78`](../../../commit/1f45b7859ea60b5a4869d19137fbba29edf6129c)
      **Ce que cette tâche garde, ce sont les REFUS, et c'est tout l'intérêt.** Le repli lui-même
      tient en dix lignes ; ce qui est difficile, c'est tout ce que l'agrégat doit refuser de
      replier. Le mode de panne propre à l'event sourcing est qu'un repli permissif rend un état
      **plausible et faux** — une commande livrée depuis une heure s'affiche « en attente de
      paiement » — **sans une erreur et sans un log**. Un modèle qui stocke un état n'a pas ce
      problème, parce qu'il n'a rien à reconstruire. D'où quatre refus, chacun avec son test :
      séquences non contiguës à partir de 1, histoire ne commençant pas par un `OrderPlaced`,
      événement suivant un état terminal, type inconnu.

      **Le refus du type inconnu est le plus important, et c'est le plus tentant à ne pas écrire.**
      Un `default -> this` dans le `switch`, ou un décodeur qui rend `null` sur un type qu'il ne
      connaît pas, se lit comme de la tolérance. C'est en réalité le scénario du **déploiement en
      retard** : une version plus récente écrit un type que l'ancienne ignore, et l'ancienne répond
      alors des états calculés **sans** cet événement. Mieux vaut ne pas répondre que répondre faux.
      Le décodeur lève donc, et l'agrégat lève aussi — les deux, parce qu'ils peuvent diverger.

      **Un trou de séquence ne se voit pas, et c'est pour cela qu'il est vérifié ici.** Le store
      rend ce qu'il a ; rien, à l'étage du dessous, ne sait qu'il manque quelque chose. La
      contiguïté est une propriété de l'**histoire**, pas d'une ligne : seul le repli est en
      position de la constater.

      **`version` est la séquence du dernier événement appliqué, pas la taille de l'histoire.** Les
      deux coïncident tant que l'histoire est contiguë — donc toujours, puisque le contraire est
      refusé — mais les confondre casserait au premier snapshot (P8-T7), qui fera commencer une
      histoire ailleurs qu'à 1. C'est ce champ que P8-T3 comparera.

      **Un décodeur derrière un port, et non un appel direct à Jackson depuis l'agrégat.** C'est ce
      qui permet à `OrderTest` de n'éprouver que les règles de transition, sans sérialisation ni
      Spring. C'est aussi là que vivra l'upcasting de P8-T8 : relire une histoire écrite par une
      version antérieure est une affaire de **décodage**, et l'agrégat n'a pas à le savoir.

      **Le catalogue associe un nom LOGIQUE à une classe, jamais un nom de classe.** Stocker
      `com.formation.eda.events.order.OrderPlaced` dans `event_type` ferait de chaque renommage et
      de chaque déplacement de paquet une migration de données — et d'un refactoring anodin une
      histoire illisible. `common-events` a déjà découplé `TYPE` du nom de classe pour la même
      raison.

      **Le décodeur reçoit le mapper de l'application, pas un mapper à lui.** Un second mapper réglé
      autrement relirait autrement, et ce dépôt a déjà payé deux fois qu'un détail de mapper change
      silencieusement la valeur d'un champ (l'échelle d'un `BigDecimal`, le format d'un `Instant`).
      Les tests comparent donc les montants avec `isEqualTo` et **non** `isEqualByComparingTo` :
      pour de la monnaie, l'échelle fait partie de l'information, et comparer à l'arrondi près
      laisserait repasser exactement la perte de P6.

      **Pourquoi un test d'intégration EN PLUS des tests unitaires.** `OrderTest` éprouve les règles
      avec un décodeur de test, `JacksonOrderEventDecoderTest` l'aller-retour Jackson en mémoire.
      Ni l'un ni l'autre ne vérifie ce qui **relie** les deux couches : que le format écrit dans la
      colonne `jsonb` est celui que le décodeur sait relire. Deux couches justes séparément peuvent
      ne pas se parler, et la panne apparaîtrait au premier rejeu d'une vraie commande, pas au build.

      **Limite assumée, et elle est structurelle.** Les états `PENDING_STOCK` et `PENDING_SHIPMENT`
      sont **inatteignables** par ce repli : `order-service` ne publie que trois faits sur la
      commande (`OrderPlaced`, `OrderCompleted`, `OrderCancelled`). Les transitions intermédiaires
      sont aujourd'hui des réactions à des événements d'**autres** services (`PaymentAuthorized`,
      `StockReserved`) écrites directement dans la table `orders` sans jamais devenir des faits de
      la commande. Les rendre visibles suppose d'en faire des événements à part entière — ce qui
      touche ce que la saga **publie**, pas la façon de replier. La table `orders` reste donc la
      vérité de la saga jusqu'à P8-T4. Le dire ici plutôt que de bricoler un état intermédiaire
      déduit : un agrégat qui devine n'est plus une source de vérité.

      **Un test existant a échoué, et il avait raison** — `JdbcOrderSagaStoreIT.allMigrationsCoexist`
      assert la liste **exacte** des migrations, et V103 (P8-T1) l'a fait tomber. L'assertion a été
      complétée, pas relâchée.

      **Ce que cette tâche ne fait PAS** : rien n'écrit encore dans l'event store, et
      `EventSourcedOrders` n'a aucun appelant. Rejouer toute l'histoire à chaque `GET` est d'ailleurs
      exactement ce que P8-T4 (projection) et P8-T7 (snapshots) existent pour éviter : ce service
      sert au chemin d'**écriture** (P8-T3 en aura besoin pour décider) et au diagnostic.

      *Vérif* : `./mvnw clean verify -Pintegration` → **BUILD SUCCESS**, `Total time: 02:28 min`,
      **376 tests unitaires + 107 tests d'intégration, 0 échec** (+17 unitaires : 11 de repli,
      6 de décodage ; +8 d'intégration pour la chaîne complète).
- [x] **P8-T3** Contrôle de concurrence optimiste par numéro de séquence attendu. — 2026-12-25, commit [`8c780f3`](../../../commit/8c780f3ee02b230f80f5609a1a34b10d0ae8cc5b)
      **Le mécanisme existait déjà : la clé primaire `(aggregate_id, sequence)`. Ce que cette tâche
      ajoute n'est pas une protection, c'est une réponse exploitable.** `append` rendait `false`
      pour deux situations que rien ne distinguait, et dont les suites n'ont rien de commun : le
      **même** événement réécrit (rejeu, redélivrance — il n'y a rien à faire) ou un **autre**
      événement qui a pris la place (l'état sur lequel on a décidé est périmé — il faut relire et
      redécider). Les confondre coûte dans les deux sens, et les deux sont des pièges déjà payés
      ici : traiter un rejeu en conflit envoie en DLT un événement parfaitement valide **en se
      faisant passer pour une panne** ; traiter un conflit en rejeu **perd une décision en
      silence**, l'appelant croyant son travail fait.

      D'où `appendOrConflict` : `APPENDED` / `DUPLICATE` en valeur de retour,
      `OptimisticConcurrencyException` en exception. **Asymétrie voulue** — un doublon laisse
      l'appelant continuer, un conflit l'interrompt ; les rendre comme deux valeurs du même enum
      rendrait trop facile de traiter le conflit comme un cas « déjà fait ».

      **La séquence attendue est portée par le record, et n'est pas passée une seconde fois en
      paramètre.** Un appelant qui a lu l'agrégat en version `v` écrit en `v + 1` — c'est le champ
      `version` de P8-T2 qui sert ici. Deux façons de dire la même chose finissent toujours par se
      contredire.

      **Le refus du trou protège la LECTURE, pas l'écriture.** P8-T2 refuse de replier une histoire
      discontinue : laisser passer une séquence 3 après une séquence 1 rendrait l'agrégat
      **illisible**. L'écriture réussirait, et c'est la prochaine lecture qui échouerait — loin
      d'ici, en accusant le repli, qui n'y est pour rien. Point subtil : ce contrôle fait une
      lecture **non atomique**, et cela suffit, parce qu'il n'attrape pas une course mais un
      **défaut d'appelant**. Deux écrivains qui visent tous deux `v+1` passent tous deux ce
      contrôle — c'est la clé primaire qui tranche ensuite, et c'est son travail. Un écrivain en
      retard vise une séquence **plus petite** que la borne à jour : il passe aussi, et bute sur la
      clé. Ce contrôle ne peut donc **jamais** refuser à tort.

      **Ce que la mesure a corrigé, et c'est le vrai apport de la tâche.** J'avais écrit, en
      commentaire de production, que `on conflict do nothing` *saute* une insertion concurrente non
      commitée. **C'est faux** : le test écrit pour l'éprouver s'est **bloqué** (`EXIT=124` après
      420 s). Postgres **attend** que l'autre transaction se termine, pour savoir si le conflit est
      réel. Deux conséquences, et aucune ne se devinait :

      1. La relecture de contrôle est **fiable par construction**. Quand on y arrive, plus aucune
         écriture concurrente sur cette clé n'est en vol : si l'instruction n'a rien fait, la ligne
         en place est commitée et visible. Un `event_id` nul y est donc, en principe, impossible —
         la branche reste, concluant au conflit, parce que le coût de l'erreur n'est pas symétrique.
      2. **Le contrôle « optimiste » ne l'est pas au niveau de la ligne.** Deux écrivains du *même*
         agrégat se sérialisent dans la base, et le chemin d'écriture étant transactionnel, le
         second attend la **transaction** du premier, pas une instruction.

      Les deux tests à 8 threads **n'atteignent jamais** ce chemin : mesuré, en auto-commit le
      gagnant a committé avant que les perdants ne relisent (`{DUPLICATE=7, APPENDED=1}`, trois fois
      sur trois). Une transaction ouverte et jamais commitée le reproduit de façon
      **déterministe** — l'écrivain est encore bloqué après une seconde, puis conclut au doublon si
      le gagnant committe, et obtient la place s'il annule. Ce qu'aucune course ne saurait montrer.

      **Ce que cette tâche ne fait PAS** : rien n'appelle encore `appendOrConflict`. Le chemin
      d'écriture — l'événement et sa ligne d'outbox dans une seule transaction — reste à brancher.

      *Vérif* : `./mvnw clean verify -Pintegration` → **BUILD SUCCESS**, `Total time: 02:42 min`,
      **376 tests unitaires + 119 tests d'intégration, 0 échec** (+12 d'intégration, dont les deux
      tests déterministes de transaction non commitée).
      *Vérif* : test de deux écritures concurrentes → une seule passe.
- [x] **P8-T4** Projection read-model `order_summary` alimentée par les événements. — 2026-12-25, commit [`5ecceb2`](../../../commit/5ecceb253e2015526f1fe78ac4d6e4be45243691)
      **La décision structurante de cette tâche est celle qu'on ne voit pas dans la table : il n'y a
      PAS de curseur global.** Le réflexe est de retenir « jusqu'où la projection a lu » dans
      `order_events`, par un `recorded_at` ou un identifiant global. C'est faux ici, et pour la
      raison déjà écrite dans `V103` à propos du `bigserial` : `recorded_at` vaut `now()`, soit
      l'heure de **début de transaction** — pas celle de l'insert, pas celle du commit. Une
      transaction longue écrit donc une ligne dont l'horodatage est **antérieur** à des lignes déjà
      commitées, et un projecteur qui retient « dernière `recorded_at` vue » la saute pour toujours :
      trou silencieux dans le modèle de lecture. Ce read-model étant **par commande**, il n'a besoin
      d'aucun ordre global — celui des séquences d'un agrégat suffit, et la clé primaire de
      `order_events` le garantit déjà. Une projection qui agrégerait *plusieurs* agrégats (totaux,
      comptages) poserait la question autrement, et exigerait soit une séquence sans trou, soit une
      borne reculée d'une marge de sécurité.

      **L'idempotence vient d'une garde monotone, pas d'une table de déduplication.** La colonne
      `version` porte la version d'agrégat que la ligne reflète, et l'écriture est un
      `on conflict (order_id) do update ... where order_summary.version < excluded.version`. Sans
      cette clause, un `do update` laisse gagner le **dernier arrivé** et non le plus récent : un
      événement rejoué hors d'ordre — ce qui arrive dès qu'un étage de retry s'en mêle — remettrait
      la commande « en attente de paiement » alors qu'elle est livrée, **sans une erreur et sans un
      log**, jusqu'au prochain événement. Une table `processed_event` aurait été la réponse
      habituelle ; elle serait ici une seconde source de vérité à tenir à jour, là où une
      comparaison d'entiers suffit. Piège de syntaxe au passage : `version` nu dans ce `where`
      désigne la ligne **existante** et `excluded.version` la ligne proposée — assez proches pour
      qu'on les inverse, et une garde inversée ne fait rien d'autre que… toujours écraser.

      **Le projecteur replie l'histoire ENTIÈRE à chaque passage, et c'est un choix.** Appliquer un
      événement « en incrémental » sur la ligne en place supposerait que cette ligne soit exacte et
      que l'événement arrive dans l'ordre — deux hypothèses qu'un système à redélivrance ne donne
      pas. Replier depuis la source rend le résultat indépendant de l'ordre d'arrivée et du nombre
      de livraisons. Le coût est réel et assumé : c'est exactement ce que P8-T7 (snapshots) viendra
      réduire.

      **Peu de contraintes dans la table, et c'est délibéré.** Une projection ne doit **jamais**
      refuser ce que la source de vérité a accepté. Pas de `check` qui redirait les invariants de
      l'agrégat (« COMPLETED implique un `shipment_id` ») : s'il les garantit, les répéter n'ajoute
      rien ; s'il cesse de les garantir, la projection échouerait sur une histoire valide et le côté
      lecture deviendrait une seconde autorité, divergente. C'est l'exact **inverse** du
      raisonnement de la phase 6 sur `payment`, où il fallait re-exprimer les invariants dans la
      contrainte — parce que cette table-là **portait** la décision.

      **`OrderSummary` est un type distinct de `Order`, alors qu'il en dérive directement.** Les
      deux répondent à des questions différentes : l'agrégat porte ce qu'il faut pour **décider**
      (ses lignes, pour vérifier ce qui est servi), la projection ce qu'il faut pour **afficher** —
      d'où `line_count` et non les lignes. Les fondre ferait porter au chemin d'écriture le poids de
      l'affichage, et réciproquement : ce que CQRS existe pour séparer. Dupliquer les lignes ici
      donnerait en plus deux représentations du même fait, et deux représentations du même fait
      divergent toujours.

      **Trois valeurs de retour et non un booléen**, comme pour `AppendOutcome` en P8-T3 :
      `PROJECTED`, `UNCHANGED`, `NO_HISTORY`. « Rien n'a changé » recouvrait deux situations sans
      rapport — la projection était déjà à jour (normal), ou l'agrégat n'a aucune histoire (suspect
      à la suite d'un événement). Les confondre ferait passer le second pour le premier, et une
      commande absente du modèle de lecture n'aurait alors aucune trace.

      **Une histoire corrompue fait lever et laisse la projection en place INTACTE.** Une projection
      périmée est moins trompeuse qu'une projection effacée — un écran vide se remarque, un écran
      en retard se corrige au prochain passage — et bien moins qu'une projection à moitié écrite.

      **`updated_at` n'avance que sur une écriture réelle.** Il sert à mesurer le lag de lecture
      (P8-T9) : le faire avancer sur une écriture ignorée ferait croire que la projection a suivi un
      événement qu'elle n'a pas appliqué, et le lag mesuré serait faux — toujours dans le sens
      optimiste. Un test l'assert dans les deux sens.

      **Le test qui compte le plus ne vérifie rien de positif** : `untilTheProjectorRunsTheReadSideSeesNothing`.
      L'écriture est faite, l'histoire est complète, et la lecture ne le sait pas encore. C'est la
      cohérence à terme en action, et ce n'est pas un défaut à corriger — c'est le prix de la
      séparation. Le test existe pour que la supposition inverse ne s'installe pas dans le code.

      **`JdbcOrderSagaStoreIT.allMigrationsCoexist` a de nouveau échoué** sur l'arrivée de V104, et
      c'est la deuxième fois en trois tâches. Assertion complétée, pas relâchée : c'est précisément
      ce qu'on lui demande.

      **Ce que cette tâche ne fait PAS** : rien n'appelle encore `OrderProjector`, et `GET /orders/{id}`
      lit toujours la table `orders` de la saga — c'est P8-T5. La reconstruction en masse est P8-T6.

      *Vérif* : `./mvnw clean verify -Pintegration` → **BUILD SUCCESS**, `Total time: 02:45 min`,
      **381 tests unitaires + 139 tests d'intégration, 0 échec** (+5 unitaires d'aplatissement,
      +20 d'intégration : 10 pour la table et sa garde monotone, 10 pour la chaîne complète).
- [x] **P8-T5** `GET /orders/{id}` lit la projection, jamais l'event store. — 2026-12-25, commit [`54805fd`](../../../commit/54805fd05f426459fc8a048af96ce49355791cda)
      **Il n'existait aucun `GET /orders/{id}` avant cette tâche.** `order-service` n'exposait que
      le `POST`. La tâche crée donc le endpoint, et elle le crée directement du bon côté — ce qui
      évite au passage d'avoir à migrer un lecteur qui aurait lu la table `orders` de la saga.

      **Le 404 ne tranche pas, et c'est le point le plus important de la tâche.** Le client vient
      peut-être de recevoir un `202` sur son `POST` : sa commande existe, elle est durable, et la
      lecture ne le sait pas encore. « Cette commande n'existe pas » et « la lecture n'a pas encore
      rattrapé l'écriture » donnent la **même** réponse, et le côté lecture ne peut pas les
      distinguer — par construction, puisqu'il ne consulte pas l'event store. Le `ProblemDetail`
      énonce donc les **deux** possibilités au lieu d'en choisir une. Dire « je ne sais pas » est
      plus utile au client qu'une certitude inventée : lui sait s'il vient de poster.

      **Pourquoi ne pas lever l'ambiguïté en consultant l'event store**, ce qui serait trivial :
      cela recouplerait les deux côtés que la phase sépare, ferait dépendre le chemin de lecture du
      chemin d'écriture, et mettrait sur le `GET` le plus fréquent — celui qui ne trouve rien, donc
      celui qu'on répète — la lecture la plus chère. Pas de `Retry-After` non plus : il promettrait
      un délai au bout duquel la commande serait là, et une commande qui n'existe pas n'apparaîtra
      jamais.

      **Un contrôleur séparé de `OrderController`, qui sert pourtant le même chemin.** Les deux
      côtés n'ont aucune dépendance commune : l'écriture connaît `PlaceOrderService`, la lecture ne
      connaît que `OrderSummaryStore`. Les fondre réunirait les deux jeux de dépendances, et le
      garde-fou ci-dessous n'aurait plus rien à garder — il suffirait qu'un champ existe pour qu'il
      soit à portée de main. La séparation de CQRS se câble, elle n'est pas seulement conceptuelle.

      **« La lecture ne touche jamais l'event store » est vérifié, pas commenté.** C'est l'exigence
      même de la tâche, et elle a la forme exacte d'un invariant qui se perd : rien dans le
      compilateur ne relie les deux côtés, donc rien n'empêche une prochaine tâche d'injecter
      `EventSourcedOrders` « juste pour distinguer un 404 d'un retard ». Le dépôt a déjà payé qu'une
      constante avec un commentaire « doit rester égale à » est un invariant **non** vérifié qui se
      présente comme une vérification. Le fait est donc dérivé de la **classe compilée** : le test
      lit le bytecode de `OrderQueryController` et assert qu'il ne **nomme** aucun type du côté
      écriture. Cela couvre l'injection par constructeur, par champ, un appel statique ou une
      variable locale. Ce que cela ne couvre pas, et c'est dit dans le test : un bean intermédiaire
      qui, lui, lirait l'event store. Ce second point est tenu par un test distinct, qui vérifie
      qu'un `GET` n'appelle **jamais** `save()` ni `clear()` — le réflexe « la projection manque,
      projetons-la à la volée » ferait de la lecture un chemin d'écriture et rendrait le temps de
      réponse proportionnel à la longueur de l'histoire.

      **Un type de réponse distinct de `OrderSummary`**, alors qu'il en est la copie presque exacte :
      la projection est libre de changer avec le domaine, le contrat HTTP ne l'est pas. Servir le
      record du domaine ferait de chaque champ ajouté une modification silencieuse de l'API, et d'un
      champ renommé une rupture pour tous les clients — sans qu'une ligne de la couche API ne change.
      Même raisonnement que « jamais d'entité JPA dans un topic » (§4), appliqué à HTTP.

      **`version` est exposé, `updated_at` ne l'est pas.** La version dit au client combien
      d'événements la réponse reflète : c'est un fait du domaine, sur lequel il peut raisonner.
      L'horodatage de la projection dit quand le projecteur est passé — une information
      d'exploitation, qui mesure le lag (P8-T9) et a sa place dans les métriques, pas dans la
      réponse d'un client qui n'en peut rien faire.

      **Deux pièges payés en route.** (1) `@WebMvcTest` **ne tient pas** sur ce service : la tranche
      web ne configure pas Kafka, et les configurations de `common-kafka` importées exigent un
      `ProducerFactory` — contexte en échec sur `No qualifying bean of type ProducerFactory`. La
      forme qui marche est le contexte complet avec les quatre propriétés d'`OrderServiceApplicationTest`,
      dont les deux `initial-delay=1h` **sans lesquelles ce test publierait les lignes d'outbox en
      attente de la base de développement et annulerait ses commandes en attente**. (2) Une
      `ErrorResponseException` levée telle quelle donne bien le statut, mais son **corps** dépend
      d'un `@ControllerAdvice` que ce service n'a pas : le client recevrait un 404 muet, soit
      exactement l'ambiguïté que le détail existe pour lever à moitié. Le 404 passe donc par un
      `@ExceptionHandler` local rendant un `ProblemDetail`, la forme déjà en place dans
      `OrderController`.

      **Le test d'échelle ne peut pas passer par `jsonPath`.** Un montant sérialisé en `120.0` reste
      un JSON valide et un nombre juste, et `jsonPath` compare après conversion : il ne verrait pas
      la différence. L'assertion porte donc sur la **chaîne** du corps (`"totalAmount":120.00`).

      **Ce que cette tâche ne fait PAS** : rien n'alimente encore la projection en production, donc
      ce endpoint rend 404 pour toutes les commandes existantes. C'est cohérent — et c'est
      exactement ce que la reconstruction de P8-T6 servira à corriger pour le passé.

      *Vérif* : `./mvnw clean verify -Pintegration` → **BUILD SUCCESS**, `Total time: 02:51 min`,
      **389 tests unitaires + 139 tests d'intégration, 0 échec** (+8 unitaires : 5 pour le endpoint,
      2 pour l'isolation du côté lecture, 1 pour le câblage des deux côtés).
- [x] **P8-T6** Endpoint de reconstruction de projection : purge + rejeu depuis l'offset 0. — 2026-12-25, commit [`b799588`](../../../commit/b799588ca93f0e716e9b802dddde4a26cb3c1a13)
      **POURQUOI PURGER, alors que reprojeter suffirait en apparence — et c'est la découverte de la
      tâche.** La garde monotone de P8-T4 (`where order_summary.version < excluded.version`) est ce
      qui rend la projection idempotente, et c'est **exactement** ce qui rend une réparation sur
      place impossible : une ligne **fausse à la bonne version** n'est jamais réécrite. Reprojeter
      ne la corrige pas, et ne signale rien — la lecture continue de mentir. C'est le cas d'un bug
      de projecteur corrigé depuis, ou d'une colonne ajoutée après coup. La purge n'est donc pas de
      la paresse : c'est le seul moyen de réparer ce que la garde protège. Un test le montre dans
      les deux sens — la reprojection d'une ligne corrompue rend `false` et ne change rien, la
      reconstruction la répare.

      **Bénéfice secondaire, gratuit** : une projection **orpheline** — une ligne dont plus aucun
      événement ne rend compte — disparaît à la purge, sans qu'aucun `delete` ciblé n'ait à être
      écrit. Elle aurait survécu indéfiniment à une reprojection.

      **Une seule transaction, et le revers est dit.** Purge et reconstruction sont atomiques : les
      lecteurs voient l'ancienne projection jusqu'au commit, donc la reconstruction ne crée
      **aucune fenêtre de 404**. Le revers est réel — transaction longue, verrous sur toutes les
      lignes reconstruites, tout-ou-rien. Découper par agrégat donnerait l'inverse : progression
      visible, et une fenêtre pendant laquelle le modèle de lecture est vide. Pour une table dont
      chaque ligne se reconstruit en quelques millisecondes, l'absence de fenêtre vaut mieux que la
      progression.

      **La borne ne doit pas devenir le défaut.** Un appel reconstruit au plus 10 000 agrégats, même
      discipline que `MAX_OFFSETS_PER_CALL` sur le replay de DLT. Mais une reconstruction bornée qui
      **purge puis s'arrête à la borne** détruirait des projections qu'elle ne sait pas restaurer :
      le garde-fou se transformerait en mécanisme de perte de données. Au-delà de la borne,
      l'opération est donc **refusée sans rien purger**. Et c'est en demandant `limit + 1` qu'on
      peut le savoir : une liste de 10 000 identifiants est autrement indiscernable d'un event store
      qui en contient exactement 10 000, et la reconstruction serait silencieusement partielle.

      **Une histoire illisible n'interrompt pas la reconstruction des autres.** L'agrégat fautif est
      compté, listé dans le rapport et journalisé en **ERROR** — et non WARN : personne ne reviendra
      le reconstruire tout seul. Tout annuler sur un seul agrégat abîmé ferait qu'une commande
      illisible empêcherait à jamais de réparer les autres. Conséquence assumée : cette commande n'a
      plus **aucune** projection, et c'est le rapport qui le dit. Un échec silencieux serait pire.

      **`select distinct aggregate_id` est un parcours de toute la table, et il n'y a pas mieux** :
      Postgres ne sait pas parcourir un index en sautant les doublons (pas de *loose index scan*),
      donc l'index de rejeu `(recorded_at, aggregate_id, sequence)` **ne sert pas** cette requête.
      C'est accepté — une reconstruction est par nature une opération qui lit tout.

      **La borne est passée en paramètre du port, et non codée dans l'implémentation.** Un event
      store ne se vide jamais : cette liste ne fait que grandir, pour toujours. Une signature sans
      borne invite à tout charger en mémoire, et le défaut n'apparaîtrait qu'une fois l'histoire
      assez longue — c'est-à-dire en production, et jamais en test.

      **Le endpoint est en `POST`, et un test vérifie que le `GET` est refusé AVANT tout effet.**
      Cet appel purge une table : un `GET` qui mute se déclenche par une balise `<img src="...">`,
      sans formulaire et sans script, et aucune protection CSRF classique ne couvre le GET. Déjà
      corrigé sur `/stats/reset` en P7 ; ici le test assert aussi que `rebuildAll()` n'a **pas** été
      appelé — un 405 rendu après l'effet ne servirait à rien. Le endpoint a été inscrit à
      l'inventaire de **P12-T9** dans le même commit (septième endpoint d'écriture non authentifié).

      **409 et non 500 sur un refus** : le service va bien, rien n'a été purgé, c'est l'état du
      système qui interdit l'opération. Un 500 dirait « mon service a un bug » et laisserait croire
      à un état indéterminé.

      **Correction après revue (2026-12-25, même journée)** : la première version considérait comme
      *voulu* que reconstruire sur un event store **vide** vide la projection, au motif que « la
      projection ne contient rien qui ne soit dérivé ». C'était faux **tant que rien n'alimente
      l'event store** : les commandes de la base de développement n'ont aucun événement, donc purger
      leur projection la détruirait pour de bon — la reconstruction n'aurait rien à rejouer. C'était,
      en l'état, le **seul chemin de perte de données** de ce service, et il se présentait comme un
      succès (`aggregates: 0`). Un test le consacrait même comme comportement attendu. La
      reconstruction est désormais **refusée** quand l'event store est vide et la projection non
      vide ; deux fois vide reste un succès, sans quoi le premier appel de toute installation neuve
      échouerait. Le garde-fou disparaîtra de lui-même le jour où la saga écrira dans l'event store.

      **Pourquoi la vérification a lieu AVANT la purge, et non par rollback.** Purger puis annuler
      par exception aurait été plus court, et la transaction unique l'aurait permis — mais les tests
      construisent le service au `new`, donc **sans proxy Spring et sans transaction du tout**
      (CLAUDE.md §5). Le garde-fou aurait passé pour un garde-fou en étant un effacement, et le test
      l'aurait prouvé « vert ». D'où `OrderSummaryStore.count()`, et la vérification en amont.

      *Vérif* : `./mvnw clean verify -Pintegration` → **BUILD SUCCESS**, `Total time: 02:55 min`,
      **392 tests unitaires + 146 tests d'intégration, 0 échec**. Dont la vérification demandée :
      purger la projection, rejouer, et retrouver des lignes **égales** aux précédentes (+3
      unitaires pour le endpoint, +7 d'intégration pour la reconstruction).
- [x] **P8-T7** Snapshots tous les N événements, pour éviter le rejeu intégral. — 2026-12-26, commit [`6599ffd`](../../../commit/6599ffdf90c04e861e98716cdcd5972fad7a16e4)
      **UNE PHOTOGRAPHIE EST UN CACHE, JAMAIS UNE VÉRITÉ**, et c'est la seule chose à retenir de
      cette tâche. `order_snapshot` se vide à tout instant sans perdre un octet : chaque ligne est
      recalculable depuis `order_events`. Le test central n'est donc pas « la photo accélère » mais
      **« vider le cache ne change aucune réponse »** — si celui-là tombe, tout le reste du pattern
      est sans valeur, parce qu'une photo serait devenue une donnée à sauvegarder.

      **LE DÉFAUT CENTRAL : une photo fige la FORME de l'agrégat, pas seulement ses valeurs.**
      Ajouter un champ à `Order` rend toutes les photos antérieures silencieusement fausses — le
      champ arrive à `null`, et les événements qui l'auraient renseigné sont *précisément* ceux que
      la photo fait sauter. **Une photo périmée est donc pire que pas de photo** : sans cache, le
      repli intégral donne la bonne réponse ; avec un cache périmé, il donne une mauvaise réponse
      sans une erreur et sans un log.

      **Pourquoi une empreinte DÉRIVÉE, et non un numéro de version de snapshot.** La forme évidente
      — `static final int SNAPSHOT_VERSION = 1` avec un commentaire « à incrémenter quand `Order`
      change » — est exactement le piège `LISTENED_STAGES` déjà payé en phase 7 (CLAUDE.md §5) : une
      constante accompagnée d'un commentaire « doit rester égale à » est un invariant **non vérifié**
      qui se présente comme une vérification. Le jour où quelqu'un ajoute un champ sans incrémenter,
      le contrôle passe au vert **et** les photos périmées sont servies — le pire des deux mondes.
      `AggregateFingerprint` dérive donc l'empreinte **de la source de vérité** : les composants du
      record, par réflexion. Ajouter, retirer, renommer ou retyper un champ la change tout seul, et
      toutes les photos d'avant deviennent inutilisables sans que personne n'ait eu à y penser.

      **La descente est récursive, et il le fallait.** Une empreinte de surface ne verrait pas
      `OrderLine` gagner un champ : le texte `java.util.List<…OrderLine>` ne bouge pas. Elle entre
      donc dans les arguments génériques et dans les records imbriqués, et inclut les **constantes
      d'enum** — une constante renommée casse une photo aussi sûrement qu'un champ disparu. Limite
      connue et écrite : un changement de *sens* à forme constante (décider que `totalAmount`
      devient hors taxes) ne se voit pas, et se traite en vidant la table — sans risque, c'est un
      cache.

      **Trois dégradations, trois refus silencieux plutôt qu'une panne.** Une photo dont l'empreinte
      ne correspond plus, une photo **en avance** sur l'histoire (l'event store purgé sous elle), une
      photo illisible : toutes sont ignorées, et le repli intégral prend la main. Un cache n'a pas le
      droit de faire échouer une lecture qu'il suffisait de ne pas utiliser. C'est la différence de
      nature avec `JacksonOrderEventDecoder`, qui **lève** sur un payload illisible : là, le payload
      est la vérité.

      **Pourquoi `lastSequence` est interrogé en premier, soit une requête de plus.** C'est la seule
      façon de distinguer « aucun événement après la photo » de « l'histoire a été purgée sous la
      photo » : dans les deux cas `loadFrom` rend une liste vide. Sans cette borne, une photo en
      avance serait servie comme un état valide pour un agrégat dont les événements n'existent plus.
      La requête est un `max()` sur la clé primaire : elle se paie sur l'index.

      **Le seuil porte sur les événements REPLIÉS pendant cette lecture, pas sur la version
      absolue.** Une règle `version % N == 0` raterait toute version qui n'est pas un multiple
      exact : un agrégat chargé en version 51 avec un seuil de 50 ne serait **jamais** photographié,
      et replierait 51 événements à chaque lecture, pour toujours.

      **L'échec d'écriture d'une photo est avalé** (WARN, pas ERROR) : la lecture a déjà réussi, et
      la faire échouer maintenant transformerait une optimisation en panne.

      **`EventSourcedOrders.find()` écrit désormais** — il remplit un cache. Ce serait inacceptable
      sur le chemin de lecture HTTP ; ça ne l'est pas ici, parce que `GET /orders/{id}` passe par la
      projection (P8-T5) et ne touche jamais cette classe. La distinction entre les deux chemins de
      lecture, posée en P8-T4, est ce qui rend ce choix possible.

      **Limite du domaine, assumée** : une commande de ce domaine a au plus deux événements
      (`OrderPlaced` puis un état terminal), donc le seuil de production (50) n'est jamais atteint
      en pratique. Les tests emploient des seuils de 1 à 5 : c'est le **mécanisme** qui est éprouvé,
      pas la valeur. Le pattern prend son sens sur un agrégat à longue histoire — et il est en place
      le jour où ce sera le cas.

      *Vérif* : `./mvnw clean verify -Pintegration -fae` → **BUILD SUCCESS**, 9 modules,
      **400 tests unitaires + 159 tests d'intégration, 0 échec** (+8 unitaires pour l'empreinte,
      +12 d'intégration pour les photographies, +1 migration attendue dans `allMigrationsCoexist`).
      Le `Total time: 09:20 h` affiché par Maven n'est **pas** une durée de calcul : la machine a
      veillé pendant le build, qui a repris où il en était. Chiffre à ignorer.
- [x] **P8-T8** Versionnement d'événements : `OrderPlaced` v1 → v2 avec upcasting au chargement. — 2026-12-26, commit [`0c89f09`](../../../commit/0c89f09)

      **POURQUOI UPCASTER AU CHARGEMENT, ET NON MIGRER LA TABLE.** Le réflexe est d'écrire un
      `update order_events set payload = …`. C'est exactement ce qu'un event store interdit : un
      événement est un **fait passé**, et réécrire un fait détruit la seule propriété pour laquelle
      on paie cette table. Trois conséquences concrètes au-delà du principe : le même payload est
      déjà parti sur un topic où il restera tel quel pendant toute la rétention (la base et le topic
      divergeraient) ; une migration doit s'exécuter **une seule fois** et rien ne garantit qu'elle
      n'a pas déjà tourné à moitié, là où un upcaster est idempotent par construction puisqu'il est
      choisi d'après la version **portée par le payload** ; une migration ratée est irréversible,
      alors qu'un upcaster faux se corrige en redéployant.

      **Le payload est transformé en JSON, pas en objet.** Désérialiser un payload v1 vers la classe
      v2 pour le corriger ensuite suppose que la classe v2 sache représenter la forme v1 — vrai pour
      un ajout de champ, faux dès le premier renommage ou retypage. Agir sur l'arbre JSON est la
      seule forme qui tienne pour toutes les évolutions.

      **LE DÉFAUT PAYÉ PENDANT CETTE TÂCHE : le passage par l'arbre JSON n'est PAS neutre.**
      `readTree` puis `toString` transforme `20.00` en `20.0` — le JSON reste valide, le nombre reste
      juste, et **l'échelle monétaire est perdue**. C'est le piège déjà payé deux fois dans ce dépôt
      (`valueToTree` d'un `BigDecimal`), réapparu sur un chemin neuf, et il n'a été vu que parce
      qu'un test assertait `20.00` et non `isEqualByComparingTo`. Remède : un mapper **dérivé** de
      celui de l'application (`rebuild()`, pour garder tout le reste de la configuration) avec
      `USE_BIG_DECIMAL_FOR_FLOATS` activé et `STRIP_TRAILING_BIGDECIMAL_ZEROES` désactivé.

      **LE DÉFAUT EST UN MENSONGE QU'IL FAUT CHOISIR EN CONSCIENCE.** Une commande écrite avant la
      v2 n'a pas « le canal web » : elle n'a **aucune information** de canal. Poser `WEB` serait
      confortable — c'est le canal majoritaire, les tableaux de bord resteraient jolis — et
      fabriquerait une donnée que personne n'a observée : tout le passé gonflerait le web sans
      qu'aucune ligne de code ne mente visiblement. `UNKNOWN` dit la vérité, et un rapport qui
      l'affiche pose la bonne question à celui qui le lit. La question à se poser pour chaque champ
      ajouté est donc : *le défaut est-il ce qui était vrai, ou ce qui est commode ?* Quand les deux
      diffèrent, il faut une valeur qui signale l'absence — et il faut que le modèle en ait une, ce
      qui se décide **au moment d'ajouter le champ**, pas après.

      **LA RÉPARTITION DE LA RIGUEUR, et c'est le point structurant.** `OrderPlaced` **tolère** un
      `channel` null ; le domaine le **refuse**. Ce n'est pas une incohérence, c'est la conséquence
      d'un fait : ce record est désérialisé depuis **deux** sources, et l'une des deux contient déjà
      des messages sans ce champ. Les topics portent des `OrderPlaced` v1 pour toute la durée de
      rétention, et les **quatre** consumers de la saga les relisent avec cette classe. Exiger le
      champ dans le record casserait quatre services **sans qu'une ligne de leur code ne change** —
      le piège exact de P6-T5 avec l'ajout d'un type sur un topic. La rigueur est donc déplacée là où
      elle ne casse rien : `Order.create` refuse `null` avec le message « un upcaster manque pour la
      version N », de sorte qu'oublier un upcaster est **bruyant** au lieu de produire un état
      plausible et faux.

      **La version vit dans l'enveloppe, et l'upcaster doit la mettre à jour.** Deviner la forme
      d'après les champs présents marche jusqu'à la première version qui en **retire** un, et échoue
      alors en silence en choisissant le mauvais upcaster. Un payload sans version d'enveloppe est
      donc refusé. Et un upcaster qui transforme le payload en oubliant l'enveloppe ferait **boucler
      le décodeur à l'infini** — ce qui, dans un décodeur, bloque la partition du consumer qui
      l'appelle. Une borne (`MAX_UPCAST_STEPS`) transforme ce blocage en erreur lisible qui **nomme
      la cause probable** ; un test l'éprouve avec un upcaster volontairement immobile.

      **Les upcasters se chaînent, et deux upcasters pour la même marche sont refusés au câblage.**
      Un v1 relu par du code v3 traverse v1→v2 puis v2→v3 ; écrire un saut direct v1→v3 double la
      logique à chaque version et fait diverger les deux chemins. Et deux upcasters pour la même
      marche rendraient le résultat dépendant de l'ordre de déclaration d'une configuration — une
      histoire qui se relit différemment selon un détail de câblage. Le refus est au **démarrage**,
      pas au premier événement.

      **Le champ est optionnel SUR LE FIL, obligatoire dans le domaine.** `channel` n'est pas dans le
      tableau `required` du schéma, et ce n'est pas un oubli : le rendre obligatoire ferait échouer
      le contrôle de compatibilité **BACKWARD** du registre — un lecteur utilisant le nouveau schéma
      doit pouvoir relire les messages déjà publiés. Le contrat de transport et le contrat du domaine
      n'ont pas à être les mêmes, et l'upcasting est précisément l'adaptateur entre les deux.

      **Effet de bord vérifié, et c'est le dividende de P8-T7** : `Order` gagnant un composant,
      l'empreinte de forme dérivée **change toute seule**, donc toutes les photographies prises avant
      cette tâche sont automatiquement inutilisables. Aucune intervention, aucun numéro à
      incrémenter — exactement ce pour quoi l'empreinte est dérivée et non saisie.

      **Le registre a validé la décision, et c'est la vérification qui comptait le plus.** Avant tout
      enregistrement, `POST /compatibility/subjects/shop.order.events.v1-OrderPlaced/versions/latest`
      rend `is_compatible: true` : ajouter `channel` **hors de `required`** passe le contrôle
      **BACKWARD**. L'avoir rendu obligatoire l'aurait fait échouer — un lecteur du nouveau schéma
      n'aurait pas pu relire les messages déjà publiés. Le sujet est ensuite passé en
      `versions=1,2` (id 14), ainsi que ses trois topics dérivés (`.retry-1`, `.retry-2`, `.dlt`),
      dont le nom fait partie du sujet par `TopicRecordNameStrategy`.

      **Piège d'outillage payé au passage** : `Invoke-RestMethod -Body <chaîne>` sérialise le corps
      en **page ANSI** quand le `Content-Type` ne porte pas de charset. Le `§` d'un commentaire du
      schéma est parti en `0xa7`, et le registre a répondu
      `400 Invalid UTF-8 start byte 0xa7` — une erreur qui désigne le contenu du schéma alors que le
      défaut est dans le transport. Remède : passer `[System.Text.Encoding]::UTF8.GetBytes($corps)`
      comme corps. À rapprocher du piège `Get-Content` déjà consigné : les deux bouts de la chaîne
      PowerShell → HTTP doivent être forcés en UTF-8, pas un seul.

      *Vérif* : `./mvnw clean verify -Pintegration -fae` → **BUILD SUCCESS**, `Total time: 03:06 min`,
      9 modules, **410 tests unitaires + 159 tests d'intégration, 0 échec** (+10 unitaires pour
      l'upcasting et la v2 du contrat).

      **Ce que cette vérification ne couvre PAS**, et il faut le dire : les tests d'intégration
      montent leur propre Kafka par Testcontainers, donc **aucun n'a publié un `OrderPlaced` v2 à
      travers le sérialiseur Confluent contre le registre réel**. Le schéma est enregistré et jugé
      compatible, et le producteur lit exactement le fichier que le script a publié — mais le
      chemin bout en bout (`POST /orders` → outbox → topic) reste à exercer à la main.
- [x] **P8-T9** `docs/patterns/08-event-sourcing-cqrs.md` : cohérence à terme, lag de projection, quand ne PAS faire d'event sourcing. — 2026-12-26, commit [`c7e981a`](../../../commit/c7e981a17fe0db92b76c59f4a70793d168e12535)
      **Le fil de la fiche : chaque mécanisme de cette phase protège contre un état PLAUSIBLE ET
      FAUX, jamais contre un crash.** C'est ce qui les rend tous contre-intuitifs de la même façon.
      Un crash est bruyant — la pile s'affiche, la transaction est annulée, quelqu'un vient s'en
      plaindre. Un état plausible et faux traverse les tests, s'affiche dans l'interface, est recopié
      dans des rapports, et n'est découvert que par un client qui ne reconnaît pas sa commande. Les
      sept refus de la phase sont donc présentés avec, en face de chacun, l'état faux qu'il empêche.

      **Le lag de projection, et pourquoi `updated_at` est délicat.** La colonne n'est posée que dans
      le `do update`, jamais par une écriture **ignorée** par la garde monotone. L'inverse paraît plus
      simple et il est faux dans un seul sens, le pire : le lag se mesurerait sur un événement jamais
      appliqué, donc il serait **toujours optimiste** — un indicateur de retard qui se trompe en
      annonçant moins de retard qu'il n'y en a est pire qu'absent, puisqu'il sert à décider qu'il n'y
      a rien à faire. La fiche distingue les trois grandeurs qui se ressemblent (`occurred_at` →
      `updated_at`, `recorded_at` → `updated_at`, versions comparées), dont **une seule** sépare « en
      retard » de « à jour sur un agrégat inactif » : les deux autres confondent le retard avec l'âge,
      ce qui rend un tableau de bord de lag trompeur sur un domaine à trafic irrégulier.

      **« Quand ne PAS faire d'event sourcing » commence par un aveu** : `order-service` n'en avait
      pas besoin. Deux événements par commande, aucun besoin de rejeu, et une table `orders` avec un
      `status` répondait déjà à la seule question posée. Le pattern est ici pour être appris, et le
      dire est plus instructif que de fabriquer après coup une justification métier. Le critère de
      décision tient en une question — **sait-on nommer une question à laquelle l'état ne répond pas,
      et que quelqu'un va réellement poser ?** — suivie des six signes qu'il ne faut pas y aller, dont
      le moins visible : **ne pas avoir de chemin de versionnement**. L'event sourcing est confortable
      jusqu'au *premier* changement de forme d'un événement, et à ce moment-là une base qu'on ne sait
      pas faire évoluer se referme comme un piège — on ne peut ni réécrire les faits ni les lire.
      P8-T8 n'était donc pas un raffinement tardif. Trois demi-mesures sont proposées, dont l'outbox
      **déjà en place depuis la phase 5**, qui publie une histoire complète sans rien changer au
      modèle de stockage : de l'event *streaming* sans event *sourcing*.

      *Vérif* : toutes les citations contrôlées contre le code — DDL de `V103__order_events.sql`
      exacte, constantes (`MAX_UPCAST_STEPS` 50, `MAX_AGGREGATES_PER_REBUILD` 10 000,
      `DEFAULT_SNAPSHOT_EVERY` 50) exactes, garde `where order_summary.version < excluded.version`
      exacte, et **chacun des treize tests nommés existe** (`readingNeverTriggersAProjection`,
      `emptyingTheCacheChangesNoAnswer`, `rebuildingAfterAPurgeGivesTheSameState`,
      `theRebuildRepairsAWrongRowAtTheRightVersion`, `anOrphanSummaryDisappears`,
      `untilTheProjectorRunsTheReadSideSeesNothing`, …). Les dix-sept chemins de fichiers cités ont
      été vérifiés un par un, et l'invariant « un seul index UNIQUE » est bien testé sur les **trois**
      tables (`OrderEventStoreIT`, `OrderSummaryIT`, `OrderSnapshotIT`).

      **Les neuf tâches sont faites.** La machinerie était encore branchée sur rien à la clôture de
      cette tâche — c'est P8-T10 qui l'a greffée.

- [x] **P8-T10** Brancher l'écriture : la saga alimente `order_events`, et la lecture devient vraie. — 2026-12-26, commit [`c66f597`](../../../commit/c66f597c2d58bcea599b3a3db2a3fef0ce3ef662)
      **Toute la phase 8 existait sans qu'un seul événement n'y entre.** Append, repli, concurrence
      optimiste, projection, reconstruction, photographies, upcasting : neuf tâches, trois tables,
      et `order_events` restait vide, la saga écrivant dans la table d'état. `GET /orders/{orderId}`
      rendait 404 pour **toutes** les commandes. Cette tâche est la greffe.

      **Un point d'entrée unique**, `OrderEventAppender` : il calcule la séquence, écrit, puis
      reprojette. Ses quatre appelants sont `PlaceOrderService`, les deux chemins d'annulation et
      d'achèvement d'`AdvanceOrderService`, et `SagaTimeoutService`. **Le quatrième est celui qu'on
      oublie** — il ne ressemble pas aux autres (pas de cause, pas de `lock()`, un lot plutôt qu'un
      événement) et rien dans son code ne désigne l'event store. C'est un `grep
      "outbox.write(Topics.ORDER_EVENTS"` qui l'a trouvé, pas une relecture.

      **Ce qui n'a PAS changé, et c'est délibéré** : la table `orders` reste l'état de travail de la
      saga (c'est elle que `lock()` verrouille, elle qui porte lignes et réservations), et l'outbox
      reste le seul chemin de publication. L'histoire s'ajoute à côté et alimente le modèle de
      lecture. Conséquence **visible** : les états intermédiaires de la saga (`PENDING_STOCK`,
      `PENDING_SHIPMENT`) ne sont portés par aucun événement de la commande, donc la projection ne
      les voit pas — une commande en cours de saga s'y lit `PENDING_PAYMENT` jusqu'à son événement
      terminal. Ce n'est pas un retard de projection : ces états ne sont pas des faits de l'agrégat.

      **LE défaut de conception, et ce sont les tests qui l'ont trouvé.** Calculer la séquence par
      « dernière + 1 » paraît évident et comporte deux trous. (1) **Ce n'est pas idempotent** : un
      rejeu ne repropose jamais la même séquence — l'histoire ayant grandi, il en vise une libre —
      donc l'append **réussit** et ajoute une seconde copie du même événement plus loin. Rien
      n'échoue à l'écriture ; c'est le **repli** qui refuse ensuite, pour toujours, sur « un second
      OrderPlaced ». La commande devient illisible *après* avoir été écrite sans erreur. D'où
      `OrderEventStore.contains(aggregateId, eventId)` : la déduplication à l'écriture doit porter
      sur l'**identité** de l'événement, pas sur la place qu'on lui propose. (2) **Une commande sans
      histoire** verrait son événement terminal écrit en séquence 1, et l'histoire dirait qu'elle a
      commencé par s'achever. Les cinq tests de `AdvanceOrderServiceTest` ont échoué exactement
      là-dessus — *« le premier evenement est OrderCompleted, un OrderPlaced etait attendu »* — et ce
      n'était **pas** un artefact de test : la base de développement porte **26 commandes sans
      histoire**, antérieures à ce branchement. Sans le refus, le premier `OrderCompleted` de l'une
      d'elles serait parti en DLT **en se faisant passer pour une panne**. D'où
      `HistoryOutcome.SKIPPED_WITHOUT_HISTORY` : on n'écrit rien, on journalise en WARN, la saga
      continue. Reconstituer l'`OrderPlaced` manquant serait pire — une histoire fabriquée après
      coup est précisément ce qu'un event store existe pour rendre impossible.

      **Deux garde-fous.** `OrderEventAppender` refuse d'écrire **hors transaction**, en
      interrogeant `TransactionSynchronizationManager` et non par
      `@Transactional(propagation = MANDATORY)` : les tests unitaires de ce dépôt construisent les
      services au `new`, donc sans proxy Spring, et cette annotation-là ne serait jamais évaluée —
      elle se présenterait comme vérifiée sans l'être. Et `OrderServiceApplicationTest` assert la
      présence du bean : une configuration ne se compile pas, donc retirer son `@Bean` laisserait le
      contexte démarrer et l'event store se vider de tout événement à venir sans qu'un test ne
      change de couleur.

      *Vérif 1* : `./mvnw clean verify -Pintegration -fae` → **BUILD SUCCESS**,
      `Total time: 02:49 min`, 9 modules, **421 tests unitaires + 161 tests d'intégration, 0 échec**
      (+11 unitaires, +2 d'intégration). `SingleTransactionIT` couvre désormais **quatre** tables :
      l'histoire et la projection sont commitées avec l'état et l'outbox, et annulées avec eux.

      *Vérif 2, bout en bout sur l'infra réelle* : `POST /orders` →
      `{"orderId":"order-1e4dc5ff-…","status":"ACCEPTED","outboxSequence":1}`, puis en base

      ```
      order_events  : 1 | OrderPlaced | e8d73199-… | v2 | 60.00 | MOBILE
      order_summary : PENDING_PAYMENT | version 1 | 120.00 | 1 ligne
      ```

      et `GET /orders/{orderId}` rend **200** avec la projection, là où il rendait 404 pour toute
      commande. Le `channel` et la version **2** d'enveloppe sont ceux de P8-T8, traversés par le
      vrai chemin HTTP ; `60.00` prouve que l'échelle monétaire survit à l'encodage du payload. La
      ligne d'outbox est publiée (`published_at` non nul) : l'histoire ne l'a pas remplacée.

      **Ce que cette vérification ne couvre pas** : le chemin de la saga n'a pas été exercé en vrai,
      les autres services n'étant pas lancés. `OrderCompleted` et `OrderCancelled` en séquence 2 sont
      prouvés par `AdvanceOrderServiceTest.thehistoryGrowsWhenTheAggregateHasOne`, pas par une saga
      réelle de bout en bout.

---

## Phase 9 — Kafka Streams

Objectif : traiter les flux, pas les messages un par un.

- [x] **P9-T1** `analytics-service` : binder Kafka Streams Spring Cloud Stream 5.1.0, topologie minimale. *(2026-12-26)*
      *Vérif* : `./mvnw -pl analytics-service test` → **8 tests, 0 échec**. Service lancé pour de
      vrai contre le broker : `State transition from REBALANCING to RUNNING`, les 3 partitions
      assignées, **LAG 0**, `SerializationException : 0`, `ERROR : 0`. Commit [`5c61c61`](../../../commit/5c61c61).
      **57 événements ont traversé la topologie, de 3 types distincts** — 31 `OrderPlaced`,
      24 `OrderCancelled`, 2 `OrderCompleted`. C'est la vérification qui compte : avec
      `json.value.type` épinglé sur une classe, les 26 derniers seraient partis en erreur en se
      faisant passer pour une panne (CLAUDE.md §5). `DomainEventSerde` réutilise
      `EventTypeRoutingDeserializer`, donc l'aiguillage par en-tête `eventType` des cinq services
      de la saga. Aucun topic interne créé : normal, une topologie sans agrégation ni
      repartition n'en a pas besoin — c'est l'état « avant » de **P9-T7**.

      **Le défaut trouvé en route, et le seul qui méritait de l'être.** Premier garde-fou hors-ligne
      écrit : `setAutoStartup(false)` sur chaque `StreamsBuilderFactoryBean`, via un
      `BeanPostProcessor`. Les tests passaient. **Ils consommaient quand même** : le groupe
      `analytics-service` s'est retrouvé avec des offsets commités en fin de log sur deux partitions
      d'un topic métier. `StreamsBuilderFactoryManager.start()` appelle
      `StreamsBuilderFactoryBean.start()` **directement**, sans jamais lire `isAutoStartup()`
      (`javap -c`). Un garde-fou qui ne garde rien tout en ayant l'air de garder — même famille que
      `LISTENED_STAGES`. Remède : neutraliser le **manager** (`@MockitoBean`), et le prouver au
      broker — groupe supprimé, `mvn test` relancé, `--list` ne montre **aucun** groupe
      `analytics-service`. Consigné en CLAUDE.md §5.

      **Corrigé au passage** : `analytics-service` était le **seul des six** sans
      `server.address: ${SERVER_ADDRESS:127.0.0.1}`. Il n'avait aucun endpoint quand la règle a été
      posée en P4-T7, et un module sans endpoint ne se remarque pas dans une revue. P9-T6 va lui en
      donner, donc la ligne arrive avant les endpoints. Un test la garde désormais.

      **À traiter, pas oublié** : le profil `cloud-stream` de `notification-service` (P1-T7) reste
      épinglé à `json.value.type: com.formation.eda.events.order.OrderPlaced`. Ce profil est un banc
      de comparaison, pas un chemin de production, mais il consomme `shop.order.events.v1` — qui
      porte trois types depuis la phase 6. Il échouerait sur le premier `OrderCancelled`. → **P9-T2**.
      **Traité en P9-T2**, et le fichier cachait pire (voir ci-dessous).
- [x] **P9-T2** KStream → agrégation du chiffre d'affaires par fenêtre glissante de 5 min. *(2026-12-27)*
      *Vérif* : `./mvnw -pl analytics-service test` → **23 tests, 0 échec**. Puis sur le vrai
      broker, 4 commandes fraîches postées en deux devises :

      ```
      EUR [2026-12-27T11:14Z -> 11:19Z]  commandes=3  total=169.90  panier_moyen=56.63
      USD [2026-12-27T11:14Z -> 11:19Z]  commandes=1  total=80.00   panier_moyen=80.00
      ```

      Conforme à l'attendu (60,00×2 + 19,90 + 10,00×3 = 169,90), et **les devises ne se mélangent
      pas**. Chaque événement apparaît dans **5 fenêtres** qui se chevauchent (11:14 à 11:18) :
      c'est le pas d'une minute sur une taille de cinq. 45 fenêtres émises, 2 topics internes créés
      (`-repartition` et `-5m-changelog`) — l'état « après » de **P9-T7**.

      **Choix de fenêtre, puisque « glissante » est ambigu.** Fenêtre **sautante**
      (`TimeWindows.ofSizeAndGrace(5min, 1min).advanceBy(1min)`), pas `SlidingWindows`. Le besoin
      métier — « le CA des 5 dernières minutes, rafraîchi souvent » — est un pas régulier.
      `SlidingWindows` définit au contraire des fenêtres par les ÉCARTS entre records, pour
      répondre à « ces événements sont-ils à moins de 5 minutes l'un de l'autre » : ce sera l'outil
      de **P9-T5**, pas celui d'un indicateur.

      **Ce que le chiffre est, et n'est pas** : le CA **commandé**, pris à `OrderPlaced`. Pas le CA
      réalisé — `OrderCancelled` ne porte aucun montant, le soustraire exigerait une table d'état,
      donc P9-T3/P9-T4.

      **Le défaut le plus coûteux était dans mon propre commentaire.** J'avais écrit que le temps
      d'événement rend le rejeu reproductible. C'est **faux**, et mesuré : rejouer l'historique
      donne **93 records écartés** (`Skipping record for expired window`), avec un écart stream
      time / record allant jusqu'à **5,29 jours**. L'agrégation groupe par devise, donc passe par
      une repartition, où les records sont réécrits dans l'ordre de *traitement* des trois
      partitions sources et non de leurs `occurredAt` ; le stream time, tiré par le plus récent et
      qui ne recule jamais, ferme les fenêtres des plus anciens. Pire que « tout est perdu » : le
      rejeu en garde une **partie**, donc le total reste plausible. Javadoc et commentaire de
      configuration réécrits avec ces chiffres.

      **Et un défaut d'environnement qui concerne toute la phase 9** : ce poste est en Windows
      **ARM64**, et `rocksdbjni` n'embarque qu'un natif x64. Aucun state store par défaut ne se
      charge — `UnsatisfiedLinkError`, puis `SHUTDOWN_CLIENT`, puis `ERROR` — pendant que
      l'actuator répond `UP` et que seul le changelog reste à zéro. Basculé sur
      `InMemoryDslStoreSuppliers`. Consigné en CLAUDE.md §5, avec le piège `MSYS_NO_PATHCONV`
      qui casse `./mvnw`.

      **Observation faite en passant** : les totaux des fenêtres anciennes affichent `10`, `16.5`,
      `610` là où les fraîches donnent `120.00`, `169.90`. Les événements publiés avant le correctif
      d'échelle (`valueToTree` / `stripTrailingZeros`, CLAUDE.md §5) ont réellement perdu leurs
      décimales : **la cicatrice de ce bug est lisible dans l'agrégat**, des mois après.
      Commit [`f437ef8`](../../../commit/f437ef8).

      **Dette de P9-T1 soldée, et deux réglages morts découverts au passage.** Le profil
      `cloud-stream` de `notification-service` était épinglé à `json.value.type: OrderPlaced` —
      le défaut de P6-T6, resté trois phases parce que ce profil est un banc de comparaison que
      personne ne lance. Corrigé vers `EventTypeRoutingDeserializer`. Mais en écrivant le test
      qui garde ce fichier, **il a échoué** : ses deux réglages de binding étaient exactement
      **permutés**, donc tous deux **inertes**.

      ```
      StartOffset       : generique=0  kafka=2     <- etait sous .bindings
      UseNativeDecoding : generique=2  kafka=0     <- etait sous .kafka.bindings
      ```

      `useNativeDecoding` ne vit que sur `ConsumerProperties` (branche `spring.cloud.stream.bindings`)
      et `startOffset` que sur `KafkaConsumerProperties` (branche `spring.cloud.stream.kafka.bindings`),
      vérifié par `javap`. Le binder ignore **en silence** une clé posée dans l'autre branche. Si
      le profil avait tourné, il ne serait pas parti du début du topic **et** le `MessageConverter`
      de Spring Messaging aurait tenté de convertir un payload préfixé par l'octet 0 et l'id du
      schéma — les 5 octets parasites que le commentaire du fichier dit justement vouloir éviter.
      Le test épingle les deux chemins **et** l'absence aux mauvais, sans quoi un rangement bien
      intentionné les redéplacerait sans rien casser de visible.
- [x] **P9-T3** KTable des positions de stock par SKU, repliée depuis `shop.inventory.events.v1`. *(2026-12-27)*
      *Vérif* : `./mvnw -pl analytics-service test` → **38 tests, 0 échec**. Puis sur le broker,
      les 6 SKU de l'historique :

      ```
      SKU-1     net=6  reservations=11 liberations=8 refus=0 dernier_dispo_connu=null
      SKU-3     net=2  reservations=3  liberations=1 refus=0 dernier_dispo_connu=null
      SKU-9     net=0  reservations=0  liberations=0 refus=6 dernier_dispo_connu=0
      SKU-P6T2  net=0  reservations=2  liberations=2 refus=0 dernier_dispo_connu=null
      SKU-P6T3  net=2  reservations=1  liberations=0 refus=0 dernier_dispo_connu=null
      SKU-VIDE  net=0  reservations=0  liberations=0 refus=3 dernier_dispo_connu=0
      ```

      **Le libellé d'origine était faux sur deux points**, et les deux changent la conception.
      `shop.inventory.events.v1` n'est **pas** compacté — `cleanup.policy=delete`, 7 jours,
      vérifié au broker et dans `infra/topics/create-topics.sh:49` ; seul `shop.order.store.v1`
      est compacté dans ce dépôt. Et le « stock courant » n'est pas dérivable de ce topic : ses
      trois événements sont des **deltas** (`StockReserved` dit « 3 ont été réservés », jamais
      « il en reste 3 »), la source de vérité étant la table `stock` de `inventory-service`.

      **D'où `groupByKey().aggregate()` et non `builder.table()`.** Deux raisons, chacune
      suffisante : `table()` suppose un changelog compacté, et surtout il a une sémantique de
      **remplacement** — dernière valeur par clé — qui n'a de sens que pour un état. Appliquée à
      des deltas, elle ne donnerait pas un stock mais la dernière réservation vue. Compacter ce
      topic serait destructeur pour la même raison. L'agrégation, elle, **rend une KTable**,
      matérialisée dans un store dont le changelog est, lui, réellement compacté : KTable et
      compaction sont donc bien au programme, sans toucher au topic source.

      **Aucune repartition, et c'est le contraste avec P9-T2.** Le topic est déjà partitionné par
      SKU, qui est la clé de l'agrégat, donc `groupByKey` suffit. P9-T2 regroupait par devise —
      une clé que le topic ne porte pas — d'où un `map`, un topic de repartition, et le désordre
      d'horodatages qui a fait expirer les fenêtres au rejeu. Mesuré :

      ```
      analytics-service-revenue-revenue-by-currency-5m-changelog  compact,delete   39 records
      analytics-service-revenue-revenue-by-currency-repartition   delete           35 records
      analytics-service-stock-stock-by-sku-changelog              compact           6 records
      0 topic de repartition pour la table de stock
      ```

      Le changelog **fenêtré** sort en `compact,delete` et celui de la KTable en `compact` seul :
      une fenêtre expire, une clé de KTable non. Matière prête pour **P9-T7**.

      **Le net n'est pas borné à zéro, volontairement.** Avec 7 jours de rétention, une libération
      dont la réservation est tombée hors du log arrive seule et fait passer le net sous zéro. Un
      `Math.max(0, …)` rendrait le chiffre crédible en toute circonstance et effacerait le seul
      signal qui dit « cette agrégation a commencé au milieu de l'histoire » : un nombre négatif
      est un aveu lisible, un zéro est un mensonge plausible. Même raisonnement pour
      `lastKnownAvailable`, `null` tant qu'aucun `StockUnavailable` n'a été vu — `0` affirmerait
      une rupture jamais observée. `SKU-9` et `SKU-VIDE` montrent le cas inverse : un `0`
      réellement observé.

      **Le défaut trouvé en chemin, et il était muet.** Déclarer une deuxième fonction crée une
      **seconde instance KafkaStreams**, pas une branche de la première. Avec le seul
      `application-id` global, les deux tombaient dans le même groupe avec des topologies
      différentes : la table de stock fonctionnait, l'agrégation du CA ne recevait plus rien —
      **0 ligne `[CA]`, 0 ERROR, 0 WARN**, service `RUNNING`. Et le symptôme était *partiel* : la
      topologie survivante ne voyait que 3 des 6 SKU, donc un résultat plausible. Corrigé par un
      `application-id` par fonction, gardé par un test qui dérive la liste des fonctions de la
      définition et refuse les doublons — vérifié par sabotage. Consigné en CLAUDE.md §5.
      Commit [`24645af`](../../../commit/24645af).
- [x] **P9-T4** Join stream-table : enrichir les lignes de commande avec la position de stock de leur SKU. *(2026-12-27)*
      *Vérif* : `./mvnw -pl analytics-service test` → **48 tests, 0 échec**. Puis sur le broker,
      **46 lignes** confrontées, 10 SKU :

      ```
      SKU-VIDE x1 pour order-3ae8ecde... -> INSUFFISANT   (dernier_dispo_connu=0,    net_reserve=0)
      SKU-1    x1 pour order-3ae8ecde... -> INCONNU       (dernier_dispo_connu=null, net_reserve=6)
      SKU-2    x2 pour order-e4fd005e... -> SANS_POSITION (dernier_dispo_connu=null, net_reserve=0)
      verdicts : SANS_POSITION 20, INCONNU 21, INSUFFISANT 5
      ```

      **Le join dicte toute la forme, par le co-partitionnement.** La table est clée par SKU, les
      commandes par `orderId` : il faut re-cler le flux. Et comme une commande porte N lignes, le
      re-clage est un `flatMap` — une commande entre, N demandes sortent — d'où le topic de
      repartition que P9-T3 avait justement évité. Les deux topics ont 3 partitions, donc le
      co-partitionnement tient ; sinon Kafka Streams lèverait une `TopologyException` au
      démarrage, l'un des rares défauts bruyants de cette famille.

      **Les deux tâches vivent dans une seule fonction, et ce n'est pas un choix de confort.** Un
      `KTable` appartient au `StreamsBuilder` qui l'a construit et ne se joint que dans sa propre
      topologie ; depuis P9-T3 chaque fonction est une instance `KafkaStreams` distincte. Restait
      soit reconstruire la table ailleurs — agrégation et changelog en double — soit une
      `BiConsumer` à deux entrées, retenue. `getNumberOfInputs()` rend `iconst_2` pour
      `BiConsumer`/`BiFunction`, vérifié par `javap`.

      **Le défaut mesuré, et il a deux étages.** Écrit d'abord avec un `join` interne, puis
      comparé au `leftJoin` sur le même historique :

      ```
      SKU-2      inner= 0  left= 4  perdues=4  <- aucune position
      SKU-4      inner= 0  left= 1  perdues=1  <- aucune position
      SKU-7      inner= 0  left= 2  perdues=2  <- aucune position
      SKU-LIVE   inner= 0  left= 1  perdues=1  <- aucune position
      SKU-9      inner= 6  left= 7  perdues=1  <- A UNE position, et pourtant perdues
      SKU-P6T2   inner= 1  left= 4  perdues=3  <- A UNE position, et pourtant perdues
      TOTAL                        perdues=12   (34 lignes contre 46)
      ```

      Huit pertes sont **structurelles** : un SKU sans aucune position ne produit rien en join
      interne. C'est déjà le mauvais choix, puisqu'un article commandé dont l'inventaire n'a
      jamais rien dit est l'anomalie la plus intéressante du lot. Mais **quatre pertes frappent
      des SKU qui ONT une position** : la ligne a été traitée avant que la table n'atteigne cette
      clé. C'est une **course entre les deux entrées** au rejeu, donc le jeu de lignes perdues
      change d'une exécution à l'autre. Aucun test unitaire ne reproduit cela — seule la
      comparaison des deux comptes sur de vraies données l'attrape.

      **Ce join n'est pas temporellement correct, et ce n'est pas corrigeable ici.** La correction
      passe par un *versioned state store*, et `Stores` n'en offre qu'une forme,
      `persistentVersionedKeyValueStore`, adossée à `RocksDbVersionedKeyValueBytesStoreSupplier`
      — **aucune variante en mémoire**. Sur ce poste ARM64 où RocksDB ne se charge pas, le join
      lit donc toujours la table telle qu'elle est au **traitement**. Observé dans les verdicts :
      des `preuve_agee_de_s` **négatifs** jusqu'à `-160321`, la position étant plus récente que
      la commande qu'elle qualifie. Même défaut de reproductibilité qu'en P9-T2, autre chemin.

      **Et le verdict n'autorise rien.** La décision de réserver appartient à `inventory-service`,
      sous verrou `for update` dans la transaction qui écrit le mouvement. Ce verdict est un
      indicateur de read-side, en retard et partiel : le lire comme un contrôle de disponibilité
      conduirait à survendre, deux commandes concurrentes voyant toutes deux `SUFFISANT`. Le
      javadoc de `StockCheck` le dit à l'endroit où quelqu'un serait tenté de s'en servir.

      *Dette notée* : `OrderLineDemandSerde` est le troisième serde interne de forme identique
      (avec `RevenueSnapshotSerde` et `StockPositionSerde`). La triple répétition appelle un
      `InternalJsonSerde<T>` générique ; laissée telle quelle pour que les trois se lisent pareil.
      Commit [`db21523`](../../../commit/db21523).

      *Correctif de securite, meme tache* : une revue a relevé une **injection de journal** par le
      `sku`. Le champ n'était contraint qu'en longueur — `@NotBlank @Size(max = 64)` à l'entrée,
      `minLength`/`maxLength` dans le schéma, **aucune classe de caractères** — donc un saut de
      ligne traversait le REST, la table `orders`, le topic, et sortait tel quel dans la trace
      avec horodatage, niveau et préfixe forgés. Le classer « hygiène de log » aurait été faux
      ici : la méthode de ce dépôt consiste à **lire les journaux comme preuve** (§6.6), et toute
      la phase 9 a été validée en comptant des lignes `[CA]`, `[STOCK]`, `[STOCK+CMD]`. Une ligne
      forgée ne salit pas la trace, elle fabrique l'évidence.

      Deux couches, et la seconde est la porteuse. À l'entrée, un `@Pattern` étroit, confronté aux
      10 SKU de l'historique avant d'être posé — aucun n'est rejeté. Au **point de rendu**,
      `LogSafe.oneLine()` sur les 7 sites des deux topologies : le nettoyage ne touche pas la
      donnée, qui est juste, seulement son affichage sur une ligne. La validation d'entrée ne
      suffit pas, parce que `LabProducerController` écrit directement dans les topics et que les
      événements déjà écrits ne repasseront jamais par là. Le motif n'a **pas** été porté dans le
      JSON Schema : `json.fail.invalid.schema` vaut `true` des deux côtés, donc un seul record
      historique hors motif partirait en DLT en se faisant passer pour une panne.

      *Vérif* : les 2 tests de contrôle ont d'abord **échoué** contre le code non corrigé, ce qui
      prouve la faille, puis `./mvnw clean verify -Pintegration -fae` → **BUILD SUCCESS, 9
      modules**, 03:10. Commit [`d2bbe87`](../../../commit/d2bbe87).

      *Et une seconde passe sur le correctif lui-meme.* Une revue a releve que
      `\p{Cntrl}` est **ASCII seul** en Java : U+0085, U+2028, U+2029, U+009B et U+202E
      passaient. Concret plutot que theorique, parce que `str.splitlines()` de Python **coupe**
      sur les trois premiers — et c'est avec `splitlines()` qu'a ete analyse chaque journal de
      cette phase, y compris pour produire le « 34 contre 46 » ci-dessus. Le differentiel
      d'analyseur etait donc entre l'assainisseur et **l'outil de mesure du projet**. Elargi en
      `[\p{Cc}\p{Cf}\p{Zl}\p{Zp}]`, et non en liste blanche ASCII qui mutilerait les
      messages francais. Les 2 tests ont d'abord echoue (`expected: "A_B" but was: "A?B"`).
      Commit [`cc57645`](../../../commit/cc57645).
- [x] **P9-T5** Détection d'anomalie : plus de N commandes du même client en 1 min → `FraudSuspected`. *(2026-12-27)*
      *Vérif* : `./mvnw -pl analytics-service test` → **68 tests**. Puis au broker, sur
      l'historique, **6 alertes** pour **2 clients**, relues dans `shop.fraud.events.v1` :

      ```
      cust-lat   n=3 cites=3 depuis 12:11:38.867
      cust-lat2  n=3 cites=3 depuis 12:15:07.098
      cust-lat2  n=4 cites=4 depuis 12:15:07.863
      cust-lat2  n=5 cites=5 depuis 12:15:08.632
      cust-lat2  n=4 cites=4 depuis 12:16:05.344
      cust-lat2  n=3 cites=3 depuis 12:16:06.319
      ```

      **La prédiction portait sur les clients et elle tient** : 2 clients signalés, exactement
      ceux qui dépassent 3 commandes en 60 s. Le reste du résultat est plus instructif que le
      compte.

      **Pourquoi une fenêtre glissante et pas celle de P9-T2.** Une fenêtre sautante découpe le
      temps en tranches fixes pour répondre à « combien sur les 5 dernières minutes » : le
      découpage est arbitraire par rapport aux événements. Une rafale est une question sur les
      **écarts**, et un découpage fixe la manquerait chaque fois qu'elle chevauche deux tranches
      — trois commandes à 11:59:50, 11:59:55 et 12:00:05 sont une rafale évidente que deux
      tranches couperaient en 2 + 1. `SlidingWindows` crée ses fenêtres à partir des records.

      **Première topologie du dépôt qui PRODUIT.** Les trois précédentes finissaient en `peek`.
      Une sortie se déclare par un binding `-out-0` et rien d'autre ne la signale : une
      `Function` dont la sortie n'est pas liée tourne et jette ses records. `DomainEventSerde`
      portait déjà le sérialiseur — son javadoc avait anticipé ce moment.

      **Le point de modélisation : quelle enveloppe pour un fait dérivé de N affaires ?** Les
      trois fabriques d'`EventEnvelope` supposent **une** affaire, or une rafale couvre N
      commandes, N sagas, N `correlationId`. `causedBy` désignerait une cause parmi N — un choix
      arbitraire présenté comme un fait ; `continuing` rattacherait l'alerte à une seule de ces
      affaires. D'où `root()` : l'alerte est un fait nouveau qui ouvre sa propre trace, et le
      lien vers les commandes vit dans `orderIds`, en clair. Vérifié au topic :
      `causationId=None` sur les 4 records.

      **Le défaut mesuré, et c'est le plus instructif de la phase 9.** La tolérance au retard ne
      dégrade pas le résultat : elle décide s'il y en a un. Même code, mêmes données, seule la
      tolérance change :

      | tolérance | records écartés | alertes | compte max |
      |---|---|---|---|
      | 5 min, 1ʳᵉ exécution | 17 | 4 | 4 |
      | 5 min, 2ᵉ exécution | 110 | **0** | — |
      | 720 h | 0 (dans cette topologie) | 6 | **5** |

      Les 5 commandes de `cust-lat2` tiennent en **3,3 secondes**, donc dans une seule fenêtre
      d'une minute — mais à 5 minutes de tolérance aucune fenêtre n'en voyait 5, et à la seconde
      exécution la détection avait **entièrement disparu**, sans une erreur, le flux restant
      `RUNNING`. Le mécanisme est celui de P9-T2 par le même chemin : le re-clage par client
      impose un topic de repartition relu dans l'ordre du **traitement**, donc l'entrelacement
      des partitions suffit à tout emporter. À 720 h, la fenêtre `[12:15:08.632 → …]` porte enfin
      les 5.

      Conséquence de méthode : **un chiffre tiré d'un rejeu ne veut rien dire sans sa
      tolérance**. Et le compromis n'a pas de bonne réponse universelle — une tolérance longue
      rend le rejeu fidèle mais garde les fenêtres ouvertes, donc l'état (en mémoire ici) ne se
      libère pas. D'où `eda.analytics.fraud.grace`, court par défaut et long pour un rejeu, au
      lieu d'une constante.

      À noter aussi, sans rapport avec la tolérance : la fenêtre *avant* est
      `[t + 1 ms, t + 1 ms + taille]`, donc `[12:16:05.344 → …]` exclut la commande de
      `12:16:05.`**`343`** à une milliseconde près. Sémantique, pas défaut.

      **Un faux garde-fou démasqué en chemin.** `SchemaCoherenceTest` promettait « chaque type a
      sa ligne de sujet » mais `knownTypes()` dérivait sa liste de `subjects.properties`
      lui-même : une tautologie. Le schéma ajouté sans ligne de sujet est passé au vert, et le
      défaut est sorti à la **première alerte produite** — moteur Kafka Streams en `ERROR`. Un
      test part désormais des **fichiers** (`Files.list`), et la liste des topics est dérivée de
      `Topics` par réflexion au lieu d'être recopiée. Sabotage de contrôle : en retirant la
      ligne, **seul** le nouveau test échoue, les quatre anciens restent verts.

      **Un agrégat borné, après revue.** « Borné par la fenêtre » était une illusion : rien ne
      limite le nombre de commandes d'un client en une minute, et une fenêtre glissante crée
      jusqu'à deux fenêtres par record, chacune portant sa copie de la liste — l'état est donc
      **quadratique**, sur un store en mémoire. Avant la saturation, le symptôme serait une
      alerte au-delà de `max.request.size` : le producteur lève et le moteur s'arrête, donc le
      détecteur meurt exactement quand il y a le plus à détecter. `CustomerBurst` retient
      désormais 20 identifiants au plus et compte séparément le total ; `orderCount` est ce
      total, jamais la taille de la liste — la confondre ferait passer une rafale de mille
      commandes pour une rafale de vingt, donc sous un filtre de gravité.

      Le `maxItems` correspondant **n'a pas pu entrer dans le schéma** : le registre l'a refusé
      en 409 `MAX_ITEMS_ADDED`, une borne étant une restriction, donc une évolution
      incompatible. Elle attendra un topic `.v2` ; en attendant le producteur se limite et le
      contrat le dit en clair. C'est le principe déjà invoqué en P9-T4 pour refuser un `pattern`
      sur `OrderPlaced`, cette fois imposé par le registre plutôt que choisi.

      *Dette soldée au passage* : les trois serdes internes quasi identiques notés en P9-T4
      deviennent des sous-classes de trois lignes d'`InternalJsonSerde<T>`.
      Commit [`a6d0bc7`](../../../commit/a6d0bc7).
      Correctif de la borne et de la tolerance : [`7df254a`](../../../commit/7df254a).
- [x] **P9-T6** State store + Interactive Queries exposées en REST. *(2026-12-27)*
      Premiers endpoints d'`analytics-service` : `GET /stores/stock`, `GET /stores/stock/{sku}` sur
      la KTable de P9-T3, `GET /stores/bursts/{customerId}` sur le store fenêtré de P9-T5. Un state
      store n'est pas qu'un détail d'implémentation de l'agrégation : il est **interrogeable**, donc
      il répond à une question ponctuelle sans republier l'état, sans base de lecture et sans
      attendre le prochain événement.

      **Ce que le store montre et que le topic ne peut pas montrer.** Pour `cust-lat2`, l'API rend
      **9 fenêtres** là où le topic d'alertes n'en portait que 5 :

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

      La structure d'une fenêtre glissante devient lisible d'un coup d'œil : les fenêtres *arrière*
      montent 1→5, les fenêtres *avant* redescendent 4→1, et seules celles au-dessus du seuil ont
      produit un événement. Les quatre autres n'existent nulle part ailleurs.

      **Trois pièges payés, tous silencieux.** (1) `InteractiveQueryService` choisit son instance
      `KafkaStreams` par le **nom du thread** (`filterByThreadName` = `getName().contains(application.id)`) :
      depuis un thread HTTP aucune ne correspond, `orElse(null)`, et ce n'est qu'un repli interne —
      un balayage des trois instances — qui sauve la requête. Donc deux topologies ne doivent jamais
      nommer un store pareillement. (2) `UnknownStateStoreException` **hérite de**
      `InvalidStateStoreException` : attraper le parent ferait passer un défaut de câblage pour un
      503 temporaire, qui ne passera jamais. Deux handlers, le plus spécifique d'abord. (3) Le
      `@JsonIgnore` posé sur `count()` **pour le changelog** aurait retiré le compte de la réponse
      HTTP — le remède d'un piège devient le défaut d'une autre frontière, d'où `BurstWindowView`.

      *Vérif* : `./mvnw clean verify -Pintegration -fae` → **BUILD SUCCESS**, 9 modules.
      `analytics-service` : **79 tests**, 0 échec. Puis en vrai, service lancé, les trois endpoints
      répondent — 6 positions de stock triées par SKU, `404` sur un SKU absent, `400` sur
      `lookback=PT0S` et `lookback=-PT5M`, liste vide en `200` pour un client sans fenêtre dans
      l'intervalle (un store fenêtré ne distingue pas « inconnu » de « rien fait »), 0 ERROR dans la
      trace. Sabotage sur `ApiWiringTest` : renommer `/stores/stock` → **1 échec sur 2**, le test de
      loopback restant vert. **Non vérifié en vrai** : le 503 « store pas encore interrogeable »,
      qui demande de gagner une course au démarrage ; il n'est couvert que par un test unitaire.

      Commit [`5822db9`](../../../commit/5822db9).
- [x] **P9-T7** Comprendre les topics internes générés (`-changelog`, `-repartition`) et leur coût. *(2026-12-27)*
      Ardoise propre (groupes et topics internes supprimés, état du groupe attendu à `Empty`), puis
      un démarrage : **24 → 30 topics**, six apparus, nommés
      `<application.id>-<nom>-{changelog,repartition}`.

      ```
      analytics-service-fraud-orders-by-customer-1m-changelog
      analytics-service-fraud-orders-by-customer-repartition
      analytics-service-revenue-revenue-by-currency-5m-changelog
      analytics-service-revenue-revenue-by-currency-repartition
      analytics-service-stock-order-lines-by-sku-repartition
      analytics-service-stock-stock-by-sku-changelog
      ```

      **Ils ne vont pas par paires**, et c'est le premier contresens à défaire. Un topic de
      repartition naît d'un **re-clage**, un changelog naît d'un **store** : ce sont deux étapes
      sans rapport. `stock` en est la preuve — son `order-lines-by-sku-repartition` sert le re-clage
      des lignes de commande, son `stock-by-sku-changelog` sauvegarde la KTable, et aucun des deux
      n'implique l'autre. Compter « une paire par topologie » donnerait le bon total ici par
      coïncidence.

      **Les trois régimes de configuration**, mesurés :

      | topic | cleanup.policy | retention.ms | segment.bytes |
      |---|---|---|---|
      | changelog de KTable | `compact` | *(aucune)* | défaut |
      | changelog fenêtré | `compact,delete` | calculée (voir ci-dessous) | défaut |
      | repartition | `delete` | **-1** | **52 428 800** |

      **Le coût caché de la tolérance au retard.** La retention d'un changelog fenêtré est
      *calculée*, et la formule tombe exactement sur la mesure :

      ```
      revenue : 5 min (fenêtre) + 1 min (grace) + 24 h = 86 760 000 ms   mesuré 86 760 000
      fraude  : 2 × 1 min       + 720 h (grace) + 24 h = 2 678 520 000   mesuré 2 678 520 000
      ```

      Les 24 h sont `windowstore.changelog.additional.retention.ms`, dont le défaut `86400000L` est
      vérifié au bytecode. Deux enseignements. Une fenêtre **glissante** compte **2 ×** sa
      `timeDifference`, pas une fois. Et surtout, le `FRAUD_GRACE=PT720H` de P9-T5 — un réglage
      d'application, posé pour rendre un rejeu reproductible — a fait passer la retention de ce
      topic de ~1 jour à **~31 jours** : un réglage applicatif fixe en silence une retention
      **côté broker**, et rien dans la configuration du service ne le dit.

      **Le purge, et pourquoi l'offset de fin ment.** Un topic de repartition a
      `retention.ms=-1` : le broker n'en effacera jamais rien, c'est Kafka Streams qui purge
      lui-même par `deleteRecords` après commit. Résultat mesuré :

      ```
      fraud-orders-by-customer-repartition   début=35  fin=35  ->  0 record présent, 8 712 o sur disque
      stock-order-lines-by-sku-repartition   début=46  fin=46  ->  0 record présent, 11 785 o sur disque
      stock-by-sku-changelog                 début=0   fin=6   ->  6 records,        1 116 o
      ```

      Lire le seul offset de fin (`--time -1`, le défaut) annonce « 35 records » là où il n'en reste
      **aucun** : le purge avance le **début** du log. Et les octets, eux, restent — `deleteRecords`
      ne libère que des **segments entiers**, et le segment actif n'est jamais supprimable. D'où le
      `segment.bytes` à 50 Mo au lieu du 1 Go du broker : des segments plus petits sont ce qui rend
      le purge capable de rendre du disque. Sur un labo le segment ne roule jamais, donc le coût
      disque d'un topic de repartition ne retombe **jamais** à zéro. Corollaire inquiétant : si
      Streams s'arrête, plus personne ne purge, et `retention.ms=-1` dit que le broker ne prendra
      pas le relais.

      **Le coût, en chiffres.** Pour lire 46 923 o d'événements (`shop.order.events.v1` 25 601 o +
      `shop.inventory.events.v1` 21 322 o), les trois topologies ont écrit **40 785 o** de topics
      internes, soit **87 %** du volume source — l'état stocké approche le double du flux d'entrée.
      Et **18 partitions ajoutées** (6 topics × 3) contre 6 partitions lues : sur un vrai cluster
      c'est la partition, pas l'octet, qui coûte — fichiers ouverts, réplication, métadonnées de
      contrôleur. Le facteur de réplication de ces topics vaut **1** ici (broker unique) ; en
      production il se règle par
      `spring.cloud.stream.kafka.streams.binder.configuration.replication.factor`, et chaque
      changelog devient alors aussi cher à écrire que le topic métier qu'il résume.

      *Vérif* : avant **24** topics dont **0** interne, après **30** dont **6**, puis `--describe`
      de chacun pour les configurations ci-dessus, `kafka-get-offsets` aux deux bornes pour le
      purge, et `kafka-log-dirs` pour les octets. Service lancé sans une ligne `ERROR`, les quatre
      topologies ayant produit (39 `[CA]`, 6 `[STOCK]`, 46 `[STOCK+CMD]`, 6 `[FRAUDE]`).
      **Aucun code modifié** : la tâche est une mesure. Un test de cablage sur les noms de topics
      internes a été écarté — il les dériverait de `application.id` et du nom du store, donc
      redirait le code au lieu de le vérifier (la tautologie de `SchemaCoherenceTest`).

      Commit [`d2c9a16`](../../../commit/d2c9a16).
- [x] **P9-T8** `TopologyTestDriver` pour tester la topologie sans broker. *(2026-12-27)*
      Onze tests sur deux topologies, en **0,85 s**, là où chaque vérification de la phase coûtait
      un démarrage réel d'environ cinq minutes, une ardoise à nettoyer, et un résultat dépendant de
      l'entrelacement des partitions. Le driver exécute la **vraie** fonction — celle que le binder
      appelle — en un seul thread et livre les records dans l'ordre.

      **Ce que le driver a corrigé dans ce qu'on croyait savoir.** Au seuil de 3, les cinq
      commandes de `cust-lat2` produisent **6 émissions pour 5 fenêtres** : une fenêtre franchit le
      seuil, émet, puis grandit et émet de nouveau. Le broker en avait montré 5, parce que son
      **cache de records** coalesce une partie des mises à jour. Autrement dit le nombre d'alertes
      observé au broker n'était pas une propriété de la topologie, mais un artefact de cache — et
      rien, au broker, ne permettait de le savoir. Le driver a un cache nul, donc il montre la
      vérité non coalescée.

      **La sémantique de la fenêtre glissante, enfin épinglée.** Cinq commandes en 3,3 s dessinent
      **neuf** fenêtres : les fenêtres *arrière* `[t - taille, t]` montent 1→5, les fenêtres *avant*
      `[t + 1 ms, t + 1 ms + taille]` redescendent 4→1. Un test nomme explicitement l'écart d'une
      milliseconde qui avait fait plafonner le compte à 4 et s'était alors lu comme un défaut.

      **Et la limite des stores non versionnés est désormais figée par un test.** Deux commandes du
      même SKU, à une seconde d'écart d'instant d'événement, reçoivent `SANS_POSITION` puis
      `SUFFISANT` : seul l'ordre de **traitement** les sépare, les stores versionnés étant RocksDB
      uniquement, donc indisponibles ici.

      *Dette de méthode soldée* : la topologie de stock est un `BiConsumer` sans puits, sa seule
      sortie observable est son journal — c'est d'ailleurs en le lisant que le défaut de P9-T4 avait
      été trouvé. Le test entre par la même porte, avec un `ListAppender` Logback, sans toucher au
      code de production.

      *Vérif* : `./mvnw -pl analytics-service test -Dtest='*TopologyTest'` → **11 tests, 0 échec**
      (fraude 6 en 0,649 s, stock 5 en 0,205 s). Sabotage sur la décision de P9-T4 — remettre
      `join` à la place de `leftJoin` → **3 échecs sur 5** côté stock, les 6 tests de fraude restant
      verts dans le même run ; `leftJoin` restauré et vérifié. `./mvnw clean verify -Pintegration
      -fae` → **BUILD SUCCESS**, 9 modules. **Aucun broker démarré de toute la tâche.**

      Commit [`9c80f06`](../../../commit/9c80f06).
- [x] **P9-T9** `docs/patterns/09-kafka-streams.md` : event time vs processing time, grace period, messages en retard. *(2026-12-28)*
      **Le fil de la fiche : il y a trois horloges, et choisir la bonne ne regle pas le
      probleme.** Le temps d'evenement rend une agregation juste sur un flux VIVANT ; il ne
      reconstitue pas le passe. Les trois topologies de la phase l'ont paye par trois chemins
      independants, ce qui est precisement ce qui fait une fiche : P9-T2 par le re-clage (ecart
      stream time / record jusqu'a **5,29 jours**), P9-T5 par la tolerance au retard (meme code,
      memes donnees : 4 alertes, puis **0**, puis 6), P9-T4 par le join stream-table (des ages de
      preuve **negatifs** jusqu'a -160 321 s). Le mecanisme est le meme a chaque fois — le stream
      time avance par le MAXIMUM vu et ne recule jamais, donc un seul record recent fait expirer
      ses voisins anciens.

      **Un detail releve en redigeant, et qui est lui-meme la demonstration** : P9-T2 a consigne
      **83** records ecartes dans le javadoc d'`OccurredAtExtractor` et **93** dans `TASKS.md`,
      pour le meme historique et dans le meme commit. Le compte des rejets n'est donc pas plus
      reproductible que le resultat. La fiche le dit tel quel plutot que de trancher pour un des
      deux chiffres.

      **Ce que la fiche ajoute aux taches, au lieu de les resumer.** Un tableau
      `builder.table()` contre `groupByKey().aggregate()` qui part de la nature du topic (etat ou
      deltas) et non de l'API ; un tableau des deux fenetres de la phase qui oppose « pas
      regulier » et « ecart entre records » ; les neuf fenetres de `cust-lat2` lues par
      Interactive Queries comme illustration de la semantique glissante, y compris la
      milliseconde de la fenetre *avant* ; et les cinq sabotages qui font apparaitre chaque
      defaut, dont le plus economique de la phase — `FRAUD_GRACE=PT5M` sur l'historique complet :
      110 rejets, **0 alerte**, service `RUNNING`, aucune erreur.

      **La conclusion est une regle de methode, pas un resume** : en Kafka Streams le mode
      d'echec normal est le SILENCE. Record ecarte, partition perdue, store qui ne charge pas,
      cle de configuration ignoree — rien ne leve, tout continue, et le resultat reste
      plausible. D'ou la section « comment verifier » qui refuse l'actuator (`UP` avec un moteur
      en `ERROR`), demande les lignes `State transition`, les **deux** bornes d'offset sur un
      topic interne, et le compte des `Skipping record for expired window` avant de croire un
      agregat.

      *Verif* : 413 lignes, 22 Ko, CRLF et UTF-8 sans BOM comme les huit autres fiches. Les
      references de code ont ete verifiees une par une contre le depot — endpoints et parametre
      `lookback` de `StateStoreController`, role reel d'`OfflineStreamsTest` (une base de test
      qui neutralise le `StreamsBuilderFactoryManager`, et non un garde-fou, corrige apres
      lecture du fichier), noms des trois `application-id` par fonction. **Aucun code modifie.**
      Commit [`1d9c6ec`](../../../commit/1d9c6ec).
- [x] **P9-T10** `inventory-service` publie un véritable **événement d'état** du stock
      (`sku`, `available`, `reserved`) sur un nouveau `shop.inventory.state.v1` **compacté**, lu
      par un `builder.table()`. *(2026-12-28)* *(ouverte en P9-T3, second temps du choix fait ce
      jour-là)*

      **Contrat.** `StockStateChanged(envelope, sku, available, reserved)`, agrégat = l'article,
      `available`/`reserved` contraints `>= 0` — zéro est un état normal, le négatif est ce que la
      table refuse (`CHECK stock_reserved_positive`). Deux fabriques : `causedBy` pour un
      mouvement, `snapshot` pour un amorçage, **racine** (une photographie de la base ne prolonge
      aucune affaire). Les trois points d'enregistrement de CLAUDE.md payés ensemble : schéma JSON,
      `EventTypeRegistry`, `schemas/subjects.properties`.

      **Producteur.** `reserve`/`release` passent en `update … returning sku, available, reserved` :
      l'état d'après vient de l'instruction qui modifie, pas d'un calcul refait côté application.
      Chaque mouvement écrit **deux** lignes d'outbox dans la même transaction, le delta et l'état.
      Rien n'est publié sur le chemin `StockUnavailable` : aucun stock n'a bougé. Amorçage par
      `POST /lab/inventory/state/snapshot` (profil `lab`), parce qu'une table ne connaît que les
      clés dont elle a vu passer un record.

      *Vérif broker* — topic `cleanup.policy=compact`, 3 partitions ; sujet
      `shop.inventory.state.v1-StockStateChanged` id=18 ; amorçage `{"published":8}`, 8 lignes
      d'outbox publiées, 8 records sur le topic, `causationId: null` et `correlationId == eventId`
      sur chacun, clé = `sku`. Les 4 topologies en `RUNNING`, `[STOCK-ETAT]` × 8, changelog
      `analytics-service-stock-state-stock-state-by-sku-changelog` créé, `cleanup.policy=compact`
      **tout court** — la règle de P9-T3 vérifiée par son autre cas : une KTable n'expire pas,
      seule une fenêtre a besoin de `compact,delete`.

      *Vérif du remplacement, au broker* — une vraie commande (`POST /orders`, SKU-RARE ×1) à
      travers la saga : `stock` passe de `1/0` à `0/1`, l'outbox porte le couple
      `StockReserved` + `StockStateChanged` sur le même article, et la table rend
      `{"sku":"SKU-RARE","available":0,"reserved":1}` en restant à **8** clés — remplacement, pas
      addition. 12 records sur le topic pour 8 clés : 4 remplacements, que la compaction effacera.

      **La leçon, les deux lectures côte à côte.** Les deux sont incomplètes, et pas de la même
      façon :

      | SKU | `/stores/stock` (deltas, P9-T3) | `/stores/stock-state` (états, P9-T10) |
      |---|---|---|
      | SKU-1 | net=+6 (res 11 / lib 8) | dispo=97 réservé=3 |
      | SKU-2 | **absent** | dispo=98 réservé=2 |
      | SKU-3 | net=+2 (res 3 / lib 1) | dispo=98 réservé=2 |
      | SKU-9 | net=+0, **6 refus** | **absent** (404) |
      | SKU-LIMIT | **absent** | dispo=2 réservé=0 |
      | SKU-RARE | **absent** | dispo=0 réservé=1 |
      | SKU-VIDE | net=+0, 3 refus | dispo=0 réservé=0 |

      Trois faits s'y lisent. (1) **Un net n'est pas un stock** : SKU-1 annonce +6 réservations
      nettes quand la base en porte 3 — la rétention de 7 jours du topic d'événements a mangé les
      mouvements plus anciens, et un repliement de deltas sur un topic `delete` ne peut par
      construction pas rendre un absolu. (2) **Trois articles n'existent que dans l'état** : ils
      n'ont pas bougé depuis que le topic d'événements existe, donc aucun delta ne les mentionne.
      (3) **SKU-9 n'existe que dans les deltas** : 6 refus pour un article absent de la table de
      stock, donc absent du topic d'état — et c'est l'anomalie la plus intéressante du lot, celle
      que la table d'états ne verra jamais.

      *Mesure annexe* — le `peek` d'une KTable matérialisée n'émet qu'au **flush du cache de
      records** : premières lignes `[STOCK-ETAT]` à 22:30:08 pour un moteur `RUNNING` à 22:29:38,
      soit exactement `commit.interval.ms` (30 s). Le store, lui, répondait déjà. Un journal muet
      pendant 30 secondes ne dit donc rien sur la topologie.

      *Vérif* : `./mvnw test -fae` → BUILD SUCCESS, 9 modules. Nouveaux tests : 7 sur
      `StockStateTopologyTest` (remplacement, zéro ≠ absence, clé jamais vue, type étranger,
      pierre tombale), 3 sur l'amorçage, 2 de câblage (destination compactée, type `KTable` lu par
      réflexion sur `getGenericReturnType`), 1 de profil.
      Commit [6c4b697].

---

## Phase 10 — Stratégie de test

Objectif : tester de l'asynchrone sans `Thread.sleep`.

- [x] **P10-T1** Tests unitaires de domaine sans Kafka (agrégat, décisions de saga). *(2026-12-29)*

      **Ce que couvrait déjà le dépôt**, et qu'il était inutile de refaire : `OrderTest` (11 tests)
      replie l'agrégat sur son histoire — trou de séquence, histoire ne commençant pas par
      `OrderPlaced`, événement après un état terminal, type inconnu ; `AdvanceOrderServiceTest`
      (22 tests) exerce les transitions de la saga ; `AuthorizationPolicyTest` la règle
      d'autorisation. Les décisions de saga **de haut niveau** étaient donc testées.

      **Ce qui ne l'était pas : les primitives dont ces décisions dépendent.** Six types de domaine
      portaient des invariants sans aucun test, et chacun est une frontière après laquelle plus rien
      ne vérifie :

      | Classe | Tests | Ce qui n'était pas gardé |
      |---|---|---|
      | `OrderStatus` | 6 | `rank()` rend `ordinal()` : l'ordre de déclaration **est** le chemin nominal |
      | `OrderEventRecord` | 8 | les 6 gardes de la ligne d'event store, dont `sequence >= 1` |
      | `PaymentDecision` | 5 | les deux états exclusifs : refus sans motif, autorisation **avec** motif |
      | `Reservation` | 6 | `isReserved` / `isCancelled` ne doivent confondre aucun des 4 statuts |
      | `OrderLineSnapshot` | 4 | quantité `> 0`, SKU non blanc — la liste attendue de la projection |
      | `Shipment` | 7 | la dérivation déterministe : rejouer redonne la **même** expédition |

      **Le défaut trouvé, et prouvé par un test qui échoue d'abord.** `Shipment.trackingNumberFor`
      appelait `toUpperCase()` **sans locale**. Sous locale turque, mesuré :
      `trackingNumberFor("order-id-42")` rend `TRK-İD-42` (I point, U+0130) au lieu de `TRK-ID-42`
      — donc deux instances du service tournant avec des locales différentes dérivent deux numéros
      de suivi **différents pour la même commande**, alors que la dérivation existe précisément pour
      être stable. Latent tant que les identifiants sont hexadécimaux (aucun `i`) : il attend le
      premier qui en porte un. Corrigé en `toUpperCase(Locale.ROOT)`.

      Le `grep` du site recopié a trouvé le second, plus grave : `LabTransactionController` dérivait
      son **préfixe transactionnel** par `ending.name().toLowerCase()`, et `COMMIT` porte un `I` —
      en turc le préfixe devient `lab-commıt-`, soit un autre `transactional.id`. Or celui-ci doit
      être **stable d'un redémarrage à l'autre**, sinon la transaction laissée ouverte par
      l'incarnation précédente n'est close qu'au bout de `transactional.id.expiration.ms`, **7 jours**
      par défaut. Une locale ne doit pas pouvoir décider de cela. Corrigé de même.

      *Vérif* : `./mvnw test -fae` → BUILD SUCCESS, 9 modules, **36 tests de domaine ajoutés**
      (6 + 8 + 5 + 6 + 4 + 7), tous hors Kafka, hors Spring et hors base — aucun contexte monté,
      aucun conteneur.

      ```
      OrderStatusTest        Tests run: 6, Failures: 0, Errors: 0
      OrderEventRecordTest   Tests run: 8, Failures: 0, Errors: 0
      PaymentDecisionTest    Tests run: 5, Failures: 0, Errors: 0
      ReservationTest        Tests run: 6, Failures: 0, Errors: 0
      OrderLineSnapshotTest  Tests run: 4, Failures: 0, Errors: 0
      ShipmentTest           Tests run: 7, Failures: 0, Errors: 0
      ```

      **Un piège de méthode évité en chemin** : la première version du test « deux états de même
      rang » asserait `status.rank()).isEqualTo(status.rank())` — une tautologie, verte quoi qu'il
      arrive, exactement le défaut de la constante `LISTENED_STAGES` de la phase 7. Réécrite en
      « les rangs du chemin nominal n'ont aucun doublon ». De même, l'ordre des constantes est
      épinglé **à la main** (`containsExactly`) et non dérivé d'`ordinal()`, sans quoi le test
      tirerait sa référence de ce qu'il contrôle.
      Commit [57caf71].
- [x] **P10-T2** `@EmbeddedKafka` pour les tests producer/consumer rapides. *(2026-12-29)*

      **Ce qui existait déjà** : quatre classes à broker embarqué — `RetryChainTest`,
      `DltReplayTest`, `KafkaTransactionTest`, `OutboxPublisherIT` — toutes en `@SpringBootTest`,
      donc chacune avec son contexte d'application complet. Elles couvrent la chaîne de retry, le
      rejeu DLT, les transactions et l'outbox.

      **Ce qui manquait : le chemin producteur → broker → consumer lui-même.** Les serdes du
      contrat n'étaient éprouvés qu'**en mémoire** — sérialiser puis désérialiser dans le même
      processus (`EventJsonSchemaSerdeTest`, `EventTypeRoutingDeserializerTest`). Trois propriétés
      n'existent pourtant qu'au passage d'un broker, et n'étaient vérifiées qu'à la main sur le
      broker du poste : le **choix de la partition** à partir de la clé, la **survie des en-têtes**,
      et le fait qu'un **second groupe** relise ce qu'un premier a déjà lu.

      `common-kafka` gagne donc `spring-boot-starter-kafka-test` (portée test) et
      `EmbeddedRoundTripTest`, **7 tests** :

      | Test | Ce qu'il établit |
      |---|---|
      | aller-retour | l'événement ressort `isEqualTo` l'original, enveloppe comprise |
      | en-têtes | `eventId`, `eventType`, `correlationId` survivent au broker |
      | clé → partition | les 5 envois d'une même clé tombent sur `murmur2(clé) % 3` |
      | deux clés | deux clés différentes tombent sur des partitions différentes |
      | deux types | `PaymentAuthorized` et `PaymentDeclined` sur le même topic, chacun dans sa classe |
      | sans en-tête | repli sur `envelope.eventType`, en-tête réellement absent cette fois |
      | second groupe | les offsets sont par groupe — d'où la clé composite de `processed_event` |

      **`@EmbeddedKafka` SANS `@SpringBootTest`, et c'est là qu'est le « rapide ».** L'annotation est
      traitée par `EmbeddedKafkaCondition`, qui est une `ExecutionCondition` **et** un
      `ParameterResolver` JUnit 5 (vérifié par `javap`) : sur une classe de test ordinaire, elle
      démarre le broker et l'injecte en paramètre, sans aucun contexte d'application. Mesure sur le
      même build :

      ```
      DltReplayTest          17,97 s  18 tests  (@SpringBootTest)   ~1,00 s / test
      RetryChainTest          9,09 s   5 tests  (@SpringBootTest)   ~1,82 s / test
      KafkaTransactionTest    7,04 s   3 tests  (@SpringBootTest)   ~2,35 s / test
      EmbeddedRoundTripTest   4,64 s   7 tests  (sans contexte)     ~0,66 s / test
      ```

      À lire avec sa limite : le coût fixe est le **broker**, pas le contexte, et une classe qui
      amortit sur 18 tests s'en sort mieux qu'une qui en porte 3. Le contexte Spring ne se paie
      qu'une fois par jeu de propriétés distinct — mais chaque jeu distinct crée un contexte **et
      un broker** de plus.

      **Le défaut payé en écrivant ce test** : `@EmbeddedKafka` posé sur la classe démarre **un
      seul** broker pour toute la classe, et **rien n'efface les topics entre deux tests**. Une
      méthode d'assistance qui lisait « LE record » du topic lisait en fait ceux de ses
      prédécesseurs — `Expected size: 1 but was: 4`. Remède retenu : filtrer par **clé** dans la
      sonde, chaque test ayant la sienne. Un topic par test serait l'autre réponse, plus propre mais
      plus lente. C'est exactement le prix du broker partagé, c'est-à-dire de sa rapidité.

      *Vérif* : `./mvnw test -fae` → BUILD SUCCESS, 9 modules, **574 tests** en 77,6 s de surefire.
      `EmbeddedRoundTripTest` : `Tests run: 7, Failures: 0, Errors: 0`.
      Commit [a88ee49].
- [x] **P10-T3** Testcontainers 2.0.5 : broker + Schema Registry + Postgres, profil `integration`. *(2026-12-29)*

      **Ce qui existait déjà, et ce qui manquait.** Dix-sept classes `*IT` utilisaient déjà
      Testcontainers — mais **uniquement pour Postgres**. Le broker y était toujours
      `@EmbeddedKafka`, et le Schema Registry toujours `mock://`. Donc, après neuf phases, aucun
      test du dépôt n'avait jamais parlé à un **vrai** Schema Registry ni à l'image
      `apache/kafka:4.4.0`. Un registre simulé est une autre implémentation : il ne parle pas HTTP,
      ne rend pas les codes d'erreur que le service recevra, et n'applique pas la compatibilité de
      la même façon.

      **Le socle** : `IntegrationStack`, trois conteneurs démarrés une fois pour toute la JVM de
      test (*singleton container pattern*, et non `@Testcontainers`, qui les arrêterait à chaque
      classe) — `apache/kafka:4.4.0`, `confluentinc/cp-schema-registry:8.4.1`, `postgres:18-alpine`,
      les images du compose, reliés par un `Network` partagé.

      **`RealRegistryContractIT`**, 5 tests : le registre réel accepte les schémas **écrits à la
      main** sous les sujets de `subjects.properties` et leur donne un id ; l'identifiant inscrit
      dans le message — les quatre octets après le `0x00` — est bien **celui du registre** ; aller-
      retour complet par le sérialiseur et le désérialiseur de production ; la compatibilité
      **BACKWARD** est réellement appliquée, en HTTP ; un type non enregistré échoue à la
      **publication**, pas à la lecture.

      **`SharedMigrationsIT`**, 5 tests : les migrations partagées, qui vivent dans le jar de
      `common-kafka` et sont appliquées par **cinq** services, testées depuis le module qui les
      écrit — jusqu'ici une régression s'y serait découverte ailleurs, dans un service qui ne
      l'avait pas causée. Clé primaire composite de `processed_event`, `source_topic` hors de la
      clé, une seule unicité arbitre sur `outbox`, et la version du serveur.

      **Quatre défauts payés en écrivant cette tâche**, tous consignés en CLAUDE.md §5 :

      | Symptôme | Cause |
      |---|---|
      | `Invalid schema type JSON` à la **relecture** seulement | les constructeurs courts de `CachedSchemaRegistryClient` n'enregistrent que le provider **Avro** |
      | `testCompatibility` rend **true** sur un champ obligatoire ajouté | **mesure fausse, corrigée en P10-T6** : la mutation n'avait pas trouvé sa cible, donc le schéma était intact. Un champ obligatoire ajouté **est** refusé ; un changement de **type** aussi |
      | `Unsupported Database: PostgreSQL 18.7` | `flyway-core` ne connaît aucune base depuis Flyway 10 → `flyway-database-postgresql` |
      | le registre ne joint pas le broker | `getBootstrapServers()` rend une adresse de l'**hôte** → `withListener("kafka:19092")` + alias réseau |

      Le deuxième est le plus instructif, et il l'est devenu doublement : une mutation de schéma par
      `String.replace` dont l'ancre ne correspond pas rend le schéma v1 **inchangé**, que le registre
      accepte comme un doublon — d'où un `isNotEqualTo` sur le texte d'origine **avant**
      d'enregistrer. **Et c'est de ce défaut que venait la mesure elle-même** : remesuré en P10-T6,
      un champ obligatoire ajouté est bel et bien **refusé**
      (`REQUIRED_PROPERTY_ADDED_TO_UNOPEN_CONTENT_MODEL`). La conclusion consignée ici portait sur le
      schéma intact. Corrigé en P10-T6, CLAUDE.md §5 compris.

      *Vérif* : `./mvnw verify -Pintegration -fae` → **BUILD SUCCESS**, 9 modules, 3 min 07.
      **171 tests d'intégration** en 19 classes (dont les 10 nouvelles), 574 tests unitaires,
      0 échec.
      Commit [5783cbf].
      *Vérif* : `./mvnw verify -Pintegration`.
- [x] **P10-T4** Awaitility partout, zéro `Thread.sleep` dans les tests. *(2026-12-29)*

      **L'état des lieux était meilleur que prévu, et le problème ailleurs.** Awaitility était déjà
      utilisé dans 4 classes (13 sites), et il ne restait que **deux** `Thread.sleep` dans tout le
      dépôt. Mais aucun des deux n'était une attente : les deux **tenaient un verrou de base**
      pendant 600 ms, « le temps que l'autre transaction arrive ». Les remplacer par un `await()`
      autour de l'assertion aurait été faux — ce n'est pas l'assertion qui attendait.

      **Ce que ces deux sleeps cachaient vraiment.**

      | Test | Ce que le sleep faisait | Le défaut |
      |---|---|---|
      | `JdbcInventoryLedgerIT` | garde le verrou 600 ms | la prémisse « la seconde a attendu » n'était **jamais vérifiée** |
      | `JdbcOrderSagaStoreIT` | garde le verrou 600 ms | la prémisse était vérifiée **à la montre** (`attente > holdMillis / 2`) |

      Le premier est le plus grave, et il a été **mesuré** plutôt que supposé : en reconstituant
      l'ancienne forme et en faisant arriver la seconde transaction **après** le commit du premier,
      la classe sort à **16 tests verts** — la seconde lisait zéro pour une tout autre raison, et
      l'assertion finale restait vraie. Le test passait sans rien prouver. Le second défaut est le
      symétrique : un seuil en millisecondes échoue sur une propriété parfaitement respectée dès
      que la machine est chargée, et l'allonger ne fait que rendre l'échec plus rare.

      **Aucune durée ne peut établir ce que ces tests veulent établir** : une durée mesure la
      machine, pas le verrou. Postgres, lui, publie le fait — un backend bloqué porte
      `wait_event_type = 'Lock'` dans `pg_stat_activity`. Les deux tests attendent donc ce fait
      (`await().until(() -> backendsBlockedOnALock() >= 1)`), puis **l'assertent**.

      *Vérif du remède par sabotage* : seconde transaction qui ne prend plus le verrou →
      `ConditionTimeoutException` après 10 s, là où le sleep passait au vert.

      **`NoSleepInTestsTest`**, 2 tests, pour que la forme ne revienne pas : la liste des fichiers
      vient du **système de fichiers** (`*/src/test/java` de chaque module), jamais d'une liste
      tenue à la main — un module ajouté demain est couvert sans une ligne de plus. Trois détails
      qui font la différence entre un garde-fou et une tautologie :

      - un **plancher** de fichiers explorés (60), sans quoi un chemin faux rendrait le test vert —
        le défaut exact de `LISTENED_STAGES` et de `SchemaCoherenceTest` ;
      - le motif interdit est **construit** (`"Thread" + ".sleep("`), donc le garde-fou se couvre
        lui-même au lieu de devoir s'exclure ;
      - les **commentaires sont retirés** avant analyse. La première version a signalé… le
        commentaire qui explique pourquoi les sleeps ont été retirés. Un contrôle qui interdit
        d'écrire *au sujet* de ce qu'il interdit se contourne en ne documentant plus rien.

      *Vérif du garde-fou par sabotage* : un `Thread.sleep(600)` planté dans un fichier de test de
      `shipping-service` → échec nommant le fichier ; retiré → vert.

      *Vérif* : `./mvnw verify -Pintegration -fae` → **BUILD SUCCESS**, 9 modules, 3 min 24,
      **576 tests unitaires** et **171 tests d'intégration**, 0 échec.
      Commit [cc2dcec].
      *Vérif* : `Select-String -Pattern "Thread.sleep" -Path **/src/test/**` → aucun résultat.
- [x] **P10-T5** Test de saga de bout en bout : chemin heureux + chemin de compensation. *(2026-12-29)*

      **Ce que la saga entière n'avait jamais eu.** Chaque service avait ses tests, d'intégration
      compris. La saga complète, elle, n'avait jamais été exercée autrement qu'**à la main** —
      lancer les services, publier, lire les topics (phases 6 à 9). Ce qui ne se vérifie qu'ici
      tient en une phrase : **personne n'orchestre**. Aucun des quatre services ne connaît les
      autres, aucun ne sait qu'une saga existe, et pourtant une commande les traverse et atteint un
      état terminal — ou revient en arrière.

      **Nouveau module `saga-e2e`** : test uniquement, aucun artefact déployable, personne n'en
      dépend. Le scénario entre par **HTTP** (`POST /orders`, comme un vrai client) et se vérifie
      dans les **quatre bases**, jamais en lisant les topics : ce qui compte pour un client n'est
      pas qu'un événement soit passé, mais que chaque service ait changé d'état.

      | Chemin | Ce qui est établi |
      |---|---|
      | nominal | paiement autorisé → stock réservé → expédition créée → commande `COMPLETED`, stock réellement décrémenté, aucune ligne d'outbox en quarantaine |
      | compensation | stock en rupture après un paiement **déjà autorisé** → `UNAVAILABLE`, commande `CANCELLED`, paiement **remboursé**, et aucune expédition créée |

      La compensation est le cœur de la tâche : le paiement était **commité, chez un autre service,
      dans une autre base**. Aucun rollback ne peut l'atteindre — il faut une opération **inverse**,
      déclenchée par l'événement d'annulation. C'est tout le pattern, et il n'avait jamais été
      prouvé de bout en bout.

      **Trois défauts payés, dont deux qui faussaient le test sans le faire échouer** (CLAUDE.md §5) :

      - **Quatre services dans une JVM ne sont pas quatre services.** Première version écrite : les
        quatre contextes Spring dans la JVM du test. Les quatre `application.yml` sont au **même
        chemin de classpath**, donc un seul est visible — les quatre ont lu celui d'`order-service`,
        et ses migrations sont parties dans la base **payments**. Seul symptôme : un
        `Port 8091 is already in use` sur le quatrième démarrage. D'où **quatre processus**
        (`java -jar <service>-exec.jar`), et le `classifier=exec` sur le plugin Boot — sans lui, le
        jar repackagé remplace l'artefact principal et un module qui en dépend compile contre un jar
        dont aucune classe n'est sur le classpath.
      - **`SpringApplicationBuilder.properties()` pose des propriétés PAR DÉFAUT**, donc les `yml`
        les écrasent : les services ont parlé au **Postgres et au Kafka du poste** au lieu des
        conteneurs. Résultats justes pour de mauvaises raisons, et topics de développement pollués.
        Les **arguments** sont la source de plus haute précédence.
      - **`cust-e2e-ko`** : `-ko` est le marqueur de carte refusée d'`AuthorizationPolicy`. Le test
        de compensation **par rupture de stock** voyait donc bien une commande annulée — par
        l'**autre** chemin de compensation. Deux chemins, un seul symptôme observable ; c'est
        l'assertion sur le statut de `reservation` (`UNAVAILABLE` contre `CANCELLED`) qui les
        sépare.

      *Vérif de non-vacuité, par sabotage* : la même saga **sans payment-service** →
      `ConditionTimeoutException` après 60 s sur le chemin nominal. Le test exige bien les quatre
      services.

      *Vérif* : `./mvnw verify -Pintegration -fae` → **BUILD SUCCESS**, 10 modules, 3 min 56.
      `SagaEndToEndIT` : 2 tests, 33,8 s (quatre JVM démarrées comprises). Total **576 tests
      unitaires** et **173 tests d'intégration**, 0 échec.
      Commit [c7d06f1].
- [x] **P10-T6** Tests de compatibilité de schéma dans la CI (rejet d'un changement cassant). *(2026-12-29)*

      **Compatible avec quoi ?** P10-T3 avait déjà établi que le registre *sait* refuser un schéma
      cassant : il enregistre une v1, la mute en mémoire, constate le refus. C'est une propriété du
      **registre** — et elle ne protégeait le dépôt d'aucune ligne. Éditer `OrderPlaced.json` pour
      faire passer `currency` de `string` à `number` laissait **tout le build au vert**. Un schéma
      comparé à lui-même ne dit rien, et une copie figée des schémas dans les ressources de test
      serait une déclaration parallèle de plus. La seule référence que le dépôt ne peut pas
      contredire par oubli est l'**historique git** : `SchemaEvolutionIT` enregistre le fichier tel
      qu'il était au point de base (`git merge-base HEAD main`, ou `-Deda.schema.baseline=<ref>`)
      sous un sujet jetable en BACKWARD, et soumet le fichier de la copie de travail.

      | Test | Ce qu'il établit |
      |---|---|
      | les douze schémas acceptés par le registre réel | avant cette tâche, **un seul** des douze y était soumis — un `$ref` pendant part en 422 qui désigne le payload, pas la référence (payé en P9-T5) |
      | aucun schéma ne rompt sa version du point de base | **10 comparés**, 2 sans prédécesseur (`FraudSuspected`, `StockStateChanged`, nés après `main`) |
      | un champ obligatoire ajouté est refusé | `REQUIRED_PROPERTY_ADDED_TO_UNOPEN_CONTENT_MODEL`, la règle nommée par le registre |
      | un schéma **inchangé** est jugé compatible | le mode de panne de tout test de ce genre, épinglé pour qu'il ne se reproduise pas |

      **Un fait documenté de ce dépôt était faux, et sa cause était écrite dans la même puce.**
      CLAUDE.md §5 affirmait, « mesure à l'appui », qu'ajouter un champ `required` est jugé
      **compatible** par `cp-schema-registry:8.4.1`. Remesure ici, verbose à l'appui :
      `testCompatibility` rend **false**. La mesure d'origine portait sur une mutation par
      `String.replace` qui **n'avait pas trouvé sa cible** — donc sur le schéma intact, que le
      registre juge compatible et ré-enregistre sans créer de version (`getAllVersions` reste `[1]`,
      mesuré). Autrement dit, le défaut que la puce décrivait *comme corollaire* était la cause de
      son propre contre-exemple. Vérifié aussi que le refus ne tient pas à
      `additionalProperties: false` : le même schéma ouvert est refusé pareillement. Corrigé, et le
      commentaire de `RealRegistryContractIT` qui reprenait l'affirmation avec lui.

      **Premier sabotage : le garde-fou neuf est resté vert sur le défaut exact qu'il vise.**
      `currency` passé à `number` sur le disque → `./mvnw -pl common-kafka verify` → **4 tests
      verts**. `SchemaCatalog` lit le **classpath**, donc `target/classes` ou, le module n'ayant pas
      été reconstruit, le **jar installé** : le test comparait une version saine de `common-events` à
      elle-même. Le symptôme ne dépend pas du code mais de l'**ordre de build** — en
      `verify -Pintegration` complet il aurait mordu. Les deux côtés d'une comparaison doivent venir
      de la même source : `git show` d'un côté, `Files.readString` de l'autre, jamais le build.

      *Vérif par sabotage, après correction* : même édition → **échec**, nommant le schéma, le point
      de base, les 10 comparés et les 2 sans prédécesseur. Fichier restauré, `git diff` vide.

      **« Dans la CI »** : le dépôt n'a pas de remote GitHub, donc `.github/workflows/schema-compatibility.yml`
      **n'a jamais été exécuté par un runner** — c'est dit dans le fichier. Ce qui est vérifié est la
      **commande** qu'il lance, à l'identique, avec un point de base explicite :
      `./mvnw -B -pl common-kafka -am verify -Pintegration -Dit.test=SchemaEvolutionIT -Dtest=SchemaCoherenceTest -Deda.schema.baseline=main`
      → **BUILD SUCCESS**, 5 + 4 tests, **20,5 s**. Le workflow prend `origin/${{ github.base_ref }}`
      et `fetch-depth: 0`, sans quoi le point de base n'existe pas dans un clone superficiel — et le
      test échoue alors franchement plutôt que de passer à vide.

      *Vérif* : `./mvnw verify -Pintegration -fae` → **BUILD SUCCESS**, 10 modules, 3 min 45,
      **576 tests unitaires** et **177 tests d'intégration** (173 + 4), 0 échec.
      Commit [34a0c4c].
- [x] **P10-T7** `docs/patterns/10-tester-asynchrone.md`. *(2026-12-29)*

      **Le fil de la fiche : un test asynchrone a TROIS états.** Il passe, il échoue, ou **il passe
      sans rien prouver** — et le troisième ne se distingue du premier par aucun signe : même sortie,
      même durée, même couleur. Ce n'est pas un défaut de rigueur, c'est structurel : vérifier une
      propriété asynchrone demande de savoir **quand** regarder, **où** regarder et **à quoi**
      comparer, et aucune des trois n'est donnée. Rater la première donne une attente par durée, la
      deuxième une sonde qui tronque ou qui lit l'artefact d'avant, la troisième une tautologie.
      Les trois sont vertes.

      **Ce que la fiche ajoute aux tâches plutôt que de les résumer** : un tableau des cinq niveaux
      de test avec, pour chacun, la propriété qui **n'existe qu'à ce niveau** et son coût mesuré
      (0,66 s/test sans contexte, 33,8 s pour deux tests à quatre JVM) ; un tableau des cinq
      garde-fous tautologiques du dépôt — `LISTENED_STAGES`, `SchemaCoherenceTest`,
      `setAutoStartup(false)`, `rank()==rank()`, et la première version de `SchemaEvolutionIT` — en
      regard de ce que chacun **comparait réellement** ; et la table inverse, « ce qu'on veut
      garder → la source qui ne se déclare pas » (registre des conteneurs, `Files.list`, système de
      fichiers, historique git, les quatre bases).

      **Et une section que les tâches ne pouvaient pas contenir : « une mesure fausse vaut moins
      qu'aucune mesure ».** La correction de P10-T6 n'est pas un détail d'une tâche, c'est la limite
      de la méthode de tout le dépôt — qui écrit « mesuré » plutôt que « sans doute ». Une mutation
      par `String.replace` dont l'ancre rate sa cible produit une mesure sur la chose **non
      modifiée**, et le résultat surprenant tient alors lieu d'intérêt. D'où la règle, consignée
      aussi dans la fiche : une affirmation « mesure à l'appui » n'est une mesure que si la chose
      mesurée a eu lieu.

      **Deux corrections de l'historique du suivi, faites avec la fiche.** L'entrée de P10-T3
      consignait la mesure fausse corrigée en P10-T6 ; elle porte désormais le démenti plutôt que
      d'être réécrite. Et le **tableau de bord** en tête de ce fichier avait cessé d'être tenu après
      la phase 6 : il annonçait 0 tâche faite pour les phases 7 à 10 et un total de 105 tâches, là
      où les cases du fichier en comptent **108**, dont 86 cochées. Un tableau de bord dérivé à la
      main de la liste qu'il résume est exactement la déclaration parallèle que la fiche décrit —
      recompté depuis les cases elles-mêmes.

      *Vérif* : les sept sabotages de la phase sont rassemblés dans la fiche avec leur **résultat**,
      pas leur intention — dont les deux les plus instructifs, qui sont des **réussites du
      sabotage** : l'ancienne forme du test de verrou → 16 tests verts, et le garde-fou de schéma
      lisant le classpath → 4 tests verts sur le défaut exact qu'il visait.
      `./mvnw verify -Pintegration -fae` → **BUILD SUCCESS**, 10 modules, 3 min 45, 576 tests
      unitaires et 177 d'intégration.
      Commit [1f86b6a].

---

**Phase 10 terminée.** Sept tâches, de l'unitaire de domaine au test de saga à quatre processus,
plus deux garde-fous de forme (`NoSleepInTestsTest`, `SchemaEvolutionIT`) et un workflow de CI. Le
dépôt passe de 574 à **576 tests unitaires** et de 0 à **177 tests d'intégration** en profil
`integration`, dont les **quatre** premiers qui parlent à un vrai Schema Registry.

---

## Phase 11 — Observabilité & exploitation

Objectif : savoir ce qui se passe quand ça ne marche pas.

- [x] **P11-T1** Actuator + métriques Micrometer Kafka exposées en Prometheus. *(2026-12-29)*

      **Ce qui existait, et ce que personne n'avait vérifié.** Les six services exposaient déjà
      `health,info,metrics` depuis la phase 0. Ce qui manquait n'était pas l'actuator mais le
      **point de collecte** : pas de `micrometer-registry-prometheus`, donc pas de
      `/actuator/prometheus`. Déclaré dans `common-kafka`, dont les six services sont les seuls
      consommateurs — six déclarations identiques dans six poms divergeraient, comme ont divergé les
      deux scripts de création de topics.

      **Le vrai contenu de la tâche était ailleurs : la moitié de l'instrumentation manquait, et le
      tableau de bord n'était pas vide pour autant.** Mesure sur `order-service`, après cinq
      publications **réelles** :

      ```
      spring_kafka_template_seconds_count{name="outboxKafkaTemplate"}   5
      familles kafka_consumer_*                                       103
      familles kafka_producer_*                                         0
      ```

      `KafkaMetricsAutoConfiguration` expose un `DefaultKafkaProducerFactoryCustomizer`, et
      `KafkaAutoConfiguration` ne l'applique qu'à **sa propre** fabrique. Or ce dépôt en construit
      deux à la main — celle de l'outbox (horloges courtes, P5-T3) et celle de la DLT brute
      (sérialiseurs différents, P4-T6). Le chemin d'écriture par lequel passe **chaque événement
      métier** n'avait donc ni taux d'erreur, ni latence de requête, ni octets envoyés. Ce qui rend
      la lacune difficile à voir n'est pas son silence mais sa **compagnie** : les timers de
      `KafkaTemplate` et les 103 familles côté consumer, eux, étaient bien là.

      Après correction, même service, même scénario : **83 familles `kafka_producer_*`**, étiquetées
      `client_id="order-service-outbox-1"`.

      | Service mesuré | Avant | Après |
      |---|---|---|
      | `order-service` | 185 familles, 0 producteur | **270 familles**, 83 producteur |
      | `analytics-service` | pas de point de collecte | **426 familles**, dont **126 `kafka_stream_*`** |

      **Deux pièges de méthode, tous deux payés en mesurant** (CLAUDE.md §5) :

      - **un producteur n'existe pas avant son premier envoi.** La première mesure a donné zéro
        famille `kafka_producer_*` sur un service fraîchement démarré — ce qui était vrai, et ne
        disait rien du câblage. `producerAdded` n'est appelé qu'à la **création** du producteur, que
        la fabrique fait paresseusement. Il a fallu publier pour que la question ait un sens.
      - **un registre Prometheus accepte des clés de tags incohérentes.** L'hypothèse inverse était
        le prétexte tout trouvé pour ne pas étiqueter les fabriques instrumentées à la main.
        Mesurée avant d'y croire : le registre accepte, et la collecte rend les deux séries. La
        conséquence est l'inverse d'un soulagement — rien n'empêche d'étiqueter la **moitié** des
        producteurs, et un `sum by (factory)` rangera les autres dans une étiquette vide sans jamais
        lever. La cohérence des étiquettes est une discipline, pas une garantie : d'où aucun tag
        ajouté, et un `client.id` explicite, qui est un réglage **Kafka**.

      **`ObservabilityWiringTest`**, 4 tests, tous dérivés des fichiers et non d'une liste : chaque
      service expose `prometheus`, chaque service étiquette ses métriques avec son nom, **toute
      classe `@Configuration` qui construit une fabrique l'instrumente** — la restriction aux
      `@Configuration` étant un fait du code et non une exception déclarée, les contrôleurs de
      laboratoire construisant des fabriques **par requête**, dont l'instrumentation ferait exploser
      la cardinalité. Plancher de 6 services, sans quoi un chemin faux rendrait la boucle vide.

      *Vérif par sabotage* : `instrument(...)` retiré d'`OutboxConfiguration` **et** `prometheus`
      retiré du `shipping-service` → **2 échecs sur 4**, chacun nommant sa cible
      (`OutboxConfiguration.java`, `shipping-service -> health,info,metrics`). Restaurés → vert.

      *Vérif* : `/actuator/prometheus` répond **200** sur `order-service` et `analytics-service`
      (384 Ko de texte d'exposition pour le premier). `./mvnw verify -Pintegration -fae` →
      **BUILD SUCCESS**, 10 modules, 3 min 53, **580 tests unitaires** et **177 d'intégration**,
      0 échec.
      Commit [9e6d60e].
- [x] **P11-T2** Prometheus + Grafana dans le compose, dashboard lag / débit / erreurs. *(2026-12-29)*
      `prom/prometheus:v3.17.0` et `grafana/grafana:13.4.1` (versions relevées sur Docker Hub ce
      jour), ports liés à `127.0.0.1` comme le reste de l'infra. Source de données et dashboard
      **provisionnés par fichier** : un `down -v` les restitue sans un clic.

      *La question centrale* : les six services tournent sur l'**hôte**, liés à `127.0.0.1` (§1),
      et Prometheus dans un conteneur. On attend donc un échec de collecte. Mesure faite avant
      d'écrire le fichier : `docker run --add-host=host.docker.internal:host-gateway alpine/curl`
      rend **200** sur `http://host.docker.internal:8091/actuator/health`. La passerelle de Docker
      Desktop relaie depuis l'hôte, donc la connexion arrive par le loopback. **Le bind loopback
      n'isole pas des conteneurs sur Docker Desktop** — et cela ne se transpose pas à un hôte
      Linux, où la même collecte échouerait.

      *Le dashboard* : 7 panneaux, 9 requêtes, toutes bâties sur des métriques **relevées** sur
      `/actuator/prometheus` et non devinées — `up`, lag, débit consommé, débit produit, erreurs
      producteur, échecs de listener (`result="failure"`), et les trois jauges d'outbox. Le
      premier panneau est `up` : un service **arrêté** ne produit pas un lag énorme, ses séries
      **disparaissent**, et sans `up` l'absence de données se lit comme une absence de problème.

      *Trois défauts payés, tous silencieux.* (1) Chaque série de lag existe **en double**, une
      fois avec le nom du topic tel quel et une fois **points remplacés par des underscores** : 54
      lignes pour 27 séries réelles, 18 couples `(service, topic)` pour 9 topics. Micrometer porte
      déjà les deux (`/actuator/metrics` liste 18 valeurs de tag `topic`), donc ce n'est pas le
      rendu Prometheus. Conséquence : un même retard produit **deux séries donc deux alertes**.
      *(La formulation d'origine — « `sum by (topic)` compte double » — était fausse ; corrigée
      et mesurée en P11-T3.)*
      (2) Écrire ce filtre `topic=~".+\\..+"` donne un **400** `unknown escape sequence U+002E` :
      PromQL suit les règles d'échappement de Go, où `\.` dans une chaîne est invalide. D'où la
      classe `[.]`. Et un panneau **provisionné** affiche son erreur dans le navigateur, nulle part
      ailleurs. (3) `allowUiUpdates: true` fait que Grafana **cesse de relire le fichier** :
      `provisioned` passe à `false`, la première version importée au démarrage reste servie, et les
      deux corrections suivantes du JSON n'ont **jamais** été servies — sans un log. On croit
      éditer un dashboard alors qu'on édite un fichier que plus personne ne lit.

      *Garde-fous* : 3 tests ajoutés à `ObservabilityWiringTest` (7 au total), tous dérivés des
      fichiers. `everyServiceIsScrapedByPrometheus` dérive la liste des services **et leurs ports**
      des `application.yml` et vérifie les deux sens — chaque service exposé est collecté *et*
      étiqueté, aucune cible ne désigne un module inexistant. WHY : `prometheus.yml` est une
      **seconde déclaration** de la liste des services, exactement comme les deux scripts de
      création de topics qui avaient divergé pendant quatre tâches.

      *Vérif par sabotage* : cible de `shipping-service` remplacée par une cible fantôme,
      `allowUiUpdates` repassé à `true`, uid de source de données du dashboard changé en `prom` →
      **3 échecs sur 7**, chacun nommant sa cible. Puis cible fantôme **seule**, les six vraies
      intactes → **1 échec sur 7**, `Expecting empty but was: ["ghost-service"]` — les deux
      branches du test sont donc éprouvées séparément, et non supposées.

      *Vérif* : les 9 requêtes du dashboard passent **par le proxy Grafana → Prometheus → services**
      et rendent toutes `success` ; le panneau de lag rend **9** séries après filtre contre 18
      avant. 6 cibles déclarées, `order-service` **up**, les cinq autres `down` (non démarrés).
      Grafana 13.4.1 `database: ok`, source de données `prometheus` provisionnée, dashboard
      `eda-saga` servi avec `provisioned: true`. `./mvnw verify -Pintegration -fae` →
      **BUILD SUCCESS**, 10 modules, 4 min 10, **583 tests unitaires** et **177 d'intégration**,
      0 échec (âge des rapports relevé pour ne pas lire ceux d'un run précédent).
      Commit [e212269].
- [x] **P11-T3** Alerte sur consumer lag au-delà d'un seuil. *(2026-12-29)*
      `prom/alertmanager:v0.35.1`, port loopback, **récepteur sans aucune intégration sortante**
      (`receivers: [{name: labo}]`) : rien ne quitte le poste, l'alerte reste lisible par
      `/api/v2/alerts`. Trois règles dans `infra/prometheus/rules/eda.yml`.

      *La mesure qui a dicté la conception.* 5 000 événements publiés à **9 310 msg/s** ont été
      consommés par `notification-service` en **moins de deux secondes** :
      `max_over_time(kafka_consumer_fetch_manager_records_lag[10m])` vaut **0** sur les trois
      partitions, et le lag **côté broker** vaut 0 à chaque sondage. Le retard a existé, aucun
      instrument ne l'a vu. **Un retard plus court que l'intervalle de collecte est invisible, et
      aucun seuil n'y change rien** : une alerte de lag détecte un consumer **bloqué**, jamais
      une rafale. Le `for:` n'est donc pas un réglage de confort, c'est l'énoncé des pannes qu'on
      est capable de voir.

      *Les trois règles, et pourquoi la deuxième n'est pas un bonus.* `EdaConsumerLagHigh`
      (> 100, `for: 30s`) ; `EdaServiceDown` (`up == 0`, `for: 1m`) ; `EdaOutboxStuck` (âge de la
      plus ancienne ligne non publiée > 60 s). La jauge de lag étant **côté client**, un service
      arrêté emporte ses séries : l'alerte de lag **s'éteint** au moment où le problème est
      maximal, et `EdaServiceDown` est la seule à parler alors. Un `inhibit_rule` empêche de
      garder en plus une alerte de lag périmée, **cantonné par `equal: [service]`** — sans quoi
      un seul service à l'arrêt éteindrait le lag des cinq autres.

      *Vérifié en vrai, de bout en bout* : les six services arrêtés → 6 `EdaServiceDown`
      **firing** côté Prometheus, **6 reçues** par Alertmanager, routées vers `labo`, en **6
      groupes** `(alertname, service)` conformes au `group_by`. Inhibition éprouvée par deux
      alertes **synthétiques** postées en `POST /api/v2/alerts` : celle du service arrêté ressort
      `suppressed` avec son `inhibitedBy`, celle d'un service témoin reste `active`.

      *Logique des règles* : 6 cas `promtool test rules` — déclenchement après 30 s et pas avant,
      pic plus court que le `for` qui ne déclenche jamais, une **seule** alerte malgré les deux
      orthographes du topic, agrégation sans le topic, `up == 0` à une minute, outbox bloquée.
      `docker exec prometheus promtool test rules /etc/prometheus/rules/eda_test.yml` → **SUCCESS**.

      *Trois défauts trouvés par sabotage, dont deux dans mes propres garde-fous.* (1) Le premier
      test du comptage double est passé **vert sous sabotage** : `sum by (service, topic)` ne
      somme **rien**, les deux orthographes étant deux **valeurs** du même label — l'affirmation
      écrite en P11-T2 était fausse, et elle est corrigée ici. Ce qui double, c'est le **nombre**
      de séries donc d'alertes ; la valeur ne double que si l'agrégation laisse tomber le topic
      (`sum by (service)` → **120** pour un retard réel de 60, **300** pour 150, mesuré).
      (2) `assertThat(...).contains("equal: [service]")` est passé **vert** alors que la ligne
      avait été retirée de la configuration : le **commentaire** qui explique le réglage contient
      la même chaîne. Deux exemplaires du défaut (`equal`, `allowUiUpdates`), le sabotage de
      P11-T2 ne l'ayant pas vu parce qu'il remplaçait *toutes* les occurrences. D'où
      `withoutComments()`, appliqué aussi aux deux lectures de `ObservabilityWiringTest`.
      (3) `-Dtest='A+B'` n'exécute **aucun** test — le séparateur est la virgule — et
      `failIfNoSpecifiedTests=false` avale l'erreur : deux sabotages ont été déclarés « non
      attrapés » sur les chiffres du run précédent, reconnaissables à leur `Time elapsed`
      identique au centième.

      *Vérif par sabotage, refaite proprement* : ligne de configuration seule, commentaires
      intacts → `theInhibitionIsScopedToTheService` et `theDashboardFileStaysAuthoritative`
      échouent, rapports d'âge **0 s**. Règle `sum by (service)` sans filtre → les **trois** cas
      promtool du lag échouent, l'alerte annonçant 120 et 300. Alerte ajoutée sans cas de test →
      `everyAlertHasAUnitTest` la nomme. Restaurés → 11 tests verts.

      *Vérif* : `./mvnw verify -Pintegration -fae` → **BUILD SUCCESS**, 10 modules, 4 min 24,
      **587 tests unitaires** et **177 d'intégration**, 0 échec (âge des rapports relevé).
      Commit [6314a35].
- [x] **P11-T4** Tracing distribué OpenTelemetry : un trace unique couvrant toute la saga. *(2026-12-30)*
      *Vérif* : trace complète visible dans Jaeger/Tempo.

      **Ce que la tâche a dû résoudre.** La saga publie par **outbox** : la ligne est écrite dans
      la transaction métier, sous le span du cas d'usage, et publiée plus tard par un `@Scheduled`
      où plus aucun span n'est actif. Le `traceparent` ne survit donc pas au découplage, et
      l'enveloppe des événements n'a aucune raison de le porter — l'y mettre obligerait à faire
      évoluer les douze schémas JSON pour une information qui n'est pas du contrat. D'où une
      **colonne** `traceparent` sur `outbox` (migration partagée `V3`, nullable), capturée à
      l'écriture et restaurée à la publication par `TracePropagation` (`Propagator.extract`
      + `Tracer.withSpan`), injectée en `ObjectProvider` pour qu'un service sans tracing démarre.

      **Infra et configuration.** `jaegertracing/jaeger:2.23.0` dans le compose — la **v2**, bâtie
      sur le collecteur OTel, qui reçoit l'OTLP nativement et dispense d'un collecteur séparé — UI
      sur `127.0.0.1:16686` et OTLP HTTP sur `4318` (4317 délibérément non publié). `common-kafka`
      prend `spring-boot-starter-opentelemetry`, **en excluant** `micrometer-registry-otlp`. Les
      six `application.yml` posent l'échantillonnage à 1.0, l'endpoint OTLP des traces seul, un
      `schedule-delay` d'1 s, et l'observation **des deux côtés** du broker.

      **Le défaut trouvé, et qui était la tâche entière.** Après tout ce câblage :
      **560 traces, aucune à plus d'un service**. `spring.kafka.listener.observation-enabled` ne
      vaut que pour la fabrique de conteneurs de *Boot*, et les cinq services passent tous par les
      deux fabriques construites dans `ConsumerReliabilityConfiguration` — donc le `traceparent`
      du record n'était jamais **extrait**, et chaque service ouvrait sa propre trace. Aucune
      erreur, des traces partout, complètes *pour un service*. Le seul indice était une **colonne
      de MDC vide** sur les threads `...Container#N-0-C-1` alors que le thread `outbox-N` du même
      service en portait une. Même famille qu'en P11-T1 (« Boot n'instrumente que SA fabrique »),
      côté consumer, avec une conséquence pire : une métrique absente laisse un graphe vide, une
      extraction absente **fabrique** des traces plausibles.

      **Mesure après correction**, sur l'infra réelle et cinq services lancés en JVM séparées :
      une commande `POST /orders` → **une trace de 25 spans couvrant les 5 services**, 2 641 ms,
      arbre correct, aucun parent hors trace.

      ```
        +     0.0 ms    246.6 ms  order         http post /orders
        +   542.3 ms    311.4 ms    order         outbox publish
        +   591.6 ms    262.6 ms      order         shop.order.events.v1 send
        +  1193.8 ms     23.8 ms        payment       shop.order.events.v1 process
        +  1197.1 ms      6.9 ms        notification  shop.order.events.v1 process
        +  1205.2 ms     10.7 ms        shipping      shop.order.events.v1 process
        +  1334.0 ms      7.1 ms        inventory     shop.order.events.v1 process
        +  1496.3 ms     86.6 ms          payment       outbox publish
        +  1498.4 ms     84.9 ms            payment       shop.payment.events.v1 send
        ...  (25 spans, 5 services, jusqu'a la compensation)
      ```

      **Gain pédagogique mesuré** : le délai de l'outbox est devenu une **barre visible** — 296 ms
      et 476 ms de trou entre la fin du span métier et le début d'`outbox publish` sur deux
      commandes, soit l'attente du prochain tour de polling, lisible commande par commande.

      **Rejeu depuis la DLT.** `DltReplayService` restaure lui aussi le contexte (`dlt replay`) :
      recopier le header ne servirait à rien, un template observé le **réécrit**. Le test assertait
      la liste **exacte** des headers republiés, donc il a échoué franchement — la seule fois où un
      header ajouté s'est signalé tout seul. Il assert désormais que l'**identifiant de trace** du
      rejeu est celui de l'événement abandonné, et que le span est distinct.

      **Garde-fous** : `TracingWiringTest`, 5 tests dérivés des fichiers (échantillonnage et
      endpoint par service, observation des deux côtés, appariement bean construit ↔ bean observé,
      colonne portée par chaque instruction SQL qui transporte une ligne d'outbox, contexte absent
      rendu `null`). **Vérifiés par sabotage** : 5 sabotages, 5 échecs nommant chacun leur cible —
      mais **deux d'entre eux sont passés au vert à la première écriture**, le garde-fou étant
      satisfait par la déclaration puis par le corps de sa propre méthode d'assistance (cf. §5).

      *Vérif* : `./mvnw verify -Pintegration -fae` → **BUILD SUCCESS**, 10 modules, **5 min 13**,
      **592 tests unitaires** et **177 d'intégration**, 0 échec, rapports tous frais.
      Commit [69337a8].
- [x] **P11-T5** Logs structurés JSON avec `correlationId` en MDC, propagé depuis les headers Kafka. *(2026-12-30)*

      **Le JSON est natif sous Boot 4.** `logging.structured.format.console: ${LOG_FORMAT:ecs}` dans
      les six services, et rien d'autre : les formatters ECS / GELF / Logstash et
      `StructuredLogEncoder` vivent dans `spring-boot`, donc **aucun** `logstash-logback-encoder`
      et aucun `logback.xml` maison, contrairement à tous les tutoriels. ECS place les entrées du
      MDC **à la racine** de l'objet (`ContextPairs`), ce qui est tout l'intérêt de la tâche :
      `correlationId`, `traceId` et `spanId` deviennent des champs de premier niveau. Et comme
      Boot teste la clé par `hasLength`, `LOG_FORMAT=` (vide) redonne le texte lisible à l'œil —
      un interrupteur complet, nécessaire dans un dépôt qui lit ses journaux comme **preuve**.

      **Pourquoi un `correlationId` alors que P11-T4 vient de relier les six services.** Un
      `traceId` identifie une **exécution** ; le `correlationId` identifie une **affaire**. Rejouer
      un événement depuis la DLT trois jours plus tard ouvre une trace neuve, et plus aucun champ
      ne relie les deux — alors que l'enveloppe porte le `correlationId` depuis la phase 1.

      **Pose** : `CorrelationIdRecordInterceptor` (lecture du **header**, pas du payload : un record
      dont la désérialisation a échoué est précisément celui qu'on cherchera), valeur assainie par
      `LogSafe.oneLine` — remonté d'`analytics-service` vers `common-kafka` plutôt que dupliqué, un
      second assainisseur étant une déclaration parallèle de plus. **L'ordre de composition est une
      décision** : `CompositeRecordInterceptor.intercept` s'arrête au premier délégué qui rend
      `null` et la déduplication rend `null` sur un doublon, donc la correlation passe **devant**,
      sans quoi la ligne « doublon sauté » — celle qu'on va chercher — n'aurait pas d'identifiant.
      Dans l'autre sens rien à payer : `afterRecord` est appelé sur **tous** les délégués, y compris
      quand le record a été sauté (vérifié au bytecode du conteneur).

      **Le trou qui ne se devine pas.** L'intercepteur ne couvre que les records **consommés** :
      le thread de l'outbox n'en consomme aucun. Mesure avant correction — **40 lignes** avec un
      `traceId` et aucun `correlationId`, toutes sur `outbox-N`, dont les **5** lignes
      « publie <Type> eventId=… », c'est-à-dire celles qu'on lit pour savoir si l'événement est
      parti. Repris **de la ligne d'outbox**, comme le `traceparent` de P11-T4 et pour la même
      raison. Après : un `correlationId` → **5 services, 74 lignes** (contre 46), et il ne reste
      hors couverture que trois lignes de validation Hibernate sur un thread HTTP.

      **Mesure sur l'infra réelle**, une commande, cinq services : **115 lignes sur 115 en JSON**
      valide dès le premier démarrage ; champs racine
      `@timestamp, correlationId, ecs, log, message, process, service, spanId, traceId` ;
      `490fb1e4-…` → `{order: 23, payment: 14, inventory: 32, shipping: 3, notification: 2}`.

      **Garde-fous** : `CorrelationIdRecordInterceptorTest` (5 tests de contrat — dont « un record
      sans header n'hérite pas du `correlationId` du précédent », le seul qui compte vraiment : un
      journal faux et plausible est pire qu'un champ absent) et `StructuredLoggingWiringTest`
      (3 tests dérivés des fichiers — format par service et surchargeable, ordre des intercepteurs
      apparié au nombre de fabriques **et** absence de la déduplication seule, `MDC.put` dans la
      publication **et** nettoyage dans un `finally`). **Vérifiés par sabotage** : 7 sabotages,
      7 échecs. Deux enseignements de méthode : un sabotage par **suppression** ne se défait pas,
      et la restauration ratée a contaminé les sept résultats (`shipping-service` partout) ; un
      sabotage qui ne **compile** pas laisse les rapports du run précédent, attrapé seulement
      parce que leur âge était affiché (8 s contre 0 s). Cf. §5.

      *Vérif* : `./mvnw clean verify -Pintegration -fae` → **BUILD SUCCESS**, 10 modules,
      **4 min 23**, **600 tests unitaires** et **177 d'intégration**, 0 échec, rapports tous frais.
      Commit [a2e2b1d].
- [x] **P11-T6** Health indicator custom : broker joignable, lag acceptable, outbox non engorgée. *(2026-12-30)*

      **Le point de depart.** Boot 4 ne livre **aucun** indicateur de sante pour Kafka — zero classe
      dans `spring-boot-kafka`, verifie par `jar tf`, la ou `spring-boot-jdbc` apporte celui de la
      `DataSource`. Les six services repondaient donc `UP` en etant, le cas echeant, incapables de
      lire ou d'ecrire un seul evenement.

      **Trois indicateurs, et le vrai contenu de la tache est le choix du STATUT.** `DOWN` est une
      instruction, pas une description : sur un orchestrateur il fait redemarrer le conteneur. Or
      aucune des trois pannes ne se repare par un redemarrage, et deux l'aggravent — rebalance pour
      le retard, et la file d'outbox vit en base, donc on n'interrompt que celui qui la vidait.
      D'ou : `kafkaBroker` rend **DOWN** et n'est que dans **readiness** ; `consumerLag` et
      `outbox` rendent **DEGRADED** et ne sont dans **aucun** groupe de sonde. Et un echec de
      *mesure* n'est pas une panne : broker injoignable, `consumerLag` rend **UNKNOWN**, sinon la
      meme panne serait comptee deux fois.

      **Le retard se lit au BROKER**, offsets commites contre fin de log, et non par
      `kafka_consumer_fetch_manager_records_lag` : cette jauge client disparait avec le consumer
      (P11-T3), donc un indicateur bati dessus repondrait `UP` au moment ou il devrait parler.
      Les groupes sont **derives** du registre des conteneurs, jamais declares — un service sans
      conteneur (`analytics-service`, Kafka Streams) rend `UNKNOWN` avec sa raison plutot qu'un
      `UP` qui ne mesure rien.

      **L'outbox se juge sur TROIS chiffres** : le nombre seul confond une rafale (mille lignes de
      l'instant) et une panne (une ligne vieille d'une heure), et la quarantaine est un fait de
      nature differente — ces lignes-la ne partiront plus sans intervention, donc le seuil est 1.

      **Mesure sur l'infra reelle.** Broker debout : `order-service` sort **DEGRADED en HTTP 200**,
      et l'indicateur a trouve des son premier demarrage une ligne d'outbox **vieille de 11 jours**
      (`960 234 s`) que personne n'avait vue — exactement ce pour quoi il existe. `docker stop
      kafka` : **liveness 200 UP en 49 ms**, **readiness 503 DOWN en 2 020 ms** (le delai de 2 s
      tenu), `kafkaBroker` DOWN, `consumerLag` UNKNOWN, `outbox` toujours DEGRADED — la base, elle,
      repond. Et le message d'erreur a du etre ecrit : la panne la plus frequente de cette sonde
      est un `TimeoutException` au message **null**, et le detail affichait litteralement
      « TimeoutException: null ».

      **Garde-fous** : `HealthIndicatorsTest` (12 tests de contrat — quel statut pour quelle panne,
      message lisible, cache) et `HealthWiringTest` (4 tests derives des fichiers — import par les
      six services, `DEGRADED` dans `status.order`, broker dans readiness et **jamais** dans
      liveness, sondes activees). **Verifies par sabotage** : 8 sabotages, 8 echecs — mais le
      cinquieme est d'abord passe au **vert**, l'aiguille `enabled: true` etant satisfaite par une
      ligne voisine du meme fichier (troisieme forme de cette famille, cf. §5).

      *Vérif* : `./mvnw clean verify -Pintegration -fae` → **BUILD SUCCESS**, 10 modules,
      **5 min 26**, **616 tests unitaires** et **177 d'intégration**, 0 échec, rapports tous frais.
      Commit [cf4d00f].
- [x] **P11-T7** **Expérience panne** : couper le broker 60 s, observer le comportement des 6 services et leur reprise. *(2026-12-30)*

      **Le protocole.** Six services lancés, infra debout, une commande de référence avant la
      coupure, une commande **pendant** la coupure, 60,0 s mesurées, puis `docker start kafka`
      et sondage jusqu'à convergence. Script rejouable :
      `infra/experiments/p11t7-panne-broker.py`. Deux défauts de banc ont été payés à la
      première passe et sont documentés dans son en-tête : un SKU **sans stock** (la commande
      témoin sort `CANCELLED`, donc on ne distingue plus rien) et le **coût du sondage de
      santé** — trois appels par service × 2 s de délai de sonde = ~35 s par passe sur six
      services, ce qui a fait durer la « coupure de 60 s » **82 s** et n'a posté qu'une des
      quatre commandes prévues.

      **Ce qui tient : la reprise.** Aucun service ne meurt, aucun ne perd son groupe.
      `readiness` repasse à 200 en **5,9 s** après la relance (11,6 s pour `order-service`),
      `liveness` n'est jamais sorti de 200 (17 à 30 ms), et `kafkaBroker` a détecté la panne en
      **moins de 8,5 s**. La saga reprend sans intervention.

      **Ce qui casse : l'outbox, en 23 secondes.** Au journal, à la milliseconde : première
      tentative **21:07:59.403**, `ligne 90 en quarantaine apres 10 tentatives` **21:08:22.107**
      — **22,7 s**. Dix tours à ~2,5 s, parce que `max.block.ms` vaut 2 s sur la fabrique de
      l'outbox et que `OutboxQuarantine` ne regarde pas la **nature** de l'échec : un
      `TimeoutException: Topic shop.order.events.v1 not present in metadata` — l'échec le plus
      transitoire qui soit — compte comme un événement malformé. Mesure de bout en bout :
      `POST /orders` répond **202 en 41 ms** pendant la coupure, la commande est en base, son
      `OrderPlaced` est en quarantaine, **personne en aval n'en saura jamais rien**. Et la
      cascade est pire : la quarantaine **arrête l'agrégat**, donc l'`OrderCancelled` écrit
      ensuite par le balayage d'expiration (ligne 88, `attempts=0`) reste bloqué derrière lui —
      la commande est annulée en base et l'annulation est invisible elle aussi. Un redémarrage
      roulant de broker dure plus de 23 s : ce n'est pas un cas de laboratoire.

      **Ce que l'outillage de la phase 11 a vu.** `up` vaut **1 pour les six** pendant toute la
      panne, et c'est correct — la cible est le service, qui répond en HTTP. Les séries de
      retard côté client ne disparaissent pas non plus (76, puis 82, puis 88 : elles
      *augmentent*). La seule alerte à avoir parlé est `EdaOutboxStuck`, et seulement parce
      qu'une ligne ancienne la tenait déjà active. **Seul l'indicateur de santé a vu la panne.**

      **Le prix dans le journal** : **4 931 lignes WARN** de reconnexion sur les cinq services de
      la saga en cinq minutes, et `analytics-service` seul en a écrit **27 949**, dont **21 633
      INFO d'AdminClient**. Dans un dépôt où le journal sert de preuve, une panne de broker noie
      l'instrument de mesure.

      Corrigé au passage : l'`AdminClient` de la sonde s'appelait `health-health`.

      *Vérif* : `python -I infra/experiments/p11t7-panne-broker.py journal.json`, journal complet
      conservé ; `./mvnw -pl common-kafka test -Dtest=HealthWiringTest,HealthIndicatorsTest` →
      **16 tests, 0 échec**. Commit [daf633d].

      **Correctif tiré de l'expérience** *(2026-12-30)* — `OutboxQuarantine` distingue désormais
      l'échec **transitoire** du définitif. La frontière est celle de Kafka,
      `RetriableException` : `TimeoutException` en hérite directement et
      `InvalidMetadataException` par `RefreshRetriableException` (hiérarchie vérifiée au
      bytecode), là où `SerializationException`, `RecordTooLargeException` et
      `TopicAuthorizationException` n'en héritent pas et gardent leur budget de tentatives. Un
      échec transitoire n'est **jamais** mis en quarantaine ; il est reporté d'un délai
      `base × 2^(n-1)` plafonné avec jitter, porté par une colonne `next_attempt_at`
      (`V4__outbox_next_attempt.sql`). Une ligne reportée reste comptée « en attente » : depuis
      que le transitoire ne condamne plus, l'indicateur `outbox` et l'alerte `EdaOutboxStuck`
      sont les seuls à pouvoir la signaler.

      **Preuve par la même expérience, rejouée** : la commande passée pendant la coupure donnait
      `att=10 publie=false quarantaine=true`, elle donne maintenant
      **`att=6 publie=true quarantaine=false`**, et la saga repart seule après la relance. Les
      six tentatives sont espacées de 1,2 s, 2,0 s, 4,1 s, 8,0 s, 15,8 s puis 32,1 s.

      **Une mesure corrigée au passage** : les 1 312 lignes WARN de la coupure avaient été
      attribuées au réessai de l'outbox. Remesure après correction : **1 311** — ce sont les WARN
      de reconnexion des clients Kafka, sans rapport avec le polling. Le chiffre était juste, la
      phrase était fausse ; la corriger a coûté de défaire la migration sur les cinq bases de
      développement, Flyway calculant sa somme de contrôle sur les commentaires aussi.

      *Vérif* : `./mvnw clean verify -Pintegration -fae` → **BUILD SUCCESS**, 10 modules,
      **4 min 19**, **630 tests unitaires** et **179 d'intégration**, 0 échec. Commit [8472de4].
- [x] **P11-T8** `docs/patterns/11-observabilite.md` : les 5 métriques à regarder en premier. *(2026-12-31)*

      **Les cinq, et l'ordre n'est pas décoratif** : `up{job="eda-services"}`, l'âge de la plus
      ancienne ligne d'outbox non publiée, le lag consumer filtré sur la première orthographe du
      topic, les échecs de listener par exception, les erreurs producteur par `client_id`. Chacune
      est accompagnée dans la fiche de **ce qu'elle est incapable de voir**, parce que c'est le
      résultat que la phase a établi : `up` ne dit rien du travail d'un service, le lag ne voit
      qu'un consumer **vivant** et aucune rafale plus courte que la collecte, et la série d'un
      producteur jamais créé n'existe pas. L'âge de l'outbox est la seule à avoir trouvé quelque
      chose toute seule — une ligne vieille de onze jours, que personne n'avait vue.

      **Le verdict de l'expérience de panne est le cœur de la fiche.** Des cinq métriques, aucune
      n'a vu la coupure du broker : `up` valait 1 pour les six, les séries de lag ont *augmenté*
      en nombre, et la seule alerte à parler l'était déjà avant. Seul `/actuator/health` a basculé.
      La fiche répond donc à son énoncé et le dément dans le même mouvement, avec une sixième
      section pour l'indicateur de santé et le choix du **statut**, qui est une instruction et non
      une description.

      **Trois couches, trois angles morts** (métriques : une seule commande, et tout ce qui est
      plus court que la collecte ; traces : échantillonnées, et sans valeur passée la rétention ;
      journaux : aucune vue d'ensemble, et noyés dès que ça va mal — **4 931 WARN** sur la saga et
      **27 949 lignes** pour `analytics-service` pendant la panne). Plus la distinction qui justifie
      P11-T5 après P11-T4 : un `traceId` identifie une **exécution**, un `correlationId` une
      **affaire**.

      **Section « comment le casser »** : six expériences, toutes faites, dont la moitié ne montre
      rien — et c'est l'information. Le tableau des pièges range ensemble les **trois garde-fous
      défaillants** de la phase (satisfait par son propre commentaire, par la déclaration de sa
      méthode d'assistance, par une ligne voisine du même fichier) : une seule faute sous trois
      formes, pire que l'absence de contrôle, et seul le sabotage l'établit.

      *Vérif* — les commandes citées par la fiche, exécutées :
      `docker exec prometheus promtool test rules /etc/prometheus/rules/eda_test.yml` → **SUCCESS** ;
      `./mvnw -pl common-kafka test -Dtest=ObservabilityWiringTest,TracingWiringTest,StructuredLoggingWiringTest,HealthIndicatorsTest,HealthWiringTest,AlertingRulesTest`
      → **35 tests, 0 échec** (rapports d'âge 5 à 6 s, les autres classes du module à 46 393 s — le
      piège du rapport périmé, visible parce que l'âge est affiché) ; `order-service` relancé seul,
      `/actuator/health` rend **DEGRADED en HTTP 200** avec
      `outbox {pending: 3, quarantined: 2, oldestPendingAgeSeconds: 1 010 739}` et `kafkaBroker UP`
      en 3 ms, `/actuator/prometheus` rend les trois jauges `eda_outbox_*`. La fiche fait
      **396 lignes**, en CRLF comme les dix autres.
      Commit [631235d].

---

## Phase 12 — Prod-readiness & sécurité

Objectif : ce qui séparerait ce labo d'un vrai déploiement.

- [x] **P12-T1** Dimensionnement des partitions : raisonnement documenté, pas un chiffre arbitraire. *(2026-12-31)*
      [ADR-006](adr/ADR-006-dimensionnement-partitions.md).

      **La réponse honnête est que 3 n'a jamais été un chiffre de débit, et le calcul le
      montre.** Le plafond d'une partition est l'inverse du temps de traitement d'un record ;
      mesure sur l'infra réelle, 60 commandes postées, deltas de
      `spring_kafka_listener_seconds_{sum,count}` par listener :

      ```
      order         shop.payment.events.v1      12,02 ms/record ->  83 rec/s/partition
      payment       shop.order.events.v1        15,03 ms/record ->  67 rec/s/partition
      inventory     shop.order.events.v1         6,23 ms/record -> 160 rec/s/partition
      inventory     shop.payment.events.v1      12,42 ms/record ->  81 rec/s/partition
      shipping      shop.order.events.v1        12,89 ms/record ->  78 rec/s/partition
      notification  shop.order.events.v1         6,78 ms/record -> 148 rec/s/partition
      ```

      Le plus lent plafonne à **67 rec/s par partition**, et le seul producteur métier du labo
      (`POST /orders`) a été mesuré à **47,7 commandes/s**. Donc `ceil(47,7 / 67) = 1` : **une
      partition suffirait**, et il faudrait viser 1 000 commandes/s pour que 15 partitions
      deviennent la bonne réponse. Le chiffre 3 est donc un choix **pédagogique** — à une
      partition il n'y a ni rebalancing à observer, ni ordre partiel à casser, ni distribution
      de clés à mesurer, donc la moitié du programme des phases 1 à 9 n'aurait eu aucun support.
      Le dire est la décision ; laisser croire à un dimensionnement de capacité serait faux.

      **Ce que la tâche a révélé, et qui est le vrai résultat** : `spring.kafka.listener.concurrency`
      n'est déclarée dans aucun `application.yml`, donc vaut **1** (le constructeur de
      `ConcurrentMessageListenerContainer` pose `iconst_1` / `putfield concurrency:I`). Les trois
      partitions d'un topic sont donc lues par un **thread unique**, et `order-service` suit à lui
      seul **27 partitions** sur 9 topics, tous ses identifiants de listener finissant par `-0`.
      Le parallélisme effectif d'un service est son nombre de `@KafkaListener`, jamais son nombre
      de partitions. Le dépôt a expliqué le parallélisme par partitions pendant neuf phases sans
      jamais l'activer, et rien ne le signalait : les services fonctionnent, les tests passent, et
      un `--describe` du groupe montre bien trois partitions assignées — à un seul membre.
      Corriger cela relève de P12-T3, qui hérite donc du sujet.

      **Pourquoi ce chiffre ne bougera pas.** `--alter --partitions` n'accepte que d'augmenter, et
      augmenter change le modulo : mesure sur 100 000 clés de la forme réelle, murmur2 de
      kafka-clients 4.4.0, `3 -> 6` déplace **50 %** des clés, `3 -> 9` **67 %**, `3 -> 4` et
      `3 -> 12` **75 %** (sur les 45 `orderId` réellement en base : 51 %, 62 %, 64 %, 64 %). D'où
      la règle : passer de `N` à `k*N` laisse exactement `1/k` des clés en place, et tout autre
      nombre fait aussi mal que le pire multiple — doubler est le palier le moins destructeur, et
      c'est encore **la moitié** des agrégats dont l'ordre est rompu.

      **Deux plafonds durs, mesurés.** La cardinalité : 8 `sku` distincts en base, donc au-delà
      de 8 partitions les suivantes resteraient vides pour toujours sur `shop.inventory.events.v1`.
      Et l'équilibre, qui n'est qu'asymptotique : 45 `orderId` tombent en `[10, 21, 14]`
      (**+40 %** pour la plus chargée), 37 `customerId` en `[16, 9, 12]` (+30 %), là où 100 000
      clés synthétiques donnent `[33293, 33350, 33357]` (+0 %).

      **Ce qu'une partition coûte, relevé au broker** : 32 topics, **178 partitions**, dont 122
      internes (`__consumer_offsets` 50, `__transaction_state` 50, `_schemas` 1, 4 changelogs et
      3 topics de repartition à 3), donc **56 métier** pour 6 services, et **105 assignées** aux
      9 groupes. Les étages de retry multiplient par trois : les quatre topics de la saga pèsent
      à eux seuls 36 partitions. Et une transaction se paie **par partition touchée** (coût fixe
      d'environ 2 ms, mesure P7-T5), donc multiplier les partitions multiplie le coût de chaque
      transaction sans que le débit suive, tant que le parallélisme ne suit pas.

      **Garde-fou** : `TopicPartitionCoherenceTest`, 5 tests. Le nombre de partitions est déclaré
      à **trois** endroits qu'aucune compilation ne confronte — les deux scripts d'amorçage et le
      tableau de `CLAUDE.md` §2 — et ils ont déjà divergé (`shop.fraud.events.v1` absent du
      script PowerShell pendant quatre tâches). Le test dérive la table des trois fichiers, en
      déroulant la boucle des topics dérivés, et fige les chiffres de l'ADR : les changer casse le
      test, donc oblige à rouvrir l'ADR. Commentaires retirés avant analyse (un script écrit
      littéralement « 3 partitions, comme les topics metier » dans un commentaire), plancher de
      20 topics, et une liste d'exceptions dont un test vérifie qu'elle ne peut contenir que des
      `shop.lab.*`.

      *Le plancher a servi dès la première exécution* : le motif PowerShell ne reconnaissait que
      les apostrophes alors que les topics dérivés y sont en guillemets doubles (il faut y
      interpoler `$base`). Les deux tables étaient tronquées à 9 topics sur 21 **de la même
      façon**, donc égales, donc vertes — sans les étages de retry. Sans le plancher, le
      garde-fou naissait aveugle.

      *Vérif par sabotage* : 6 sabotages, **6 échecs**, rapports tous d'âge 0 s, et le contrôle
      final revenu vert (les restaurations ont tenu). Partitions divergentes entre les deux
      scripts, topic présent d'un seul côté, documentation annonçant un autre chiffre, ligne de
      tableau ne désignant plus rien, DLT à 3 partitions (qui fait échouer **3** tests), et
      exception élargie à un topic métier. Script rejouable :
      `scratchpad/p12t1/sabotage.py`.

      *Une mesure corrigée en cours de route* : la première passe annonçait **0,5 commande/s** et
      2,0 s par `POST`, la seconde **47,7 commandes/s** et 20 ms — même service, même corps, la
      première ouvrant une connexion par requête. Un facteur **95** sur le chiffre qui sert à
      dimensionner, et il était déjà entré dans le calcul.

      *Vérif* : `./mvnw clean verify -Pintegration -fae` → **BUILD SUCCESS**, 10 modules,
      **4 min 31**, **635 tests unitaires** et **179 d'intégration**, 0 échec, rapports tous frais.
      Commit [b58a20e].
- [x] **P12-T2** Compaction : log compacté pour l'event store et les KTable, rétention pour le reste. *(2026-12-31)*
      [ADR-007](adr/ADR-007-compaction-et-retention.md).

      **L'énoncé contient une erreur de conception, et la mesure la chiffre : un event store ne
      se compacte pas.** La compaction ne garde que la **dernière** valeur par clé ; un journal
      existe pour garder les autres. Les 228 événements réellement en base, rejoués dans un topic
      compacté de mêmes réglages que `shop.order.store.v1`, avec les deux formes de clé :

      ```
      cle = aggregate_id            228 -> 114 records   14 817 o -> 7 680 o
                                    les 114 survivants sont TOUS des OrderCancelled
      cle = aggregate_id:sequence   228 -> 228 records   14 817 o -> 14 817 o
                                    114 OrderPlaced + 114 OrderCancelled
      ```

      Zéro `OrderPlaced` survit au premier cas. L'événement perdu est celui qui porte les lignes,
      le client et le montant : plus **aucun** agrégat n'est reconstructible. La perte n'est pas de
      « la moitié au hasard » — c'est exactement ce dont l'état courant se déduit. La compaction
      garde la réponse et jette la question. Dans le second cas le nettoyeur est passé aussi
      (`cleaner-offset-checkpoint` à 228 pour les deux) et n'a pas retiré un octet : une clé
      composite rend la compaction sans objet, ce qui revient à ne pas compacter.

      **Ce qui a permis à l'erreur de tenir quatre phases est que le topic est vide.** Le tableau
      de `CLAUDE.md` §2, les deux scripts d'amorçage et leur commentaire annonçaient tous trois
      « event store » en face d'un `compact` — deux affirmations incompatibles côte à côte depuis
      la phase 0 — et `shop.order.store.v1` n'a **ni producteur ni consumer** : `Topics.ORDER_STORE`
      n'est référencé nulle part, les trois partitions sont à l'offset 0, et la fiche 08 ne le
      mentionne pas une fois. Le journal vit en base (`order_events`, clé primaire
      `(aggregate_id, sequence)`, 228 événements pour 114 agrégats). C'est la forme la plus durable
      d'une erreur de conception : celle qu'aucune exécution ne contredit.

      **La moitié « KTable » de la compaction n'existait pas non plus.** Les deux topics métier
      compactés reçoivent `segment.ms=60000` et `min.cleanable.dirty.ratio=0.1` de leur script de
      création ; les changelogs, non — Streams les crée lui-même, par l'AdminClient, et ils
      héritaient des défauts du broker (segment à 7 jours, ratio 0,5). Résultat mesuré : les deux
      changelogs de KTable n'avaient qu'**un seul segment**, l'actif, sur quatre partitions sur six,
      donc étaient incompactables par construction, et
      `analytics-service-stock-state-stock-state-by-sku-changelog` n'apparaissait **même pas** dans
      `cleaner-offset-checkpoint` : le nettoyeur ne l'avait jamais regardé. Rien ne le réclamait —
      un changelog qui ne se compacte pas se lit très bien, il grossit seulement, et le rejeu qui le
      relit s'allonge.

      *Et la configuration seule ne corrige rien* : après avoir posé `topic.segment.ms` et
      `topic.min.cleanable.dirty.ratio` puis **redémarré le service en entier**, les sept topics
      internes n'avaient toujours rien reçu. Ces clés ne valent qu'à la **création**. D'où
      `infra/topics/align-internal-topics.{sh,ps1}`, qui aligne l'existant et ne contient **aucun
      nom de topic** — les noms dérivent des `application.id`, donc les écrire en dur ferait une
      déclaration parallèle de plus. Les deux scripts rendent `Changelogs alignes : 4 (ignores : 0)`.

      **Un segment actif n'est jamais compacté, et `segment.ms` ne s'y substitue pas.** Relevé sur
      `shop.inventory.state.v1-0`, pourtant réglée depuis P9-T10 :

      ```
      API (--time -2 / --time -1)  debut 0, fin 55            -> on lit « 55 records »
      disque                       2 segments
        ...0000.log  1 807 o  FERME  ->  3 records (offsets 1, 6, 31)
        ...0032.log 14 861 o  ACTIF  -> 23 records, UNE SEULE cle (SKU-2)
      ```

      Le segment fermé est parfaitement compacté : 32 records entrés, 3 sortis, un par clé. L'actif
      garde ses 23 versions, et les gardera pour toujours — un segment ne roule qu'à l'arrivée d'un
      record après expiration, et plus rien n'est écrit sur ce topic. Sur un laboratoire,
      « l'écriture s'arrête » est la règle. On ne peut pas contourner par la taille :
      `segment.bytes` a un **plancher de 1 048 576 octets** en Kafka 4.4. Et le relevé ment dans
      l'autre sens — **`--time -2` ne recule pas** sur un topic compacté, la compaction réécrivant
      les segments sans toucher au `log-start-offset` : 55 annoncés, 26 réels. Un topic compacté se
      mesure au `kafka-dump-log.sh`, jamais aux offsets. La rétention `delete`, elle, tient sa
      promesse et est le seul des trois mécanismes dont la mesure n'a rien révélé :
      `shop.order.events.v1` commence à l'offset 6 665.

      **Garde-fou** : `TopicCleanupPolicyCoherenceTest`, 6 tests, plus un test de câblage dans
      `StreamWiringTest`. La politique est déclarée aux mêmes trois endroits que les partitions, et
      elle y a été fausse plus longtemps. Le test refuse aussi qu'« event store », « journal » ou
      « historique » revienne dans la cellule d'un topic compacté : vérifier le mot-clé `compact`
      ne suffit pas, c'est l'**étiquette** qui mentait. La lecture des trois fichiers a été extraite
      dans `BootstrapScripts`, partagée avec le test de P12-T1 — leur faire recopier chacun ses
      motifs aurait reconstruit le défaut qu'ils surveillent.

      *Vérif par sabotage* : 7 sabotages, **7 échecs**, rapports tous d'âge 0 s, témoin et contrôle
      final verts. Politique divergente entre les deux scripts, tableau annonçant l'autre politique,
      `segment.ms` retiré de la branche compact, rétention par durée sur un topic compacté (qui
      casse **2** tests), valeurs divergentes entre les deux scripts d'alignement, « event store »
      remis dans la cellule, et `topic.segment.ms` ramené au défaut du broker. Script rejouable :
      `scratchpad/p12t2/sabotage.py`.

      *Vérif* : `./mvnw clean verify -Pintegration -fae` → **BUILD SUCCESS**, 10 modules,
      **5 min 17**, **642 tests unitaires** et **179 d'intégration**, 0 échec, rapports tous frais.
      Commit [ab40d5d].
- [x] **P12-T3** Rebalancing : stratégie cooperative-sticky, `max.poll.interval.ms` vs durée de traitement. — 2026-12-31
      *Vérif* : expérience de rebalancing sous charge, sur l'infra réelle, deux instances de
      `notification-service` (9 partitions : 3 topics × 3).

      **Le défaut de Kafka contient le coopératif et élit l'eager.** `partition.assignment.strategy`
      vaut `[RangeAssignor, CooperativeStickyAssignor]` et le groupe prend le premier commun à tous
      ses membres. Mesuré au broker avant tout réglage : `ASSIGNMENT-STRATEGY = range`. Une valeur
      explicite qui recopie la liste ne changerait donc rien — le garde-fou l'interdit nommément.

      **Le coopératif est plus LONG, et il faut DEUX clés.** Trou = intervalle où personne ne
      possède une partition, reconstruit par partition depuis les deux journaux :

      | Stratégie | Durée | Révoquées | Pour rien | Trou/partition | Coût cumulé |
      |---|---|---|---|---|---|
      | `range` (défaut) | 317 ms | 9 / 9 | **5** | 295–317 ms | **2 734** |
      | `cooperative-sticky`, heartbeat 3000 | **3 063 ms** | 3 / 9 | 0 | 3 047–3 063 ms | **9 169** |
      | `cooperative-sticky`, heartbeat 500 | 559 ms | 3 / 9 | 0 | 556–559 ms | **1 672** |

      Donc 9,7 fois plus long, et 3,4 fois plus cher **laissé au heartbeat par défaut** — le second
      tour attend un battement de cœur. Ce qu'il optimise est la surface d'arrêt, pas la durée.

      **Face à une panne, la stratégie ne compte pour rien** : instance tuée de force, partitions
      réassignées **46,97 s** plus tard (17:06:42.517 → 17:07:29.483), soit `session.timeout.ms`,
      indépendamment de la stratégie.

      **Le changement n'est réversible que dans un sens** : `[Range, Cooperative]` rejoignant un
      groupe `[Cooperative]` passe (18 membres, stratégie intacte) ; `[Range]` seul donne une
      intersection vide, `InconsistentGroupProtocolException` **en boucle** — **3,9 Go de journal en
      2 minutes**, 3 345 occurrences dans les 3 premiers Mo — pendant que l'instance en place reste
      `Stable` sans rien sentir.

      **`concurrency` était inerte, troisième fois le même découpage de Boot.** Son configurer n'est
      appliqué qu'à sa fabrique ; les deux de ce dépôt sont construites par `new`, et le champ est un
      `Integer` testé par `ifnull`. Après câblage : 3 → **9 membres**, **une partition par thread**
      (threads `#0-0`, `#0-1`, `#0-2` au journal, contre tous en `-0` en P12-T1), 5 000 records
      répartis 1 666 / 1 731 / 1 603, **622 rec/s** contre ~160. Piège d'outillage trouvé au
      passage : `javap -c` ne montre pas un appel passé par référence de méthode, il faut `javap -v`.

      **`max.poll.interval.ms` est un budget d'attente, pas de débit** : 500 × 1,61 ms = 0,8 s contre
      300 s, marge ×370. Ce qui le menace est `on conflict do nothing`, qui attend une insertion
      concurrente non commitée (P7-T6 : plus de 420 s). Et une rafale ne le réveille pas — 5 000
      records consommés en moins de 15 s, lag 0 à chaque sondage.

      **Défaut corrigé : `/lab/producer/burst` ne posait aucun header de contrat.** 5 000 lignes
      « pas de header eventId : traitement SANS deduplication » côté consumer, et **0,13 ms** par
      record contre **1,61 ms** après correction — facteur 46 sur exactement la grandeur que
      `max.poll.interval.ms` doit couvrir. L'instrument de mesure du dimensionnement mentait sur le
      dimensionnement.

      **Kafka Streams ne se règle par aucune de ces clés** : `StreamsConfig` écrase
      `partition.assignment.strategy` (bytecode), et le parallélisme vient de `num.stream.threads`,
      par fonction.

      Garde-fou : `RebalanceWiringTest`, 7 tests — le défaut de Kafka figé, le câblage de la
      concurrency apparié **par bean construit**, les cinq clés par service dérivées de l'import de
      la fiabilité, l'absence de `RangeAssignor` dans la valeur, le plafond du heartbeat, les
      headers de la rafale, et le service Streams qui règle sa propre clé **sans** poser l'assignor.
      **7 sabotages → 7 échecs**, un test en échec chacun, rapports d'âge 0 s, témoin et contrôle
      final verts. [ADR-008](adr/ADR-008-rebalancing-et-budget-de-poll.md).
      Commit [762dcc6].
- [x] **P12-T4** SASL/SCRAM + TLS dans un profil compose dédié. *(2026-12-31)*
      Un profil Compose `secure` monte un second broker, `kafka-secure`, sur `127.0.0.1:9094`.
      Le broker en clair reste le défaut : §3 continue de marcher sans option, et les deux
      coexistent, ce qui permet de comparer un client authentifié et un client qui ne l'est pas
      sans rien redémarrer. Trois listeners : `CONTROLLER` en PLAINTEXT (quorum mono-nœud, jamais
      publié), `INTERNAL` et `EXTERNAL` en `SASL_SSL`, mécanisme `SCRAM-SHA-512`.
      *Amorçage* : les credentials sont écrits dans le log de métadonnées **au formatage**, par
      `kafka-storage format --add-scram`. L'image `apache/kafka:4.4.0` n'expose cette option par
      aucune variable (son formatage passe par `KafkaDockerWrapper setup`), d'où un point d'entrée
      à nous — `infra/secure/entrypoint.sh` — qui substitue les mots de passe dans un gabarit,
      formate au premier démarrage seulement, puis lance le serveur. Vérifié dans les métadonnées :
      `UserScramCredentialRecord(name='admin', mechanism=2, salt=…, storedKey=…, serverKey=…,
      iterations=4096)`. Le mot de passe lui-même n'est jamais stocké.
      *Certificats* : `infra/secure/generate-certs.{sh,ps1}`, `keytool` seul (pas d'openssl) —
      autorité auto-signée, certificat serveur signé par elle, SAN `localhost`, `kafka-secure`,
      `127.0.0.1`, magasin de confiance ne contenant que cette autorité. `infra/secure/certs/`
      est dans `.gitignore` : 3 magasins sur le disque, **0 vu par git**
      (`git check-ignore -v` → `.gitignore:58`).
      *Profil client* : **un seul** `application-secure.yml`, dans `common-kafka`, que les six
      services ont au classpath — vérifié présent dans le jar et chargé à l'exécution. Six copies
      auraient divergé comme les deux scripts de topics en P12-T2, et le service oublié serait
      celui qui parlerait en clair à un broker qui exige SASL. Le binder Kafka Streams a sa propre
      branche dans ce même fichier : il ne lit pas `spring.kafka.*`.
      *Vérif — cinq accès au listener* : sur les cinq façons de se présenter, **une seule réussit**
      (SASL_SSL + `eda-app`), et **une seule des quatre autres nomme sa cause** —
      `SaslAuthenticationException: Authentication failed during authentication due to invalid
      credentials with SASL mechanism SCRAM-SHA-512`, pour le mauvais mot de passe. Les deux
      erreurs de protocole rendent `TimeoutException: The AdminClient thread has exited`, soit le
      symptôme d'un broker absent ; l'absence de magasin de confiance rend
      `SSLHandshakeException: (certificate_unknown) PKIX path building failed`. L'identité et le
      transport sont indépendants, et se tromper de protocole est **muet**.
      *Vérif — bout en bout* : `order-service` en `lab,secure` → `POST /orders` **202 en 197 ms**,
      puis l'`OrderPlaced` relu **au broker sécurisé** avec un credential SCRAM. Configuration
      effective au journal : `bootstrap.servers = [localhost:9094]`,
      `security.protocol = SASL_SSL`, `sasl.mechanism = SCRAM-SHA-512`, magasin de confiance posé
      sur les **27** `ConsumerConfig` (9 topics × concurrency 3) et sur l'`AdminClient` de
      l'indicateur de santé. La fabrique de l'outbox, construite par `new`, sort en
      `order-service-outbox-1 SASL_SSL SCRAM-SHA-512` : **les propriétés voyagent** dans
      `getConfigurationProperties()`, contrairement aux objets (métriques P11-T1, observation
      P11-T4).
      *Vérif — scripts de topics* : `infra/topics/create-topics.{sh,ps1}` acceptent désormais
      `KAFKA_COMMAND_CONFIG`, donc **une seule** déclaration de topics amorce les deux brokers.
      Les 22 topics créés sur le broker authentifié par le script existant.
      *Garde-fou* : `SecureProfileWiringTest`, **9 tests** dérivés des fichiers —
      **10 sabotages → 10 échecs**, un test en échec chacun (deux pour celui qui touche les deux
      branches), rapports d'âge 0 s marqués FRAIS, témoin et contrôle final verts. Les assertions
      sur le `.properties` passent par la **clé exacte en début de ligne**, pas par une
      sous-chaîne : `contains("ssl.enabled.protocols=TLSv1.3")` serait satisfait par un commentaire
      qui cite le réglage — défaut déjà payé trois fois (P11-T3, P11-T4, P11-T6).
      *Durcissements* : `ssl.endpoint.identification.algorithm=https` (vide par défaut côté
      broker, donc n'importe quel certificat signé par l'autorité passerait sur l'inter-broker) et
      `ssl.enabled.protocols=TLSv1.3` (défaut `[TLSv1.2, TLSv1.3]`). Le bind loopback **reste** :
      l'authentification s'y ajoute, elle ne le remplace pas.
      *Vérif — le seul listener en clair est fermé* : le `CONTROLLER` était lié à `0.0.0.0:9093`,
      et « son port n'est publié nulle part » ne suffisait pas. Mesure depuis un conteneur voisin :
      `nc -z kafka-secure 9093` **réussit** avec `0.0.0.0`, **refuse** avec `localhost`, pendant que
      `19094` (SASL_SSL) reste joignable, que le conteneur reste `healthy` et que les 22 topics se
      listent toujours. Garde-fou ajouté : tout listener déclaré `PLAINTEXT` dans la carte des
      protocoles doit être lié au loopback — sabotage → 1 échec sur 10 tests, rapport FRAIS.
      *Limite assumée* : `eda-app` est un compte unique pour les six services. Il authentifie mais
      ne distingue personne, donc aucune ACL ne peut encore dire « payment-service n'écrit pas dans
      `shop.inventory.events.v1` » — c'est l'objet de P12-T5.
      Commits [0ec568c] et [64b9ef7].
      [ADR-009](adr/ADR-009-authentification-et-chiffrement.md).
- [x] **P12-T5** ACLs par service : chaque service n'écrit que sur ses topics. *(2026-12-31)*
      `StandardAuthorizer` de KRaft — les ACLs vivent dans le log de métadonnées, aucun stockage
      externe. Huit identités SCRAM amorcées au formatage (`admin`, `eda-app`, et une par service),
      le profil Spring dérivant l'utilisateur de `spring.application.name` : un fichier unique,
      six identités. 84 liaisons d'ACL posées par `infra/secure/create-acls.{sh,ps1}`.

      *Vérif — la même identité, quatre topics, trois réponses* (shipping-service, mesure au
      broker) : son propre topic **ACCEPTÉ**, le topic principal de order **REFUSÉ** (il ne fait
      que le consommer), la DLT de order **ACCEPTÉE** (il doit pouvoir y envoyer ses échecs), le
      topic de analytics **REFUSÉ**. Et `order-service` : `shop.order.events.v1` accepté,
      `shop.inventory.events.v1` refusé. `notification-service`, qui porte `/admin/dlt/replay` :
      sa propre DLT lisible, `shop.payment.events.v1.dlt` **refusée** — l'endpoint prend son topic
      en paramètre et n'en validait que la *forme*, c'est le broker qui le ramène à son périmètre.
      Enfin `eda-app`, authentifié et sans aucune ACL : **refusé partout**, démonstration la plus
      courte de la différence entre authentification et autorisation.

      *Vérif — la saga tourne sous ACLs* : six services démarrés en profil `lab,secure`, **zéro**
      `AuthorizationException`. Saga de compensation complète observée de bout en bout (paiement
      autorisé → stock indisponible → `OrderCancelled` → remboursement confirmé), donc quatre
      services écrivant chacun son topic. `analytics-service` : moteur Streams `RUNNING`, **7**
      topics internes créés sous ACL préfixée par `application.id`, **7** alertes de fraude
      publiées. *Reste non vérifié de bout en bout* : l'écriture de `shipping-service` par un
      `StockReserved` réel, l'outbox d'`inventory-service` portant 1 843 lignes bloquées depuis
      le 30/12 (condition d'environnement antérieure à cette tâche) — son droit d'écriture est en
      revanche mesuré directement ci-dessus.

      *Vérif — le listener du contrôleur a une identité* : en PLAINTEXT il authentifiait comme
      `User:ANONYMOUS`, et en faire un super-utilisateur aurait annulé la tâche. Passé en mTLS, son
      principal devient le **sujet complet** du certificat. Écrire `User:CN=localhost` fait refuser
      au broker l'accès à lui-même (`ClusterAuthorizationException ... needs CLUSTER_ACTION`, en
      boucle, puis sortie en code 1), sans que le message ne nomme ni le principal attendu ni celui
      qui a été calculé.

      *Garde-fou* : `SecureAclsWiringTest`, 8 tests, la matrice étant **dérivée des sources Java et
      des `application.yml`** et comparée au script dans les deux sens — une ACL en trop élargit en
      silence, une ACL manquante ne se voit qu'au premier usage du droit. **10 sabotages → 10
      attrapés**, rapports FRAIS, témoin et contrôle final verts. Le onzième n'existe pas : le
      sabotage du script PowerShell est d'abord passé au **vert**, l'en-tête du fichier citant
      `shop.fraud.events.v1` pour raconter une divergence passée — le garde-fou gardait sa propre
      documentation, quatrième occurrence de ce défaut après P11-T3, P11-T4 et P11-T6.
      *Limite assumée* : un seul mot de passe pour les six comptes — ce qui s'apprend ici est le
      cloisonnement par identité, pas la gestion de six secrets.
      [ADR-010](adr/ADR-010-acls-par-service.md). Commit [e88412b].

      **Correctif trouve en verifiant cette tache — l'outbox d'`inventory-service` etait figee.**
      La verification de bout en bout n'a pas pu observer l'ecriture reelle de `shipping-service` :
      **1 855 lignes** attendaient dans l'outbox d'`inventory-service` depuis le 30/12, `attempts`
      a **0**, donc jamais tentees — ni erreur, ni quarantaine, ni metrique, et le blocage
      journalise en **DEBUG**. Diagnostic : un `jstack` montre le thread `outbox-1` endormi dans la
      file de l'ordonnanceur avec 4,3 s de CPU sur 1 866 s, ce qui innocente d'un coup le tour
      bloque, le `@Scheduled` mort et le verrou, et ramene a la donnee. Cause : `aggregate_sequence`
      venait de `max(outbox.aggregate_sequence)` alors que la marque de progres vit dans
      **`outbox_progress`** — deux tables, deux durees de vie, et c'est la plus courte qui decide.
      Toute perte de lignes publiees (purge de P5-T5, nettoyage de laboratoire, `truncate` d'un
      test) fait redemarrer le compteur SOUS la marque, et l'index unique interdit d'ecrire la
      ligne attendue : l'agregat est bloque pour toujours. Mesure : progres a 6 pour SKU-9, plus
      petite ligne en attente a 1. L'amplificateur etait purement SQL — le lot est trie par
      `aggregate_id` et borne, donc un agregat bloque de 500 lignes remplissait seul les 100 places
      et **affamait les trois agregats sains sur cinq**. Et aucun test ne pouvait l'attraper : le
      `@BeforeEach` d'`OutboxPublisherIT` vide les deux tables **ensemble**, confondant par
      construction les deux durees de vie.
      *Remede en quatre pieces* : la sequence prend le `greatest` des deux sources ; le lot passe en
      tourniquet (`row_number` par agregat, tri par `(rang, aggregate_id)`) ; une sequence retombee
      sous la marque est desormais mise en **quarantaine avec un ERROR** — le blocage est deja
      definitif, la quarantaine le rend seulement visible par ce que l'indicateur de sante et
      l'alerte `EdaOutboxStuck` regardent deja — et la migration partagee `V5` repare les bases
      abimees, en levant d'abord la quarantaine que ce meme garde-fou pose **69 ms** apres le
      demarrage du contexte, sans quoi l'ordre des operations deciderait du resultat.
      *Verif* : **4 tests** ecrits avant le correctif, dont un echouait ; **2 sabotages -> 2
      attrapes**, chacun par son seul test, rapports FRAIS. Sur l'infra reelle, **1 855 lignes en
      attente -> 0** apres redemarrage, 10 601 publiees, zero agregat sous sa marque, zero ERROR.
      Build complet : **BUILD SUCCESS**, 11 modules, 5 min 54, **850 tests**, 0 echec — le garde-fou
      de chaque service fige la liste EXACTE de ses migrations, donc la `V5` a fait echouer quatre
      modules d'un coup, franchement, ce qui est exactement ce qu'on lui demande.
      Commit [`364d9e6`](../../../commit/364d9e6).

      **Suite, le 2026-12-31 — les deux dernieres lignes figees, d'une AUTRE cause.** Le controle
      final a laisse `orders` a `2 en attente | 2 en quarantaine`, que la `V5` ne touche pas, et
      c'est voulu : elle ne libere que ce que son propre motif a condamne. Ces deux-la etaient des
      `OrderPlaced` du 30/12 condamnes par l'ANCIEN budget de tentatives sur
      `TimeoutException : Topic shop.order.events.v1 not present in metadata` — la panne de broker
      de P11-T7 elle-meme, donc l'echec le plus transitoire qui soit, et precisement ce que la
      correction de P11-T7 a rendu non condamnable. Derriere chacun, l'`OrderCancelled` ecrit par le
      balayage d'expiration cinq minutes plus tard attendait : la commande etait annulee en base et
      **personne en aval n'en savait rien** — zero paiement, zero reservation, mesure a l'appui.
      *Libere a la main*, par un `update` filtrant sur le texte de la cause et sur
      `published_at is null`, la cause d'origine ayant d'abord ete verifiee disparue (l'indicateur
      `kafkaBroker` d'order-service rend le `clusterId` du broker securise). Resultat : les quatre
      lignes publiees en **98 ms**, chaque agregat dans l'ordre de ses sequences — le tourniquet
      sert a PRENDRE le lot, le retri de `OutboxPublisher` a le PUBLIER, et les deux se voient ici
      cote a cote. La saga a tout rattrape : autorisation puis remboursement en **93 ms**,
      `PaymentAuthorized` et `PaymentRefunded` publies, reservation `CANCELLED`, **zero expedition**.
      `orders` est a `0 | 0`.
      *Au passage, une conclusion fausse evitee de justesse* : `select order_id, status, amount,
      currency` rendait `AUTHORIZED`, donc « client debite, aucune compensation ». La ligne entiere
      dit l'inverse — `refund_id` et `refunded_at` sont renseignes. Le remboursement ne vit pas dans
      `status`, qui n'enregistre que la decision d'autorisation. Consigne dans CLAUDE.md §5.
      *Lacune restante, non traitee* : la quarantaine est **a sens unique**. Aucun chemin de reprise
      n'existe dans le code (`grep` sur `quarantined_at = null` : aucun site), alors que
      `/admin/dlt/replay` existe pour la DLT. Une ligne condamnee ne se recupere donc que par un
      `update` manuel sur la base — ce qui va pour un poste de developpement, pas pour le reste.

      **Lacune traitee le 2027-01-01 — `/admin/outbox`, le jumeau de `/admin/dlt` cote outbox.**
      Deux routes : `GET /admin/outbox/quarantined` pour **regarder** avant d'agir, et
      `POST /admin/outbox/requeue` pour reprendre une ligne. Declarees dans `OutboxConfiguration`,
      donc presentes dans les **quatre** services a outbox et nulle part ailleurs — recopier un
      controleur quatre fois est la facon connue de n'en corriger que trois.
      *Ce n'est pas une file d'attente*, et les **refus** sont le contenu du service : defaire une
      quarantaine republie un evenement metier. Quatre refus, dont le dernier justifie le service a
      lui seul — une ligne dont la sequence est retombee **sous la marque de progres** de son
      agregat serait re-condamnee au tour suivant, en 500 ms, par le garde-fou de
      `OutboxPublisher` : la reprendre donnerait a l'operateur une quarantaine qui « revient toute
      seule ». Ce controle se derive du **fait** (la marque), jamais du texte de `last_error` —
      une reprise ne doit pas dependre d'une chaine qu'un reformulage casserait.
      *Trois choix a expliquer.* `attempts` repart de **zero** : le budget mesure une duree de
      panne (P11-T7), le laisser a son plafond ferait re-condamner la ligne au premier echec, y
      compris transitoire. `last_error` est **efface** — une ligne de nouveau en attente qui porte
      une erreur ne se lit pas — mais la cause survit dans le rapport **et** dans un `WARN`, parce
      que republier des evenements est une action d'operateur. Et les codes de retour sont du
      contenu : **409** et non 400 pour un refus, la requete etant bien formee et l'**etat** seul
      l'interdisant ; confondre les deux ferait chercher l'erreur dans l'appel.
      *Verif* : **9 tests unitaires + 1 d'integration** ecrits avant le code, rouge franc d'abord ;
      **7 sabotages -> 7 attrapes**, rapports FRAIS, temoins et controles finaux verts. Deux ont
      demande une seconde passe, et c'est la partie instructive : ajouter un champ a la vue ne
      **compilait pas**, donc le premier verdict reposait sur un rapport **perime** (cinquieme
      route vers ce piege) ; et le garde SQL `and published_at is null` n'etait couvert par rien,
      le service refusant **avant** d'y arriver — il a fallu l'eprouver par un appel direct au
      depot. Sur le service reel, les cinq cas : `200` puis publication effective (`attempts` a 0,
      quarantaine levee, erreur effacee), `409 « deja publiee »`, `404`, `400 « id est
      obligatoire »`, et `409` nommant les deux chiffres de la marque.
      *Une maladresse, et ce qu'elle a prouve* : la ligne de demonstration portait un payload
      **recopie** d'une vraie commande, donc la reprise a republie un `OrderPlaced` reel. Rien n'a
      bouge — `decided_at` du paiement est reste au 30/12 : le `on conflict (order_id) do nothing`
      a refuse l'autorisation tardive, exactement comme la memoire d'annulation le promet.
      *Limite assumee* : aucune authentification, comme `/admin/dlt/replay`. Ce endpoint republie
      des evenements metier sur simple appel. **P12-T8** porte ce sujet.

      **Durcissement, le 2027-01-01**, apres revue : la route est desormais **absente par defaut**.
      Trois corrections. (1) `@ConditionalOnProperty("eda.outbox.admin.enabled")`, `matchIfMissing`
      laisse a `false` : suivre le precedent de `/admin/dlt` — garde par **rien** — aurait ajoute
      une seconde surface ouverte en comptant sur le bind loopback comme unique protection, or ce
      bind **n'isole deja pas des conteneurs** sur Docker Desktop (mesure en P11-T2). Le service
      de reprise, lui, reste toujours present : c'est la route HTTP qui est optionnelle, pas la
      capacite. (2) `limit` est borne des **deux** cotes (plafond 100) : le parametre vient de la
      requete, la methode charge chaque ligne en memoire puis les serialise, et un service bloque
      en porte des milliers. (3) `lastError` est **garde tel quel**, et l'exposition est consignee
      dans le javadoc de la vue : ce champ peut porter des fragments de donnee metier (une erreur
      Postgres cite la valeur fautive), mais il est la raison d'etre de la vue, et une troncature
      partielle serait l'assainisseur incomplet que §5 decrit comme pire qu'absent. La protection
      est le drapeau, puis l'authentification de P12-T8.
      *Verif* : 2 sabotages -> 2 attrapes, rapports FRAIS, dont `matchIfMissing = true` qui fait
      tomber **les deux** niveaux a la fois (le test de l'annotation dans `common-kafka` et
      l'absence du bean dans un vrai contexte Spring). Sur le service reel, sans le drapeau :
      **404** sur les deux routes, `/actuator/health/liveness` toujours **200**. Avec :
      **200**, et `?limit=101` -> **400 « limit doit etre entre 1 et 100 »**, `?limit=100` -> 200.
      Build complet vert, 11 modules, 5 min 40, **864 tests**.

      **Et la revue a decouvert un defaut qui n'etait pas le sien** : le test d'integration ecrit
      la veille etait **instable**, 2 echecs sur 10 executions, sur `requeued()` faux. Cause : cette
      classe fait tourner le `@Scheduled` de l'outbox pour de vrai (elle pose `poll-interval=200ms`
      sans annuler `initial-delay`, seule des quatre tests a contexte du service), et un tour
      publiait la ligne entre son ecriture et sa mise en quarantaine. Le symptome tombait trois
      lignes sous sa cause, et le test etait passe vert **quatre fois** avant d'etre declare fait.
      Corrige en faisant naitre la ligne condamnee en une seule instruction ; **6 essais sur 6**
      verts ensuite. Consigne en §5.
- [x] **P12-T6** Multi-broker (3 nœuds KRaft), `replication.factor=3`, `min.insync.replicas=2`. *(2027-01-01, commit [`da481a6`](../../../commit/da481a6122f6cfa48d5af403002e2ed60307fcbd))*
      *Vérif* : tuer un broker, le cluster reste disponible.

      Profil Compose `cluster` : `kafka-1`, `kafka-2`, `kafka-3`, noeuds 11/12/13 en mode combined
      (broker + controleur), ports `127.0.0.1:9101-9103`, volumes et identifiant de cluster
      propres. Il vit **a cote** du broker par defaut, qui garde ses donnees et ses 22 topics.
      Les reglages partages viennent d'une **ancre YAML unique** : trois blocs recopies auraient
      diverge, et la divergence serait invisible ici, `min.insync.replicas` etant applique par le
      **leader** de la partition — un seul noeud reste a 1 ne casse rien tant qu'il ne mene aucune
      partition, puis rend la garantie fausse au premier deplacement de leadership.
      Les deux scripts de topics acceptent desormais `KAFKA_REPLICATION_FACTOR` et `KAFKA_MIN_ISR`,
      **les deux**, defauts inchanges (1, et aucun minimum) : le piege des declarations paralleles
      a deja coute `shop.fraud.events.v1` en P9-T5.

      *Ce que la mesure a donne.* Cluster complet : RF 3, `min.insync.replicas=2`, ISR complet,
      leaders repartis sur 11/12/13. **Un noeud arrete**, les trois partitions tombent a 2 ISR,
      plus aucune n'est menee par le disparu, et 300 messages de plus partent en `acks=all` **sans
      une erreur** — 600 au total, 600 relus. Et la vraie verification, le service reel :
      `order-service` pointe sur les trois noeuds avec un broker mort repond **202 en 436 ms**,
      la ligne d'outbox 307 est publiee (`attempts=0`, aucune quarantaine), l'evenement est dans le
      topic **du cluster** (partition 1) et l'ancien broker mono-noeud n'a rien recu.

      *Reelection : 5,9 s apres un arret propre, 18,4 s apres un `kill`* — facteur 3, et c'est
      l'ecart entre un deploiement roulant et un plantage. D'ou la regle : un noeud a la fois, en
      attendant le retour de l'ISR.

      *La surprise, et elle vaut la tache a elle seule.* `acks=1` ne contourne pas
      `min.insync.replicas` : il change un **refus** en **invisibilite**. Sur un topic a
      `min.insync.replicas=3` avec ISR tombe a 2, `acks=all` rend `NOT_ENOUGH_REPLICAS` tout de
      suite, tandis qu'`acks=1` rend `producer_send_success` aux offsets 4 et 5 — pendant que
      `kafka-get-offsets` annonce le topic **vide** et qu'un consumer en lit **zero**. Le high
      watermark n'avance pas sous le minimum d'ISR. Le noeud revient, ISR a 3 en 6,3 s, HW a 6,
      les six records apparaissent : rien n'etait perdu, tout etait en attente. Deux instruments
      se contredisaient, et le plus courant — `kafka-console-producer` — ne disait **rien du tout**
      (code 0, aucune ligne). Consigne en CLAUDE.md §5, avec le corollaire de methode : on ne peut
      **pas** observer `min.insync.replicas=2` mordre sur trois noeuds combines, perdre deux noeuds
      emportant le quorum au meme instant.

      *Garde-fou* : `ClusterProfileWiringTest`, 5 tests derives des **fichiers** (reglages partages
      en un exemplaire, ecart RF / min ISR, les trois votants, tout port sur `127.0.0.1`,
      symetrie des deux scripts). **6 sabotages -> 6 attrapes**, chacun par son seul test, rapports
      FRAIS — dont le defaut realiste : un seul noeud qui garderait `min.insync.replicas=1`.
      Build complet vert, 11 modules, 5 min 18, **869 tests**.
- [x] **P12-T7** `docs/patterns/12-prod-readiness.md` : six reglages, et dans chacun deux moities
      qui doivent s'accorder. *(2027-01-01, commit [`889b3c8`](../../../commit/889b3c8f2e392c951db6b60507c43113dac920be))*

      La fiche est batie sur la these que la phase a degagee : **chaque reglage de production est
      une paire dont les deux moities doivent s'accorder, le defaut de Kafka est toujours la moitie
      qui dit « disponible » plutot que celle qui dit « sur », et lorsque les deux se contredisent
      rien ne le signale.** Six sections, une par paire, dans l'ordre ou la phase les a rencontrees :
      `partitions` / `concurrency` (P12-T1), `compact` / la **cle** du record (P12-T2),
      strategie d'assignation / `heartbeat.interval.ms` (P12-T3), authentification / bind (P12-T4),
      `authorizer.class.name` / `allow.everyone.if.no.acl.found` (P12-T5), et le triplet
      `replication.factor` / `min.insync.replicas` / `acks` (P12-T6).

      Chaque section porte le **chiffre mesure**, parce que dans ce domaine un raisonnement sans
      mesure se retourne une fois sur deux — et la phase en a retourne trois. Puis les sections
      habituelles : ce que seule une panne montre, comment le casser, comment verifier (commandes
      reelles, plus les six garde-fous derives des fichiers), les pieges payes, et ce que la phase
      ne couvre pas. Elle se termine sur l'avertissement de methode que la phase a le plus cher
      paye : trois affirmations de ce depot ecrites « mesure a l'appui » se sont revelees fausses,
      le chiffre existant a chaque fois mais se rapportant a autre chose.

      *Verif* : 439 lignes, 12 sections, 4 tableaux, les trois liens internes
      ([01](patterns/01-partitions-cles-groupes.md), [03](patterns/03-garanties-producer.md),
      [11](patterns/11-observabilite.md)) pointent sur des fichiers existants. Trois corrections
      apres relecture, toutes sur des faits verifiables plutot que sur la prose : le fichier de
      proprietes de l'administrateur est `/tmp/acl-admin.properties` et non `/tmp/admin.properties`,
      `kafka-acls.sh --list | wc -l` ne compte pas des liaisons mais des lignes, et
      `TopicPartitionCoherenceTest` compare **trois** declarations paralleles et non deux.
- [x] **P12-T8** Authentifier `POST /orders` : `customerId` lu dans le jeton et non dans le
      corps, prix lu dans un catalogue côté serveur et non fourni par le client.
      *Vérif* : un POST qui annonce un autre `customerId` ou un prix arbitraire est rejeté.
      Origine : revue de sécurité du commit `685cefd`, limites assumées en phase 1 (cf.
      javadoc de `PlaceOrderRequest`). *(2027-01-01, commit [`cf7be44`](../../../commit/cf7be44b0adc277c91d2c79e31e16bd70fb3820e))*

      **Ajout du 2026-12-25 — `GET /orders/{id}` entre dans le périmètre de cette tâche.** Revue de
      sécurité du commit `54805fd` (P8-T5), signalée MEDIUM puis HIGH : *Missing authorization
      (IDOR / BOLA, CWE-639)*. Le endpoint lit la projection par identifiant **sans vérifier à qui
      la commande appartient**, et rend `customerId` dans sa réponse.

      *Ce qui limite la portée, sans supprimer le défaut* : le service est lié au **loopback**
      (CLAUDE.md §1), donc seul un processus de cette machine atteint le port ; `orderId` vaut
      `"order-" + UUID.randomUUID()`, donc l'énumération est impraticable — mais un identifiant
      **fuit** par mille chemins (une URL, un log, Kafka UI, un message de DLT), et c'est
      exactement le mode d'exploitation d'un IDOR ; et aucune configuration CORS n'existe dans le
      dépôt, donc une page malveillante peut déclencher la requête sans pouvoir **lire** la réponse.

      *Pourquoi la correction n'est pas faite ici* : il n'y a aucune identité d'appelant à comparer.
      Filtrer sur un `customerId` lu dans un en-tête ou un paramètre serait **pire que rien** — une
      autorisation que le client choisit lui-même n'est pas une autorisation, et elle donnerait
      l'apparence d'un contrôle là où il n'y en a aucun. Le correctif suppose un
      `SecurityFilterChain` et un jeton, soit précisément cette tâche.

      *Forme attendue du correctif* : exiger l'authentification sur `/orders/**`, puis filtrer la
      projection sur le `customerId` **du jeton**, en rendant le **même 404** pour une commande
      absente et pour une commande d'autrui — sans quoi la réponse révélerait l'existence de la
      commande. La bonne nouvelle est que le 404 de P8-T5 est déjà ambigu **par conception** : le
      filtre d'appartenance s'y glisse sans changer un mot du contrat.
      *Vérif à ajouter* : un `GET` authentifié sur la commande d'un autre client rend 404, pas 403.

      **Ajout du 2026-12-26 — l'exposition est devenue RÉELLE, et la note ci-dessus ne le disait
      pas.** Tout ce qui précède a été écrit alors que `order_events` était **vide** : la projection
      n'avait aucune ligne, et `GET /orders/{orderId}` rendait 404 pour **toutes** les commandes.
      L'IDOR était donc décrit correctement et **inerte**. Depuis P8-T10 (commit
      [`c66f597`](../../../commit/c66f597)), chaque `POST /orders` alimente la projection, et le
      endpoint rend 200 avec `customerId`, le montant et le statut. Vérifié en vrai :
      `{"orderId":"order-1e4dc5ff-…","customerId":"customer-live","status":"PENDING_PAYMENT",…}`.

      Rien du raisonnement n'est invalidé — le correctif reste l'authentification, donc cette tâche —
      mais la **priorité** change : ce n'est plus un défaut décrit sur un endpoint qui ne répond
      jamais. Signalé à nouveau par la revue de sécurité du commit `c66f597`, à juste titre.

      *Ce qui a été écarté, et pourquoi* : la revue propose de retirer `customerId` de la réponse, ou
      de mettre le endpoint derrière le profil `lab`. Les deux défont du travail livré — le contrat
      de `OrderSummaryResponse` et ses tests pour le premier, tout l'objet de P8-T5 pour le second —
      et aucun des deux n'est une autorisation. S'y ajoute la raison déjà retenue en **P12-T9** :
      fermer **un** des sept endpoints non authentifiés autrement que les six autres donne une
      fausse sécurité. La mitigation qui tient reste le **loopback** (`address:
      ${SERVER_ADDRESS:127.0.0.1}`, vérifié en place le 2026-12-26).
      **Livre le 2027-01-01.** Deux moities, et la seconde n'etait pas dans le titre.

      *L'identite.* `order-service` et `notification-service` refusent par defaut
      (`anyRequest().authenticated()`), jeton JWT **HS256 a secret partage** — il n'y a pas de
      serveur d'autorisation ici, et le prix est ecrit en toutes lettres dans
      `ApiSecurityConfiguration` comme dans `mint-token.ps1` : **qui peut verifier peut signer**,
      donc ce secret est une cle d'administration et le defaut de laboratoire est dans le depot.
      Le service **refuse de demarrer** avec ce secret si `server.address` quitte le loopback ;
      sinon il avertit. `/admin/**` exige le role `admin`, pose **avant** `anyRequest()`.
      Le refus par defaut a ete prefere a une liste d'endpoints proteges pour une raison mesuree
      ailleurs : c'est exactement le defaut d'`allow.everyone.if.no.acl.found` cote broker (P12-T5),
      qui ne couvre plus que ce qu'on a oublie des qu'on commence a s'en servir.

      *Le prix.* `customerId` et `unitPrice` sont **retires** du corps, pas compares : un champ
      ignore est un mensonge silencieux. `POST /orders` lit le `customerId` dans le **sujet du
      jeton** et le prix dans la table `product` (migration `V106`, dix articles amorces au prix
      modal de l'historique). Un article inconnu ou retire est **refuse** en 400, jamais tarife
      zero ; une commande qui melange deux devises est refusee **en entier**. La donnee justifiait
      la tache a elle seule : `select sku, min(unit_price), max(unit_price) from order_line group
      by sku` rendait **SKU-1 vendu de 9,00 a 600,00**, SKU-2 de 5 a 20, SKU-3 de 10 a 30.

      *L'IDOR de `GET /orders/{id}`* (l'ajout du 2026-12-25 ci-dessus) est ferme lui aussi, et c'est
      la moitie qu'on oublie : la lecture filtre sur l'appartenance et rend le **meme 404** pour une
      commande absente et pour celle d'autrui. Un 403 aurait ete l'aveu exact que l'IDOR cherche.
      L'extraction d'identite vit dans une classe **unique** (`CallerIdentity`), les deux cotes de
      CQRS en ayant besoin — deux copies auraient diverge, comme les scripts de topics en P9-T5.
      Piege paye au passage : un `@ExceptionHandler` est **local a son controleur**, donc le meme
      type leve par deux controleurs a besoin de deux handlers ; sans le second, un jeton au sujet
      inexploitable sortait en 500 et la faute semblait au service.

      *Verif sur le service reel*, order-service relance, `V106` appliquee, jeton frappe par
      `infra/secure/mint-token.ps1` — **13 cas sur 13** :

      | verification | attendu | obtenu |
      |---|---|---|
      | `POST /orders` sans jeton | 401 | 401 |
      | `POST /orders` avec jeton client | 202 | 202 |
      | corps portant `customerId` | 400 | 400 |
      | corps portant `unitPrice` | 400 | 400 |
      | SKU inconnu | 400 | 400 |
      | devise hors catalogue | 400 | 400 |
      | `/admin/**` avec jeton client | 403 | 403 |
      | `/admin/**` avec jeton admin | 405 | 405 |
      | `GET /orders/{id}` sans jeton | 401 | 401 |
      | `/lab/producer/one` sans jeton | 401 | 401 |
      | `/actuator/health` sans jeton | 200 | 200 |
      | `/actuator/prometheus` sans jeton | 200 | 200 |
      | `/actuator/env` sans jeton | 401 | 401 |

      Et la preuve est **en base**, pas seulement dans les codes de statut : la commande nee du
      jeton `customer-p12t8` porte `customer_id = customer-p12t8` et `unit_price = 80.00`, soit le
      prix du catalogue pour SKU-4, **alors que le client en demandait 0,01** ; et `select count(*)
      from orders where customer_id = 'victime'` rend **0**. Le `status` seul n'aurait rien prouve :
      §5 a deja coute une conclusion inversee pour une projection trop etroite.

      *Garde-fous, et ce qu'ils ont coute.* `ApiSurfaceAuthenticationTest` derive la liste des
      routes du **registre des mappings** et exige que chacune refuse un appel sans jeton, sauf une
      liste nommee — une liste figee ne verrait pas la route ajoutee demain. Il repose sur un fait
      de Spring Security : la chaine de filtres s'execute **avant** le dispatch, donc un GET non
      authentifie sur une route POST rend 401 et non 405, ce qui permet de sonder toute la surface
      avec un seul verbe. `JdbcProductCatalogIT` eprouve le `and active` du SQL contre une **vraie
      base**, ce qu'un faux en memoire ne peut pas faire. Et un test porte un **vrai jeton signe**,
      parce que le post-processeur `jwt()` court-circuite le decodeur : sans lui, supprimer le
      `JwtAuthenticationConverter` ne cassait **aucun** test.

      **11 sabotages, 11 attrapes.** Deux lecons de methode, toutes deux deja consignees ailleurs et
      repayees ici. Les sabotages 3 et 4, poses dans `common-kafka`, ont d'abord rendu un verdict
      juste sur une **preuve absente** : le reacteur s'arrete sur le module en echec, order-service
      est saute, et ses rapports restent ceux du run precedent — relances en ne ciblant que les
      tests d'order-service, ils donnent **19 echecs sur 25** et 2 sur 25. Et le sabotage du prefixe
      de role a **corrige une affirmation fausse de CLAUDE.md** : `hasRole("ROLE_admin")` ne cherche
      pas `ROLE_ROLE_admin` en silence, il fait **echouer le demarrage** sur un `Assert.isTrue`
      explicite — les 19 echecs sont tous les tests a contexte. Le piege silencieux est le voisin,
      la revendication lue par le convertisseur, et celui-la n'a fait tomber **qu'un seul test sur
      28**.

      *Ce que le build complet a ajoute, et qu'aucun test cible n'avait vu.* Deux garde-fous
      existants ont mordu, tous deux a l'execution du reacteur entier. `JdbcOrderSagaStoreIT`
      epingle la liste **exacte** des migrations appliquees et a refuse `V106` — c'est son travail,
      deja exerce par `V103` en P8-T1, et il ne peut se voir qu'en IT puisqu'il part d'une base
      vierge. Et `SagaEndToEndIT` — le seul appelant de `POST /orders` **dans le build** — est tombe
      en **401**, franchement : il lance quatre vrais services et poste sans jeton. Corrige en
      frappant un HS256 en dix lignes de JDK (ce module ne peut pas lire `LAB_SECRET`, de portee
      paquet) et en amorcant le **prix** de `SKU-E2E-VIDE` a cote de son stock — le stock vit dans
      la base d'inventory, le prix dans celle d'order, et c'est tout le sujet de la tache. Les deux
      tests repassent, la compensation comprise. Build complet : **903 tests, 0 echec**, rapports
      tous frais (32 a 385 s). Piege d'outillage au passage : la tache de fond a rendu **1** alors
      que Maven rendait `CODE=0`, `tail` ayant bute sur un octet non-UTF-8 du journal — lire le code
      de sortie de Maven, pas celui du dernier maillon du tube (meme famille que `docker ps | head`).

      *Trois constats de la revue de securite du commit `cf7be44`, dont deux etaient reels.*
      (1) **Le nom de la variable d'environnement etait faux** : le service lie
      `eda.security.jwt.secret`, donc `EDA_SECURITY_JWT_SECRET`, alors que le message d'erreur et
      `mint-token.ps1` annoncaient `EDA_JWT_SECRET` — qui se lie a `eda.jwt.secret`, que personne
      ne lit. Le script la lisait, lui : un operateur qui l'aurait posee aurait signe avec le
      nouveau secret pendant que le service verifiait avec l'ancien, soit **tous les jetons en
      401** et le service annoncant toujours le secret de laboratoire. Corrige en **derivant** le
      nom de la propriete, avec un test qui lit le script. (2) **`/lab/**` et `/stats/**` n'etaient
      que `authenticated()`** : le premier ecrit des evenements **arbitraires** dans les topics
      metier — donc peut falsifier les preuves de ce depot — et `/stats/reset` efface des compteurs
      lus ensuite comme des faits. Passes sous le role `admin` (`OPERATOR_ROUTES`), avec un test
      par route au point d'usage. L'objection « le secret est dans le depot, donc un jeton admin
      est a la portee de tous » est juste et ne change rien : c'est le raisonnement refuse cote
      broker en P12-T5 a propos d'`allow.everyone.if.no.acl.found`. (3) **La cle de laboratoire en
      dur** est le compromis assume de la tache, enonce au meme endroit qu'elle. La suggestion
      forte de la revue — ne pas **deduire** la surete de `server.address` mais exiger un profil
      explicite — est juste sur le fond et reportee a **P12-T9** : elle change le contrat de
      demarrage des six services. Build apres correction : **907 tests, 0 echec**.

      *Ce que cette tache ne couvre pas.* Les quatre autres services (`payment`, `inventory`,
      `shipping`, `analytics`) n'ont **aucune** chaine de filtres : c'est P12-T9. Le CSRF est
      desactive ici — un jeton `Authorization` n'est jamais joint automatiquement par un navigateur
      et la session est sans etat —, ce qui ne regle pas P12-T9 pour autant. Et les scripts
      d'experience des phases 1 a 4 (`p1-t4`, `p1-t5`, `p1-t6`, `p1-t7`, `p11t7`) appellent
      `POST /orders` sans jeton : ils devront en porter un pour etre rejoues. Rien ne les exerce,
      donc rien ne le signalera — contrairement a `SagaEndToEndIT`, qui l'a dit des le premier build.
      Signale, pas reecrit.

- [x] **P12-T9** Fermer le CSRF sur les endpoints qui écrivent dans Kafka sans authentification. *(2027-01-01)*
      *Vérif* : une requête sans l'en-tête convenu est rejetée en 403, et un test le prouve par
      endpoint — un en-tête ajouté à moitié ne casse rien et ne se voit nulle part.

      **La surface**, telle qu'inventoriée le 2026-12-25 — sept endpoints changent un état, aucun
      n'est authentifié :

      | Endpoint | Profil | Effet |
      |---|---|---|
      | `POST /lab/producer/{burst,one}` | `lab` | écrit dans le topic **métier** `shop.order.events.v1` |
      | `POST /lab/transactions/hang` | `lab` | **fige le LSO** d'une partition jusqu'à expiration |
      | `POST /lab/eos/{produce,sweep,read}` | `lab` | des centaines de milliers de records par appel |
      | `POST /admin/dlt/replay` | **toujours actif** | republie des messages de DLT dans les topics métier |
      | `POST /orders` | **toujours actif** | crée une commande, démarre la saga — couvert par P12-T8 |
      | `POST /admin/projections/order-summary/rebuild` | **toujours actif** | purge et reconstruit la projection de lecture (ajouté en P8-T6) |

      **Sur le septième, ajouté le 2026-12-25** : il purge une table, donc il est en `POST` et un
      test vérifie que le `GET` est refusé **avant** tout effet. Purge et reconstruction tiennent
      dans une seule transaction : un appel abusif ne laisse jamais la projection vide, au pire il
      la réécrit à l'identique. Et la projection ne contient rien qui ne soit dérivé de
      `order_events` — c'est une nuisance de charge, pas une perte de données.

      **Ce qui est déjà vrai, et qui limite la portée sans supprimer le défaut** : aucune
      configuration CORS permissive dans le dépôt, donc les réponses ne sont pas lisibles en
      cross-origin — l'exposition est en **écriture seule**, pas en exfiltration. **Précision du
      2026-12-25** : cette phrase vaut pour le CSRF, c'est-à-dire pour ce qu'un **navigateur** peut
      faire. Elle ne vaut pas pour l'API dans son ensemble depuis que `GET /orders/{id}` existe —
      tout processus de cette machine y lit une commande, `customerId` compris, sans
      authentification. Cette lecture-là relève de **P12-T8**, pas d'un en-tête anti-CSRF, qui ne
      protégerait rien ici. Et tout est lié au
      loopback (`server.address`, CLAUDE.md §1), donc la page malveillante doit être ouverte dans un
      navigateur **de cette machine** — ce qui est précisément le cas du navigateur du développeur.

      **Pourquoi ce n'est pas urgent, et pourquoi ça ne doit pas être oublié** : un formulaire
      auto-soumis vers `http://localhost:8093/lab/eos/sweep` suffit à saturer le broker local, et
      vers `/lab/transactions/hang` à bloquer une partition pour 30 s. C'est une nuisance de poste de
      développement, pas une fuite de données. Mais `POST /admin/dlt/replay` n'est **pas** derrière
      le profil `lab` : celui-là republie de vrais messages dans de vrais topics métier.

      **Remède prévu** : un en-tête obligatoire qu'une requête *simple* cross-site ne peut pas poser
      (`@PostMapping(value = "...", headers = "X-Lab-Request")`), posé par les scripts
      d'`infra/experiments/`, ou un refus sur `Sec-Fetch-Site`. À faire sur **tous** les endpoints à
      la fois : le faire sur un seul donnerait une fausse sécurité.

      **Déjà corrigé, à ne pas refaire** : `GET /stats/reset` changeait un état et était donc
      déclenchable par une simple balise `<img>` — aucune protection CSRF classique ne couvre un GET.
      Passé en `POST` le 2026-12-25 (commit [`7be3876`](../../../commit/7be3876)), avec un test qui
      assert les deux moitiés.

      Origine : revue de sécurité automatique du commit [`6f99830`](../../../commit/6f99830) (P7-T5).
      Le signalement portait sur `/lab/eos` seul ; l'inventaire ci-dessus montre qu'il concerne toute
      la surface et **pré-existe** à la phase 7.

      **Livre le 2027-01-01 par [`72a694b`](../../../commit/72a694b), et la reponse n'est pas
      celle que l'enonce prevoyait.**

      *Le CSRF n'a rien a proteger ici, et ce n'est pas une dispense.* Une attaque CSRF repose sur
      une credential **ambiante**, que le navigateur joint tout seul. Verifie plutot qu'affirme :
      aucun `CookieCsrfTokenRepository`, aucun `formLogin`, aucun `httpBasic`, aucune configuration
      CORS, et la politique de session est `STATELESS`. L'identite voyage dans `Authorization`, que
      le navigateur ne joint jamais de lui-meme et qu'une requete **simple** cross-site ne peut pas
      poser — l'ajouter declenche un pre-vol, qu'aucune configuration CORS n'autorise ici.
      Autrement dit « l'en-tete convenu » que cette tache devait ajouter **existe deja** : c'est
      `Authorization`, et il est verifie cryptographiquement plutot que seulement present. La seule
      difference avec l'enonce est le code rendu, **401** et non 403. Un `X-Lab-Request` en plus
      n'aurait rien ferme de nouveau, et aurait donne une seconde chose a oublier a moitie. Ce qui
      doit etre garde, en revanche, ce n'est pas le `csrf.disable()` : c'est la politique
      `STATELESS` et l'absence de CORS, sans lesquelles le raisonnement tombe.

      *Les six services portent la meme chaine.* `payment` et `shipping` n'ont aucun controleur et
      la recoivent quand meme : leurs endpoints d'actuator `metrics` et `info` exigent desormais un
      jeton — `metrics` enumere les noms de metriques, donc les topics et les groupes de consumers.
      `/stores/**` (les state stores d'`analytics-service`) passe sous le role `admin` : ces
      agregats portent sur les commandes de **tous** les clients, rafales par `customerId`
      comprises, et un agregat n'est pas moins sensible que ses termes — l'ouvrir a tout porteur de
      jeton aurait refait l'IDOR de `GET /orders/{id}` en plus large.

      *Le secret de laboratoire exige maintenant DEUX conditions.* La revue de P12-T8 avait raison
      sur le fond : le garde-fou **deduisait** une intention d'un reglage voisin — « le service
      ecoute sur 127.0.0.1, donc il est d'accord pour signer avec une cle publiee sur GitHub ». Il
      faut desormais un opt-in explicite (`eda.security.jwt.allow-lab-secret: true`, une ligne par
      service, visible dans un diff) **et** le bind loopback ; accepter une cle publique n'est pas
      accepter de l'exposer. Le `@Value` du secret n'a plus **aucune** valeur par defaut : sans
      secret ni opt-in, le service **ne demarre pas**.

      **Revue de securite du commit, et une phrase de ce rapport a corriger.** J'ai ecrit que
      l'opt-in est « visible dans un diff » ; c'est vrai et c'est tout ce qu'il est, parce que la
      ligne vit dans l'`application.yml` **de base** des six services, donc elle est posee une fois
      pour toutes dans le depot. Un deploiement qui oublierait son secret ne rencontrerait pas le
      refus de demarrer : il rencontrerait le **garde-fou du bind**, qui est la seule protection
      operationnelle ici. L'opt-in, lui, ne fait que rendre le choix lisible. C'est assume pour un
      depot pedagogique dont chaque commande de CLAUDE.md §3 doit demarrer sans une variable
      d'environnement — mais il ne faut pas lui preter plus que cela, et le rapport le faisait.

      *Ce que la revue a trouve de reellement exploitable, en revanche, est corrige* : un secret
      **declare mais vide** retombait en silence sur la cle du depot. Le `@Value` rend la meme
      chaine vide qu'une propriete absente, donc les deux cas etaient traites pareil — alors qu'une
      propriete absente veut dire « personne n'a configure ce service » et une propriete presente
      et vide veut dire « quelqu'un a voulu poser un secret et sa valeur s'est perdue en route » :
      substitution non resolue, secret monte vide par l'orchestrateur, ligne
      `EDA_SECURITY_JWT_SECRET=` sans rien derriere. C'est un fail-open sur le chemin meme de celui
      qui croyait avoir configure, donc la famille du **nom de variable faux** de P12-T8.
      `Environment.containsProperty` separe les deux cas, liaison relachee comprise. Deux tests, et
      le second compte autant que le premier : durcir le cas « vide » sans garder le cas « absent »
      ferait echouer tous les lancements de §3 d'un coup. Eprouve par deux sabotages, **2 sur 2**
      — la garde neutralisee fait tomber 1 test, la garde inversee en fait tomber 4.

      **La cle en dur a ete supprimee le 2027-01-01 par [`8c2a99c`](../../../commit/8c2a99c), et non seulement encadree.** Le secret de
      laboratoire est desormais tire au hasard **par poste** (`LabSecretFile`) : 32 octets de
      `SecureRandom`, encodes en base64url, ecrits dans `infra/secure/jwt-secret` — 43 octets, sans
      saut de ligne final — a cote des certificats du profil securise, ignores par git pour la meme
      raison. `mint-token.ps1` lit ce meme fichier. Plus rien de publie dans ce depot ne permet donc
      de signer un jeton `admin`, et le laboratoire demarre toujours sans une seule variable
      d'environnement, ce que chaque commande de §3 suppose.

      *Le cout de la cle en dur se lisait a ses copies.* En la retirant, elle est apparue en **cinq**
      exemplaires — la configuration, `OrderApiSecurityTest`, `SagaEndToEndIT`, `mint-token.ps1` et
      un javadoc — et le javadoc de `SagaEndToEndIT` **disait** recopier faute de pouvoir importer :
      la constante etait de portee paquet, et l'ouvrir aurait donne a tout le depot un acces direct
      a la cle. La sortie n'est ni la recopie ni l'ouverture : publier le **NOM** de la propriete
      (`SECRET_PROPERTY`, qui n'est pas un secret) et faire voyager la valeur par la configuration.
      `saga-e2e` tire maintenant son propre secret et le passe en argument a ses six processus, ce
      qui eprouve en prime le chemin du secret configure plutot que celui du repli.

      *Ce que le fichier doit garantir, et qui ne va pas de soi.* Les six services demarrent souvent
      ensemble : deux qui generent chacun leur cle au meme endroit laisseraient un jeton frappe pour
      l'un rejete par l'autre, en 401, sans que rien ne nomme la cause. D'ou un deplacement atomique
      **sans** `REPLACE_EXISTING`, qui donne au perdant la seule conduite juste — relire la cle du
      gagnant. C'est la forme du `on conflict do nothing` suivi d'une relecture, dont P7-T6 a mesure
      qu'elle est fiable par construction. Huit lecteurs concurrents obtiennent une seule cle. Un
      fichier present mais **vide** est refuse au lieu d'etre remplace, pour la meme raison que la
      propriete declaree a vide. Et les blancs de bordure sont nettoyes des deux cotes (`.strip()`
      en Java, `.Trim()` en PowerShell) : c'est ce qui accorde les deux lecteurs, et l'ecriture ne
      pose deliberement aucun saut de ligne.

      *Verifie sur le service reel*, `order-service` relance, **5 cas sur 5** : un jeton frappe
      depuis le fichier passe (404 sur une commande inexistante), l'**ancienne cle publiee du depot**
      rend desormais **401**, un appel sans jeton 401, `/actuator/health` 200, et le jeton du fichier
      sur `/admin/**` 403 faute du role. La rotation a ete eprouvee elle aussi : fichier supprime,
      service redemarre, cle differente, generation journalisee une fois, jeton d'avant **401** et
      jeton d'apres accepte — le javadoc promet une rotation faite a la main, et c'en est une.

      **9 sabotages, 8 attrapes, et le neuvieme est une limite a connaitre.** Sont attrapes : le
      deplacement qui ecrase au lieu d'echouer (la course), le fichier vide remplace en silence, la
      longueur minimale non verifiee a la lecture, les blancs non nettoyes, un saut de ligne final
      ecrit, une cle tiree sous le plancher de HS256, l'emplacement par defaut sorti du dossier
      ignore, et la cle publiee reintroduite en **litteral nu**. Le neuvieme — la meme cle
      reintroduite **concatenee** — passe au vert, et aucune sonde textuelle ne peut faire autrement.
      C'est assume parce que les deux formes n'ont pas le meme auteur : un retour accidentel s'ecrit
      en litteral, et ce test l'a prouve en se declenchant **deux fois** sur des javadoc pendant son
      propre developpement ; un retour concatene est une dissimulation deliberee. Au passage, ces
      deux declenchements ont montre qu'un garde-fou d'**absence** ne doit surtout pas retirer les
      commentaires avant d'asserter — le remede de P11-T3, qui vaut pour un garde-fou de presence,
      serait ici un angle mort. On concatene l'aiguille, et la sonde reste stricte.

      **Seconde revue de securite, sur le commit du secret par poste : deux constats, deux
      traites** ([`6973f95`](../../../commit/6973f95)). (1) *La remontee jusqu'a un `.git` ne trouve pas « le depot », elle trouve UN
      depot.* Un repertoire personnel versionne est un ancetre porteur de `.git`, et une resolution
      lancee hors du projet s'y serait arretee en designant un chemin plausible, ailleurs — deux
      services partis de deux repertoires auraient alors signe avec deux cles, pour un **401 sur un
      jeton frappe a l'instant**, sans que rien ne nomme le chemin. `resolveRoot` exige desormais
      un marqueur propre au projet en plus du `.git` (le `pom.xml` racine et son `artifactId`), et
      trois tests le tiennent : un faux ancetre porteur d'un `.git` et d'un autre `pom.xml` est
      ignore, la vraie racine est reconnue, et le marqueur correspond bien au pom de ce depot —
      sans ce troisieme, les deux premiers seraient vrais d'un marqueur imaginaire. Deux sabotages,
      deux attrapes. (2) *L'echec de restriction des droits etait journalise en DEBUG*, donc
      invisible : il passe en WARN, en nommant ce qui reste protege et ce qui ne l'est pas. Une ACL
      Windows proprietaire-seul a ete ecartee sciemment — une ACL a moitie juste se lit comme une
      bonne et pourrait rendre le fichier illisible par les services eux-memes ; ce point-la n'est
      donc pas garde par un test, et c'est dit plutot que sous-entendu.

      *Effet de bord assume* : les contextes `@SpringBootTest` construisent le vrai bean, donc un
      `./mvnw test` cree le fichier dans le depot. Il est ignore par git, et c'est ce qu'un poste de
      developpement a de toute facon — le laboratoire est d'ailleurs utilisable juste apres un
      build. Les tests unitaires de `LabSecretFile`, eux, visent un `@TempDir` : un test qui ecrirait
      a l'emplacement par defaut dependrait de ce qu'un lancement precedent a laisse.

      *Le garde-fou est un contrat partage, pas six copies.* L'enonce demandait qu'« un en-tete
      ajoute a moitie » se voie ; six copies d'un test sont exactement la forme ou une protection
      s'applique a cinq services sur six en silence. `ApiSurfaceAuthenticationContract` vit dans le
      **test-jar** de `common-kafka` — une **interface** a methodes `default`, parce que
      `analytics-service` fait deja heriter ses tests d'`OfflineStreamsTest` et que Java n'a qu'un
      parent. Six implementations d'une quinzaine de lignes, 36 tests.

      *Verifie sur les services reels*, inventory et analytics relances, jetons signes par
      `mint-token.ps1` — **14 cas sur 14** : `/lab/eos/produce` et `/lab/transactions/hang` rendent
      401 sans jeton et **403** avec un jeton de client ; `/stores/stock` de meme, et 200 avec un
      jeton admin ; `/actuator/metrics` 401 sans jeton et 200 avec ; `/actuator/health` et
      `/actuator/prometheus` restent ouverts. Ces cas-la comptent plus que les tests MockMvc : le
      post-processeur `jwt()` **court-circuite le decodeur**, donc lui seul ne prouve rien d'un
      jeton reellement signe.

      **9 sabotages, 9 attrapes — apres correction, et c'est la campagne qui a paye.** Premiere
      passe : **5 sur 8**. Les trois echecs etaient tous des defauts du garde-fou, pas du code.
      (1) et (2) : le test de comportement **selectionnait** les routes a controler en les
      confrontant a `OPERATOR_ROUTES`, donc il tirait sa liste de la chose meme qu'il verifiait —
      retirer `/lab/**` ne le faisait pas echouer, il cessait de regarder ces routes. C'est la
      tautologie de `SchemaCoherenceTest` (P9-T5) sous une forme que le nom ne trahit pas, et elle
      portait sur exactement le defaut que le test nommait. (3) : la valeur par defaut d'un `@Value`
      vit dans une **chaine d'annotation**, donc les trois tests qui appellent le decodeur en lui
      passant `allowLab` en argument restaient verts quand ce defaut passait a `true`. Corriges par
      une liste par service (dans un **autre fichier** que la regle, ce qui lui permet de la
      contredire), par un test que ces routes existent vraiment — une route inexistante sous un
      prefixe d'operateur rend 403 elle aussi — et par un test de l'annotation **par reflexion**.
      Un neuvieme sabotage, « la liste nomme une route qui n'existe pas », a ete ajoute et mord.

      *Piege trouve en ecrivant le contrat, avant tout sabotage* : `requestMappingHandlerMapping`
      ne contient **pas** les routes de l'actuator (elles vivent dans
      `WebMvcEndpointHandlerMapping`). Pour `payment` et `shipping`, sans controleur, la liste
      sondee est donc **vide** et « aucune route joignable sans jeton » devient trivialement vrai —
      le trou de `containsAll` sur un ensemble vide, par un autre chemin. D'ou la sonde hors
      registre, vraie meme sans le moindre controleur.

---

## Phase 13 — Synthèse & restitution

- [ ] **P13-T1** Index de tous les patterns dans `docs/patterns/README.md`.
- [ ] **P13-T2** Fiche de révision : chaque pattern en 5 lignes, problème → solution → piège.
- [ ] **P13-T3** Antipatterns rencontrés et pourquoi ils échouent.
- [ ] **P13-T4** Schéma d'architecture final, à jour du code réel.
- [ ] **P13-T5** Checklist de revue : que vérifier dans n'importe quel projet Kafka.

---

## Journal

| Date | Phase | Tâches | Note |
|---|---|---|---|
| 2026-11-21 | — | — | Création du repo : CLAUDE.md, README.md, TASKS.md. Versions de la stack vérifiées sur Maven Central et Docker Hub. |
| 2026-11-21 | 0 | P0-T1 à T4, T7 à T9 | Socle en place : git, parent POM, wrapper 3.9.13, 9 modules, ADR-001, fiche pattern 00. `./mvnw clean verify` vert sous JDK 25.0.2+10. |
| 2026-11-21 | 0 | P0-T5, P0-T6 | Infra vérifiée après redémarrage de Docker Desktop : 4 conteneurs healthy, 17 topics créés avec les bonnes politiques de nettoyage, 5 bases Postgres. Trois pièges corrigés et documentés (volume Postgres 18, préfixe bootstrap du Schema Registry, `MSYS_NO_PATHCONV`). |
| 2026-11-21 | 0 | — | **Phase 0 terminée (9/9).** Dépôt public : https://github.com/mouhamadoulo/manage-events-kafka |
| 2026-11-22 | 1 | P1-T1 à P1-T3 | Premier flux de bout en bout : `OrderPlaced` avec enveloppe, `POST /orders` → topic clé `orderId`, consumer `@KafkaListener`. Deux revues de sécurité traitées : bornes de validation ajoutées, prix/authentification reportés en P12-T8, poison message laissé visible pour la phase 4. |
| 2026-11-22 | 1 | P1-T4 à P1-T6 | Trois expériences scriptées dans `infra/experiments/` : répartition des clés (33/30/37 %), rebalancing (4 instances pour 3 partitions → une inactive), offsets (rejeu complet 272 événements, partiel 171, 47 s d'expiration de session). |
| 2026-11-22 | 1 | P1-T7, P1-T8 | Le même consumer écrit en Spring Cloud Stream 5.1.0 sous profil `cloud-stream` ; décision par module dans ADR-002. Fiche `01-partitions-cles-groupes.md`. **Phase 1 terminée (8/8).** |
| 2026-11-22 | 2 | P2-T1, P2-T2, P2-T6 | Le contrat devient un fichier JSON Schema versionné, publié via le mécanisme d'enveloppe de Confluent plutôt que dérivé de la classe. Trois défauts de configuration corrigés explicitement (`auto.register.schemas`, `json.fail.invalid.schema`, stratégie de sujet) et le format des dates rétabli en ISO-8601. |
| 2026-11-22 | 2 | P2-T3, P2-T4 | Enregistrement explicite par script : 4 sujets en `BACKWARD`. Deux pièges PowerShell 5.1 trouvés en route — `ConvertTo-Json` qui se bloque sans rien émettre, et `Get-Content` qui lit en ANSI et double-encodait le contrat publié. |
| 2026-11-22 | 3 | P3-T1, P3-T2, P3-T5 | Producteur configuré valeur par valeur, résultat du `send()` regardé (503 au lieu d'un échec muet), et outil de rafale du profil `lab`. Le tuning réseau s'est révélé non mesurable sur ce labo : seule la validation du schéma déplace le débit. |
| 2026-11-22 | 3 | P3-T3, P3-T4, P3-T6 | Les deux pannes mesurées : `acks=0` perd 1 250 records sans un mot, et sans idempotence le réessai écrit +135,8 % de records. Fiche `03-garanties-producer.md`. **Phase 3 terminée (6/6).** |
| 2026-11-22 | 2 | P2-T5, P2-T7 | Expérience de compatibilité : champ optionnel accepté, champ requis refusé, retrait refusé à cause du modèle de contenu fermé. Trois incidents réels documentés dans la fiche 02. **Phase 2 terminée (7/7).** |
| 2026-11-23 | 4 | P4-T1 à P4-T5 | Mécanique de fiabilité consumer dans `common-kafka`, importée explicitement par les services : idempotence par `processed_event` (clé composite), classement retryable / non-retryable, étages de retry dont le différé **lève** une exception, DLT à deux templates. Deux correctifs de sécurité sur des pertes silencieuses : `failure()` qui effaçait la marque d'un autre traitement, et une attente non bornée calculée depuis un header non fiable. |
| 2026-11-23 | 4 | P4-T6, P4-T7 | Les deux pannes mesurées : sans `ErrorHandlingDeserializer`, 10 messages sur 20 traités et l'offset figé ; avec, 20 sur 20 et 1 message en DLT. Rejeu sélectif depuis la DLT, vérifié en réel : deux rejeux, un seul effet métier. Trois bugs que seuls les tests de bout en bout et l'expérience ont révélés — un `KafkaTemplate` déclaré qui supprime celui de Boot, `flyway-core` qui n'applique aucune migration, et les services liés à `0.0.0.0`. |
| 2026-11-23 | 4 | P4-T8 | Fiche `04-retry-dlq-idempotence.md`, CLAUDE.md §1/§3/§4 corrigés, 10 pièges ajoutés en §5. `./mvnw clean verify` → 9 modules, **109 tests**. **Phase 4 terminée (8/8).** |
| 2026-11-24 | 4 | revue de branche | Relecture à contexte frais des 12 commits : aucun Critical, 5 Important, 10 Minor. Les cinq Important étaient du même genre — un garde-fou qui vérifiait la forme et pas le fond, tous sur le chemin d'administration : lecture non bornée dans le rejeu (la borne de 100 offsets ne protégeait rien), `x-origin-topic` cru sans être validé (republication dans la DLT elle-même possible), partition inexistante qui bloquait 60 s, vue sans partition, et trois délais configurés qui routaient vers un `.retry-3` inexistant — une partition bloquée. Corrigés en une passe, 9 tests écrits d'abord. Plus une fuite trouvée en route : le `ProducerFactory` du template `byte[]` n'était jamais fermé. `./mvnw clean verify` → **118 tests**. |
