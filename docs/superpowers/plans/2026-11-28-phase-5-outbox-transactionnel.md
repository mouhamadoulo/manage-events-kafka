# Phase 5 — Outbox transactionnel : plan d'implémentation

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `order-service` écrit l'état et l'événement dans une seule transaction Postgres, et un publisher séparé les publie dans l'ordre, au moins une fois.

**Architecture:** Table `outbox` partagée (`common-kafka`, migration `V2__`), écrite par un `OutboxWriter` dans la transaction métier avec une `aggregate_sequence` contiguë par agrégat. Un `OutboxPublisher` mono-thread, nommé explicitement, publie ligne par ligne — une transaction par ligne — en ne prenant que des séquences contiguës, et met de côté l'agrégat entier quand une ligne devient impossible à publier. L'abstraction de publication déménage d'`order-service` vers `common-kafka` pour que le publisher puisse s'en servir.

**Tech Stack:** Java 25, Spring Boot 4.2.0, spring-kafka 4.2.0, Postgres 18, Flyway (`spring-boot-starter-flyway`), JPA/Hibernate pour l'état, `JdbcClient` pour l'outbox, Micrometer, Testcontainers 2.0.5.

**Spec:** [docs/superpowers/specs/2026-11-28-phase-5-outbox-transactionnel-design.md](../specs/2026-11-28-phase-5-outbox-transactionnel-design.md)

## Global Constraints

- `JAVA_HOME` sur `C:\Users\mouha\Documents\WorkspaceJAVA\1-MesJDKs\MicrosoftOpenJDKs\jdk-25.0.2+10`. Le JDK du `PATH` est un 21 et échoue sur `release version 25 not supported`.
- `./mvnw install -DskipTests` est requis avant tout `-pl <module> spring-boot:run` (CLAUDE.md §3). Et `-Dtest=X` avec `-am` exige `-Dsurefire.failIfNoSpecifiedTests=false`.
- Migrations **partagées** : `common-kafka/src/main/resources/db/migration/shared`, versions **1-99**. Migrations **locales** à un service : emplacement **frère**, jamais imbriqué (Flyway écarte une sous-location), versions **≥ 100**.
- `spring-boot-starter-flyway` et non `flyway-core` seul : en Boot 4, l'auto-configuration vit dans un module séparé et `flyway-core` seul n'applique **aucune** migration, en silence.
- Un `setString` sur une colonne `jsonb` échoue : tout `INSERT` de payload porte `?::jsonb`.
- `@Transactional` est **ignoré en silence** sur une méthode non publique (`publicMethodsOnly = true` dans `AnnotationTransactionAttributeSource`). Toute méthode transactionnelle est `public`.
- `now()` est l'heure de début de transaction ; l'instant réel est `clock_timestamp()`.
- Un bean `KafkaTemplate` ou `ProducerFactory` déclaré **supprime celui de Boot** (`@ConditionalOnMissingBean`). Les deux doivent alors être déclarés explicitement.
- Pas de Lombok sur les records d'événements ; toléré sur les entités JPA.
- Toute propriété Kafka ou outbox non évidente d'un `application.yml` est commentée avec son effet et son défaut. Commentaires `// WHY:` sur le choix, pas le fonctionnement.
- Un commit par tâche, Conventional Commits, scope = module. Zéro `Thread.sleep` dans les tests (Awaitility).

## Review Focus

Classes d'entrée que la spec implique sans qu'aucune tâche ne les teste d'elle-même. Chaque ligne a son test assigné.

1. **La purge efface la borne de contiguïté.** La contiguïté se vérifie contre la dernière séquence **publiée** ; si la purge supprime les lignes publiées, cette information disparaît et le publisher ne sait plus si la séquence 7 est la suivante — l'agrégat se bloque en silence. Il faut une borne persistante, indépendante de la purge. *(Tâche 4 pour la borne, tâche 6 pour la non-régression après purge)*
2. **La première séquence d'un agrégat.** Aucune ligne publiée n'existe : le contrôle de contiguïté doit publier la séquence 1, pas attendre une séquence 0 qui n'existera jamais. *(Tâche 4)*
3. **`event_type` présent en base mais absent du registre** (déploiement plus ancien, ou v2 de la phase 8) → la ligne est mise en quarantaine, et la boucle de polling **continue** pour les autres agrégats au lieu de lever. *(Tâche 6)*
4. **`last_error` issu d'une exception énorme** (une trace Kafka complète) → tronqué avant écriture. Sinon l'écriture de l'erreur échoue elle-même, la trace est perdue, et la ligne reboucle sans jamais atteindre `max-attempts`. *(Tâche 6)*
5. **Verrou consultatif et pool de connexions.** Un `pg_advisory_lock` de **session** survit au retour de la connexion dans le pool Hikari : un publisher qui lève laisserait l'outbox bloquée pour de bon. Le verrou doit être transactionnel. *(Tâche 5)*

---

## Structure des fichiers

**`common-events`**
- Create `EventTypeRegistry.java` — `eventType` → classe, déclaré explicitement.

**`common-kafka`** — nouveau package `com.formation.eda.kafka.outbox`.
- Create `EventPublisher.java`, `KafkaEventPublisher.java`, `EventPublicationFailedException.java` — **déplacés** d'`order-service`.
- Create `OutboxWriter.java` — écriture dans la transaction métier.
- Create `OutboxRecord.java` — une ligne lue, en record.
- Create `OutboxRepository.java` — tout le SQL, et rien d'autre.
- Create `OutboxPublisher.java` — polling, ordre, transaction par ligne.
- Create `OutboxQuarantine.java` — `attempts`, `last_error`, `quarantined_at`.
- Create `OutboxMaintenance.java` — purges et gauges.
- Create `OutboxProperties.java` — `@ConfigurationProperties("eda.outbox")`.
- Create `OutboxConfiguration.java` — la seule `@Configuration`, importée par les services.
- Create `src/main/resources/db/migration/shared/V2__outbox.sql`.

**`order-service`**
- Create `infrastructure/persistence/OrderEntity.java`, `OrderRepository.java`, `PersistenceConfiguration.java`.
- Create `src/main/resources/db/migration/order/V100__orders.sql`.
- Modify `application/PlaceOrderService.java` — `@Transactional`, écrit état + outbox.
- Create `application/DualWriteDemoService.java` — profil `lab`, le mauvais code, isolé.
- Modify `api/PlaceOrderResponse.java`, `api/OrderController.java` — `202` sans partition ni offset.
- Delete `application/EventPublisher.java`, `infrastructure/kafka/KafkaEventPublisher.java`, `application/EventPublicationFailedException.java` — déplacés.

**`infra/experiments/p5-t4-broker-arrete.ps1`** — expérience de bout en bout.

**`docs/`** — fiche `05-outbox-transactionnel.md`, `adr/ADR-003-outbox-polling-vs-cdc.md`.

---

## Task 1: déménager l'abstraction de publication

**Files:**
- Create: `common-kafka/src/main/java/com/formation/eda/kafka/outbox/{EventPublisher,KafkaEventPublisher,EventPublicationFailedException}.java`
- Delete: les trois mêmes depuis `order-service/src/main/java/com/formation/eda/order/{application,infrastructure/kafka}/`
- Modify: `order-service/.../application/PlaceOrderService.java`, `api/OrderController.java`, `api/LabProducerController.java` (imports)
- Test: `order-service/src/test/java/.../application/PlaceOrderServiceTest.java` (imports), `.../infrastructure/kafka/KafkaEventPublisherHeadersTest.java` → déménage aussi

**Interfaces:**
- Produces: `com.formation.eda.kafka.outbox.EventPublisher` avec `Publication(String topic, int partition, long offset)` et `Publication publish(String topic, DomainEvent event)`, **signatures inchangées**.

**Pourquoi cette tâche existe :** `OutboxPublisher` vivra dans `common-kafka`, qui ne peut pas dépendre d'`order-service`. Reconstituer `ProducerRecord` + headers côté `common-kafka` dupliquerait la pose des headers de contrat — la dérive que le javadoc de `KafkaEventPublisher` documente comme à éviter.

- [ ] **Step 1: Déplacer les trois fichiers, package `com.formation.eda.kafka.outbox`, javadoc conservé**

Le javadoc de `KafkaEventPublisher` gagne une ligne : il vit désormais dans `common-kafka` parce que le publisher de l'outbox s'en sert.

- [ ] **Step 2: Corriger les imports des appelants**

`PlaceOrderService`, `OrderController`, `LabProducerController`, et les deux tests.

- [ ] **Step 3: Run tests**

Run: `./mvnw -pl order-service -am test`
Expected: PASS, mêmes comptes qu'avant (4 tests order-service), **aucun test modifié dans son contenu** — c'est ce qui prouve que le déménagement n'a rien changé.

- [ ] **Step 4: Commit**

```bash
git add common-kafka order-service
git commit -m "refactor(common-kafka): l'abstraction de publication quitte order-service"
```

---

## Task 2: persistance minimale et démonstration du dual-write *(P5-T1)*

**Files:**
- Create: `order-service/src/main/java/com/formation/eda/order/infrastructure/persistence/{OrderEntity,OrderRepository,PersistenceConfiguration}.java`
- Create: `order-service/src/main/resources/db/migration/order/V100__orders.sql`
- Create: `order-service/src/main/java/com/formation/eda/order/application/DualWriteDemoService.java`
- Modify: `order-service/pom.xml`, `order-service/src/main/resources/application.yml`
- Test: `order-service/src/test/java/.../application/DualWriteLossIT.java`

**Interfaces:**
- Consumes: `EventPublisher` (tâche 1).
- Produces:
  - `OrderEntity` : `@Entity @Table(name = "orders")`, PK `orderId` (`String`), champs `customerId`, `status`, `totalAmount` (`BigDecimal`), `currency`, `createdAt` (`Instant`).
  - `OrderRepository extends org.springframework.data.repository.CrudRepository<OrderEntity, String>`.
  - `DualWriteDemoService.placeOrderTheWrongWay(String customerId, List<OrderLine> lines, String currency)` → `String orderId`. `@Profile("lab")`.

- [ ] **Step 1: Write the failing test** — `DualWriteLossIT`, Testcontainers Postgres 18, `@SpringBootTest` profil `lab`, `EventPublisher` remplacé par un double qui lève.

```java
@Test
void anOrderIsCommittedWhileItsEventIsLost() {
    assertThatThrownBy(() -> demo.placeOrderTheWrongWay("customer-1", lines(), "EUR"))
            .isInstanceOf(EventPublicationFailedException.class);

    // Lu depuis une AUTRE connexion : sinon on observerait l'etat d'une transaction
    // qui n'a peut-etre jamais ete commitee.
    assertThat(countOrdersFromAnotherConnection()).isEqualTo(1);
    assertThat(publisher.published()).isEmpty();
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `./mvnw -pl order-service -am verify -Pintegration -Dit.test=DualWriteLossIT`
Expected: FAIL, les classes n'existent pas.

- [ ] **Step 3: Implement la persistance**

`V100__orders.sql` : la DDL de `orders`. Emplacement **frère** de `db/migration/shared`, version ≥ 100.
`application.yml` : `spring.flyway.locations: classpath:db/migration/shared,classpath:db/migration/order` — deux emplacements frères, et un commentaire disant pourquoi ils ne peuvent pas être imbriqués.
`pom.xml` : `spring-boot-starter-data-jpa`, `spring-boot-starter-flyway`, `flyway-database-postgresql` (runtime), `org.postgresql:postgresql` (runtime), Testcontainers `testcontainers-postgresql` + `testcontainers-junit-jupiter` (test).

- [ ] **Step 4: Implement `DualWriteDemoService`**

Écrit l'état dans un `TransactionTemplate` **fermé avant** l'envoi, puis publie.

Le javadoc doit dire, en premier, que **c'est volontairement le mauvais code** : il existe pour que le test de la perte soit reproductible, il est sous profil `lab`, et la fiche 05 s'appuie dessus. Sans cette phrase, c'est juste un bug.

- [ ] **Step 5: Run test to verify it passes**

Run: `./mvnw -pl order-service -am verify -Pintegration -Dit.test=DualWriteLossIT`
Expected: PASS. **L'état est en base, aucun événement publié** — la perte est démontrée avant d'être corrigée.

- [ ] **Step 6: Commit**

```bash
git add order-service
git commit -m "feat(order-service): persistance minimale et demonstration du dual-write (P5-T1)"
```

---

## Task 3: la table outbox *(P5-T2)*

**Files:**
- Create: `common-kafka/src/main/resources/db/migration/shared/V2__outbox.sql`
- Modify: `docs/TASKS.md` (acter le remplacement de la colonne `headers`)
- Test: `order-service/src/test/java/.../infrastructure/persistence/OutboxSchemaIT.java`

**Interfaces:**
- Produces: la table `outbox` telle que la spec §7.3 la décrit, avec les trois index partiels et la contrainte `outbox_aggregate_sequence_unique`.
- Produces: la table `outbox_progress (aggregate_id text primary key, last_published_sequence bigint not null)`. Elle n'est **pas** dans la spec §7.3 : elle vient du Review Focus 1. La borne de contiguïté ne peut pas être `max(aggregate_sequence) where published_at is not null`, parce que la purge efface ces lignes et que l'agrégat se bloquerait alors en silence. Une ligne par agrégat, jamais purgée.

- [ ] **Step 1: Write the failing test** — `OutboxSchemaIT`, Testcontainers, Flyway sur les deux emplacements.

```java
@Test void theSharedMigrationCreatesTheOutbox()
@Test void aNonJsonPayloadIsRejected()                       // insert '{pas du json' -> echec
@Test void twoRowsWithTheSameAggregateSequenceAreRejected()   // contrainte d'unicite
@Test void theThreePartialIndexesExist()
        // outbox_pending_idx, outbox_pending_age_idx, outbox_published_idx
@Test void theProgressTableSurvivesAPurgeOfPublishedRows()
        // outbox_progress porte la borne de contiguite : si elle disparaissait avec
        // les lignes publiees, l'agregat se bloquerait en silence (Review Focus 1)
@Test void theAgeQueryUsesItsPartialIndex()
        // explain de min(created_at) where published_at is null -> Index Scan, pas Seq Scan
```

- [ ] **Step 2: Run test to verify it fails**

Run: `./mvnw -pl order-service -am verify -Pintegration -Dit.test=OutboxSchemaIT`
Expected: FAIL, `relation "outbox" does not exist`.

- [ ] **Step 3: Écrire `V2__outbox.sql`**

Le DDL de la spec §7.3, **plus** `outbox_progress`. Chaque colonne porte un commentaire SQL disant pourquoi elle existe ; chaque index dit **quelle requête** il sert. En particulier : `aggregate_sequence` est la garantie d'ordre et non `id`, et la contrainte d'unicité est celle que P8-T1 imposera à l'event store.

- [ ] **Step 4: Run test to verify it passes**

Run: `./mvnw -pl order-service -am verify -Pintegration -Dit.test=OutboxSchemaIT`
Expected: PASS, 5 tests.

- [ ] **Step 5: Acter l'écart dans `docs/TASKS.md`**

P5-T2 prévoit une colonne `headers` ; elle est remplacée par `event_id`, `correlation_id`, `partition_key`, `topic`. Raison : un blob de headers sérialisés n'est ni interrogeable ni vérifiable. Règle 2 de CLAUDE.md.

- [ ] **Step 6: Commit**

```bash
git add common-kafka docs/TASKS.md order-service
git commit -m "feat(common-kafka): table outbox partagee, ordre par sequence d'agregat (P5-T2)"
```

---

## Task 4: écriture dans une seule transaction *(P5-T3)*

**Files:**
- Create: `common-kafka/src/main/java/com/formation/eda/kafka/outbox/{OutboxWriter,OutboxRecord,OutboxRepository}.java`
- Modify: `common-kafka/pom.xml` (`micrometer-core` et `spring-boot-starter-data-jpa` en `<optional>`)
- Modify: `order-service/.../application/PlaceOrderService.java`
- Test: `common-kafka/src/test/java/.../outbox/OutboxWriterTest.java`, `order-service/src/test/java/.../application/SingleTransactionIT.java`

**Interfaces:**
- Consumes: `DomainEvent`, `EventHeaders`.
- Produces:
  - `record OutboxRecord(long id, String aggregateId, long aggregateSequence, String eventType, UUID eventId, String correlationId, String partitionKey, String topic, String payload, int attempts)`
  - `OutboxWriter.write(String topic, DomainEvent event)` → `long` (la séquence attribuée)
  - `OutboxRepository.nextSequenceFor(String aggregateId)` → `long`
  - `OutboxRepository.insert(...)` → `long id`
  - `OutboxRepository.lastPublishedSequence(String aggregateId)` → `OptionalLong`

**Review Focus 1 — la borne de contiguïté survit à la purge.** `lastPublishedSequence` ne peut pas se contenter de `max(aggregate_sequence) where published_at is not null` : la purge efface ces lignes. La borne est donc une table `outbox_progress (aggregate_id primary key, last_published_sequence bigint not null)`, mise à jour dans la **même transaction** que le marquage, et **jamais purgée** — une ligne par agrégat, pas une par événement. Ajoutée à `V2__outbox.sql` (tâche 3 la crée ; cette tâche l'utilise).

- [ ] **Step 1: Write the failing tests**

```java
// OutboxWriterTest, avec un OutboxRepository double
@Test void theFirstEventOfAnAggregateGetsSequenceOne()
@Test void theSecondEventOfAnAggregateGetsSequenceTwo()
@Test void thePayloadIsTheEventAsJson()           // pas d'enveloppe technique en plus
@Test void thePartitionKeyIsStoredAndNotRecomputed()

// SingleTransactionIT, Testcontainers
@Test void theOrderAndItsEventAreCommittedTogether()
@Test void aFailureAfterTheOutboxInsertRollsBackTheOrderToo()
        // flush() FORCE avant l'echec, puis lecture depuis une AUTRE connexion :
        // sans le flush, l'INSERT orders n'a jamais atteint la base et le test
        // passerait sans rien prouver
@Test void theActiveTransactionManagerIsJpaAndThereIsASingleDataSource()
        // c'est JpaTransactionManager qui lie la connexion JDBC a la transaction
        // d'Hibernate ; avec JdbcTransactionManager seul, les deux ecritures
        // seraient dans deux transactions et toute la phase serait fausse
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `./mvnw -pl common-kafka -am test -Dtest=OutboxWriterTest -Dsurefire.failIfNoSpecifiedTests=false`
Expected: FAIL, classes absentes.

- [ ] **Step 3: Implement `OutboxRepository`, `OutboxRecord`, `OutboxWriter`**

Tout le SQL dans `OutboxRepository`, et rien d'autre : c'est le seul fichier à lire pour auditer les requêtes. L'`INSERT` porte `?::jsonb`. La séquence vient de `coalesce(max(aggregate_sequence), 0) + 1` sur l'agrégat, **dans la transaction** — deux transactions concurrentes sur le même agrégat se heurtent à la contrainte d'unicité et l'une rejoue, ce qui est le comportement voulu.

- [ ] **Step 4: Rendre `PlaceOrderService.placeOrder` transactionnel**

`@Transactional` **public**. Écrit `OrderEntity` puis appelle `OutboxWriter`. Ne publie plus rien directement. Le javadoc remplace la phrase « Phase 1 : la commande n'est pas persistee » par ce qui est désormais vrai, et dit **pourquoi** les deux écritures sont dans la même transaction.

- [ ] **Step 5: Run tests**

Run: `./mvnw -pl common-kafka -am test` puis `./mvnw -pl order-service -am verify -Pintegration`
Expected: PASS.

- [ ] **Step 6: Commit**

```bash
git add common-kafka order-service
git commit -m "feat(common-kafka): etat et evenement dans une seule transaction (P5-T3)"
```

---

## Task 5: le publisher, ordre et transaction par ligne *(P5-T4, cœur)*

**Files:**
- Create: `common-events/src/main/java/com/formation/eda/events/EventTypeRegistry.java`
- Create: `common-kafka/src/main/java/com/formation/eda/kafka/outbox/{OutboxPublisher,OutboxProperties,OutboxConfiguration}.java`
- Test: `common-kafka/src/test/java/.../outbox/{EventTypeRegistryTest,OutboxPublisherTest}.java`, `order-service/src/test/java/.../OutboxPublisherIT.java`

**Interfaces:**
- Consumes: `OutboxRepository`, `OutboxRecord` (tâche 4), `EventPublisher` (tâche 1).
- Produces:
  - `EventTypeRegistry.classFor(String eventType)` → `Optional<Class<? extends DomainEvent>>`, peuplé **explicitement** (pas de scan de classpath : le contrat ne doit pas dépendre de ce qui traîne sur le classpath).
  - `OutboxPublisher.publishPending()` — **public**, `@Scheduled(scheduler = "outboxScheduler")`.
  - `OutboxPublisher.publishOne(long id)` — **public**, `@Transactional(timeout = 10)`.
  - `record OutboxProperties(Duration pollInterval, int batchSize, int maxAttempts, Duration retention, Duration idempotenceRetention)`, préfixe `eda.outbox`, défauts `500ms` / `100` / `10` / `7d` / `30d`.
  - Beans `outboxScheduler` (`ThreadPoolTaskScheduler`, **un** thread), `outboxProducerFactory` + `outboxKafkaTemplate` aux horloges courtes.

**Review Focus 2 — la première séquence.** `lastPublishedSequence` vide signifie « rien publié pour cet agrégat » : la séquence attendue est **1**, pas 0.

**Review Focus 5 — verrou transactionnel.** `pg_try_advisory_xact_lock(:key)` pris **dans** la transaction de `publishOne`, pas `pg_advisory_lock` de session : un verrou de session survit au retour de la connexion dans le pool Hikari, donc un publisher qui lève laisserait l'outbox bloquée définitivement. Le verrou transactionnel est libéré au commit **comme au rollback**.

- [ ] **Step 1: Write the failing tests**

```java
// EventTypeRegistryTest
@Test void aDeclaredTypeResolvesToItsClass()
@Test void anUnknownTypeResolvesToEmpty()        // et ne leve pas

// OutboxPublisherTest, repository et publisher doubles
@Test void aContiguousSequenceIsPublished()
@Test void aGapInTheSequenceStopsTheAggregate()
        // sequence 2 presente, 1 absente -> RIEN n'est publie pour cet agregat
@Test void theFirstSequenceOfAnAggregateIsPublished()        // Review Focus 2
@Test void otherAggregatesAreStillPublishedWhenOneIsStuck()
@Test void eachRowIsMarkedInItsOwnTransaction()
        // echec sur la 3e ligne -> les 2 premieres restent publiees.
        // C'est la correction du rollback de lot : sinon elles seraient
        // republiees a chaque tour, indefiniment.

// OutboxPublisherIT, Testcontainers + EmbeddedKafka
@Test void aWrittenEventIsPublishedThenMarked()
@Test void anUnreachableBrokerLeavesTheRowUnpublishedAndIncrementsAttempts()
@Test void fiftyEventsOfOneAggregateArrivePartitionOrderedBySequence()
        // les offsets Kafka dans le MEME ordre que les aggregate_sequence
@Test void theBytesArePublishedIdenticallyToADirectPublication()
        // CLAUDE.md §5 : un Instant en timestamp decimal au lieu d'ISO-8601
        // changerait silencieusement le type d'un champ du contrat
@Test void aSecondPublisherDoesNotPublishTheSameRow()
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `./mvnw -pl common-kafka -am test -Dtest='EventTypeRegistryTest,OutboxPublisherTest' -Dsurefire.failIfNoSpecifiedTests=false`
Expected: FAIL.

- [ ] **Step 3: Implement `EventTypeRegistry` et `OutboxProperties`**

- [ ] **Step 4: Implement `OutboxPublisher`**

`publishPending()` lit les candidats hors transaction (lecture seule, courte), puis appelle `publishOne(id)` pour chacun **dans l'ordre**. `publishOne` est la seule méthode transactionnelle : verrou consultatif transactionnel, re-vérification que la séquence est toujours la suivante attendue, publication en attendant l'accusé, `update ... published_at = clock_timestamp()` **et** mise à jour d'`outbox_progress`, dans la même transaction.

Trois `// WHY:` obligatoires : pourquoi une transaction par ligne et non par lot ; pourquoi la méthode est publique ; pourquoi le verrou est transactionnel.

- [ ] **Step 5: Implement `OutboxConfiguration`**

`@Scheduled(scheduler = "outboxScheduler")` — l'attribut existe depuis Spring 6.1. Le bean est un `ThreadPoolTaskScheduler` à un thread. `@EnableScheduling` est posé par le **service**, pas ici.
Producteur dédié : `max.block.ms` 2 s, `request.timeout.ms` 3 s, `delivery.timeout.ms` 5 s. WHY : avec les horloges d'`order-service` (`delivery.timeout.ms: 120000`), une ligne en échec tiendrait un verrou de ligne et une connexion Hikari **deux minutes**, toutes les 500 ms.
Attention : déclarer un `ProducerFactory` supprime celui de Boot — déclarer les deux, ou garder la fabrique hors conteneur et la fermer par `@PreDestroy` (le piège de la phase 4).

- [ ] **Step 6: Run tests**

Run: `./mvnw -pl common-kafka -am test` puis `./mvnw -pl order-service -am verify -Pintegration`
Expected: PASS.

- [ ] **Step 7: Commit**

```bash
git add common-events common-kafka
git commit -m "feat(common-kafka): publisher outbox, ordre par sequence contigue (P5-T4)"
```

---

## Task 6: quarantaine, purges et métriques *(P5-T5)*

**Files:**
- Create: `common-kafka/src/main/java/com/formation/eda/kafka/outbox/{OutboxQuarantine,OutboxMaintenance}.java`
- Create: `notification-service/src/main/java/com/formation/eda/notification/infrastructure/persistence/ProcessedEventMaintenance.java`
- Test: `common-kafka/src/test/java/.../outbox/OutboxQuarantineTest.java`, `order-service/src/test/java/.../OutboxMaintenanceIT.java`

**Interfaces:**
- Consumes: `OutboxRepository`, `OutboxProperties` (tâches 4-5).
- Produces:
  - `OutboxQuarantine.recordFailure(long id, Throwable cause)` — **public**, `@Transactional(propagation = REQUIRES_NEW)` : la trace doit survivre au rollback de la transaction de publication.
  - `OutboxMaintenance.purgePublished()` et `purgeProcessedEvents()` — **public**, `@Scheduled(scheduler = "outboxScheduler", fixedDelay = 1h)`.
  - Gauges `eda.outbox.oldest.unpublished.age.seconds`, `eda.outbox.pending`, `eda.outbox.quarantined`.

- [ ] **Step 1: Write the failing tests**

```java
// OutboxQuarantineTest
@Test void aFailureIncrementsAttemptsAndRecordsTheCause()
@Test void aHugeStackTraceIsTruncatedBeforeBeingStored()      // Review Focus 4
@Test void reachingMaxAttemptsQuarantinesTheRow()
@Test void anUnknownEventTypeIsQuarantinedAndThePollLoopContinues()   // Review Focus 3

// OutboxMaintenanceIT, Testcontainers
@Test void aQuarantinedRowSetsItsWholeAggregateAside()
        // publier les lignes suivantes du meme agregat casserait l'ordre
@Test void aPublishedRowOlderThanTheRetentionIsPurged()        // 8 jours purgee, 6 non
@Test void processedEventRowsOlderThanThirtyDaysArePurged()
@Test void purgingDoesNotBreakTheContiguityBound()             // Review Focus 1
        // purger les lignes publiees, puis ecrire la sequence suivante :
        // elle est publiee, parce que outbox_progress a survecu
@Test void theAgeGaugeReportsTheAgeOfTheOldestPendingRow()
@Test void theGaugeKeepsReportingAfterGarbageCollection()
        // Gauge.builder(..., this, fn) garde une reference FORTE : la variante
        // a reference faible cesse silencieusement de remonter
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `./mvnw -pl common-kafka -am test -Dtest=OutboxQuarantineTest -Dsurefire.failIfNoSpecifiedTests=false`
Expected: FAIL.

- [ ] **Step 3: Implement `OutboxQuarantine`**

`REQUIRES_NEW` : sans cela, l'enregistrement de l'erreur serait annulé avec la transaction de publication qui a échoué, et `attempts` n'augmenterait jamais — la ligne reboucherait pour toujours sans jamais atteindre `max-attempts`.

- [ ] **Step 4: Implement `OutboxMaintenance`**

Purges par lots bornés : la purge partage le thread du polling, donc une purge longue retarde la publication. Gauges enregistrées avec une référence forte.
`purgeProcessedEvents` honore l'engagement écrit dans `V1__processed_event.sql` (« la purge viendra avec P5-T5 »), rétention séparée de 30 jours — plus longue que l'outbox, parce qu'elle borne la fenêtre de déduplication.

- [ ] **Step 5: Run tests**

Run: `./mvnw -pl common-kafka -am test` puis `./mvnw -pl order-service -am verify -Pintegration` puis `./mvnw -pl notification-service -am verify -Pintegration`
Expected: PASS.

- [ ] **Step 6: Commit**

```bash
git add common-kafka notification-service order-service
git commit -m "feat(common-kafka): quarantaine, purges et metrique d'age (P5-T5)"
```

---

## Task 7: branchement d'order-service et contrat HTTP

**Files:**
- Modify: `order-service/.../api/{PlaceOrderResponse,OrderController}.java`, `OrderServiceApplication.java` (`@Import`, `@EnableScheduling`)
- Modify: `order-service/src/main/resources/application.yml`
- Modify: `infra/experiments/p1-t4-partitions.ps1`, `docs/patterns/01-partitions-cles-groupes.md`
- Test: `order-service/src/test/java/.../api/OrderControllerTest.java` (ou adapter l'existant)

**Interfaces:**
- Produces: `PlaceOrderResponse(String orderId, String status, UUID eventId)` — `topic`, `partition`, `offset` **retirés**.

- [ ] **Step 1: Write the failing test**

```java
@Test void theResponseSaysAcceptedWithoutPromisingAPartition()
        // 202, orderId + eventId, et AUCUN champ partition/offset dans le JSON
@Test void aDatabaseFailureIsNotA503()
        // l'ancien 503 venait d'un echec de PUBLICATION, qui n'existe plus sur ce
        // chemin. Un echec d'ECRITURE est un 500, et le message ne nomme ni l'hote
        // ni le schema (durcissement de P3-T2)
```

- [ ] **Step 2: Run test to verify it fails**

Run: `./mvnw -pl order-service -am test -Dsurefire.failIfNoSpecifiedTests=false`
Expected: FAIL.

- [ ] **Step 3: Amender la réponse et le contrôleur**

`PlaceOrderResponse` perd trois champs. Son javadoc expliquait pourquoi `partition` et `offset` y étaient (expérience P1-T4) : il explique maintenant pourquoi ils n'y sont **plus** — ils n'existent pas au moment de la réponse, et prétendre le contraire serait mentir sur ce que l'API contrôle. Le `@ExceptionHandler(EventPublicationFailedException.class)` devient injoignable sur ce chemin et disparaît ; un échec d'écriture rend 500.

- [ ] **Step 4: Brancher la configuration**

`@Import(OutboxConfiguration.class)` et `@EnableScheduling` sur `OrderServiceApplication`. `application.yml` : section `eda.outbox` commentée propriété par propriété, et le producteur dédié.

- [ ] **Step 5: Amender l'expérience P1-T4 et la fiche 01**

Le script lisait `partition` dans la réponse HTTP. Il lit désormais la répartition depuis Kafka (`kafka-get-offsets.sh` par partition, avant/après). La fiche 01 dit que la mesure vient de Kafka et pourquoi : observer des partitions depuis une réponse HTTP n'était de toute façon qu'une commodité de laboratoire.

- [ ] **Step 6: Run the whole build**

Run: `./mvnw clean verify`
Expected: BUILD SUCCESS, 9 modules.

- [ ] **Step 7: Commit**

```bash
git add order-service infra docs
git commit -m "feat(order-service): POST /orders passe par l'outbox, 202 sans partition"
```

---

## Task 8: expérience « broker arrêté pendant la commande »

**Files:**
- Create: `infra/experiments/p5-t4-broker-arrete.ps1`

**Modèle à suivre :** `infra/experiments/p4-t6-poison.ps1` — mêmes garde-fous PowerShell 5.1 (`$ErrorActionPreference = "Continue"` autour des outils Kafka, fichier + `docker cp` plutôt qu'un pipe, script en **UTF-8 avec BOM**, et **jamais** de caractère U+FEFF à l'intérieur).

- [ ] **Step 1: Écrire le script**

Déroulé : broker arrêté (`docker stop kafka`) → 10 `POST /orders` du **même** client → vérifier que les 10 sont en base et dans `outbox` avec `published_at is null`, et que la gauge d'âge monte → `docker start kafka` → attendre → vérifier que les 10 sont publiés, **dans l'ordre des séquences**, et que la file est vide.

- [ ] **Step 2: Exécuter**

Run: `./infra/experiments/p5-t4-broker-arrete.ps1`
Expected: **10 commandes acceptées broker éteint** (ce que la phase 3 ne pouvait pas faire), file à 10 puis à 0, et l'ordre des offsets Kafka identique à l'ordre des séquences.

- [ ] **Step 3: Commit**

```bash
git add infra/experiments/p5-t4-broker-arrete.ps1
git commit -m "feat(infra): experience broker arrete pendant la commande (P5-T4)"
```

---

## Task 9: fiche, ADR et suivi *(P5-T6)*

**Files:**
- Create: `docs/patterns/05-outbox-transactionnel.md`, `docs/adr/ADR-003-outbox-polling-vs-cdc.md`
- Modify: `docs/TASKS.md`, `CLAUDE.md`

**Modèle à suivre :** `docs/patterns/04-retry-dlq-idempotence.md` — le problème, le mécanisme, les mesures réelles, **comment le casser pour voir l'échec**, comment vérifier.

- [ ] **Step 1: Écrire la fiche 05**

Doit contenir, avec les mesures réelles :
- la démonstration de la perte (T1), et pourquoi un publisher qui lève après le commit prouve la même chose qu'un vrai crash tout en étant reproductible ;
- pourquoi `order by id` **ne suffit pas** : `bigserial` est attribué à l'`INSERT`, pas au `COMMIT`, donc deux transactions concurrentes publient dans le désordre. C'est la trouvaille centrale de la phase ;
- pourquoi une transaction **par ligne** : le rollback de lot republiait tout le lot à chaque tour, et la phase 4 déduplique l'effet métier, pas le débit ;
- pourquoi le verrou est **transactionnel** : un verrou de session survit au pool de connexions ;
- ce que l'outbox **ne** sort **pas** du chemin critique : la transaction du publisher dépend toujours du broker et du registre ; ce qu'on a gagné, c'est que le client HTTP n'attend plus et qu'un échec ne perd plus l'événement ;
- le coût mesuré : latence de polling, débit, et le fait qu'une ligne en échec bloque son agrégat — l'inverse du choix de la phase 4, et pourquoi.

- [ ] **Step 2: Écrire ADR-003**

Pourquoi le polling et pas Debezium : un mécanisme qu'on n'écrit pas est un mécanisme dont on n'apprend rien ici. Et dire que Debezium est la réponse de production, en nommant ce qu'il faudrait exploiter (Kafka Connect, slot de réplication, transformateur). Noter que la fenêtre basée sur les transactions en vol — la troisième option écartée pour l'ordre — est précisément ce que fait Debezium en lisant le WAL.

- [ ] **Step 3: Mettre à jour `docs/TASKS.md`**

Cocher P5-T1 à P5-T6, dater, lier les commits, coller les sorties de vérification. Tableau de bord : phase 5 à `6 / 6 — terminée`, total `44`.

- [ ] **Step 4: Mettre à jour CLAUDE.md §5**

Pièges confirmés à l'implémentation. Candidats connus avant d'écrire une ligne : `@Transactional` ignoré en silence sur une méthode non publique ; `bigserial` attribué à l'`INSERT` et non au `COMMIT` ; `pg_advisory_lock` de session qui survit au pool de connexions ; `setString` sur `jsonb` qui exige `?::jsonb` ; `now()` qui est l'heure de début de transaction.

- [ ] **Step 5: Vérifier le tout**

Run: `./mvnw clean verify`
Expected: BUILD SUCCESS, 9 modules. Coller le décompte agrégé **et** la ligne `BUILD SUCCESS` dans le suivi — pas une ligne `[INFO] ---` nue, qui avait laissé passer une erreur surefire en phase 4.

- [ ] **Step 6: Commit**

```bash
git add docs CLAUDE.md
git commit -m "docs: fiche pattern 05, ADR-003 et suivi de la phase 5 (P5-T6)"
```

---

## Couverture de la spec

| Section de la spec | Tâche |
|---|---|
| §7.2 démonstration du dual-write | 2 |
| §7.3 la table, index et contrainte | 3, `outbox_progress` incluse (Review Focus 1) |
| §7.4 une seule transaction, gestionnaire, pièges de T1/T3 | 4 |
| §7.5 publisher, ordre, transaction par ligne, verrou, producteur dédié | 5 |
| §7.6 quarantaine, purges, métriques | 6 |
| §7.7 dépendances | 2, 4 |
| contrat HTTP et amendements (décision utilisateur) | 7 |
| expérience de bout en bout (§8 « Global ») | 8 |
| §9 étape 0 (refactor) | 1 |
| P5-T6 | 9 |
