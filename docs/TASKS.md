# TASKS.md — suivi d'avancement

**Source de vérité de l'avancement du projet.** Toute tâche terminée est cochée ici, datée, avec sa commande de vérification exécutée.

Dernière mise à jour : **2026-12-19**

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
| 6 | Saga chorégraphiée & compensation | 9 | 3 | **en cours** |
| 7 | Transactions Kafka & exactly-once | 6 | 0 | à faire |
| 8 | Event sourcing & CQRS | 9 | 0 | à faire |
| 9 | Kafka Streams | 9 | 0 | à faire |
| 10 | Stratégie de test | 7 | 0 | à faire |
| 11 | Observabilité & exploitation | 8 | 0 | à faire |
| 12 | Prod-readiness & sécurité | 8 | 0 | à faire |
| 13 | Synthèse & restitution | 5 | 0 | à faire |
| | **Total** | **105** | **47** | |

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
      *Vérif* : `./mvnw clean verify` → **BUILD SUCCESS**, `Total time: 02:45 min`, **337 tests, 0 échec** sur les
      9 modules (common-events 71, common-kafka 121, order 38, payment 27, inventory 31, shipping 11, notification 37,
      analytics 1). Trois sabotages, chacun rejoué sur le code final : propriété `transaction-id-prefix` commentée →
      **4 échecs** de câblage (`theProducerIsTransactionalWithTheConfiguredPrefix`,
      `bootAutoConfiguresTheTransactionManagerOnTheServiceFactory`,
      `theDeadLetterTemplateToleratesNonTransactionalSends`,
      `bothDeadLetterTemplatesAgreeOnTransactionalWithDistinctPrefixes`) **+ 3** sur `KafkaTransactionTest` ; bean
      `@Primary JdbcTransactionManager` retiré → `ApplicationContextException: Failed to start bean
      'databaseTransactionManagerValidator'`, **les 12 tests** du service en erreur, message nommant l'auto-commit et
      `transaction-id-prefix`. Restaurations vérifiées après chacun. **Non vérifié** : les tests d'intégration
      Testcontainers et l'infra réelle — le moteur Docker local répond `500 Internal Server Error` sur chaque appel de
      son API depuis le milieu de cette tâche (`docker ps` ne rend plus la main), panne indépendante de ce changement.

---

## Phase 8 — Event sourcing & CQRS (greffe projet 3)

Objectif : `order-service` ne stocke plus un état, mais son histoire.

- [ ] **P8-T1** Event store : table `order_events` (`aggregate_id`, `sequence`, `event_type`, `payload`), contrainte d'unicité `(aggregate_id, sequence)`.
- [ ] **P8-T2** Agrégat `Order` reconstruit par `apply()` sur la suite de ses événements.
- [ ] **P8-T3** Contrôle de concurrence optimiste par numéro de séquence attendu.
      *Vérif* : test de deux écritures concurrentes → une seule passe.
- [ ] **P8-T4** Projection read-model `order_summary` alimentée par les événements.
- [ ] **P8-T5** `GET /orders/{id}` lit la projection, jamais l'event store.
- [ ] **P8-T6** Endpoint de reconstruction de projection : purge + rejeu depuis l'offset 0.
      *Vérif* : supprimer la table de projection, rejouer, retrouver le même état.
- [ ] **P8-T7** Snapshots tous les N événements, pour éviter le rejeu intégral.
- [ ] **P8-T8** Versionnement d'événements : `OrderPlaced` v1 → v2 avec upcasting au chargement.
- [ ] **P8-T9** `docs/patterns/08-event-sourcing-cqrs.md` : cohérence à terme, lag de projection, quand ne PAS faire d'event sourcing.

---

## Phase 9 — Kafka Streams

Objectif : traiter les flux, pas les messages un par un.

- [ ] **P9-T1** `analytics-service` : binder Kafka Streams Spring Cloud Stream 5.1.0, topologie minimale.
- [ ] **P9-T2** KStream → agrégation du chiffre d'affaires par fenêtre glissante de 5 min.
- [ ] **P9-T3** KTable du stock courant par SKU, alimentée par `shop.inventory.events.v1` (topic compacté).
- [ ] **P9-T4** Join stream-table : enrichir les commandes avec le stock disponible.
- [ ] **P9-T5** Détection d'anomalie : plus de N commandes du même client en 1 min → `FraudSuspected`.
- [ ] **P9-T6** State store + Interactive Queries exposées en REST.
- [ ] **P9-T7** Comprendre les topics internes générés (`-changelog`, `-repartition`) et leur coût.
      *Vérif* : `kafka-topics.sh --list` avant/après.
- [ ] **P9-T8** `TopologyTestDriver` pour tester la topologie sans broker.
- [ ] **P9-T9** `docs/patterns/09-kafka-streams.md` : event time vs processing time, grace period, messages en retard.

---

## Phase 10 — Stratégie de test

Objectif : tester de l'asynchrone sans `Thread.sleep`.

- [ ] **P10-T1** Tests unitaires de domaine sans Kafka (agrégat, décisions de saga).
- [ ] **P10-T2** `@EmbeddedKafka` pour les tests producer/consumer rapides.
- [ ] **P10-T3** Testcontainers 2.0.5 : broker + Schema Registry + Postgres, profil `integration`.
      *Vérif* : `./mvnw verify -Pintegration`.
- [ ] **P10-T4** Awaitility partout, zéro `Thread.sleep` dans les tests.
      *Vérif* : `Select-String -Pattern "Thread.sleep" -Path **/src/test/**` → aucun résultat.
- [ ] **P10-T5** Test de saga de bout en bout : chemin heureux + chemin de compensation.
- [ ] **P10-T6** Tests de compatibilité de schéma dans la CI (rejet d'un changement cassant).
- [ ] **P10-T7** `docs/patterns/10-tester-asynchrone.md`.

---

## Phase 11 — Observabilité & exploitation

Objectif : savoir ce qui se passe quand ça ne marche pas.

- [ ] **P11-T1** Actuator + métriques Micrometer Kafka exposées en Prometheus.
- [ ] **P11-T2** Prometheus + Grafana dans le compose, dashboard lag / débit / erreurs.
- [ ] **P11-T3** Alerte sur consumer lag au-delà d'un seuil.
- [ ] **P11-T4** Tracing distribué OpenTelemetry : un trace unique couvrant toute la saga.
      *Vérif* : trace complète visible dans Jaeger/Tempo.
- [ ] **P11-T5** Logs structurés JSON avec `correlationId` en MDC, propagé depuis les headers Kafka.
- [ ] **P11-T6** Health indicator custom : broker joignable, lag acceptable, outbox non engorgée.
- [ ] **P11-T7** **Expérience panne** : couper le broker 60 s, observer le comportement des 6 services et leur reprise.
- [ ] **P11-T8** `docs/patterns/11-observabilite.md` : les 5 métriques à regarder en premier.

---

## Phase 12 — Prod-readiness & sécurité

Objectif : ce qui séparerait ce labo d'un vrai déploiement.

- [ ] **P12-T1** Dimensionnement des partitions : raisonnement documenté, pas un chiffre arbitraire.
- [ ] **P12-T2** Compaction : log compacté pour l'event store et les KTable, rétention pour le reste.
- [ ] **P12-T3** Rebalancing : stratégie cooperative-sticky, `max.poll.interval.ms` vs durée de traitement.
      *Vérif* : expérience de rebalancing sous charge.
- [ ] **P12-T4** SASL/SCRAM + TLS dans un profil compose dédié.
- [ ] **P12-T5** ACLs par service : chaque service n'écrit que sur ses topics.
- [ ] **P12-T6** Multi-broker (3 nœuds KRaft), `replication.factor=3`, `min.insync.replicas=2`.
      *Vérif* : tuer un broker, le cluster reste disponible.
- [ ] **P12-T7** `docs/patterns/12-prod-readiness.md`.
- [ ] **P12-T8** Authentifier `POST /orders` : `customerId` lu dans le jeton et non dans le
      corps, prix lu dans un catalogue côté serveur et non fourni par le client.
      *Vérif* : un POST qui annonce un autre `customerId` ou un prix arbitraire est rejeté.
      Origine : revue de sécurité du commit `685cefd`, limites assumées en phase 1 (cf.
      javadoc de `PlaceOrderRequest`).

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
