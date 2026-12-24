# CLAUDE.md — manage-events-kafka

Projet pédagogique : maîtriser l'**Event-Driven Architecture** avec **Apache Kafka** et **Spring Boot**.
Fil rouge : commande e-commerce distribuée (saga chorégraphiée) + greffe **event sourcing / CQRS** sur `order-service`.

Ce fichier est le contrat de travail pour tout agent intervenant sur le repo. Le suivi d'avancement vit dans [docs/TASKS.md](docs/TASKS.md).

---

## 1. Stack — versions figées

Versions vérifiées sur Maven Central / Docker Hub le **2026-11-21**. Ne pas les changer sans mettre à jour ce tableau ET `docs/TASKS.md`.

| Composant | Version | Source / note |
|---|---|---|
| Java | **25** (LTS) | `maven.compiler.release=25` |
| Spring Boot | **4.2.0** | parent POM |
| Spring Framework | **7.1.0** | transitif Boot 4.2.0 |
| Spring Cloud | **2026.0.0** | BOM `spring-cloud-dependencies`, aligné Boot 4.2.0 |
| Spring Cloud Stream | **5.1.0** | géré par le BOM Spring Cloud |
| Spring for Apache Kafka | **4.2.0** | géré par Boot |
| kafka-clients / kafka-streams | **4.4.0** | géré par Boot (`${kafka.version}`) |
| Jackson | **3.1.8** | géré par Boot — voir §5 |
| Testcontainers | **2.0.5** | géré par Boot — API v2, voir §5 |
| Maven | 3.9.13 | wrapper à committer |
| Broker (Docker) | `apache/kafka:4.4.0` | mode **KRaft**, pas de ZooKeeper |
| Schema Registry | `confluentinc/cp-schema-registry:8.4.1` | JSON Schema |
| Kafka UI | `kafbat/kafka-ui:v1.5.1` | ex-provectuslabs |
| Sérialiseurs JSON Schema | `io.confluent:kafka-json-schema-serializer:8.4.1` | repo `https://packages.confluent.io/maven/` |
| Postgres (Docker) | `postgres:18-alpine` | un schéma par service |

### Choix d'architecture non négociables

- **Pas d'Avro.** Sérialisation = **JSON Schema** + Confluent Schema Registry.
- **KRaft uniquement.** Aucune référence à ZooKeeper dans les compose, configs ou docs.
- **Saga chorégraphiée**, pas d'orchestrateur central (pas de Camunda / Temporal).
- **Outbox transactionnel** pour toute publication issue d'un changement d'état en base.
- Projet **Maven multi-module**, un module = un service déployable.
- **Tout port est lié à `127.0.0.1`** — ceux publiés par Docker *et* ceux des services Spring (`server.address`, surchargeable par `SERVER_ADDRESS`). Spring Boot écoute par défaut sur `0.0.0.0` : la règle ne tenait donc que pour Docker jusqu'en P4-T7, alors que `POST /orders`, `/lab/producer/*` et `/admin/dlt/replay` écrivent tous dans des topics métier sans authentification. L'infra locale est entièrement en PLAINTEXT, sans authentification, et Kafka UI tourne avec `DYNAMIC_CONFIG_ENABLED`. Sans bind loopback, n'importe quelle machine du réseau local pourrait lire et écrire dans les topics. Ne jamais republier un port sur `0.0.0.0` — l'authentification arrive en phase 12.

---

## 2. Carte des modules

```
manage-events-kafka/
├── pom.xml                    # parent, dependencyManagement, versions
├── common-events/             # contrats : records d'événements + JSON Schemas (src/main/resources/schemas)
├── common-kafka/              # config partagée : serdes, error handlers, DLQ, idempotence, observabilité
├── order-service/             # agrégat Order : event sourcing + CQRS + outbox. Démarre la saga.
├── payment-service/           # autorise / refuse le paiement. Participant saga.
├── inventory-service/         # réserve / libère le stock. Exactly-once + state store.
├── shipping-service/          # crée l'expédition. Participant saga.
├── notification-service/      # consumer terminal, idempotent, pur read-side.
├── analytics-service/         # Kafka Streams : agrégations fenêtrées, détection d'anomalies (greffe projet 3)
├── infra/
│   ├── docker-compose.yml     # kafka, schema-registry, kafka-ui, postgres
│   └── topics/                # scripts de création de topics (partitions, réplication, compaction)
└── docs/
    ├── TASKS.md               # suivi d'avancement — SOURCE DE VÉRITÉ
    ├── adr/                   # décisions d'architecture (ADR-001, 002, ...)
    └── patterns/              # une fiche par pattern EDA appris
```

### Topics — convention de nommage

`<domaine>.<agrégat>.<type>.v<version>`

| Topic | Clé | Partitions | Nettoyage |
|---|---|---|---|
| `shop.order.events.v1` | `orderId` | 3 | delete (7j) |
| `shop.order.store.v1` | `orderId` | 3 | **compact** (event store) |
| `shop.payment.events.v1` | `orderId` | 3 | delete |
| `shop.inventory.events.v1` | `sku` | 3 | delete |
| `shop.shipping.events.v1` | `orderId` | 3 | delete |
| `shop.<x>.events.v1.dlt` | idem source | 1 | delete (30j) |
| `shop.<x>.events.v1.retry-<n>` | idem source | 3 | delete |

**Règle d'or** : la clé de partition détermine l'ordre. Tout événement du même agrégat porte la même clé. Jamais de clé nulle sur un topic métier.

---

## 3. Commandes

```powershell
docker compose -f infra/docker-compose.yml up -d
docker compose -f infra/docker-compose.yml ps
docker compose -f infra/docker-compose.yml down -v
```

```powershell
./mvnw clean verify
```

```powershell
./mvnw -pl order-service -am clean verify
```

Lancer un service **exige un `install` préalable** : `clean verify` ne publie rien dans le dépôt
local, donc `-pl <module>` ne trouve pas les modules frères et sort sur
`DependencyResolutionException`.

```powershell
./mvnw install -DskipTests
```

```powershell
./mvnw -pl order-service spring-boot:run -Dspring-boot.run.profiles=lab
```

```powershell
./mvnw test
```

```powershell
./mvnw verify -Pintegration
```

Kafka CLI (dans le conteneur) :

```powershell
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
```

```powershell
docker exec -it kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --all-groups
```

```powershell
docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic shop.order.events.v1 --from-beginning --property print.key=true
```

### URLs locales

| Service | URL |
|---|---|
| Kafka broker | `localhost:9092` |
| Schema Registry | http://localhost:8081 |
| Kafka UI | http://localhost:8080 |
| order-service | http://localhost:8091 |
| payment-service | http://localhost:8092 |
| inventory-service | http://localhost:8093 |
| shipping-service | http://localhost:8094 |
| notification-service | http://localhost:8095 |
| analytics-service | http://localhost:8096 |

---

## 4. Conventions de code

- **Événements** = `record` Java immuable dans `common-events`, jamais d'entité JPA exposée dans un topic.
- Chaque événement porte une **enveloppe** : `eventId` (UUID), `eventType`, `occurredAt`, `correlationId`, `causationId`, `aggregateId`, `version`.
- **Idempotence consumer obligatoire** : table `processed_event`, clé primaire **composite**
  `(event_id, consumer_group)`, insert avant traitement, `ON CONFLICT DO NOTHING` → skip.
  La clé est composite parce que les 5 services de la saga lisent les mêmes topics dans 5
  groupes différents : avec `event_id` seul, le premier service à traiter un événement le
  marquerait pour tous les autres. `source_topic` est journalisé mais **hors de la clé** — un
  record venu de `.retry-1` est le même événement, et l'y mettre ferait rejouer l'effet à
  chaque étage. Corollaire : la marque est posée **avant** le traitement, donc tout chemin de
  sortie du listener doit **lever** (cf. `docs/patterns/04-retry-dlq-idempotence.md`).
- **Nommage** : événements au **passé** (`OrderPlaced`, `PaymentAuthorized`), commandes à l'**impératif** (`ReserveStock`). Un topic d'événements ne transporte pas de commandes.
- **Pas de Lombok** sur les records ; Lombok toléré sur les entités JPA uniquement.
- Config dans `application.yml`, hosts/secrets via variables d'env avec défaut local.
- `spring.kafka.consumer.auto-offset-reset: earliest` en dev.
- Un package par couche : `domain`, `application`, `infrastructure.kafka`, `infrastructure.persistence`, `api`.

### Pédagogie — exigence spécifique à ce repo

Ce projet sert à **apprendre**. Donc :

1. Chaque phase terminée produit une fiche `docs/patterns/<NN>-<pattern>.md` : le problème, le mécanisme Kafka utilisé, le code clé, comment le casser pour voir l'échec, comment le vérifier.
2. Chaque décision structurante produit un ADR dans `docs/adr/`.
3. Le code des patterns porte des commentaires `// WHY:` expliquant le choix, pas le fonctionnement.
4. Toute propriété Kafka non évidente dans un `application.yml` est commentée avec son effet et son défaut.

---

## 5. Pièges connus de cette stack

- **Jackson 3** : packages `tools.jackson.databind.*` (plus `com.fasterxml.jackson.databind.*`). `ObjectMapper` immuable, construit via `JsonMapper.builder()`. Les sérialiseurs Confluent 8.4.1 peuvent encore dépendre de Jackson 2 → vérifier `./mvnw dependency:tree` et aligner.
- **`send()` dont on ignore le `CompletableFuture` perd en silence.** Rien a lire a la relecture : ni exception, ni log, ni metrique. Tout envoi passe par un `whenComplete` ou un `join()` dont l'echec est traite.
- **Le producteur refuse de demarrer si `delivery.timeout.ms < linger.ms + request.timeout.ms`.** Se declenche vite quand on bricole `linger.ms` pour mesurer le debit.
- **`max.block.ms` (defaut 60 s) est le temps que `send()` passe A BLOQUER quand le buffer est plein.** Broker mort, le buffer de 32 Mo se remplit en quelques milliers de messages et l'application parait gelee alors qu'elle fait exactement ce qu'on lui a demande.
- **`max.in.flight > 1` ne preserve l'ordre que GRACE a l'idempotence** (le broker reordonne par numero de sequence). Sans idempotence, toute valeur superieure a 1 permet qu'un lot reessaye passe apres le suivant : l'ordre de la partition, seule garantie d'ordre de Kafka, est casse.
- **`docker pause` ne provoque pas de doublon.** Geler le broker l'empeche aussi bien d'ecrire que d'accuser : il reprend ou il en etait. Le doublon exige une ecriture reussie ET un accuse perdu, donc un timeout CLIENT (`request.timeout.ms` tres court), pas une panne serveur.
- **Mesurer un reglage de producteur sans echauffement ni repetition donne des conclusions inversees.** La premiere rafale paie le JIT et la resolution du schema (773 msg/s contre 20 408 ensuite) ; et la dispersion entre essais d'un meme scenario depasse souvent l'ecart entre scenarios.
- **`Start-Job` demarre un processus PowerShell neuf, en une a deux secondes.** Toute experience qui doit agir « pendant » une rafale courte mesure en fait ce demarrage.
- **Les serdes Confluent 8.4.1 serialisent en Jackson 2**, Spring Boot 4 en Jackson 3. Pas de conflit de versions (packages differents), mais pas le meme resultat : sans module java.time enregistre, Jackson 2 ecrit un `Instant` en timestamp decimal (`1795344536.104638100`) la ou Jackson 3 ecrit de l'ISO-8601. Un passage au Schema Registry change donc silencieusement le type d'un champ du contrat (`string` vers `number`). Convertir l'evenement avec un `ObjectMapper` Jackson 2 explicite (`JavaTimeModule`, `WRITE_DATES_AS_TIMESTAMPS` desactive).
- **`json.fail.invalid.schema` vaut `false` par defaut.** Un message hors contrat part sans un mot. A mettre a `true` cote producteur ET consumer. Corollaire : la validation est faite par le **client**, jamais par le broker (qui ne lit pas les messages) ni par le registre (qui ne voit que des schemas).
- **Ne jamais laisser Confluent deriver le schema d'une classe.** La derivation de `OrderPlaced` donne un titre `"Order Placed"` (avec une espace, donc un sujet `shop.order.events.v1-Order Placed`), enveloppe chaque champ dans un `oneOf [null, ...]` et perd toute contrainte metier. Ecrire le schema a la main et le passer par `JsonSchemaUtils.envelope(schema, payload)`.
- **Avec `TopicRecordNameStrategy`, le nom du topic fait partie du sujet.** Les topics derives (`.retry-1`, `.dlt`) ont donc besoin de leur propre enregistrement, sinon la publication echoue sur `Error retrieving latest version`.
- **Supprimer un sujet avec `?permanent=true` casse le passe.** L'id du schema est inscrit dans chaque message pour toute la duree de retention : les consumers echouent ensuite sur `Schema not found; error code: 40403`. Et un producteur deja lance garde l'ancien id en cache, donc le redemarrer fait partie de l'operation.
- **Changer de format de transport n'est pas une evolution de schema.** Passer du JSON nu au format Confluent (`[0x00][id sur 4 octets][JSON]`) rend les anciens messages illisibles : `Unknown magic byte!`, puis partition bloquee faute d'`ErrorHandlingDeserializer`. Cela se traite par un topic `.v2` publie en parallele, ou par une purge assumee.
- **`ConvertTo-Json` de PowerShell 5.1 se bloque indefiniment** sur une chaine de quelques kilo-octets imbriquee dans un objet (`@{ schema = $texte } | ConvertTo-Json`). Aucune erreur, aucune requete emise : le serveur ne voit rien passer, ce qui fait d'abord soupconner le reseau. Echapper la chaine a la main.
- **`Get-Content` de PowerShell 5.1 lit dans la page de code ANSI**, pas en UTF-8. Un fichier UTF-8 contenant un signe section arrive double-encode dans ce qu'on publie. Toujours `-Encoding UTF8` quand le contenu lu part sur le reseau.
- **spring-kafka 4.2 embarque DEUX familles de serdes JSON.** `JacksonJsonSerializer` / `JacksonJsonDeserializer` utilisent Jackson 3 (`tools.jackson`) ; `JsonSerializer` / `JsonDeserializer`, sans préfixe, sont restés sur Jackson 2 (`com.fasterxml`). Les noms sans préfixe sont ceux de tous les tutoriels existants, et ce sont les mauvais ici. Vérifier par `javap -constants` plutôt que par mémoire.
- **Jackson 3 : les annotations n'ont pas changé de package.** `databind` est passé à `tools.jackson.databind`, mais `jackson-annotations` reste en `com.fasterxml.jackson.annotation` (artefact `com.fasterxml.jackson.core:jackson-annotations:2.21`, tiré transitivement par `tools.jackson.core:jackson-databind:3.1.8`). Donc `import com.fasterxml.jackson.annotation.JsonIgnore;` dans un projet Jackson 3.
- **Un accesseur dérivé fuit dans le JSON d'un record.** Une méthode préfixée `is`/`get` sur un record d'événement devient une propriété Jackson : `isRoot()` ajoutait un champ `"root": true` au message publié. `@JsonIgnore`, ou nommer sans préfixe de getter. À vérifier par un test qui assert la liste exacte des champs — sinon le champ fantôme part dans le Schema Registry.
- **PowerShell 5.1 ajoute un BOM UTF-8 quand on pipe vers un exécutable natif.** `$lignes | docker exec -i … kafka-console-producer.sh` produit une première clé `﻿order-A`, qui part sur une autre partition que `order-A` pour un affichage identique. Passer par un fichier (`Set-Content -Encoding ascii` puis `docker cp` et redirection dans le conteneur).
- **Rediriger stderr d'un exécutable natif (`2>$null`, `2>&1`) en PowerShell 5.1** transforme chaque ligne en `ErrorRecord` et stoppe le script sous `$ErrorActionPreference = "Stop"`. Les outils Kafka écrivent des avertissements sur stderr en fonctionnement normal : passer `$ErrorActionPreference = "Continue"` autour de ces appels.
- **Un consumer tué de force reste membre de son groupe ~45 s** (`session.timeout.ms`), faute de `LeaveGroup`. Pendant ce temps `--reset-offsets` est refusé (`group is inactive` attendu, `Stable` constaté) et les partitions ne sont pas réattribuées. Attendre l'état `Empty` (`--describe --state`), pas un `sleep` fixe.
- **`org.flywaydb:flyway-core` seul n'applique AUCUNE migration.** Spring Boot 4 découpe ses auto-configurations en modules : `FlywayAutoConfiguration` vit dans `spring-boot-flyway`. Avec `flyway-core` seul, le contexte démarre **sans un mot**, la table n'existe pas, et l'erreur n'apparaît qu'au premier accès — ici chaque événement partait en DLT sur `BadSqlGrammarException`. Déclarer `spring-boot-starter-flyway`. Un test d'intégration qui lance Flyway par programme ne peut pas attraper ce défaut : garder un test qui vérifie la présence de la classe d'auto-configuration.
- **Testcontainers 2.0.5** : API majeure v2, signatures de `KafkaContainer` changées vs 1.x. Ne pas copier-coller des exemples 1.19/1.21. Les **artefacts sont renommés** : `org.testcontainers:testcontainers-postgresql` et `testcontainers-junit-jupiter`, et non `postgresql` / `junit-jupiter` — ces derniers ne sont plus gérés par le BOM, et Maven sort sur « `dependencies.dependency.version` is missing ». La classe a aussi déménagé : `org.testcontainers.postgresql.PostgreSQLContainer`, non générique, remplace `org.testcontainers.containers.PostgreSQLContainer<SELF>`.
- **Déclarer un bean `KafkaTemplate` supprime celui de Boot.** `KafkaAutoConfiguration.kafkaTemplate` est `@ConditionalOnMissingBean(KafkaTemplate.class)`. Un module qui déclare un template spécialisé (un `ByteArraySerializer` pour la DLT) prive donc tout le service du template normal — et un `DeadLetterPublishingRecoverer` configuré avec une map de deux templates reçoit alors le même objet pour les deux types de payload : `SerializationException: Can't convert value of class OrderPlaced to class ByteArraySerializer`, en boucle, aucun message n'atteint la DLT. Déclarer les deux templates explicitement.
- **Flyway écarte une location qui est la sous-location d'une autre.** `locations: classpath:db/migration/shared,classpath:db/migration` donne `WARN Discarding location 'classpath:db/migration/shared' as it is a sub-location of 'classpath:db/migration'` : les deux se confondent, le script s'appelle `shared/V1__…`, et une migration locale nommée `V1__` entre en **collision de version**. Emplacements **frères**, et versions 1–99 réservées au partagé.
- **Réserver les versions 1–99 au partagé garantit que toute nouvelle migration partagée sera « out of order ».** Une base qui a déjà appliqué une migration locale `V100` refuse ensuite la `V2` partagée née après elle : `FlywayValidateException: Detected resolved migration not applied to database: 2`, et le service ne démarre pas. Les tests d'intégration partent d'une base vierge et ne peuvent **pas** attraper ce défaut — il n'apparaît que sur une base ayant un passé. `spring.flyway.out-of-order: true` sur tout service qui a ses propres migrations ; c'est sans danger tant qu'une migration partagée ne dépend jamais d'une locale (elle vit dans le jar de `common-kafka`, qui ignore les tables du service).
- **Un `@Scheduled` est inerte, et muet, sans `@EnableScheduling` sur l'application.** `order-service` a porte le polling de l'outbox (P5-T4) et sa purge (P5-T5) pendant quatre taches sans que rien ne tourne : `POST /orders` repondait 202, la ligne d'outbox etait ecrite, `attempts` restait a 0 — indiscernable d'un publisher qui attend une sequence manquante — et le topic restait vide. Aucun test ne pouvait le voir : ils appellent `publishPending()` directement. Garder un test de CABLAGE (`context.getBeansOfType(ScheduledTaskHolder.class)` non vide, et les taches attendues enregistrees), comme pour l'auto-configuration Flyway.
- **Un `fixedDelay` s'execute une premiere fois IMMEDIATEMENT au demarrage du contexte.** Un `@SpringBootTest` qui monte le contexte complet declenche donc un tour reel : ici, `./mvnw test` a publie dans le vrai broker une ligne en attente de la base de developpement, qu'aucun test n'avait ecrite. Rendre le delai initial configurable (`eda.outbox.initial-delay`) et le pousser a `1h` dans ce test : la tache reste enregistree, donc verifiable, mais ne part pas.
- **`Gauge.builder(name, obj, ToDoubleFunction)` retient sa cible par une `WeakReference`.** (`DefaultGauge`, vérifiable par `javap -p`.) Si l'objet mesuré n'est retenu que par le registre de métriques, il est collecté et la gauge remonte `NaN` **sans un mot**. Utiliser la surcharge `Gauge.builder(name, Supplier<Number>)`, qui enveloppe la lambda dans un `StrongReferenceGaugeFunction`. Et attention au sens inverse : une lambda qui lit un **champ** capture `this`, donc épingle l'instance entière dans le registre.
- **`ContainerPausingBackOffHandler` met en pause TOUT le conteneur, pas la partition.** Il appelle `pauseService.pause(container, durée)`. Sur un `.retry-1` à 3 partitions, un seul record arrivé trop tôt retarde donc les deux autres partitions. Le handler du framework n'a aucun moyen de faire mieux : `BackOffHandler.onNextBackOff(container, exception, interval)` ne reçoit **pas le record**. Pour une pause par partition, faire porter la `TopicPartition` par l'exception — c'est le seul véhicule disponible.
- **Un `RecordInterceptor` qui marque avant traitement et un chemin de sortie sans exception se combinent en une perte silencieuse.** `failure()` n'est appelé que sur exception : un listener qui sort normalement sans avoir travaillé laisse la marque en place, et au passage suivant le record est classé doublon et sauté. Et symétriquement, `failure()` ne doit défaire **que** ce que `intercept()` a posé : sinon un record passé sans déduplication mais portant un `eventId` déjà traité efface la marque d'un travail déjà fait.
- **`ExponentialBackOffWithMaxRetries` n'est plus dans spring-core 7.1.0** (il reste dans `org.springframework.kafka.support`). `org.springframework.util.backoff.ExponentialBackOff` y a gagné `setMaxAttempts(long)` **et** `setJitter(long)` : c'est celui-là qu'il faut, le jitter évitant que N instances du même groupe réessaient à la même milliseconde.
- **`-Dtest=X` avec `-am` fait échouer les modules amont** sur « No tests matching pattern ». Ajouter `-Dsurefire.failIfNoSpecifiedTests=false`. Et `-pl <module>` sans `-am` échoue tout court tant que les modules frères ne sont pas installés (cf. §3).
- **Un caractère U+FEFF *à l'intérieur* d'un script PowerShell casse l'analyseur**, avec un message qui pointe la dernière accolade du fichier (`Jeton inattendu « } »`) et non la vraie ligne. Arrive en écrivant un commentaire *au sujet* du BOM si l'outil d'écriture interprète `﻿`. Les scripts du dépôt sont écrits en **UTF-8 avec BOM** (PS 5.1 lit sinon dans la page ANSI).
- **`ConsumerGroupMetadata` est dépréciée pour suppression en kafka-clients 4.4**, ses deux constructeurs compris. Dans un test, la simuler plutôt que d'en appeler un.
- **Importer l'outbox ET la fiabilite donne DEUX beans `KafkaTemplate<String, Object>`.** `OutboxConfiguration` declare `outboxKafkaTemplate` (horloges courtes, parce que la transaction de publication reste ouverte pendant l'envoi) et `ConsumerReliabilityConfiguration` declare `eventDltTemplate` : le premier service a importer les deux — `payment-service`, en P6-T2 — ne demarre plus, sur `expected single matching bean but found 2: eventDltTemplate, outboxKafkaTemplate`. L'erreur est franche, mais le remede ne l'est pas : un `@Primary` ferait publier l'outbox avec les horloges longues de la DLT (`delivery.timeout.ms` 120 s contre 5 s), et une ligne en echec tiendrait une connexion Hikari et un verrou de ligne pendant deux minutes, toutes les 500 ms. Qualifier l'injection (`@Qualifier("outboxKafkaTemplate")`).
- **`valueToTree` d'un `BigDecimal` perd l'echelle.** `JsonNodeFactory`, par defaut, appelle `stripTrailingZeros()` sur chaque decimal converti en noeud : un montant de 120,00 EUR part sur le fil en `"amount":1.2E+2` (echelle NEGATIVE, d'ou la notation scientifique de `BigDecimal.toString`). Le message reste **valide** au regard du schema (`"type": "number"`) et lisible par tout parseur JSON — la perte est donc totalement silencieuse, et n'a ete vue qu'en lisant un topic a la main. Pour de la monnaie, l'echelle fait partie de l'information. Remede : `JsonNodeFactory.withExactBigDecimals(true)` sur le mapper Jackson 2 du serialiseur.
- **`json.value.type` ne designe qu'UNE classe, et un topic porte souvent plusieurs types.** `shop.payment.events.v1` transporte `PaymentAuthorized` ET `PaymentDeclined` : le second arrive au constructeur compact du premier, leve, et un evenement parfaitement valide part en DLT **en se faisant passer pour une panne** — le plus trompeur des symptomes, puisque tout le mecanisme de fiabilite fonctionne comme prevu sur un message sain. Aiguiller sur l'en-tete `eventType` (`EventTypeRoutingDeserializer`), avec repli sur `envelope.eventType` dans le payload pour un record sans en-tete.
- **Redefinir `accept(record, exception)` sur un `DeadLetterPublishingRecoverer` ne fait RIEN.** La classe implemente `ConsumerAwareRecordRecoverer`, dont le `accept` a deux arguments n'est qu'un `default` qui delegue a celui a **trois** (`record, consumer, exception`), et c'est par celui-la que passe le conteneur. La methode existe, `@Override` compile, un test qui l'appelle directement passe au vert — et rien ne se produit en production. Constate deux fois en P6-T3. Un test de cette couche doit entrer par la version a trois arguments et neutraliser `publish()`, pas `accept()`.
- **spring-kafka annonce en DEBUG les reports vers un etage de retry et les abandons en DLT.** Un evenement orphelin a traverse le topic principal, `.retry-1`, `.retry-2` puis la DLT en laissant exactement `WARN : 0, ERROR : 0` dans la trace du service : la mecanique censee rendre les pannes visibles etait elle-meme une panne silencieuse. Personne ne tourne en DEBUG en production. Journaliser soi-meme : WARN pour un report (le systeme reessaiera), ERROR pour un abandon (plus personne ne reprendra ce message), avec la cause **racine** et non l'enveloppe `ListenerExecutionFailedException`, identique pour tous les echecs du monde.
- **Le delai d'un etage de retry est une ECHEANCE, pas une duree d'attente.** Il se compte depuis `x-origin-timestamp`, donc rejouer un evenement vieux d'une heure lui fait traverser `.retry-1`, `.retry-2` et la DLT **en 40 ms**, sans attendre. C'est voulu, et cela rend l'attente causale (un evenement qui attend son evenement causal d'un autre topic) inoperante **au rejeu** : rejouer `shop.order.events.v1` avant les topics qui en dependent.
- **`for update` sans `skip locked`, et `order by` dans la requete de verrouillage.** L'outbox prend `for update skip locked` parce que n'importe quelle ligne en attente fait l'affaire ; le stock, non : les articles sont **nommes**, et sauter une ligne verrouillee ferait conclure a une rupture alors que l'article existe. Et l'`order by sku` est ce qui rend l'interblocage impossible entre deux commandes partageant des articles — deux transactions qui verrouillent A puis B ne peuvent pas se croiser. Le garder dans la requete **et** chez l'appelant : la redondance est le filet.
- **`on conflict (x) do nothing` ne designe qu'UN arbitre : une SECONDE contrainte unique sur la table fait LEVER l'instruction.** Et seulement sous concurrence, ce qui est le pire des cas : `shipment` portait `order_id primary key` **et** `shipment_id ... unique`, les deux derives l'un de l'autre. En sequentiel, la pre-verification sur l'arbitre trouve la ligne et ne fait rien — le test passe. En concurrence, les deux insertions passent cette pre-verification (aucune n'est encore commitee), les deux inserent, et la perdante bute sur l'index **non arbitre** : `duplicate key value violates unique constraint "shipment_shipment_id_key"` au lieu de 0 ligne ecrite. L'appelant qui lit `update() == 1` comme « quelqu'un d'autre a gagne » recoit une `DuplicateKeyException`, donc une transaction annulee et un trajet par les etages de retry pour une situation parfaitement normale. La contrainte en trop ne faisait que **redire** ce que la cle primaire garantissait deja : c'est la redondance qui cassait le `do nothing`. Une seule contrainte unique par table servant d'arbitre ; les autres unicites de fait passent par un index **non unique**, et un test le verifie (`pg_indexes` + `indexdef like '%UNIQUE%'`). Corollaire : seul un test **concurrent** sur une vraie base voit ce defaut.
- **`servis.containsAll(attendus)` est VRAI quand `attendus` est vide.** Toute completude exprimee par une inclusion d'ensembles a ce trou, et il ne se voit pas : la commande est declaree « entierement servie » des le premier evenement venu, l'etat passe a `COMPLETED`, et un `OrderCompleted` part pour une commande dont rien n'a ete servi. Le cas n'est jamais theorique — il suffit que la liste attendue vienne d'une table alimentee par une tache ULTERIEURE : les 16 commandes de la base de developpement, anterieures a P6-T5, n'avaient aucune `order_line`, et le rejeu a bien frappe 11 fois. Tester l'ensemble vide **explicitement**, et en faire un echec definitif plutot qu'un reessai : une liste attendue vide ne se remplira pas toute seule.
- **Une cle etrangere neuve casse les `truncate` des tests existants.** Ajouter `order_line references orders` a fait echouer trois tests d'integration de la phase 5 sur `cannot truncate a table referenced in a foreign key constraint` — des tests qui ne connaissent pas la nouvelle table et n'avaient aucune raison de changer. Le symptome est franc (le build echoue immediatement), mais il frappe loin du code modifie : prevoir que tout `truncate` d'une table parente est a reecrire, `truncate a, b, c` plutot que `cascade`, pour que la liste des tables effacees reste lisible dans le test.
- **Ajouter un type a un topic ne touche a aucune ligne du code de ses consumers, et c'est pour cela qu'on l'oublie.** P6-T5 a publie `OrderCompleted` sur `shop.order.events.v1` ; `payment-service` et `notification-service` y etaient epingles par `json.value.type: OrderPlaced`, et un evenement parfaitement valide est parti en DLT **en se faisant passer pour une panne** — le piege exact deja decrit deux lignes plus haut, paye quand meme, parce que rien dans le diff du producteur ne designe les consumers. Le symptome est en plus **asymetrique** : le producteur va bien, ses tests passent, et c'est un autre service qui saigne. Remede : `EventTypeRoutingDeserializer` partout des qu'un topic porte deux types, et un test de **configuration** (`getEnvironment().getProperty(...)`) par service — une configuration ne se compile pas, donc rien d'autre ne la garde. Corollaire de methode : apres avoir ajoute un type a un topic, lister ses consumers (`grep "topics = Topics.X"`) fait partie de la tache.
- **Un `@Scheduled` dont la methode LEVE n'est jamais reprogramme.** Spring journalise l'exception et abandonne la tache : plus aucun tour, pour toujours, et sans un mot de plus. Sur le balayage des commandes expirees (P6-T7) cela veut dire que plus aucune commande n'expire — le symptome est l'ABSENCE d'un evenement, donc personne ne vient s'en plaindre. Toute methode `@Scheduled` attrape ses `RuntimeException` et les journalise elle-meme ; c'est la tache qui doit survivre a un tour rate, pas l'inverse.
- **Un `interval` Postgres n'a aucune conversion JDBC vers un nombre.** `clock_timestamp() - status_changed_at as stuck_for` puis `rs.getDouble("stuck_for")` compile, passe la revue, et leve a l'EXECUTION seulement. Convertir dans la requete : `extract(epoch from clock_timestamp() - status_changed_at)`, qui rend des secondes.
- **Une memoire « cette commande est annulee » doit vivre dans la table qui porte deja la decision, pour que la CLE PRIMAIRE arbitre.** C'est l'exact miroir du piege de la seconde contrainte unique : ici c'est l'absence d'arbitre qui casse. Dans une table a part, la verification redevient une lecture suivie d'une ecriture, et deux threads — l'un traitant `OrderCancelled`, l'autre l'`OrderPlaced` sorti de `.retry-1` — lisent tous deux « rien en base » puis ecrivent chacun leur ligne : le client est debite ET la commande annulee, sans plus aucun evenement pour les relier (l'`OrderCancelled` est deja consomme). Loge dans `payment` / `reservation`, le `on conflict (order_id) do nothing` deja en place refuse l'autorisation tardive **sans une ligne de code de plus**. Corollaire : rendre `amount` et `currency` nullables pour ce statut oblige a **re-exprimer** dans la contrainte de forme les invariants des autres statuts, sinon ils disparaissent en silence.
- **Tuer `mvnw spring-boot:run` ne tue que le wrapper Maven.** Le plugin `fork`e l'application dans un java FILS : `Stop-Process` sur le processus dont la ligne de commande contient `payment-service` arrete Maven, et le service continue de consommer. Constate deux fois le 2026-12-20, en croyant monter un scenario « service arrete » que le service traitait normalement — donc en mesurant l'inverse de ce qu'on croyait. Lister les `java.exe` et tuer le fils (sa ligne de commande porte `-XX:TieredStopAtLevel=1`, pas `maven`), puis **attendre l'etat `Empty`** du groupe avant tout `--reset-offsets`.
- **Ajouter un header de contrat ne casse rien nulle part, et c'est pour cela qu'on l'oublie a moitie.** `KafkaEventPublisher` est le seul endroit qui pose les headers *pour l'outbox* — mais deux autres RECONSTRUISENT un `ProducerRecord` a la main et recopient la liste : `DltReplayService.republish()` et `LabProducerController`. Le `causationId` ajoute en P6-T8 n'etait pas dans la premiere, donc tout rejeu depuis la DLT aurait perdu la cause de l'evenement rejoue, et la trace aurait montre une **racine de plus** la ou il n'y a eu qu'un echec rejoue. Aucun test n'echoue : le message repart, il est traite, seule la trace est amputee. Remede : apres avoir ajoute un header, `grep "EventHeaders\."` et traiter chaque site de recopie ; et un test qui assert la liste **exacte** des headers republies (completude ET exclusion), pas leur presence.
- **Rien ne verifiait que le producteur pose SES headers.** `KafkaEventPublisherHeadersTest` comparait `KafkaEventPublisher.HEADER_X` a `EventHeaders.X` : deux constantes, entre elles. Il reste vert si `send()` ne pose aucun header. Or un header absent ne provoque aucune erreur — la deduplication cesse, l'aiguillage par `eventType` tombe sur son repli, la trace disparait, le tout en silence. Un test de ce genre doit capturer le `ProducerRecord` (`KafkaTemplate` mocke + `ArgumentCaptor`) et asserter `containsOnlyKeys`.
- **Un header de contrat ABSENT peut faire partie du contrat.** `causationId` n'est pas pose quand il n'y en a pas (racine, expiration). Poser `""` ou `"null"` « pour la regularite » se lirait « cause inconnue » — une cause existe, on l'a perdue — et casserait le filtre « header absent » qui isole les debuts de trace. La methode `header(record, nom, valeur)` ne pose donc rien sur une valeur nulle, et c'est a tester explicitement (`doesNotContainKey`), sinon la prochaine refactorisation « normalise » l'absence en chaine vide.
- **Flyway calcule sa somme de controle sur le fichier ENTIER, commentaires compris.** `V2__outbox.sql` porte un commentaire qui enumere « les headers de contrat » ; il est devenu incomplet en P6-T8, et le corriger ferait echouer tout service dont la base a deja applique la migration (`Migration checksum mismatch`), y compris la base de developpement. Un commentaire d'une migration appliquee est **gele** : l'explication va dans le code qui lit la table (ici le javadoc d'`OutboxRecord`).
- **Le filtre de Kafka UI 1.5 est du CEL, et la variable s'appelle `record`.** `headers['x'] == 'y'` — la syntaxe Groovy de toutes les captures d'ecran qui trainent — donne `undeclared reference to 'headers'`, renvoye en **400 sur `POST /smartfilters`** : dans l'interface, la boite de dialogue reste simplement ouverte, sans un mot, et on croit a un clic rate. La bonne forme est `record.headers["correlationId"] == "..."`. Pour diagnostiquer, appeler l'API a la main : le corps de la reponse, lui, contient l'erreur CEL exacte.
- **Une constante accompagnee d'un commentaire « doit rester egale a » est un invariant NON VERIFIE qui se presente comme une verification.** Les cinq services de la saga portaient chacun `static final int LISTENED_STAGES = 2` et ce commentaire, avec un `requireStageCount(LISTENED_STAGES)` au constructeur. Supprimer une methode `@KafkaListener` d'etage laissait la constante a 2 : le controle passait, et l'etage orphelin bloquait sa partition — le defaut meme que la constante pretendait empecher. Pire, un **nombre** ne dit rien de **quels** topics : un service qui ecoute deux topics metier et oublie le `.retry-2` de l'un des deux compte toujours deux etages, et tout a l'air juste. C'est pire que pas de controle du tout, parce que cela fait croire que la question est reglee. Remede : deriver le fait de la source de verite — ici le registre des conteneurs (`ListenerContainerRegistry.getAllListenerContainers()`, puis `getContainerProperties().getTopics()`), verifie **par topic metier**.
- **La PHASE d'un `SmartLifecycle` ne decide pas seule de l'ordre : `DefaultLifecycleProcessor.doStart` demarre d'abord les DEPENDANCES du bean** (`getDependenciesForBean`), quelle que soit leur phase. Un garde-fou de phase 0 qui recoit `ListenerContainerRegistry` **au constructeur** en fait une dependance : le registre demarre donc en premier, abonne ses conteneurs, et la verification arrive apres. Constate le 2026-12-21 — neuf `Subscribed to topic` sur `main`, puis l'echec ; l'erreur est levee, donc le defaut *semble* attrape, et c'est pour cela qu'on ne regarde pas l'ordre. Remede : resoudre la dependance **dans** `start()` (un `ObjectProvider` cote configuration, un `Supplier` cote bean) — la trace de demarrage est passee de 2 185 a 124 lignes, plus aucun consumer cree avant l'echec. A verifier en comptant les lignes de la trace, pas en lisant le message d'erreur.
- **`KafkaListenerEndpointRegistry` demarre ses conteneurs a la phase `2147483547`** (soit `Integer.MAX_VALUE - 100`, verifie par `javap -c`), et non `Integer.MAX_VALUE`. Un `SmartLifecycle` de phase 0 demarre donc **apres** l'instanciation de tous les singletons (les conteneurs sont deja enregistres) mais **avant** qu'un seul record ne soit consomme : c'est la fenetre ou un garde-fou de cablage doit lever, sous reserve du piege de dependance ci-dessus. Un `@EventListener(ApplicationStartedEvent.class)` arrive trop tard, les conteneurs tournent deja. Et attention en lisant les topics : `ContainerProperties.getTopics()` rend **`null`** quand le conteneur s'abonne par `topicPattern` ou par `topicPartitions` — un garde-fou qui ne s'en protege pas transforme sa verification en `NullPointerException` au demarrage.
- **Rendre UN producteur transactionnel casse la DLT, et le contexte ne demarre plus.** Poser `spring.kafka.producer.transaction-id-prefix` suffit a tout : Boot auto-configure alors un `KafkaTransactionManager` (son bean est `@ConditionalOnProperty` sur cette cle exacte, verifie par `javap -v`). Mais `eventDltTemplate` recoit la fabrique de Boot **elle-meme**, donc il devient transactionnel avec elle, pendant que `byteArrayDltTemplate` et `outboxKafkaTemplate`, qui recopient par `getConfigurationProperties()`, ne le deviennent pas — cette methode ne rend **pas** `transactional.id`, seul `copyWithConfigurationOverride` le reporte (et c'est le **constructeur** de `DefaultKafkaProducerFactory` qui lit la cle, appelle `setTransactionIdPrefix` puis la **retire** de la map). Le `DeadLetterPublishingRecoverer` recoit une map des deux templates et refuse le desaccord : `IllegalArgumentException: All templates must have the same setting for transactional`, levee a la creation du bean, donc **aucun** test du service ne passe plus. Remede : aligner les deux (`setAllowNonTransactional(true)` des deux cotes, pour que la republication hors transaction reste possible depuis le rejeu), avec des **prefixes distincts**.
- **Poser `transaction-id-prefix` SUPPRIME le gestionnaire de transaction de la base, et detruit l'outbox en silence.** `DataSourceTransactionManagerAutoConfiguration` est `@ConditionalOnMissingBean(TransactionManager.class)` : l'apparition du `KafkaTransactionManager` la desactive. Verifie sur `inventory-service` — le contexte ne contenait plus **qu'un seul** gestionnaire, `kafkaTransactionManager`, et `context.getBean(PlatformTransactionManager.class)` le rendait. Or **tous** les `@Transactional` de ce depot sont non qualifies : chaque instruction SQL serait partie en **auto-commit** a l'interieur d'une transaction de producteur Kafka. Le mouvement de stock et sa ligne d'outbox n'auraient plus ete ecrits ensemble — la propriete meme pour laquelle le pattern existe — et les verrous `for update` auraient ete relaches a chaque instruction. **Aucune erreur, aucun log** : les ecritures reussissent une par une. Et aucun test ne pouvait le voir : les tests unitaires des services appellent les methodes **sans proxy Spring**, donc sans transaction du tout, et les tests d'integration de l'outbox vivent dans un service qui n'est pas transactionnel. Pire, le javadoc de `PersistenceConfiguration` affirmait toujours que les quatre tables sont ecrites dans une seule transaction : la documentation devient fausse sans qu'une ligne ne change. Remede : declarer `@Bean @Primary JdbcTransactionManager transactionManager(DataSource)` dans le service — le `KafkaTransactionManager` reste present et injectable par son nom. Et comme le defaut se represente **a chaque service** qui deviendra transactionnel, sans qu'une ligne de son code ne change, un garde-fou (`DatabaseTransactionManagerValidator`, `SmartLifecycle` phase 0) leve au demarrage si le gestionnaire par defaut est celui de Kafka alors qu'une `DataSource` existe, ou si plusieurs gestionnaires coexistent sans `@Primary` (cas ou l'echec arriverait sinon au premier evenement consomme, sur `NoUniqueBeanDefinitionException`).
- **Deux fabriques qui partagent un prefixe transactionnel se barrierent, dans la MEME JVM.** Le `transactional.id` complet est le prefixe plus un suffixe tire par `DefaultTransactionIdSuffixStrategy`, et chaque `DefaultKafkaProducerFactory` a **sa** strategie, donc **son** compteur partant de 0. Deux fabriques du meme prefixe mintent donc toutes deux `prefix-0` : la seconde a appeler `initTransactions()` barriere la premiere, qui leve `ProducerFencedException` a son commit suivant. Le meme raisonnement vaut entre instances d'un service — d'ou la tension du reglage : l'identifiant doit etre **stable** d'un redemarrage a l'autre (sinon la transaction laissee ouverte par l'incarnation precedente n'est clôturee qu'au bout de `transactional.id.expiration.ms`, **7 jours** par defaut) **et** unique par instance (sinon barrierement en boucle). Un UUID tire au demarrage achete l'unicite en detruisant le fencing de son propre zombie.
- **`KafkaTemplate` fige `transactional` dans son CONSTRUCTEUR.** Il y lit `producerFactory.transactionCapable()` une fois pour toutes (`javap -c` : `invokeinterface transactionCapable` puis `putfield transactional`). Appeler `setTransactionIdPrefix` sur la fabrique **apres** avoir construit le template laisse donc un template non transactionnel sur une fabrique transactionnelle. Deux lignes dans le mauvais ordre, et le message d'erreur recu est celui du recoverer — qui ne designe ni ce bean ni l'ordre.
- **Un lecteur de test Kafka ecrit « simplement » ment, et il ment comme un fait sur Kafka.** Deux formes naives ont ete payees d'affilee en phase 7. (1) Un seul `consumer.poll()` apres `seekToBeginning` rend **un lot**, pas le topic : correct tant qu'il n'y a qu'un ou deux records, puis il tronque en silence — d'ou deux conclusions successives fausses sur le sort d'un record abandonne (« `abortTransaction()` jette le lot avant l'envoi », puis « il faut `flush()` »), la seconde etant meme *confirmee* par un test passe au vert. (2) Boucler `while (position < endOffsets)` semble corriger cela et introduit une **course** : la borne est lue une fois, juste apres l'ecriture, vaut encore 0, la boucle ne s'execute pas et la methode rend une liste **vide** — le test du commit a echoue ainsi sur `[]`. Il n'existe d'ailleurs aucune borne d'offset fiable, les offsets des records abandonnes et des marqueurs n'etant jamais livres. Forme qui tient : sonder jusqu'a N lots vides d'affilee, borne par le temps, **et** envelopper toute assertion de presence dans un `await` — le retour d'`executeInTransaction` dit que le broker a accepte le commit, pas qu'un consumer neuf le voit deja.
- **Un record abandonne N'EST PAS efface : il est ecrit, et un marqueur d'abandon le cache.** L'atomicite est donc une propriete de **lecture** — `isolation.level` du consumer, rien d'autre — d'ou l'obligation de la poser sur chaque consumer aval : un seul qui reste en `read_uncommitted` (le defaut) et toute la garantie tombe, sans un mot. Mais **ne pas en faire une assertion de test** : « le record abandonne est visible en `read_uncommitted` » s'est revele instable — vert en lancant le seul module concerne (12 s), timeout a 20 s dans le build complet, sans rien de change. Un test instable sur une propriete vraie est pire qu'inutile : il finit desactive, et il emporte les assertions voisines qui, elles, tiennent. N'asserter que la **garantie** (absence en `read_committed`), et la rendre non triviale par une **sentinelle commitee apres** l'abandon — la voir prouve que la lecture a depasse l'offset du record abandonne, sans quoi « ne contient pas » serait vrai d'une lecture qui n'a rien lu.
- **« Consumer aval » ne designe pas les services en aval : il designe TOUS les consumers d'un topic qu'un producteur transactionnel alimente.** Et dans ce depot ces topics sont **partages** : `inventory-service` republie transactionnellement vers `shop.order.events.v1.retry-N`, que **quatre** services consomment (inventory, notification, payment, shipping), chacun dans son groupe. Un service qui ne produit rien de transactionnel est donc quand meme concerne, et il le devient **sans qu'une ligne de son code ne change** — exactement comme « ajouter un type a un topic ne touche a aucune ligne de ses consumers ». Corollaire pratique : `isolation.level` se pose sur les cinq services, pas sur celui qui produit. Et il ne suffit pas de verifier que la ligne est dans l'`application.yml` : ce qui compte est ce que recoit la fabrique apres liaison relachee et surcharges, d'ou un garde-fou qui lit `ConsumerFactory.getConfigurationProperties()`. Au passage, **Boot emet TOUJOURS la cle** `isolation.level` (`KafkaProperties$IsolationLevel`, defaut `read-uncommitted`) : dans une application Boot le defaut arrive donc explicitement, et un garde-fou qui ne testerait que l'absence de la cle ne verrait jamais rien.
- **Un reacteur Maven arrete au premier module en echec laisse les rapports surefire des modules SUIVANTS dans leur etat PRECEDENT.** `./mvnw -pl a,b,c,d,e test` s'arrete sur `a`, et lire ensuite `*/target/surefire-reports/*.txt` rend, pour `b` a `e`, les chiffres du run d'avant — identiques en tout point a un vrai resultat. Paye en P7-T3 : trois services ont ete declares « passent » sur des rapports vieux de 1 000 secondes, et la conclusion inverse (le garde-fou ne mord pas sur ces services) a failli partir dans le rapport. Remede : `-fae` quand on veut l'etat de tous les modules, et afficher l'**age** du fichier (`os.path.getmtime`) a cote de chaque chiffre lu.
- **`ContainerProperties` a DEUX setters de transaction, et le mauvais donne un autre pattern sans rien signaler.** `setKafkaAwareTransactionManager(KafkaAwareTransactionManager)` est celui qui met les **offsets dans la transaction** : le conteneur appelle `sendOffsetsToTransaction()` a chaque acquittement, garde par un `ifnull` sur son champ `producer` (verifie par `javap -c` sur `KafkaMessageListenerContainer$ListenerConsumer`), et ce producteur vient du gestionnaire Kafka-aware. `setTransactionManager(PlatformTransactionManager)` accepte n'importe quel gestionnaire : y poser celui de la base **compile, demarre et fonctionne** — mais ouvre une transaction de base autour du listener et commite les offsets normalement a cote, sans aucune atomicite entre les deux. Les deux lignes se ressemblent, le resultat n'a rien a voir, et aucune erreur ne distingue l'une de l'autre. Corollaire pour `common-kafka` : le cablage doit etre **conditionnel** (`ObjectProvider`), le bean `kafkaTransactionManager` n'existant que dans les services qui posent `transaction-id-prefix` — l'exiger empecherait les quatre autres de demarrer.
- **`DefaultKafkaProducerFactory.createProducer()` appelle DEJA `initTransactions()`** quand la fabrique porte un prefixe transactionnel : elle delegue a `doCreateTxProducer`, qui le fait (verifie par `javap -c` — la methode porte jusqu'aux messages d'erreur `initTransactions() failed`). Un second appel leve, et le reflexe de l'ajouter vient du `KafkaProducer` **nu**, ou il est au contraire obligatoire. Paye en P7-T4 : l'endpoint repondait `500` avec un corps de reponse **vide** (`{"status":500,"error":"Internal Server Error"}`, pas un mot de la cause), donc rien a lire ni dans la reponse ni dans un test — seule la trace du service, ou le bytecode, repondent.
- **Le processus FILS de `spring-boot:run` ne peut pas etre trouve par le nom du module.** Le plugin passe le classpath par un fichier `@argfile` (`-cp @C:\...\Temp\spring-boot-...`), donc `inventory-service` n'apparait **nulle part** dans sa ligne de commande : filtrer dessus ne trouve que Maven, et le tuer laisse le service tourner. C'est la forme precise du piege deja note, constate une troisieme fois le 2026-12-24 — le service a continue de repondre sur `/actuator/health` apres un « arret » declare reussi (`restants : 0`). Identifier par le **port ecoute** (`Get-NetTCPConnection -LocalPort 8093 -State Listen` puis `OwningProcess`), ou a defaut par `-XX:TieredStopAtLevel=1`. Mieux : faire rendre son propre `ProcessHandle.current().pid()` par l'endpoint du laboratoire, ce qui supprime la question.
- **Tuer Docker Desktop de force laisse des sockets AF_UNIX orphelines qui l'empechent de redemarrer, definitivement.** Les fichiers de `%LOCALAPPDATA%\Docker\run` et `%LOCALAPPDATA%\docker-secrets-engine` sont des **points d'analyse** (`ReparsePoint`) que plus personne ne peut supprimer : `Remove-Item`, `[System.IO.File]::Delete` et Docker lui-meme echouent tous sur « Le systeme ne peut pas acceder au fichier », et le backend plante au demarrage sur `initializing Ingest server: listening on unix://.../sailor-ingest.sock: remove ...`. Le symptome visible est trompeur — `docker ps` rend `500 Internal Server Error` sur `_ping`, puis plus de pipe du tout — et chaque tentative de demarrage en recree. Remede : `cmd /c rmdir /s /q` sur les **dossiers** (le `rmdir` de cmd y arrive la ou la suppression fichier par fichier echoue), Docker arrete, puis un seul demarrage. Les erreurs sortent une par une, un dossier a la fois.
- **`EmbeddedKafkaKraftBroker` ne force que `offsets.topic.replication.factor`** (verifie par `javap`), pas `transaction.state.log.replication.factor` (defaut **3**) ni `transaction.state.log.min.isr` (defaut **2**). Sur le broker unique d'un test, `__transaction_state` ne peut donc pas etre cree, et `initTransactions()` attend `max.block.ms` avant de lever un `TimeoutException` qui ne mentionne ni la replication ni le topic interne. Les poser en `brokerProperties` de `@EmbeddedKafka` ; l'infra docker les pose deja depuis la phase 0.
- **Editer un fichier par decoupage d'indices (`t[:i] + neuf + t[j:]`) supprime en silence tout ce qui separe `i` de `j`.** Paye sur `docs/TASKS.md`, la source de verite du projet : l'ancre etait `"      *Verif* : \`./mvnw clean verify\`"`, qui apparait dans **presque chaque tache**. `find` a rendu la premiere occurrence — dans P0-T7 — et le decoupage a efface les **phases 1 a 7**, soit 849 lignes, en ne laissant ni erreur ni avertissement. Le fichier restait un Markdown valide, s'ouvrait normalement, et le defaut n'a ete vu qu'au debut de la tache suivante, deux commits plus tard, en cherchant la ligne de P7-T2. Deux regles : tout remplacement passe par `str.replace` precede de `assert t.count(old) == 1` (une ancre non unique devient alors une erreur franche, pas une amputation), et **jamais** d'arithmetique d'indices sur un document. Corollaire : apres toute edition programmee d'un document, comparer sa **taille** avant/apres — une edition qui ajoute un paragraphe et fait fondre le fichier de 90 Ko a 15 Ko se voit en une ligne.
- **Spring Boot 4** : starters repackagés, `@ConfigurationProperties` plus stricts, suppression des API dépréciées de Boot 3. Aucun tutoriel Boot 2/3 appliqué tel quel.
- **Spring Cloud Stream 5.1.0** : modèle fonctionnel (`java.util.function.Function/Consumer/Supplier`) uniquement. `@StreamListener` / `@EnableBinding` n'existent plus.
- **Kafka 4.x** : protocole consumer group **KIP-848** par défaut côté broker. Pas de ZooKeeper.
- **Confluent Schema Registry** absent de Maven Central → déclarer le repo `https://packages.confluent.io/maven/` dans le parent POM.
- **Postgres 18+** : le volume doit être monté sur `/var/lib/postgresql`, **pas** sur `/var/lib/postgresql/data`. L'image place les données dans un sous-dossier nommé par version majeure (pour `pg_upgrade --link`). Monter `.../data` fait sortir le conteneur en code 1 avec un message sur `pg_ctlcluster`. Tous les exemples antérieurs à Postgres 18 montent `.../data` et sont donc faux ici.
- **Schema Registry** : `SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS` attend un préfixe de **protocole de sécurité** (`PLAINTEXT://`), pas un nom de listener. `INTERNAL://kafka:19092` échoue avec `No supported Kafka endpoints are configured`, alors que `PLAINTEXT://kafka:19092` cible bien le listener INTERNAL par son port.
- **Git Bash sur Windows** : MSYS réécrit tout argument commençant par `/` en chemin Windows. `docker exec kafka /opt/kafka/bin/kafka-topics.sh` devient `C:/Program Files/Git/opt/...` et sort en code 127. Remède : `export MSYS_NO_PATHCONV=1` (déjà dans `infra/topics/create-topics.sh`), ou doubler le slash (`//opt/...`). En PowerShell, le problème ne se pose pas.
- **Pas de `curl` dans les conteneurs** `apache/kafka` ni `cp-schema-registry` (seulement `wget` et `nc` côté Kafka). Interroger le Schema Registry depuis l'hôte (`Invoke-RestMethod http://localhost:8081/subjects`), pas via `docker exec`.
- **JDK local** : Java 25 est installé à `C:\Users\mouha\Documents\WorkspaceJAVA\1-MesJDKs\MicrosoftOpenJDKs\jdk-25.0.2+10` (Microsoft OpenJDK 25.0.2+10 LTS). Le JDK par défaut du `PATH` est un **21.0.10**, qui échoue avec `error: release version 25 not supported`. Donc : positionner `JAVA_HOME` sur le JDK 25 avant tout build.

  ```powershell
  $env:JAVA_HOME = "C:\Users\mouha\Documents\WorkspaceJAVA\1-MesJDKs\MicrosoftOpenJDKs\jdk-25.0.2+10"
  ```

---

## 6. Règles de travail pour l'agent

1. **Lire `docs/TASKS.md` avant toute action.** Travailler la tâche en cours, pas en avance de phase.
2. **Mettre à jour `docs/TASKS.md`** à chaque tâche terminée : cocher, dater, lier le commit.
3. **Ne jamais inventer une version.** Vérifier sur Maven Central / Docker Hub, puis mettre à jour le tableau §1.
4. **Un commit par tâche**, Conventional Commits, scope = module (`feat(order-service): ...`).
5. **Tests avant implémentation** sur toute logique de fiabilité (idempotence, retry, DLQ, saga, EOS).
6. **Vérifier avant d'affirmer** : une tâche est "faite" seulement après exécution réelle de sa commande de vérification. Coller la sortie dans le rapport.
7. **Pas de raccourci qui masque le pattern.** Ne pas remplacer l'outbox par un `send()` direct "pour aller plus vite" — l'objectif est d'apprendre le pattern.
