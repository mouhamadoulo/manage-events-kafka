# 11 — Observabilité : cinq chiffres, et ce que chacun est incapable de dire

> Phase 11. Infra : `infra/prometheus/`, `infra/grafana/`, `infra/alertmanager/`, Jaeger v2 dans
> `infra/docker-compose.yml`, expérience `infra/experiments/p11t7-panne-broker.py`.
> Code : `common-kafka/.../observability/` (`TracePropagation`, `TemplateObservability`,
> `CorrelationIdRecordInterceptor`, `LogSafe`) et `common-kafka/.../health/` (trois indicateurs +
> `CachedHealthIndicator`).
> Tests : `ObservabilityWiringTest`, `TracingWiringTest`, `StructuredLoggingWiringTest`,
> `HealthIndicatorsTest`, `HealthWiringTest`, `AlertingRulesTest`, plus 6 cas `promtool`.
> À lire après [05 — outbox transactionnel](05-outbox-transactionnel.md) et
> [04 — retry, DLQ, idempotence](04-retry-dlq-idempotence.md) : ce sont leurs mécanismes que cette
> phase cherche à rendre visibles, et c'est l'outbox que la seule expérience de panne a cassée.

---

## Le problème

Un système synchrone qui tombe le fait savoir : l'appelant reçoit une erreur. Un système
événementiel, non. Chacune de ses pannes a la même forme — **un effet qui n'arrive pas**. Et
l'absence d'un événement ne lève rien, ne remplit aucun journal, ne rate aucun test. Le client a
reçu son `202`.

L'observabilité n'est donc pas un confort ajouté à la fin : c'est le seul canal par lequel ces
pannes-là existent. Mais la phase a établi quelque chose de plus désagréable, et qui en est le vrai
contenu : **chaque instrument est aveugle à une classe de pannes, et son silence ressemble en tout
point à « tout va bien »**. Un graphe vide et un système sain rendent la même image.

D'où la forme de cette fiche. L'énoncé de la tâche demandait « les cinq métriques à regarder en
premier ». Les voici, mais chacune est accompagnée de ce qu'elle ne peut pas voir — parce que
l'expérience de panne de P11-T7 a montré que, des cinq, **aucune n'a vu la panne**.

---

## Les cinq chiffres

| # | Requête | Ce qu'elle voit | Ce qu'elle ne voit pas |
|---|---|---|---|
| 1 | `up{job="eda-services"}` | un service absent de la collecte | un service qui répond en HTTP et ne consomme rien |
| 2 | `max by (service) (eda_outbox_oldest_unpublished_age_seconds)` | un événement écrit en base et jamais publié | les lignes en **quarantaine**, qui ne vieillissent plus |
| 3 | `max by (service, topic) (kafka_consumer_fetch_manager_records_lag{topic=~".*[.].*"})` | un consumer **vivant** qui ne suit pas | un consumer **mort**, et toute rafale plus courte que la collecte |
| 4 | `sum by (service, exception) (rate(spring_kafka_listener_seconds_count{result="failure"}[1m]))` | le débit d'entrée dans la machinerie de retry | un listener qui sort normalement **sans avoir travaillé** |
| 5 | `sum by (service, client_id) (rate(kafka_producer_record_error_total[1m]))` | un producteur qui n'arrive pas à écrire | un producteur **jamais créé** : la série n'existe pas |

L'ordre n'est pas décoratif. Il va de l'instrument qui conditionne la lecture des autres vers le
plus spécialisé.

### 1. `up` d'abord, parce que les quatre autres disparaissent

C'est la leçon la plus contre-intuitive de la phase, et elle commande la conception du tableau de
bord comme des règles d'alerte. `kafka_consumer_fetch_manager_records_lag` est une jauge **client** :
le consumer la publie par partition assignée et la rafraîchit à chaque fetch. Un service arrêté
n'a donc pas un lag énorme — **il n'a plus de série du tout**. Le retard d'un groupe dont plus aucun
membre ne tourne, c'est-à-dire exactement la situation où il explose, est **invisible** dans
Prometheus.

Un graphe vide se lit comme une absence de problème. D'où `up` en premier panneau, et d'où
`EdaServiceDown` qui n'est pas une alerte « en plus » mais **la moitié manquante** de l'alerte de
lag. Un `inhibit_rule` évite de garder en plus un lag périmé, cantonné par `equal: [service]` —
sans ce cantonnement, un seul service à l'arrêt éteindrait le lag des cinq autres.

Le revers, mesuré pendant la coupure de broker : `up` vaut **1 pour les six** services pendant toute
la panne, et c'est correct. La cible de collecte est le service, qui répond parfaitement en HTTP ;
c'est Kafka qui est mort. `up` répond à « est-ce que je peux encore mesurer ce service », jamais à
« est-ce qu'il travaille ».

### 2. L'**âge** de l'outbox, et surtout pas son nombre

Le nombre de lignes en attente confond deux situations opposées : dix mille lignes qui défilent en
une seconde vont bien, une seule ligne bloquée depuis dix minutes est une panne. L'âge ne les
confond pas.

C'est la seule métrique de cette phase qui ait **trouvé quelque chose toute seule**. Dès le premier
démarrage de l'indicateur de santé, `order-service` a sorti une ligne d'outbox vieille de
**960 234 s**, soit onze jours, que personne n'avait vue. Une transaction métier avait réussi et
aucun service en aval ne le savait depuis onze jours.

L'outbox se juge en réalité sur **trois** chiffres, et le troisième est de nature différente :

```
eda_outbox_pending                        une rafale en cours, ou un blocage — ne tranche pas
eda_outbox_oldest_unpublished_age_seconds un blocage, et lui seul              — seuil : 60 s
eda_outbox_quarantined                    des lignes qui ne partiront PLUS     — seuil : 1
```

Une ligne en quarantaine n'est pas en retard : elle est abandonnée, et elle **arrête son agrégat**
(cf. [fiche 05](05-outbox-transactionnel.md)). Elle sort donc des deux premières jauges, et son
seuil est `1`, pas un centile.

Dernier point, acquis par le correctif de P11-T7 : depuis qu'un échec **transitoire** ne met plus en
quarantaine mais reporte la ligne à `next_attempt_at`, une ligne reportée doit rester comptée
« en attente ». C'est la condition pour que ces deux instruments restent les seuls capables de
signaler une ligne qui ne part pas.

### 3. Le lag : un consumer bloqué, jamais une rafale

Mesure qui a dicté toute la forme des règles d'alerte : **5 000 événements publiés à 9 310 msg/s**
ont été consommés par `notification-service` en **moins de deux secondes**. Avec
`scrape_interval: 10s`, `max_over_time(kafka_consumer_fetch_manager_records_lag[10m])` vaut **0** sur
les trois partitions, et le lag côté broker vaut 0 à chaque sondage. Le retard a existé, aucun
instrument ne l'a vu.

**Un retard plus court que l'intervalle de collecte est invisible, et aucun seuil n'y change rien.**
Le `for:` d'une alerte n'est donc pas un réglage de confort : c'est l'énoncé des pannes qu'on est
capable de voir. Corollaire de méthode : éprouver une règle de lag par une rafale est une impasse,
`promtool test rules` est fait pour cela.

Et le filtre `topic=~".*[.].*"` n'est pas cosmétique. **Chaque série de lag existe en double**, une
fois avec le nom du topic tel quel (`shop.payment.events.v1.retry-2`) et une fois points remplacés
par des underscores — 54 lignes pour 27 séries réelles, 18 couples `(service, topic)` pour 9 topics.
Micrometer porte déjà les deux, ce n'est pas le rendu Prometheus. Les deux orthographes étant deux
**valeurs** du même label, `sum by (service, topic)` ne somme rien, mais le **nombre** de séries
double, donc le nombre d'alertes et de notifications : un opérateur cherche un second problème qui
n'existe pas. Et une agrégation qui laisse tomber le topic, elle, double bien la valeur —
`sum by (service)` rend **120** pour un retard réel de 60 et **300** pour 150.

### 4. Les échecs de listener : le débit d'entrée dans le retry

`spring_kafka_listener_seconds_count{result="failure"}` est la mesure la plus directe de ce que la
[fiche 04](04-retry-dlq-idempotence.md) construit : un taux non nul signifie que des records partent
vers les étages de retry. Étiquetée par `exception`, elle dit au passage **lesquels**.

Son angle mort est connu et il est structurel : elle compte les sorties **par exception**. Un
listener qui sort normalement sans avoir travaillé ne compte pas — c'est le défaut déjà documenté de
l'intercepteur qui marque avant traitement, et c'est pourquoi tout chemin de sortie d'un listener de
ce dépôt doit **lever**.

### 5. Les erreurs producteur, qui n'existaient pas sur la moitié des producteurs

Le vrai contenu de P11-T1. `KafkaMetricsAutoConfiguration` expose un
`DefaultKafkaProducerFactoryCustomizer`, et `KafkaAutoConfiguration` ne l'applique qu'à **sa propre**
fabrique. Or ce dépôt en construit deux à la main : celle de l'outbox (horloges courtes) et celle de
la DLT brute (sérialiseurs différents). Mesure sur `order-service` après cinq publications réelles :

```
spring_kafka_template_seconds_count{name="outboxKafkaTemplate"}   5
familles kafka_consumer_*                                       103
familles kafka_producer_*                                         0
```

Le chemin d'écriture par lequel passe **chaque événement métier** n'avait ni taux d'erreur, ni
latence de requête, ni octets envoyés. Ce qui rend la lacune difficile à voir n'est pas son silence
mais sa **compagnie** : les timers de `KafkaTemplate` et les 103 familles côté consumer, eux,
étaient bien là. On regarde un tableau de bord fourni en concluant que l'instrumentation est faite.

Après `addListener(new MicrometerProducerListener<>(registry))` sur chaque fabrique construite à la
main, plus un `client.id` explicite : **270 familles contre 185**, dont **83 `kafka_producer_*`**.

Deux pièges de mesure, payés dans cet ordre. **Un producteur n'existe pas avant son premier envoi** —
`producerAdded` n'est appelé qu'à la création, que la fabrique fait paresseusement, donc une métrique
absente sur un service fraîchement démarré ne prouve rien ; il a fallu publier pour que la question
ait un sens. Et symétriquement : **les métriques de la DLT restent à zéro en fonctionnement normal**,
ce qui est précisément l'information utile ; un tableau de bord qui n'affiche que ce qui existe déjà
les montrera absentes le jour où elles comptent.

---

## Le sixième instrument, et le seul qui ait vu la panne

L'expérience de P11-T7 — broker coupé 60 s, six services debout — est le juge de toute la phase.
Verdict :

| Instrument | Ce qu'il a dit pendant la panne |
|---|---|
| `up` | **1 pour les six**, tout du long |
| séries de lag | ne disparaissent pas, elles **augmentent** : 76, puis 82, puis 88 |
| règles d'alerte | **une seule** a parlé, `EdaOutboxStuck`, et seulement parce qu'une vieille ligne la tenait déjà active |
| `/actuator/health` | `kafkaBroker` **DOWN en moins de 8,5 s**, readiness **503** |

**De tout l'outillage de la phase 11, seul l'indicateur de santé a vu la panne.** Les métriques n'ont
rien dit, les règles non plus. Ce n'est pas un défaut de réglage : les métriques Kafka sont publiées
**par les clients**, qui vont très bien — ils n'arrivent simplement pas à parler au broker.

Et le vrai contenu d'un indicateur de santé n'est pas ce qu'il mesure, c'est le **statut** qu'il
rend. `DOWN` est une **instruction**, pas une description : sur un orchestrateur, dans la sonde de
vivacité, il fait redémarrer le conteneur. Or aucune des trois pannes surveillées ici ne se répare
par un redémarrage, et deux l'aggravent — redémarrer un consumer en retard provoque un rebalance,
pendant lequel plus personne ne consomme sa partition ; l'outbox vit en base, donc le redémarrage
n'interrompt que celui qui la vidait. D'où :

```
kafkaBroker   DOWN       readiness seulement, jamais liveness
consumerLag   DEGRADED   aucun groupe de sonde
outbox        DEGRADED   aucun groupe de sonde
```

Mesuré avec `docker stop kafka` : **liveness 200 UP en 49 ms**, **readiness 503 en 2 020 ms**. Le
service reste vivant, il cesse d'être prêt. Et un échec de **mesure** n'est pas une panne : broker
injoignable, `consumerLag` rend `UNKNOWN`, sinon la même panne serait comptée deux fois et
masquerait l'information propre à chaque indicateur.

Un détail qui n'a rien d'un détail : le retard se lit **au broker** (offsets commités contre fin de
log), et non par `kafka_consumer_fetch_manager_records_lag`. Un indicateur bâti sur la jauge client
répondrait `UP` au moment précis où il devrait parler.

---

## Les trois couches, et ce que chacune est seule à pouvoir dire

| Couche | La question à laquelle elle répond | Son angle mort |
|---|---|---|
| **métriques** | « combien, et depuis quand » — agrégé, bon marché, historisable | une seule commande ; tout ce qui est plus court que la collecte |
| **traces** | « où est passée **cette** commande » — causalité, latence par étape | échantillonné, et sans valeur passé la durée de rétention |
| **journaux** | « pourquoi » — la cause racine, le message d'erreur | aucune vue d'ensemble, et noyés dès que ça va mal |

Le dernier angle mort a été mesuré, et il est brutal. Pendant la coupure de broker : **4 931 lignes
WARN** de reconnexion sur les cinq services de la saga en cinq minutes, et `analytics-service` seul
en a écrit **27 949**, dont **21 633 INFO d'AdminClient** — Kafka Streams sonde ses topics par
topologie, et chaque échec s'y journalise en INFO. Dans un dépôt où le journal sert de **preuve**,
une panne de broker noie l'instrument de mesure : le `grep` qui cherchait une ligne métier en rend
des milliers.

### Les traces : le découplage rend la causalité invisible

La saga publie par **outbox**. La ligne est écrite dans la transaction métier, sous le span du cas
d'usage, et publiée plus tard par un `@Scheduled` où plus aucun span n'est actif. Le `traceparent`
ne survit donc pas au découplage, et l'enveloppe des événements n'a aucune raison de le porter — l'y
mettre obligerait à faire évoluer douze schémas JSON pour une information qui n'est pas du contrat.
D'où une **colonne** `traceparent` sur `outbox`, nullable, capturée à l'écriture et restaurée à la
publication. Un parent déjà terminé est parfaitement légal ; un `Link` OpenTelemetry donnerait N
traces reliées deux à deux, ce qui, à lire, n'est pas une saga.

Le défaut qui était la tâche entière : après tout le câblage,
**560 traces, aucune à plus d'un service**. `spring.kafka.listener.observation-enabled` ne vaut que
pour la fabrique de conteneurs de *Boot*, et les cinq services passent par les deux fabriques
construites à la main — le `traceparent` du record n'était donc jamais **extrait**, et chaque service
ouvrait sa propre trace. Aucune erreur, des traces partout, complètes *pour un service*. Le seul
indice était une **colonne de MDC vide** sur les threads `...Container#N-0-C-1` alors que le thread
`outbox-N` du même service en portait une. Pas un message d'erreur : une colonne vide.

Après correction, une commande donne **une trace de 25 spans couvrant les cinq services**, 2 641 ms :

```
  +     0.0 ms    246.6 ms  order         http post /orders
  +   542.3 ms    311.4 ms    order         outbox publish
  +   591.6 ms    262.6 ms      order         shop.order.events.v1 send
  +  1193.8 ms     23.8 ms        payment       shop.order.events.v1 process
  +  1197.1 ms      6.9 ms        notification  shop.order.events.v1 process
  +  1205.2 ms     10.7 ms        shipping      shop.order.events.v1 process
  +  1334.0 ms      7.1 ms        inventory     shop.order.events.v1 process
```

Le gain pédagogique est dans le **trou** : 296 ms et 476 ms entre la fin du span métier et le début
d'`outbox publish` sur deux commandes, soit l'attente du prochain tour de polling. Un retard de
publication cesse d'être une jauge agrégée pour devenir une barre que l'on voit, commande par
commande.

Deux réglages à poser explicitement, parce que leurs défauts sont des pièges : l'échantillonnage vaut
**0,1**, donc neuf commandes sur dix ne laissent aucune trace — on s'en aperçoit en cherchant celle
qui a échoué ; et une métrique de plus, non demandée, part vers Jaeger si l'on ne retire pas
`micrometer-registry-otlp` du starter.

### Les journaux : `traceId` est une exécution, `correlationId` est une affaire

Avec le seul tracing, rejouer un événement depuis la DLT trois jours plus tard ouvre une trace
**neuve** : plus aucun champ ne relie les deux. L'enveloppe porte pourtant un `correlationId` depuis
la phase 1 — un identifiant d'**affaire**, là où `traceId` identifie une **exécution**.

Les deux sont donc posés dans le MDC, et le JSON est natif sous Boot 4 :
`logging.structured.format.console: ${LOG_FORMAT:ecs}`, rien d'autre — aucun
`logstash-logback-encoder`, aucun `logback.xml`. ECS place les entrées du MDC **à la racine** de
l'objet, donc `correlationId`, `traceId` et `spanId` sont filtrables par
`jq 'select(.correlationId == "…")'`. Et comme Boot teste la clé par `hasLength`, `LOG_FORMAT=`
(vide) redonne le texte lisible à l'œil : un interrupteur complet, nécessaire dans un dépôt qui lit
ses journaux comme preuve.

Deux décisions qui ne se devinent pas.

**L'ordre de composition des intercepteurs.** `CompositeRecordInterceptor.intercept` s'arrête au
premier délégué qui rend `null`, et la déduplication rend `null` sur un doublon. La correlation passe
donc **devant**, sans quoi la ligne « doublon sauté » — exactement celle qu'on va chercher en se
demandant pourquoi un événement n'a rien produit — n'aurait pas d'identifiant. Dans l'autre sens rien
à payer : `afterRecord` est appelé sur **tous** les délégués, y compris quand le record a été sauté.

**Le trou de couverture.** L'intercepteur ne voit que les records **consommés** ; le thread de
l'outbox n'en consomme aucun. Mesure avant correction : **40 lignes** portant un `traceId` et aucun
`correlationId`, toutes sur `outbox-N` — dont les **cinq** lignes « publie \<Type\> eventId=… »,
c'est-à-dire précisément celles qu'on lit pour savoir si l'événement est parti. Repris de la **ligne
d'outbox**, comme le `traceparent`, et pour la même raison. Après : **5 services, 74 lignes**
portant un `correlationId` contre 46, et il ne reste hors couverture que trois lignes de validation
Hibernate sur un thread HTTP.

---

## Comment le casser pour voir l'échec

Six expériences, toutes faites, et dont **le résultat le plus instructif est que la moitié ne montre
rien**.

**Couper le broker 60 s** (`infra/experiments/p11t7-panne-broker.py`). Attendu : des alertes.
Observé : `up` à 1 pour les six, le lag qui *augmente* en nombre de séries, une seule alerte et
seulement par héritage. Seul `/actuator/health` bascule, en moins de 8,5 s. La reprise, elle, tient :
readiness à 200 en **5,9 s** après `docker start kafka`, liveness jamais sorti de 200.

**Poster une commande pendant la coupure.** `POST /orders` répond **202 en 41 ms**, la commande est
en base, et son `OrderPlaced` part en quarantaine en **22,7 s** (dix tours à ~2,5 s). Avant le
correctif de P11-T7 : `att=10 publie=false quarantaine=true`, personne en aval n'en saurait jamais
rien, et la cascade bloque derrière lui l'`OrderCancelled` du balayage d'expiration. Après :
`att=6 publie=true quarantaine=false`, reports de 1,2 s, 2,0 s, 4,1 s, 8,0 s, 15,8 s, 32,1 s, et la
saga repart seule.

**Une rafale de 5 000 événements.** Consommée en moins de deux secondes ; le lag reste à **0** dans
Prometheus comme au broker. La panne a eu lieu, l'instrument ne la voit pas.

**Arrêter un service.** Ses séries de lag disparaissent ; `EdaServiceDown` est la seule à parler.
Les six arrêtés : 6 alertes firing, 6 reçues par Alertmanager, 6 groupes conformes au `group_by`.

**Poster une alerte synthétique** en `POST /api/v2/alerts` : le seul moyen raisonnable d'éprouver le
routage et les `inhibit_rules`. Celle du service arrêté ressort `suppressed` avec son `inhibitedBy`,
celle d'un service témoin reste `active` — ce qui mesure que le `equal` cantonne bien l'inhibition.

**Retirer `observation-enabled` d'une fabrique construite à la main.** La trace se coupe au service,
sans une erreur, et les traces restantes sont plausibles. C'est le mode de panne le plus dangereux de
la phase : une métrique absente laisse un graphe vide, une extraction de contexte absente
**fabrique** des traces fausses.

---

## Comment vérifier

```powershell
docker compose -f infra/docker-compose.yml up -d
```

```powershell
curl.exe -s http://localhost:8091/actuator/prometheus | Select-String -Pattern "eda_outbox"
```

```powershell
curl.exe -s -o NUL -w "%{http_code} %{time_total}`n" http://localhost:8091/actuator/health/readiness
```

Les trois réponses qui comptent : `200` quand tout va, `503` quand le broker est coupé, et un statut
`DEGRADED` **en 200** quand l'outbox traîne — un état visible sans automatisme, le mapper HTTP par
défaut ne connaissant que `DOWN` et `OUT_OF_SERVICE`.

```powershell
docker exec prometheus promtool test rules /etc/prometheus/rules/eda_test.yml
```

6 cas : déclenchement après 30 s et pas avant, pic plus court que le `for` qui ne déclenche jamais,
une seule alerte malgré les deux orthographes du topic, agrégation sans le topic, `up == 0` à une
minute, outbox bloquée. C'est la seule façon correcte d'éprouver une règle d'alerte — pas une rafale.

```powershell
./mvnw -pl common-kafka test -Dtest=ObservabilityWiringTest,TracingWiringTest,StructuredLoggingWiringTest,HealthIndicatorsTest,HealthWiringTest,AlertingRulesTest
```

Tous ces garde-fous sont **dérivés des fichiers** et non d'une liste écrite à côté : `prometheus.yml`
est une seconde déclaration de la liste des services, exactement comme les deux scripts de création
de topics qui avaient divergé pendant quatre tâches.

---

## Les pièges payés, et ce qui les rend invisibles

| Piège | Pourquoi on ne le voit pas |
|---|---|
| Boot n'instrumente que **sa** fabrique de producteur | les 103 familles côté consumer sont bien là |
| Boot n'instrumente que **sa** fabrique de conteneurs | il y a des traces, complètes — pour un service |
| un producteur n'existe pas avant son premier envoi | la métrique absente est vraie, et ne dit rien du câblage |
| les séries de lag disparaissent avec le consumer | un graphe vide se lit comme « tout va bien » |
| chaque série de lag existe en double | les deux valeurs sont identiques, seul leur **nombre** change |
| `allowUiUpdates: true` | Grafana cesse de relire le fichier, sans un log |
| `\.` dans une requête PromQL | l'erreur d'un panneau provisionné n'apparaît que dans le navigateur |
| `-Dtest='A+B'` | aucun test exécuté, build vert, rapports de la fois d'avant |
| un garde-fou satisfait par son propre commentaire | il se tait, pour toujours |
| un garde-fou satisfait par une ligne voisine du même fichier | idem, et le fichier est commenté partout |
| un budget de tentatives qui ne regarde pas la nature de l'échec | il mesure une **durée de panne**, pas une malformation |
| une affirmation « mesure à l'appui » dont la mesure portait sur autre chose | le chiffre est juste, c'est la phrase qui est fausse |

Les trois garde-fous défaillants sont la même faute sous trois formes, et elle est pire que
l'absence de contrôle : **un test vert ne dit jamais ce qu'il ne regarde pas**. Seul le sabotage
l'établit — et un sabotage doit être un **remplacement** qui **compile**, sinon il ne se défait pas
et laisse les rapports du run précédent.

---

## Ce que cette phase ne couvre pas

- **Aucune alerte ne sort du poste.** Le récepteur Alertmanager n'a aucune intégration sortante
  (`receivers: [{name: labo}]`) : c'est un choix, et il suffit à prouver qu'une règle part.
- **Le lag réel d'un groupe arrêté n'est collecté nulle part.** Il ne se lit qu'au broker
  (`kafka-consumer-groups.sh --describe`) ou via un exporter dédié, qu'il n'y a pas ici.
- **Le bind loopback ne protège pas contre un conteneur.** La collecte fonctionne sans élargir aucun
  bind, parce que la passerelle de Docker Desktop relaie depuis l'hôte — donc tout ce qui tourne
  dans Docker sur ce poste atteint les six services, Kafka UI compris. Et ce compose, porté sur un
  hôte Linux, ne collecterait plus rien.
- **Les traces sont en mémoire.** Jaeger v2 sans stockage : un redémarrage les perd, et son API de
  requête est la v3, l'ancienne rendant `404`.
- **Rien ne mesure le coût de l'observabilité.** Ni l'empreinte de la collecte, ni celle de
  l'export OTLP à un échantillonnage de 1.0.
- **La cardinalité n'est pas bornée.** Les contrôleurs de laboratoire construisent des fabriques
  **par requête** ; les instrumenter ferait exploser le nombre de séries, d'où leur exclusion
  explicite du garde-fou.
- **Aucun de ces instruments n'est authentifié**, pas plus que le reste du labo. Prometheus, Grafana,
  Alertmanager et Jaeger sont en clair sur le loopback jusqu'à la phase 12.
