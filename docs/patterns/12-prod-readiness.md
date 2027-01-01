# 12 — Prêt pour la production : six réglages, et dans chacun deux moitiés qui doivent s'accorder

> Phase 12. Infra : profils `secure` et `cluster` de `infra/docker-compose.yml`, `infra/secure/`
> (gabarit du broker, point d'entrée, certificats, ACLs), `infra/topics/create-topics.{sh,ps1}` et
> `infra/topics/align-internal-topics.{sh,ps1}`.
> Code : `common-kafka/.../outbox/` (reprise d'une ligne condamnée : `OutboxRequeueService`,
> `OutboxAdminController`, `OutboxRowState`), profil `application-secure.yml`.
> Tests : `TopicPartitionCoherenceTest`, `TopicCleanupPolicyCoherenceTest`,
> `SecureProfileWiringTest`, `SecureAclsWiringTest`, `ClusterProfileWiringTest`,
> `OutboxRequeueServiceTest`.
> À lire après [03 — garanties producer](03-garanties-producer.md),
> [01 — partitions, clés, groupes](01-partitions-cles-groupes.md) et
> [11 — observabilité](11-observabilite.md) : cette phase règle ce que les trois décrivent, et
> c'est l'observabilité qui dit si le réglage a pris.

---

## Le problème

Le laboratoire des onze phases précédentes **fonctionne**. La saga passe, les tests sont verts,
les traces sont complètes. Et pas une ligne de sa configuration n'est dimensionnée : un broker, une
réplique, des partitions choisies au hasard, aucun mot de passe, un seul thread par service — et
rien de tout cela ne se voit, précisément parce que tout fonctionne.

« Prêt pour la production » n'est donc pas une liste de cases à cocher. C'est la découverte, réglage
après réglage, que **chacun est une paire dont les deux moitiés doivent s'accorder, que le défaut
de Kafka est toujours la moitié qui dit « disponible » plutôt que celle qui dit « sûr », et que
lorsque les deux moitiés se contredisent, rien ne le signale**. Pas d'erreur, pas de log, pas de
test rouge. Le système continue de fonctionner, simplement il ne garantit plus ce qu'on croit.

Les six sections qui suivent sont ces six paires, dans l'ordre où la phase les a rencontrées.
Chacune donne le chiffre mesuré, parce que dans ce domaine un raisonnement sans mesure se retourne
une fois sur deux — et la phase en a retourné trois.

---

## Règle 1 — `partitions` ↔ `concurrency`

Le parallélisme d'un service n'est **pas** son nombre de partitions : c'est son nombre de threads
de consumer, et les partitions n'en sont que le **plafond**.

`spring.kafka.listener.concurrency` n'était déclarée nulle part. Le constructeur de
`ConcurrentMessageListenerContainer` pose `concurrency = 1` (`iconst_1` puis
`putfield concurrency:I`), et `KafkaProperties$Listener.concurrency` est un `Integer` nullable :
ne pas la poser laisse ce défaut. Mesure sur `order-service` : **27 partitions sur 9 topics**, et
tous ses identifiants de listener finissant par `-0` — plusieurs conteneurs, **un thread chacun**.
Le dépôt a donc expliqué le parallélisme par les partitions pendant neuf phases sans jamais
l'activer.

Et c'est la **troisième** fois que le même découpage se paie : `spring.kafka.listener.concurrency`
ne vaut que pour la fabrique de conteneurs **de Boot**, comme
`spring.kafka.listener.observation-enabled` (P11-T4) et comme l'instrumentation des producteurs
(P11-T1). Les deux fabriques de ce dépôt sont construites par `new`, donc rien ne les atteint.
Après câblage explicite : `notification-service` passe de 3 à **9 membres** de groupe, une partition
par thread, 5 000 records répartis 1 666 / 1 731 / 1 603, **622 rec/s** contre ~160.

Le dimensionnement, lui, se calcule. Débit mesuré de `POST /orders` : **47,7 commandes/s** ; coût de
traitement : **6,23 ms/record**, soit ~160 rec/s par partition. Donc `ceil(47,7 / 67) = 1` : **une**
partition suffirait au besoin réel. Les trois du dépôt sont là pour l'enseignement, et c'est une
raison suffisante — mais il faut le dire, sinon le chiffre a l'air d'un dimensionnement.

**L'autre moitié de la paire est irréversible.** La partition d'une clé vaut
`toPositive(murmur2(clé)) % nombreDePartitions` : changer le diviseur déplace les clés dont le reste
change, pendant que leur passé reste où il est. Mesure sur 100 000 clés de la forme réelle :
`3 → 6` déplace **50 %** des clés, `3 → 9` **67 %**, `3 → 4` et `3 → 12` **75 %** (sur les 45
`orderId` réellement en base : 51 %, 62 %, 64 %, 64 %). Doubler est donc le palier **le moins
destructeur qui existe**, et c'est encore la moitié des agrégats dont l'ordre est rompu. Il n'y a
pas de bon palier, et `--alter --partitions` n'accepte que d'augmenter. Sur un topic clé par
agrégat, la réponse à un besoin de débit est un topic `.v2` à la bonne taille.

Deux plafonds durs au passage. La **cardinalité** des clés : `shop.inventory.events.v1` est clé par
`sku` et la base en compte 8 distincts, donc au-delà de 8 partitions les suivantes resteraient vides
pour toujours. Et l'équilibrage n'est qu'**asymptotique** : 45 `orderId` tombent en `[10, 21, 14]`,
soit **+40 %** pour la plus chargée ; les 100 000 clés synthétiques tombent en
`[33 293, 33 350, 33 357]`, écart **+0 %**. « Les partitions s'équilibrent toutes seules » est vrai
d'un grand nombre de clés uniformes, et faux d'un laboratoire comme d'un trafic concentré.

---

## Règle 2 — `cleanup.policy=compact` ↔ la **clé** du record

La compaction garde la dernière valeur **par clé**. Donc ce qu'elle préserve, et ce qu'elle
détruit, est entièrement décidé par la clé — et le tableau de `CLAUDE.md` §2 annonçait
« event store » en face d'un `compact` depuis la phase 0.

Mesure sur les 228 événements réellement en base, rejoués dans un topic compacté :

| clé | records après nettoyage | octets |
|---|---|---|
| `aggregate_id` | **114** | 14 817 → 7 680 |
| `aggregate_id:sequence` | **228** | inchangé |

Et les 114 survivants sont **tous** des `OrderCancelled` : chaque `OrderPlaced` — l'événement qui
porte les lignes, le client et le montant — a disparu. Plus aucun agrégat n'est reconstructible.
**La compaction garde la réponse et jette la question.**

Ce qui a permis à l'erreur de tenir quatre phases est que le topic est **vide** : aucun producteur,
aucun consumer, donc aucune exécution pour la contredire. C'est la forme la plus durable d'une
erreur de conception, et la seule qu'aucun test d'intégration ne peut attraper. Corollaire pour le
garde-fou : vérifier le mot-clé `compact` ne suffit pas — c'est l'**étiquette** qui ment, donc
`TopicCleanupPolicyCoherenceTest` refuse les mots « event store », « journal » et « historique »
dans la cellule du tableau.

Deux faits d'exploitation qui ne se devinent pas. Un segment **actif** n'est jamais compacté, et
`segment.ms` ne s'y substitue pas : il ne mord qu'à l'écriture suivante. Mesure sur
`shop.inventory.state.v1-0`, pourtant réglé à `segment.ms=60000` : le segment **fermé** passe de 32
records à **3** (un par clé), et le segment **actif** garde **23 versions d'une seule clé** — pour
toujours, plus rien n'étant écrit. Sur un laboratoire, « l'écriture s'arrête » est la règle, donc un
topic compacté y garde en permanence tout son dernier segment. Et on ne peut pas forcer la main par
la taille : `segment.bytes` a un **plancher de 1 048 576 octets** en Kafka 4.4.

Enfin, les topics internes de Kafka Streams ne se règlent qu'à leur **création** :
`spring.cloud.stream.kafka.streams.binder.configuration.topic.*` fonctionne, mais Streams ne
réapplique rien à un changelog existant — après réglage **et redémarrage complet**, les sept topics
internes n'avaient toujours rien reçu. D'où `infra/topics/align-internal-topics.sh`, qui ne contient
**aucun nom de topic** : ils dérivent des `application.id`.

---

## Règle 3 — `partition.assignment.strategy` ↔ `heartbeat.interval.ms`

Le défaut de `partition.assignment.strategy` **contient** le coopératif et **élit** l'eager : la
valeur est la liste `[RangeAssignor, CooperativeStickyAssignor]`, et le groupe choisit le premier
commun à tous ses membres, donc `RangeAssignor`. Vérifié au broker avant tout réglage
(`ASSIGNMENT-STRATEGY = range`). La liste se lit « le coopératif est disponible » et ne l'active
pas ; une valeur explicite qui la recopie ne change **rien**.

Mesure sur 9 partitions et 2 instances, le « trou » étant l'intervalle où **personne** ne possède
une partition :

| stratégie | trou | révoquées | pour rien | coût cumulé (partition × ms) |
|---|---|---|---|---|
| `range` (défaut) | **317 ms** | 9 / 9 | 5 | **2 734** |
| `cooperative-sticky`, heartbeat 3000 | **3 063 ms** | 3 / 9 | 0 | **9 169** |
| `cooperative-sticky`, heartbeat 500 | **559 ms** | 3 / 9 | 0 | **1 672** |

Donc « cooperative-sticky, c'est plus rapide » est **faux** : laissé tel quel, il est 9,7 fois plus
long et 3,4 fois plus cher. Ce qu'il optimise est la **surface d'arrêt** — les 6 partitions
inchangées ne cessent jamais de consommer. Son second tour attend un battement de cœur : c'est
l'autre moitié de la paire, et sans elle le réglage fait l'inverse de ce qu'on cherche.

Trois bornes à connaître autour. **Face à une panne, la stratégie ne compte pour rien** : instance
tuée de force, partitions réassignées **46,97 s** plus tard, soit `session.timeout.ms` faute de
`LeaveGroup`, et c'est indépendant de la stratégie — le choix ne joue que sur les arrêts **propres**.
**Le retour en arrière n'est pas symétrique** : `[Range]` seul rejoignant un groupe en
`[Cooperative]` donne une intersection vide, `InconsistentGroupProtocolException` **en boucle**,
**3,9 Go de journal en deux minutes**, pendant que l'instance en place ne sent rien. Et
`max.poll.interval.ms` n'est pas un délai de confort : c'est le budget de traitement d'un **lot
entier**, donc il ne se lit qu'avec `max.poll.records`. À 6,23 ms/record, un lot de 500 prend 3,1 s
contre 300 s de budget — marge 40 à 96. Ce qui le menace n'est pas le débit mais l'**attente**, et
ce dépôt en a une non bornée : `on conflict do nothing` **attend** la fin d'une insertion
concurrente non commitée (mesuré : plus de 420 s, sans un mot). Un seul record bloqué suffit.

---

## Règle 4 — authentification ↔ bind

`SASL_SSL` ne remplace pas le bind loopback : il s'y **ajoute**. Un port authentifié ouvert au
réseau local reste une surface — force brute sur SCRAM, et tout ce que le broker répond avant
authentification. La règle de `CLAUDE.md` §1 ne connaît donc aucune exception, profil `secure`
compris.

Ce qui rend cette paire difficile n'est pas le principe, c'est le diagnostic : **quatre façons sur
cinq de se tromper rendent le même timeout muet, et c'est celui d'un broker absent.**

| ce que fait le client | ce qu'il reçoit |
|---|---|
| en clair sur le port `SASL_SSL` | `TimeoutException: The AdminClient thread has exited` |
| `SASL_PLAINTEXT`, bon mot de passe | le même |
| TLS sans magasin de confiance | `SSLHandshakeException ... PKIX path building failed` |
| TLS + SASL, **mauvais** mot de passe | `SaslAuthenticationException ... invalid credentials with SASL mechanism SCRAM-SHA-512` |
| tout juste | ça marche |

Seule la quatrième ligne nomme la cause — parce que c'est la seule étape qui a lieu **après** une
poignée de main réussie. Devant un timeout sur un broker authentifié, vérifier `security.protocol`
**avant** de chercher le broker. Et un client en clair sur un port TLS rend, lui,
`OutOfMemoryError: Java heap space` : l'admin client lit l'en-tête de l'enregistrement TLS comme une
taille de réponse Kafka. Le message désigne la mémoire de la JVM.

Deux points de mise en œuvre qui décident de toute la forme du profil. L'amorçage SCRAM est un
problème d'œuf et de poule : le premier utilisateur ne peut pas être créé par un client, qui devrait
être authentifié pour cela. `kafka-storage format --add-scram` est la seule réponse, et l'image
`apache/kafka` ne l'expose par **aucune** variable d'environnement — d'où un point d'entrée à nous,
et un `server.properties` écrit à la main au lieu d'être dérivé des variables `KAFKA_*`. Et changer
la **liste** des comptes SCRAM demande un volume neuf (les credentials sont écrits dans le log de
métadonnées au formatage), alors que changer un **mot de passe** se fait à chaud par
`kafka-configs --alter` : les deux opérations se ressemblent, une seule traverse un redémarrage.

---

## Règle 5 — `authorizer.class.name` ↔ `allow.everyone.if.no.acl.found`

C'est la paire la plus traître de la phase, parce que sa moitié manquante est un **défaut à
`true`**.

Un cluster dont l'authorizer est actif mais où aucune ACL n'a encore été posée se comporte
**exactement** comme un cluster sans authorizer. « J'ai activé l'authorizer » et « mes clients sont
cloisonnés » paraissent donc la même chose, et rien ne les distingue tant qu'on ne pose pas la
première ACL. Pire, la règle est évaluée **par ressource** : le jour où une seule ACL est posée sur
un topic, ce topic devient le seul protégé pendant que tous les autres restent ouverts. Le défaut
reste, et il ne couvre plus que ce qu'on a oublié.

D'où `allow.everyone.if.no.acl.found=false`, une identité SCRAM par service, et **84 liaisons
d'ACL** posées explicitement. Deux détails coûteux. Un principal mTLS est le **sujet complet** du
certificat, pas son CN : `super.users=User:CN=localhost` sur un certificat
`CN=localhost,OU=labo,O=manage-events-kafka,C=FR` fait que le broker **se refuse l'accès à
lui-même** (`ClusterAuthorizationException ... needs CLUSTER_ACTION permission`, en boucle, puis
sortie en code 1) — et le message ne nomme ni le principal attendu ni celui qui a été calculé, donc
on cherche du côté de TLS. Le séparateur des super-utilisateurs est le **point-virgule**, justement
parce qu'un DN contient des virgules.

Et la leçon de méthode : **sonder une ACL avec `kafka-console-producer` empoisonne un topic
métier**. Mesurer « cette identité a-t-elle le droit d'écrire ici ? » exige d'écrire pour de vrai, et
le message de sonde est du texte nu, donc sans l'octet magique du format Confluent. Trois lignes de
sonde dans `shop.order.events.v1`, et `analytics-service` est mort au démarrage suivant sur
`SerializationException`, les quatre topologies en `ERROR` — en faisant d'abord croire à un refus
d'ACL, puisque c'est ce qu'on venait de poser. Il n'existe **aucune** façon de mesurer un droit
d'écriture sans écrire (`Describe` est **impliqué** par `Write`, donc le voir réussir ne prouve
rien) : d'où un topic de sonde dédié, et une purge par `kafka-delete-records.sh` après coup.

---

## Règle 6 — `replication.factor` ↔ `min.insync.replicas` ↔ `acks`

Ici la paire est un **triplet**, et c'est l'**écart** entre ses deux premiers termes qui achète la
disponibilité : 3 copies dont 2 doivent accuser réception. Perdre un nœud laisse 2 ISR, et les
écritures en `acks=all` continuent. Les poser égaux (3 et 3) rendrait le cluster indisponible à la
première panne.

Mesure sur le profil `cluster` (trois nœuds KRaft, `127.0.0.1:9101-9103`), un nœud arrêté : les
trois partitions tombent à 2 ISR, plus aucune n'est menée par le disparu, et 300 messages de plus
partent en `acks=all` **sans une erreur** — 600 au total, 600 relus. Et la vérification qui compte,
le service réel : `order-service` pointé sur les trois nœuds avec un broker mort répond **202 en
436 ms**, sa ligne d'outbox est publiée sans quarantaine, et l'événement est dans le topic **du
cluster**.

**Le troisième terme est celui qu'on oublie, et il transforme un refus en invisibilité.**
`min.insync.replicas` n'a d'effet que combiné à `acks=all`. Sur un topic à
`min.insync.replicas=3` dont l'ISR est tombé à 2 :

| producteur | ce qu'il reçoit | ce que le topic en dit |
|---|---|---|
| `acks=all` | `NOT_ENOUGH_REPLICAS`, tout de suite | rien d'écrit |
| `acks=1` | `producer_send_success`, offsets **4** et **5**, `"sent":2,"acked":2` | `kafka-get-offsets` → **`:0:0`**, consumer `--from-beginning` → **0** |

Le **high watermark n'avance pas** tant que l'ISR est sous `min.insync.replicas`. Les six records
étaient dans le log du leader et invisibles de tous. Le nœud revient, ISR repasse à 3 **en 6,3 s**,
le HW saute à **6** et le consumer lit les six : rien n'était perdu, tout était en attente.

Deux instruments se contredisaient — le producteur disait « écrit, offset 5 », le lecteur d'offsets
disait « topic vide » — et le plus courant, `kafka-console-producer`, ne disait **rien du tout** :
code de sortie 0, aucune ligne, y compris avec `enable.idempotence=false`. Mesurer une écriture avec
`kafka-verifiable-producer`, jamais avec le producteur console. Ce dépôt est couvert par
construction (tout producteur transactionnel force `enable.idempotence=true`, donc `acks=all`), mais
un seul client en `acks=1` suffirait à écrire dans le noir.

Dernière borne, et elle porte sur la conception de l'expérience : **on ne peut pas observer
`min.insync.replicas=2` mordre sur trois nœuds combinés.** Perdre deux nœuds sur trois fait tomber
l'ISR sous le minimum **et** le quorum de contrôleurs (majorité = 2) **au même instant** ; ce qu'on
mesure alors n'est pas le réglage mais la mort du cluster. Pour voir le réglage seul il faut le
rendre plus exigeant que la panne — `min.insync.replicas=3` et **un** nœud arrêté —, ou bien des
contrôleurs dédiés, ou cinq nœuds.

---

## Ce que seule une panne montre

Trois arrêts, trois enseignements que personne n'aurait tirés d'une lecture du code.

**Un arrêt propre coûte 3 fois moins cher qu'un `kill`.** De l'instant de la commande jusqu'à ce
que plus aucune partition ne soit menée par le nœud disparu : `docker stop` (SIGTERM, le broker se
désinscrit) = **5,9 s** ; `docker kill` (SIGKILL) = **18,4 s**, le temps que le contrôleur constate
l'absence. C'est exactement l'écart entre un déploiement roulant et un plantage, et c'est la raison
pour laquelle un redémarrage roulant se fait **un nœud à la fois, en attendant le retour de
l'ISR** : enchaîner deux arrêts propres sans attendre revient à un double plantage. Le même
mécanisme jouait en règle 3, du côté consumer, avec 46,97 s par `session.timeout.ms`.

**Le bind loopback ne protège pas d'un conteneur**, et cela se lit dans les deux sens. Sur Docker
Desktop, `host.docker.internal` atteint un service lié à `127.0.0.1` — c'est ce qui rend la collecte
Prometheus possible sans élargir un seul bind, **et** la limite de la protection. Le corollaire
qu'on n'applique pas spontanément : la règle vaut aussi pour les listeners **internes**, ceux qui
n'ont pas de ligne `ports:` pour le rappeler. Le listener CONTROLLER du broker `secure` écoutait sur
`0.0.0.0:9093` en PLAINTEXT, sans port publié, et `nc -z kafka-secure 9093` depuis un conteneur
voisin **réussissait**. Ramené sur `localhost`, il refuse. Dans le profil `cluster` cette réduction
est impossible — un quorum réparti sur trois conteneurs doit se joindre —, et c'est pour cela
qu'elle est écrite noir sur blanc plutôt que corrigée.

**Un budget de tentatives ne mesure pas une malformation : il mesure une durée de panne.** Le défaut
est antérieur à la phase, mais c'est en vérifiant P12-T5 qu'il a fini de se payer. Deux incidents,
deux causes différentes, un même symptôme — une saga qui n'avance plus, sans une erreur. Une
coupure de broker de 22,7 s condamnait un événement sain (corrigé en P11-T7 par la frontière
`RetriableException` et un report exponentiel) ; et une marque de progrès restée au-dessus du
compteur bloquait **1 855 lignes** dont trois agrégats sur cinq étaient parfaitement sains, affamés
par un tri borné. Dans les deux cas `attempts` ne bougeait pas, donc ni erreur, ni quarantaine, ni
métrique : rien ne distinguait cela d'une file vide. Ce qui a tranché est un `jstack` — thread
`outbox-1` en `TIMED_WAITING` avec 4,3 s de CPU sur 1 866 s, donc il tournait et ne publiait rien,
ce qui élimine d'un coup le tour bloqué, le `@Scheduled` mort et le verrou. À faire **avant** de
lire le code.

La conséquence de conception est la dernière pièce de la phase : une quarantaine **à sens unique**
n'est pas un mécanisme de fiabilité, c'est une perte différée. D'où `/admin/outbox` — `GET
/quarantined` pour regarder, `POST /requeue` pour reprendre — dont le contenu réel est la liste de
ses **refus**, puisque défaire une quarantaine republie un événement métier : ligne introuvable
(404), déjà publiée (409), pas en quarantaine (409), et séquence retombée **sous la marque de
progrès** (409), ce dernier parce que la ligne serait re-condamnée au tour suivant, en 500 ms.

---

## Comment le casser pour voir l'échec

**Recopier un réglage partagé dans les trois nœuds.** Poser `KAFKA_MIN_INSYNC_REPLICAS: 1` sur le
seul `kafka-2` : le compose est valide, le cluster démarre, et la garantie est fausse **seulement
quand ce nœud mène une partition**. C'est le sabotage dont le symptôme est le plus différé de la
phase, et la raison d'être de l'ancre YAML unique.

**Compacter par `aggregate_id`.** Rejouer les 228 événements dans un topic `compact` clé par
agrégat : 114 survivants, tous des `OrderCancelled`, et plus un seul agrégat reconstructible. Le
topic reste parfaitement lisible.

**Poser `cooperative-sticky` sans toucher au heartbeat.** Le trou d'indisponibilité passe de 317 ms
à 3 063 ms et le coût cumulé de 2 734 à 9 169 : le réglage « qui améliore le rebalancing » le rend
3,4 fois pire, sans la moindre erreur.

**Revenir à `[Range]` seul** sur un groupe déjà coopératif : 3,9 Go de journal en deux minutes,
l'arrivant répond `UP` en HTTP sans rien consommer, et l'instance en place ne sent rien.

**Écrire en `acks=1` sur un topic dont l'ISR est sous le minimum.** Le producteur dit « succès,
offset 5 », `kafka-get-offsets` dit « topic vide », et le consumer ne lit rien. Remonter le nœud
fait apparaître les six records d'un coup.

**Sonder une ACL avec `kafka-console-producer`.** Trois lignes de texte nu dans un topic métier, et
le service Streams meurt au démarrage suivant sur `SerializationException` — en ayant l'air d'un
refus d'ACL.

---

## Comment vérifier

```bash
# Règle 1 — le parallélisme réel, au broker, pas dans le fichier
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --describe --group notification-service      # autant de membres que de partitions ?

# Règle 2 — ce que la compaction a gardé, segment par segment
docker exec kafka /opt/kafka/bin/kafka-dump-log.sh \
  --files /var/lib/kafka/data/shop.inventory.state.v1-0/00000000000000000000.log | tail -5
#   ... et JAMAIS par les offsets : --time -2 ne recule pas sur un topic compacté

# Règle 3 — la stratégie réellement élue par le groupe
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --describe --group inventory-service --state  # ASSIGNMENT-STRATEGY

# Règles 4 et 5 — un client par identité, et l'échec attendu pour les autres
./infra/secure/create-acls.sh
docker exec kafka-secure /opt/kafka/bin/kafka-acls.sh --bootstrap-server localhost:9094 \
  --command-config /tmp/acl-admin.properties --list | grep -c 'User:'   # une ligne par principal

# Règle 6 — l'écart RF / min ISR, puis la panne
docker exec kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:19092 \
  --describe --topic shop.order.events.v1       # ReplicationFactor, min.insync.replicas, Isr
docker stop kafka-3
docker exec kafka-1 /opt/kafka/bin/kafka-verifiable-producer.sh \
  --bootstrap-server localhost:19092 --topic shop.cluster.probe.v1 --max-messages 2 --acks -1
```

Côté build, six garde-fous dérivés des **fichiers**, parce qu'une configuration ne se compile pas :
`TopicPartitionCoherenceTest` et `TopicCleanupPolicyCoherenceTest` (les **trois** déclarations
parallèles des topics : `create-topics.sh`, `create-topics.ps1` et le tableau de `CLAUDE.md` §2), `SecureProfileWiringTest` et `SecureAclsWiringTest` (profil unique,
amorçage SCRAM, `allow.everyone.if.no.acl.found`, bind loopback), `ClusterProfileWiringTest`
(réglages partagés en un exemplaire, écart RF / min ISR, les trois votants, tout port sur
`127.0.0.1`, symétrie des deux scripts de topics), et `OutboxRequeueServiceTest` (les quatre refus,
la vue sans payload, la route absente par défaut). Chacun a été **éprouvé par sabotage**, et c'est la seule
preuve qui vaille pour un test qui lit un fichier : dix sabotages sur le profil `secure`, six sur le
profil `cluster`, sept puis deux sur la reprise d'outbox — tous attrapés, chacun par son seul test,
rapports vérifiés **frais**.

---

## Les pièges payés, et ce qui les rend invisibles

**Un garde-fou qui tire sa liste de ce qu'il doit contrôler est une tautologie.** Déjà vu en
phase 9 ; en phase 12 la forme est un test satisfait par une ligne **voisine** du même fichier
(`yaml.contains("probes:") && yaml.contains("enabled: true")` passe au vert sous le sabotage
`probes.enabled: false`, parce qu'un `enabled: true` sans rapport existe ailleurs). Trois variantes
du même défaut ont été payées : le garde-fou satisfait par son propre **commentaire**, par la
**déclaration de sa méthode d'assistance**, puis par un **réglage sans rapport**. Le seul moyen de
s'en apercevoir reste le sabotage — un test vert ne dit jamais ce qu'il ne regarde pas.

**Les rapports surefire périmés, quatre routes et une cinquième.** Le réacteur arrêté au premier
échec (P7-T3), `-Dtest='A+B'` avec `failIfNoSpecifiedTests=false` (P11-T3), un sabotage qui ne
compile pas (P11-T5), `subprocess.run(['./mvnw', ...], shell=True)` sur Windows (P12-T4) et, cette
fois, un sabotage qui **ajoute un champ à un record** et casse donc ses appelants. Le remède vaut
pour les cinq : afficher l'**âge** du rapport, et comparer sa date avant/après le lancement pour le
marquer FRAIS ou PÉRIMÉ.

**Mesurer un débit HTTP sans connexion persistante le divise par 95.** `urllib.request.urlopen` en
boucle : 0,5 commande/s. Une seule `HTTPConnection` : 47,7 commandes/s. Le premier chiffre ne mesure
pas le service, et il était arrivé dans un calcul de dimensionnement. Toute mesure de débit doit
dire quel client l'a produite.

**Un instrument de mesure peut être le défaut.** `/lab/producer/burst` ne posait **aucun** header de
contrat, là où `/one`, dans le même fichier, les posait tous. Conséquence sur le chiffre qui compte :
**0,13 ms** par record sans `eventId` (pas d'aller-retour vers `processed_event`) contre 1,61 ms
après correction — un facteur **46 sur exactement la grandeur que `max.poll.interval.ms` doit
couvrir**. Tout chiffre de débit tiré de `/burst` avant le 2026-12-31 est à lire « sans
déduplication ».

**Deux déclarations parallèles finissent par diverger.** `shop.fraud.events.v1` a vécu cinq tâches
dans `create-topics.sh` sans jamais entrer dans `create-topics.ps1` — et `CLAUDE.md` §3 fait lancer
les commandes en PowerShell, donc seul le script qu'on **ne lance pas** était complet. C'est la
raison de l'ancre YAML du profil `cluster`, et du test qui vérifie la symétrie des deux scripts.

---

## Ce que cette phase ne couvre pas

**L'authentification des endpoints.** `POST /orders`, `/admin/dlt/replay` et `/admin/outbox`
republient ou créent des événements métier sur simple appel. La seule protection est le bind
loopback, et P11-T2 a mesuré qu'il ne vaut pas contre un conteneur. `/admin/outbox` est au moins
**absent par défaut** (`eda.outbox.admin.enabled`), ce qui réduit la surface sans la fermer.
P12-T8 et P12-T9 portent ce sujet.

**Les contrôleurs dédiés.** Les trois nœuds sont en mode combined, ce qui suffit à tolérer la perte
d'un nœud mais rend, on l'a vu, certaines expériences impossibles à isoler. Un vrai déploiement
sépare les rôles.

**Le chiffrement au repos, la rotation des certificats et des mots de passe.** Les certificats sont
générés par `keytool` pour un laboratoire, l'autorité signe tout ce qu'on lui demande, et les mots
de passe sont triviaux et versionnés dans les gabarits. Rien de cela ne se transpose.

**La mise à l'échelle des services.** L'appartenance statique (`group.instance.id`) supprimerait les
46,97 s de réassignation après un plantage, au prix d'une identité stable par instance qu'un
identifiant tiré au démarrage détruirait. Non traité.

**Et un avertissement de méthode.** Trois affirmations de ce dépôt, toutes écrites « mesure à
l'appui », se sont révélées fausses : « ajouter un champ `required` est compatible »,
« `sum by (topic)` compte double », et un commentaire de migration attribuant 1 312 lignes WARN au
réessai de l'outbox. Dans les trois cas le chiffre existait ; c'est ce à quoi il se rapportait qui
était faux. Une mesure n'est une mesure que si l'on vérifie **que la chose mesurée a bien eu lieu**.
