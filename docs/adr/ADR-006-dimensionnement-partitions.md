# ADR-006 — Trois partitions par topic métier, et pourquoi ce chiffre ne bougera pas

- **Statut** : accepté
- **Date** : 2026-12-31
- **Phase** : 12 (P12-T1)
- **Contexte** : les topics du dépôt portent `3` depuis la phase 0, posé sans justification écrite.
  P12-T1 demande un raisonnement, pas un chiffre arbitraire.
- **Porte sur** : tout topic métier (`shop.*.events.v1`, leurs étages `.retry-n`, `shop.order.store.v1`,
  `shop.inventory.state.v1`), et par consequence sur P12-T3 (rebalancing) et P12-T6 (multi-broker)

---

## Décision

**1. Les topics métier gardent 3 partitions, les DLT gardent 1.** Ce n'est pas un choix de débit :
le débit du labo tient dans une seule partition, et le calcul ci-dessous le montre. C'est un choix
**pédagogique** — à une partition il n'y a ni rebalancing à observer, ni ordre partiel à casser, ni
distribution de clés à mesurer, donc la moitié du programme des phases 1 à 9 n'aurait pas eu de
support. Le dire est la décision ; le laisser croire à un dimensionnement de capacité serait faux.

**2. Une DLT reste à 1 partition.** Elle n'est pas un chemin de débit mais un chemin de lecture
humaine, et une seule partition rend l'ordre d'arrivée total, donc lisible.

**3. Le nombre de partitions ne sera pas augmenté sur ce dépôt.** L'augmenter casse le lien
clé → partition, donc l'ordre par agrégat, qui est la seule garantie d'ordre de Kafka et la
propriété sur laquelle reposent la saga (clé `orderId`), l'event store et les projections. La
mesure ci-dessous chiffre ce que coûterait chaque palier.

**4. Le parallélisme se règle par `concurrency` ou par le nombre d'instances, pas par les
partitions.** Les partitions en sont le **plafond**, jamais la cause. Ce dépôt ne déclare aucune
`concurrency`, donc tourne à 1 thread par listener : le constat est documenté ici plutôt que
corrigé, parce que le corriger relève de P12-T3.

---

## Le problème

« Combien de partitions » est la seule décision de ce dépôt qui soit **irréversible dans un sens**
et **destructrice dans l'autre** : on ne peut pas réduire, et augmenter casse l'ordre. Elle est
prise au premier `kafka-topics.sh --create`, avant la moindre ligne de code métier, et elle survit
à tout le reste.

Trois questions distinctes se cachent derrière ce chiffre unique, et les confondre est l'erreur
habituelle :

1. **De combien de parallélisme ai-je besoin ?** — c'est un calcul, et il donne ici *une*.
2. **Combien de clés distinctes ai-je ?** — c'est un plafond dur, et il donne ici *huit*.
3. **Que coûte une partition de plus ?** — c'est une addition, et elle est plus grande qu'on ne
   croit parce que les étages de retry multiplient tout par trois.

---

## Ce qui force un nombre de partitions

### Le calcul de débit, et ce qu'il donne vraiment ici

Un consumer traite les records d'une partition **séquentiellement**. Le plafond d'une partition est
donc l'inverse du temps de traitement d'un record. Mesure sur l'infra réelle, 60 commandes postées,
deltas de `spring_kafka_listener_seconds_{sum,count}` par listener :

| Service | Topic consommé | ms / record | plafond d'une partition |
|---|---|---|---|
| `order-service` | `shop.payment.events.v1` | 12,02 | 83 rec/s |
| `payment-service` | `shop.order.events.v1` | 15,03 | 67 rec/s |
| `inventory-service` | `shop.order.events.v1` | 6,23 | 160 rec/s |
| `inventory-service` | `shop.payment.events.v1` | 12,42 | 81 rec/s |
| `shipping-service` | `shop.order.events.v1` | 12,89 | 78 rec/s |
| `notification-service` | `shop.order.events.v1` | 6,78 | 148 rec/s |

Le plus lent plafonne à **67 records/s par partition**. La formule est alors
`partitions = ceil(débit cible / plafond)`, et le débit cible de ce labo est celui de son seul
producteur métier : `POST /orders` mesuré à **47,7 commandes/s** (médiane 20 ms, p95 30 ms, sur une
connexion persistante).

**47,7 / 67 < 1 : une partition suffit.** Et il faudrait viser 1 000 commandes/s pour que
`ceil(1000 / 67) = 15` partitions devienne la bonne réponse. Autrement dit, le chiffre 3 de ce
dépôt n'a jamais été justifié par le débit, et ne pouvait pas l'être — ce qui est précisément la
réponse que P12-T1 attendait.

### La cardinalité des clés, qui est un plafond dur

Une partition ne reçoit des records que si une clé y tombe. `shop.inventory.events.v1` est clé par
`sku`, et la base de développement en compte **8** distincts : au-delà de 8 partitions, les
suivantes resteraient **vides pour toujours**, et aucun réglage ne les remplirait. La distribution
réelle sur 3 partitions le montre déjà :

```
orderId          45 cles sur 3 partitions -> [10, 21, 14]   ideal 15,0, ecart max +40 %
sku               8 cles sur 3 partitions -> [ 3,  2,  3]   ideal  2,7, ecart max +13 %
customerId       37 cles sur 3 partitions -> [16,  9, 12]   ideal 12,3, ecart max +30 %
orderId x100000             sur 3 partitions -> [33293, 33350, 33357]  ecart max +0 %
```

Le hachage de Kafka n'est équilibré qu'**asymptotiquement**. À 45 clés, la partition la plus
chargée en porte **40 % de plus** que sa part ; à 100 000, l'écart disparaît. Un labo n'atteint
jamais le régime asymptotique, et une production non plus quand un client pèse plus que les
autres : « les partitions s'équilibrent toutes seules » est vrai d'un grand nombre de clés
**uniformes**, pas d'un petit nombre ni d'un trafic concentré.

### Le parallélisme n'est pas le nombre de partitions

Mesure au broker, les six services lancés :

```
groupe                     partitions   topics
order-service                      27        9
inventory-service                  18        6
shipping-service                   18        6
notification-service                9        3
payment-service                     9        3
analytics-service-* (4 groupes)    24        8
TOTAL assignees                   105
```

`order-service` suit donc **27 partitions**. Et il les traite avec **un thread par listener** :
aucun `application.yml` du dépôt ne déclare `spring.kafka.listener.concurrency`, et le constructeur
de `ConcurrentMessageListenerContainer` pose `concurrency = 1` (vérifié au bytecode : `iconst_1`
puis `putfield concurrency:I`). Les identifiants de listener relevés dans les métriques le
confirment tous — `...KafkaListenerEndpointContainer#0-0`, `#4-0`, `#5-0`, `#6-0` : plusieurs
conteneurs, un seul thread chacun.

Le parallélisme effectif d'un service de ce dépôt est donc son **nombre de `@KafkaListener`**, et
les 3 partitions d'un topic sont lues séquentiellement par un unique thread. Les partitions sont un
plafond que personne n'atteint : elles coûtent sans rendre.

---

## Ce qu'une partition coûte

L'addition réelle du poste, relevée par `kafka-topics.sh --describe` :

```
32 topics, 178 partitions au total
  dont 122 internes :  __consumer_offsets 50, __transaction_state 50, _schemas 1,
                       4 changelogs x3 = 12, 3 topics de repartition x3 = 9
  donc  56 metier pour 6 services
```

Trois choses que ce décompte rend visibles.

**Les étages de retry multiplient par trois.** Un topic métier qui passe par `.retry-1` et
`.retry-2` coûte 9 partitions, pas 3. Les quatre topics de la saga pèsent à eux seuls
`4 x 3 x 3 = 36` partitions, plus 4 DLT.

**Les deux topics internes de Kafka pèsent autant que tout le métier.** `__consumer_offsets` et
`__transaction_state` portent 50 partitions chacun, par défaut, indépendamment de la taille du
déploiement. Le second n'existe que parce que la phase 7 a rendu `inventory-service` transactionnel.

**Une transaction se paie par partition touchée.** Mesure de P7-T5 : le coût fixe d'une transaction
est d'environ **2 ms**, et il se compose d'un `AddPartitionsToTxn`, d'un `EndTxn` et d'un marqueur
de contrôle **par partition**. Multiplier les partitions multiplie donc le coût de chaque
transaction d'un producteur transactionnel, pour un débit qui, lui, ne suit que si le parallélisme
suit.

---

## Ce qu'on ne pourra pas défaire

`kafka-topics.sh --alter --partitions` n'accepte que d'**augmenter** ; il n'existe aucune opération
de réduction. Et augmenter change le modulo : la partition d'une clé est
`toPositive(murmur2(cle)) % nombreDePartitions`, donc toute clé dont le reste change part ailleurs,
pendant que son passé reste où il est. Deux consumers lisent alors les deux moitiés de l'histoire
d'un même agrégat, en parallèle, sans aucun ordre entre elles.

Mesure sur 100 000 clés de la forme réelle (`order-<uuid>`), murmur2 de kafka-clients 4.4.0 :

| Palier | Clés qui changent de partition |
|---|---|
| 3 → 4 | **75 %** (75 181) |
| 3 → 6 | **50 %** (50 256) |
| 3 → 9 | **67 %** (66 730) |
| 3 → 12 | **75 %** (75 181) |

Et sur les 45 `orderId` réellement en base : 64 %, 51 %, 62 %, 64 % — même forme, bruit de petit
échantillon en plus.

Le résultat est contre-intuitif et mérite sa règle : **passer de `N` à `k·N` laisse exactement
`1/k` des clés en place, et tout autre nombre fait aussi mal que le pire multiple.** Doubler est
donc le palier le moins destructeur qui existe — et c'est encore **la moitié** des agrégats dont
l'ordre est rompu. Il n'y a pas de bon palier, seulement un moins mauvais.

Conséquence pratique, qui est la vraie raison du point 3 de la décision : si le débit d'un topic de
ce dépôt devait un jour monter, la réponse ne serait pas d'ajouter des partitions mais de publier
un `.v2` à la bonne taille et de migrer les producteurs, exactement comme pour un changement de
format de transport (phase 2). Ajouter des partitions à un topic clé par agrégat est une opération
de dernier recours, qui exige d'avoir arrêté les producteurs et laissé les consumers rattraper tout
le log.

---

## Ce que cette décision a révélé

**`concurrency` n'est déclarée nulle part**, donc vaut 1, donc les 3 partitions de chaque topic sont
lues par un thread unique. Le dépôt a passé neuf phases à expliquer le parallélisme par partitions
sans jamais l'activer. Rien ne le signalait : les six services fonctionnent, les tests passent, les
métriques existent, et un `--describe` du groupe montre bien 3 partitions assignées — à un seul
membre.

**La mesure de débit d'un endpoint HTTP dépend du client autant que du serveur.** La première passe
a mesuré **0,5 commande/s** et 2,0 s par `POST`, la seconde **47,7 commandes/s** et 20 ms, pour le
même service et le même corps : la première ouvrait une connexion par requête. Un facteur **95** sur
le chiffre qui sert à dimensionner. Toute mesure de débit de ce dépôt doit donc dire quel client l'a
produite.

---

## Conséquences

- **Les trois déclarations du nombre de partitions doivent s'accorder** : `infra/topics/create-topics.sh`,
  `infra/topics/create-topics.ps1` et le tableau des topics de `CLAUDE.md` §2. Elles ont déjà divergé
  une fois — `shop.fraud.events.v1` a existé dans le script bash seul pendant quatre tâches, et un
  poste amorcé par le script PowerShell n'aurait pas eu le topic. D'où `TopicPartitionCoherenceTest`,
  qui dérive la table des trois fichiers et refuse tout désaccord.
- **P12-T3 hérite du vrai sujet** : `concurrency`, `max.poll.interval.ms` face au temps de traitement
  mesuré ici (6 à 15 ms par record), et le coût d'un rebalance sur 105 partitions assignées.
- **P12-T6 hérite de `replication.factor`** : les chiffres de débit de ce dépôt valent pour
  `replication.factor=1` sur un broker unique en loopback. Un facteur 3 avec `min.insync.replicas=2`
  changera les plafonds par partition, donc le calcul.
- **Aucune migration de partitions n'est prévue.** Si une tâche future en a besoin, elle passe par un
  topic `.v2`, pas par `--alter`.
