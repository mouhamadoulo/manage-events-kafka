# ADR-009 — SASL/SCRAM et TLS : l'identite et le transport sont deux choses

- **Statut** : accepte
- **Date** : 2026-12-31
- **Tache** : P12-T4

---

## Contexte

Jusqu'ici toute l'infra locale est en PLAINTEXT, sans authentification. La seule protection est le
bind sur `127.0.0.1`, pose en P4-T7. Or cette protection a une limite mesuree en P11-T2, et elle
est contre-intuitive : **le bind loopback n'isole pas des conteneurs sur Docker Desktop**. Un
conteneur joignant `host.docker.internal` rend 200 sur un service lie au loopback, la passerelle
relayant depuis l'hote.

La tache demande SASL/SCRAM et TLS dans un profil compose dedie.

## Decision

### 1. Un profil Compose, pas un remplacement

Le broker en clair reste le defaut. `kafka-secure` porte `profiles: ["secure"]` et ne demarre
qu'avec `--profile secure`, sur le port **9094**.

Deux raisons : §3 de CLAUDE.md doit continuer de marcher sans option, et les deux brokers
**coexistent**, ce qui permet de comparer un client authentifie et un client qui ne l'est pas sans
rien redemarrer — l'objet pedagogique de la tache, qu'un remplacement rendrait impossible.

### 2. SCRAM-SHA-512 amorce AU FORMATAGE

Decision la plus structurante, imposee par un probleme d'oeuf et de poule : le premier utilisateur
ne peut pas etre cree par un client, qui devrait etre authentifie pour cela.
`kafka-storage format --add-scram` ecrit le credential dans le log de metadonnees :

```
UserScramCredentialRecord(name='admin', mechanism=2, salt=[...], storedKey=[...],
                          serverKey=[...], iterations=4096) at version 0
```

L'image `apache/kafka:4.4.0` **n'expose cette option par aucune variable** : son formatage passe
par `kafka.docker.KafkaDockerWrapper setup`, verifie en lisant `/etc/kafka/docker/launch` et
`/etc/kafka/docker/configure`. D'ou `infra/secure/entrypoint.sh`, qui substitue les mots de passe
dans un gabarit, formate au premier demarrage seulement, puis lance `kafka-server-start.sh`.

Le mot de passe n'est jamais stocke : SCRAM garde un sel et deux cles derivees.

### 3. CONTROLLER en PLAINTEXT, les deux autres non

| Listener | Protocole | Qui s'y connecte |
|---|---|---|
| `CONTROLLER` | PLAINTEXT | le quorum KRaft, `localhost:9093`, jamais publie |
| `INTERNAL` | SASL_SSL | schema-registry, kafka-ui, et l'inter-broker |
| `EXTERNAL` | SASL_SSL | les services Spring, publie sur `127.0.0.1:9094` |

Le CONTROLLER est le seul en clair, et c'est un choix : en mono-noeud son trafic ne sort pas du
conteneur. A revoir en P12-T6, ou trois noeuds se parleront vraiment.

**Mais il est lie a `localhost`, pas a `0.0.0.0`** — et cette ligne-la a ete ajoutee apres coup,
une revue automatique l'ayant signalee. Le raisonnement « son port n'est publie nulle part » est
vrai et ne suffit pas : **non publie ne veut pas dire injoignable**. Mesure, un conteneur voisin
sur le reseau Docker :

| | `kafka-secure:9093` (CONTROLLER, en clair) | `kafka-secure:19094` (SASL_SSL) |
|---|---|---|
| `CONTROLLER://0.0.0.0:9093` | **joignable** | joignable |
| `CONTROLLER://localhost:9093` | **refuse** | joignable |

Le quorum (`1@localhost:9093`) et le healthcheck (`--bootstrap-controller localhost:9093`)
passaient deja par `localhost` : le bind ne retire rien, le conteneur reste `healthy` et les 22
topics se listent toujours avec un credential SCRAM. C'est la regle de CLAUDE.md §1 appliquee a un
listener **interne**, ce qui ne va pas de soi — et c'est precisement pourquoi rien ne la gardait.

**Le broker est client de lui-meme** sur le listener inter-broker, donc il lui faut un identifiant
la ou un listener purement entrant n'en demande aucun. Dissymetrie qu'on oublie, et dont le
symptome serait un broker qui demarre puis n'elit jamais de controleur.

### 4. Le bind loopback RESTE

L'authentification s'y ajoute, elle ne le remplace pas. La regle de CLAUDE.md §1 vaut pour ce port
comme pour les autres.

### 5. Certificats regenerables, jamais commites

`infra/secure/generate-certs.{sh,ps1}` : autorite auto-signee, certificat serveur signe par elle,
SAN `localhost` / `kafka-secure` / `127.0.0.1`, magasin de confiance ne contenant **que** cette
autorite. `keytool` seul suffit depuis Java 9 (`-gencert` signe une demande), donc pas d'openssl —
ce qui compte sur Windows.

`infra/secure/certs/` est dans `.gitignore`, et le garde-fou le verifie : 3 magasins sur le
disque, **0 vu par git**.

### 6. TLS 1.3 seul, et verification du nom d'hote

Le defaut est `ssl.enabled.protocols=[TLSv1.2, TLSv1.3]` : un client peut negocier en 1.2 et rien
ne le signale. Tous les clients d'ici sont en Java 25 ; avec `TLSv1.3` seul, les cinq tests
d'acces rendent exactement le meme resultat.

`ssl.endpoint.identification.algorithm=https` est pose explicitement : il est **vide par defaut
cote broker**, donc le laisser revient a accepter n'importe quel certificat signe par l'autorite
sur l'inter-broker — ce qu'une autorite de labo produit volontiers.

### 7. Un seul profil Spring, dans `common-kafka`

`application-secure.yml` vit dans `common-kafka/src/main/resources/`, que les six services ont au
classpath. Verifie par mesure : present dans le jar, et charge a l'execution.

Six copies auraient diverge, comme les deux scripts de topics en P12-T2 — et le service oublie
serait celui qui parlerait en clair a un broker qui exige SASL, donc celui qui rendrait un timeout
muet. Le binder Kafka Streams a sa propre branche dans ce meme fichier : il ne lit pas
`spring.kafka.*`, et une cle posee dans la mauvaise branche est ignoree sans un mot (P9).

### 8. Un compte applicatif unique, pour l'instant

`eda-app` sert les six services. Il authentifie mais ne distingue personne : aucune ACL ne peut
dire « payment-service n'ecrit pas dans `shop.inventory.events.v1` ». P12-T5 l'eclatera en un
compte par service — suite directe de cette decision, pas un raffinement.

---

## Mesures

### Cinq facons de se presenter, une seule qui parle

| Client | Resultat | Message |
|---|---|---|
| en clair sur le port SASL_SSL | refuse | `TimeoutException: The AdminClient thread has exited` |
| SASL_SSL, mauvais mot de passe | refuse | `SaslAuthenticationException: Authentication failed during authentication due to invalid credentials with SASL mechanism SCRAM-SHA-512` |
| bon mot de passe, sans TLS | refuse | `TimeoutException: The AdminClient thread has exited` |
| TLS sans magasin de confiance | refuse | `SSLHandshakeException: (certificate_unknown) PKIX path building failed` |
| SASL_SSL + `eda-app` | **accepte** | topic cree, puis liste |

Deux refus sur quatre rendent le symptome d'un broker absent. L'identite et le transport sont
independants, et se tromper de protocole est **muet** : seule l'authentification SCRAM, la seule
etape qui a lieu apres une poignee de main reussie, produit un diagnostic. D'ou l'interet
d'epingler la configuration cliente par un test plutot que de compter sur le diagnostic a
l'execution.

### Bout en bout

`order-service` lance en `lab,secure` :

```
POST /orders -> 202 en 197 ms
{"orderId":"order-d4ddc3c5-...","status":"ACCEPTED","outboxSequence":1}
```

et l'evenement relu **au broker securise**, avec un credential SCRAM :

```
order-d4ddc3c5-...  {"envelope":{"eventId":"6c069710-...","eventType":"OrderPlaced", ...
```

Configuration effective au journal :

```
bootstrap.servers        = [localhost:9094]
security.protocol        = SASL_SSL
sasl.mechanism           = SCRAM-SHA-512
ssl.truststore.location  = ...\order-service\..\infra\secure\certs\kafka.truststore.p12
```

27 `ConsumerConfig` (9 topics x concurrency 3), tous en SASL_SSL, plus l'`AdminClient` de
l'indicateur de sante (`client.id=health`).

### Les fabriques construites a la main heritent — et le critere n'est pas celui qu'on croit

Deux pieges deja consignes disent que Boot n'instrumente que **sa** fabrique de producteur
(P11-T1) et que `observation-enabled` ne vaut que pour **sa** fabrique de conteneurs (P11-T4). On
en deduit « ce qui est construit par `new` echappe au cablage de Boot ». C'est faux :

```
client.id              proto      mecanisme      truststore
order-service-outbox-1 SASL_SSL   SCRAM-SHA-512  pose
```

La fabrique de l'outbox recopie `producerFactory.getConfigurationProperties()`, et cette map
**contient** les cles SASL/SSL — alors qu'elle ne contient ni `transactional.id` ni aucun objet.
Le vrai critere est **propriete ou objet** : une propriete de client voyage dans la map, un
`MicrometerProducerListener` ou un `ObservationRegistry` est un objet pose sur la fabrique.

---

## Consequences

- Le broker en clair reste le chemin par defaut : rien des phases 0 a 11 ne change.
- `infra/topics/create-topics.{sh,ps1}` acceptent `KAFKA_COMMAND_CONFIG` : une seule declaration
  de topics amorce les deux brokers. 22 topics crees sur le broker authentifie par le script
  existant.
- Changer un mot de passe SCRAM demande `kafka-configs --alter` ou un volume neuf : les
  credentials vivent dans les metadonnees, pas dans un fichier.
- Un `.gitattributes` impose `eol=lf` aux `*.sh` : un script monte dans un conteneur et ecrit en
  CRLF fait chercher l'interpreteur `/usr/bin/env bash\r`, et le message designe l'interpreteur.
- P12-T5 a besoin d'un compte par service ; ce profil en est la condition.

## Alternatives ecartees

- **Tout en SASL_SSL, CONTROLLER compris.** Un second jeu de credentials pour un trafic qui ne
  quitte pas le conteneur. A reconsiderer a trois noeuds (P12-T6).
- **Creer les utilisateurs apres demarrage.** Demande que le broker ait demarre avec un
  inter-broker authentifiable, donc un credential deja present : repousse le probleme de l'oeuf et
  de la poule sans le resoudre.
- **`ssl.client.auth=required` (mTLS).** Ajouterait une seconde identite, qui ne porte pas le meme
  nom que la premiere — et c'est le nom SCRAM que liront les ACLs de P12-T5. Deux identites pour
  un principal, c'est une source d'erreur, pas une defense de plus.
- **Committer les certificats « puisque c'est un labo ».** Ce qu'on apprend d'un depot, ce sont ses
  habitudes.
- **Remplacer le broker en clair.** Casserait §3 et supprimerait la comparaison qui fait tout
  l'interet du profil.

---

## Deux constats acquittes sans changement

Une revue automatique a releve trois points. Le bind du listener CONTROLLER est corrige ci-dessus.
Les deux autres sont des choix, et ils meritent d'etre ecrits plutot que tus.

**Aucun autorizer, donc aucune ACL.** Exact : `allow.everyone.if.no.acl.found` n'a meme pas a etre
pose, faute d'`authorizer.class.name`. C'est **l'objet de P12-T5**, que cet ADR annonce deja
(`eda-app` authentifie mais ne distingue personne). CLAUDE.md §6.1 fait travailler la tache en
cours et pas en avance de phase, et la separer est ce qui rend la lecon lisible : P12-T4 montre
*qui tu es*, P12-T5 montre *ce que tu as le droit de faire*. Une note pour P12-T5, en revanche :
le listener CONTROLLER en clair authentifie comme `User:ANONYMOUS`, donc un `StandardAuthorizer`
devra le traiter explicitement — et en faire un super-utilisateur serait le plus court chemin pour
annuler tout le benefice de la tache.

**Mots de passe par defaut dans le compose.** Egalement exact, et c'est la convention de ce depot
(CLAUDE.md §4 : « hosts/secrets via variables d'env avec defaut local »), deja suivie par Postgres
(`eda`/`eda`) et Grafana (`admin`/`admin`). Exiger `${KAFKA_ADMIN_PASSWORD:?}` ferait echouer
`docker compose --profile secure up` sur un poste neuf, alors que tout le reste du depot demarre
sans ceremonie — et rendrait la tache plus penible a apprendre sans rien proteger de plus : les
trois ports sont sur le loopback, et le profil ne sort pas du poste. Ce que la tache enseigne
n'est d'ailleurs pas la valeur des mots de passe mais leur **provenance** : l'entrypoint les lit
dans l'environnement et les substitue dans un gabarit, pour qu'aucun n'entre dans le depot. Le
jour ou ce profil servirait ailleurs que sur un poste, c'est l'interpolation obligatoire qu'il
faudrait, plus un `.env` genere — et ce jour-la, les defauts de labo sont exactement ce qui rend
l'oubli visible.
