# ADR-005 — Projection locale des lignes, et attente causale par les étages de retry

- **Statut** : accepté
- **Date** : 2026-12-19
- **Phase** : 6 (P6-T3)
- **Contexte** : `inventory-service` doit réserver du stock à la réception de `PaymentAuthorized`,
  qui ne porte pas les lignes de la commande
- **Porte sur** : tout participant de la saga qui a besoin d'une information portée par un
  événement d'un **autre** topic (P6-T4 `shipping-service`, P6-T5 la machine à états)

---

## Décision

**1. `inventory-service` tient sa propre projection des lignes de commande**, alimentée par
`OrderPlaced` (table `order_lines`), et ne demande rien à `order-service`.

**2. L'attente d'un événement causal se fait par les étages de retry existants**, pas par un
tampon maison. Un `PaymentAuthorized` dont la commande n'est pas encore connue lève une
`TransientProcessingException` ; le mécanisme de la phase 4 l'envoie en `.retry-1`, puis
`.retry-2`, puis en DLT.

**3. Les deux topics consommés ont chacun leurs trois étages**, donc six listeners pour ce
service.

---

## Le problème

`PaymentAuthorized` porte `orderId`, `customerId`, `amount`, `currency`, `authorizationId`. Il ne
porte **pas** les lignes : ni les SKU, ni les quantités. C'est volontaire — un événement de
paiement qui transporterait le détail du panier dupliquerait le contrat de la commande, et
obligerait à faire évoluer le schéma du paiement chaque fois qu'une ligne change de forme.

Or réserver du stock exige exactement cela : quels articles, en quelle quantité.

Et Kafka ne garantit l'ordre **que par partition d'un même topic**. `OrderPlaced` vit sur
`shop.order.events.v1`, `PaymentAuthorized` sur `shop.payment.events.v1`. Rien ne garantit que le
premier soit lu avant le second — ni au fil de l'eau, ni surtout au **rejeu** (`--reset-offsets`,
nouveau groupe, redémarrage après incident), où les deux topics se rattrapent à des vitesses
différentes.

Trois réponses étaient possibles.

### A. Appeler `order-service` (REST, gRPC)

Rejetée. C'est un couplage synchrone au cœur d'une architecture événementielle : la réservation
ne peut plus aboutir si `order-service` est arrêté, alors que Kafka a justement conservé
l'information. Cela remplace une garantie de durabilité par une garantie de disponibilité, qui
est la plus faible des deux.

### B. Grossir `PaymentAuthorized` pour qu'il porte les lignes

Rejetée. Le paiement n'a aucune raison métier de connaître les SKU : il connaît un montant. Un
service qui publie des champs dont il n'a pas besoin les publie **à la place** d'un autre service,
et devient responsable de leur exactitude.

### C. Projection locale + attente par retry *(retenue)*

`inventory-service` écoute aussi `shop.order.events.v1` et ne retient, de chaque commande, que ce
dont il a besoin : les lignes. Aucun événement n'est publié à cette réception — c'est le seul
traitement de toute la saga qui ne produit rien.

---

## Pourquoi réutiliser les étages de retry plutôt qu'un tampon

La tentation est de garder en mémoire le `PaymentAuthorized` orphelin et de le rejouer dès que
`OrderPlaced` arrive. C'est un tampon maison, et il coûte cher :

- il vit en mémoire, donc meurt au redémarrage — exactement le moment où le désordre est le plus
  probable ;
- il doit être borné, donc avoir une politique d'éviction, donc une raison de perdre un
  événement ;
- il n'apparaît dans aucun outil Kafka : un événement en attente n'est visible nulle part.

Les étages de retry répondent déjà à tout cela, et ils sont **du même type de problème** : « ce
n'est pas la faute du message, réessaie plus tard ». Un `PaymentAuthorized` arrivé trop tôt attend
5 s, puis 30 s, et s'il reste orphelin au-delà, la DLT est l'endroit exact pour le dire. Son
attente est alors un **topic**, lisible par Kafka UI, rejouable par `/admin/dlt/replay`.

### Ce que cette décision coûte, mesuré

Le délai d'un étage se compte depuis la **publication d'origine** (`x-origin-timestamp`), pas
depuis l'arrivée dans l'étage. Conséquence vérifiée en P6-T3 : rejouer un événement vieux d'une
heure lui fait traverser `.retry-1`, `.retry-2` et la DLT **en 40 millisecondes**, sans aucune
attente.

```
15:08:38.064  reessai depuis shop.payment.events.v1.retry-1 partition=2 offset=0
15:08:38.104  reessai depuis shop.payment.events.v1.retry-2 partition=2 offset=0
```

C'est cohérent (le délai est une échéance, pas une durée d'attente), et c'est acceptable pour le
désordre **au fil de l'eau**, où l'écart entre deux topics se compte en millisecondes. Mais au
**rejeu**, l'attente causale ne protège plus de rien : il faut rejouer le topic des commandes
d'abord. C'est une limite de la solution, pas un défaut d'implémentation ; la noter vaut mieux que
la découvrir.

---

## Ce que cette décision a révélé

Deux défauts, trouvés en vérifiant celle-ci sur l'infra réelle, et corrigés dans la foulée.

**1. `json.value.type` ne désigne qu'une classe.** `shop.payment.events.v1` porte
`PaymentAuthorized` **et** `PaymentDeclined`. Avec la configuration de `payment-service`, le
second serait passé au constructeur du premier, aurait levé, et un événement parfaitement valide
serait parti en DLT en se faisant passer pour une panne. D'où `EventTypeRoutingDeserializer`, qui
construit la classe d'après l'en-tête `eventType`.

**2. Un message abandonné ne laissait aucune trace.** Le `PaymentAuthorized` orphelin a traversé
les deux étages puis la DLT en laissant `WARN : 0, ERROR : 0` dans le journal du service.
spring-kafka annonce ces décisions en DEBUG. La mécanique censée rendre les pannes visibles était
elle-même muette : d'où `LoggingDeadLetterPublishingRecoverer` (WARN pour un report, ERROR pour un
abandon).

---

## Conséquences

- Tout participant qui a besoin d'une information d'un autre agrégat se construit une projection
  locale alimentée par événements. Jamais d'appel synchrone entre participants de la saga.
- Un service qui consomme N topics métier déclare `N × 3` listeners. À cinq services, cela devient
  l'essentiel du code d'infrastructure : la factorisation est à trancher en P6-T9, avec les cinq
  services écrits.
- `StockUnavailable` est publié **par article manquant**, clé `sku` (ADR-004 §2) : `order-service`
  doit compter, et non attendre un fait unique.
- Le rejeu d'un topic de la saga n'est pas sûr dans n'importe quel ordre. Rejouer d'abord
  `shop.order.events.v1`.
