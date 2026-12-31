#!/usr/bin/env bash
#
# ACLs du broker securise (P12-T5) — une identite par service, et ses droits et rien d'autre.
#
# A lancer APRES create-topics.sh, le broker `kafka-secure` etant debout :
#
#   ./infra/secure/create-acls.sh
#
# Les droits ci-dessous ne sont pas inventes : ils sont la retranscription de ce que le code
# fait reellement. `SecureAclsWiringTest` relit les sources Java et les application.yml des six
# services et echoue si ce fichier s'en ecarte — c'est la seule chose qui empeche cette liste de
# deriver, une ACL en trop ne provoquant aucune erreur et une ACL manquante ne se voyant qu'au
# premier message refuse.
#
# WHY pas de droits sur le CLUSTER : aucun service n'a besoin de creer un topic
# (`auto.create.topics.enable=false`, et create-topics.sh tourne sous `admin`). Seul
# analytics-service y echappe, Kafka Streams creant ses topics internes lui-meme — d'ou une ACL
# PREFIXEE par application.id plutot qu'un droit global.
#
set -euo pipefail

BOOTSTRAP="${KAFKA_SECURE_BOOTSTRAP:-localhost:9094}"
CONTAINER="${KAFKA_SECURE_CONTAINER:-kafka-secure}"
ADMIN_CONFIG="${KAFKA_ADMIN_CONFIG:-/tmp/acl-admin.properties}"
ADMIN_PASSWORD="${KAFKA_ADMIN_PASSWORD:-labo-admin-scram}"
TLS_PASSWORD="${TLS_PASSWORD:-labo-kafka-tls}"

# MSYS_NO_PATHCONV cantonne a l'appel docker : exporte, il casserait ./mvnw (cf. CLAUDE.md §5).
kafka() {
  MSYS_NO_PATHCONV=1 docker exec -i "$CONTAINER" "$@"
}

echo "===> Fichier de connexion de l'administrateur"
kafka bash -c "cat > ${ADMIN_CONFIG} && chmod 600 ${ADMIN_CONFIG}" <<PROPS
security.protocol=SASL_SSL
sasl.mechanism=SCRAM-SHA-512
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="admin" password="${ADMIN_PASSWORD}";
ssl.truststore.location=/etc/kafka/secrets/kafka.truststore.p12
ssl.truststore.password=${TLS_PASSWORD}
ssl.truststore.type=PKCS12
PROPS

acl() {
  kafka /opt/kafka/bin/kafka-acls.sh \
    --bootstrap-server "$BOOTSTRAP" --command-config "$ADMIN_CONFIG" \
    --add "$@" > /dev/null
}

# Chaque service lit les topics dont il consomme les evenements, et ecrit : son propre topic
# metier (par l'outbox) ET les etages de retry et la DLT de CHAQUE topic qu'il consomme — c'est
# le DeadLetterPublishingRecoverer qui les derive du topic source, donc rien dans le code du
# service ne les nomme. Les oublier ne casse rien tant que rien n'echoue : le premier echec
# transforme alors une panne ordinaire en panne de republication.
derives() {
  local topic
  for topic in "$@"; do
    printf ' --topic %s.retry-1 --topic %s.retry-2 --topic %s.dlt' "$topic" "$topic" "$topic"
  done
}

echo "===> order-service"
acl --allow-principal User:order-service --operation Read \
    --topic shop.payment.events.v1 --topic shop.payment.events.v1.retry-1 --topic shop.payment.events.v1.retry-2 \
    --topic shop.inventory.events.v1 --topic shop.inventory.events.v1.retry-1 --topic shop.inventory.events.v1.retry-2 \
    --topic shop.shipping.events.v1 --topic shop.shipping.events.v1.retry-1 --topic shop.shipping.events.v1.retry-2
acl --allow-principal User:order-service --operation Write --topic shop.order.events.v1 \
    $(derives shop.payment.events.v1 shop.inventory.events.v1 shop.shipping.events.v1)
acl --allow-principal User:order-service --operation Read --group order-service

echo "===> payment-service"
acl --allow-principal User:payment-service --operation Read \
    --topic shop.order.events.v1 --topic shop.order.events.v1.retry-1 --topic shop.order.events.v1.retry-2
acl --allow-principal User:payment-service --operation Write --topic shop.payment.events.v1 \
    $(derives shop.order.events.v1)
acl --allow-principal User:payment-service --operation Read --group payment-service

echo "===> inventory-service"
acl --allow-principal User:inventory-service --operation Read \
    --topic shop.order.events.v1 --topic shop.order.events.v1.retry-1 --topic shop.order.events.v1.retry-2 \
    --topic shop.payment.events.v1 --topic shop.payment.events.v1.retry-1 --topic shop.payment.events.v1.retry-2
acl --allow-principal User:inventory-service --operation Write \
    --topic shop.inventory.events.v1 --topic shop.inventory.state.v1 \
    --topic shop.lab.throughput.v1 --topic shop.lab.transactions.v1 \
    $(derives shop.order.events.v1 shop.payment.events.v1)
acl --allow-principal User:inventory-service --operation Read --group inventory-service
# Seul service transactionnel (P7). Le prefixe est celui de son application.yml, et le motif est
# PREFIXE parce que le suffixe est tire par instance : une ACL litterale ne couvrirait qu'une
# seule instance, et la seconde echouerait a `initTransactions()`.
acl --allow-principal User:inventory-service --operation Write --operation Describe \
    --transactional-id inventory-tx- --resource-pattern-type prefixed

echo "===> shipping-service"
acl --allow-principal User:shipping-service --operation Read \
    --topic shop.order.events.v1 --topic shop.order.events.v1.retry-1 --topic shop.order.events.v1.retry-2 \
    --topic shop.inventory.events.v1 --topic shop.inventory.events.v1.retry-1 --topic shop.inventory.events.v1.retry-2
acl --allow-principal User:shipping-service --operation Write --topic shop.shipping.events.v1 \
    $(derives shop.order.events.v1 shop.inventory.events.v1)
acl --allow-principal User:shipping-service --operation Read --group shipping-service

echo "===> notification-service"
# La DLT en LECTURE, en plus des etages : ce service porte /admin/dlt/replay. Son controleur
# n'accepte qu'un topic de la forme `shop.*.dlt`, donc il pourrait lire la DLT de n'importe quel
# autre service et y republier — l'ACL est ce qui le ramene a son propre perimetre, et c'est le
# broker qui le dit, pas une validation d'entree que la prochaine refactorisation peut relacher.
acl --allow-principal User:notification-service --operation Read \
    --topic shop.order.events.v1 --topic shop.order.events.v1.retry-1 \
    --topic shop.order.events.v1.retry-2 --topic shop.order.events.v1.dlt
acl --allow-principal User:notification-service --operation Write --topic shop.order.events.v1 \
    $(derives shop.order.events.v1)
acl --allow-principal User:notification-service --operation Read --group notification-service

echo "===> analytics-service"
acl --allow-principal User:analytics-service --operation Read \
    --topic shop.order.events.v1 --topic shop.inventory.events.v1 --topic shop.inventory.state.v1
acl --allow-principal User:analytics-service --operation Write --topic shop.fraud.events.v1
# Kafka Streams cree et gere SES topics internes (changelog, repartition) : une ACL prefixee par
# application.id, et non un droit de creation global. Chaque fonction du binder est une instance
# KafkaStreams a part, donc un application.id par fonction (cf. le piege de P9-T3).
for app in analytics-service analytics-service-revenue analytics-service-stock \
           analytics-service-fraud analytics-service-stock-state; do
  acl --allow-principal User:analytics-service --operation All \
      --topic "$app" --resource-pattern-type prefixed
  acl --allow-principal User:analytics-service --operation Read --group "$app"
done

echo
echo "===> ACLs posees :"
kafka /opt/kafka/bin/kafka-acls.sh --bootstrap-server "$BOOTSTRAP" \
  --command-config "$ADMIN_CONFIG" --list 2>/dev/null | grep -c "principal=User:" || true
