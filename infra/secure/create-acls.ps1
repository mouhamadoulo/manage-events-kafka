#
# ACLs du broker securise (P12-T5) — equivalent PowerShell de create-acls.sh.
#
# Les deux scripts sont deux declarations paralleles, et CLAUDE.md §5 consigne qu'ils ont deja
# diverge une fois (shop.fraud.events.v1 etait dans le bash et absent du PowerShell pendant
# quatre taches). SecureAclsWiringTest compare donc les deux, en plus de les comparer au code.
#
#   ./infra/secure/create-acls.ps1
#
$ErrorActionPreference = "Stop"

$Bootstrap = if ($env:KAFKA_SECURE_BOOTSTRAP) { $env:KAFKA_SECURE_BOOTSTRAP } else { "localhost:9094" }
$Container = if ($env:KAFKA_SECURE_CONTAINER) { $env:KAFKA_SECURE_CONTAINER } else { "kafka-secure" }
$AdminConfig = if ($env:KAFKA_ADMIN_CONFIG) { $env:KAFKA_ADMIN_CONFIG } else { "/tmp/acl-admin.properties" }
$AdminPassword = if ($env:KAFKA_ADMIN_PASSWORD) { $env:KAFKA_ADMIN_PASSWORD } else { "labo-admin-scram" }
$TlsPassword = if ($env:TLS_PASSWORD) { $env:TLS_PASSWORD } else { "labo-kafka-tls" }

Write-Host "===> Fichier de connexion de l'administrateur"
$props = @(
  "security.protocol=SASL_SSL",
  "sasl.mechanism=SCRAM-SHA-512",
  ('sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="admin" password="' + $AdminPassword + '";'),
  "ssl.truststore.location=/etc/kafka/secrets/kafka.truststore.p12",
  ("ssl.truststore.password=" + $TlsPassword),
  "ssl.truststore.type=PKCS12"
) -join "`n"
$props | docker exec -i $Container bash -c "cat > $AdminConfig && chmod 600 $AdminConfig"

function Add-Acl {
  param([string[]]$Arguments)
  # $ErrorActionPreference reste a Continue autour des outils Kafka : ils ecrivent des
  # avertissements sur stderr en fonctionnement normal, et PS 5.1 en fait des ErrorRecord.
  $precedent = $ErrorActionPreference
  $ErrorActionPreference = "Continue"
  docker exec -i $Container /opt/kafka/bin/kafka-acls.sh `
    --bootstrap-server $Bootstrap --command-config $AdminConfig --add @Arguments | Out-Null
  $ErrorActionPreference = $precedent
}

# Les etages de retry et la DLT de chaque topic consomme : le DeadLetterPublishingRecoverer les
# derive du topic SOURCE, donc rien dans le code du service ne les nomme.
function Get-Derives {
  param([string[]]$Topics)
  $out = @()
  foreach ($t in $Topics) { $out += @("--topic", "$t.retry-1", "--topic", "$t.retry-2", "--topic", "$t.dlt") }
  return $out
}

Write-Host "===> order-service"
Add-Acl @("--allow-principal", "User:order-service", "--operation", "Read",
  "--topic", "shop.payment.events.v1", "--topic", "shop.payment.events.v1.retry-1", "--topic", "shop.payment.events.v1.retry-2",
  "--topic", "shop.inventory.events.v1", "--topic", "shop.inventory.events.v1.retry-1", "--topic", "shop.inventory.events.v1.retry-2",
  "--topic", "shop.shipping.events.v1", "--topic", "shop.shipping.events.v1.retry-1", "--topic", "shop.shipping.events.v1.retry-2")
Add-Acl (@("--allow-principal", "User:order-service", "--operation", "Write", "--topic", "shop.order.events.v1") +
  (Get-Derives @("shop.payment.events.v1", "shop.inventory.events.v1", "shop.shipping.events.v1")))
Add-Acl @("--allow-principal", "User:order-service", "--operation", "Read", "--group", "order-service")

Write-Host "===> payment-service"
Add-Acl @("--allow-principal", "User:payment-service", "--operation", "Read",
  "--topic", "shop.order.events.v1", "--topic", "shop.order.events.v1.retry-1", "--topic", "shop.order.events.v1.retry-2")
Add-Acl (@("--allow-principal", "User:payment-service", "--operation", "Write", "--topic", "shop.payment.events.v1") +
  (Get-Derives @("shop.order.events.v1")))
Add-Acl @("--allow-principal", "User:payment-service", "--operation", "Read", "--group", "payment-service")

Write-Host "===> inventory-service"
Add-Acl @("--allow-principal", "User:inventory-service", "--operation", "Read",
  "--topic", "shop.order.events.v1", "--topic", "shop.order.events.v1.retry-1", "--topic", "shop.order.events.v1.retry-2",
  "--topic", "shop.payment.events.v1", "--topic", "shop.payment.events.v1.retry-1", "--topic", "shop.payment.events.v1.retry-2")
Add-Acl (@("--allow-principal", "User:inventory-service", "--operation", "Write",
  "--topic", "shop.inventory.events.v1", "--topic", "shop.inventory.state.v1",
  "--topic", "shop.lab.throughput.v1", "--topic", "shop.lab.transactions.v1") +
  (Get-Derives @("shop.order.events.v1", "shop.payment.events.v1")))
Add-Acl @("--allow-principal", "User:inventory-service", "--operation", "Read", "--group", "inventory-service")
# Motif PREFIXE : le suffixe du transactional.id est tire par instance, une ACL litterale ne
# couvrirait que la premiere.
Add-Acl @("--allow-principal", "User:inventory-service", "--operation", "Write", "--operation", "Describe",
  "--transactional-id", "inventory-tx-", "--resource-pattern-type", "prefixed")

Write-Host "===> shipping-service"
Add-Acl @("--allow-principal", "User:shipping-service", "--operation", "Read",
  "--topic", "shop.order.events.v1", "--topic", "shop.order.events.v1.retry-1", "--topic", "shop.order.events.v1.retry-2",
  "--topic", "shop.inventory.events.v1", "--topic", "shop.inventory.events.v1.retry-1", "--topic", "shop.inventory.events.v1.retry-2")
Add-Acl (@("--allow-principal", "User:shipping-service", "--operation", "Write", "--topic", "shop.shipping.events.v1") +
  (Get-Derives @("shop.order.events.v1", "shop.inventory.events.v1")))
Add-Acl @("--allow-principal", "User:shipping-service", "--operation", "Read", "--group", "shipping-service")

Write-Host "===> notification-service"
# La DLT en LECTURE en plus des etages : ce service porte /admin/dlt/replay, dont le controleur
# accepte tout topic de la forme `shop.*.dlt`. L'ACL est ce qui le ramene a son perimetre.
Add-Acl @("--allow-principal", "User:notification-service", "--operation", "Read",
  "--topic", "shop.order.events.v1", "--topic", "shop.order.events.v1.retry-1",
  "--topic", "shop.order.events.v1.retry-2", "--topic", "shop.order.events.v1.dlt")
Add-Acl (@("--allow-principal", "User:notification-service", "--operation", "Write", "--topic", "shop.order.events.v1") +
  (Get-Derives @("shop.order.events.v1")))
Add-Acl @("--allow-principal", "User:notification-service", "--operation", "Read", "--group", "notification-service")

Write-Host "===> analytics-service"
Add-Acl @("--allow-principal", "User:analytics-service", "--operation", "Read",
  "--topic", "shop.order.events.v1", "--topic", "shop.inventory.events.v1", "--topic", "shop.inventory.state.v1")
Add-Acl @("--allow-principal", "User:analytics-service", "--operation", "Write", "--topic", "shop.fraud.events.v1")
# Kafka Streams cree et gere SES topics internes : une ACL prefixee par application.id, et non un
# droit de creation global. Un application.id par fonction du binder (piege de P9-T3).
foreach ($app in @("analytics-service", "analytics-service-revenue", "analytics-service-stock",
                   "analytics-service-fraud", "analytics-service-stock-state")) {
  Add-Acl @("--allow-principal", "User:analytics-service", "--operation", "All",
    "--topic", $app, "--resource-pattern-type", "prefixed")
  Add-Acl @("--allow-principal", "User:analytics-service", "--operation", "Read", "--group", $app)
}

Write-Host ""
Write-Host "===> ACLs posees :"
$ErrorActionPreference = "Continue"
$liste = docker exec -i $Container /opt/kafka/bin/kafka-acls.sh --bootstrap-server $Bootstrap --command-config $AdminConfig --list
($liste | Select-String -Pattern "principal=User:").Count
