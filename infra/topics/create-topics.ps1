# Creation explicite des topics du laboratoire (equivalent PowerShell de create-topics.sh).
# auto.create.topics.enable=false cote broker : rien n'existe sans passer par ici.
#
# Usage : .\infra\topics\create-topics.ps1

$ErrorActionPreference = 'Stop'

$Container = if ($env:KAFKA_CONTAINER) { $env:KAFKA_CONTAINER } else { 'kafka' }
$Bootstrap = if ($env:KAFKA_BOOTSTRAP) { $env:KAFKA_BOOTSTRAP } else { 'localhost:19092' }
$Kt = '/opt/kafka/bin/kafka-topics.sh'

# Un broker authentifie exige un fichier de proprietes client (P12-T4) ; le broker en clair le
# refuse. D'ou un tableau vide par defaut plutot qu'une chaine vide : « --command-config '' »
# ferait echouer la commande sur un fichier introuvable.
#   $env:KAFKA_CONTAINER = 'kafka-secure'
#   $env:KAFKA_BOOTSTRAP = 'localhost:9094'
#   $env:KAFKA_COMMAND_CONFIG = '/tmp/app.properties'
$Auth = if ($env:KAFKA_COMMAND_CONFIG) { @('--command-config', $env:KAFKA_COMMAND_CONFIG) } else { @() }

# Le profil `cluster` de P12-T6 a trois noeuds : les memes topics s'y creent en replication 3
# avec min.insync.replicas=2. Les valeurs par defaut restent celles du broker unique, donc
# lancer ce script sans rien poser ne change pas de comportement.
#   $env:KAFKA_CONTAINER = 'kafka-1'
#   $env:KAFKA_BOOTSTRAP = 'localhost:19092'
#   $env:KAFKA_REPLICATION_FACTOR = '3'
#   $env:KAFKA_MIN_ISR = '2'
$Replication = if ($env:KAFKA_REPLICATION_FACTOR) { $env:KAFKA_REPLICATION_FACTOR } else { '1' }
$MinIsr = if ($env:KAFKA_MIN_ISR) { $env:KAFKA_MIN_ISR } else { '' }

$OneDay = 86400000
$SevenDays = 604800000
$ThirtyDays = 2592000000

function New-KafkaTopic {
    param(
        [string] $Name,
        [int] $Partitions,
        [string] $Policy,
        [long] $RetentionMs = 0
    )

    $cfg = @('--config', "cleanup.policy=$Policy")
    # WHY pose sur le TOPIC et pas seulement sur le broker : le defaut du broker ne s'applique
    # qu'a la creation, et un topic cree avant le reglage le garde. L'ecrire ici rend la
    # garantie lisible dans --describe, donc verifiable.
    if ($MinIsr) {
        $cfg += @('--config', "min.insync.replicas=$MinIsr")
    }
    if ($Policy -eq 'delete' -and $RetentionMs -gt 0) {
        $cfg += @('--config', "retention.ms=$RetentionMs")
    }
    if ($Policy -eq 'compact') {
        # Compaction agressive : utile pour voir l'effet rapidement en dev.
        $cfg += @('--config', 'min.cleanable.dirty.ratio=0.1', '--config', 'segment.ms=60000')
    }

    Write-Host "  -> $Name ($Partitions p, $Policy)"
    $args = @('exec', '-i', $Container, $Kt,
              '--bootstrap-server', $Bootstrap) + $Auth + @(
              '--create', '--if-not-exists',
              '--topic', $Name,
              '--partitions', $Partitions,
              '--replication-factor', $Replication) + $cfg
    & docker @args | Out-Null
}

Write-Host 'Topics metier :'
# Cle = orderId pour tout ce qui concerne la commande : garantit l'ordre par commande.
New-KafkaTopic 'shop.order.events.v1'     3 'delete' $SevenDays
New-KafkaTopic 'shop.payment.events.v1'   3 'delete' $SevenDays
# Cle = sku : l'ordre qui compte ici est celui des mouvements d'un article.
New-KafkaTopic 'shop.inventory.events.v1' 3 'delete' $SevenDays
New-KafkaTopic 'shop.shipping.events.v1'  3 'delete' $SevenDays

# Cle = customerId : une alerte appartient au client, et deux alertes du meme client doivent
# rester ordonnees. Alimente par une topologie Kafka Streams (P9-T5) et non par l'outbox d'un
# service : il n'y a aucun changement d'etat en base a publier, seulement une derivation du flux.
#
# NOTE : ce topic manquait a CE script alors qu'il etait dans create-topics.sh depuis P9-T5. Les
# deux scripts sont deux declarations paralleles de la meme chose, et c'est le script PowerShell
# que les commandes de CLAUDE.md §3 font lancer : un poste amorce par lui n'aurait pas eu le
# topic, et la publication aurait echoue (auto.create.topics.enable=false). Ajoute en P9-T10.
Write-Host 'Detection d''anomalie (phase 9) :'
New-KafkaTopic 'shop.fraud.events.v1'     3 'delete' $ThirtyDays

# Cle = sku, et ici la cle est aussi celle de la COMPACTION. Ce topic porte des ETATS
# ("il en reste 3"), la ou shop.inventory.events.v1 porte des DELTAS ("3 ont ete reserves") :
# compacter des deltas fausserait la somme, compacter des etats est exactement ce qu'il faut.
# Pas de retention par duree, pas d'etage de retry, pas de DLT — il se lit comme une table.
Write-Host 'Etat du stock, compacte (phase 9, P9-T10) :'
New-KafkaTopic 'shop.inventory.state.v1'  3 'compact'

Write-Host 'Snapshots d''agregat, compacte (phase 8) :'
# Compacte : la derniere valeur par cle est conservee indefiniment. C'est la bonne politique
# pour un SNAPSHOT (un etat par agregat) et la MAUVAISE pour un journal d'evenements. Mesure en
# P12-T2, sur les 228 evenements reellement en base : clees par orderId et compactees, il en
# reste 114, et les 114 survivants sont TOUS des OrderCancelled. Chaque OrderPlaced a disparu,
# donc plus aucun agregat n'est reconstructible — la compaction garde la reponse et jette la
# question. Le journal vit en base (order_events, cle primaire (aggregate_id, sequence)) ; ce
# topic attend des snapshots d'agregat, et reste vide jusqu'a ce qu'on en publie.
New-KafkaTopic 'shop.order.store.v1'      3 'compact'

# Laboratoire des transactions (phase 7). 1 partition : l'experience P7-T4 observe le dernier
# offset stable (LSO) d'une partition, donc il faut pouvoir la designer sans ambiguite. On y
# abandonne des records et on y laisse des transactions pendantes expres.
Write-Host 'Laboratoire transactions (phase 7) :'
New-KafkaTopic 'shop.lab.transactions.v1' 1 'delete' $SevenDays

# Banc de mesure du cout de l'exactly-once (phase 7, P7-T5). 3 partitions, comme les topics
# metier : le commit d'une transaction ecrit un marqueur PAR PARTITION touchee, donc mesurer sur
# une seule partition sous-estimerait le cout qu'on cherche a chiffrer. Topic SEPARE du
# laboratoire P7-T4 : le banc y ecrit des centaines de milliers de records, ce qui rendrait
# illisible un topic ou l'on va compter des offsets a la main. Retention 1 jour : ces records
# n'ont aucune valeur passe la mesure.
Write-Host 'Banc de mesure EOS (phase 7) :'
New-KafkaTopic 'shop.lab.throughput.v1' 3 'delete' $OneDay

Write-Host 'Retry + DLT (phase 4) :'
foreach ($base in @('shop.order.events.v1', 'shop.payment.events.v1', 'shop.inventory.events.v1', 'shop.shipping.events.v1')) {
    New-KafkaTopic "$base.retry-1" 3 'delete' $SevenDays
    New-KafkaTopic "$base.retry-2" 3 'delete' $SevenDays
    # DLT a 1 partition : volume faible, et l'ordre global y est plus lisible pour le diagnostic.
    New-KafkaTopic "$base.dlt"     1 'delete' $ThirtyDays
}

Write-Host ''
Write-Host 'Topics existants :'
& docker (@('exec', '-i', $Container, $Kt, '--bootstrap-server', $Bootstrap) + $Auth + @('--list')) | Sort-Object
