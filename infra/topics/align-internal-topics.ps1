# Aligne les topics INTERNES compactes de Kafka Streams sur la configuration des topics metier
# compactes (equivalent PowerShell de align-internal-topics.sh, P12-T2).
#
# Usage : .\infra\topics\align-internal-topics.ps1
#
# POURQUOI un script a part, et non une ligne de plus dans create-topics.ps1. Les changelogs ne
# sont pas crees a l'amorcage : Kafka Streams les cree lui-meme, par l'AdminClient, au premier
# demarrage d'une topologie a etat. Leurs noms derivent des application.id — les ecrire en dur
# ferait une declaration parallele de plus. Ce script ne contient aucun nom : il demande la liste
# au broker et filtre sur le suffixe que Streams garantit.
#
# POURQUOI c'est necessaire. spring.cloud.stream.kafka.streams.binder.configuration.topic.* ne
# vaut qu'a la CREATION du topic interne : mesure en P12-T2, les quatre changelogs deja crees
# n'ont rien recu apres un redemarrage complet du service avec la configuration en place. Et sans
# segment.ms, un changelog de labo garde UN seul segment, l'actif, que le nettoyeur ne touche
# jamais — la compaction est declaree et n'arrive pas.
#
# Sans danger : la compaction d'un changelog de KTable ne garde que la derniere valeur par cle,
# qui est exactement ce que le store relit. Reversible par --delete-config.

$ErrorActionPreference = 'Stop'

$Container = if ($env:KAFKA_CONTAINER) { $env:KAFKA_CONTAINER } else { 'kafka' }
$Bootstrap = if ($env:KAFKA_BOOTSTRAP) { $env:KAFKA_BOOTSTRAP } else { 'localhost:19092' }
$Kt = '/opt/kafka/bin/kafka-topics.sh'
$Kc = '/opt/kafka/bin/kafka-configs.sh'

# Memes valeurs que la branche compact de create-topics.ps1, a une exception documentee :
# segment.ms est a 10 minutes et non 60 secondes. Un segment par minute borne mal le nombre de
# fichiers d'un changelog de fenetre, dont la retention calculee atteint 31 jours (P9-T7).
$SegmentMs = 600000
$DirtyRatio = '0.1'

# Les outils Kafka ecrivent des avertissements sur STDERR en fonctionnement normal, et PowerShell
# 5.1 transforme chaque ligne de stderr d'un executable natif en ErrorRecord : sous
# $ErrorActionPreference = 'Stop', le script s'arreterait sur un avertissement.
$previous = $ErrorActionPreference
$ErrorActionPreference = 'Continue'

try {
    $topics = & docker exec -i $Container $Kt --bootstrap-server $Bootstrap --list 2>$null |
        Where-Object { $_ -match 'changelog$' }

    $aligned = 0
    $skipped = 0

    foreach ($topic in $topics) {
        $described = & docker exec -i $Container $Kc --bootstrap-server $Bootstrap --describe `
            --entity-type topics --entity-name $topic 2>$null
        $policy = ($described | Select-String -Pattern 'cleanup\.policy=[a-z,]*' |
            Select-Object -First 1).Matches.Value

        if ($policy -notlike '*compact*') {
            # Un changelog non compacte n'existe pas dans ce depot, mais le dire est moins cher
            # que de le supposer : un store sans compaction ne se reconstruit pas.
            $label = if ($policy) { $policy } else { 'politique inconnue' }
            Write-Host "  -- $topic ($label) : non compacte, laisse tel quel"
            $skipped++
            continue
        }

        Write-Host "  -> $topic ($policy)"
        & docker exec -i $Container $Kc --bootstrap-server $Bootstrap --alter `
            --entity-type topics --entity-name $topic `
            --add-config "segment.ms=$SegmentMs,min.cleanable.dirty.ratio=$DirtyRatio" |
            Out-Null
        $aligned++
    }

    Write-Host "Changelogs alignes : $aligned (ignores : $skipped)"
    if ($aligned -eq 0) {
        # Zero aligne n'est pas un succes : c'est soit un broker sans topologie Streams demarree,
        # soit un filtre qui ne reconnait plus le suffixe. Les deux meritent d'etre vus.
        Write-Warning 'Aucun changelog trouve. Les topologies Kafka Streams ont-elles demarre ?'
    }
}
finally {
    $ErrorActionPreference = $previous
}
