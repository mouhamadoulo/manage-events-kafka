<#
  Experience P7-T5 — combien coute l'exactly-once, en debit.

  La question « quel est le debit avec et sans transactions ? » a deux pieges, et ce script
  existe pour ne pas les repayer.

  PIEGE 1 — « sans transactions » ne designe pas UN scenario. Un producteur transactionnel force
  enable.idempotence=true, donc acks=all, retries>0 et max.in.flight<=5. Le comparer a un
  producteur par defaut mettrait sur le dos des transactions le cout de la DURABILITE et de la
  DEDUPLICATION, qui n'ont rien a voir avec elles. D'ou trois scenarios :

    PLAIN         acks=1, idempotence off          -> le plancher
    IDEMPOTENT    acks=all + idempotence, sans tx  -> LE TEMOIN de TRANSACTIONAL
    TRANSACTIONAL le meme, + une transaction tous les txSize records

  L'ecart PLAIN -> IDEMPOTENT est le prix de la durabilite. L'ecart IDEMPOTENT -> TRANSACTIONAL
  est le prix des transactions, et lui seul repond a la tache.

  PIEGE 2 — une mesure unique ment. CLAUDE.md §5 le consigne deux fois : la premiere rafale paie
  le JIT et l'etablissement des connexions (773 msg/s contre 20 408 ensuite), et « la dispersion
  entre essais d'un meme scenario depasse souvent l'ecart entre scenarios ». D'ou -Warmup (essais
  jetes) et -Repeats (essais retenus), et un resultat qui porte sa propre dispersion.

  CE QUE LE COUT EST, MECANIQUEMENT. Par transaction le producteur paie un AddPartitionsToTxn, un
  EndTxn, et le coordinateur ecrit un marqueur de controle PAR PARTITION TOUCHEE. Ce cout est fixe
  PAR TRANSACTION, pas par record : il s'amortit donc sur txSize. Mesurer une seule valeur de
  txSize n'apprendrait rien — c'est la forme de la courbe qui est la lecon.

  Le cout cote CONSUMER est mesure a part : read_committed ne peut rien livrer au-dela du dernier
  offset stable, et les marqueurs de controle occupent le log sans jamais etre livres au client.
  Les deux niveaux d'isolation sont compares sur LE MEME log.

  Prerequis :
    - infra up          : docker compose -f infra/docker-compose.yml up -d
    - topics crees      : ./infra/topics/create-topics.ps1   (cree shop.lab.throughput.v1)
    - inventory-service lance avec le profil lab :
        ./mvnw -pl inventory-service spring-boot:run -Dspring-boot.run.profiles=lab

  Usage : ./infra/experiments/p7-t5-eos-debit.ps1 [-Count 20000] [-Repeats 3] [-Warmup 1]
#>
param(
    [string]$InventoryUrl = "http://localhost:8093",
    [int]$Count = 20000,
    [string]$TxSizes = "1,10,100,1000",
    [int]$Warmup = 1,
    [int]$Repeats = 3,
    [int]$PayloadBytes = 200,
    [switch]$SkipRead
)

$ErrorActionPreference = "Stop"

function Write-Section {
    param([string]$Text)
    Write-Host ""
    Write-Host $Text -ForegroundColor Cyan
    Write-Host ("-" * $Text.Length) -ForegroundColor Cyan
}

Write-Section "Sante du service"
$health = Invoke-RestMethod -Uri "$InventoryUrl/actuator/health" -TimeoutSec 10
if ($health.status -ne "UP") { throw "inventory-service n'est pas UP" }
Write-Host "  inventory-service UP" -ForegroundColor Green

Write-Section "Balayage : PLAIN, IDEMPOTENT, puis TRANSACTIONAL par taille de transaction"
Write-Host ("  " + $Count + " records par essai, " + $Warmup + " echauffement + " + $Repeats + " mesures par scenario")
Write-Host "  (txSize=1 est lent par construction : une transaction par record)" -ForegroundColor Yellow

$uri = "$InventoryUrl/lab/eos/sweep?count=$Count&txSizes=$TxSizes&warmup=$Warmup&repeats=$Repeats&payloadBytes=$PayloadBytes"
# Timeout large : txSize=1 sur 20 000 records prend plusieurs dizaines de secondes PAR essai.
$sweep = Invoke-RestMethod -Method Post -Uri $uri -TimeoutSec 3600

Write-Host ""
$sweep.scenarios | ForEach-Object {
    [pscustomobject]@{
        scenario    = $_.scenario
        'msg/s med' = $_.stats.medianMessagesPerSecond
        'msg/s min' = $_.stats.minMessagesPerSecond
        'msg/s max' = $_.stats.maxMessagesPerSecond
        'disp. %'   = $_.stats.spreadPercent
        'tx/essai'  = $_.transactionsPerRun
    }
} | Format-Table -AutoSize

Write-Section "Comment lire ce tableau"
$worst = $sweep.reading.worstSpreadPercent
Write-Host ("  dispersion la pire observee DANS un scenario : " + $worst + " %") -ForegroundColor Yellow
Write-Host "  tout ecart entre scenarios inferieur a ce chiffre est du bruit." -ForegroundColor Yellow
Write-Host ""
Write-Host ("  temoin IDEMPOTENT : " + $sweep.reading.temoinIdempotentMsgPerSec + " msg/s")
$sweep.reading.coutDesTransactions.PSObject.Properties | ForEach-Object {
    Write-Host ("    " + $_.Name + " -> " + $_.Value)
}

if (-not $SkipRead) {
    Write-Section "Cote consumer : relecture complete du meme log, deux niveaux d'isolation"
    foreach ($level in @("read_uncommitted", "read_committed")) {
        $r = Invoke-RestMethod -Method Post `
            -Uri "$InventoryUrl/lab/eos/read?isolationLevel=$level" -TimeoutSec 600
        Write-Host ("  " + $level.PadRight(18) + " : " + $r.records + " records en " +
                    $r.durationMs + " ms = " + $r.recordsPerSecond + " rec/s")
    }
    Write-Host ""
    Write-Host "  Un ecart de COMPTE entre les deux niveaux ne vient pas des marqueurs (jamais" -ForegroundColor Yellow
    Write-Host "  livres au client) mais des records ABANDONNES, qui sont bien ecrits dans le log." -ForegroundColor Yellow
}

Write-Host ""
Write-Host "Fin. Les chiffres cites dans docs/TASKS.md viennent de ce script." -ForegroundColor Green
