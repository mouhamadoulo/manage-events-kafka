<#
  Experience P7-T4 — crash au milieu d'une transaction.

  La question : un consumer aval voit-il le message abandonne ? La reponse de la phase 7 est
  « non, A CONDITION de lire en read_committed » — mais il y a DEUX facons de ne pas commiter, et
  elles ne se ressemblent pas :

    A. l'abandon PROPRE (abortTransaction). Le producteur ecrit un marqueur d'abandon. Le dernier
       offset stable (LSO) avance aussitot, et un lecteur read_committed saute les records sans
       attendre une seconde.

    B. le VRAI crash (processus tue, transaction laissee ouverte). AUCUN marqueur n'est ecrit. Le
       LSO reste colle AVANT les records, et un lecteur read_committed n'est pas seulement prive
       de ces records : il est prive de TOUT CE QUI LES SUIT, y compris de records parfaitement
       commites ecrits apres par un autre producteur. L'attente dure jusqu'a ce que le broker
       declare la transaction expiree (transaction.timeout.ms) et ecrive le marqueur a la place du
       producteur disparu.

  C'est le scenario B qui justifie que l'EOS ait un cout, et c'est celui qu'on ne voit jamais dans
  les tutoriels — ils appellent tous abortTransaction(), qui est le cas facile.

  Protocole :
    A1. POST /lab/transactions/abort   -> 3 records, transaction abandonnee
    A2. POST /lab/transactions/commit  -> 1 record SENTINELLE, commite APRES l'abandon
        WHY la sentinelle : « le lecteur read_committed ne contient pas les records abandonnes »
        serait vrai aussi d'un lecteur qui n'a rien lu du tout. Voir la sentinelle prouve que la
        lecture a bien depasse leur offset.
    A3. lecture read_uncommitted -> les 3 records SONT la (ils sont ecrits dans le log)
    A4. lecture read_committed   -> les 3 records sont absents, la sentinelle est la

    B1. POST /lab/transactions/hang    -> 3 records, transaction LAISSEE OUVERTE
    B2. tuer le processus java du service (pas le wrapper Maven : cf. CLAUDE.md §5)
    B3. kafka-console-producer -> 1 record NON TRANSACTIONNEL ecrit apres, hors de toute transaction
    B4. lecture read_uncommitted -> les 3 records ET le record d'apres sont la, tout de suite
    B5. lecture read_committed   -> RIEN, pas meme le record non transactionnel : le LSO est fige
    B6. attendre l'expiration, puis relire en read_committed -> le record d'apres apparait, les 3
        records abandonnes non.

  Prerequis :
    - infra up          : docker compose -f infra/docker-compose.yml up -d
    - topics crees      : ./infra/topics/create-topics.ps1
    - inventory-service lance avec le profil lab :
        ./mvnw -pl inventory-service spring-boot:run -Dspring-boot.run.profiles=lab

  Usage : ./infra/experiments/p7-t4-crash-transaction.ps1 [-Count 3] [-TimeoutMs 30000] [-SkipB]
#>
param(
    [string]$InventoryUrl = "http://localhost:8093",
    [string]$Topic = "shop.lab.transactions.v1",
    [string]$Container = "kafka",
    [string]$Broker = "localhost:9092",
    [int]$Count = 3,
    [int]$TimeoutMs = 30000,
    [switch]$SkipB
)

$ErrorActionPreference = "Stop"

function Read-Topic {
    param([string]$IsolationLevel, [int]$TimeoutMs = 8000)

    # WHY $ErrorActionPreference = Continue ici : les outils Kafka ecrivent des avertissements sur
    # stderr en fonctionnement NORMAL, et PowerShell 5.1 transforme chaque ligne de stderr d'un
    # executable natif en ErrorRecord — ce qui stoppe le script sous "Stop" (CLAUDE.md §5).
    $old = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    try {
        $out = docker exec $Container /opt/kafka/bin/kafka-console-consumer.sh `
            --bootstrap-server $Broker `
            --topic $Topic `
            --from-beginning `
            --timeout-ms $TimeoutMs `
            --isolation-level $IsolationLevel `
            --property print.key=true `
            --property print.value=false 2>$null
    } finally {
        $ErrorActionPreference = $old
    }

    if (-not $out) { return @() }
    @($out | Where-Object { $_ -and $_ -notmatch '^\[' } | ForEach-Object { ($_ -split "`t")[0].Trim() })
}

function Show-Verdict {
    param([string]$Label, [bool]$Ok, [string]$Detail)
    $mark = if ($Ok) { "OK  " } else { "ECHEC" }
    Write-Host ("  [{0}] {1}" -f $mark, $Label) -ForegroundColor $(if ($Ok) { "Green" } else { "Red" })
    if ($Detail) { Write-Host ("        " + $Detail) -ForegroundColor DarkGray }
}

$stamp = Get-Date -Format "HHmmss"

Write-Host ""
Write-Host "=== A. Abandon PROPRE (abortTransaction)" -ForegroundColor Cyan

$abortTag = "abort-$stamp"
$aborted = Invoke-RestMethod -Method Post -Uri `
    "$InventoryUrl/lab/transactions/abort?count=$Count&tag=$abortTag&transactionTimeoutMs=$TimeoutMs"
Write-Host ("  abandonnes : " + ($aborted.keys -join ", "))

$sentinelTag = "sentinel-$stamp"
$sentinel = Invoke-RestMethod -Method Post -Uri `
    "$InventoryUrl/lab/transactions/commit?count=1&tag=$sentinelTag&transactionTimeoutMs=$TimeoutMs"
Write-Host ("  sentinelle commitee APRES : " + ($sentinel.keys -join ", "))

$uncommitted = Read-Topic -IsolationLevel "read_uncommitted"
$committed = Read-Topic -IsolationLevel "read_committed"

$abortedKeys = @($aborted.keys)
$sentinelKey = @($sentinel.keys)[0]

Show-Verdict "read_uncommitted VOIT les records abandonnes" `
    (($abortedKeys | Where-Object { $uncommitted -contains $_ }).Count -eq $abortedKeys.Count) `
    "ils sont physiquement ecrits dans le log ; seul un marqueur les cache"

Show-Verdict "read_committed NE voit PAS les records abandonnes" `
    (($abortedKeys | Where-Object { $committed -contains $_ }).Count -eq 0) `
    "c'est la garantie ; l'atomicite est une propriete de LECTURE"

Show-Verdict "read_committed voit la sentinelle commitee apres" `
    ($committed -contains $sentinelKey) `
    "sans ce controle, « ne contient pas » serait vrai d'une lecture vide"

if ($SkipB) { Write-Host ""; Write-Host "(scenario B saute)" -ForegroundColor Yellow; exit 0 }

Write-Host ""
Write-Host "=== B. VRAI crash (transaction laissee OUVERTE)" -ForegroundColor Cyan

$hangTag = "hang-$stamp"
$hung = Invoke-RestMethod -Method Post -Uri `
    "$InventoryUrl/lab/transactions/hang?count=$Count&tag=$hangTag&transactionTimeoutMs=$TimeoutMs"
Write-Host ("  en transaction OUVERTE : " + ($hung.keys -join ", ") + "  (pid " + $hung.pid + ")")

# WHY tuer ce pid-la et pas « le processus dont la ligne de commande contient inventory-service » :
# spring-boot:run FORKe l'application dans un java FILS. Tuer le pere arrete Maven et laisse le
# service consommer (constate deux fois, CLAUDE.md §5). L'endpoint rend son PROPRE pid, donc celui
# du fils : c'est lui qu'on tue.
Write-Host ("  arret BRUTAL du pid " + $hung.pid + " (la transaction reste ouverte cote broker)")
Stop-Process -Id $hung.pid -Force
Start-Sleep -Seconds 3
$stillAlive = Get-Process -Id $hung.pid -ErrorAction SilentlyContinue
Show-Verdict "le processus est bien mort" (-not $stillAlive) "aucun abortTransaction n'a donc eu lieu"

# Un record NON transactionnel ecrit APRES la transaction ouverte. C'est lui qui montre le cout
# reel : il est commite par nature, et pourtant il reste invisible en read_committed.
$afterKey = "after-$stamp"
$old = $ErrorActionPreference
$ErrorActionPreference = "Continue"
try {
    $line = "$afterKey|ecrit hors transaction apres le crash"
    $tmp = Join-Path $env:TEMP "p7t4-after.txt"
    # Set-Content -Encoding ascii : PowerShell 5.1 ajoute un BOM UTF-8 en pipant vers un executable
    # natif, ce qui donnerait une cle « \ufeffafter-... » sur une autre partition (CLAUDE.md §5).
    Set-Content -Path $tmp -Value $line -Encoding ascii
    docker cp $tmp "${Container}:/tmp/p7t4-after.txt" | Out-Null
    docker exec $Container sh -c "/opt/kafka/bin/kafka-console-producer.sh --bootstrap-server $Broker --topic $Topic --property parse.key=true --property key.separator='|' < /tmp/p7t4-after.txt" | Out-Null
} finally {
    $ErrorActionPreference = $old
}
Write-Host ("  ecrit hors transaction : " + $afterKey)

$uncommitted2 = Read-Topic -IsolationLevel "read_uncommitted"
$committed2 = Read-Topic -IsolationLevel "read_committed"

$hungKeys = @($hung.keys)

Show-Verdict "read_uncommitted voit tout, immediatement" `
    ((($hungKeys | Where-Object { $uncommitted2 -contains $_ }).Count -eq $hungKeys.Count) -and ($uncommitted2 -contains $afterKey)) `
    "les records d'une transaction ouverte sont deja dans le log"

Show-Verdict "read_committed ne voit RIEN de neuf, pas meme le record hors transaction" `
    ((($hungKeys | Where-Object { $committed2 -contains $_ }).Count -eq 0) -and (-not ($committed2 -contains $afterKey))) `
    "le LSO est fige AVANT la transaction ouverte : c'est le cout reel de l'EOS"

Write-Host ""
Write-Host ("  attente de l'expiration de la transaction (" + $TimeoutMs + " ms + marge)...") -ForegroundColor Yellow
$watch = [System.Diagnostics.Stopwatch]::StartNew()
$seen = $false
while ($watch.Elapsed.TotalMilliseconds -lt ($TimeoutMs + 60000)) {
    Start-Sleep -Seconds 5
    $now = Read-Topic -IsolationLevel "read_committed" -TimeoutMs 5000
    if ($now -contains $afterKey) { $seen = $true; break }
}
$watch.Stop()

Show-Verdict "apres expiration, read_committed livre le record hors transaction" $seen `
    ("debloque apres " + [math]::Round($watch.Elapsed.TotalSeconds) + " s ; le BROKER a ecrit le marqueur d'abandon a la place du producteur disparu")

$final = Read-Topic -IsolationLevel "read_committed"
Show-Verdict "les records de la transaction ouverte restent invisibles POUR TOUJOURS" `
    (($hungKeys | Where-Object { $final -contains $_ }).Count -eq 0) `
    "un crash ne fait pas perdre la garantie, il la fait ATTENDRE"

Write-Host ""
Write-Host "Relancer inventory-service avant toute autre experience." -ForegroundColor Yellow
