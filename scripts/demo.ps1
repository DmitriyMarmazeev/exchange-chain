[CmdletBinding()]
param([string]$Base='http://localhost:8080',[ValidateRange(2,12)][int]$Length=5,
      [switch]$TestOutage, [string]$ProfileName='minikube', [string]$Namespace='exchange-chain')
$ErrorActionPreference='Stop'
$runId=[guid]::NewGuid().ToString('N').Substring(0,10)
$users=@()
function Api($Method,$Path,$Token,$Body) {
    $headers=@{'X-Request-ID'="demo-$runId"}
    if ($Token) {$headers.Authorization="Bearer $Token"}
    $request=@{Uri="$Base$Path";Method=$Method;Headers=$headers;TimeoutSec=15}
    if ($null -ne $Body) {$request.ContentType='application/json';$request.Body=($Body|ConvertTo-Json -Depth 6 -Compress)}
    Invoke-RestMethod @request
}
function Wait-Deal($Token,$Except) {
    for ($attempt=0;$attempt -lt 90;$attempt++){
        $found=Api GET '/deals' $Token $null | ForEach-Object {$_} | Where-Object {$_.status -eq 'OPEN' -and $_.id -ne $Except} | Select-Object -First 1
        if ($found){return $found.id}
        Start-Sleep -Seconds 1
    }
    throw 'No open chain appeared within 90 seconds'
}
for($i=0;$i -le $Length;$i++){
    $name="demo_${runId}_$i"
    $credentials=@{name=$name;password=[guid]::NewGuid().ToString('N')}
    Api POST '/auth/register' $null $credentials | Out-Null
    $token=(Api POST '/auth/login' $null $credentials).token
    $users+=@{name=$name;token=$token}
}
function Publish($Index,$Slot) {
    $next=($Slot+1)%$Length
    Api POST '/listings' $users[$Index].token @{item="item-$runId-$Slot";wants=@("item-$runId-$next")} | Out-Null
}
for($i=0;$i -lt $Length;$i++){Publish $i $i}
$id=Wait-Deal $users[0].token ''
$initial=Api GET "/deals/$id" $users[0].token $null
if ($initial.transfers.Count -ne $Length){throw 'Unexpected chain length'}
Write-Host "Initial $Length-person deal $id"
$initial.transfers | Format-Table
Publish $Length ($Length-1)
Api POST "/deals/$id/decision" $users[$Length-1].token @{accept=$false} | Out-Null
$newId=Wait-Deal $users[0].token $id
$replacement=Api GET "/deals/$newId" $users[0].token $null
if ($users[$Length].name -notin $replacement.transfers.from){throw 'Replacement participant absent'}
Write-Host "Replacement deal $newId"
$kc=@('--context',$ProfileName,'-n',$Namespace)
$restoreReplicas=$null
try {
    if($TestOutage){
        $replicas=& kubectl @kc get deployment listings -o 'jsonpath={.spec.replicas}'
        if($LASTEXITCODE -ne 0 -or [int]$replicas -lt 1){throw 'Listings must be running for this demonstration'}
        $restoreReplicas=[int]$replicas
        & kubectl @kc scale deployment/listings --replicas=0
        if($LASTEXITCODE -ne 0){throw 'Scale down failed'}
        & kubectl @kc wait --for=delete pod -l app=listings --timeout=90s
        if($LASTEXITCODE -ne 0){throw 'Listings pods did not stop'}
    }
    foreach($member in $replacement.transfers.from){
        $account=$users | Where-Object {$_.name -eq $member} | Select-Object -First 1
        Api POST "/deals/$newId/decision" $account.token @{accept=$true} | Out-Null
        Api POST "/deals/$newId/decision" $account.token @{accept=$true} | Out-Null
    }
    if($TestOutage){
        Start-Sleep -Seconds 12
        $pending=Api GET "/deals/$newId" $users[0].token $null
        if($pending.status -ne 'RESERVING'){throw "Unexpected outage state: $($pending.status)"}
        Write-Host 'Confirmed bounded response during outage; reservation is pending.'
    }
} finally {
    if($null -ne $restoreReplicas){
        & kubectl @kc scale deployment/listings "--replicas=$restoreReplicas"
        if($LASTEXITCODE -ne 0){throw 'Could not restore listings replicas'}
        & kubectl @kc rollout status deployment/listings --timeout=180s
        if($LASTEXITCODE -ne 0){throw 'Listings not ready after restore'}
    }
}
for($attempt=0;$attempt -lt 60;$attempt++){
    $final=Api GET "/deals/$newId" $users[0].token $null
    if ($final.status -eq 'CONFIRMED'){break}
    Start-Sleep -Seconds 1
}
if($final.accepted.Count -ne $Length){throw 'Repeated votes changed participant count'}
if($final.status -ne 'CONFIRMED'){throw "Final status: $($final.status)"}
$raw=Invoke-WebRequest -UseBasicParsing -Uri "$Base/deals/$newId/events" -Headers @{Authorization="Bearer $($users[0].token)";Accept='text/event-stream'} -TimeoutSec 30
if($raw.Content -notmatch 'CONFIRMED'){throw 'SSE history incomplete'}
Write-Host "Verified $newId, SSE history and replacement chain; request ID demo-$runId."

