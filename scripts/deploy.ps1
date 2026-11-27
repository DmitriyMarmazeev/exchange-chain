[CmdletBinding()]
param([string]$ProfileName = 'minikube', [string]$Namespace = 'exchange-chain')
$ErrorActionPreference = 'Stop'
$root = Split-Path $PSScriptRoot -Parent
function Run([string]$Program,[string[]]$Arguments) {
    & $Program @Arguments
    if ($LASTEXITCODE -ne 0) { throw "$Program failed ($LASTEXITCODE)" }
}
foreach ($tool in 'minikube','kubectl','helm') { Get-Command $tool -ErrorAction Stop | Out-Null }
Run minikube @('status','-p',$ProfileName)
Run minikube @('-p',$ProfileName,'addons','enable','metrics-server')
$image = 'exchange-chain:build-' + (Get-Date -Format yyyyMMddHHmmss)
Push-Location $root
try {
    Run minikube @('-p',$ProfileName,'image','build','-t',$image,'.')
    $ns = & kubectl --context $ProfileName get namespace $Namespace -o name --ignore-not-found
    if ($LASTEXITCODE -ne 0) { throw "Cannot read namespace" }
    if (!$ns) { Run kubectl @('--context',$ProfileName,'create','namespace',$Namespace) }
    $kc = @('--context',$ProfileName,'-n',$Namespace)
    $existing = & kubectl @kc get secret exchange-secrets -o name --ignore-not-found
    if ($LASTEXITCODE -ne 0) { throw 'Cannot inspect exchange-secrets' }
    if (!$existing) {
        $keys = @{}
        $rng = [Security.Cryptography.RandomNumberGenerator]::Create()
        foreach ($name in 'DB_AUTH','DB_LISTINGS','DB_MATCHING','DB_DEALS','ADMIN_AUTH','ADMIN_LISTINGS','ADMIN_MATCHING','ADMIN_DEALS','MONITOR_PASSWORD','REDIS_PASSWORD','INTERNAL_KEY','GRAYLOG_SECRET','GRAYLOG_PASSWORD','GRAFANA_PASSWORD') {
            $buf = New-Object byte[] 48
            $rng.GetBytes($buf)
            $keys[$name] = [Convert]::ToBase64String($buf)
        }
        $rng.Dispose()
        $sha = [Security.Cryptography.SHA256]::Create()
        $keys.GRAYLOG_HASH = ([BitConverter]::ToString($sha.ComputeHash([Text.Encoding]::UTF8.GetBytes($keys.GRAYLOG_PASSWORD)))).Replace('-','').ToLowerInvariant()
        $sha.Dispose()
        @{apiVersion='v1';kind='Secret';metadata=@{name='exchange-secrets'};type='Opaque';stringData=$keys} |
            ConvertTo-Json -Depth 5 | & kubectl @kc create -f -
        if ($LASTEXITCODE -ne 0) { throw 'Cannot create project secrets' }
    }
    Run helm @('lint','deploy')
    Run helm @('upgrade','--install','exchange','deploy','--kube-context',$ProfileName,'-n',$Namespace,'--set-string',"image=$image",'--wait','--timeout','20m')
    Write-Host "Gateway: kubectl --context $ProfileName -n $Namespace port-forward svc/gateway 8080:8080"
} finally { Pop-Location }

