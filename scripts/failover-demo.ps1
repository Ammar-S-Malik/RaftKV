# Kill the leader in the middle of a benchmark and watch the cluster recover.
#
#   powershell -ExecutionPolicy Bypass -File scripts\failover-demo.ps1
#
# Starts a 3-node cluster on 127.0.0.1:7001-7003, runs raftkv-bench against it,
# force-kills whichever node is leader partway through, restarts it afterwards,
# and shows that it catches up. Everything is cleaned up at the end.

param(
    [int]$Seconds = 20,
    [int]$KillAt = 8,
    [int]$Clients = 32
)
$ErrorActionPreference = "Stop"
Set-Location (Join-Path $PSScriptRoot "..")

cargo build --release --quiet
$bin = ".\target\release"
$data = Join-Path $env:TEMP "raftkv-demo-$(Get-Random)"
$peers = "1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003"
$cluster = "127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003"

function Start-Node([int]$id) {
    Start-Process "$bin\raftkv-server.exe" -PassThru -WindowStyle Hidden `
        -ArgumentList "--id", $id, "--peers", $peers, "--data", "$data\n$id" `
        -RedirectStandardError "$data-n$id-$(Get-Random).log"
}

function Get-Leader {
    foreach ($id in 1..3) {
        $s = & "$bin\raftkv-cli.exe" --addr "127.0.0.1:700$id" status 2>$null
        if ($s -match 'role: "Leader"') { return $id }
    }
    return $null
}

$nodes = @{}
try {
    foreach ($id in 1..3) { $nodes[$id] = Start-Node $id }
    Start-Sleep -Seconds 2
    Write-Host "Cluster is up:"
    & "$bin\raftkv-cli.exe" --cluster $cluster status

    Write-Host "`nRunning the benchmark for $Seconds s; the leader will be killed at t=$KillAt s.`n"
    $bench = Start-Job -ScriptBlock {
        param($exe, $cluster, $clients, $seconds)
        & $exe --cluster $cluster --clients $clients --seconds $seconds
    } -ArgumentList (Resolve-Path "$bin\raftkv-bench.exe").Path, $cluster, $Clients, $Seconds

    Start-Sleep -Seconds $KillAt
    $leader = Get-Leader
    Stop-Process -Id $nodes[$leader].Id -Force
    Write-Host ">>> t=$KillAt s: killed the leader, node $leader (force kill, no warning)`n"

    Receive-Job $bench -Wait -AutoRemoveJob

    Write-Host "`nAfter the kill:"
    & "$bin\raftkv-cli.exe" --cluster $cluster status

    Write-Host "`nRestarting node $leader..."
    $nodes[$leader] = Start-Node $leader
    Start-Sleep -Seconds 2
    & "$bin\raftkv-cli.exe" --cluster $cluster status
}
finally {
    $nodes.Values | ForEach-Object { Stop-Process -Id $_.Id -Force -ErrorAction SilentlyContinue }
    Start-Sleep -Milliseconds 500
    Remove-Item -Recurse -Force $data, "$data-*.log" -ErrorAction SilentlyContinue
}
