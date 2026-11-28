# Benchmark raftkv against etcd on the same machine, with the same workloads.
#
#   powershell -ExecutionPolicy Bypass -File scripts\benchmark.ps1 -Etcd C:\path\to\etcd.exe
#
# Leave out -Etcd to benchmark raftkv only. Each system runs as a 3-node cluster
# on localhost with its data in a temp folder on the same disk; both are driven
# by raftkv-bench (etcd through its JSON HTTP API). Prints a Markdown table.

param(
    [string]$Etcd = "",
    [int]$Seconds = 10
)
$ErrorActionPreference = "Stop"
Set-Location (Join-Path $PSScriptRoot "..")
cargo build --release --quiet
$bin = (Resolve-Path ".\target\release").Path

$workloads = @(
    @{ Name = "Writes, 1 client";         Clients = 1;  Reads = 0.0 },
    @{ Name = "Writes, 16 clients";       Clients = 16; Reads = 0.0 },
    @{ Name = "Writes, 64 clients";       Clients = 64; Reads = 0.0 },
    @{ Name = "Reads, 64 clients";        Clients = 64; Reads = 1.0 },
    @{ Name = "50/50 mix, 64 clients";    Clients = 64; Reads = 0.5 }
)

function Invoke-Workloads([string]$system, [string]$cluster, [string[]]$extra) {
    $rows = @()
    foreach ($w in $workloads) {
        $out = & "$bin\raftkv-bench.exe" --cluster $cluster --clients $w.Clients --reads $w.Reads `
            --seconds $Seconds --keys 1000 --value-size 100 @extra
        $total = ($out | Select-String "^total:").Line
        $lat = ($out | Select-String "^latency:").Line
        $rows += [pscustomobject]@{
            System   = $system
            Workload = $w.Name
            OpsPerSec = [double]([regex]::Match($total, "= (\d+) ops/s").Groups[1].Value)
            P50 = [double]([regex]::Match($lat, "p50 ([\d.]+)").Groups[1].Value)
            P99 = [double]([regex]::Match($lat, "p99 ([\d.]+)").Groups[1].Value)
            Errors = [int]([regex]::Match($total, "(\d+) errors").Groups[1].Value)
        }
        Write-Host ("{0,-7} {1,-24} {2,8} ops/s  p50 {3,6} ms  p99 {4,6} ms" -f $system, $w.Name, $rows[-1].OpsPerSec, $rows[-1].P50, $rows[-1].P99)
    }
    return $rows
}

$results = @()
$data = Join-Path $env:TEMP "raftkv-benchmark-$(Get-Random)"

# --- raftkv ---
$peers = "1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003"
$procs = @()
try {
    foreach ($id in 1..3) {
        $procs += Start-Process "$bin\raftkv-server.exe" -PassThru -WindowStyle Hidden `
            -ArgumentList "--id", $id, "--peers", $peers, "--data", "$data\raftkv\n$id" `
            -RedirectStandardError "$data-raftkv-n$id.log"
    }
    Start-Sleep -Seconds 2
    $results += Invoke-Workloads "raftkv" "127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003" @()
}
finally {
    $procs | ForEach-Object { Stop-Process -Id $_.Id -Force -ErrorAction SilentlyContinue }
}

# --- etcd ---
if ($Etcd) {
    $members = @(
        @{ Name = "e1"; Client = 2379;  Peer = 2380 },
        @{ Name = "e2"; Client = 22379; Peer = 22380 },
        @{ Name = "e3"; Client = 32379; Peer = 32380 }
    )
    $initial = ($members | ForEach-Object { "$($_.Name)=http://127.0.0.1:$($_.Peer)" }) -join ","
    $procs = @()
    try {
        foreach ($m in $members) {
            $procs += Start-Process $Etcd -PassThru -WindowStyle Hidden -ArgumentList @(
                "--name", $m.Name, "--data-dir", "$data\etcd\$($m.Name)",
                "--listen-client-urls", "http://127.0.0.1:$($m.Client)",
                "--advertise-client-urls", "http://127.0.0.1:$($m.Client)",
                "--listen-peer-urls", "http://127.0.0.1:$($m.Peer)",
                "--initial-advertise-peer-urls", "http://127.0.0.1:$($m.Peer)",
                "--initial-cluster", $initial, "--initial-cluster-state", "new",
                "--initial-cluster-token", "raftkv-benchmark", "--log-level", "error"
            ) -RedirectStandardError "$data-etcd-$($m.Name).log"
        }
        Start-Sleep -Seconds 4
        $results += Invoke-Workloads "etcd" "127.0.0.1:2379,127.0.0.1:22379,127.0.0.1:32379" @("--etcd")
    }
    finally {
        $procs | ForEach-Object { Stop-Process -Id $_.Id -Force -ErrorAction SilentlyContinue }
    }
}

Start-Sleep -Milliseconds 500
Remove-Item -Recurse -Force $data, "$data-*.log" -ErrorAction SilentlyContinue

# --- Table ---
""
"| Workload | System | Throughput (ops/s) | p50 latency (ms) | p99 latency (ms) | Errors |"
"|---|---|---:|---:|---:|---:|"
foreach ($w in $workloads) {
    foreach ($r in ($results | Where-Object Workload -eq $w.Name)) {
        "| $($w.Name) | $($r.System) | $($r.OpsPerSec) | $($r.P50) | $($r.P99) | $($r.Errors) |"
    }
}
