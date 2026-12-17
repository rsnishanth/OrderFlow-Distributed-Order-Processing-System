param(
    [string]$BaseUrl = "http://localhost:8080",
    [string]$ProductId = "prod-bench-1",
    [int]$WarmupRequests = 100,
    [int]$MeasuredRequests = 1000,
    [string]$Label = "run",
    [switch]$SeedDatabase
)

$ErrorActionPreference = "Stop"

if ($SeedDatabase) {
    Write-Host "Seeding PostgreSQL inventory row '$ProductId' (available_quantity=1000)..."
    $sql = "INSERT INTO inventory (id, available_quantity, version) VALUES ('$ProductId', 1000, 0) ON CONFLICT (id) DO UPDATE SET available_quantity = EXCLUDED.available_quantity;"
    docker exec order-service-postgres psql -U orders_user -d orders_db -c $sql
    if ($LASTEXITCODE -ne 0) {
        throw "Failed to seed inventory row in PostgreSQL."
    }
}

Add-Type -AssemblyName System.Net.Http
$handler = New-Object System.Net.Http.HttpClientHandler
$client = New-Object System.Net.Http.HttpClient($handler)
$client.Timeout = [TimeSpan]::FromSeconds(10)

$url = "$($BaseUrl.TrimEnd('/'))/api/products/$ProductId"

function Get-Percentile {
    param(
        [double[]]$SortedValues,
        [double]$Percentile
    )
    if ($SortedValues.Length -eq 0) {
        return 0.0
    }
    $index = [Math]::Ceiling(($Percentile / 100.0) * $SortedValues.Length) - 1
    if ($index -lt 0) { $index = 0 }
    if ($index -ge $SortedValues.Length) { $index = $SortedValues.Length - 1 }
    return $SortedValues[$index]
}

try {
    Write-Host "Benchmark [$Label]: GET $url"
    Write-Host "Warmup: $WarmupRequests requests..."
    for ($i = 0; $i -lt $WarmupRequests; $i++) {
        $resp = $client.GetAsync($url).GetAwaiter().GetResult()
        if ([int]$resp.StatusCode -ne 200) {
            throw "Warmup request #$($i + 1) returned HTTP $([int]$resp.StatusCode)"
        }
        $null = $resp.Content.ReadAsStringAsync().GetAwaiter().GetResult()
        $resp.Dispose()
    }

    Write-Host "Measuring: $MeasuredRequests requests..."
    $latenciesMs = New-Object System.Collections.Generic.List[double]($MeasuredRequests)
    $overallStopwatch = [System.Diagnostics.Stopwatch]::StartNew()

    for ($i = 0; $i -lt $MeasuredRequests; $i++) {
        $sw = [System.Diagnostics.Stopwatch]::StartNew()
        $resp = $client.GetAsync($url).GetAwaiter().GetResult()
        $body = $resp.Content.ReadAsStringAsync().GetAwaiter().GetResult()
        $sw.Stop()

        if ([int]$resp.StatusCode -ne 200) {
            throw "Measured request #$($i + 1) returned HTTP $([int]$resp.StatusCode): $body"
        }
        $resp.Dispose()
        $latenciesMs.Add($sw.Elapsed.TotalMilliseconds)
    }

    $overallStopwatch.Stop()

    $sorted = $latenciesMs.ToArray()
    [Array]::Sort($sorted)

    $sum = 0.0
    foreach ($val in $sorted) { $sum += $val }
    $avg = $sum / $sorted.Length
    $min = $sorted[0]
    $p50 = Get-Percentile -SortedValues $sorted -Percentile 50
    $p95 = Get-Percentile -SortedValues $sorted -Percentile 95
    $p99 = Get-Percentile -SortedValues $sorted -Percentile 99
    $max = $sorted[$sorted.Length - 1]
    $rps = $MeasuredRequests / $overallStopwatch.Elapsed.TotalSeconds

    Write-Host ""
    Write-Host "Results ($Label)"
    Write-Host "----------------------------------------"
    Write-Host ("Requests    : {0}" -f $MeasuredRequests)
    Write-Host ("Total time  : {0:F2} s" -f $overallStopwatch.Elapsed.TotalSeconds)
    Write-Host ("Throughput  : {0:F2} req/s" -f $rps)
    Write-Host ("Min         : {0:F3} ms" -f $min)
    Write-Host ("Avg         : {0:F3} ms" -f $avg)
    Write-Host ("p50         : {0:F3} ms" -f $p50)
    Write-Host ("p95         : {0:F3} ms" -f $p95)
    Write-Host ("p99         : {0:F3} ms" -f $p99)
    Write-Host ("Max         : {0:F3} ms" -f $max)
}
finally {
    $client.Dispose()
    $handler.Dispose()
}
