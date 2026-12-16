param(
    [string]$Config = '',
    [switch]$NoBrowser
)
$ErrorActionPreference = 'Stop'
$project = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
Set-Location $project

function Test-OpsHealth([string]$url) {
    try {
        $request = [System.Net.HttpWebRequest]::Create($url)
        $request.Proxy = $null
        $request.Timeout = 800
        $response = $request.GetResponse()
        try {
            $reader = New-Object System.IO.StreamReader($response.GetResponseStream())
            try {
                $body = $reader.ReadToEnd()
            } finally { $reader.Close() }
            return ($body -match '"role"\s*:\s*"ops-launcher"')
        } finally { $response.Close() }
    } catch {
        return $false
    }
}

function Test-PortOpen([string]$hostName, [int]$port) {
    $client = New-Object System.Net.Sockets.TcpClient
    try {
        $async = $client.BeginConnect($hostName, $port, $null, $null)
        if ($async.AsyncWaitHandle.WaitOne(500)) {
            $client.EndConnect($async)
            return $true
        }
        return $false
    } catch {
        return $false
    } finally {
        $client.Close()
    }
}

# Only rebuild when classes are missing, stale, or libraries are absent.
$mainClass = Join-Path $project 'build/classes/tunnel/quic/bootstrap/Main.class'
$needBuild = -not (Test-Path -LiteralPath $mainClass)
if (-not $needBuild) {
    $libDir = Join-Path $project 'lib'
    if (-not (Test-Path -LiteralPath $libDir) -or
        -not (Get-ChildItem -LiteralPath $libDir -Filter *.jar -ErrorAction SilentlyContinue | Select-Object -First 1)) {
        $needBuild = $true
    }
}
if (-not $needBuild) {
    $built = (Get-Item -LiteralPath $mainClass).LastWriteTimeUtc
    $watched = @(Get-ChildItem -Recurse -File (Join-Path $project 'src/main/java') -Filter *.java)
    $resources = Join-Path $project 'src/main/resources'
    if (Test-Path -LiteralPath $resources) {
        $watched += @(Get-ChildItem -Recurse -File $resources)
    }
    if ($watched | Where-Object { $_.LastWriteTimeUtc -gt $built } | Select-Object -First 1) {
        $needBuild = $true
    }
}
if ($needBuild) {
    Write-Host '[ops] Building project...'
    & (Join-Path $PSScriptRoot 'build.ps1')
    if ($LASTEXITCODE -ne 0) { throw 'Build failed' }
}

$listen = '127.0.0.1:9094'
$token = $null
$configPath = $null
if ($Config) {
    if ([System.IO.Path]::IsPathRooted($Config)) { $candidate = $Config }
    else { $candidate = Join-Path $project $Config }
    if (-not (Test-Path -LiteralPath $candidate -PathType Leaf)) { throw "Config file not found: $Config" }
    $configPath = (Resolve-Path -LiteralPath $candidate).Path
    foreach ($line in Get-Content -Encoding UTF8 -LiteralPath $configPath) {
        if ($line -match '^\s*listen\s*:\s*([^#]+?)\s*(?:#.*)?$') {
            $listen = $Matches[1].Trim().Trim('"').Trim("'")
        } elseif ($line -match '^\s*tokenFile\s*:\s*([^#]+?)\s*(?:#.*)?$') {
            $tokenFile = $Matches[1].Trim().Trim('"').Trim("'")
            if ([System.IO.Path]::IsPathRooted($tokenFile)) { $tokenPath = $tokenFile }
            else { $tokenPath = Join-Path (Split-Path -Parent $configPath) $tokenFile }
            if (Test-Path -LiteralPath $tokenPath -PathType Leaf) {
                $token = (Get-Content -Raw -Encoding UTF8 -LiteralPath $tokenPath).Trim()
            }
        }
    }
}

$split = $listen.LastIndexOf(':')
if ($split -lt 1) { throw "Invalid listen address in config: $listen" }
$listenHost = $listen.Substring(0, $split).Trim('[', ']')
$listenPort = 0
if (-not [int]::TryParse($listen.Substring($split + 1), [ref]$listenPort) -or $listenPort -lt 1 -or $listenPort -gt 65535) {
    throw "Invalid listen port in config: $listen"
}
$probeHost = $listenHost
if ([string]::IsNullOrEmpty($probeHost) -or $probeHost -eq '0.0.0.0' -or $probeHost -eq '::') { $probeHost = '127.0.0.1' }
$baseUrl = 'http://' + $probeHost + ':' + $listenPort
$tokenQuery = ''
if ($token) { $tokenQuery = '?token=' + [System.Uri]::EscapeDataString($token) }
$healthUrl = $baseUrl + '/api/health' + $tokenQuery
$openUrl = $baseUrl + '/' + $tokenQuery

if (Test-OpsHealth $healthUrl) {
    Write-Host "[ops] Admin panel is already running at $baseUrl"
    if (-not $NoBrowser) { Start-Process $openUrl }
    exit 0
}
if (Test-PortOpen $probeHost $listenPort) {
    throw "Port $listenPort is already in use by another program; change listen in the ops config or stop that program."
}

if (-not $NoBrowser) {
    $env:TUNNEL_OPS_HEALTH = $healthUrl
    $env:TUNNEL_OPS_OPEN = $openUrl
    $waiterScript = @'
$deadline = (Get-Date).AddSeconds(30)
while ((Get-Date) -lt $deadline) {
    try {
        $request = [System.Net.HttpWebRequest]::Create($env:TUNNEL_OPS_HEALTH)
        $request.Proxy = $null
        $request.Timeout = 500
        $response = $request.GetResponse()
        $response.Close()
        Start-Process $env:TUNNEL_OPS_OPEN
        exit 0
    } catch {
        Start-Sleep -Milliseconds 250
    }
}
'@
    $encoded = [Convert]::ToBase64String([System.Text.Encoding]::Unicode.GetBytes($waiterScript))
    Start-Process -FilePath 'powershell' -WindowStyle Hidden -ArgumentList @(
        '-NoProfile', '-ExecutionPolicy', 'Bypass', '-EncodedCommand', $encoded)
}

$env:TEMP = (Resolve-Path (Join-Path $project 'build/tmp')).Path
$env:TMP = $env:TEMP
Write-Host "[ops] Starting admin panel at $baseUrl"
Write-Host '[ops] Keep this window open; press Ctrl+C or close it to stop the admin panel.'
$javaArgs = @(
    '-Dfile.encoding=UTF-8',
    "-Djava.io.tmpdir=$env:TEMP",
    "-Dio.netty.native.workdir=$env:TEMP",
    '-cp', 'build/classes;lib/*',
    'tunnel.quic.bootstrap.Main', 'ops'
)
if ($configPath) { $javaArgs += $configPath }
& java @javaArgs
if ($LASTEXITCODE -ne 0) { throw "Admin panel exited with code $LASTEXITCODE" }
