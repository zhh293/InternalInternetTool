[CmdletBinding()]
param(
    [string]$Cache = (Join-Path $env:USERPROFILE '.m2/repository'),
    [switch]$Download
)
$ErrorActionPreference = 'Stop'
$project = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
$lib = (New-Item -Force -ItemType Directory -Path (Join-Path $project 'lib')).FullName
$temp = (New-Item -Force -ItemType Directory -Path (Join-Path $project 'build/tmp')).FullName
$manifest = Get-Content -Raw -Encoding UTF8 -LiteralPath (Join-Path $project 'dependencies.json') | ConvertFrom-Json
foreach ($entry in $manifest) {
    $name = [IO.Path]::GetFileName($entry.path)
    $dest = Join-Path $lib $name
    if (Test-Path -LiteralPath $dest -PathType Leaf) {
        if ((Get-FileHash -LiteralPath $dest).Hash -ne $entry.sha256) {
            throw "Mismatched hash. Review and replace $dest"
        }
        continue
    }
    $cached = Join-Path $Cache $entry.path
    if (Test-Path -LiteralPath $cached -PathType Leaf) {
        if ((Get-FileHash -LiteralPath $cached).Hash -ne $entry.sha256) { throw "Mismatched cached artifact $name" }
        Copy-Item -LiteralPath $cached -Destination $dest
    } elseif ($Download) {
        $partial = Join-Path $temp ($name + '.part')
        Invoke-WebRequest -UseBasicParsing -Uri ('https://repo.maven.apache.org/maven2/' + $entry.path) -OutFile $partial
        if ((Get-FileHash -LiteralPath $partial).Hash -ne $entry.sha256) { throw "Mismatched downloaded artifact $name" }
        [IO.File]::Move($partial, $dest)
    } else {
        throw "Missing $name. Supply an existing read-only Maven cache or use -Download."
    }
}
Write-Output "Verified local dependencies in $lib"

