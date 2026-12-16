$ErrorActionPreference = 'Stop'
& (Join-Path $PSScriptRoot 'build.ps1')
Push-Location (Join-Path $PSScriptRoot '..')
try {
    $env:TEMP = (Resolve-Path build/tmp).Path
    $env:TMP = $env:TEMP
    & java '-Dfile.encoding=UTF-8' "-Djava.io.tmpdir=$env:TEMP" "-Dio.netty.native.workdir=$env:TEMP" -cp 'build/classes;build/test-classes;lib/*' tunnel.quic.UnitTest
    if ($LASTEXITCODE -ne 0) { throw 'Unit tests failed' }
    & java '-Dfile.encoding=UTF-8' "-Djava.io.tmpdir=$env:TEMP" "-Dio.netty.native.workdir=$env:TEMP" -cp 'build/classes;build/test-classes;lib/*' tunnel.quic.PanelTest
    if ($LASTEXITCODE -ne 0) { throw 'Panel tests failed' }
    & python -B scripts/e2e.py
    if ($LASTEXITCODE -ne 0) { throw 'End-to-end tests failed' }
} finally { Pop-Location }

