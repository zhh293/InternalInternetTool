$ErrorActionPreference = 'Stop'
& (Join-Path $PSScriptRoot 'build.ps1')
Push-Location (Join-Path $PSScriptRoot '..')
try {
    $env:TEMP = (Resolve-Path build/tmp).Path
    $env:TMP = $env:TEMP
    & java '-Dfile.encoding=UTF-8' "-Djava.io.tmpdir=$env:TEMP" "-Dio.netty.native.workdir=$env:TEMP" -cp 'build/classes;lib/*' tunnel.quic.bootstrap.Main launcher-server @args
} finally { Pop-Location }
