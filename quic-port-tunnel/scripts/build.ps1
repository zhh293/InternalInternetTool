$ErrorActionPreference = 'Stop'
$project = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
Push-Location $project
try {
    & (Join-Path $PSScriptRoot 'prepare.ps1')
    New-Item -ItemType Directory -Force -Path build/classes,build/test-classes,build/tmp | Out-Null
    $env:TEMP = (Resolve-Path build/tmp).Path
    $env:TMP = $env:TEMP
    $sources = @(Get-ChildItem -Recurse -File src/main/java -Filter *.java | ForEach-Object FullName)
    & javac --release 11 -encoding UTF-8 "-J-Djava.io.tmpdir=$env:TEMP" -cp 'lib/*' -d build/classes @sources
    if ($LASTEXITCODE -ne 0) { throw 'Main compilation failed' }
    Copy-Item -Path src/main/resources/* -Destination build/classes -Recurse -Force
    if (Test-Path src/test/java) {
        $tests = @(Get-ChildItem -Recurse -File src/test/java -Filter *.java | ForEach-Object FullName)
        if ($tests.Count -gt 0) {
            & javac --release 11 -encoding UTF-8 "-J-Djava.io.tmpdir=$env:TEMP" -cp 'lib/*;build/classes' -d build/test-classes @tests
            if ($LASTEXITCODE -ne 0) { throw 'Test compilation failed' }
        }
    }
} finally { Pop-Location }

