param(
    [Parameter(Mandatory = $true)][string]$JdbcUrl,
    [Parameter(Mandatory = $true)][string]$JdbcUsername,
    [string]$JdbcPassword = '',
    [string]$OutputDirectory,
    [switch]$Cleanup
)

$ErrorActionPreference = 'Stop'
$p5Module = Split-Path $PSScriptRoot -Parent
$p5Repo = Split-Path $p5Module -Parent
$p5Report = Join-Path $p5Module 'target/surefire-reports/TEST-com.iflytek.astron.workflow.engine.WorkflowActiveRecoveryTest.xml'
if (-not (Test-Path -LiteralPath $p5Report)) { throw 'Run Maven verification before process verification.' }
[xml]$p5ReportXml = Get-Content -LiteralPath $p5Report -Raw
$p5Classpath = ($p5ReportXml.testsuite.properties.property | Where-Object { $_.name -eq 'java.class.path' }).value
if ([string]::IsNullOrWhiteSpace($p5Classpath)) { throw 'Maven test classpath was not recorded.' }
if ([string]::IsNullOrWhiteSpace($OutputDirectory)) {
    $OutputDirectory = Join-Path $p5Repo ('.local/workflow-p5-recovery-' + [Guid]::NewGuid().ToString('N'))
}
$p5Output = [IO.Path]::GetFullPath($OutputDirectory)
if (Test-Path -LiteralPath $p5Output) {
    if (@(Get-ChildItem -LiteralPath $p5Output -Force).Count -gt 0) { throw 'Use a new empty evidence directory.' }
}
New-Item -ItemType Directory -Force -Path $p5Output | Out-Null
$p5Java = (Get-Command java).Source
$p5Processes = [Collections.Generic.List[Diagnostics.Process]]::new()
$p5Results = @()
$p5Environment = @{ P5_JDBC_URL = $JdbcUrl; P5_JDBC_USERNAME = $JdbcUsername; P5_JDBC_PASSWORD = $JdbcPassword }
$p5PreviousEnvironment = @{}

function Start-P5Java([string]$CaseDirectory, [string]$Name, [string]$ClassName, [string[]]$ProbeArguments) {
    $p5ArgsPath = Join-Path $CaseDirectory "$Name.args"
    $p5Lines = @('-Dfile.encoding=UTF-8', '--class-path', ('"' + $p5Classpath.Replace('\', '/') + '"'), $ClassName)
    foreach ($p5Argument in $ProbeArguments) { $p5Lines += '"' + $p5Argument.Replace('\', '/') + '"' }
    [IO.File]::WriteAllLines($p5ArgsPath, $p5Lines, [Text.UTF8Encoding]::new($false))
    $p5Child = Start-Process -FilePath $p5Java -WindowStyle Hidden -PassThru -WorkingDirectory $p5Repo `
        -ArgumentList ('"@' + $p5ArgsPath + '"') `
        -RedirectStandardOutput (Join-Path $CaseDirectory "$Name.stdout.log") `
        -RedirectStandardError (Join-Path $CaseDirectory "$Name.stderr.log")
    $p5Processes.Add($p5Child)
    return $p5Child
}

function Wait-P5File([string]$Path, [Diagnostics.Process]$Process) {
    $p5Deadline = [DateTime]::UtcNow.AddSeconds(60)
    while ([DateTime]::UtcNow -lt $p5Deadline) {
        if (Test-Path -LiteralPath $Path) {
            try { return Get-Content -LiteralPath $Path -Raw | ConvertFrom-Json } catch { }
        }
        $Process.Refresh()
        if ($Process.HasExited) { throw "Probe exited before producing $Path" }
        Start-Sleep -Milliseconds 100
    }
    throw "Timed out waiting for $Path"
}

function Wait-P5Exit([Diagnostics.Process]$Process) {
    $p5Deadline = [DateTime]::UtcNow.AddSeconds(90)
    while (-not $Process.WaitForExit(500) -and [DateTime]::UtcNow -lt $p5Deadline) { }
    $Process.Refresh()
    if (-not $Process.HasExited) { throw 'Recovery probe timed out.' }
    if ($Process.ExitCode -ne 0) { throw "Recovery probe failed with exit code $($Process.ExitCode)." }
}

foreach ($p5Entry in $p5Environment.GetEnumerator()) {
    $p5PreviousEnvironment[$p5Entry.Key] = [Environment]::GetEnvironmentVariable($p5Entry.Key, 'Process')
    [Environment]::SetEnvironmentVariable($p5Entry.Key, $p5Entry.Value, 'Process')
}
try {
    foreach ($p5Mode in @('manual', 'safe')) {
        $p5Case = Join-Path $p5Output $p5Mode
        New-Item -ItemType Directory -Path $p5Case | Out-Null
        try {
            $p5Tool = Start-P5Java $p5Case 'tool' 'com.iflytek.astron.workflow.engine.WorkflowRecoveryToolProbe' @($p5Case)
            $p5ToolReady = Wait-P5File (Join-Path $p5Case 'tool-ready.json') $p5Tool
            $p5Crash = Start-P5Java $p5Case 'crash' 'com.iflytek.astron.workflow.engine.WorkflowActiveRecoveryProcessProbe' @('crash', $p5Case, $p5Mode)
            $p5Before = Wait-P5File (Join-Path $p5Case 'crash-ready.json') $p5Crash
            Stop-Process -InputObject $p5Crash -Force
            $p5Crash.WaitForExit()
            [pscustomobject]@{ pid = $p5Crash.Id; forciblyTerminated = $true; at = [DateTimeOffset]::Now.ToString('o') } |
                ConvertTo-Json | Set-Content -LiteralPath (Join-Path $p5Case 'process-killed.json') -Encoding utf8
            foreach ($p5Phase in @('restore', 'query')) {
                $p5Child = Start-P5Java $p5Case $p5Phase 'com.iflytek.astron.workflow.engine.WorkflowActiveRecoveryProcessProbe' @($p5Phase, $p5Case, $p5Mode)
                Wait-P5Exit $p5Child
            }
            $p5Restored = Get-Content -LiteralPath (Join-Path $p5Case 'restore-result.json') -Raw | ConvertFrom-Json
            $p5Queried = Get-Content -LiteralPath (Join-Path $p5Case 'query-result.json') -Raw | ConvertFrom-Json
            if (@($p5Before.pid, $p5Restored.pid, $p5Queried.pid | Select-Object -Unique).Count -ne 3) { throw 'Three distinct engine JVMs are required.' }
            if ($p5Before.executionId -ne $p5Restored.executionId -or $p5Before.runId -ne $p5Queried.runId) { throw 'Execution or run identity changed.' }
            if (-not $p5Before.verified -or -not $p5Restored.verified -or -not $p5Queried.verified) { throw 'Process assertions failed.' }
            $p5Results += [pscustomobject]@{
                mode = $p5Mode; verified = $true; mysqlVersion = $p5Restored.mysqlVersion; runId = $p5Before.runId
                executionId = $p5Before.executionId; toolPid = $p5ToolReady.pid
                processIds = @($p5Before.pid, $p5Restored.pid, $p5Queried.pid)
                effectCount = $p5Queried.effectCount; requestCount = $p5Queried.requestCount; keys = $p5Queried.keys
                status = $p5Queried.status
            }
        } finally {
            foreach ($p5Child in $p5Processes) {
                $p5Child.Refresh()
                if (-not $p5Child.HasExited) { Stop-Process -InputObject $p5Child -Force }
            }
            if ($Cleanup -and (Test-Path -LiteralPath (Join-Path $p5Case 'run-created.json'))) {
                $p5Cleanup = Start-P5Java $p5Case 'cleanup' 'com.iflytek.astron.workflow.engine.WorkflowActiveRecoveryProcessProbe' @('cleanup', $p5Case, $p5Mode)
                Wait-P5Exit $p5Cleanup
            }
        }
    }
    $p5Summary = [pscustomobject]@{ verified = $true; cases = $p5Results; cleanupRequested = [bool]$Cleanup; completedAt = [DateTimeOffset]::Now.ToString('o') }
    $p5Summary | ConvertTo-Json -Depth 12 | Set-Content -LiteralPath (Join-Path $p5Output 'summary.json') -Encoding utf8
    $p5Summary | ConvertTo-Json -Depth 12
    Write-Output "Evidence: $p5Output"
} finally {
    foreach ($p5Child in $p5Processes) {
        $p5Child.Refresh()
        if (-not $p5Child.HasExited) { Stop-Process -InputObject $p5Child -Force }
    }
    foreach ($p5Entry in $p5PreviousEnvironment.GetEnumerator()) {
        [Environment]::SetEnvironmentVariable($p5Entry.Key, $p5Entry.Value, 'Process')
    }
}
