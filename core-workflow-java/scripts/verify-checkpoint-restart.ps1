param(
    [Parameter(Mandatory = $true)][string]$JdbcUrl,
    [Parameter(Mandatory = $true)][string]$JdbcUsername,
    [string]$JdbcPassword = '',
    [string]$OutputDirectory,
    [switch]$Cleanup,
    [switch]$Parallel
)

$ErrorActionPreference = 'Stop'
$p4Module = Split-Path $PSScriptRoot -Parent
$p4Repo = Split-Path $p4Module -Parent
$checkpointSuite = if ($Parallel) { 'WorkflowParallelGraphTest' } else { 'WorkflowCheckpointRecoveryTest' }
$checkpointProbe = if ($Parallel) { 'WorkflowParallelProcessProbe' } else { 'WorkflowCheckpointProcessProbe' }
$p4Report = Join-Path $p4Module "target/surefire-reports/TEST-com.iflytek.astron.workflow.engine.$checkpointSuite.xml"
if (-not (Test-Path -LiteralPath $p4Report)) { throw 'Run Maven verification before process verification.' }
[xml]$p4ReportXml = Get-Content -LiteralPath $p4Report -Raw
$p4Classpath = ($p4ReportXml.testsuite.properties.property | Where-Object { $_.name -eq 'java.class.path' }).value
if ([string]::IsNullOrWhiteSpace($p4Classpath)) { throw 'Maven test classpath was not recorded.' }
if ([string]::IsNullOrWhiteSpace($OutputDirectory)) {
    $OutputDirectory = Join-Path $p4Repo ('.local/workflow-p4-restart-' + [Guid]::NewGuid().ToString('N'))
}
$p4Output = [IO.Path]::GetFullPath($OutputDirectory)
New-Item -ItemType Directory -Force -Path $p4Output | Out-Null
$p4Java = (Get-Command java).Source
$p4Processes = @()
$p4Environment = @{
    P4_JDBC_URL = $JdbcUrl
    P4_JDBC_USERNAME = $JdbcUsername
    P4_JDBC_PASSWORD = $JdbcPassword
}
$p4PreviousEnvironment = @{}
foreach ($p4Entry in $p4Environment.GetEnumerator()) {
    $p4PreviousEnvironment[$p4Entry.Key] = [Environment]::GetEnvironmentVariable($p4Entry.Key, 'Process')
    [Environment]::SetEnvironmentVariable($p4Entry.Key, $p4Entry.Value, 'Process')
}
try {
    $p4Phases = @('create', 'restore', 'query')
    if ($Cleanup) { $p4Phases += 'cleanup' }
    foreach ($p4Phase in $p4Phases) {
        $p4Arguments = Join-Path $p4Output "$p4Phase.args"
        $p4Lines = @('-Dfile.encoding=UTF-8', '--class-path', ('"' + $p4Classpath.Replace('\', '/') + '"'),
            "com.iflytek.astron.workflow.engine.$checkpointProbe", $p4Phase, ('"' + $p4Output.Replace('\', '/') + '"'))
        [IO.File]::WriteAllLines($p4Arguments, $p4Lines, [Text.UTF8Encoding]::new($false))
        $p4Process = Start-Process -FilePath $p4Java -WindowStyle Hidden -PassThru -WorkingDirectory $p4Repo `
            -ArgumentList ('"@' + $p4Arguments + '"') `
            -RedirectStandardOutput (Join-Path $p4Output "$p4Phase.stdout.log") `
            -RedirectStandardError (Join-Path $p4Output "$p4Phase.stderr.log")
        $p4Processes += $p4Process
        $p4Deadline = [DateTime]::UtcNow.AddSeconds(90)
        while (-not $p4Process.WaitForExit(1000) -and [DateTime]::UtcNow -lt $p4Deadline) { }
        $p4Process.Refresh()
        if (-not $p4Process.HasExited) {
            Stop-Process -InputObject $p4Process -Force
            throw "P4 $p4Phase process timed out; logs: $p4Output"
        }
        if ($p4Process.ExitCode -ne 0) { throw "P4 $p4Phase process failed; logs: $p4Output" }
    }
    $p4Create = Get-Content -LiteralPath (Join-Path $p4Output 'create-result.json') -Raw | ConvertFrom-Json
    $p4Restore = Get-Content -LiteralPath (Join-Path $p4Output 'restore-result.json') -Raw | ConvertFrom-Json
    $p4Query = Get-Content -LiteralPath (Join-Path $p4Output 'query-result.json') -Raw | ConvertFrom-Json
    if (@($p4Create.pid, $p4Restore.pid, $p4Query.pid | Select-Object -Unique).Count -ne 3) { throw 'Verification did not use three distinct Java processes.' }
    if ($p4Create.runId -ne $p4Restore.runId -or $p4Create.runId -ne $p4Query.runId) { throw 'Run identity changed across processes.' }
    if (-not $p4Create.verified -or -not $p4Restore.verified -or -not $p4Query.verified) { throw 'Process assertions failed.' }
    $p4Summary = [pscustomobject]@{
        verified = $true
        mysqlVersion = $p4Create.mysqlVersion
        runId = $p4Create.runId
        processIds = @($p4Create.pid, $p4Restore.pid, $p4Query.pid)
        beforeStatus = $p4Create.status
        afterStatus = $p4Query.status
        executionsBefore = $p4Create.executionIds.Count
        completedActivationsBefore = $p4Create.completedActivations
        executionsAfter = $p4Query.executionIds.Count
        output = $p4Query.output
        cleanupRequested = [bool]$Cleanup
        completedAt = [DateTimeOffset]::Now.ToString('o')
    }
    if ($Parallel) {
        $p4Summary | Add-Member -NotePropertyMembers @{
            batchId = $p4Create.batchId
            arrivedBefore = $p4Create.arrivedBefore
            remainingBefore = $p4Create.remainingBefore
            callsAfterRestart = $p4Restore.calls
            callsDuringTerminalQuery = $p4Query.calls
            joinAttempts = $p4Query.joinAttempts
        }
    } else {
        $p4Summary | Add-Member -NotePropertyMembers @{
            modelCallsAfterRestart = $p4Restore.modelCallsInThisProcess
            modelCallsDuringTerminalQuery = $p4Query.modelCallsInThisProcess
        }
    }
    $p4Summary | ConvertTo-Json -Depth 10 | Set-Content -LiteralPath (Join-Path $p4Output 'summary.json') -Encoding utf8
    $p4Summary | Format-List
    Write-Output "Evidence: $p4Output"
} finally {
    foreach ($p4Entry in $p4PreviousEnvironment.GetEnumerator()) {
        [Environment]::SetEnvironmentVariable($p4Entry.Key, $p4Entry.Value, 'Process')
    }
    foreach ($p4Process in $p4Processes) {
        $p4Process.Refresh()
        if (-not $p4Process.HasExited) { Stop-Process -InputObject $p4Process -Force }
    }
}
