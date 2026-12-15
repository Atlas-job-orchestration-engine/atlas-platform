[CmdletBinding()]
param(
    [Parameter(Mandatory)][ValidateSet('RUN', 'LOSS', 'READ_IAM')][string]$Mode,
    [Parameter(Mandatory)][ValidatePattern('^[0-9]{12}$')][string]$Account,
    [string]$ReadId
)
$ErrorActionPreference = 'Stop'
if ($Mode -eq 'READ_IAM' -and $ReadId -notmatch '^[0-9a-f-]{36}$') {
    throw 'Supply an existing approved native ID using -ReadId'
}
$test = @{ RUN = 'BatchSandboxTest'; LOSS = 'BatchResponseLossTest'; READ_IAM = 'BatchReadIamTest' }
$values = @{
    ATLAS_SANDBOX_ACCOUNT = $Account
    ATLAS_BATCH_SANDBOX = $Mode.ToUpperInvariant()
    ATLAS_BATCH_READ_ID = $ReadId
}
$previous = @{}
Push-Location (Join-Path $PSScriptRoot '../../../../..')
try {
    foreach ($key in $values.Keys) {
        $previous[$key] = [Environment]::GetEnvironmentVariable($key, 'Process')
        [Environment]::SetEnvironmentVariable($key, $values[$key], 'Process')
    }
    mvn -B -ntp -pl :atlas-aws-batch -am "-Dtest=$($test[$Mode])" '-Dsurefire.failIfNoSpecifiedTests=false' test
    if ($LASTEXITCODE -ne 0) { throw 'Sandbox check failed. Inspect the original attempt before any rerun.' }
} finally {
    foreach ($key in $previous.Keys) {
        [Environment]::SetEnvironmentVariable($key, $previous[$key], 'Process')
    }
    Pop-Location
}
