[CmdletBinding()]
param(
    [Parameter(Mandatory)][ValidateSet('RUN', 'LOSS', 'READ_IAM')][string]$Mode,
    [Parameter(Mandatory)][ValidatePattern('^[0-9]{12}$')][string]$Account,
    [Parameter(Mandatory)][ValidatePattern('^i-[a-f0-9]{17}$')][string]$Node,
    [string]$ReadId
)
$ErrorActionPreference = 'Stop'
if ($Mode -eq 'READ_IAM' -and $ReadId -notmatch '^[0-9a-f-]{36}$') {
    throw 'Supply an existing approved native ID using -ReadId'
}
$test = @{ RUN = 'SsmSandboxTest'; LOSS = 'SsmResponseLossTest'; READ_IAM = 'SsmReadIamTest' }
$values = @{
    ATLAS_SANDBOX_ACCOUNT = $Account
    ATLAS_SANDBOX_NODE = $Node
    ATLAS_SSM_SANDBOX = $Mode.ToUpperInvariant()
    ATLAS_SSM_READ_ID = $ReadId
}
$previous = @{}
Push-Location (Join-Path $PSScriptRoot '../../../../..')
try {
    foreach ($key in $values.Keys) {
        $previous[$key] = [Environment]::GetEnvironmentVariable($key, 'Process')
        [Environment]::SetEnvironmentVariable($key, $values[$key], 'Process')
    }
    mvn -B -ntp -pl :atlas-aws-ec2-ssm -am "-Dtest=$($test[$Mode])" '-Dsurefire.failIfNoSpecifiedTests=false' test
    if ($LASTEXITCODE -ne 0) { throw 'Sandbox check failed. Inspect the original attempt before any rerun.' }
} finally {
    foreach ($key in $previous.Keys) {
        [Environment]::SetEnvironmentVariable($key, $previous[$key], 'Process')
    }
    Pop-Location
}
