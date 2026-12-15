# Create a fresh pair of sandbox routes. Refuse to overwrite existing destinations.
[CmdletBinding()]
param(
    [Parameter(Mandatory)][ValidatePattern('^[0-9]{12}$')][string]$Account,
    [Parameter(Mandatory)][ValidatePattern('^i-[0-9a-f]{17}$')][string]$Node
)
$ErrorActionPreference = 'Stop'
$region = 'ap-southeast-2'
function Invoke-AtlasEventAws {
    $result = aws --profile default --region $region --no-cli-pager --output json @args
    if ($LASTEXITCODE -ne 0) { throw "AWS $($args[0]) $($args[1]) failed" }
    if ($result) { $result | ConvertFrom-Json }
}
function ConvertTo-AtlasEventInput($value) {
    $file = Join-Path $env:TEMP "atlas-events-$([guid]::NewGuid()).json"
    $value | ConvertTo-Json -Compress -Depth 16 | Set-Content -LiteralPath $file -Encoding ascii
    return "file://$file"
}
$caller = Invoke-AtlasEventAws sts get-caller-identity
if ($caller.Arn -cne "arn:aws:iam::${Account}:user/local_cli") { throw 'Unexpected caller' }
$scope = "arn:aws:batch:${region}:${Account}:"
$routes = @(
    @{Worker='batch'; Role='AtlasBatchWorkerRole'; Service='aws.batch'; Type='Batch Job State Change'
      Detail=@{jobQueue=@($scope+'job-queue/atlas-batch-queue');jobDefinition=@($scope+'job-definition/atlas-batch-job:1')
          jobName=@(@{prefix='atlas-'});status=@('RUNNING','SUCCEEDED','FAILED')}}
    @{Worker='ec2-ssm'; Role='AtlasSSMWorkerRole'; Service='aws.ssm'; Type='EC2 Command Invocation Status-change Notification'
      Detail=@{'instance-id'=@($Node);'document-name'=@('AWS-RunShellScript')
          status=@('InProgress','Success','Cancelled','Canceled','Failed','TimedOut')}}
)
foreach ($route in $routes) {
    $name = "atlas-m3-$($route.Worker)-events-v1"
    $queues = Invoke-AtlasEventAws sqs list-queues --queue-name-prefix $name
    $rules = Invoke-AtlasEventAws events list-rules --name-prefix $name
    if ($queues.QueueUrls -or $rules.Rules) { throw "Existing resources for $name. Inspect before changing them." }
    $role = Invoke-AtlasEventAws iam get-role --role-name $route.Role
    $route.RoleArn = $role.Role.Arn
}
foreach ($route in $routes) {
    $name = "atlas-m3-$($route.Worker)-events-v1"
    $arn = "arn:aws:sqs:${region}:${Account}:$name"
    $pattern = @{source=@($route.Service);'detail-type'=@($route.Type); account=@($Account); region=@($region); detail=$route.Detail}
    $rule = Invoke-AtlasEventAws events put-rule --name $name --state DISABLED --event-pattern (ConvertTo-AtlasEventInput $pattern)
    $policy = @{Version='2012-10-17';Statement=@(
        @{Sid='RuleOnly';Effect='Allow';Principal=@{Service='events.amazonaws.com'};Action='sqs:SendMessage';Resource=$arn
          Condition=@{ArnEquals=@{'aws:SourceArn'=$rule.RuleArn}}}
        @{Sid='RejectOtherSenders';Effect='Deny';Principal='*';Action='sqs:SendMessage';Resource=$arn
          Condition=@{ArnNotEquals=@{'aws:SourceArn'=$rule.RuleArn}}}
        @{Sid='Worker';Effect='Allow';Principal=@{AWS=$route.RoleArn};Action=@('sqs:ReceiveMessage','sqs:DeleteMessage');Resource=$arn}
        @{Sid='RequireTLS';Effect='Deny';Principal='*';Action='sqs:*';Resource=$arn
          Condition=@{Bool=@{'aws:SecureTransport'='false'}}}
    )}
    $attributes = @{SqsManagedSseEnabled='true';MessageRetentionPeriod='86400';VisibilityTimeout='45'
        Policy=($policy | ConvertTo-Json -Compress -Depth 12)}
    $queue = Invoke-AtlasEventAws sqs create-queue --queue-name $name --attributes (ConvertTo-AtlasEventInput $attributes)
    $inputDoc = @{Rule=$name;Targets=@(@{Id='worker';Arn=$arn})}
    $target = Invoke-AtlasEventAws events put-targets --cli-input-json (ConvertTo-AtlasEventInput $inputDoc)
    if ($target.FailedEntryCount -ne 0) { throw "Target attachment failed for $name" }
    Invoke-AtlasEventAws events enable-rule --name $name
    $verified = Invoke-AtlasEventAws sqs get-queue-attributes --queue-url $queue.QueueUrl --attribute-names QueueArn SqsManagedSseEnabled
    $state = Invoke-AtlasEventAws events describe-rule --name $name
    if ($verified.Attributes.QueueArn -ne $arn -or $verified.Attributes.SqsManagedSseEnabled -ne 'true' -or $state.State -ne 'ENABLED') {
        throw "Route verification failed for $name"
    }
    Write-Output "Enabled $name with $arn"
}
