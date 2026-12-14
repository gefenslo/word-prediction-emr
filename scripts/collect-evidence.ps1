[CmdletBinding()]
param(
    [string]$Bucket = 'word-prediction-gefen-20261207',
    [string]$Destination = 'out/submission-evidence',
    [long]$ExpectedN = 1429247979,
    [long]$ExpectedFinalRecords = 7534030,
    [switch]$MetadataOnly
)
# Read-only AWS operations. No credentials are read into variables or written to the archive.
Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'
Get-Command aws -ErrorAction Stop | Out-Null
if ($Bucket -notmatch '^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$') { throw 'Expected a bucket name, without s3:// or a directory.' }
if ($ExpectedN -le 0 -or $ExpectedFinalRecords -le 0) { throw 'Expected counts must be positive.' }
$destinationPath = if ([System.IO.Path]::IsPathRooted($Destination)) {
    [System.IO.Path]::GetFullPath($Destination)
} else {
    [System.IO.Path]::GetFullPath((Join-Path (Get-Location).Path $Destination))
}
New-Item -ItemType Directory -Path $destinationPath -Force | Out-Null

function Invoke-Aws {
    param([string[]]$Arguments)
    & aws @Arguments
    if ($LASTEXITCODE -ne 0) { throw ('AWS command failed. Check the active lab session and access to bucket ' + $Bucket + '. No resources were created.') }
}
function Read-Counter {
    param([string]$File, [string]$Group, [string]$Counter)
    $rows = @(Import-Csv -LiteralPath $File -Delimiter "`t" -Encoding UTF8 | Where-Object { $_.group -eq $Group -and $_.counter -eq $Counter })
    if ($rows.Count -ne 1) { throw ('Missing or duplicate counter ' + $Group + '/' + $Counter + ' in ' + $File) }
    return [long]$rows[0].value
}

$manifest = [ordered]@{
    bucket = $Bucket
    collected_at_utc = [DateTime]::UtcNow.ToString('o')
    expected_n = $ExpectedN
    expected_final_records = $ExpectedFinalRecords
    downloaded_final_output = (-not $MetadataOnly)
    runs = [ordered]@{}
}
foreach ($style in @('pairs', 'stripes')) {
    $stylePath = Join-Path $destinationPath $style
    New-Item -ItemType Directory -Path $stylePath -Force | Out-Null
    Write-Host ('Downloading ' + $style + ' run metadata...')
    Invoke-Aws -Arguments @('s3', 'cp', ('s3://' + $Bucket + '/output/' + $style + '/'), $stylePath,
        '--recursive', '--exclude', '*', '--include', '*/_COUNTERS.tsv', '--include', '*/_N_TOTAL',
        '--include', '*/_SUCCESS', '--region', 'us-east-1', '--no-cli-pager')
    $candidates = @()
    foreach ($directory in @(Get-ChildItem -LiteralPath $stylePath -Directory)) {
        $totalFile = Join-Path $directory.FullName 'step1/_N_TOTAL'
        $firstCounters = Join-Path $directory.FullName 'step1/_COUNTERS.tsv'
        $lastCounters = Join-Path $directory.FullName 'final/_COUNTERS.tsv'
        $success = Join-Path $directory.FullName 'final/_SUCCESS'
        if (!(Test-Path -LiteralPath $totalFile) -or !(Test-Path -LiteralPath $firstCounters) -or
            !(Test-Path -LiteralPath $lastCounters) -or !(Test-Path -LiteralPath $success)) { continue }
        $total = [long]((Get-Content -LiteralPath $totalFile -Raw -Encoding UTF8).Trim())
        $firstN = Read-Counter $firstCounters 'dsp.common.Counters' 'N_TOTAL'
        $finalRecords = Read-Counter $lastCounters 'org.apache.hadoop.mapreduce.TaskCounter' 'REDUCE_OUTPUT_RECORDS'
        if ($total -eq $ExpectedN -and $firstN -eq $ExpectedN -and $finalRecords -eq $ExpectedFinalRecords) {
            $candidates += [PSCustomObject]@{ Directory = $directory; Updated = (Get-Item -LiteralPath $lastCounters).LastWriteTimeUtc }
        }
    }
    if ($candidates.Count -eq 0) {
        throw ('No completed ' + $style + ' run matches N=' + $ExpectedN + ' and final records=' + $ExpectedFinalRecords + '. Confirm the bucket/account or supply the intended counts.')
    }
    $chosen = ($candidates | Sort-Object Updated -Descending | Select-Object -First 1).Directory
    $runId = $chosen.Name
    $s3Root = 's3://' + $Bucket + '/output/' + $style + '/' + $runId
    $manifest.runs[$style] = [ordered]@{ run_id = $runId; s3_root = $s3Root; local_directory = ($style + '/' + $runId) }
    Write-Host ('Selected ' + $style + ': ' + $s3Root)
    if (!$MetadataOnly) {
        # Only the final output, not the much larger Step 1/intermediate corpus data, is downloaded.
        Invoke-Aws -Arguments @('s3', 'cp', ($s3Root + '/final/'), (Join-Path $chosen.FullName 'final'),
            '--recursive', '--exclude', '*', '--include', 'part-r-*', '--region', 'us-east-1', '--no-cli-pager')
    }
}
$manifest | ConvertTo-Json -Depth 8 | Set-Content -LiteralPath (Join-Path $destinationPath 'manifest.json') -Encoding UTF8

# Record observed cluster status without stopping any resources belonging to other work.
try {
    $clusters = Invoke-Aws -Arguments @('emr', 'list-clusters', '--created-after', '2026-12-12T00:00:00Z',
        '--region', 'us-east-1', '--output', 'json', '--no-cli-pager')
    ($clusters -join "`n") | Set-Content -LiteralPath (Join-Path $destinationPath 'clusters.json') -Encoding UTF8
} catch {
    @{ status = 'not_verified'; message = 'Could not list clusters; verify their termination separately.' } |
        ConvertTo-Json | Set-Content -LiteralPath (Join-Path $destinationPath 'clusters.json') -Encoding UTF8
    Write-Warning 'Cluster termination could not be verified. Check the EMR console separately.'
}

# A small attachment containing counters/metadata only, for review without uploading the full output.
$stage = Join-Path ([System.IO.Path]::GetTempPath()) ('dsp-evidence-' + [Guid]::NewGuid().ToString('N'))
New-Item -ItemType Directory -Path $stage | Out-Null
try {
    foreach ($file in @(Get-ChildItem -LiteralPath $destinationPath -Recurse -File)) {
        if ($file.Name -notin @('_COUNTERS.tsv', '_N_TOTAL', '_SUCCESS', 'manifest.json', 'clusters.json')) { continue }
        $relative = $file.FullName.Substring($destinationPath.Length).TrimStart([char[]]'\/')
        $target = Join-Path $stage $relative
        New-Item -ItemType Directory -Path (Split-Path -Parent $target) -Force | Out-Null
        Copy-Item -LiteralPath $file.FullName -Destination $target
    }
    $zip = $destinationPath + '.metadata.zip'
    Compress-Archive -Path (Join-Path $stage '*') -DestinationPath $zip -Force
} finally {
    Remove-Item -LiteralPath $stage -Recurse -Force
}
Write-Host ('Metadata attachment: ' + $zip)
Write-Host ('Evidence directory: ' + $destinationPath)
if ($MetadataOnly) {
    Write-Host 'Only metadata was downloaded. Run again without -MetadataOnly to back up final output.'
} else {
    Write-Host ('Next (Python 3.9+): python scripts/verify-results.py --evidence "' + $Destination +
        '" --expected-n ' + $ExpectedN + ' --expected-records ' + $ExpectedFinalRecords)
}
