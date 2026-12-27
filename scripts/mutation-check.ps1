# Breaks one rule of the algorithm at a time, in a temporary copy, and checks that the tests notice.
# Usage: powershell -ExecutionPolicy Bypass -File scripts\mutation-check.ps1 [-Seeds 10000]
param([int]$Seeds = 10000)

$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot
$work = Join-Path ([IO.Path]::GetTempPath()) "raftkv-mutants-$PID"
$node = 'src\RaftKv.Core\Raft\RaftNode.cs'
$data = 'src\RaftKv.Core\Kv\KvStateMachine.cs'

$mutants = @(
    @{ Name = 'Vote is not saved to disk'; File = $node
       Old = 'SaveTermAndVote(Term, votedFor: m.From);'; New = 'VotedFor = m.From;' }
    @{ Name = 'Vote for any candidate, however old its log'; File = $node
       Old = '&& CandidateIsUpToDate(m);'; New = ';' }
    @{ Name = 'Commit entries of older terms by counting copies'; File = $node
       Old = ' && _log.TermAt(onMajority) == Term)'; New = ')' }
    @{ Name = 'Commit with one copy fewer than a majority'; File = $node
       Old = 'OrderDescending().ElementAt(Majority - 1)'; New = 'OrderDescending().ElementAt(Majority - 2)' }
    @{ Name = 'Follower acknowledges entries it did not store'; File = $node
       Old = '        _storage.WriteEntries(fresh);'; New = '' }
    @{ Name = 'Follower commits past what the message proved'; File = $node
       Old = 'CommitUpTo(Math.Min(m.LeaderCommit, lastVerified));'; New = 'CommitUpTo(Math.Min(m.LeaderCommit, _log.LastIndex));' }
    @{ Name = 'Follower skips the check of the previous entry'; File = $node
       Old = 'if (_log.TermAt(m.PrevLogIndex) != m.PrevLogTerm)'; New = 'if (false)' }
    @{ Name = 'Reads are answered without a heartbeat round'; File = $node
       Old = 'read.Round <= confirmed && '; New = '' }
    @{ Name = 'Answers to an earlier term confirm the current one'; File = $node
       Old = ' || m.LeaderTerm != Term)'; New = ')' }
    @{ Name = 'New leader reads before its no-op commits'; File = $node
       Old = 'Math.Max(CommitIndex, _termStartIndex)'; New = 'CommitIndex' }
    @{ Name = 'Repeated requests are applied again'; File = $data
       Old = 'if (command.RequestId == session.RequestId)'; New = 'if (false)' }
    @{ Name = 'Late copies of old requests are applied'; File = $data
       Old = 'if (command.RequestId < session.RequestId)'; New = 'if (false)' }
)

function Copy-Source {
    foreach ($item in 'Directory.Build.props', '.editorconfig') { Copy-Item (Join-Path $root $item) $work -Force }
    foreach ($project in 'src\RaftKv.Core', 'src\RaftKv.Node', 'src\RaftKv.Simulator', 'tests\RaftKv.Tests') {
        robocopy (Join-Path $root $project) (Join-Path $work $project) /E /XD bin obj /NFL /NDL /NJH /NJS /NP | Out-Null
    }
}

$missed = 0
New-Item -ItemType Directory -Force $work | Out-Null
try {
    Copy-Source
    foreach ($mutant in $mutants) {
        $path = Join-Path $work $mutant.File
        $source = [IO.File]::ReadAllText($path)
        if (([regex]::Matches($source, [regex]::Escape($mutant.Old))).Count -ne 1) {
            throw "Mutant '$($mutant.Name)' no longer matches exactly one place in $($mutant.File)."
        }

        [IO.File]::WriteAllText($path, $source.Replace($mutant.Old, $mutant.New))
        $build = dotnet build (Join-Path $work 'tests\RaftKv.Tests') -c Release -m:1 --nologo -v q -p:TreatWarningsAsErrors=false
        if ($LASTEXITCODE -ne 0) { $build | Select-Object -Last 5; throw "Mutant '$($mutant.Name)' does not compile." }

        $sim = dotnet (Join-Path $work 'src\RaftKv.Simulator\bin\Release\net8.0\RaftKv.Simulator.dll') --seeds $Seeds
        $failed = @($sim | Where-Object { $_ -like 'FAILED*' })
        $unit = dotnet test (Join-Path $work 'tests\RaftKv.Tests') -c Release --no-build --nologo --filter 'FullyQualifiedName!~SimulationTests'
        $unitFailed = @($unit | Where-Object { $_ -match '^\s+Failed ' }).Count

        "{0}" -f $mutant.Name
        "    simulator: {0} of {1} schedules failed; unit tests: {2} failed" -f $failed.Count, $Seeds, $unitFailed
        if ($failed.Count -gt 0) { "    first: " + $failed[0].Substring(7) }
        if ($failed.Count -eq 0 -and $unitFailed -eq 0) { '    NOT CAUGHT'; $missed++ }
        [IO.File]::WriteAllText($path, $source)
    }
}
finally {
    Remove-Item -Recurse -Force $work
}

"{0} of {1} mutants caught" -f ($mutants.Count - $missed), $mutants.Count
exit $missed
