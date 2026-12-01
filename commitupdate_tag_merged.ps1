# Sign and publish the version introduced by a merged ArcaneQuant release PR.
# Example: .\commitupdate_tag_merged.ps1 -PullRequest 42
[CmdletBinding()]
param(
    [Parameter(Mandatory)][ValidateRange(1, 2147483647)][int]$PullRequest,
    [string]$BaseBranch = 'master',
    [string]$Remote = 'origin'
)

$ErrorActionPreference = 'Stop'

function Get-ReleaseVersion([string]$Commit) {
    $config = git show "${Commit}:.bumpversion.cfg"
    if ($LASTEXITCODE -ne 0) { throw "Cannot read the version file at $Commit." }

    $versionLines = @($config | Select-String '^\s*current_version\s*=\s*(\d+\.\d+\.\d+)\s*$')
    if ($versionLines.Count -ne 1) { throw "Expected one current_version at $Commit." }
    return $versionLines[0].Matches[0].Groups[1].Value
}

function Get-RemoteTagObject {
    $entry = git ls-remote --refs $remoteUrl $tagRef
    if ($LASTEXITCODE -ne 0) { throw "Cannot check $tagRef on $Remote." }
    if ($entry) { return ($entry -split '\s+')[0] }
}

function Assert-ReleaseTag([string]$TagObject) {
    # Verify the immutable object that we found locally or on the server.
    git verify-tag $TagObject
    if ($LASTEXITCODE -ne 0) { throw "Cannot verify the signature on $version." }

    $target = git rev-parse --verify "$TagObject^{commit}"
    if ($LASTEXITCODE -ne 0 -or $target -ne $mergeCommit) {
        throw "Tag $version points to $target. PR #$PullRequest merged at $mergeCommit."
    }
    $header = @(git cat-file -p $TagObject)
    if ($LASTEXITCODE -ne 0 -or $header[2] -cne "tag $version") {
        throw "The signed tag object does not name release $version."
    }
}

Push-Location -LiteralPath $PSScriptRoot
try {
    # 1. Identify the GitHub repository where the tag would be published.
    $pushUrls = @(git remote get-url --push --all -- $Remote)
    if ($LASTEXITCODE -ne 0 -or $pushUrls.Count -ne 1) {
        throw "Expected one push destination for remote $Remote."
    }
    $remoteUrl = $pushUrls[0]
    if ($remoteUrl -notmatch '^(?:https://github\.com/|git@github\.com:|ssh://git@github\.com/)([\w.-]+/[\w.-]+?)(?:\.git)?/?$') {
        throw "Expected a github.com repository for remote $Remote."
    }
    $repository = $Matches[1]

    # 2. Read the merge result from GitHub. Public repositories also work without gh.
    Write-Host "Checking PR #$PullRequest in $repository"
    $endpoint = "repos/$repository/pulls/$PullRequest"
    $pull = $null
    if (Get-Command gh -ErrorAction SilentlyContinue) {
        $json = gh api --hostname github.com $endpoint
        if ($LASTEXITCODE -eq 0) { $pull = ($json -join "`n") | ConvertFrom-Json }
    }
    if (-not $pull) {
        $pull = Invoke-RestMethod -Uri "https://api.github.com/$endpoint" -Headers @{
            'User-Agent' = 'ArcaneQuant-commit-update'
        }
    }
    if (-not $pull.merged -or $pull.base.ref -cne $BaseBranch -or
        $pull.base.repo.full_name -ne $repository -or $pull.number -ne $PullRequest) {
        throw "Expected PR #$PullRequest to be merged into $repository/$BaseBranch."
    }
    $mergeCommit = $pull.merge_commit_sha
    if ($mergeCommit -notmatch '^[0-9a-f]{40}$') { throw 'GitHub returned no valid merge commit.' }

    # 3. Read the release from the merged history, even if the base has advanced.
    git fetch --no-tags $remoteUrl "refs/heads/$BaseBranch"
    if ($LASTEXITCODE -ne 0) { throw "Cannot fetch $BaseBranch from $Remote." }
    git merge-base --is-ancestor $mergeCommit FETCH_HEAD
    if ($LASTEXITCODE -ne 0) { throw "Cannot confirm $mergeCommit is on $BaseBranch." }

    $previousVersion = Get-ReleaseVersion "$mergeCommit^1"
    $version = Get-ReleaseVersion $mergeCommit
    if ([version]$version -le [version]$previousVersion) {
        throw "PR #$PullRequest did not increase the version from $previousVersion."
    }
    $tagRef = "refs/tags/$version"
    Write-Host "PR #$PullRequest released $previousVersion -> $version at $mergeCommit"

    # 4. Inspect existing tags before signing. A retry may find the local tag only.
    $localTag = git tag --list $version
    if ($LASTEXITCODE -ne 0) { throw "Cannot inspect local tag $version." }
    if ($localTag) {
        $localObject = git rev-parse --verify $tagRef
        if ($LASTEXITCODE -ne 0) { throw "Cannot resolve local tag $version." }
        Assert-ReleaseTag $localObject
    }
    $remoteObject = Get-RemoteTagObject
    if ($remoteObject) {
        git fetch --no-tags $remoteUrl $tagRef
        if ($LASTEXITCODE -ne 0) { throw "Cannot fetch published tag $version." }
        Assert-ReleaseTag $remoteObject
        if ($localTag -and $localObject -ne $remoteObject) {
            throw "Local and published tags have different signed objects for $version."
        }
        Write-Host "Verified $version is already published at $mergeCommit."
        return
    }

    # 5. Sign once, then publish only the verified object under the version name.
    if (-not $localTag) {
        Write-Host "Signing tag $version"
        git tag -s $version $mergeCommit -m "Version $version"
        if ($LASTEXITCODE -ne 0) { throw "Signing $version failed." }
        $localObject = git rev-parse --verify $tagRef
        if ($LASTEXITCODE -ne 0) { throw "Cannot resolve signed tag $version." }
        Assert-ReleaseTag $localObject
    }
    Write-Host "Publishing tag $version to $Remote"
    git push --no-follow-tags $remoteUrl "${localObject}:$tagRef"
    if ($LASTEXITCODE -ne 0) { throw "Push failed. Retry with the same PR number." }
    if ((Get-RemoteTagObject) -ne $localObject) { throw "Cannot confirm published tag $version." }
    Write-Host "Verified signed tag $version on $Remote at $mergeCommit."
} finally {
    Pop-Location
}
