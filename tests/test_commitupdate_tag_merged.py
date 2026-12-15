"""Run post-merge tagging against a bare remote with a disposable SSH signing key."""

import json
import os
from pathlib import Path
import shutil
import subprocess

import pytest


SCRIPT = Path(__file__).resolve().parents[1] / "commitupdate_tag_merged.ps1"
SHELL = shutil.which("powershell") or shutil.which("pwsh")


@pytest.mark.skipif(not all((SHELL, shutil.which("git"), shutil.which("ssh-keygen"))),
                    reason="PowerShell, Git and ssh-keygen are required")
def test_signed_tag_after_base_advances(tmp_path):
    repo = tmp_path / "work"
    repo.mkdir()
    remote = tmp_path / "publish.git"
    env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
    env.update(GIT_CONFIG_GLOBAL=str(tmp_path / "gitconfig"), GIT_CONFIG_NOSYSTEM="1")

    def git(*args):
        return subprocess.check_output(["git", *args], cwd=repo, env=env, text=True).strip()

    git("init", "-b", "master")
    git("init", "--bare", str(remote))
    git("config", "user.name", "Release test")
    git("config", "user.email", "test@example.invalid")
    key = tmp_path / "signer"
    subprocess.run(["ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-f", str(key)], check=True)
    signers = tmp_path / "allowed_signers"
    signers.write_text("test@example.invalid " + key.with_suffix(".pub").read_text())
    git("config", "gpg.format", "ssh")
    git("config", "user.signingkey", key.as_posix())
    git("config", "gpg.ssh.allowedSignersFile", signers.as_posix())
    url = "https://github.com/example/release-test"
    git("remote", "add", "origin", str(remote))
    # Route the script's validated GitHub URL to the disposable repository.
    git("config", f"url.{remote.as_posix()}.insteadOf", url)
    def commit_version(version):
        (repo / ".bumpversion.cfg").write_text(f"[bumpversion]\ncurrent_version = {version}\n")
        git("add", ".bumpversion.cfg")
        git("commit", "-m", version)

    commit_version("1.0.0")
    git("switch", "-c", "release")
    commit_version("1.0.1")
    git("switch", "master")
    git("merge", "--no-ff", "release", "-m", "Merge PR 42")
    merged = git("rev-parse", "HEAD")
    git("commit", "--allow-empty", "-m", "Later documentation PR")
    tip = git("rev-parse", "HEAD")
    git("push", "origin", "master")
    shutil.copyfile(SCRIPT, repo / SCRIPT.name)
    runner = tmp_path / "run.ps1"
    runner.write_text("""
function gh { $global:LASTEXITCODE = 0; $env:PR_METADATA }
function git {
    if ($args[0] -eq 'remote') {
        $global:LASTEXITCODE = 0
        return 'https://github.com/example/release-test'
    }
    & $env:TEST_GIT @args
    $global:LASTEXITCODE = $LASTEXITCODE
}
& .\\commitupdate_tag_merged.ps1 -PullRequest 42
""")
    pr = dict(number=42, merged=True, merge_commit_sha=merged,
              base=dict(ref="master", repo=dict(full_name="example/release-test")))

    def run(**changes):
        return subprocess.run(
            [SHELL, "-NoProfile", "-NonInteractive", "-File", str(runner)], cwd=repo,
            env=env | {"TEST_GIT": shutil.which("git"), "PR_METADATA": json.dumps(pr | changes)},
            capture_output=True, text=True, timeout=45,
        )

    assert run(merged=False).returncode != 0
    assert run(merge_commit_sha=tip).returncode != 0
    assert not git("tag", "--list")
    result = run()
    assert result.returncode == 0, result.stderr
    ref = "refs/tags/1.0.1"
    signed = git("rev-parse", ref)
    assert git("--git-dir", str(remote), "rev-parse", ref) == signed
    assert git("rev-parse", ref + "^{commit}") == merged
    assert git("--git-dir", str(remote), "rev-parse", "master") == tip
    assert "already published" in run().stdout
    git("--git-dir", str(remote), "update-ref", "-d", ref)
    assert run().returncode == 0
    assert git("--git-dir", str(remote), "rev-parse", ref) == signed
    git("tag", "-d", "1.0.1")
    assert "already published" in run().stdout
    git("--git-dir", str(remote), "update-ref", ref, tip)
    assert run().returncode != 0
    assert git("--git-dir", str(remote), "rev-parse", ref) == tip
