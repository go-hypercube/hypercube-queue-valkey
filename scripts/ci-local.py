#!/usr/bin/env python3
"""Compile or test Go workflow jobs using isolated CI checkout revisions."""
import argparse
import itertools
import json
import os
from pathlib import Path
import re
import shlex
import shutil
import subprocess
import tarfile
import tempfile
import io

import yaml


def run(args, cwd, env=None, capture=False):
    """Run a bounded command, preserving its failure and diagnostic output."""
    return subprocess.run(args, cwd=cwd, env=env, check=True, timeout=600,
                          stdout=subprocess.PIPE if capture else None,
                          text=capture).stdout


def inside(root, relative):
    """Reject workflow paths escaping the isolated workspace."""
    path = (root / relative).resolve()
    if not path.is_relative_to(root.resolve()):
        raise ValueError(f'path escapes workspace: {relative}')
    return path


def expand(value, matrix):
    """Expand supported matrix substitutions and reject unresolved expressions."""
    value = str(value)
    for key, replacement in matrix.items():
        value = re.sub(r'\$\{\{\s*matrix\.' + re.escape(key) + r'\s*\}\}', str(replacement), value)
    if '${{' in value:
        raise ValueError(f'unsupported workflow expression: {value}')
    return value


def snapshot(source, destination):
    """Copy tracked and nonignored worktree files without touching the source."""
    destination.mkdir(parents=True, exist_ok=True)
    files = run(['git', 'ls-files', '-z', '--cached', '--others', '--exclude-standard'], source, capture=True)
    for name in set(files.split('\0')) - {''}:
        original = source / name
        if not original.exists():
            continue
        target = inside(destination, name)
        target.parent.mkdir(parents=True, exist_ok=True)
        if original.is_symlink():
            raise ValueError(f'unsupported snapshot symlink: {original}')
        shutil.copy2(original, target)


class Checkouts:
    """Resolve each companion revision once and reuse Git objects between jobs."""
    def __init__(self, workspace, cache):
        self.workspace, self.cache, self.resolved = workspace, cache, {}

    def copy(self, repository, ref, destination):
        """Archive a resolved commit, using local objects only as a download cache."""
        if not re.fullmatch(r'go-hypercube/[a-zA-Z0-9_-]+', repository):
            raise ValueError(f'unsupported repository: {repository}')
        remote = f'https://github.com/{repository}.git'
        key = (repository, ref)
        if key not in self.resolved:
            revision = ref
            if not re.fullmatch(r'[0-9a-f]{40}', ref):
                query = ref or 'HEAD'
                result = run(['git', 'ls-remote', '--exit-code', remote, query], self.workspace, capture=True)
                matches = result.splitlines()
                if len(matches) != 1:
                    raise ValueError(f'ambiguous remote ref: {repository} {query}')
                revision = matches[0].split()[0]
            local = self.workspace / repository.split('/')[1]
            found = subprocess.run(['git', 'cat-file', '-e', revision + '^{commit}'], cwd=local if local.exists() else self.workspace,
                                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode == 0
            if found:
                source = local
            else:
                source = self.cache / repository.split('/')[1]
                if not source.exists():
                    source.mkdir(parents=True)
                    run(['git', 'init', '--bare', '--quiet'], source)
                run(['git', 'fetch', '--quiet', '--depth=1', remote, revision], source)
            self.resolved[key] = (source, revision)
        source, revision = self.resolved[key]
        destination.mkdir(parents=True, exist_ok=True)
        data = subprocess.check_output(['git', 'archive', revision], cwd=source, timeout=120)
        with tarfile.open(fileobj=io.BytesIO(data)) as archive:
            archive.extractall(destination, filter='data')
        return revision


def check_job(repo, workflow, job, matrix, root, checkouts, full):
    """Recreate checkout layout and execute declared Go setup and test commands."""
    manifest = {}
    for step in job.get('steps', []):
        if step.get('uses', '').startswith('actions/checkout@'):
            settings = step.get('with', {})
            destination = inside(root, expand(settings.get('path', '.'), matrix))
            companion = settings.get('repository')
            if companion:
                revision = checkouts.copy(expand(companion, matrix), expand(settings.get('ref', ''), matrix), destination)
            else:
                snapshot(repo, destination)
                revision = run(['git', 'rev-parse', 'HEAD'], repo, capture=True).strip() + '+worktree'
            manifest[str(destination.relative_to(root))] = revision
    (root / 'revisions.json').write_text(json.dumps(manifest, indent=2) + '\n')
    print(json.dumps(manifest, indent=2), flush=True)
    default = job.get('defaults', workflow.get('defaults', {})).get('run', {}).get('working-directory', '.')
    env = os.environ.copy()
    env.update({'GOWORK': 'off', 'GOFLAGS': ''})
    for step in job.get('steps', []):
        lines = step.get('run', '').splitlines()
        commands = [shlex.split(expand(line.strip(), matrix)) for line in lines
                    if line.strip().startswith(('go mod ', 'go test ', 'make test'))]
        if not commands:
            continue
        directory = inside(root, expand(step.get('working-directory', default), matrix))
        step_env = env.copy()
        for level in (workflow, job, step):
            step_env.update({key: expand(value, matrix) for key, value in level.get('env', {}).items()})
        expanded = []
        for command in commands:
            if command == ['make', 'test']:
                recipes = run(['make', '--no-print-directory', '-n', 'test'], directory, env=step_env, capture=True)
                for recipe in recipes.splitlines():
                    tokens = shlex.split(recipe)
                    if tokens[:2] == ['go', 'test']:
                        expanded.append(tokens)
                    elif tokens and tokens[0] != 'echo':
                        raise ValueError(f'unsupported make test recipe: {recipe}')
                if not expanded:
                    raise ValueError('make test contains no supported Go test command')
            else:
                expanded.append(command)
        for command in expanded:
            if any(token in command for token in ('&&', ';', '|')):
                raise ValueError('unsupported compound Go command')
            if command[:2] == ['go', 'test'] and not full:
                # Last -run overrides selected tests; all packages/test files still compile.
                command += ['-run=^$']
            print(f'{directory.relative_to(root)}: {shlex.join(command)}', flush=True)
            run(command, directory, env=step_env)


def main():
    """Select one repository or every workspace repository and report all failures."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--repo', type=Path, default=Path.cwd())
    parser.add_argument('--all', action='store_true', help='check every sibling Git repository')
    parser.add_argument('--job', help='select one job ID')
    parser.add_argument('--full', action='store_true', help='execute tests; requires local CI services')
    parser.add_argument('--workflow', type=Path, help='override workflow for regression checks')
    args = parser.parse_args()
    repo = args.repo.resolve()
    workspace = repo.parent
    repos = sorted(p for p in workspace.iterdir() if (p / '.git').exists() and (p / 'go.mod').exists()) if args.all else [repo]
    output = Path(tempfile.mkdtemp(prefix='hypercube-ci-'))
    print(f'Logs and isolated checkouts: {output}', flush=True)
    checkouts = Checkouts(workspace, output / 'objects')
    failed, passed, missing = [], [], []
    for source in repos:
        workflows = [args.workflow] if args.workflow else sorted((source / '.github/workflows').glob('*.y*ml'))
        count = 0
        for path in workflows:
            workflow = yaml.safe_load(path.read_text())
            for name, job in workflow.get('jobs', {}).items():
                if args.job and name != args.job:
                    continue
                if not any('go test ' in s.get('run', '') or s.get('run', '').strip() == 'make test' for s in job.get('steps', [])):
                    continue
                matrix = job.get('strategy', {}).get('matrix', {})
                if 'include' in matrix or 'exclude' in matrix:
                    raise ValueError('matrix include/exclude is not supported')
                variants = itertools.product(*matrix.values()) if matrix else [()]
                for values in variants:
                    label = f'{source.name}/{path.stem}/{name}' + (f'-{values}' if values else '')
                    count += 1
                    root = output / f'job-{len(passed)+len(failed)}'
                    root.mkdir()
                    try:
                        with (root / 'commands.log').open('w') as log:
                            # Keep subprocess output in a per-job log; Python summaries stay visible.
                            saved_out, saved_err = os.dup(1), os.dup(2)
                            try:
                                print(f'Checking {label}', flush=True)
                                os.dup2(log.fileno(), 1); os.dup2(log.fileno(), 2)
                                check_job(source, workflow, job, dict(zip(matrix, values)), root, checkouts, args.full)
                            finally:
                                os.dup2(saved_out, 1); os.dup2(saved_err, 2)
                                os.close(saved_out); os.close(saved_err)
                        passed.append(label)
                        print(f'PASS {label}', flush=True)
                    except (subprocess.SubprocessError, OSError, ValueError) as exc:
                        failed.append(label)
                        print(f'FAIL {label}: {exc}\n  {root}/commands.log', flush=True)
        if not count:
            missing.append(source.name)
    (output / 'summary.json').write_text(json.dumps({'passed': passed, 'failed': failed, 'missing': missing}, indent=2) + '\n')
    print(f'Passed: {len(passed)}; failed: {len(failed)}; no matching Go jobs: {missing}', flush=True)
    if missing or failed:
        raise SystemExit(1)


if __name__ == '__main__':
    main()
