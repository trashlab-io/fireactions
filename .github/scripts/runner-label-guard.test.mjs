import assert from 'node:assert/strict';
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { approvedLabel, checkRunsOn, readWorkflow, run } from './runner-label-guard.mjs';

const patterns = ['fire-*', 'aws-*'];
const problems = (value) => checkRunsOn(value, patterns).problems;

test('approves only the configured label patterns', () => {
  for (const label of ['fire-1x2', 'fire-10x24', 'aws-ci-control', 'aws-windows']) assert.ok(approvedLabel(label, patterns), label);
  for (const label of ['ubuntu-latest', 'ubuntu-slim', 'windows-latest', 'macos-15', 'namespace-profile-build', 'firex', 'my-fire-1x2']) {
    assert.ok(!approvedLabel(label, patterns), label);
  }
});

test('accepts literal labels and expressions whose every branch is approved', () => {
  for (const value of [
    'fire-1x2',
    "'aws-ci-control'",
    "${{ vars.CI_CONTROL_BACKEND == 'fireactions' && 'fire-1x2' || 'aws-ci-control' }}",
    "${{ github.ref == 'refs/heads/main' && github.event_name != 'pull_request' && (!vars.X || vars.X == 'aws') && 'aws-internal-apps' || (needs.scope.outputs.fire_overflow == 'aws' && 'aws-e2e' || 'fire-6x6') }}",
    "${{ vars.W == 'true' && fromJSON('[\"self-hosted\",\"windows\",\"x64\",\"aws-windows\"]') || 'fire-1x1' }}",
    ['self-hosted', 'windows', 'x64', 'aws-windows'],
  ]) assert.deepEqual(problems(value), [], JSON.stringify(value));
});

test('rejects GitHub-hosted, Namespace and generic-only labels', () => {
  assert.match(problems('ubuntu-latest')[0], /ubuntu-latest is not an approved/);
  assert.match(problems('namespace-profile-build')[0], /not an approved/);
  assert.match(problems(['self-hosted', 'macos-15'])[0], /macos-15/);
  assert.match(problems(['self-hosted', 'linux'])[0], /names no runner pool/);
});

test('rejects a hosted label in any branch, including a kill switch', () => {
  assert.match(problems("${{ vars.CI_CONTROL_BACKEND == 'github' && 'ubuntu-latest' || 'fire-1x2' }}")[0], /ubuntu-latest/);
  assert.match(problems("${{ (vars.A == 'github' || vars.A == 'aws') && 'ubuntu-slim' || 'fire-1x2' }}")[0], /ubuntu-slim/);
});

test('rejects a label that a variable, output or matrix value supplies', () => {
  for (const value of ['${{ vars.RUNNER }}', "${{ vars.RUNNER || 'fire-1x2' }}", '${{ matrix.os }}', '${{ needs.scope.outputs.runner }}', 'fire-${{ matrix.size }}']) {
    assert.match(problems(value)[0], /not a fixed label/, value);
  }
});

test('returns the inputs a reusable workflow reads, for the caller check', () => {
  assert.deepEqual(checkRunsOn("${{ inputs.backend == 'aws' && (inputs.aws_runner_label || 'aws-e2e') || inputs.runner_label }}", patterns),
    { problems: [], inputs: ['aws_runner_label', 'runner_label'] });
});

test('reads runs-on, uses, with and input defaults; skips block scalars', () => {
  const workflow = readWorkflow(`on:
  workflow_call:
    inputs:
      runner_label:
        type: string
        default: fire-6x4
jobs:
  build:
    runs-on: \${{ inputs.runner_label }} # comment
    steps:
      - run: |
          runs-on: ubuntu-latest
  list:
    runs-on:
      - self-hosted
      - aws-windows
  call:
    uses: ./.github/workflows/x.yml
    with:
      runner_label: fire-2x8
`);
  assert.deepEqual(workflow.triggers, ['workflow_call']);
  assert.equal(workflow.inputDefaults.get('runner_label').value, 'fire-6x4');
  assert.equal(workflow.jobs.get('build').runsOn.value, '${{ inputs.runner_label }}');
  assert.deepEqual(workflow.jobs.get('list').runsOn.value, ['self-hosted', 'aws-windows']);
  assert.equal(workflow.jobs.get('call').uses, './.github/workflows/x.yml');
  assert.equal(workflow.jobs.get('call').with.get('runner_label').value, 'fire-2x8');
  assert.equal(workflow.jobs.size, 3);
});

test('checks a reusable workflow input default and the value each caller passes', () => {
  const root = mkdtempSync(join(tmpdir(), 'runner-label-guard-'));
  try {
    mkdirSync(join(root, '.github/workflows'), { recursive: true });
    writeFileSync(join(root, '.github/runner-labels.json'), JSON.stringify({ labels: patterns }));
    writeFileSync(join(root, '.github/workflows/reusable.yml'), `on:
  workflow_call:
    inputs:
      runner_label:
        type: string
        default: windows-latest
jobs:
  job:
    runs-on: \${{ inputs.runner_label }}
`);
    writeFileSync(join(root, '.github/workflows/caller.yml'), `on: push
jobs:
  good:
    uses: ./.github/workflows/reusable.yml
    with:
      runner_label: fire-2x8
  bad:
    uses: ./.github/workflows/reusable.yml
    with:
      runner_label: ubuntu-latest
  direct:
    runs-on: \${{ inputs.runner_label }}
`);
    const { errors } = run(root);
    assert.equal(errors.length, 3, errors.join('\n'));
    assert.match(errors.join('\n'), /reusable\.yml:6: input runner_label default windows-latest/);
    assert.match(errors.join('\n'), /caller\.yml:10: job bad: runner_label for reusable\.yml ubuntu-latest/);
    assert.match(errors.join('\n'), /caller\.yml:12: job direct: .* only a reusable/);
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('this repository passes', () => {
  const { files, errors } = run(new URL('../..', import.meta.url).pathname);
  assert.ok(files > 0);
  assert.deepEqual(errors, []);
});
