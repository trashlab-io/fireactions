import { existsSync, readdirSync, readFileSync } from 'node:fs';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';

// Fails when a workflow job can run on a runner outside the approved list (.github/runner-labels.json).
//
// Why: the trashlab-io org uses the GitHub IP allow list. GitHub then rejects the GITHUB_TOKEN and
// GitHub App tokens of a job whose runner is not on a listed IP, so a job on a GitHub-hosted runner
// (ubuntu-latest, windows-latest, macos-*), on Namespace or on any runner with a changing IP fails.
// The approved labels are the fixed-egress pools: Fireactions hosts (fire-*) and the AWS runners
// behind NAT Elastic IPs (aws-*). See trashlab .github/scripts/runner-label-guard.md.
//
// Every value that a `runs-on` can resolve to must be approved, in every branch of an expression:
//
//   runs-on: fire-1x2
//   runs-on: ${{ vars.CI_CONTROL_BACKEND == 'fireactions' && 'fire-1x2' || 'aws-ci-control' }}
//   runs-on: ${{ inputs.backend == 'aws' && 'aws-e2e' || inputs.runner_label }}
//     (a reusable workflow: the input's default and the value each local caller passes are checked)
//   runs-on: [self-hosted, windows, x64, aws-windows]
//
// A repository variable, a job output or a matrix value may choose between approved labels, but may
// not be the label itself: a variable change must never move a job to an unapproved runner.
//
// The file is self-contained (Node built-ins only) so other repositories can copy it with its test.
// It reads a small YAML subset by indentation; it is not a full YAML parser.

const workflowDir = '.github/workflows';
const configFile = '.github/runner-labels.json';
const yamlFile = /\.ya?ml$/;
// Generic labels every self-hosted runner has; they never pick a pool on their own.
const genericLabels = new Set(['self-hosted', 'linux', 'windows', 'macos', 'x64', 'arm64', 'X64', 'ARM64']);

/** Approved label patterns from the config; `*` matches any run of label characters. */
export function loadConfig(root) {
  const path = join(root, configFile);
  if (!existsSync(path)) throw new Error(`${configFile} is missing`);
  const config = JSON.parse(readFileSync(path, 'utf8'));
  if (!Array.isArray(config.labels) || config.labels.length === 0) throw new Error(`${configFile}: "labels" must list the approved runner labels`);
  return config.labels;
}

export function approvedLabel(label, patterns) {
  return patterns.some((pattern) => new RegExp(`^${pattern.replace(/[.+?^${}()|[\]\\]/g, '\\$&').replaceAll('*', '[\\w.-]*')}$`).test(label));
}

// ---- Expression analysis -------------------------------------------------------------------
// The possible results of a GitHub expression. Each value is one of:
//   { kind: 'label', value }        a string literal
//   { kind: 'labels', value: [] }   fromJSON('[...]') of a literal array
//   { kind: 'input', name }         inputs.<name>
//   { kind: 'falsy' }               false, '', null, a comparison result: the job fails, no runner
//   { kind: 'unknown', text }       any other context value (vars, needs, matrix, env, a function)

function tokenize(text) {
  const tokens = [];
  let i = 0;
  while (i < text.length) {
    const c = text[i];
    if (/\s/.test(c)) { i++; continue; }
    if (c === "'") {
      let value = '';
      i++;
      while (i < text.length) {
        if (text[i] === "'" && text[i + 1] === "'") { value += "'"; i += 2; continue; }
        if (text[i] === "'") break;
        value += text[i++];
      }
      if (text[i] !== "'") throw new Error('unterminated string');
      i++;
      tokens.push({ type: 'string', value });
      continue;
    }
    const two = text.slice(i, i + 2);
    if (['&&', '||', '==', '!=', '<=', '>='].includes(two)) { tokens.push({ type: 'op', value: two }); i += 2; continue; }
    if ('!(),<>[]'.includes(c)) { tokens.push({ type: 'op', value: c }); i++; continue; }
    const word = text.slice(i).match(/^[\w.*-]+/);
    if (!word) throw new Error(`unexpected character ${c}`);
    tokens.push({ type: 'word', value: word[0] });
    i += word[0].length;
  }
  return tokens;
}

function parseExpression(text) {
  const tokens = tokenize(text);
  let pos = 0;
  const peek = () => tokens[pos];
  const take = (value) => {
    const token = tokens[pos];
    if (!token || (value !== undefined && token.value !== value)) throw new Error(`expected ${value ?? 'a value'}`);
    pos++;
    return token;
  };
  const binary = (next, ops, kind) => () => {
    let left = next();
    while (peek()?.type === 'op' && ops.includes(peek().value)) {
      const op = take().value;
      left = { kind, op, left, right: next() };
    }
    return left;
  };
  const primary = () => {
    const token = take();
    if (token.type === 'string') return { kind: 'string', value: token.value };
    if (token.type === 'op' && token.value === '(') { const inner = or(); take(')'); return inner; }
    if (token.type === 'op' && token.value === '!') return { kind: 'not', operand: primary() };
    if (token.type !== 'word') throw new Error(`unexpected ${token.value}`);
    if (peek()?.value === '(') {
      take('(');
      const args = [];
      while (peek()?.value !== ')') { args.push(or()); if (peek()?.value === ',') take(','); }
      take(')');
      return { kind: 'call', name: token.value, args };
    }
    if (/^(true|false|null|\d[\d.]*)$/.test(token.value)) return { kind: 'constant', value: token.value };
    return { kind: 'path', value: token.value };
  };
  const compare = binary(primary, ['==', '!=', '<', '>', '<=', '>='], 'compare');
  const and = binary(compare, ['&&'], 'logic');
  const or = binary(and, ['||'], 'logic');
  const tree = or();
  if (pos !== tokens.length) throw new Error(`unexpected ${tokens[pos].value}`);
  return tree;
}

const falsy = { kind: 'falsy' };
const isFalsy = (value) => value.kind === 'falsy' || (value.kind === 'label' && value.value === '');

function results(node) {
  switch (node.kind) {
    case 'string': return [node.value === '' ? falsy : { kind: 'label', value: node.value }];
    case 'constant': return [node.value === 'true' ? { kind: 'unknown', text: 'true' } : falsy];
    case 'compare': case 'not': return [falsy, { kind: 'unknown', text: 'true' }];
    case 'path': {
      const input = node.value.match(/^inputs\.([\w-]+)$/);
      if (input) return [{ kind: 'input', name: input[1] }];
      return [{ kind: 'unknown', text: node.value }];
    }
    case 'call': {
      if (node.name === 'fromJSON' && node.args.length === 1 && node.args[0].kind === 'string') {
        const value = JSON.parse(node.args[0].value);
        if (typeof value === 'string') return [value === '' ? falsy : { kind: 'label', value }];
        if (Array.isArray(value) && value.every((v) => typeof v === 'string')) return [{ kind: 'labels', value }];
      }
      return [{ kind: 'unknown', text: `${node.name}(...)` }];
    }
    case 'logic': {
      const left = results(node.left);
      const right = results(node.right);
      // a || b: a when a is truthy, else b. a && b: a when a is falsy, else b.
      // A value that is only a condition (falsy branch) never reaches the runner as a label.
      const truthyLeft = left.filter((v) => !isFalsy(v));
      const falsyLeft = left.some((v) => v.kind !== 'label' && v.kind !== 'labels') || left.some(isFalsy) ? [falsy] : [];
      if (node.op === '||') return [...truthyLeft, ...right];
      return [...falsyLeft, ...right];
    }
    default: throw new Error(`unsupported ${node.kind}`);
  }
}

/** The possible runner values of one `runs-on` value (raw YAML text or a parsed label list). */
export function runnerValues(value) {
  if (Array.isArray(value)) return [{ kind: 'labels', value }];
  const text = value.trim();
  const expression = text.match(/^\$\{\{([\s\S]*)\}\}$/);
  if (expression) return results(parseExpression(expression[1]));
  if (text.includes('${{')) return [{ kind: 'unknown', text }];
  const label = unquote(text);
  return [label === '' ? falsy : { kind: 'label', value: label }];
}

function checkLabelSet(labels, patterns) {
  const specific = labels.filter((label) => !genericLabels.has(label));
  if (specific.length === 0) return `[${labels.join(', ')}] names no runner pool`;
  const bad = specific.filter((label) => !approvedLabel(label, patterns));
  return bad.length ? `${bad.join(', ')} ${bad.length > 1 ? 'are' : 'is'} not an approved runner label` : null;
}

/** Problems with one runs-on value; inputs it reads are returned for the caller check. */
export function checkRunsOn(value, patterns) {
  let values;
  try {
    values = runnerValues(value);
  } catch (error) {
    return { problems: [`cannot be read (${error.message})`], inputs: [] };
  }
  const problems = [];
  const inputs = [];
  for (const result of values) {
    if (result.kind === 'falsy') continue;
    if (result.kind === 'input') { inputs.push(result.name); continue; }
    if (result.kind === 'unknown') { problems.push(`can resolve to ${result.text}, which is not a fixed label`); continue; }
    const problem = result.kind === 'labels' ? checkLabelSet(result.value, patterns)
      : approvedLabel(result.value, patterns) ? null : `${result.value} is not an approved runner label`;
    if (problem) problems.push(problem);
  }
  return { problems: [...new Set(problems)], inputs };
}

// ---- Minimal workflow reader ---------------------------------------------------------------

const unquote = (value) => value.replace(/^(['"])(.*)\1$/, '$2');
const stripComment = (value) => value.replace(/\s+#.*$/, '').trim();

/**
 * Reads the parts of a workflow this guard needs: each job's runs-on (with line), uses and with
 * values, and the defaults of workflow_call inputs. Block scalars (run: |) and steps are skipped.
 */
export function readWorkflow(text) {
  const lines = text.split(/\r?\n/);
  const jobs = new Map();
  const inputDefaults = new Map();
  let triggers = [];
  const stack = []; // { indent, key }
  for (let i = 0; i < lines.length; i++) {
    const line = lines[i];
    if (!line.trim() || /^\s*#/.test(line)) continue;
    const indent = line.search(/\S/);
    const match = line.match(/^(\s*)(?:(-)\s+)?(["']?)([\w.-]+)\3\s*:(?:\s+(.*))?$/);
    while (stack.length && stack[stack.length - 1].indent >= indent) stack.pop();
    if (!match || match[2]) {
      // A sequence item or a plain scalar line: skip it and anything nested under it.
      continue;
    }
    const key = match[4];
    const raw = stripComment(match[5] ?? '');
    const path = [...stack.map((s) => s.key), key];
    // A block scalar: skip its body.
    if (/^[|>][+-]?\d*$/.test(raw)) {
      while (i + 1 < lines.length && (!lines[i + 1].trim() || lines[i + 1].search(/\S/) > indent)) i++;
      continue;
    }
    if (path.length === 1 && (key === 'on' || key === 'true') ) {
      triggers = raw ? raw.replace(/[[\]]/g, '').split(',').map((t) => t.trim()).filter(Boolean) : [];
    }
    if (path.length === 2 && (path[0] === 'on' || path[0] === 'true')) triggers.push(key);
    if (path.length === 5 && (path[0] === 'on' || path[0] === 'true') && path[1] === 'workflow_call' && path[2] === 'inputs' && key === 'default') {
      inputDefaults.set(path[3], { value: unquote(raw), line: i + 1 });
    }
    if (path[0] === 'jobs' && path.length >= 2) {
      const id = path[1];
      if (!jobs.has(id)) jobs.set(id, { with: new Map() });
      const job = jobs.get(id);
      if (path.length === 3 && key === 'runs-on') {
        if (raw) {
          job.runsOn = { value: /^\[.*\]$/.test(raw) ? raw.slice(1, -1).split(',').map((l) => unquote(l.trim())).filter(Boolean) : raw, line: i + 1 };
        } else {
          // Block list, or a group/labels mapping.
          const labels = [];
          let group = false;
          for (let j = i + 1; j < lines.length && (!lines[j].trim() || lines[j].search(/\S/) > indent); j++) {
            const item = stripComment(lines[j].trim());
            if (!item) continue;
            const listItem = item.match(/^-\s+(.+)$/);
            if (listItem) labels.push(unquote(listItem[1]));
            else if (/^group\s*:/.test(item)) group = true;
            else if (/^labels\s*:\s*(.+)$/.test(item)) {
              const inline = item.replace(/^labels\s*:\s*/, '');
              labels.push(...(/^\[.*\]$/.test(inline) ? inline.slice(1, -1).split(',') : [inline]).map((l) => unquote(l.trim())).filter(Boolean));
            }
          }
          job.runsOn = { value: labels, line: i + 1, group };
        }
      }
      if (path.length === 3 && key === 'uses') job.uses = unquote(raw);
      if (path.length === 4 && path[2] === 'with') job.with.set(key, { value: unquote(raw), line: i + 1 });
    }
    stack.push({ indent, key });
  }
  return { jobs, inputDefaults, triggers };
}

// ---- Repository check ----------------------------------------------------------------------

export function run(root = process.cwd()) {
  const patterns = loadConfig(root);
  const dir = join(root, workflowDir);
  const files = existsSync(dir) ? readdirSync(dir).filter((name) => yamlFile.test(name)).sort() : [];
  const workflows = new Map(files.map((name) => [name, readWorkflow(readFileSync(join(dir, name), 'utf8'))]));
  const errors = [];
  const report = (file, line, message) => errors.push(`${workflowDir}/${file}:${line}: ${message}`);
  // Inputs that a reusable workflow uses as a runner label: file -> Set(input).
  const runnerInputs = new Map();

  for (const [file, workflow] of workflows) {
    for (const [id, job] of workflow.jobs) {
      if (job.uses) continue;
      if (!job.runsOn) { report(file, 1, `job ${id} has no runs-on`); continue; }
      if (job.runsOn.group) report(file, job.runsOn.line, `job ${id}: runs-on group: is not allowed; name an approved label`);
      const { problems, inputs } = checkRunsOn(job.runsOn.value, patterns);
      for (const problem of problems) report(file, job.runsOn.line, `job ${id}: runs-on ${problem}`);
      if (inputs.length) {
        if (!(workflow.triggers.length === 1 && workflow.triggers[0] === 'workflow_call')) {
          report(file, job.runsOn.line, `job ${id}: runs-on reads inputs.${inputs.join(', inputs.')}, but only a reusable (workflow_call only) workflow may`);
        }
        if (!runnerInputs.has(file)) runnerInputs.set(file, new Set());
        for (const input of inputs) runnerInputs.get(file).add(input);
      }
    }
  }

  for (const [file, inputs] of runnerInputs) {
    const workflow = workflows.get(file);
    for (const input of inputs) {
      const fallback = workflow.inputDefaults.get(input);
      if (fallback) {
        for (const problem of checkRunsOn(fallback.value, patterns).problems) report(file, fallback.line, `input ${input} default ${problem}`);
      }
    }
    for (const [caller, callerWorkflow] of workflows) {
      for (const [id, job] of callerWorkflow.jobs) {
        if (job.uses?.replace(/^\.\//, '') !== `${workflowDir}/${file}`) continue;
        for (const input of inputs) {
          const passed = job.with.get(input);
          if (!passed) continue;
          const { problems, inputs: nested } = checkRunsOn(passed.value, patterns);
          for (const problem of problems) report(caller, passed.line, `job ${id}: ${input} for ${file} ${problem}`);
          if (nested.length) report(caller, passed.line, `job ${id}: ${input} for ${file} passes inputs.${nested.join(', inputs.')} on; pass a label`);
        }
      }
    }
  }
  return { files: files.length, errors };
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  try {
    const { files, errors } = run();
    if (!files) throw new Error(`Runner label guard found no workflows under ${workflowDir}.`);
    if (errors.length) {
      throw new Error(`Runner label guard failed:\n${errors.join('\n')}\n\nThe org's GitHub IP allow list blocks jobs on runners without a fixed IP. Use a label from ${configFile} (fire-* Fireactions hosts or aws-* runners).`);
    }
    console.log(`Runner label guard passed (${files} workflows).`);
  } catch (error) {
    console.error(error.message);
    process.exit(1);
  }
}
