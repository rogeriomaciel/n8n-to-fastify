import { expect, test } from 'bun:test';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';

test('Code reads exported parameters across skipped and executed branches', async () => {
  const dir = mkdtempSync(path.join(tmpdir(), 'n2f-code-params-'));
  try {
    const input = path.join(dir, 'fixture.json');
    const output = path.join(dir, 'service');
    const assignments = [
      { name: 'label', type: 'string', value: 'fixture label' },
      { name: 'color', type: 'string', value: '={{ $json.color }}' },
    ];
    const target = (node: string) => [{ node, type: 'main', index: 0 }];
    writeFileSync(input, JSON.stringify({
      nodes: [
        { name: 'Decision', type: 'n8n-nodes-base.if', typeVersion: 2.2, parameters: {
          conditions: { conditions: [{
            leftValue: '={{ $json.execute }}', operator: { type: 'boolean', operation: 'true' },
          }] },
        } },
        { name: 'Configuration', type: 'n8n-nodes-base.set', typeVersion: 3.4,
          parameters: { includeOtherFields: true, assignments: { assignments } } },
        { name: 'Read', type: 'n8n-nodes-base.code', typeVersion: 2, parameters: {
          jsCode: `const settings = $('Configuration').params;
            const assignments = settings.assignments.assignments.map(field => ({ ...field }));
            settings.assignments.assignments[0].value = 'changed in this invocation';
            const nodeName = $json.target;
            return [{ json: {
              executed: $(nodeName).isExecuted,
              assignments,
              shared: $(nodeName).params === settings,
            } }];`,
        } },
      ],
      connections: {
        Decision: { main: [target('Configuration'), target('Read')] },
        Configuration: { main: [target('Read')] },
      },
    }));
    const compiled = Bun.spawnSync([
      process.execPath, path.resolve('bin/cli.ts'), 'compile', input, '--strict', '--out', output,
    ]);
    expect(compiled.exitCode).toBe(0);
    const { workflow_fixture } = await import(path.join(output, 'workflows', 'fixture.ts'));
    // Both invocations use the same compiled module. The second sees the original settings.
    for (const execute of [false, true]) {
      const { items } = await workflow_fixture([{ json: { execute, target: 'Configuration', color: 'blue' } }]);
      expect(items).toEqual([{ json: { executed: execute, assignments, shared: true } }]);
    }
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});
