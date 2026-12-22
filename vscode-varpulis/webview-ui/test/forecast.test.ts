// What the editor does with the operators that the engine refuses at load
// (E090), `.forecast()` first: read, shown, removed, written. `npm test`.
import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createElement } from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import VplPreview from '../src/components/VplPreview';
import { FlowNode } from '../src/types/flow';
import { readFlowFile } from '../src/utils/flowFile';
import { generateVpl } from '../src/utils/vplGenerator';
import { parseVpl } from '../src/utils/vplParser';

const STEPS = 'Login as l\n    -> Transfer as t\n    .within(5m)';
const position = { x: 0, y: 0 };

const sequence = (forecast: unknown) => ({
  id: 'pattern-0', type: 'pattern', position,
  data: {
    label: 'Fraud', patternType: 'SEQ', within: '5m', forecast,
    events: [{ eventType: 'Login', alias: 'l' }, { eventType: 'Transfer', alias: 't' }],
  },
});
const stream = (...operations: object[]) => ({
  id: 'stream-1', type: 'stream', position, data: { label: 'Plain', operations },
});
const source = { id: 'source-0', type: 'source', position, data: { label: 'Plain', eventType: 'Login' } };

/** The program of a flow file that holds these nodes, each linked to the next. */
function exported(...nodes: { id: string }[]): string {
  const edges = nodes.slice(1).map((node, i) => ({ id: `edge-${i}`, source: nodes[i].id, target: node.id }));
  const flow = readFlowFile(JSON.stringify({ nodes, edges }));
  return generateVpl(flow.nodes!, flow.edges!);
}

/** The panel of a node, as it opens on a click. */
function panel(node: object): string {
  const selectedNode = node as FlowNode;
  return renderToStaticMarkup(createElement(VplPreview, { code: '', selectedNode, onUpdateNode: () => {} }));
}

test('a forecast saved argument by argument is written as its text', () => {
  const text = '.forecast(mode: "fast", confidence: 0.7, horizon: 2m, warmup: 500, max_depth: 5)';
  const saved = { confidence: '0.7', horizon: '2m', warmup: '500', maxDepth: '5', mode: 'fast' };
  assert.equal(exported(sequence(saved)), `stream Fraud = ${STEPS}\n    ${text}`);
  assert.equal(exported(source, sequence(saved)), `stream Plain = ${STEPS}\n    ${text}\n    .emit()`);

  const operation = {
    type: 'forecast', forecastConfidence: '0.7', forecastHorizon: '2m', forecastWarmup: '500',
    forecastMaxDepth: '5', forecastMode: 'fast',
  };
  assert.equal(exported(source, stream(operation)), `stream Plain = Login\n    ${text}\n    .emit()`);
});

test('a forecast emptied, or saved with no argument, is not written', () => {
  for (const saved of ['', {}, { confidence: '', horizon: '' }, null, undefined]) {
    assert.equal(exported(sequence(saved), sequence(saved)), `stream Fraud = ${STEPS}\n\nstream Fraud = ${STEPS}`);
    assert.equal(exported(source, sequence(saved)), `stream Plain = ${STEPS}\n    .emit()`);
  }
  for (const saved of [{}, { forecastConfidence: '' }]) {
    const operations = [{ type: 'forecast', ...saved }, { type: 'where', condition: 'n > 1' }];
    assert.equal(exported(source, stream(...operations)), 'stream Plain = Login\n    .where(n > 1)\n    .emit()');
  }
});

test('the forecast of a sequence is kept as the program writes it, and shown until it is emptied', () => {
  for (const text of ['.forecast()', '.forecast(confidence: max(0.5, 0.7), horizon: 2m)', '.forecast(mode: "a)b")']) {
    const { nodes, edges } = parseVpl(`stream Fraud = ${STEPS}\n    ${text}\n    .emit(n: 1)`);
    assert.ok(generateVpl(nodes, edges).endsWith(`\n    ${text}`));
    // The same from the flow file this editor saves.
    assert.ok(generateVpl(readFlowFile(JSON.stringify({ nodes })).nodes!, []).endsWith(`\n    ${text}`));
    assert.match(panel(nodes[0]), /Forecast \(refused at load/);
    assert.doesNotMatch(panel({ ...nodes[0], data: { ...nodes[0].data, forecast: '' } }), /forecast/i);
  }
});

test('an operation that the list does not offer is shown under its own name', () => {
  for (const type of ['forecast', 'trend_aggregate', 'limit', 'order_by', 'distinct', 'merge', 'where', 'select']) {
    const selected = panel(stream({ type })).match(/<option[^>]*selected[^>]*>[^<]*/g);
    assert.deepEqual(selected, [`<option value="${type}" selected="">${type}`]);
  }
  assert.doesNotMatch(panel(stream({ type: 'where' })), /forecast|trend_aggregate|limit|order_by|distinct|merge/);
});
