import { declarations, relativePath } from './dsl';
import { completionItems, diagnosticLocation } from '../editor/dsl-editor';
import { dagPositions } from '../graph/pipeline-graph';
import { sourceDeclaration, type SourceOptions } from '../source/source-declaration';

describe('DSL editing', () => {
  it('uses real metadata for declarations, defaults, and completion', () => {
    const text = 'PIPELINE Demo\n-- SOURCE hidden FROM CSV "fake"\nPARAM floor DECIMAL(8, 2) DEFAULT -1.50\nSOURCE visible FROM CSV "input.csv" SCHEMA INFER';
    const parsed = declarations(text);
    expect(parsed.parameters).toEqual([{ name: 'floor', type: 'DECIMAL(8,2)', defaultValue: '-1.50' }]);
    expect([...parsed.datasets.keys()]).toEqual(['visible']);
    expect(completionItems(text, ['amount'], true)).toEqual(['$floor']);
    const all = completionItems(text, ['amount'], false);
    expect(all).toEqual(expect.arrayContaining(['JSON', 'LOOKUP', 'UPSERT', 'ROUND', 'amount', 'visible']));
    expect(all).not.toContain('PARQUET');
  });

  it('maps server line and column diagnostics safely', () => {
    expect(diagnosticLocation({ category: 'DSL_SYNTAX', message: 'Invalid', line: 2, column: 12 }, 4, () => 6))
      .toEqual({ lineNumber: 2, column: 6 });
    expect(diagnosticLocation({ category: 'INVALID_PARAMETER', message: 'Invalid' }, 4, () => 6)).toBeUndefined();
  });
});

describe('source declarations', () => {
  const form: SourceOptions = { name: 'orders', connector: 'CSV', mode: 'file', schema: 'explicit',
    location: '../datasets/Jan "25".csv', fields: 'id LONG\namount DECIMAL(12,2)', delimiter: ';',
    header: 'false', encoding: '', nulls: 'missing\nNULL', connection: '' };
  it('escapes paths and constructs real CSV options', () => {
    expect(relativePath('examples', 'datasets/orders.csv')).toBe('../datasets/orders.csv');
    expect(sourceDeclaration(form, [], [])).toBe('SOURCE orders FROM CSV "../datasets/Jan \\"25\\".csv" DELIMITER ";" HEADER FALSE NULL VALUES ("missing", "NULL")\nSCHEMA (id LONG, amount DECIMAL(12,2))');
  });
  it('rejects collisions and unsupported configuration', () => {
    expect(() => sourceDeclaration(form, ['orders'], [])).toThrow('already in use');
    expect(() => sourceDeclaration({ ...form, schema: 'infer' }, [], [])).toThrow('explicit schema');
    expect(() => sourceDeclaration({ ...form, mode: 'pattern', location: '**/*.csv' }, [], [])).toThrow('single-level');
    expect(() => sourceDeclaration({ ...form, connector: 'POSTGRESQL', mode: 'table', location: 'public.orders',
      connection: 'UNDECLARED' }, [], [])).toThrow('declared connection');
  });
});

it('lays out a compiled multi-input graph by dependencies instead of textual order', () => {
  const nodes = ['merge', 'left', 'right'].map(id => ({ id, label: id, operation: id, kind: 'TRANSFORM', columns: [] }));
  const layout = dagPositions({ pipeline: 'Demo', nodes, edges: [{ source: 'left', target: 'merge' }, { source: 'right', target: 'merge' }] });
  expect(layout.get('merge')!.x).toBeGreaterThan(layout.get('left')!.x);
  expect(layout.get('left')!.x).toBe(layout.get('right')!.x);
  expect(layout.get('left')!.y).not.toBe(layout.get('right')!.y);
});
