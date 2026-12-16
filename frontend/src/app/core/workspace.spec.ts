import { provideHttpClient, HttpErrorResponse } from '@angular/common/http';
import { HttpTestingController, provideHttpClientTesting } from '@angular/common/http/testing';
import { TestBed } from '@angular/core/testing';
import { cellText, Execution, Graph, StudioApi } from './api';
import { Workspace } from './workspace';

const graph: Graph = { pipeline: 'Report', nodes: [{ id: 'output', label: 'Output from rows', kind: 'DESTINATION',
  operation: 'CSV output', columns: [] }], edges: [] };
const source = 'PIPELINE Report\nPARAM marker STRING DEFAULT "test"\nSOURCE rows FROM CSV "sample.csv" SCHEMA (id LONG)\nOUTPUT rows TO CSV "out.csv"';

describe('REST requests', () => {
  it('uses the same workspace path for all file menu actions', async () => {
    TestBed.configureTestingModule({ providers: [provideHttpClient(), provideHttpClientTesting()] });
    const api = TestBed.inject(StudioApi);
    const http = TestBed.inject(HttpTestingController);
    const path = 'output/Revenue & costs.csv';
    const absolute = api.absoluteFilePath(path);
    const request = http.expectOne({ method: 'GET', url: '/api/workspace/absolute-path?path=output/Revenue%20%26%20costs.csv' });
    request.flush({ path: 'C:\\workspace\\output\\Revenue & costs.csv' });
    expect(await absolute).toEqual({ path: 'C:\\workspace\\output\\Revenue & costs.csv' });
    const show = api.showInExplorer(path);
    const post = http.expectOne({ method: 'POST', url: '/api/workspace/show-in-explorer' });
    expect(post.request.body).toEqual({ path });
    post.flush(null, { status: 204, statusText: 'No Content' });
    await show;
    expect(api.downloadFileUrl(path)).toBe('/api/workspace/download?path=output%2FRevenue%20%26%20costs.csv');
    http.verify();
  });

  it('uses the documented URLs, encodes paths and keeps nullable parameter values', async () => {
    TestBed.configureTestingModule({ providers: [provideHttpClient(), provideHttpClientTesting()] });
    const api = TestBed.inject(StudioApi);
    const http = TestBed.inject(HttpTestingController);
    const load = api.example('examples/a b.etl');
    const get = http.expectOne({ method: 'GET', url: '/api/examples/source?path=examples/a%20b.etl' });
    get.flush({ path: 'examples/a b.etl', baseDirectory: 'examples', source });
    expect((await load).baseDirectory).toBe('examples');
    const preview = api.preview({ source, baseDirectory: 'examples', parameters: { marker: null }, backend: 'hop' }, 'rows', 5);
    const post = http.expectOne({ method: 'POST', url: '/api/preview' });
    expect(post.request.body).toEqual({ source, baseDirectory: 'examples', parameters: { marker: null }, backend: 'hop', dataset: 'rows', limit: 5 });
    post.flush({ dataset: 'rows', rows: [['9007199254740993']] });
    expect((await preview).rows[0][0]).toBe('9007199254740993');
    http.verify();
  });

  it('sends the original file bytes with the filename as an encoded parameter', async () => {
    TestBed.configureTestingModule({ providers: [provideHttpClient(), provideHttpClientTesting()] });
    const api = TestBed.inject(StudioApi);
    const http = TestBed.inject(HttpTestingController);
    const file = new File(['id\n7\n'], 'orders & refunds.csv', { type: 'text/csv' });
    const upload = api.uploadDataset(file);
    const post = http.expectOne({ method: 'POST', url: '/api/workspace/datasets?filename=orders%20%26%20refunds.csv' });
    expect(post.request.body).toBe(file);
    expect(post.request.headers.get('Content-Type')).toBe('application/octet-stream');
    post.flush({ path: 'datasets/orders & refunds.csv', kind: 'csv' });
    expect((await upload).kind).toBe('csv');
    http.verify();
  });
});

describe('workspace state', () => {
  function setUp() {
    const api = { graph: vi.fn().mockResolvedValue(graph), execute: vi.fn(), files: vi.fn().mockResolvedValue({ files: [], truncated: false }),
      uploadDataset: vi.fn(),
      validate: vi.fn(), example: vi.fn().mockResolvedValue({ path: 'examples/report.etl', baseDirectory: 'examples', source }) };
    TestBed.configureTestingModule({ providers: [{ provide: StudioApi, useValue: api }] });
    const state = TestBed.inject(Workspace);
    state.connection.set('online');
    state.backends.set([{ id: 'hop', available: true, execute: true, preview: true, validate: true, nativeExport: true }]);
    state.setBackend('hop');
    state.replace('examples/report.etl', 'examples', source);
    return { state, api };
  }

  it('refreshes the shared file listing and reports individual upload failures', async () => {
    const { state, api } = setUp();
    const uploaded = { path: 'datasets/new.json', kind: 'json' };
    api.uploadDataset.mockResolvedValueOnce(uploaded).mockRejectedValueOnce(new HttpErrorResponse({
      status: 409, error: { diagnostics: [{ category: 'DATASET_EXISTS', message: 'A dataset with this filename already exists.' }] },
    }));
    const existing = { path: 'datasets/old.csv', kind: 'csv' };
    api.files.mockResolvedValue({ files: [existing], truncated: true });

    expect(await state.uploadDatasets([new File(['[]'], 'new.json'), new File(['id\n'], 'old.csv')])).toBe(true);
    expect(api.files).toHaveBeenCalledOnce();
    expect(state.listing().files).toEqual([uploaded, existing]);
    expect(state.uploadMessages()).toEqual([
      { error: false, text: 'Uploaded new.json.' },
      { error: true, text: 'old.csv: A dataset with this filename already exists.' },
    ]);
    expect(state.busy()).toBeNull();
  });

  it('preserves the base directory and distinguishes defaults, empty strings and null', async () => {
    const { state, api } = setUp();
    await state.open('examples/report.etl');
    expect(api.example).toHaveBeenCalledWith('examples/report.etl');
    expect(state.dirty()).toBe(false);
    state.setParameter('marker', 'value', '');
    expect(state.snapshot().request.parameters).toEqual({ marker: '' });
    state.setParameter('marker', 'null');
    expect(state.snapshot().request.parameters).toEqual({ marker: null });
    state.setParameter('marker', 'default');
    expect(state.snapshot().request.parameters).toEqual({});
    expect(state.snapshot().request.baseDirectory).toBe('examples');
  });

  it('discards obsolete validation responses after an edit', async () => {
    const { state, api } = setUp();
    let resolveValidation!: (value: { valid: boolean; diagnostics: [] }) => void;
    api.validate.mockReturnValue(new Promise(resolve => { resolveValidation = resolve; }));
    const pending = state.validate();
    state.edit(source.replace('Report', 'Updated'));
    resolveValidation({ valid: true, diagnostics: [] });
    await pending;
    expect(state.validation()).not.toBe('valid');
    expect(api.graph).not.toHaveBeenCalled();
  });

  it('requires confirmation, suppresses duplicate runs, and retains partial outcomes', async () => {
    const { state, api } = setUp();
    await state.prepareRun();
    expect(api.execute).not.toHaveBeenCalled();
    expect(state.confirmation()?.graph).toEqual(graph);
    const failure: Execution = { pipeline: 'Report', backend: 'hop', status: 'FAILED', durationMs: 200,
      quality: {}, stages: {}, sources: {}, diagnostics: [{ category: 'DESTINATION_FAILURE', message: 'Rejected' }],
      destinations: [
        { dataset: 'rows', connector: 'CSV', location: 'out.csv', status: 'PUBLISHED', mode: null, stagedRecords: '1' },
        { dataset: 'rows', connector: 'POSTGRESQL', location: 'public.guard', status: 'FAILED', mode: 'OVERWRITE', stagedRecords: '1' },
      ] };
    api.execute.mockRejectedValue(new HttpErrorResponse({ status: 422, error: failure }));
    await Promise.all([state.execute(), state.execute()]);
    expect(api.execute).toHaveBeenCalledTimes(1);
    expect(state.run()?.execution?.destinations.map(destination => destination.status)).toEqual(['PUBLISHED', 'FAILED']);
    expect(state.run()?.unknown).toBe(false);
  });

  it('reports an unknown outcome and disconnects without retrying execution', async () => {
    const { state, api } = setUp();
    await state.prepareRun();
    api.execute.mockRejectedValue(new HttpErrorResponse({ status: 0 }));
    await state.execute();
    expect(state.run()?.unknown).toBe(true);
    expect(state.connection()).toBe('offline');
    expect(api.execute).toHaveBeenCalledTimes(1);
  });
});

it('preserves exact numbers and distinguishes missing, null, empty and whitespace', () => {
  expect(['9007199254740993', '1.000000', undefined, null, '', '  '].map(cellText))
    .toEqual(['9007199254740993', '1.000000', 'Unavailable', 'NULL', '""', '"  "']);
});
