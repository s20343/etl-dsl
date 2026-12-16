import { HttpErrorResponse } from '@angular/common/http';
import { computed, inject, Injectable, signal } from '@angular/core';
import { Backend, BackendId, Diagnostic, diagnosticsOf, Execution, Graph, Listing, Parameters,
  PipelineRequest, Preview, Schema, StudioApi, WorkspaceFile } from './api';
import { declarations } from './dsl';

export type Inspection = 'Preview' | 'Schema' | 'Diagnostics' | 'Execution' | 'Quality';
interface Versioned<T> { revision: number; value: T }
interface Document { path: string; base: string; source: string; original: string }
export interface Submission { revision: number; request: PipelineRequest; graph: Graph }
export interface RunResult { submitted: Submission; execution?: Execution; unknown?: boolean; diagnostics: Diagnostic[] }

@Injectable({ providedIn: 'root' })
export class Workspace {
  private readonly api = inject(StudioApi);
  readonly connection = signal<'checking' | 'online' | 'offline'>('checking');
  readonly backends = signal<Backend[]>([]);
  readonly listing = signal<Listing>({ files: [], truncated: false });
  readonly uploadMessages = signal<{ text: string; error: boolean }[]>([]);
  readonly examples = signal<Listing>({ files: [], truncated: false });
  readonly document = signal<Document>({ path: '', base: '.', source: '', original: '' });
  readonly dirty = computed(() => this.document().source !== this.document().original);
  readonly structure = computed(() => declarations(this.document().source));
  readonly backend = signal<BackendId | undefined>(undefined);
  readonly parameters = signal<Parameters>({});
  readonly revision = signal(0);
  readonly busy = signal<string | null>(null);
  readonly diagnostics = signal<Diagnostic[]>([]);
  readonly validation = signal<'unchecked' | 'valid' | 'invalid' | 'stale'>('unchecked');
  readonly graph = signal<Versioned<Graph> | undefined>(undefined);
  readonly schema = signal<Versioned<Schema> | undefined>(undefined);
  readonly preview = signal<(Versioned<Preview> & { limit: number }) | undefined>(undefined);
  readonly qualityPreview = signal<(Versioned<Preview> & { limit: number }) | undefined>(undefined);
  readonly run = signal<RunResult | undefined>(undefined);
  readonly confirmation = signal<Submission | undefined>(undefined);
  readonly tab = signal<Inspection>('Schema');
  readonly selectedNode = signal<string | undefined>(undefined);
  readonly dataset = signal('');
  readonly qualityDataset = signal('');
  readonly limit = signal(10);
  readonly currentDatasets = computed(() => this.schema()?.revision === this.revision()
    ? this.schema()?.value.datasets ?? [] : []);
  readonly availableBackend = computed(() => this.backends().find(backend => backend.id === this.backend() && backend.available));

  async uploadDatasets(files: readonly File[]) {
    if (!files.length || this.busy() || this.connection() !== 'online') return false;
    this.busy.set('Uploading datasets');
    this.uploadMessages.set([]);
    const uploaded: WorkspaceFile[] = [];
    try {
      for (const file of files) {
        try {
          uploaded.push(await this.api.uploadDataset(file));
          this.uploadMessages.update(messages => [...messages, { text: `Uploaded ${file.name}.`, error: false }]);
        } catch (error) {
          const reason = diagnosticsOf(error)[0].message;
          this.uploadMessages.update(messages => [...messages, { text: `${file.name}: ${reason}`, error: true }]);
        }
      }
      if (uploaded.length) {
        let listing = this.listing();
        try {
          listing = await this.api.files();
        } catch {
          this.uploadMessages.update(messages => [...messages, {
            text: 'Uploaded files are available. Refresh the workspace to see other changes.', error: true,
          }]);
        }
        const filesByPath = new Map(listing.files.map(file => [file.path, file]));
        for (const file of uploaded) filesByPath.set(file.path, file);
        const files = [...filesByPath.values()].sort((a, b) => a.path.localeCompare(b.path));
        this.listing.set({ ...listing, files });
      }
      return uploaded.length > 0;
    } finally {
      this.busy.set(null);
    }
  }

  async connect(initial = false) {
    if (this.busy() || this.confirmation()) return;
    this.connection.set('checking');
    let defaultExample = '';
    await this.perform('Connecting', async () => {
      try {
        const [health, backends, listing, examples] = await Promise.all([
          this.api.health(), this.api.backends(), this.api.files(), this.api.examples()
        ]);
        if (health.status !== 'UP') throw new Error('API unavailable');
        this.connection.set('online');
        this.backends.set(backends);
        const selected = backends.find(backend => backend.id === this.backend() && backend.available)
          ?? backends.find(backend => backend.available);
        if (selected?.id !== this.backend()) this.setBackend(selected?.id);
        this.listing.set(listing);
        this.examples.set(examples);
        if (initial && !this.document().path && !this.dirty()) {
          defaultExample = examples.files.find(file => file.path === 'examples/revenue.etl')?.path ?? '';
        }
      } catch (error) {
        this.connection.set('offline');
        throw error;
      }
    });
    if (defaultExample && !this.document().path && !this.dirty()) await this.open(defaultExample, true);
  }

  async open(path: string, inspect = false) {
    await this.perform('Opening pipeline', async () => {
      const current = this.revision();
      const example = await this.api.example(path);
      if (current !== this.revision()) return;
      this.replace(example.path, example.baseDirectory || '.', example.source);
      if (inspect) await this.compileViews(this.snapshot());
    });
  }

  replace(path: string, base: string, source: string) {
    this.document.set({ path, base, source, original: source });
    this.parameters.set({});
    this.graph.set(undefined);
    this.schema.set(undefined);
    this.preview.set(undefined);
    this.qualityPreview.set(undefined);
    this.validation.set('unchecked');
    this.dataset.set('');
    this.qualityDataset.set('');
    this.invalidate();
  }

  edit(source: string) {
    if (source === this.document().source) return;
    this.document.update(document => ({ ...document, source }));
    this.invalidate();
  }

  setBase(base: string) {
    const directory = base.trim() || '.';
    if (directory === this.document().base) return;
    this.document.update(document => ({ ...document, base: directory }));
    this.invalidate();
  }

  setBackend(backend?: BackendId) {
    if (backend === this.backend()) return;
    this.backend.set(backend);
    this.invalidate();
  }

  setParameter(name: string, mode: 'default' | 'value' | 'null', value = '') {
    const parameters = { ...this.parameters() };
    if (mode === 'default') delete parameters[name];
    else parameters[name] = mode === 'null' ? null : value;
    this.parameters.set(parameters);
    this.invalidate();
  }

  private invalidate() {
    this.revision.update(value => value + 1);
    this.diagnostics.set([]);
    if (this.validation() !== 'unchecked') this.validation.set('stale');
    this.selectedNode.set(undefined);
  }

  snapshot() {
    const { source, base } = this.document();
    const parameters = Object.fromEntries(this.structure().parameters
      .filter(parameter => Object.hasOwn(this.parameters(), parameter.name))
      .map(parameter => [parameter.name, this.parameters()[parameter.name]]));
    const request: PipelineRequest = { source, baseDirectory: base, parameters };
    if (this.backend()) request.backend = this.backend();
    return { request, revision: this.revision() };
  }

  private current(snapshot: { revision: number }) { return snapshot.revision === this.revision(); }

  async validate() {
    if (!this.canInspect()) return;
    const snapshot = this.snapshot();
    await this.perform('Validating', async () => {
      try {
        const result = await this.api.validate(snapshot.request);
        if (!this.current(snapshot)) return;
        this.validation.set(result.valid ? 'valid' : 'invalid');
        this.diagnostics.set(result.diagnostics);
        if (result.valid) await this.compileViews(snapshot);
        else this.tab.set('Diagnostics');
      } catch (error) {
        if (this.current(snapshot)) {
          this.validation.set('invalid');
          this.graph.set(undefined);
          this.schema.set(undefined);
        }
        throw error;
      }
    }, snapshot.revision);
  }

  async inspectGraph() {
    if (!this.canInspect()) return;
    const snapshot = this.snapshot();
    await this.perform('Compiling graph', () => this.compileViews(snapshot), snapshot.revision);
  }

  async inspectSchema() {
    this.tab.set('Schema');
    if (!this.canInspect()) return;
    const snapshot = this.snapshot();
    await this.perform('Inspecting schema', () => this.loadSchema(snapshot), snapshot.revision);
  }

  private async compileViews(snapshot: ReturnType<Workspace['snapshot']>) {
    try {
      const graph = await this.api.graph(snapshot.request);
      if (!this.current(snapshot)) return;
      this.graph.set({ revision: snapshot.revision, value: graph });
      await this.loadSchema(snapshot);
    } catch (error) {
      if (this.current(snapshot)) this.graph.set(undefined);
      throw error;
    }
  }

  private async loadSchema(snapshot: ReturnType<Workspace['snapshot']>) {
    const schema = await this.api.schema(snapshot.request);
    if (!this.current(snapshot)) return;
    this.schema.set({ revision: snapshot.revision, value: schema });
    if (!schema.datasets.some(item => item.name === this.dataset())) {
      this.dataset.set(schema.datasets.filter(item => item.kind !== 'QUALITY').at(-1)?.name ?? schema.datasets[0]?.name ?? '');
    }
    const quality = schema.datasets.filter(item => item.kind === 'QUALITY');
    if (!quality.some(item => item.name === this.qualityDataset())) this.qualityDataset.set(quality[0]?.name ?? '');
  }

  async showPreview(quality = false) {
    this.tab.set(quality ? 'Quality' : 'Preview');
    if (!this.canInspect() || !this.availableBackend()?.preview) return;
    const snapshot = this.snapshot();
    const limit = this.limit();
    if (!Number.isInteger(limit) || limit < 1 || limit > 100) {
      this.diagnostics.set([{ category: 'INVALID_LIMIT', message: 'Enter a whole number from 1 to 100.' }]);
      return;
    }
    await this.perform(quality ? 'Reading quality data' : 'Previewing dataset', async () => {
      if (this.schema()?.revision !== snapshot.revision) await this.loadSchema(snapshot);
      if (!this.current(snapshot)) return;
      const selected = quality ? this.qualityDataset() : this.dataset();
      if (!selected) return;
      const result = await this.api.preview(snapshot.request, selected, limit);
      if (this.current(snapshot)) {
        (quality ? this.qualityPreview : this.preview).set({ revision: snapshot.revision, value: result, limit });
        this.diagnostics.set(result.diagnostics);
      }
    }, snapshot.revision);
  }

  selectNode(id: string) {
    const graph = this.graph();
    if (!graph || graph.revision !== this.revision()) return;
    this.selectedNode.set(id);
    const node = graph.value.nodes.find(item => item.id === id);
    const dataset = this.currentDatasets().find(item => item.name === node?.label);
    if (dataset) this.dataset.set(dataset.name);
  }

  async prepareRun() {
    if (!this.canInspect() || !this.availableBackend()?.execute) return;
    const snapshot = this.snapshot();
    await this.perform('Checking destinations', async () => {
      const cached = this.graph();
      const graph = cached?.revision === snapshot.revision ? cached.value : await this.api.graph(snapshot.request);
      if (!this.current(snapshot)) return;
      this.graph.set({ revision: snapshot.revision, value: graph });
      this.confirmation.set({ ...snapshot, graph });
    }, snapshot.revision);
  }

  async execute() {
    const submitted = this.confirmation();
    if (!submitted || !this.current(submitted) || this.busy()) return;
    this.confirmation.set(undefined);
    this.run.set({ submitted, diagnostics: [] });
    this.tab.set('Execution');
    await this.perform('Running pipeline', async () => {
      try {
        const execution = await this.api.execute(submitted.request);
        this.run.set({ submitted, execution, diagnostics: execution.diagnostics });
      } catch (error) {
        const body = error instanceof HttpErrorResponse ? error.error : undefined;
        const execution = Array.isArray(body?.destinations) && typeof body?.status === 'string' ? body as Execution : undefined;
        const diagnostics = diagnosticsOf(error);
        const unknown = !execution && (!(error instanceof HttpErrorResponse) || error.status === 0 || error.status === 500
          || error.status === 502 || error.status === 504);
        this.run.set({ submitted, execution, unknown, diagnostics });
        if (diagnostics.some(issue => issue.category === 'API_DISCONNECTED')) this.connection.set('offline');
      }
      if (this.current(submitted)) this.diagnostics.set(this.run()?.diagnostics ?? []);
      if (this.connection() === 'online') {
        try { this.listing.set(await this.api.files()); } catch { /* The execution result stays available. */ }
      }
    }, submitted.revision);
  }

  canInspect() {
    return this.connection() === 'online' && !this.busy() && !this.confirmation() && !!this.document().source.trim();
  }

  private async perform(label: string, action: () => Promise<void>, revision?: number) {
    if (this.busy() || this.confirmation()) return;
    this.busy.set(label);
    try {
      await action();
    } catch (error) {
      const diagnostics = diagnosticsOf(error);
      if (diagnostics.some(issue => issue.category === 'API_DISCONNECTED')) this.connection.set('offline');
      if (revision === undefined || revision === this.revision()) {
        this.diagnostics.set(diagnostics);
        this.tab.set('Diagnostics');
      }
    } finally {
      this.busy.set(null);
    }
  }
}
