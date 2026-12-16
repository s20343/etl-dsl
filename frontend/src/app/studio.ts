import { Component, ElementRef, ViewChild, computed, effect, inject, input, signal } from '@angular/core';
import { FormsModule, NonNullableFormBuilder, ReactiveFormsModule } from '@angular/forms';
import { NgTemplateOutlet } from '@angular/common';
import { toSignal } from '@angular/core/rxjs-interop';
import { BackendId, cellText, Diagnostic, diagnosticsOf, Quality, StudioApi, WorkspaceFile } from './core/api';
import { relativePath } from './core/dsl';
import { Inspection, Workspace } from './core/workspace';
import { DslEditor } from './editor/dsl-editor';
import { PipelineGraph } from './graph/pipeline-graph';
import { SourceOptions, sourceDeclaration } from './source/source-declaration';

type Dialog = 'source' | 'parameters' | 'settings' | 'help' | 'replace';
type Section = 'Workspace' | 'Examples' | 'Data sources';
const SOURCE_DEFAULTS: SourceOptions = {
  name: '', connector: 'CSV', mode: 'file', location: '', schema: 'infer', fields: '',
  delimiter: '', header: 'default', encoding: '', nulls: '', connection: '',
};

@Component({
  selector: 'studio-icon',
  template: '<svg aria-hidden="true"><use [attr.href]="\'icons.svg#\' + name()"></use></svg>',
  styles: [':host{display:inline-flex;flex:none} svg{width:var(--icon,16px);height:var(--icon,16px);fill:none;stroke:currentColor;stroke-width:1.6;stroke-linecap:round;stroke-linejoin:round}'],
})
export class StudioIcon {
  readonly name = input.required<string>();
}

@Component({
  selector: 'etl-studio',
  imports: [FormsModule, ReactiveFormsModule, NgTemplateOutlet, StudioIcon, DslEditor, PipelineGraph],
  templateUrl: './studio.html',
})
export class Studio {
  readonly state = inject(Workspace);
  private readonly api = inject(StudioApi);
  readonly cellText = cellText;
  readonly sections: { name: Section; icon: string }[] = [
    { name: 'Workspace', icon: 'folder' }, { name: 'Examples', icon: 'book' }, { name: 'Data sources', icon: 'database' },
  ];
  readonly tabs: { name: Inspection; icon: string }[] = [
    { name: 'Preview', icon: 'table' }, { name: 'Schema', icon: 'layers' }, { name: 'Diagnostics', icon: 'alert' },
    { name: 'Execution', icon: 'activity' }, { name: 'Quality', icon: 'shield' },
  ];
  readonly section = signal<Section>('Workspace');
  readonly search = signal('');
  readonly sidebar = signal(true);
  readonly layout = signal<'both' | 'graph' | 'editor'>('both');
  readonly inspector = signal(true);
  readonly editorWidth = signal(54);
  readonly inspectorHeight = signal(33);
  readonly wrap = signal(false);
  readonly dialog = signal<Dialog | 'run' | null>(null);
  readonly cursor = signal({ line: 1, column: 1 });
  readonly notice = signal('');
  readonly epoch = signal(0);
  readonly datasets = computed(() => this.state.currentDatasets().filter(dataset => dataset.kind !== 'DESTINATION'));
  readonly currentDataset = computed(() => this.datasets().find(dataset => dataset.name === this.state.dataset()));
  readonly columns = computed(() => [...new Set(this.datasets().flatMap(dataset => dataset.columns.map(column => column.name)))]);
  readonly qualityDatasets = computed(() => this.datasets().filter(dataset => dataset.kind === 'QUALITY'));
  readonly node = computed(() => this.state.graph()?.value.nodes.find(node => node.id === this.state.selectedNode()));
  readonly ready = computed(() => this.state.canInspect());
  readonly compiled = computed(() => this.state.graph()?.revision === this.state.revision());
  readonly filename = computed(() => this.state.document().path.split('/').at(-1) || 'Untitled.etl');
  readonly fileGroups = computed(() => {
    const listing = this.section() === 'Examples' ? this.state.examples() : this.state.listing();
    const filter = this.search().trim().toLowerCase();
    const groups = new Map<string, WorkspaceFile[]>();
    if (this.section() !== 'Examples') groups.set('datasets', []);
    for (const file of listing.files) {
      if (this.section() === 'Data sources' && file.kind === 'etl' || !file.path.toLowerCase().includes(filter)) continue;
      const directory = file.path.includes('/') ? file.path.slice(0, file.path.lastIndexOf('/')) : 'Workspace root';
      groups.set(directory, [...(groups.get(directory) ?? []), file]);
    }
    return [...groups].map(([directory, files]) => ({ directory, files }));
  });
  readonly form = inject(NonNullableFormBuilder).group(SOURCE_DEFAULTS);
  private readonly changes = toSignal(this.form.valueChanges);
  readonly generated = computed(() => {
    this.changes();
    try {
      return { text: sourceDeclaration(this.form.getRawValue(), this.state.structure().datasets.keys(), this.state.structure().connections) };
    } catch (error) {
      return { error: error instanceof Error ? error.message : 'Check the source fields.' };
    }
  });
  @ViewChild(DslEditor) private editor?: DslEditor;
  @ViewChild(PipelineGraph) graph?: PipelineGraph;
  @ViewChild('modal', { static: true }) private modal!: ElementRef<HTMLDialogElement>;
  @ViewChild('fileMenu', { static: true }) private fileMenu!: ElementRef<HTMLElement>;
  private menuFile?: WorkspaceFile;
  private menuTrigger?: HTMLElement;
  private replacement?: () => void;
  private noticeTimer?: ReturnType<typeof setTimeout>;

  constructor() {
    effect(() => { if (this.state.confirmation()) this.openDialog('run'); });
    void this.state.connect(true);
  }

  connect() { void this.state.connect(true); }
  async uploadDatasets(input: HTMLInputElement) {
    const files = Array.from(input.files ?? []);
    input.value = '';
    if (await this.state.uploadDatasets(files)) this.search.set('');
  }

  openFileMenu(event: Event, file: WorkspaceFile) {
    event.preventDefault();
    const menu = this.fileMenu.nativeElement;
    this.menuFile = file;
    this.menuTrigger = event.currentTarget as HTMLElement;
    const trigger = this.menuTrigger.getBoundingClientRect();
    const pointer = event instanceof MouseEvent && event.button === 2;
    menu.showPopover();
    menu.style.left = `${Math.max(4, Math.min(pointer ? event.clientX : trigger.left, window.innerWidth - menu.offsetWidth - 4))}px`;
    menu.style.top = `${Math.max(4, Math.min(pointer ? event.clientY : trigger.bottom, window.innerHeight - menu.offsetHeight - 4))}px`;
    menu.querySelector('button')?.focus();
  }

  fileMenuKey(event: KeyboardEvent) {
    if (event.key === 'Escape') {
      event.preventDefault();
      this.closeFileMenu();
      return;
    }
    if (!['ArrowDown', 'ArrowUp', 'Home', 'End'].includes(event.key)) return;
    event.preventDefault();
    const items = Array.from(this.fileMenu.nativeElement.querySelectorAll('button'));
    const index = items.indexOf(document.activeElement as HTMLButtonElement);
    const next = event.key === 'Home' ? 0 : event.key === 'End' ? items.length - 1
      : (index + (event.key === 'ArrowDown' ? 1 : -1) + items.length) % items.length;
    items[next]?.focus();
  }

  private closeFileMenu() {
    this.fileMenu.nativeElement.hidePopover();
    this.menuTrigger?.focus({ preventScroll: true });
  }

  async fileAction(action: 'show' | 'copy' | 'download') {
    const file = this.menuFile;
    if (!file) return;
    this.closeFileMenu();
    try {
      if (action === 'download') {
        const link = document.createElement('a');
        link.href = this.api.downloadFileUrl(file.path);
        link.download = this.fileName(file.path);
        link.click();
      } else if (action === 'copy') {
        await this.copy((await this.api.absoluteFilePath(file.path)).path);
      } else {
        await this.api.showInExplorer(file.path);
        this.message('Opening the containing folder');
      }
    } catch (error) {
      this.message(diagnosticsOf(error)[0].message);
    }
  }
  switchBackend(value: string) { this.state.setBackend(value ? value as BackendId : undefined); }
  limitChanged(value: string) { this.state.limit.set(value === '' ? 0 : Number(value)); }
  fileName(path: string) { return path.split('/').at(-1) || path; }
  backendName(backend?: BackendId) { return backend === 'spark' ? 'Apache Spark' : backend === 'hop' ? 'Apache Hop' : 'No backend'; }
  category(status: string) {
    return status === 'PUBLISHED' || status === 'COMMITTED' || status === 'SUCCESS' ? 'good'
      : status === 'FAILED' ? 'bad' : 'neutral';
  }
  elapsed(ms: number) { return ms < 1000 ? `${ms} ms` : `${(ms / 1000).toFixed(2)} s`; }
  pairs(counts: Record<string, string>) { return Object.entries(counts); }
  qualityPairs(counts: Record<string, Quality>) { return Object.entries(counts); }
  parameterMode(name: string) {
    const values = this.state.parameters();
    return !Object.hasOwn(values, name) ? 'default' : values[name] === null ? 'null' : 'value';
  }

  openFile(file: WorkspaceFile) {
    this.replaceIfAllowed(() => {
      this.epoch.update(value => value + 1);
      this.showInspector('Schema');
      void this.state.open(file.path, true);
    });
  }

  newPipeline() {
    this.replaceIfAllowed(() => {
      this.epoch.update(value => value + 1);
      this.state.replace('Untitled.etl', '.', 'PIPELINE NewPipeline\n\n');
      this.layout.set('both');
    });
  }

  private replaceIfAllowed(action: () => void) {
    if (!this.state.dirty()) return action();
    this.replacement = action;
    this.openDialog('replace');
  }

  discard() {
    const action = this.replacement;
    this.dismiss();
    action?.();
  }

  openDialog(name: Dialog | 'run') {
    this.dialog.set(name);
    if (this.modal && !this.modal.nativeElement.open) this.modal.nativeElement.showModal();
  }

  dismiss() {
    this.dialog.set(null);
    this.state.confirmation.set(undefined);
    this.replacement = undefined;
    if (this.modal.nativeElement.open) this.modal.nativeElement.close();
  }

  confirmRun() {
    if (this.dialog() !== 'run') return;
    void this.state.execute();
    this.dismiss();
    this.inspector.set(true);
  }

  startSource(file?: WorkspaceFile) {
    this.form.reset({ ...SOURCE_DEFAULTS,
      connector: file?.kind === 'json' ? 'JSON' : 'CSV',
      name: file ? this.fileName(file.path).replace(/\.[^.]+$/, '').replace(/[^A-Za-z0-9_]/g, '_') : '',
      location: file ? relativePath(this.state.document().base, file.path) : '',
    });
    this.openDialog('source');
  }

  connectorChanged() {
    const connector = this.form.controls.connector.value;
    this.form.patchValue({ mode: connector === 'POSTGRESQL' ? 'table' : 'file', location: '', connection: '' });
  }

  pickSource(path: string) {
    if (!path) return;
    this.form.patchValue({ mode: 'file', location: relativePath(this.state.document().base, path) });
  }

  insertSource() {
    const declaration = this.generated().text;
    const source = this.state.document().source;
    if (!declaration || !this.state.structure().pipeline) return;
    const offset = this.state.structure().insertion;
    const before = source.slice(0, offset);
    const after = source.slice(offset);
    this.state.edit(before.trimEnd() + '\n\n' + declaration + '\n\n' + after.trimStart());
    this.dismiss();
    this.layout.set('both');
  }

  async copy(text: string) {
    try {
      await navigator.clipboard.writeText(text);
      this.message('Copied to clipboard');
    } catch { this.message('Clipboard is unavailable in this browser'); }
  }

  download() {
    const url = URL.createObjectURL(new Blob([this.state.document().source], { type: 'text/plain;charset=utf-8' }));
    const link = document.createElement('a');
    link.href = url;
    link.download = this.filename();
    link.click();
    setTimeout(() => URL.revokeObjectURL(url), 1000);
    this.message('Pipeline downloaded');
  }

  private message(value: string) {
    this.notice.set(value);
    clearTimeout(this.noticeTimer);
    this.noticeTimer = setTimeout(() => this.notice.set(''), 3500);
  }

  showInspector(tab: Inspection) { this.inspector.set(true); this.state.tab.set(tab); }
  preview(quality = false) { this.inspector.set(true); void this.state.showPreview(quality); }
  schema() { this.inspector.set(true); void this.state.inspectSchema(); }

  navigate(issue: Diagnostic) {
    if (!issue.line) return;
    if (this.layout() === 'graph') this.layout.set('both');
    setTimeout(() => this.editor?.navigate(issue.line!, issue.column ?? 1));
  }

  locateNode() {
    const node = this.node();
    const offset = node ? this.state.structure().datasets.get(node.label) : undefined;
    if (offset === undefined) return;
    if (this.layout() === 'graph') this.layout.set('both');
    setTimeout(() => this.editor?.navigateOffset(offset));
  }

  openNodeSchema() {
    if (this.node()?.label) this.state.dataset.set(this.node()!.label);
    this.schema();
  }

  resize(event: PointerEvent, axis: 'horizontal' | 'vertical') {
    event.preventDefault();
    const handle = event.currentTarget as HTMLElement;
    const bounds = handle.parentElement!.getBoundingClientRect();
    handle.setPointerCapture(event.pointerId);
    const move = (pointer: PointerEvent) => {
      if (axis === 'horizontal') this.editorWidth.set(Math.max(28, Math.min(72, (pointer.clientX - bounds.left) * 100 / bounds.width)));
      else this.inspectorHeight.set(Math.max(22, Math.min(64, (bounds.bottom - pointer.clientY) * 100 / bounds.height)));
    };
    handle.addEventListener('pointermove', move);
    handle.addEventListener('lostpointercapture', () => handle.removeEventListener('pointermove', move), { once: true });
  }

  resizeKey(event: KeyboardEvent, axis: 'horizontal' | 'vertical') {
    if (axis === 'horizontal' && ['ArrowLeft', 'ArrowRight'].includes(event.key)) {
      event.preventDefault();
      this.editorWidth.update(value => Math.max(28, Math.min(72, value + (event.key === 'ArrowRight' ? 3 : -3))));
    } else if (axis === 'vertical' && ['ArrowUp', 'ArrowDown'].includes(event.key)) {
      event.preventDefault();
      this.inspectorHeight.update(value => Math.max(22, Math.min(64, value + (event.key === 'ArrowUp' ? 3 : -3))));
    }
  }
}

