import { AfterViewInit, Component, DestroyRef, ElementRef, OnDestroy, ViewChild, effect, inject, input, output, signal } from '@angular/core';
import type * as Monaco from 'monaco-editor/esm/vs/editor/editor.api.js';
import { Diagnostic } from '../core/api';
import { declarations, FUNCTIONS, KEYWORDS, TYPES } from '../core/dsl';

const LANGUAGE = 'etl-dsl';
const snippets = [
  ['CSV source', 'SOURCE ${1:orders} FROM CSV "${2:datasets/orders.csv}"\nSCHEMA INFER'],
  ['JSON source', 'SOURCE ${1:orders} FROM JSON "${2:datasets/orders.json}"\nSCHEMA INFER'],
  ['PostgreSQL table source', 'SOURCE ${1:orders} FROM POSTGRESQL "${2:public.orders}" SCHEMA INFER'],
  ['Filter', 'TRANSFORM ${1:filtered} AS FILTER ${2:orders} WHERE ${3:amount > 0}'],
  ['CSV output', 'OUTPUT ${1:orders} TO CSV "${2:output/orders.csv}"'],
  ['Parameter', 'PARAM ${1:input_file} STRING DEFAULT "${2:datasets/orders.csv}"'],
];

export function completionItems(source: string, columns: readonly string[], parameterOnly: boolean) {
  const found = declarations(source);
  const params = found.parameters.map(parameter => '$' + parameter.name);
  return parameterOnly ? params : [...new Set([...KEYWORDS, ...TYPES, ...FUNCTIONS, ...params, ...found.datasets.keys(), ...columns])];
}

export function diagnosticLocation(issue: Diagnostic, lineCount: number, maxColumn: (line: number) => number) {
  if (!issue.line || issue.line < 1 || issue.line > lineCount) return undefined;
  const column = Math.min(maxColumn(issue.line), Math.max(1, issue.column ?? 1));
  return { lineNumber: issue.line, column };
}

@Component({
  selector: 'studio-editor',
  template: '<div #host class="editor-host"></div>@if (failed()) { <textarea aria-label="DSL source" [value]="source()" (input)="change.emit($any($event.target).value)"></textarea> }',
  styles: [':host { display:block; height:100%; min-height:0; position:relative } .editor-host { height:100% } textarea { position:absolute; inset:0; resize:none; background:#0f141d; color:#e2e8f0; font:13px monospace; padding:16px }'],
})
export class DslEditor implements AfterViewInit, OnDestroy {
  readonly source = input.required<string>();
  readonly markers = input<Diagnostic[]>([]);
  readonly columns = input<string[]>([]);
  readonly wrap = input(false);
  readonly documentId = input('');
  readonly change = output<string>();
  readonly validate = output<void>();
  readonly cursor = output<{ line: number; column: number }>();
  readonly failed = signal(false);
  @ViewChild('host', { static: true }) private host!: ElementRef<HTMLDivElement>;
  private readonly destroy = inject(DestroyRef);
  private monaco?: typeof Monaco;
  private editor?: Monaco.editor.IStandaloneCodeEditor;
  private readonly subscriptions: Monaco.IDisposable[] = [];
  private modelDocument = '';
  private updating = false;

  constructor() {
    effect(() => this.applySource(this.source(), this.documentId()));
    effect(() => this.editor?.updateOptions({ wordWrap: this.wrap() ? 'on' : 'off' }));
    effect(() => this.applyMarkers(this.markers()));
  }

  async ngAfterViewInit() {
    try {
      (globalThis as typeof globalThis & { MonacoEnvironment: unknown }).MonacoEnvironment = {
        getWorker: () => new Worker(new URL('./editor.worker', import.meta.url), { type: 'module' }),
      };
      const monaco = await import('./monaco');
      if (this.destroy.destroyed) return;
      this.monaco = monaco;
      this.configureLanguage(monaco);
      this.editor = monaco.editor.create(this.host.nativeElement, {
        value: this.source(), language: LANGUAGE, theme: 'studio-dark', automaticLayout: true,
        ariaLabel: 'DSL source', fontFamily: 'Cascadia Code, Consolas, monospace', fontSize: 13,
        lineHeight: 21, padding: { top: 12, bottom: 12 }, minimap: { enabled: false }, tabSize: 4,
        scrollBeyondLastLine: false, wordWrap: this.wrap() ? 'on' : 'off',
        bracketPairColorization: { enabled: true }, renderLineHighlight: 'all',
      });
      this.modelDocument = this.documentId();
      this.subscriptions.push(this.editor.onDidChangeModelContent(() => {
        if (!this.updating) this.change.emit(this.editor!.getValue());
      }));
      this.subscriptions.push(this.editor.onDidChangeCursorPosition(event =>
        this.cursor.emit({ line: event.position.lineNumber, column: event.position.column })));
      this.editor.addAction({
        id: 'studio.validate', label: 'Validate ETL pipeline', keybindings: [monaco.KeyMod.CtrlCmd | monaco.KeyCode.Enter],
        run: () => this.validate.emit(),
      });
      this.applyMarkers(this.markers());
    } catch { if (!this.destroy.destroyed) this.failed.set(true); }
  }

  navigate(lineNumber: number, column: number) {
    const model = this.editor?.getModel();
    if (!model || !this.editor) return;
    const position = model.validatePosition({ lineNumber, column });
    this.editor.setPosition(position);
    this.editor.revealPositionInCenter(position);
    this.editor.focus();
  }

  navigateOffset(offset: number) {
    const point = this.editor?.getModel()?.getPositionAt(offset);
    if (point) this.navigate(point.lineNumber, point.column);
  }

  private applySource(source: string, documentId: string) {
    if (!this.editor || !this.monaco) return;
    this.updating = true;
    try {
      if (this.modelDocument !== documentId) {
        const previous = this.editor.getModel();
        this.editor.setModel(this.monaco.editor.createModel(source, LANGUAGE));
        previous?.dispose();
        this.modelDocument = documentId;
      } else if (this.editor.getValue() !== source) {
        const model = this.editor.getModel()!;
        this.editor.pushUndoStop();
        this.editor.executeEdits('studio', [{ range: model.getFullModelRange(), text: source }]);
        this.editor.pushUndoStop();
      }
    } finally { this.updating = false; }
    this.applyMarkers(this.markers());
  }

  private applyMarkers(issues: Diagnostic[]) {
    const model = this.editor?.getModel();
    if (!model || !this.monaco) return;
    this.monaco.editor.setModelMarkers(model, LANGUAGE, issues.flatMap(issue => {
      const point = diagnosticLocation(issue, model.getLineCount(), line => model.getLineMaxColumn(line));
      if (!point) return [];
      return [{ message: issue.message, severity: this.monaco!.MarkerSeverity.Error,
        startLineNumber: point.lineNumber, endLineNumber: point.lineNumber,
        startColumn: point.column, endColumn: point.column + 1 }];
    }));
  }

  private configureLanguage(monaco: typeof Monaco) {
    if (!monaco.languages.getLanguages().some(language => language.id === LANGUAGE)) {
      monaco.languages.register({ id: LANGUAGE });
    }
    this.subscriptions.push(monaco.languages.setLanguageConfiguration(LANGUAGE, {
      comments: { lineComment: '--' }, brackets: [['(', ')']],
      autoClosingPairs: [{ open: '(', close: ')' }, { open: '"', close: '"', notIn: ['string', 'comment'] }],
      indentationRules: { increaseIndentPattern: /\([^)]*$/, decreaseIndentPattern: /^\s*\)/ },
    }));
    this.subscriptions.push(monaco.languages.setMonarchTokensProvider(LANGUAGE, {
      ignoreCase: true, keywords: KEYWORDS, types: TYPES, functions: FUNCTIONS,
      tokenizer: { root: [
        [/--.*$/, 'comment'], [/"(?:\\.|[^"\\])*"?/, 'string'], [/\$[a-z_]\w*/i, 'variable'],
        [/\d+(?:\.\d+)?/, 'number'], [/[a-z_]\w*/i, { cases: { '@types': 'type', '@functions': 'function', '@keywords': 'keyword', '@default': 'identifier' } }],
        [/[=<>+*\/-]+/, 'operator'], [/[(),.;]/, 'delimiter'],
      ] },
    }));
    this.subscriptions.push(monaco.languages.registerCompletionItemProvider(LANGUAGE, {
      triggerCharacters: ['$', '.'],
      provideCompletionItems: (model, position) => {
        const word = model.getWordUntilPosition(position);
        const hasDollar = model.getLineContent(position.lineNumber)[word.startColumn - 2] === '$';
        const range = new monaco.Range(position.lineNumber, word.startColumn - Number(hasDollar), position.lineNumber, word.endColumn);
        const suggestions: Monaco.languages.CompletionItem[] = completionItems(model.getValue(), this.columns(), hasDollar).map(label =>
          ({ label, insertText: label, range, kind: label.startsWith('$') ? monaco.languages.CompletionItemKind.Variable
            : FUNCTIONS.includes(label) ? monaco.languages.CompletionItemKind.Function
            : KEYWORDS.includes(label) ? monaco.languages.CompletionItemKind.Keyword : monaco.languages.CompletionItemKind.Field }));
        if (!hasDollar) for (const [label, insertText] of snippets) suggestions.push({
          label, insertText, range, kind: monaco.languages.CompletionItemKind.Snippet,
          insertTextRules: monaco.languages.CompletionItemInsertTextRule.InsertAsSnippet,
        });
        return { suggestions };
      },
    }));
    monaco.editor.defineTheme('studio-dark', {
      base: 'vs-dark', inherit: true,
      rules: [{ token: 'keyword', foreground: 'C4A7FF' }, { token: 'type', foreground: '75D9E7' },
        { token: 'function', foreground: '93BFFF' }, { token: 'string', foreground: 'F2CB90' },
        { token: 'variable', foreground: 'F2BFFF' }, { token: 'comment', foreground: '7C8B9F' },
        { token: 'number', foreground: 'A6E5B8' }],
      colors: { 'editor.background': '#10151E', 'editor.lineHighlightBackground': '#192130',
        'editorLineNumber.foreground': '#65758B', 'editorCursor.foreground': '#AFA9FF' },
    });
  }

  ngOnDestroy() {
    const model = this.editor?.getModel();
    this.editor?.dispose();
    model?.dispose();
    this.subscriptions.forEach(subscription => subscription.dispose());
  }
}

