import { AfterViewInit, Component, ElementRef, OnDestroy, ViewChild, effect, input, output } from '@angular/core';
import cytoscape, { Core, ElementDefinition } from 'cytoscape';
import { Graph } from '../core/api';

export function dagPositions(graph: Graph, columnsPerRow = Number.POSITIVE_INFINITY) {
  const depths = new Map(graph.nodes.map(node => [node.id, 0]));
  const children = new Map(graph.nodes.map(node => [node.id, [] as string[]]));
  const inbound = new Map(graph.nodes.map(node => [node.id, 0]));
  for (const edge of graph.edges) {
    if (!children.has(edge.source) || !inbound.has(edge.target)) continue;
    children.get(edge.source)!.push(edge.target);
    inbound.set(edge.target, inbound.get(edge.target)! + 1);
  }
  const ready = graph.nodes.filter(node => inbound.get(node.id) === 0).map(node => node.id);
  for (let i = 0; i < ready.length; i++) {
    const source = ready[i];
    for (const target of children.get(source)!) {
      depths.set(target, Math.max(depths.get(target)!, depths.get(source)! + 1));
      inbound.set(target, inbound.get(target)! - 1);
      if (inbound.get(target) === 0) ready.push(target);
    }
  }
  const columns = new Map<number, string[]>();
  for (const node of graph.nodes) {
    const depth = depths.get(node.id)!;
    const column = columns.get(depth) ?? [];
    column.push(node.id);
    columns.set(depth, column);
  }
  const rowHeights: number[] = [];
  for (const [depth, column] of columns) {
    const row = Math.floor(depth / columnsPerRow);
    rowHeights[row] = Math.max(rowHeights[row] ?? 0, (column.length - 1) * 140);
  }
  const rowCenters = rowHeights.map(() => 0);
  for (let row = 1; row < rowHeights.length; row++) {
    rowCenters[row] = rowCenters[row - 1] + (rowHeights[row - 1] + rowHeights[row]) / 2 + 125;
  }
  return new Map([...columns].flatMap(([depth, column]) => {
    const row = Math.floor(depth / columnsPerRow);
    const slot = depth % columnsPerRow;
    const x = (row % 2 ? columnsPerRow - 1 - slot : slot) * 185;
    return column.map((id, index) =>
      [id, { x, y: rowCenters[row] + (index - (column.length - 1) / 2) * 140 }] as const);
  }));
}

@Component({
  selector: 'studio-graph',
  template: '<div #surface class="graph-surface" aria-label="Compiled pipeline graph"></div>',
  styles: [':host,.graph-surface { display:block; width:100%; height:100%; min-height:0 }'],
})
export class PipelineGraph implements AfterViewInit, OnDestroy {
  readonly graph = input<Graph>();
  readonly nodeSelected = output<string>();
  @ViewChild('surface', { static: true }) private surface!: ElementRef<HTMLDivElement>;
  private cy?: Core;
  private observer?: ResizeObserver;
  private lastSize = 0;
  constructor() { effect(() => this.draw(this.graph())); }

  ngAfterViewInit() {
    this.cy = cytoscape({
      container: this.surface.nativeElement, elements: [], layout: { name: 'preset' },
      minZoom: 0.18, maxZoom: 2, wheelSensitivity: 0.24, autoungrabify: true,
      style: [
        { selector: 'node', style: { shape: 'round-rectangle', width: 154, height: 67,
          'background-color': '#1b2435', 'border-color': '#7768d8', 'border-width': 1.5,
          color: '#edf2ff', label: 'data(label)', 'font-family': 'system-ui', 'font-size': 14,
          'text-valign': 'center', 'text-halign': 'center', 'text-wrap': 'wrap', 'text-max-width': '140px' } },
        { selector: '.source', style: { 'background-color': '#162944', 'border-color': '#60a5fa' } },
        { selector: '.destination', style: { 'background-color': '#13342e', 'border-color': '#34d399' } },
        { selector: '.quality', style: { 'background-color': '#392d25', 'border-color': '#fbbf24' } },
        { selector: '.rejected', style: { 'background-color': '#3b252e', 'border-color': '#f87171' } },
        { selector: 'edge', style: { width: 2, 'curve-style': 'bezier', 'line-color': '#697794',
          'target-arrow-shape': 'triangle', 'target-arrow-color': '#8392b0', 'arrow-scale': 1.15 } },
        { selector: 'node:selected', style: { 'border-color': '#eeeaff', 'border-width': 3 } },
      ],
    });
    this.cy.on('tap', 'node', event => this.nodeSelected.emit(event.target.id()));
    this.observer = new ResizeObserver(() => {
      const width = this.surface.nativeElement.clientWidth;
      this.cy?.resize();
      if (width && (!this.lastSize || Math.abs(width - this.lastSize) > 40)) this.draw(this.graph());
      this.lastSize = width;
    });
    this.observer.observe(this.surface.nativeElement);
    this.draw(this.graph());
  }

  fit() { if (this.cy?.nodes().length) this.cy.fit(this.cy.elements(), 24); }
  reset() { this.draw(this.graph()); }
  zoom(factor: number) {
    if (!this.cy) return;
    this.cy.zoom({ level: this.cy.zoom() * factor, renderedPosition: { x: this.cy.width() / 2, y: this.cy.height() / 2 } });
  }

  private draw(graph?: Graph) {
    if (!this.cy) return;
    this.cy.elements().remove();
    if (!graph) return;
    const positions = dagPositions(graph, this.surface.nativeElement.clientWidth >= 800 ? 4 : 3);
    const elements: ElementDefinition[] = graph.nodes.map(node => ({
      data: { id: node.id, label: node.label + '\n' + node.operation },
      position: positions.get(node.id), classes: node.operation === 'REJECTED ROWS' ? 'rejected' : node.kind.toLowerCase(),
    }));
    elements.push(...graph.edges.map((edge, index) => ({ data: { id: 'edge-' + index, ...edge } })));
    this.cy.add(elements);
    this.fit();
  }
  ngOnDestroy() { this.observer?.disconnect(); this.cy?.destroy(); }
}
