import { HttpClient, HttpErrorResponse } from '@angular/common/http';
import { inject, Injectable } from '@angular/core';
import { firstValueFrom } from 'rxjs';

export type BackendId = 'hop' | 'spark';
export type Parameters = Record<string, string | null>;
export type Cell = string | number | boolean | null;
export interface Backend { id: BackendId; available: boolean; validate: boolean; preview: boolean; execute: boolean; nativeExport: boolean }
export interface WorkspaceFile { path: string; kind: 'etl' | 'csv' | 'json' }
export interface Listing { files: WorkspaceFile[]; truncated: boolean }
export interface Example { path: string; baseDirectory: string; source: string }
export interface PipelineRequest { source: string; baseDirectory: string; parameters: Parameters; backend?: BackendId }
export interface Diagnostic { category: string; message: string; suggestion?: string | null; line?: number | null; column?: number | null; sqlState?: string | null }
export interface Validation { valid: boolean; pipeline: string | null; backend: BackendId | null; compatible: boolean | null; diagnostics: Diagnostic[] }
export interface Column { name: string; type: string; kind: string; precision: number | null; scale: number | null; length: number | null }
export interface Dataset { name: string; kind: string; operation: string; columns: Column[] }
export interface Schema { pipeline: string; datasets: Dataset[] }
export interface GraphNode { id: string; label: string; kind: string; operation: string; columns: Column[] }
export interface Graph { pipeline: string; nodes: GraphNode[]; edges: { source: string; target: string }[] }
export interface Preview { pipeline: string; dataset: string; backend: BackendId; columns: Column[]; rows: Cell[][]; returnedRecords: number; diagnostics: Diagnostic[] }
export interface Quality { accepted: string; rejected: string; skipped: string }
export interface Destination { dataset: string; connector: string; location: string; mode: string | null; status: string; stagedRecords: string | null }
export interface Execution {
  pipeline: string; backend: BackendId; status: string; durationMs: number;
  sources: Record<string, string>; stages: Record<string, string>; quality: Record<string, Quality>;
  destinations: Destination[]; diagnostics: Diagnostic[];
}

@Injectable({ providedIn: 'root' })
export class StudioApi {
  private readonly http = inject(HttpClient);
  health() { return firstValueFrom(this.http.get<{ status: string }>('/api/health')); }
  backends() { return firstValueFrom(this.http.get<Backend[]>('/api/backends')); }
  files() { return firstValueFrom(this.http.get<Listing>('/api/workspace/files')); }
  absoluteFilePath(path: string) {
    return firstValueFrom(this.http.get<{ path: string }>('/api/workspace/absolute-path', { params: { path } }));
  }
  showInExplorer(path: string) {
    return firstValueFrom(this.http.post<void>('/api/workspace/show-in-explorer', { path }));
  }
  downloadFileUrl(path: string) {
    return `/api/workspace/download?path=${encodeURIComponent(path)}`;
  }
  uploadDataset(file: File) {
    return firstValueFrom(this.http.post<WorkspaceFile>('/api/workspace/datasets', file, {
      params: { filename: file.name }, headers: { 'Content-Type': 'application/octet-stream' },
    }));
  }
  examples() { return firstValueFrom(this.http.get<Listing>('/api/examples')); }
  example(path: string) { return firstValueFrom(this.http.get<Example>('/api/examples/source', { params: { path } })); }
  validate(request: PipelineRequest) { return this.post<Validation>('validate', request); }
  schema(request: PipelineRequest) { return this.post<Schema>('schema', request); }
  graph(request: PipelineRequest) { return this.post<Graph>('visualize', request); }
  preview(request: PipelineRequest, dataset: string, limit: number) {
    return this.post<Preview>('preview', { ...request, dataset, limit });
  }
  execute(request: PipelineRequest) { return this.post<Execution>('execute', request); }
  private post<T>(action: string, request: PipelineRequest & { dataset?: string; limit?: number }) {
    return firstValueFrom(this.http.post<T>(`/api/${action}`, request));
  }
}

export function diagnosticsOf(error: unknown): Diagnostic[] {
  if (error instanceof HttpErrorResponse) {
    if (Array.isArray(error.error?.diagnostics) && error.error.diagnostics.length) return error.error.diagnostics;
    if (error.status === 0) return [{ category: 'API_DISCONNECTED', message: 'ETL Studio could not reach the API.' }];
    return [{ category: 'HTTP_ERROR', message: `The API returned HTTP ${error.status}.` }];
  }
  return [{ category: 'REQUEST_ERROR', message: 'The request could not be completed.' }];
}

export function cellText(value: Cell | undefined): string {
  if (value === undefined) return 'Unavailable';
  if (value === null) return 'NULL';
  if (typeof value === 'string' && !value.trim()) return JSON.stringify(value);
  return String(value);
}
