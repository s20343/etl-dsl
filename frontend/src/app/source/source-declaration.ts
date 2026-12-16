import { identifier } from '../core/dsl';

export interface SourceOptions {
  name: string; connector: 'CSV' | 'JSON' | 'POSTGRESQL';
  mode: 'file' | 'directory' | 'pattern' | 'table' | 'query';
  location: string; schema: 'infer' | 'explicit'; fields: string; delimiter: string;
  header: 'default' | 'true' | 'false'; encoding: string; nulls: string; connection: string;
}

function quote(value: string) {
  return '"' + value.replaceAll('\\', '\\\\').replaceAll('"', '\\"')
    .replaceAll('\r', '\\r').replaceAll('\n', '\\n').replaceAll('\t', '\\t') + '"';
}

function fields(text: string) {
  const seen = new Set<string>();
  return text.replaceAll('\r', '').split(/\n|,(?![^()]*\))/).map(line => line.trim()).filter(Boolean).map(line => {
    const match = /^(\w+)\s+(STRING(?:\(\d+\))?|DECIMAL(?:\(\d+,\s*\d+\))?|INTEGER|LONG|BOOLEAN|DATE|TIMESTAMP)$/i.exec(line);
    if (!match || !identifier(match[1])) throw new Error('Use one field per line, such as amount DECIMAL(12,2).');
    const [, name, rawType] = match;
    if (seen.has(name.toLowerCase())) throw new Error('Use distinct field names.');
    seen.add(name.toLowerCase());
    const type = rawType.toUpperCase();
    const sizes = type.match(/\d+/g)?.map(Number) ?? [];
    if (type.startsWith('STRING') && sizes.length && (sizes[0] < 1 || sizes[0] > 2147483647)) throw new Error('STRING length must be a positive integer.');
    if (type.startsWith('DECIMAL') && sizes.length && (sizes[0] < 1 || sizes[0] > 38 || sizes[1] > sizes[0])) {
      throw new Error('DECIMAL precision must be 1–38, with scale from zero to precision.');
    }
    return name + ' ' + type;
  });
}

export function sourceDeclaration(form: SourceOptions, names: Iterable<string>, connections: readonly string[]): string {
  const name = form.name.trim();
  if (!identifier(name)) throw new Error('Enter a valid DSL dataset name.');
  if ([...names].some(existing => existing.toLowerCase() === name.toLowerCase())) throw new Error('This dataset name is already in use.');
  const location = form.location.trim();
  if (!location) throw new Error('Enter a file, table, or query.');
  const db = form.connector === 'POSTGRESQL';
  if (db && form.mode !== 'query' && !/^[A-Za-z_]\w*(?:\.[A-Za-z_]\w*)?$/.test(location)) {
    throw new Error('Use a table name or schema.table.');
  }
  if (!db && (/[{}?\[\]\x00-\x1f]/.test(location) || location.startsWith('//'))) throw new Error('Use a local path with an optional filename wildcard.');
  if (!db && form.mode === 'pattern' && (!location.includes('*') || location.includes('**')
    || !location.replaceAll('\\', '/').split('/').at(-1)?.includes('*')
    || location.replaceAll('\\', '/').split('/').slice(0, -1).some(part => part.includes('*')))) {
    throw new Error('Use a single-level pattern such as datasets/sales-*.csv.');
  }
  if (!db && form.mode !== 'pattern' && location.includes('*')) throw new Error('Choose Filename pattern to use a wildcard.');
  if (form.connector === 'CSV' && form.header === 'false' && form.schema === 'infer') {
    throw new Error('CSV without a header requires an explicit schema.');
  }
  const fieldList = fields(form.fields);
  if (form.schema === 'explicit' && !fieldList.length) throw new Error('Enter at least one field for an explicit schema.');
  const options = [`SOURCE ${name} FROM ${form.connector}`];
  if (form.mode === 'query') options.push('QUERY');
  if (form.mode === 'directory') options.push('DIRECTORY');
  options.push(quote(location));
  if (form.connector === 'CSV') {
    if (form.delimiter) {
      if (form.delimiter.length !== 1 || /["\r\n\x00]/.test(form.delimiter)) throw new Error('Use a single delimiter character other than a quote or newline.');
      options.push('DELIMITER ' + quote(form.delimiter));
    }
    if (form.header !== 'default') options.push('HEADER ' + form.header.toUpperCase());
    if (form.encoding.trim()) options.push('ENCODING ' + quote(form.encoding.trim()));
    const nulls = form.nulls.replaceAll('\r', '').split('\n').filter(marker => marker !== '');
    if (nulls.length) options.push('NULL VALUES (' + nulls.map(quote).join(', ') + ')');
  }
  if (db && form.connection) {
    if (!connections.includes(form.connection)) throw new Error('Choose a declared connection.');
    options.push('CONNECTION ' + form.connection);
  }
  const schema = form.schema === 'explicit' ? '(' + fieldList.join(', ') + ')'
    : 'INFER' + (fieldList.length ? ' OVERRIDE (' + fieldList.join(', ') + ')' : '');
  return options.join(' ') + '\nSCHEMA ' + schema;
}
