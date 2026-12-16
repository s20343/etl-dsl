export const TYPES = 'STRING INTEGER LONG DECIMAL BOOLEAN DATE TIMESTAMP'.split(' ');
export const FUNCTIONS = ('CAST COALESCE TRIM UPPER LOWER REPLACE ABS ROUND FLOOR CEIL YEAR MONTH DAY HOUR MINUTE SECOND '
  + 'DATE_ADD DATE_SUB DATE_DIFF TIMESTAMP_ADD TIMESTAMP_SUB TIMESTAMP_DIFF SUM COUNT AVG MIN MAX').split(' ');
export const KEYWORDS = ('PIPELINE PARAM DEFAULT CONNECTION HOST PORT DATABASE USER PASSWORD ENV SOURCE FROM SCHEMA '
  + 'CSV JSON POSTGRESQL QUERY DIRECTORY DELIMITER HEADER ENCODING VALUES TRANSFORM AS FILTER WHERE VALIDATE RULE CHECK MESSAGE REQUIRED UNIQUE '
  + 'ERROR SKIP REJECT QUALITY CATEGORY ERRORS MAX PERCENT PROFILE SELECT COLUMNS MAP ADD RENAME TO DISTINCT DEDUPLICATE ORDER UNION ALL SORT LIMIT '
  + 'JOIN LEFT OUTER LOOKUP RETURN UNMATCHED DUPLICATE KEEP DROP FAIL FIRST ASC DESC WITH ON GROUP BY AGGREGATE OUTPUT MODE APPEND OVERWRITE '
  + 'UPSERT KEY CREATE IF EXISTS BATCH SIZE OR AND NOT IS NULL TRUE FALSE FORMAT TRUNCATE INFER OVERRIDE CASE WHEN THEN ELSE END').split(' ');

const TOKEN = /--[^\r\n]*|"(?:\\.|[^"\\\r\n])*"|\$[A-Za-z_]\w*|[A-Za-z_]\w*|[-+]?\d+(?:\.\d+)?|\S/g;
const IDENTIFIER = /^[A-Za-z_][A-Za-z_0-9]*$/;
// Reserved lexer tokens that the grammar also accepts in its identifier rule.
const IDENTIFIER_KEYWORDS = new Set(('DATE TIMESTAMP FORMAT TRUNCATE INFER OVERRIDE COALESCE TRIM UPPER LOWER REPLACE CASE WHEN THEN ELSE END '
  + 'LEFT OUTER LOOKUP RETURN UNMATCHED DUPLICATE KEEP DROP FAIL FIRST ASC DESC DEDUPLICATE ORDER UNION ALL SORT LIMIT MIN MAX ABS ROUND FLOOR CEIL '
  + 'VALIDATE RULE CHECK MESSAGE REQUIRED UNIQUE ERROR SKIP REJECT QUALITY CATEGORY ERRORS PERCENT PROFILE MODE APPEND OVERWRITE UPSERT KEY CREATE IF EXISTS '
  + 'BATCH SIZE DELIMITER HEADER ENCODING VALUES PARAM DEFAULT CONNECTION HOST PORT DATABASE USER PASSWORD ENV JSON QUERY DIRECTORY YEAR MONTH DAY HOUR '
  + 'MINUTE SECOND DATE_ADD DATE_SUB DATE_DIFF TIMESTAMP_ADD TIMESTAMP_SUB TIMESTAMP_DIFF').split(' '));
const RESERVED = new Set([...KEYWORDS, ...TYPES, ...FUNCTIONS]);
export const identifier = (name: string) => IDENTIFIER.test(name)
  && (!RESERVED.has(name.toUpperCase()) || IDENTIFIER_KEYWORDS.has(name.toUpperCase()));
function tokens(source: string) { return [...source.matchAll(TOKEN)].filter(token => !token[0].startsWith('--')); }

export function declarations(source: string) {
  const found = tokens(source);
  const datasets = new Map<string, number>();
  const parameters: { name: string; type: string; defaultValue?: string }[] = [];
  const connections: string[] = [];
  let pipeline = '';
  let insertion = source.length;
  let header = true;
  for (let i = 0; i < found.length; i++) {
    const word = found[i][0].toUpperCase();
    const next = found[i + 1]?.[0] ?? '';
    const third = found[i + 2]?.[0]?.toUpperCase();
    if (word === 'PIPELINE' && i === 0 && identifier(next)) pipeline = next;
    if (word === 'SOURCE' || word === 'TRANSFORM' || word === 'OUTPUT') {
      if (header) insertion = found[i].index!;
      header = false;
    }
    if ((word === 'SOURCE' && third === 'FROM' || word === 'TRANSFORM' && third === 'AS') && identifier(next)) {
      datasets.set(next, found[i].index!);
    }
    if (word === 'REJECT' && next.toUpperCase() === 'TO' && identifier(found[i + 2]?.[0] ?? '')) {
      datasets.set(found[i + 2][0], found[i].index!);
    }
    if (!header || !identifier(next)) continue;
    if (word === 'CONNECTION' && third === 'POSTGRESQL') connections.push(next);
    if (word !== 'PARAM' || !TYPES.includes(third)) continue;
    let tail = i + 3;
    let type = third;
    if (found[tail]?.[0] === '(') {
      const end = found.findIndex((token, index) => index > tail && token[0] === ')');
      if (end < 0) continue;
      type += found.slice(tail, end + 1).map(token => token[0]).join('');
      tail = end + 1;
    }
    let defaultValue: string | undefined;
    if (found[tail]?.[0].toUpperCase() === 'DEFAULT') {
      defaultValue = found[tail + 1]?.[0];
      if (defaultValue && ['DATE', 'TIMESTAMP'].includes(defaultValue.toUpperCase()) && found[tail + 2]?.[0].startsWith('"')) {
        defaultValue += ' ' + found[tail + 2][0];
      }
    }
    parameters.push({ name: next, type, defaultValue });
  }
  return { pipeline, datasets, parameters, connections, insertion };
}

export function relativePath(base: string, path: string): string {
  const parent = base.split('/').filter(p => p && p !== '.');
  const target = path.split('/');
  let common = 0;
  while (common < parent.length && parent[common] === target[common]) common++;
  return [...parent.slice(common).map(() => '..'), ...target.slice(common)].join('/');
}

export const REVENUE_DSL = `PIPELINE RevenueReport

SOURCE customers FROM CSV "../datasets/customers.csv"
SCHEMA (id INTEGER, name STRING, country STRING)
SOURCE orders FROM CSV "../datasets/orders.csv"
SCHEMA (order_id INTEGER, customer_id INTEGER, amount DECIMAL)

TRANSFORM valid_orders AS FILTER orders WHERE amount >= 0
TRANSFORM customer_orders AS JOIN valid_orders WITH customers ON valid_orders.customer_id = customers.id
TRANSFORM summary AS GROUP customer_orders BY country
    AGGREGATE SUM(amount) AS total_revenue, COUNT(order_id) AS total_orders

OUTPUT summary TO CSV "../output/revenue.csv"`;
