grammar EtlDsl;

options { caseInsensitive = true; }

program: PIPELINE identifier ';'? (parameter | connectionDecl)* (source | transform | output)+ EOF;
parameter: PARAM identifier type (DEFAULT parameterDefault)? ';'?;
parameterDefault: typeParameter | (DATE | TIMESTAMP)? TEXT | TRUE | FALSE | NULL;
parameterRef: '$' identifier;
connectionDecl: CONNECTION identifier POSTGRESQL connectionProperty+ ';'?;
connectionProperty: (HOST | PORT | DATABASE | USER | PASSWORD) ENV TEXT;
source: SOURCE identifier FROM endpoint SCHEMA
    ('(' field (',' field)* ')' | INFER (OVERRIDE '(' field (',' field)* ')')?) errorPolicy? ';'?;
endpoint: (CSV | JSON | POSTGRESQL) (QUERY TEXT | DIRECTORY? (TEXT | parameterRef)) csvOption* (CONNECTION identifier)?;
csvOption: DELIMITER TEXT | HEADER (TRUE | FALSE) | ENCODING TEXT | NULL VALUES '(' TEXT (',' TEXT)* ')';
field: identifier type textFormat?;
textFormat: FORMAT TEXT;
type: STRING ('(' typeParameter ')')? | INTEGER | LONG | DECIMAL ('(' typeParameter ',' typeParameter ')')?
    | BOOLEAN | DATE | TIMESTAMP;
typeParameter: ('+' | '-')? NUMBER;
transform: TRANSFORM identifier AS operation ';'?;
operation
    : FILTER identifier WHERE expr                                  # filterOp
    | VALIDATE identifier validationRule (',' validationRule)* errorPolicy? # validateOp
    | QUALITY identifier (BY (CATEGORY | RULE))?                     # qualityOp
    | PROFILE identifier (COLUMNS column (',' column)*)?             # profileOp
    | SELECT identifier COLUMNS projection (',' projection)* errorPolicy?   # selectOp
    | MAP identifier ADD projection (',' projection)* errorPolicy?          # mapOp
    | RENAME identifier COLUMNS rename (',' rename)*                 # renameOp
    | DISTINCT identifier                                           # distinctOp
    | DEDUPLICATE identifier BY column (',' column)* ORDER BY ordering (',' ordering)* # deduplicateOp
    | UNION ALL? identifier WITH identifier                         # unionOp
    | SORT identifier BY ordering (',' ordering)*                   # sortOp
    | LIMIT identifier typeParameter                                # limitOp
    | (LEFT OUTER?)? JOIN identifier WITH identifier ON expr          # joinOp
    | LOOKUP identifier WITH identifier ON '(' rename (',' rename)* ')'
      RETURN lookupColumn (',' lookupColumn)* lookupPolicy*           # lookupOp
    | GROUP identifier (BY column (',' column)*)?
      AGGREGATE aggregate (',' aggregate)*                  # groupOp
    ;
projection: expr (AS identifier)?;
validationRule: RULE identifier (CHECK expr | REQUIRED column | UNIQUE '(' column (',' column)* ')') (MESSAGE TEXT)?;
errorPolicy: ON ERROR (FAIL | SKIP_KW | REJECT TO identifier) (MAX ERRORS typeParameter PERCENT?)?;
ordering: column direction=(ASC | DESC)?;
rename: identifier TO identifier;
lookupColumn: identifier (AS identifier)?;
lookupPolicy
    : ON UNMATCHED action=(KEEP | DROP | FAIL)                       # unmatchedPolicy
    | ON DUPLICATE (FAIL | FIRST BY identifier direction=(ASC | DESC)?) # duplicatePolicy
    ;
aggregate: (SUM | COUNT | AVG | MIN | MAX) '(' (column | '*') ')' AS identifier;
output: OUTPUT identifier TO endpoint
    (loadingMode (outputKey outputMapping? | outputMapping outputKey?)? | outputMapping loadingMode? outputKey? | outputKey)?
    createDestination? outputBatchSize? ';'?;
createDestination: CREATE IF NOT EXISTS;
outputBatchSize: BATCH SIZE typeParameter;
loadingMode: MODE (APPEND | OVERWRITE | UPSERT);
outputMapping: MAP '(' rename (',' rename)* ')';
outputKey: KEY '(' identifier (',' identifier)* ')';

expr: orExpr;
orExpr: andExpr (OR andExpr)*;
andExpr: notExpr (AND notExpr)*;
notExpr: NOT notExpr | comparison;
comparison: additive (op=('=' | '!=' | '<>' | '<' | '<=' | '>' | '>=') additive | IS NOT? NULL)?;
additive: product (('+' | '-') product)*;
product: unary (('*' | '/') unary)*;
unary: ('+' | '-') unary | atom;
atom
    : (DATE | TIMESTAMP) TEXT
    | column
    | parameterRef
    | NUMBER
    | TEXT
    | TRUE
    | FALSE
    | NULL
    | CAST '(' expr AS type (textFormat | TRUNCATE)? ')'
    | call
    | caseExpr
    | '(' expr ')'
    ;
call: (COALESCE | TRIM | UPPER | LOWER | REPLACE | ABS | ROUND | FLOOR | CEIL
    | YEAR | MONTH | DAY | HOUR | MINUTE | SECOND | DATE_ADD | DATE_SUB | DATE_DIFF
    | TIMESTAMP_ADD | TIMESTAMP_SUB | TIMESTAMP_DIFF) '(' (expr (',' expr)*)? ')';
caseExpr: CASE caseBranch+ (ELSE expr)? END;
caseBranch: WHEN expr THEN expr;
column: identifier ('.' identifier)?;
identifier: ID | DATE | TIMESTAMP | FORMAT | TRUNCATE | INFER | OVERRIDE
    | COALESCE | TRIM | UPPER | LOWER | REPLACE | CASE | WHEN | THEN | ELSE | END
    | LEFT | OUTER | LOOKUP | RETURN | UNMATCHED | DUPLICATE | KEEP | DROP | FAIL | FIRST | ASC | DESC
    | DEDUPLICATE | ORDER | UNION | ALL | SORT | LIMIT | MIN | MAX | ABS | ROUND | FLOOR | CEIL
    | VALIDATE | RULE | CHECK | MESSAGE | REQUIRED | UNIQUE | ERROR | SKIP_KW | REJECT
    | QUALITY | CATEGORY | ERRORS | PERCENT | PROFILE | MODE | APPEND | OVERWRITE | UPSERT | KEY | CREATE | IF | EXISTS
    | BATCH | SIZE | DELIMITER | HEADER | ENCODING | VALUES | PARAM | DEFAULT
    | CONNECTION | HOST | PORT | DATABASE | USER | PASSWORD | ENV | JSON | QUERY | DIRECTORY
    | YEAR | MONTH | DAY | HOUR | MINUTE | SECOND | DATE_ADD | DATE_SUB | DATE_DIFF
    | TIMESTAMP_ADD | TIMESTAMP_SUB | TIMESTAMP_DIFF;

PIPELINE: 'PIPELINE';
PARAM: 'PARAM';
DEFAULT: 'DEFAULT';
CONNECTION: 'CONNECTION';
HOST: 'HOST';
PORT: 'PORT';
DATABASE: 'DATABASE';
USER: 'USER';
PASSWORD: 'PASSWORD';
ENV: 'ENV';
SOURCE: 'SOURCE';
FROM: 'FROM';
SCHEMA: 'SCHEMA';
CSV: 'CSV';
JSON: 'JSON';
QUERY: 'QUERY';
DIRECTORY: 'DIRECTORY';
POSTGRESQL: 'POSTGRESQL';
DELIMITER: 'DELIMITER';
HEADER: 'HEADER';
ENCODING: 'ENCODING';
VALUES: 'VALUES';
STRING: 'STRING';
INTEGER: 'INTEGER';
LONG: 'LONG';
DECIMAL: 'DECIMAL';
BOOLEAN: 'BOOLEAN';
DATE: 'DATE';
TIMESTAMP: 'TIMESTAMP';
TRANSFORM: 'TRANSFORM';
AS: 'AS';
FILTER: 'FILTER';
VALIDATE: 'VALIDATE';
RULE: 'RULE';
CHECK: 'CHECK';
MESSAGE: 'MESSAGE';
REQUIRED: 'REQUIRED';
UNIQUE: 'UNIQUE';
ERROR: 'ERROR';
SKIP_KW: 'SKIP';
REJECT: 'REJECT';
QUALITY: 'QUALITY';
CATEGORY: 'CATEGORY';
ERRORS: 'ERRORS';
PERCENT: 'PERCENT';
PROFILE: 'PROFILE';
WHERE: 'WHERE';
SELECT: 'SELECT';
COLUMNS: 'COLUMNS';
MAP: 'MAP';
ADD: 'ADD';
RENAME: 'RENAME';
TO: 'TO';
DISTINCT: 'DISTINCT';
DEDUPLICATE: 'DEDUPLICATE';
ORDER: 'ORDER';
UNION: 'UNION';
ALL: 'ALL';
SORT: 'SORT';
LIMIT: 'LIMIT';
MIN: 'MIN';
MAX: 'MAX';
ABS: 'ABS';
ROUND: 'ROUND';
FLOOR: 'FLOOR';
CEIL: 'CEIL';
YEAR: 'YEAR';
MONTH: 'MONTH';
DAY: 'DAY';
HOUR: 'HOUR';
MINUTE: 'MINUTE';
SECOND: 'SECOND';
DATE_ADD: 'DATE_ADD';
DATE_SUB: 'DATE_SUB';
DATE_DIFF: 'DATE_DIFF';
TIMESTAMP_ADD: 'TIMESTAMP_ADD';
TIMESTAMP_SUB: 'TIMESTAMP_SUB';
TIMESTAMP_DIFF: 'TIMESTAMP_DIFF';
JOIN: 'JOIN';
LEFT: 'LEFT';
OUTER: 'OUTER';
LOOKUP: 'LOOKUP';
RETURN: 'RETURN';
UNMATCHED: 'UNMATCHED';
DUPLICATE: 'DUPLICATE';
KEEP: 'KEEP';
DROP: 'DROP';
FAIL: 'FAIL';
FIRST: 'FIRST';
ASC: 'ASC';
DESC: 'DESC';
WITH: 'WITH';
ON: 'ON';
GROUP: 'GROUP';
BY: 'BY';
AGGREGATE: 'AGGREGATE';
SUM: 'SUM';
COUNT: 'COUNT';
AVG: 'AVG';
OUTPUT: 'OUTPUT';
MODE: 'MODE';
APPEND: 'APPEND';
OVERWRITE: 'OVERWRITE';
UPSERT: 'UPSERT';
KEY: 'KEY';
CREATE: 'CREATE';
IF: 'IF';
EXISTS: 'EXISTS';
BATCH: 'BATCH';
SIZE: 'SIZE';
OR: 'OR';
AND: 'AND';
NOT: 'NOT';
IS: 'IS';
NULL: 'NULL';
TRUE: 'TRUE';
FALSE: 'FALSE';
CAST: 'CAST';
FORMAT: 'FORMAT';
TRUNCATE: 'TRUNCATE';
INFER: 'INFER';
OVERRIDE: 'OVERRIDE';
COALESCE: 'COALESCE';
TRIM: 'TRIM';
UPPER: 'UPPER';
LOWER: 'LOWER';
REPLACE: 'REPLACE';
CASE: 'CASE';
WHEN: 'WHEN';
THEN: 'THEN';
ELSE: 'ELSE';
END: 'END';

ID: [A-Z_] [A-Z_0-9]*;
NUMBER: [0-9]+ ('.' [0-9]+)?;
TEXT: '"' ('\\' ["\\nrt] | ~["\\\r\n])* '"';
COMMENT: '--' ~[\r\n]* -> skip;
SPACE: [ \t\r\n]+ -> skip;
