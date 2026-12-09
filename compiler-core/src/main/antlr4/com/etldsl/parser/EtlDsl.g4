grammar EtlDsl;

options { caseInsensitive = true; }

program: PIPELINE ID ';'? (source | transform | output)+ EOF;
source: SOURCE ID FROM endpoint SCHEMA '(' field (',' field)* ')' ';'?;
endpoint: (CSV | POSTGRESQL) TEXT;
field: ID type;
type: STRING | INTEGER | LONG | DECIMAL | BOOLEAN;
transform: TRANSFORM ID AS operation ';'?;
operation
    : FILTER ID WHERE expr                                  # filterOp
    | SELECT ID COLUMNS projection (',' projection)*        # selectOp
    | MAP ID ADD projection (',' projection)*               # mapOp
    | RENAME ID COLUMNS rename (',' rename)*                 # renameOp
    | DISTINCT ID                                           # distinctOp
    | JOIN ID WITH ID ON expr                               # joinOp
    | GROUP ID (BY column (',' column)*)?
      AGGREGATE aggregate (',' aggregate)*                  # groupOp
    ;
projection: expr (AS ID)?;
rename: ID TO ID;
aggregate: (SUM | COUNT | AVG) '(' (column | '*') ')' AS ID;
output: OUTPUT ID TO endpoint ';'?;

expr: orExpr;
orExpr: andExpr (OR andExpr)*;
andExpr: notExpr (AND notExpr)*;
notExpr: NOT notExpr | comparison;
comparison: additive (op=('=' | '!=' | '<>' | '<' | '<=' | '>' | '>=') additive | IS NOT? NULL)?;
additive: product (('+' | '-') product)*;
product: unary (('*' | '/') unary)*;
unary: ('+' | '-') unary | atom;
atom
    : column
    | NUMBER
    | TEXT
    | TRUE
    | FALSE
    | NULL
    | CAST '(' expr AS type ')'
    | '(' expr ')'
    ;
column: ID ('.' ID)?;

PIPELINE: 'PIPELINE';
SOURCE: 'SOURCE';
FROM: 'FROM';
SCHEMA: 'SCHEMA';
CSV: 'CSV';
POSTGRESQL: 'POSTGRESQL';
STRING: 'STRING';
INTEGER: 'INTEGER';
LONG: 'LONG';
DECIMAL: 'DECIMAL';
BOOLEAN: 'BOOLEAN';
TRANSFORM: 'TRANSFORM';
AS: 'AS';
FILTER: 'FILTER';
WHERE: 'WHERE';
SELECT: 'SELECT';
COLUMNS: 'COLUMNS';
MAP: 'MAP';
ADD: 'ADD';
RENAME: 'RENAME';
TO: 'TO';
DISTINCT: 'DISTINCT';
JOIN: 'JOIN';
WITH: 'WITH';
ON: 'ON';
GROUP: 'GROUP';
BY: 'BY';
AGGREGATE: 'AGGREGATE';
SUM: 'SUM';
COUNT: 'COUNT';
AVG: 'AVG';
OUTPUT: 'OUTPUT';
OR: 'OR';
AND: 'AND';
NOT: 'NOT';
IS: 'IS';
NULL: 'NULL';
TRUE: 'TRUE';
FALSE: 'FALSE';
CAST: 'CAST';

ID: [A-Z_] [A-Z_0-9]*;
NUMBER: [0-9]+ ('.' [0-9]+)?;
TEXT: '"' ('\\' ["\\nrt] | ~["\\\r\n])* '"';
COMMENT: '--' ~[\r\n]* -> skip;
SPACE: [ \t\r\n]+ -> skip;
