# VPL Formal Grammar

## Notation

This grammar uses simplified EBNF notation:
- `|` : alternative
- `*` : zero or more
- `+` : one or more
- `?` : optional
- `()` : grouping
- `"..."` : literal terminal

## Lexemes

### Keywords

```
STREAM EVENT TYPE LET VAR CONST FN CONFIG CONTEXT
IF THEN ELSE ELIF MATCH FOR WHILE BREAK CONTINUE RETURN
FROM WHERE SELECT JOIN MERGE WINDOW AGGREGATE PARTITION_BY ORDER_BY LIMIT DISTINCT EMIT TO
PATTERN
TRUE FALSE NULL
AND OR NOT IN IS
TRY CATCH FINALLY RAISE
AS EXTENDS IMPORT EXPORT
INT FLOAT BOOL STR TIMESTAMP DURATION
```

### Operators

```
+ - * / % **
== != < <= > >=
& | ^ ~ << >>
= += -= *= /= %=
. ?. ?? =>  ->
.. ..=
```

### Literals

```
INTEGER     : [0-9]+
FLOAT       : [0-9]+ '.' [0-9]+ ([eE] [+-]? [0-9]+)?
STRING      : '"' ([^"\\] | '\\' ANY)* '"'     # verbatim; \x pairs, so no trailing \
            | "'" ([^'] | "''")* "'"          # raw; '' is one quote
DURATION    : [0-9]+ ('ns' | 'us' | 'ms' | 's' | 'm' | 'h' | 'd')
TIMESTAMP   : '@' ISO8601_DATE
IDENTIFIER  : [a-zA-Z_][a-zA-Z0-9_]*           # but not if, then or else
QUOTED_NAME : '`' [^`\n]+ '`'                  # a field's name, any text
```

## Productions

### Program

```ebnf
program         ::= statement*

statement       ::= context_decl
                  | stream_decl
                  | event_decl
                  | type_decl
                  | var_decl
                  | fn_decl
                  | pattern_decl
                  | config_block
                  | import_stmt
```

### Declarations

```ebnf
context_decl    ::= 'context' IDENTIFIER context_params?

context_params  ::= '(' context_param (',' context_param)* ')'

context_param   ::= 'cores' ':' '[' INTEGER (',' INTEGER)* ']'

stream_decl     ::= 'stream' IDENTIFIER (':' type)? '=' stream_expr
                  | 'stream' IDENTIFIER 'from' IDENTIFIER

event_decl      ::= 'event' IDENTIFIER ('extends' IDENTIFIER)? ':' NEWLINE INDENT field_decl+ DEDENT

type_decl       ::= 'type' IDENTIFIER '=' type
                  | 'type' IDENTIFIER ':' NEWLINE INDENT field_decl+ DEDENT

var_decl        ::= ('let' | 'var' | 'const') IDENTIFIER (':' type)? '=' expr

fn_decl         ::= 'fn' IDENTIFIER '(' param_list? ')' ('->' type)? ':' block

field_decl      ::= IDENTIFIER ':' type NEWLINE

param_list      ::= param (',' param)*
param           ::= IDENTIFIER ':' type
```

### Pattern Declarations

```ebnf
pattern_decl    ::= 'pattern' IDENTIFIER '=' pattern_expr
                    ('within' DURATION)? ('partition' 'by' IDENTIFIER)?

pattern_expr    ::= pattern_or ('->' pattern_or)*          (* followed by: loosest *)
pattern_or      ::= pattern_and ('or' pattern_and)*        (* either *)
pattern_and     ::= pattern_atom ('and' pattern_atom)*     (* both, any order: tightest *)
pattern_atom    ::= '(' pattern_expr ')' | pattern_item

pattern_item    ::= 'all'? 'NOT'? IDENTIFIER monotonic_op?
                    ('where' expr)? ('as' IDENTIFIER)?
monotonic_op    ::= '.' ('increasing' | 'decreasing') '(' IDENTIFIER ')'
```

`A -> B or C and D -> E` reads `A -> (B or (C and D)) -> E`. The `expr`
after `where` is a whole expression, `and` and `or` included, so
`A where x > 1 and B` filters A on `x > 1 and B`; write `(A where x > 1) and B`,
or end the step with its alias (`A where x > 1 as a and B`). The operands of
an `and` are single events; `NOT` and `all` are steps of their own, outside
`and` and `or` (see [SASE+ patterns](../guides/sase-patterns.md#both-in-any-order-and)).

### Types

```ebnf
type            ::= base_type '?'?             (* '?': the value may be null *)

base_type       ::= primitive_type
                  | array_type
                  | map_type
                  | tuple_type
                  | stream_type
                  | IDENTIFIER

primitive_type  ::= 'int' | 'float' | 'bool' | 'str' | 'timestamp' | 'duration'

array_type      ::= '[' type ']'

map_type        ::= '{' type ':' type '}'

tuple_type      ::= '(' type (',' type)+ ')'

stream_type     ::= 'Stream' '<' type '>'
```

### Stream Expressions

```ebnf
stream_expr     ::= stream_source stream_op*

stream_source   ::= IDENTIFIER
                  | 'merge' '(' stream_list ')'
                  | 'join' '(' join_clause (',' join_clause)* ')'

stream_list     ::= stream_decl (',' stream_decl)*

join_clause     ::= IDENTIFIER                 (* an event type, or a stream declared above *)
                  | 'stream' IDENTIFIER '=' IDENTIFIER ('.on' '(' expr ')')?
                                               (* parsed, and refused at load (E016) *)

stream_op       ::= '.context' '(' IDENTIFIER ')'
                  | '.where' '(' expr ')'
                  | '.select' '(' select_list ')'
                  | '.window' '(' window_args ')'
                  | '.aggregate' '(' agg_list ')'
                  | '.partition_by' '(' expr ')'
                  | '.order_by' '(' order_list ')'
                  | '.limit' '(' expr ')'
                  | '.distinct' '(' expr? ')'
                  | '.map' '(' lambda ')'
                  | '.filter' '(' lambda ')'
                  | '.tap' '(' tap_args ')'   (* parsed, refused by the engine: counters belong to the host *)
                  | '.emit' '(' emit_args? ')'
                  | '.to' '(' connector_target ')'
                  | '.pattern' '(' pattern_def ')'
                  | '.concurrent' '(' concurrent_args ')'
                  | '.process' '(' lambda ')'
                  | '.on_error' '(' lambda ')'
                  | '.collect' '(' ')'
                  | '.forecast' '(' forecast_args? ')'

window_args     ::= expr (',' named_arg)*
concurrent_args ::= named_arg (',' named_arg)*
tap_args        ::= named_arg (',' named_arg)*
emit_args       ::= emit_field (',' emit_field)*
emit_field      ::= (IDENTIFIER | QUOTED_NAME) ':' expr
forecast_args   ::= named_arg (',' named_arg)*

select_list     ::= select_item (',' select_item)*
select_item     ::= IDENTIFIER
                  | IDENTIFIER ':' expr

agg_list        ::= agg_item (',' agg_item)*
agg_item        ::= IDENTIFIER ':' agg_call
                  | agg_call

agg_call        ::= IDENTIFIER '(' expr? ')'

order_list      ::= order_item (',' order_item)*
order_item      ::= expr ('asc' | 'desc')?
```

### Expressions

```ebnf
expr            ::= or_expr

or_expr         ::= and_expr ('or' and_expr)*

and_expr        ::= not_expr ('and' not_expr)*

not_expr        ::= 'not' not_expr
                  | comparison

comparison      ::= bitwise_or (comp_op bitwise_or)?

comp_op         ::= '==' | '!=' | '<' | '<=' | '>' | '>=' | 'in' | 'not' 'in'
                  | 'is' 'not' | 'is'

bitwise_or      ::= bitwise_xor ('|' bitwise_xor)*

bitwise_xor     ::= bitwise_and ('^' bitwise_and)*

bitwise_and     ::= shift ('&' shift)*

shift           ::= additive (('<<' | '>>') additive)*

additive        ::= multiplicative (('+' | '-') multiplicative)*

multiplicative  ::= unary (('*' | '/' | '%') unary)*

unary           ::= ('-' | '~') unary
                  | power

power           ::= postfix ('**' unary)?

postfix         ::= primary (postfix_op)*

postfix_op      ::= '.' (IDENTIFIER | QUOTED_NAME)
                  | '?.' IDENTIFIER
                  | '[' expr ']'
                  | '[' additive? ':' additive? ']'
                  | '(' arg_list? ')'

primary         ::= literal
                  | IDENTIFIER
                  | QUOTED_NAME
                  | '(' expr ')'
                  | '[' expr_list? ']'
                  | '{' map_entries? '}'       (* right after '=>', see lambda_body *)
                  | lambda
                  | if_expr
                  | match_expr

literal         ::= INTEGER | FLOAT | STRING | DURATION | TIMESTAMP
                  | 'true' | 'false' | 'null'

lambda          ::= IDENTIFIER '=>' lambda_body
                  | '(' param_list? ')' '=>' lambda_body

lambda_body     ::= '{' (('let' | 'var') IDENTIFIER (':' type)? '=' expr)* expr '}'
                  | expr
                                               (* a '{' right after '=>' opens the block, '{}'
                                                  included, unless the braces hold map_entries;
                                                  an empty map is written '({})' *)

if_expr         ::= 'if' expr 'then' expr 'else' expr

match_expr      ::= 'match' expr ':' NEWLINE INDENT match_arm+ DEDENT

match_arm       ::= pattern '=>' expr NEWLINE

pattern         ::= literal | IDENTIFIER | '_'

arg_list        ::= arg (',' arg)*
arg             ::= expr | named_arg

named_arg       ::= IDENTIFIER ':' expr

expr_list       ::= expr (',' expr)*

map_entries     ::= map_entry (',' map_entry)*
map_entry       ::= (STRING | IDENTIFIER) ':' expr
```

### Blocks and Control Flow

`INDENT` and `DEDENT` stand before the first and after the last line of a
block, which its indentation tells: see [Blocks](syntax.md#blocks).

```ebnf
block           ::= NEWLINE INDENT statement+ DEDENT

statement       ::= var_decl
                  | if_stmt
                  | match_stmt
                  | for_stmt
                  | while_stmt
                  | return_stmt
                  | break_stmt
                  | continue_stmt
                  | expr_stmt

if_stmt         ::= 'if' expr ':' block ('elif' expr ':' block)* ('else' ':' block)?

for_stmt        ::= 'for' IDENTIFIER 'in' expr ':' block

while_stmt      ::= 'while' expr ':' block

return_stmt     ::= 'return' expr?

break_stmt      ::= 'break'

continue_stmt   ::= 'continue'

expr_stmt       ::= expr
```

### Configuration

```ebnf
config_block    ::= 'config' ':' NEWLINE INDENT config_item+ DEDENT

config_item     ::= IDENTIFIER ':' config_value NEWLINE
                  | IDENTIFIER ':' NEWLINE INDENT config_item+ DEDENT

config_value    ::= literal | IDENTIFIER | '[' config_list ']' | '{' config_map '}'

config_list     ::= config_value (',' config_value)*

config_map      ::= config_entry (',' config_entry)*

config_entry    ::= (STRING | IDENTIFIER) ':' config_value
```

### Forecast Parameters

```ebnf
forecast_args   ::= named_arg (',' named_arg)*

# Valid named arguments for .forecast():
# confidence: float  — minimum probability threshold (default 0.5)
# horizon: duration  — forecast time window (default = within duration)
# warmup: int        — events before forecasting starts (default 100)
# max_depth: int     — PST context depth, from 0 to 32 (default 3)
```

### Enrichment Parameters

```ebnf
enrich_op       ::= '.enrich(' IDENTIFIER ',' enrich_params ')'

enrich_params   ::= enrich_param (',' enrich_param)*

enrich_param    ::= 'key' ':' expression
                  | 'fields' ':' '[' IDENTIFIER (',' IDENTIFIER)* ']'
                  | 'cache_ttl' ':' duration
                  | 'timeout' ':' duration
                  | 'fallback' ':' literal
```

## See Also

- [Pest Grammar](../../crates/varpulis-parser/src/varpulis.pest)
