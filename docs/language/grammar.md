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
STREAM EVENT TYPE CONNECTOR LET VAR CONST FN CONFIG CONTEXT
IF THEN ELSE ELIF FOR WHILE BREAK CONTINUE RETURN
JOIN LEFT_JOIN RIGHT_JOIN FULL_JOIN MERGE SEQUENCE TIMER
FROM WHERE SELECT WINDOW AGGREGATE HAVING PARTITION_BY EMIT TO
PATTERN ALL WITHIN PARTITION BY
TRUE FALSE NULL
AND OR NOT IN IS
AS EXTENDS IMPORT
INT FLOAT BOOL STR TIMESTAMP DURATION
```

They are written in lower case, but for the `NOT` of a step.

### Operators

```
+ - * / % **
== != < <= > >=
& | ^ ~ << >>
= :=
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
program         ::= declaration*

declaration     ::= context_decl
                  | connector_decl
                  | stream_decl
                  | event_decl
                  | type_decl
                  | var_decl
                  | fn_decl
                  | pattern_decl
                  | config_block
                  | import_stmt
                  | assign_stmt
```

A [declaration loop](syntax.md#declaration-loops) stands for the declarations
its body makes, one copy for each value.

### Declarations

```ebnf
context_decl    ::= 'context' IDENTIFIER context_params?   (* refused at load (E101) *)

context_params  ::= '(' context_param (',' context_param)* ')'

context_param   ::= 'cores' ':' '[' INTEGER (',' INTEGER)* ']'

connector_decl  ::= 'connector' IDENTIFIER '=' IDENTIFIER '(' connector_params? ')'

connector_params ::= connector_param (',' connector_param)*

connector_param ::= IDENTIFIER ':' expr   (* one that computes is refused at load (E061) *)

stream_decl     ::= 'stream' IDENTIFIER (':' type)? '=' stream_expr

event_decl      ::= 'event' IDENTIFIER ('extends' IDENTIFIER)? ':' NEWLINE INDENT field_decl+ DEDENT

type_decl       ::= 'type' IDENTIFIER '=' type
                  | 'type' IDENTIFIER ':' NEWLINE INDENT field_decl+ DEDENT

var_decl        ::= ('let' | 'var' | 'const') IDENTIFIER (':' type)? '=' expr

fn_decl         ::= 'fn' IDENTIFIER '(' param_list? ')' ('->' type)? ':' block

field_decl      ::= (IDENTIFIER | QUOTED_NAME) ':' type NEWLINE

param_list      ::= param (',' param)*
param           ::= IDENTIFIER ':' type

import_stmt     ::= 'import' STRING ('as' IDENTIFIER)?     (* refused at load (E100) *)
                  | 'import' 'fn' IDENTIFIER '(' param_list? ')' ('->' type)? 'from' STRING
                                               (* in a build with the `wasm-udf` feature *)
```

### Pattern Declarations

```ebnf
pattern_decl    ::= 'pattern' IDENTIFIER '=' pattern_expr
                    ('within' expr)? ('partition' 'by' IDENTIFIER)?

pattern_expr    ::= pattern_or ('->' pattern_or)*          (* followed by: loosest *)
pattern_or      ::= pattern_and ('or' pattern_and)*        (* either *)
pattern_and     ::= pattern_atom ('and' pattern_atom)*     (* both, any order: tightest *)
pattern_atom    ::= '(' pattern_expr ')' | pattern_item

pattern_item    ::= ('each' | 'strict' | 'strict'? 'all' 'strict'?)? 'NOT'? IDENTIFIER monotonic_op?
                    ('where' expr)? ('as' IDENTIFIER)? until_clause?
until_clause    ::= 'until' IDENTIFIER ('where' expr)?        (* after a closure *)
monotonic_op    ::= '.' ('increasing' | 'decreasing') '(' IDENTIFIER ')'
```

`A -> B or C and D -> E` reads `A -> (B or (C and D)) -> E`. The `expr`
after `where` is a whole expression, `and` and `or` included, so
`A where x > 1 and B` filters A on `x > 1 and B`; write `(A where x > 1) and B`,
or end the step with its alias (`A where x > 1 as a and B`). The operands of
an `and` are single events; `NOT` and `all` are steps of their own, outside
`and` and `or` (see [SASE+ patterns](../guides/sase-patterns.md#both-in-any-order-and)).
`each` stands before the event of a step that follows another: `A -> each B` goes on with
[every B that follows](../guides/sase-patterns.md#every-event-that-follows-each). It is refused
before another step (E095), and before a group in parentheses.
`strict` stands there too: `A -> strict B` takes a B that is
[the very next event](../guides/sase-patterns.md#the-very-next-event-strict), or the match is
over, and beside `all`, on [either side of it](../guides/sase-patterns.md#in-a-closure).
`until` stands after a closure, `all B as b until C`, and names
[the event that ends it](../guides/sase-patterns.md#until-an-event-until). After a step that is
no closure it is refused (E096).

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
stream_expr     ::= stream_source until_clause? stream_op*   (* `until` after an `all` source *)

stream_source   ::= IDENTIFIER ('where' step_expr)? ('as' IDENTIFIER)?
                  | 'all' 'strict'? IDENTIFIER ('as' IDENTIFIER)?
                  | IDENTIFIER '.from' '(' IDENTIFIER (',' connector_params)? ')'
                  | 'merge' '(' merge_branch (',' merge_branch)* ')'
                  | 'join' '(' join_clause (',' join_clause)* ')'
                  | 'left_join' '(' join_clause (',' join_clause)* ')'
                  | 'right_join' '(' join_clause (',' join_clause)* ')'
                  | 'full_join' '(' join_clause (',' join_clause)* ')'
                  | 'sequence' '(' sequence_step (',' sequence_step)* ')'
                  | 'timer' '(' expr (',' named_arg)? ')'

merge_branch    ::= IDENTIFIER                 (* an event type or a stream *)
                  | 'stream' IDENTIFIER '=' IDENTIFIER ('.where' '(' expr ')')?

join_clause     ::= IDENTIFIER                 (* an event type or a stream *)
                  | 'stream' IDENTIFIER '=' IDENTIFIER ('.on' '(' expr ')')?
                                               (* parsed, and refused at load (E016) *)

sequence_step   ::= IDENTIFIER ':' IDENTIFIER ('where' expr)?

stream_op       ::= '->' ('each' | 'strict' | 'strict'? 'all' 'strict'?)? IDENTIFIER monotonic_op?
                    ('where' step_expr)? ('as' IDENTIFIER)? until_clause?
                  | '.where' '(' expr ')'
                  | '.select' '(' select_list ')'
                  | '.window' '(' window_args ')'
                  | '.aggregate' '(' agg_list ')'
                  | '.having' '(' expr ')'
                  | '.partition_by' '(' expr ')'
                  | '.on' '(' expr ')'
                  | '.within' '(' expr ')'
                  | '.not' '(' IDENTIFIER ('where' expr)? ')'
                  | '.strict' '(' ')' | '.stnm' '(' ')' | '.stam' '(' ')'
                  | '.each' '(' ')' | '.longest' '(' ')' | '.subsets' '(' ')'
                  | '.latest' '(' ')'
                  | '.watermark' '(' named_args ')'
                  | '.allowed_lateness' '(' expr ')'
                  | '.pattern' '(' IDENTIFIER ':' lambda ')'
                  | '.process' '(' expr ')'
                  | '.print' '(' expr_list? ')'
                  | '.log' '(' named_args? ')'
                  | '.alert' '(' named_args ')'
                  | '.emit' ('as' IDENTIFIER)? '(' emit_args? ')'
                  | '.to' '(' IDENTIFIER (',' connector_params)? ')'
                  | refused_op

refused_op      ::= '.context' '(' IDENTIFIER ')'          (* parsed, and refused at load *)
                  | enrich_op
                  | '.order_by' '(' order_list ')'
                  | '.limit' '(' expr ')'
                  | '.distinct' '(' expr? ')'
                  | '.map' '(' expr ')'
                  | '.filter' '(' expr ')'
                  | '.first' '(' ')'
                  | '.all' '(' ')'
                  | '.any' '(' INTEGER? ')'
                  | '.collect' '(' ')'
                  | '.fork' '(' IDENTIFIER ':' stream_op+ (',' IDENTIFIER ':' stream_op+)* ')'
                  | '.concurrent' '(' named_args ')'
                  | '.on_error' '(' expr ')'
                  | '.tap' '(' named_args ')'
                  | '.score' '(' named_args ')'
                  | '.trend_aggregate' '(' named_args ')'
                  | '.forecast' '(' arg_list? ')'

window_args     ::= expr (',' 'sliding' ':' expr)?
                  | 'session' ':' expr
                  | expr ',' 'lag' ':' expr    (* of a join *)

named_args      ::= named_arg (',' named_arg)*

emit_args       ::= emit_field (',' emit_field)*
emit_field      ::= (IDENTIFIER | QUOTED_NAME) ':' expr

select_list     ::= select_item (',' select_item)*
select_item     ::= IDENTIFIER
                  | IDENTIFIER ':' expr

agg_list        ::= agg_item (',' agg_item)*
agg_item        ::= IDENTIFIER ':' expr

order_list      ::= order_item (',' order_item)*
order_item      ::= expr ('asc' | 'desc')?
```

[Keywords](keywords.md#stream-operators-refused-by-the-shipped-engine) says why
each `refused_op` is, and with which code.

A `step_expr` is an `expr` that ends where a stream operator starts, on its line
or on the next: `-> Order where amount > 5 .emit(...)`. Between parentheses it is
read whole, a method that has an operator's name included (see
[Method Calls](types.md#method-calls)).

### Expressions

```ebnf
expr            ::= lambda
                  | or_expr

or_expr         ::= and_expr ('or' and_expr)*

and_expr        ::= not_expr ('and' not_expr)*

not_expr        ::= 'not'? comparison

comparison      ::= range (comp_op range)?

range           ::= coalesce (('..' | '..=') coalesce)?

comp_op         ::= '==' | '!=' | '<' | '<=' | '>' | '>=' | 'in' | 'not' 'in'
                  | 'is' 'not' | 'is'

coalesce        ::= bitwise_or ('??' bitwise_or)*
                                               (* beside a '??', what computes stands between
                                                  parentheses: '(a + b) ?? 0'; a literal stands
                                                  last *)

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
                  | '?.' (IDENTIFIER | QUOTED_NAME)
                  | '[' expr ']'
                  | '[' additive? ':' additive? ']'
                  | '(' arg_list? ')'

primary         ::= literal
                  | IDENTIFIER
                  | QUOTED_NAME
                  | '(' expr ')'
                  | '[' expr_list? ']'
                  | '{' map_entries? '}'       (* right after '=>', see lambda_body *)
                  | if_expr

literal         ::= INTEGER | FLOAT | STRING | DURATION | TIMESTAMP
                  | 'true' | 'false' | 'null'

lambda          ::= IDENTIFIER '=>' lambda_body
                  | '(' (IDENTIFIER (',' IDENTIFIER)*)? ')' '=>' lambda_body

lambda_body     ::= '{' (('let' | 'var') IDENTIFIER (':' type)? '=' expr)* expr '}'
                  | expr
                                               (* a '{' right after '=>' opens the block, '{}'
                                                  included, unless the braces hold map_entries;
                                                  an empty map is written '({})' *)

if_expr         ::= 'if' expr 'then' expr 'else' expr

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
                  | assign_stmt
                  | emit_stmt
                  | if_stmt
                  | for_stmt
                  | while_stmt
                  | return_stmt
                  | break_stmt
                  | continue_stmt
                  | expr_stmt

assign_stmt     ::= IDENTIFIER ':=' expr

emit_stmt       ::= 'emit' IDENTIFIER '(' (named_arg (',' named_arg)*)? ')'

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
                  | 'config' IDENTIFIER '{' config_item* '}'

config_item     ::= IDENTIFIER ':' config_value ','?

config_value    ::= INTEGER | FLOAT | DURATION | STRING | 'true' | 'false' | IDENTIFIER
                  | config_text ('+' config_text)+
                  | '[' config_list? ']'

config_text     ::= STRING | 'true' | 'false' | IDENTIFIER

config_list     ::= config_value (',' config_value)*
```

### Enrichment Parameters

```ebnf
enrich_op       ::= '.enrich(' IDENTIFIER ',' enrich_params ')'

enrich_params   ::= enrich_param (',' enrich_param)*

enrich_param    ::= 'key' ':' expr
                  | 'fields' ':' '[' IDENTIFIER (',' IDENTIFIER)* ']'
                  | 'cache_ttl' ':' expr
                  | 'timeout' ':' expr
                  | 'fallback' ':' literal
```

## See Also

- [Pest Grammar](../../crates/varpulis-parser/src/varpulis.pest)
