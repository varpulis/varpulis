# Type System

## Primitive Types

| Type | Description | Examples |
|------|-------------|----------|
| `int` | Signed 64-bit integer | `42`, `-100`, `0` |
| `float` | 64-bit floating point (IEEE 754), finite | `3.14`, `-0.5`, `1.0e10` |
| `bool` | Boolean | `true`, `false` |
| `str` | UTF-8 string | `"hello"`, `'world'` |
| `timestamp` | Point in time (ns precision) | `@2026-01-23T10:00:00Z` |
| `duration` | Time duration | `5s`, `10m`, `1h`, `2d` |
| `null` | Absence of value | `null` |

A float is finite, from -1.7976931348623157e308 to 1.7976931348623157e308.
A float literal has a decimal point (`1.0e10`), and one past the floats
(`1.0e999`) is refused where it is written. An operation whose float result
is past the floats or is not a number has no value (see
[Operators](operators.md#arithmetic-operators)). Where an integer is
needed, as a slice or range bound or in `to_int`, a float gives the integer
it truncates to when it is within the 64-bit integers: 2.9 gives 2, -2.9
gives -2, and 9.3e18 has no value.

An integer goes from -9223372036854775808 to 9223372036854775807, and a
program that writes one past 9223372036854775807 is refused. An event can
hold one past these, such as an unsigned 64-bit id. It is read as its
digits, a string, whether the event is JSON or a line of an event file: the
id 18446744073709551615 is `"18446744073709551615"`. Two ids that differ
stay different, and a rule compares one with a string
(`id == "18446744073709551615"`). To compute with such a number,
`to_float(id)` gives the nearest float, and so does a field
[declared `float`](#an-integer-in-a-float).

A timestamp literal is `@YYYY-MM-DD`, or `@YYYY-MM-DDTHH:MM:SS`, which is
UTC, or followed by `Z` or an offset `+HH:MM` / `-HH:MM`, from
`1677-09-21T00:12:44Z` to `2262-04-11T23:47:16Z`. One that is not a
time is refused where it is written: `@2026-02-31` used to be 3 March,
`@2026-13-01` December, and an offset `+05:30` five hours.

### Strings

A string is written in double or single quotes, and neither form has escape
sequences: what is between the quotes is the value, so `"\PsExec.exe"` is a
backslash followed by `PsExec.exe`, and `\t` is a backslash and a `t`, never a
tab.

- In a **double-quoted** string a backslash still pairs with the character
  after it, which lets `"say \"hi\""` contain quotes (the backslashes stay in
  the value). The same pairing means a double-quoted string cannot end in a
  backslash: `"\Temp\"` does not close.
- A **single-quoted** string is raw, the way Sigma's YAML is: a backslash is
  only a backslash, even last, and `''` stands for one quote. Windows paths
  that end in a separator are written this way.

```vpl
stream TempExec = SysmonProcessCreate
    .where(contains(lower(Image), '\appdata\local\temp\'))
    .emit(image: Image, parent: ParentImage)

const QUOTE = 'it''s'   # it's
```

A string may run over several lines. Its value keeps each as it is written,
blanks included, with a line feed between two of them.

## Composite Types

### Arrays

```vpl
let numbers: [int] = [1, 2, 3, 4, 5]
let names: [str] = ["alice", "bob"]
let empty: [float] = []
```

### Maps (dictionaries)

```vpl
let config: {str: int} = {
    "timeout": 30,
    "retries": 3
}

let nested: {str: {str: int}} = {
    "server1": {"port": 8080, "threads": 4},
    "server2": {"port": 8081, "threads": 8}
}
```

### Tuples

A tuple is a list whose elements each have a type of their own. It is written
and read as a list:

```vpl
let point: (float, float) = [3.14, 2.71]
let record: (str, int, bool) = ["alice", 30, true]

stream Ages = Login
    .emit(name: record[0], age: record[1])   # "alice" and 30
```

## Optional Types

```vpl
let maybe_value: int? = null
let maybe_values: [int]? = null   # any type takes a `?`, once
let definitely: int = 42

stream Cities = Order
    .emit(
        amount: coalesce(amount, 0),                        # 0 if null
        city: coalesce(customer?.address?.city, "unknown")  # safe access
    )
```

`coalesce` gives the first of its arguments that is not null. A field that the
event does not have is null: an order without a `customer`, or with one that
has no `address`, has the city `"unknown"`.

## Event Types

### Declaration

```vpl
event TradeEvent:
    symbol: str
    price: float
    volume: int
    timestamp: timestamp
    exchange: str?  # optional

event SensorReading:
    sensor_id: str
    value: float
    unit: str
    location: (float, float)  # lat, lon
```

### Event Inheritance

```vpl
type LineItem:
    product_id: str
    quantity: int

event BaseEvent:
    id: str
    timestamp: timestamp

event OrderEvent extends BaseEvent:
    customer_id: str
    items: [LineItem]
    total: float
```

An event has the fields of the one it extends, those of the one above it
among them, wherever in the program each is declared. It extends 32 events at
most, one above the other, and never itself. The events of a program have at
most 1,000,000 fields, all counted, from those above them. Any other is refused
when the program loads (E021).

### An Integer in a `float`

JSON writes a price of 5.0 as `5` or as `5.0`. An integer that comes where the
program declares a `float` is a float from there on: with `price: float`, the
event `{"price": 5}` holds 5.0, and `price / 2` is 2.5.

```vpl
event Quote:
    symbol: str
    price: float

stream Rise = Quote as a
    -> Quote where symbol == a.symbol and price / a.price > 1.05 as b
    .emit(symbol: a.symbol, low: a.price, rise: b.price / a.price)
```

A quote of 100, then one of 108, give `low: 100.0` and `rise: 1.08`, however
the two prices are written. In a program that declares no `Quote`, 100 and 108
stay integers, and `/` of two integers gives an integer
([Arithmetic Operators](operators.md#arithmetic-operators)).

It is so in:

- a field of an event, one that comes from outside or one that the program
  makes: by `.emit as T(...)`, by `emit T(...)` in a function, or by a stream
  that has the name of an `event`;
- a parameter and the result of a function: `fn half(x: float) -> float`;
- a `let`, a `const` or a `var` with its type, `var total: float = 0`, and each
  `:=` that gives it another value.

The match of a sequence or of a join, and the result of an `.aggregate()`, have
the name of their stream for the operators after it too: with
`event Spread: width: float`, a `.having(width / 2 > 1)` in the stream `Spread`
reads a float.

A stream that only filters gives the events it reads as they come, and so does a
chain of such streams. A `float` that the `event` of its name declares is
refused there (E024), unless those events hold it already: their own `event`
declares it, with the same type.

The type may hold the `float` further in: `float?`, `[float]`, `{str: float}`,
`(str, float)`, an [alias](#type-aliases), a [struct](#struct-types), or a field
that the event has from the one it extends.

Any other value stays as it comes: a string, a boolean, a `null`. An integer
past 9007199254740992 (2^53) becomes the nearest float, which may be another
integer, so declare an id `int` or `str`. One past the 64-bit integers, which
comes as the string of its digits, becomes the nearest float too. `timestamp`
is the time of the event, an integer, whatever its declaration says.

An index, and what else the engine reads as an integer, may be a float that
equals one: with `rank: float`, `samples[rank]` has a value for a `rank` of 2.0
and none for 2.5 ([Operators](operators.md#where-an-integer-is-read)).

A window, a sequence or a join that goes on from a snapshot keeps the events of
the snapshot as they were saved.

### What one JSON event may hold

An event read from JSON, by a host or in an event file, holds at most:

| Limit | What is left out past it |
|-------|--------------------------|
| 1,024 fields in the event, and in each object in it | the fields that come after the first 1,024; one of these given again after them keeps its first value |
| 10,000 elements in a list | the elements that come after them |
| 262,144 bytes in a string | the end of the string |
| 32 levels of objects and lists, the event being the first | what a list or an object nested deeper holds: it comes in empty |

The event comes in without the rest. It counts in the `inputs_cut` loss
counter, once whatever was left out of it, and the engine's log says what
was. A line of an event file holds at most 1,048,576 bytes: a longer one is
an error. The size of a payload is for the host to bound.

## Stream Types

```vpl
# Explicitly typed stream
stream Trades: Stream<TradeEvent> = TradeEvent

# Type inference
stream HighValue = Trades.where(price > 1000)  # Stream<TradeEvent>

# Transformed stream
stream Summary = Trades
    .window(1m)
    .aggregate(
        avg_price: avg(price),
        total_volume: sum(volume)
    )  # Stream<{avg_price: float, total_volume: float}>
    .emit(avg_price: avg_price, total_volume: total_volume)
```

## Type Inference

The compiler automatically infers types when possible:

```vpl
let x = 42          # int
let y = 3.14        # float
let z = "hello"     # str
let items = [1, 2]  # [int]

stream Result = Input
    .select(doubled: value * 2)  # return type inferred
```

## Type Conversions

`to_int`, `to_float` and `to_string` give a value in another type:

```vpl
event Reading:
    raw: str
    count: int

stream Typed = Reading
    .emit(whole: to_int(raw), exact: to_float(count), text: to_string(count))
```

A reading of `{ raw: "42", count: 7 }` gives `whole: 42`, `exact: 7.0` and
`text: "7"`. A text that is no such number, as `"4 cm"`, or `"4.5"` for
`to_int`, gives no value, and the `.emit()` leaves its field out: write
`coalesce(to_int(raw), 0)` for a value in its place. See
[Type Functions](builtins.md#type-functions-implemented).

## Type Aliases

```vpl
type UserId = str
type Price = float
type Coordinates = (float, float)
type EventBatch = [TradeEvent]

event Order:
    user: UserId
    amount: Price
    location: Coordinates
```

## Struct Types

Struct types define reusable, named object structures with typed fields. They use the
same `type` keyword but with a colon and field list instead of `=`:

```vpl
type Address:
    street: str
    city: str
    zip: str
    country: str?

type Customer:
    name: str
    email: str
    address: Address       # nested struct type

type LineItem:
    product: str
    price: float
    quantity: int
```

Use struct types as field types in events:

```vpl
event Order:
    id: str
    customer: Customer
    items: [LineItem]
    total: float
    ts: timestamp
```

### Nested Field Access

Access nested fields using chained dot notation:

```vpl
stream HighValue = Order as o
    .where(o.customer.address.city == "NYC" and o.total > 1000)
    .emit(
        order_id: o.id,
        name: o.customer.name,
        city: o.customer.address.city,
        item_count: o.items.len()
    )
```

At runtime, nested structures are represented as maps. JSON payloads with nested
objects are automatically converted to the correct structure.

On a stream with no `->`, the alias names the event the stream reads, in its
operators and in the functions they call: `o.total` is the event's `total`.

An event may carry an object that has the name of its type, as an event
`process` with `"process": {"name": "curl"}`. `process.name` is the event's
field `name` or, when it has none, the entry `name` of that object.

### Method Calls

Values support method-call syntax for built-in operations. Any built-in function
can be called as a method on its first argument:

```vpl
# String methods
name.upper()                    # "ALICE"
name.lower()                    # "alice"
name.trim()                     # strip whitespace
name.contains("search")         # true/false
name.starts_with("A")           # true/false
name.replace("old", "new")      # string replacement
name.split(",")                 # split into array
name.len()                      # character count

# Array methods
items.len()                     # element count
items.first()                   # first element
items.last()                    # last element
items.contains(x)               # membership test
items.sort()                    # sorted copy
items.reverse()                 # reversed copy
items.sum()                     # numeric sum
items.avg()                     # numeric average
items.filter(x => x.price > 10)   # filter with lambda
items.map(x => x.name)            # transform with lambda

# Map / object methods
obj.keys()                      # array of keys
obj.values()                    # array of values
obj.len()                       # number of entries

# Chaining
text.trim().upper().contains("HELLO")
items.filter(i => i.active).map(i => i.name).join(", ")
```

In the `where` of a step (`-> B where ...`) or of a source (`A where ...`),
a method call reads as in `.where()`:

```vpl
stream AdminAfterFailure = LoginFailed as f
    -> LoginOk where user.starts_with("adm") as ok
    .within(5m)
    .emit(user: ok.user)
```

Between parentheses such a condition holds any expression: a list, a slice,
the call of a `filter`. This one matches an order from France or Belgium that
has a tag other than `test`:

```vpl
stream OrderAfterFailure = PaymentFailed as f
    -> Order where (country in ["FR", "BE"] and tags.filter(t => t != "test").len() > 0) as o
    .within(5m)
    .emit(order: o.id)
```

The fields of the step itself are written bare, `tags`, and those of an
earlier step after its alias, `f.amount`.

Without parentheses, the condition ends where an operator of the stream starts,
on its line or on the next. A name that is also an operator's, such as `first`,
`log`, `map` or `filter`, is the operator's there: put the condition between
parentheses, `(items.filter(i => i.active).len() > 0)`, or call the function by
its name where there is one, `log(f.amount)`. A `.log()` without an argument on
the line of the condition is refused; on a line of its own, it is the operator
that logs the stream. A name that is neither a built-in function's nor an
operator's is refused too.
