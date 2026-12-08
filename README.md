# mini-match
Miniature stock market matching engine

* Written in C++14 in a single file, using only the standard library
* Maintains a limit order book with price-time (FIFO) priority
* Processes one command per line from stdin and ignores invalid lines
* Includes unit tests with a simple built-in framework
* Optional two-thread mode: one thread parses input while the other runs the matching engine

## Commands
* BUY - Place buy order - `BUY GFD|IOC price qty order_id`
* SELL - Place sell order - `SELL GFD|IOC price qty order_id`
* CANCEL - Cancel order - `CANCEL order_id`
* MODIFY - Modify order - `MODIFY order_id BUY|SELL price qty`
* PRINT - Print order book
* CLEAR - Clear order book

Price and qty must be positive integers. Order IDs must be unique among resting orders: an order whose ID is already in the book is ignored.

## Matching rules
* An incoming order trades against the best opposite price first and, within a price, against the order that rested first.
* Trades happen at the resting order's price.
* GFD (Good For Day) orders rest any unfilled quantity in the book. IOC (Immediate Or Cancel) orders never rest.
* MODIFY replaces a resting order: it loses its place in the queue and can trade like a new GFD order. A MODIFY that changes nothing keeps the order's place.
* CANCEL or MODIFY of an order that is not in the book does nothing.

## Output
Each trade is printed as:
```
TRADE resting_id resting_price qty incoming_id incoming_price qty
```

PRINT lists each price level as `price total_qty`, highest price first on both sides. For example, the first PRINT in `cmd.txt` gives:
```
SELL:
1300 60
1200 120
1100 30
BUY:
1000 25
900 20
800 15
```

## Build and Run
```bash
./run.sh            # Compile and run with cmd.txt as input
./mini-match --run-tests    # Run unit tests (exits non-zero on failure)
./mini-match --run-threads  # Run with two threads
```
