/*
 * Author: Wade Spires
 *
 * mini-match: a small exchange order matching engine.
 *
 * Reads one command per line from stdin and writes trades and book snapshots to stdout:
 *   BUY|SELL GFD|IOC price qty order_id   Add an order
 *   CANCEL order_id                        Cancel a resting order
 *   MODIFY order_id BUY|SELL price qty     Replace a resting order
 *   PRINT                                  Print the book
 *   CLEAR                                  Remove every resting order
 * Lines that are not exactly one valid command are ignored.
 *
 * Matching: an incoming order trades against the best opposite price first and, within a price,
 * against the order that rested first. Trades happen at the resting order's price.
 * GFD (Good For Day) orders rest any unfilled quantity; IOC (Immediate Or Cancel) orders never rest.
 */
#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <cctype>
#include <cstdint>
#include <cstdlib>
#include <deque>
#include <iostream>
#include <iterator>
#include <list>
#include <map>
#include <mutex>
#include <sstream>
#include <stdexcept>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

using Price = std::uint64_t;
using Qty = std::uint64_t;
using OrderID = std::string;

enum class Side { Buy, Sell };
enum class TIF { GFD, IOC };


/*
 * Parsing - Turns one input line into a Command.
 */

enum class CommandType { Add, Cancel, Modify, Print, Clear };

// One struct for every command; each command uses only the fields it needs.
struct Command
{
    CommandType type = CommandType::Print;
    Side side = Side::Buy;
    TIF tif = TIF::GFD;
    Price price = 0;
    Qty qty = 0;
    OrderID order_id;
};

namespace {

bool parse_side(std::string const & token, Side & side)
{
    if (token == "BUY")
    {
        side = Side::Buy;
        return true;
    }
    if (token == "SELL")
    {
        side = Side::Sell;
        return true;
    }
    return false;
}

bool parse_tif(std::string const & token, TIF & tif)
{
    if (token == "GFD")
    {
        tif = TIF::GFD;
        return true;
    }
    if (token == "IOC")
    {
        tif = TIF::IOC;
        return true;
    }
    return false;
}

// Accepts only digits, so "-5" and "12abc" are rejected rather than wrapped or truncated.
bool parse_positive(std::string const & token, std::uint64_t & value)
{
    bool const all_digits = not token.empty() and std::all_of(token.begin(), token.end(),
        [](unsigned char c) { return std::isdigit(c); });
    if (not all_digits)
    {
        return false;
    }

    try
    {
        value = std::stoull(token);
    }
    catch (std::out_of_range const &)
    {
        return false;
    }
    return value > 0;
}

// Returns false if the line is not exactly one well-formed command.
bool parse_command(std::string const & line, Command & cmd)
{
    std::istringstream is{line};
    std::vector<std::string> tokens;
    for (std::string token; is >> token;)
    {
        tokens.push_back(token);
    }
    if (tokens.empty())
    {
        return false;
    }

    std::string const & name = tokens[0];
    std::size_t const arg_count = tokens.size() - 1;
    cmd = Command{};

    if ((name == "BUY" or name == "SELL") and arg_count == 4)
    {
        cmd.type = CommandType::Add;
        cmd.order_id = tokens[4];
        return parse_side(name, cmd.side)
            and parse_tif(tokens[1], cmd.tif)
            and parse_positive(tokens[2], cmd.price)
            and parse_positive(tokens[3], cmd.qty);
    }
    if (name == "CANCEL" and arg_count == 1)
    {
        cmd.type = CommandType::Cancel;
        cmd.order_id = tokens[1];
        return true;
    }
    if (name == "MODIFY" and arg_count == 4)
    {
        cmd.type = CommandType::Modify;
        cmd.order_id = tokens[1];
        return parse_side(tokens[2], cmd.side)
            and parse_positive(tokens[3], cmd.price)
            and parse_positive(tokens[4], cmd.qty);
    }
    if (name == "PRINT" and arg_count == 0)
    {
        cmd.type = CommandType::Print;
        return true;
    }
    if (name == "CLEAR" and arg_count == 0)
    {
        cmd.type = CommandType::Clear;
        return true;
    }
    return false;
}

} // namespace


/*
 * Exchange - The order book and matching logic. Writes trades and book snapshots to an output stream.
 */

class Exchange
{
public:
    explicit Exchange(std::ostream & out)
        : out_{out}
    {
    }

    void execute(Command const & cmd)
    {
        switch (cmd.type)
        {
            case CommandType::Add:    add(cmd.order_id, cmd.side, cmd.tif, cmd.price, cmd.qty); break;
            case CommandType::Cancel: cancel(cmd.order_id); break;
            case CommandType::Modify: modify(cmd.order_id, cmd.side, cmd.price, cmd.qty); break;
            case CommandType::Print:  print(); break;
            case CommandType::Clear:  clear(); break;
        }
    }

    // Order IDs must be unique among resting orders, so an add with a resting ID is ignored.
    void add(OrderID const & id, Side side, TIF tif, Price price, Qty qty)
    {
        if (locations_.count(id) != 0)
        {
            return;
        }

        Qty const leaves_qty = match(id, side, price, qty);
        if (leaves_qty > 0 and tif == TIF::GFD)
        {
            rest(id, side, price, leaves_qty);
        }
    }

    // Cancelling an order that is not resting does nothing.
    void cancel(OrderID const & id)
    {
        auto const location_iter = locations_.find(id);
        if (location_iter == locations_.end())
        {
            return;
        }

        Location const & location = location_iter->second;
        Levels & side_levels = levels(location.side);
        auto const level = side_levels.find(location.price);
        level->second.erase(location.order);
        if (level->second.empty())
        {
            side_levels.erase(level);
        }
        locations_.erase(location_iter);
    }

    // A modify that changes nothing keeps the order's place in the queue. Any other change
    // replaces the order: it loses its queue position and can trade like a new GFD order.
    void modify(OrderID const & id, Side side, Price price, Qty qty)
    {
        auto const location_iter = locations_.find(id);
        if (location_iter == locations_.end())
        {
            return;
        }

        Location const & location = location_iter->second;
        if (location.side == side and location.price == price and location.order->qty == qty)
        {
            return;
        }

        cancel(id);
        add(id, side, TIF::GFD, price, qty);
    }

    // Prints each level as "price total_qty", highest price first on both sides.
    void print() const
    {
        out_ << "SELL:\n";
        print_levels(asks_);
        out_ << "BUY:\n";
        print_levels(bids_);
        out_.flush();
    }

    void clear()
    {
        bids_.clear();
        asks_.clear();
        locations_.clear();
    }

private:
    struct Order
    {
        OrderID id;
        Qty qty;
    };

    // Orders at one price, oldest first. Both sides keep prices in ascending order.
    using Queue = std::list<Order>;
    using Levels = std::map<Price, Queue>;

    // Where a resting order lives, so cancel and modify need no search.
    // std::list iterators stay valid while other orders are added and removed.
    struct Location
    {
        Side side;
        Price price;
        Queue::iterator order;
    };

    Levels & levels(Side side)
    {
        return side == Side::Buy ? bids_ : asks_;
    }

    // Trades the incoming order against the opposite side and returns its unfilled quantity.
    Qty match(OrderID const & id, Side side, Price price, Qty qty)
    {
        bool const is_buy = side == Side::Buy;
        Levels & opposite = levels(is_buy ? Side::Sell : Side::Buy);
        while (qty > 0 and not opposite.empty())
        {
            // The best opposite price is the lowest ask for a buy and the highest bid for a sell.
            auto const level = is_buy ? opposite.begin() : std::prev(opposite.end());
            Price const level_price = level->first;
            if (is_buy ? price < level_price : price > level_price)
            {
                break;
            }

            Queue & queue = level->second;
            Order & resting = queue.front();
            Qty const traded_qty = std::min(qty, resting.qty);
            out_ << "TRADE "
                << resting.id << ' ' << level_price << ' ' << traded_qty << ' '
                << id << ' ' << price << ' ' << traded_qty << '\n';

            qty -= traded_qty;
            resting.qty -= traded_qty;
            if (resting.qty == 0)
            {
                locations_.erase(resting.id);
                queue.pop_front();
                if (queue.empty())
                {
                    opposite.erase(level);
                }
            }
        }
        return qty;
    }

    void rest(OrderID const & id, Side side, Price price, Qty qty)
    {
        Queue & queue = levels(side)[price];
        queue.push_back(Order{id, qty});
        locations_[id] = Location{side, price, std::prev(queue.end())};
    }

    void print_levels(Levels const & side_levels) const
    {
        for (auto level = side_levels.rbegin(); level != side_levels.rend(); ++level)
        {
            Qty total_qty = 0;
            for (Order const & order : level->second)
            {
                total_qty += order.qty;
            }
            out_ << level->first << ' ' << total_qty << '\n';
        }
    }

    std::ostream & out_;
    Levels bids_;
    Levels asks_;
    std::unordered_map<OrderID, Location> locations_;
};


/*
 * Running - Single-threaded, or with one thread parsing input while another runs the exchange.
 */

// A queue for passing values between threads. close() tells the consumer no more values are coming.
template <typename T>
class BlockingQueue
{
public:
    void push(T value)
    {
        {
            std::lock_guard<std::mutex> lock{mutex_};
            queue_.push_back(std::move(value));
        }
        cond_var_.notify_one();
    }

    void close()
    {
        {
            std::lock_guard<std::mutex> lock{mutex_};
            closed_ = true;
        }
        cond_var_.notify_all();
    }

    // Waits for a value. Returns false once the queue is closed and empty.
    bool pop(T & value)
    {
        std::unique_lock<std::mutex> lock{mutex_};
        cond_var_.wait(lock, [this]() { return not queue_.empty() or closed_; });
        if (queue_.empty())
        {
            return false;
        }
        value = std::move(queue_.front());
        queue_.pop_front();
        return true;
    }

private:
    std::deque<T> queue_;
    bool closed_ = false;
    std::mutex mutex_;
    std::condition_variable cond_var_;
};

namespace {

void run(std::istream & in, Exchange & exchange)
{
    Command cmd;
    for (std::string line; std::getline(in, line);)
    {
        if (parse_command(line, cmd))
        {
            exchange.execute(cmd);
        }
    }
}

void run_threaded(std::istream & in, Exchange & exchange)
{
    BlockingQueue<Command> commands;
    std::thread reader{
        [&in, &commands]()
        {
            Command cmd;
            for (std::string line; std::getline(in, line);)
            {
                if (parse_command(line, cmd))
                {
                    commands.push(cmd);
                }
            }
            commands.close();
        }};

    Command cmd;
    while (commands.pop(cmd))
    {
        exchange.execute(cmd);
    }
    reader.join();
}

int run_tests();

} // namespace

int main(int argc, char * argv[])
{
    std::string const mode = argc > 1 ? argv[1] : "";
    if (mode == "--run-tests")
    {
        return run_tests() == 0 ? EXIT_SUCCESS : EXIT_FAILURE;
    }

    std::ios::sync_with_stdio(false);
    std::cin.tie(nullptr);
    Exchange exchange{std::cout};
    if (mode == "--run-threads")
    {
        run_threaded(std::cin, exchange);
    }
    else
    {
        run(std::cin, exchange);
    }
    return EXIT_SUCCESS;
}


/*
 * Tests - Each case runs its input through both run modes and compares the output exactly.
 */

namespace {

struct TestCase
{
    char const * name;
    char const * input;
    char const * expected_output;
};

TestCase const test_cases[] = {
    {"Example 1",
R"raw(BUY GFD 1000 10 order1
PRINT
)raw",
R"raw(SELL:
BUY:
1000 10
)raw"},

    {"Example 2",
R"raw(BUY GFD 1000 10 order1
BUY GFD 1000 20 order2
PRINT
)raw",
R"raw(SELL:
BUY:
1000 30
)raw"},

    {"Example 3",
R"raw(BUY GFD 1000 10 order1
BUY GFD 1001 20 order2
PRINT
)raw",
R"raw(SELL:
BUY:
1001 20
1000 10
)raw"},

    {"Example 4",
R"raw(BUY GFD 1000 10 order1
SELL GFD 900 20 order2
PRINT
)raw",
R"raw(TRADE order1 1000 10 order2 900 10
SELL:
900 10
BUY:
)raw"},

    {"Example 5",
R"raw(BUY GFD 1000 10 order1
BUY GFD 1010 10 order2
SELL GFD 1000 15 order3
)raw",
R"raw(TRADE order2 1010 10 order3 1000 10
TRADE order1 1000 5 order3 1000 5
)raw"},

    {"Modify",
R"raw(BUY GFD 1000 10 order1
BUY GFD 1000 10 order2
MODIFY order1 BUY 1000 20
SELL GFD 900 20 order3
)raw",
R"raw(TRADE order2 1000 10 order3 900 10
TRADE order1 1000 10 order3 900 10
)raw"},

    {"Multiple orders",
R"raw(BUY GFD 1000 10 order1
BUY GFD 1000 15 order2
BUY GFD 900 20 order3
BUY GFD 800 15 order4
SELL GFD 1100 30 order5
SELL GFD 1200 50 order6
SELL GFD 1200 70 order7
SELL GFD 1300 60 order8
PRINT
BUY GFD 1200 160 order9
PRINT
)raw",
R"raw(SELL:
1300 60
1200 120
1100 30
BUY:
1000 25
900 20
800 15
TRADE order5 1100 30 order9 1200 30
TRADE order6 1200 50 order9 1200 50
TRADE order7 1200 70 order9 1200 70
SELL:
1300 60
BUY:
1200 10
1000 25
900 20
800 15
)raw"},

    {"Trade 1 - 2 orders at same price, full fill",
R"raw(BUY GFD 1000 10 order1
BUY GFD 1000 10 order2
MODIFY order1 BUY 1000 20
SELL GFD 900 20 order3
BUY GFD 1000 10 order1
PRINT
BUY GFD 1000 10 order2
PRINT
SELL GFD 900 20 order3
PRINT
)raw",
R"raw(TRADE order2 1000 10 order3 900 10
TRADE order1 1000 10 order3 900 10
SELL:
BUY:
1000 10
SELL:
BUY:
1000 20
TRADE order1 1000 10 order3 900 10
TRADE order2 1000 10 order3 900 10
SELL:
BUY:
)raw"},

    {"Trade 2 - 2 orders at different prices, partial fill",
R"raw(BUY GFD 1000 10 order1
BUY GFD 1010 10 order2
SELL GFD 1000 15 order3
PRINT
)raw",
R"raw(TRADE order2 1010 10 order3 1000 10
TRADE order1 1000 5 order3 1000 5
SELL:
BUY:
1000 5
)raw"},

    {"Self-match prevention test - should fully fill order2 and cancel original order1",
R"raw(BUY GFD 1000 10 order1
BUY GFD 1000 10 order2
MODIFY order1 SELL 1000 10
PRINT
)raw",
R"raw(TRADE order2 1000 10 order1 1000 10
SELL:
BUY:
)raw"},

    {"Self-match prevention test - should partially fill order2 and modify original order1",
R"raw(BUY GFD 1000 10 order1
BUY GFD 1000 5 order2
MODIFY order1 SELL 900 10
PRINT
)raw",
R"raw(TRADE order2 1000 5 order1 900 5
SELL:
900 5
BUY:
)raw"},

    {"IOC - book is empty so no matching and orders are not added to book",
R"raw(BUY IOC 1000 10 order1
SELL IOC 1000 10 order2
PRINT
)raw",
R"raw(SELL:
BUY:
)raw"},

    {"IOC - full fill, no orders left",
R"raw(BUY GFD 1000 10 order1
SELL IOC 1000 10 order2
PRINT
)raw",
R"raw(TRADE order1 1000 10 order2 1000 10
SELL:
BUY:
)raw"},

    {"IOC - full fill, order left",
R"raw(BUY GFD 1000 15 order1
SELL IOC 1000 10 order2
PRINT
)raw",
R"raw(TRADE order1 1000 10 order2 1000 10
SELL:
BUY:
1000 5
)raw"},

    {"IOC - partial fill, non-IOC order is left",
R"raw(BUY GFD 900 5 order1
BUY GFD 1000 5 order2
SELL IOC 1000 10 order3
PRINT
)raw",
R"raw(TRADE order2 1000 5 order3 1000 5
SELL:
BUY:
900 5
)raw"},

    {"IOC - full fill over multiple orders, non-IOC order is left",
R"raw(BUY GFD 900 5 order1
BUY GFD 1000 5 order2
BUY GFD 1100 5 order3
SELL IOC 1000 10 order4
PRINT
)raw",
R"raw(TRADE order3 1100 5 order4 1000 5
TRADE order2 1000 5 order4 1000 5
SELL:
BUY:
900 5
)raw"},

    {"Duplicate order id when adding",
R"raw(BUY GFD 900 5 order1
BUY GFD 900 5 order1
PRINT
)raw",
R"raw(SELL:
BUY:
900 5
)raw"},

    {"Unknown order id when cancelling",
R"raw(CANCEL unknown
PRINT
)raw",
R"raw(SELL:
BUY:
)raw"},

    {"Unknown order id when modifying",
R"raw(MODIFY unknown BUY 1000 20
PRINT
)raw",
R"raw(SELL:
BUY:
)raw"},

    {"Invalid price and qty",
R"raw(BUY GFD a 5 order1
BUY GFD 900 b order1
PRINT
)raw",
R"raw(SELL:
BUY:
)raw"},

    {"Trade - 2 sell orders at same price, full fill",
R"raw(SELL GFD 1000 10 order1
PRINT
SELL GFD 1000 10 order2
PRINT
BUY GFD 1100 20 order3
PRINT
)raw",
R"raw(SELL:
1000 10
BUY:
SELL:
1000 20
BUY:
TRADE order1 1000 10 order3 1100 10
TRADE order2 1000 10 order3 1100 10
SELL:
BUY:
)raw"},

    {"Modify queue position - should partially fill order1 since back of the queue after modify",
R"raw(BUY GFD 1000 10 order1
BUY GFD 1000 10 order2
MODIFY order1 BUY 1000 10
SELL GFD 1000 15 order3
PRINT
)raw",
R"raw(TRADE order1 1000 10 order3 1000 10
TRADE order2 1000 5 order3 1000 5
SELL:
BUY:
1000 5
)raw"},

    {"Regression: MODIFY of unknown order ID must not trade",
R"raw(SELL GFD 100 10 s1
MODIFY ghost BUY 100 5
PRINT
)raw",
R"raw(SELL:
100 10
BUY:
)raw"},

    {"Regression: duplicate order ID is rejected before matching",
R"raw(BUY GFD 100 10 a
SELL GFD 200 5 s
BUY GFD 200 8 a
PRINT
)raw",
R"raw(SELL:
200 5
BUY:
100 10
)raw"},

    {"Regression: duplicate order ID on the opposite side is rejected",
R"raw(SELL GFD 100 10 a
BUY GFD 100 10 a
PRINT
)raw",
R"raw(SELL:
100 10
BUY:
)raw"},

    {"Regression: malformed number skips only that line",
R"raw(BUY GFD abc 10 x
BUY GFD 100 10 y
PRINT
)raw",
R"raw(SELL:
BUY:
100 10
)raw"},

    {"Regression: missing field does not consume the next line",
R"raw(CANCEL
BUY GFD 100 10 y
MODIFY y BUY
PRINT
)raw",
R"raw(SELL:
BUY:
100 10
)raw"},

    {"Regression: trailing tokens reject the line",
R"raw(BUY GFD 100 10 x extra
PRINT extra
PRINT
)raw",
R"raw(SELL:
BUY:
)raw"},

    {"Regression: negative price and qty are rejected",
R"raw(BUY GFD -5 10 x
BUY GFD 100 -1 z
SELL GFD 999999 1 s
MODIFY s SELL -1 1
PRINT
)raw",
R"raw(SELL:
999999 1
BUY:
)raw"},

    {"Regression: non-numeric suffix and overflow are rejected",
R"raw(BUY GFD 100abc 10 x
BUY GFD 18446744073709551616 10 y
BUY GFD 18446744073709551615 10 z
PRINT
)raw",
R"raw(SELL:
BUY:
18446744073709551615 10
)raw"},

    {"Regression: blank lines are ignored",
R"raw(
BUY GFD 100 10 x

   
PRINT
)raw",
R"raw(SELL:
BUY:
100 10
)raw"},
};

bool check(std::string const & name, std::string const & actual, std::string const & expected)
{
    if (actual == expected)
    {
        std::cout << "OK: " << name << '\n';
        return true;
    }
    std::cout << "FAIL: " << name << "\nExpected:\n" << expected << "Actual:\n" << actual << '\n';
    return false;
}

// The consumer must stop once the queue is closed, both when it is already waiting on an
// empty queue and when values are still queued. The join() hangs if it does not.
bool test_queue_close()
{
    BlockingQueue<int> queue;
    int popped = 0;
    std::thread consumer{
        [&queue, &popped]()
        {
            int value = 0;
            while (queue.pop(value))
            {
                ++popped;
            }
        }};

    std::this_thread::sleep_for(std::chrono::milliseconds{20}); // Let the consumer block first.
    queue.push(1);
    queue.push(2);
    queue.close();
    consumer.join();

    BlockingQueue<int> empty_queue;
    empty_queue.close();
    int value = 0;
    bool const popped_from_empty = empty_queue.pop(value);

    return check("Closing the queue stops the consumer",
        std::to_string(popped) + (popped_from_empty ? " popped from empty" : ""), "2");
}

// Returns the number of failed tests.
int run_tests()
{
    int failures = 0;
    for (TestCase const & test : test_cases)
    {
        for (bool const threaded : {false, true})
        {
            std::istringstream in{test.input};
            std::ostringstream out;
            Exchange exchange{out};
            if (threaded)
            {
                run_threaded(in, exchange);
            }
            else
            {
                run(in, exchange);
            }
            std::string const name = std::string{test.name} + (threaded ? " (threaded)" : "");
            failures += not check(name, out.str(), test.expected_output);
        }
    }
    failures += not test_queue_close();

    if (failures != 0)
    {
        std::cout << failures << " test(s) failed\n";
    }
    return failures;
}

} // namespace
