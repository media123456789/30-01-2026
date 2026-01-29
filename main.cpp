#include <iostream>
#include <thread>
#include <atomic>
#include <vector>
#include <chrono>
#include <time.h>
#include <string>
#include <cstring>
#include <pqxx/pqxx>
#include <sched.h>
#include <pthread.h>
#include <sys/mman.h>

template<typename T, size_t Size>
class LockFreeRingBuffer {
private:
    T buffer[Size];
    std::atomic<size_t> write_pos{0};
    std::atomic<size_t> read_pos{0};
    
public:
    bool push(const T& item) {
        size_t current_write = write_pos.load(std::memory_order_relaxed);
        size_t next_write = (current_write + 1) % Size;
        
        if (next_write == read_pos.load(std::memory_order_acquire)) {
            return false; // Buffer full
        }
        
        buffer[current_write] = item;
        write_pos.store(next_write, std::memory_order_release);
        return true;
    }
    
    bool pop(T& item) {
        size_t current_read = read_pos.load(std::memory_order_relaxed);
        
        if (current_read == write_pos.load(std::memory_order_acquire)) {
            return false; // Buffer empty
        }
        
        item = buffer[current_read];
        read_pos.store((current_read + 1) % Size, std::memory_order_release);
        return true;
    }
    
    size_t size() const {
        size_t w = write_pos.load(std::memory_order_relaxed);
        size_t r = read_pos.load(std::memory_order_relaxed);
        return (w >= r) ? (w - r) : (Size - r + w);
    }
};

// Optimized tick data structure (cache-line aligned)
struct alignas(64) TickData {
    uint64_t ptp_timestamp_ns;    // PTP timestamp in NANOSECONDS
    int64_t mt5_timestamp_ms;     // MT5 timestamp in milliseconds
    double bid;
    double ask;
    int32_t volume;
    char symbol[16];
    
    TickData() : ptp_timestamp_ns(0), mt5_timestamp_ms(0), 
                 bid(0.0), ask(0.0), volume(0) {
        memset(symbol, 0, 16);
    }
};

// Fast PTP timestamp (inlined for speed) - NANOSECOND PRECISION
static inline uint64_t get_ptp_timestamp_ns() {
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    return static_cast<uint64_t>(ts.tv_sec) * 1000000000ULL + ts.tv_nsec;
}

// Pin thread to specific CPU core
void pin_to_core(int core_id) {
    cpu_set_t cpuset;
    CPU_ZERO(&cpuset);
    CPU_SET(core_id, &cpuset);
    pthread_t current_thread = pthread_self();
    pthread_setaffinity_np(current_thread, sizeof(cpu_set_t), &cpuset);
    std::cout << "Thread pinned to core " << core_id << std::endl;
}

// Set thread priority to real-time
void set_realtime_priority() {
    struct sched_param param;
    param.sched_priority = sched_get_priority_max(SCHED_FIFO);
    if (pthread_setschedparam(pthread_self(), SCHED_FIFO, &param) == 0) {
        std::cout << "Real-time priority set successfully" << std::endl;
    }
}

// Lock memory to prevent swapping (critical for latency)
void lock_memory() {
    if (mlockall(MCL_CURRENT | MCL_FUTURE) == 0) {
        std::cout << "Memory locked successfully" << std::endl;
    } else {
        std::cerr << "Warning: Could not lock memory (run with sudo)" << std::endl;
    }
}

// Fast database writer
class FastDatabaseWriter {
private:
    std::unique_ptr<pqxx::connection> conn;
    std::string table_name;
    
public:
    FastDatabaseWriter(const std::string& connection_string, 
                       const std::string& table = "mt5_ticks") 
        : table_name(table) {
        conn = std::make_unique<pqxx::connection>(connection_string);
        if (!conn->is_open()) {
            throw std::runtime_error("Database connection failed");
        }
        create_table();
    }
    
    void create_table() {
        try {
            pqxx::work txn(*conn);
            
            txn.exec(
                "CREATE TABLE IF NOT EXISTS " + table_name + " ("
                "id BIGSERIAL PRIMARY KEY, "
                "ptp_timestamp_ns BIGINT NOT NULL, "  // NANOSECONDS!
                "mt5_timestamp_ms BIGINT NOT NULL, "
                "symbol VARCHAR(16) NOT NULL, "
                "bid DECIMAL(18, 8) NOT NULL, "
                "ask DECIMAL(18, 8) NOT NULL, "
                "volume INTEGER"
                ")"
            );
            
            // Create indexes
            txn.exec("CREATE INDEX IF NOT EXISTS idx_ptp_ns ON " + table_name + " (ptp_timestamp_ns)");
            txn.exec("CREATE INDEX IF NOT EXISTS idx_symbol ON " + table_name + " (symbol)");
            
            txn.commit();
            std::cout << "Table created successfully with nanosecond timestamp support" << std::endl;
        } catch (const std::exception &e) {
            std::cerr << "Table creation error: " << e.what() << std::endl;
        }
    }
    
    // Ultra-fast batch insert using COPY
    void batch_insert_copy(const std::vector<TickData>& ticks) {
        if (ticks.empty()) return;
        
        try {
            pqxx::work txn(*conn);
            
            pqxx::stream_to stream(txn, table_name, 
                std::vector<std::string>{"ptp_timestamp_ns", "mt5_timestamp_ms", 
                                        "symbol", "bid", "ask", "volume"});
            
            for (const auto& tick : ticks) {
                stream << std::make_tuple(
                    tick.ptp_timestamp_ns,
                    tick.mt5_timestamp_ms,
                    std::string(tick.symbol),
                    tick.bid,
                    tick.ask,
                    tick.volume
                );
            }
            
            stream.complete();
            txn.commit();
        } catch (const std::exception &e) {
            std::cerr << "Batch insert error: " << e.what() << std::endl;
        }
    }
    
    ~FastDatabaseWriter() {
        if (conn) conn->disconnect();
    }
};

// MT5 API simulation - REPLACE WITH REAL MT5 API
struct MT5Tick {
    int64_t time_ms;
    double bid;
    double ask;
    int32_t volume;
};

bool get_mt5_tick(const char* symbol, MT5Tick& tick) {
    // REPLACE THIS WITH ACTUAL MT5 API CALL
    // For example, if using MetaTrader5 Python library via C++ wrapper:
    // return MT5_GetTick(symbol, &tick);
    
    auto now = std::chrono::system_clock::now();
    tick.time_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
        now.time_since_epoch()).count();
    tick.bid = 2030.50 + (rand() % 100) * 0.01;
    tick.ask = tick.bid + 0.50;
    tick.volume = rand() % 1000;
    return true;
}

// Ultra-fast data collection thread
void fast_collection_thread(
    const char* symbol,
    LockFreeRingBuffer<TickData, 1048576>& ring_buffer,
    std::atomic<bool>& running,
    std::atomic<uint64_t>& tick_count,
    int sample_interval_us = 100)
{
    pin_to_core(0);
    set_realtime_priority();
    
    std::cout << "Fast collection thread started for " << symbol << std::endl;
    std::cout << "Capturing PTP timestamps with NANOSECOND precision" << std::endl;
    
    TickData tick_data;
    std::strncpy(tick_data.symbol, symbol, 15);
    tick_data.symbol[15] = '\0';
    
    MT5Tick mt5_tick;
    uint64_t local_count = 0;
    
    while (running.load(std::memory_order_relaxed)) {
        // Get PTP timestamp in NANOSECONDS
        uint64_t ptp_ns = get_ptp_timestamp_ns();
        
        if (get_mt5_tick(symbol, mt5_tick)) {
            tick_data.ptp_timestamp_ns = ptp_ns;
            tick_data.mt5_timestamp_ms = mt5_tick.time_ms;
            tick_data.bid = mt5_tick.bid;
            tick_data.ask = mt5_tick.ask;
            tick_data.volume = mt5_tick.volume;
            
            if (!ring_buffer.push(tick_data)) {
                static uint64_t drop_count = 0;
                if (++drop_count % 10000 == 0) {
                    std::cerr << "Warning: Dropped " << drop_count << " ticks (buffer full)" << std::endl;
                }
            } else {
                local_count++;
            }
        }
        
        if (sample_interval_us > 0) {
            struct timespec req = {0, sample_interval_us * 1000L};
            nanosleep(&req, nullptr);
        }
    }
    
    tick_count.store(local_count, std::memory_order_release);
    std::cout << "Collection thread stopped. Collected " << local_count << " ticks" << std::endl;
}

// Ultra-fast database writing thread
void fast_writing_thread(
    LockFreeRingBuffer<TickData, 1048576>& ring_buffer,
    std::atomic<bool>& running,
    const std::string& db_connection,
    size_t batch_size = 5000)
{
    pin_to_core(1);
    
    FastDatabaseWriter db_writer(db_connection);
    std::vector<TickData> batch;
    batch.reserve(batch_size);
    
    std::cout << "Fast writing thread started (batch size: " << batch_size << ")" << std::endl;
    
    uint64_t total_written = 0;
    TickData tick;
    
    auto last_write = std::chrono::steady_clock::now();
    const auto write_interval = std::chrono::milliseconds(100);
    
    while (running.load(std::memory_order_relaxed) || ring_buffer.size() > 0) {
        while (batch.size() < batch_size && ring_buffer.pop(tick)) {
            batch.push_back(tick);
        }
        
        auto now = std::chrono::steady_clock::now();
        
        if (batch.size() >= batch_size || 
            (batch.size() > 0 && (now - last_write) >= write_interval)) {
            
            db_writer.batch_insert_copy(batch);
            total_written += batch.size();
            
            if (total_written % 50000 == 0) {
                std::cout << "Written " << total_written << " ticks (buffer: " 
                         << ring_buffer.size() << ")" << std::endl;
            }
            
            batch.clear();
            last_write = now;
        } else {
            std::this_thread::sleep_for(std::chrono::microseconds(100));
        }
    }
    
    if (!batch.empty()) {
        db_writer.batch_insert_copy(batch);
        total_written += batch.size();
    }
    
    std::cout << "Writing thread stopped. Total written: " << total_written << std::endl;
}

// Statistics thread
void stats_thread(
    LockFreeRingBuffer<TickData, 1048576>& ring_buffer,
    std::atomic<bool>& running,
    std::atomic<uint64_t>& tick_count)
{
    uint64_t last_count = 0;
    
    while (running.load(std::memory_order_relaxed)) {
        std::this_thread::sleep_for(std::chrono::seconds(5));
        
        uint64_t current_count = tick_count.load(std::memory_order_relaxed);
        uint64_t rate = (current_count - last_count) / 5;
        
        std::cout << "Stats: Buffer=" << ring_buffer.size() 
                 << " | Rate=" << rate << " ticks/sec"
                 << " | Total=" << current_count << std::endl;
        
        last_count = current_count;
    }
}

int main(int argc, char* argv[]) {
    const char* symbol = "XAUUSD";
    int duration_seconds = 3600;
    int sample_interval_us = 100;
    size_t batch_size = 5000;
    
    // CHANGE THIS TO YOUR DATABASE PASSWORD
    std::string db_connection = 
        "host=localhost port=5432 dbname=trading user=trader password=yourpassword";
    
    if (argc > 1) duration_seconds = std::atoi(argv[1]);
    if (argc > 2) sample_interval_us = std::atoi(argv[2]);
    if (argc > 3) batch_size = std::atoi(argv[3]);
    
    std::cout << "=== Ultra-Fast MT5 PTP Logger (NANOSECOND PRECISION) ===" << std::endl;
    std::cout << "Symbol: " << symbol << std::endl;
    std::cout << "Duration: " << duration_seconds << " seconds" << std::endl;
    std::cout << "Sample interval: " << sample_interval_us << " μs" << std::endl;
    std::cout << "Expected rate: " << (1000000 / sample_interval_us) << " ticks/sec" << std::endl;
    std::cout << "Batch size: " << batch_size << std::endl;
    std::cout << "Timestamp precision: NANOSECONDS (for CME comparison)" << std::endl;
    
    lock_memory();
    
    LockFreeRingBuffer<TickData, 1048576> ring_buffer;
    std::atomic<bool> running{true};
    std::atomic<uint64_t> tick_count{0};
    
    std::thread collector(fast_collection_thread, symbol, 
                         std::ref(ring_buffer), std::ref(running), 
                         std::ref(tick_count), sample_interval_us);
    
    std::thread writer(fast_writing_thread, std::ref(ring_buffer), 
                      std::ref(running), db_connection, batch_size);
    
    std::thread stats(stats_thread, std::ref(ring_buffer), 
                     std::ref(running), std::ref(tick_count));
    
    std::this_thread::sleep_for(std::chrono::seconds(duration_seconds));
    
    std::cout << "\nStopping data collection..." << std::endl;
    running.store(false, std::memory_order_release);
    
    collector.join();
    writer.join();
    stats.join();
    
    std::cout << "All threads stopped. Exiting." << std::endl;
    
    return 0;
}