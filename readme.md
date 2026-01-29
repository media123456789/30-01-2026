# 4. Build it
mkdir build && cd build
cmake ..
make

# 5. Run it
sudo ./mt5_fast_logger 3600 100 5000
# 1. Save the file
nano mt5_fast_logger.cpp
# Paste the code above, then Ctrl+X, Y, Enter

# 2. Update the password in the file
nano mt5_fast_logger.cpp
# Find line ~290 and change "yourpassword" to your actual password

# 3. Create CMakeLists.txt
nano CMakeLists.txt



.
.
.
.
...

psql -h localhost -U trader -d trading

SELECT 
    ptp_timestamp_ns,
    ptp_timestamp_ns / 1000000000 as seconds,
    ptp_timestamp_ns % 1000000000 as nanoseconds,
    symbol,
    bid
FROM mt5_ticks 
LIMIT 5;
```

You'll see output like:
```
 ptp_timestamp_ns  |  seconds   | nanoseconds | symbol |   bid
-------------------+------------+-------------+--------+---------
 1738268745123456789 | 1738268745 | 123456789  | XAUUSD | 2030.50