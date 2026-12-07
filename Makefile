# Plain-Makefile build for redis-lite. Needs a C++20 compiler and make (macOS or Linux), plus
# Python 3 for the integration tests and tools (standard library only; no packages to install).
#
#   make                build the server, benchmark tool and unit tests into build/
#   make test           C++ unit tests
#   make integration    end-to-end tests: real server processes, kill -9, network faults, fuzzing
#   make check          test + integration (everything that must pass)
#   make asan           unit tests under AddressSanitizer + UBSan
#   make asan-integration   the integration suite against an ASan/UBSan-built server
#   make tsan           unit tests under ThreadSanitizer
#   make bench          throughput/latency benchmarks (see docs/)
#   make demo           start a master and a replica and show replication live
#   make clean

CXX      ?= c++
BUILD    ?= build
EXTRA    ?=
CXXFLAGS ?= -O2
override CXXFLAGS += -std=c++20 -Wall -Wextra -Wpedantic -Wshadow -Wconversion -Iinclude -pthread -MMD -MP $(EXTRA)
override LDFLAGS  += -pthread $(EXTRA)

PY       ?= python3
LIB_OBJ  := $(patsubst src/%.cpp,$(BUILD)/src/%.o,$(wildcard src/*.cpp))
TEST_OBJ := $(patsubst %.cpp,$(BUILD)/%.o,$(wildcard tests/*.cpp))

SAN_ASAN := -O1 -g -fsanitize=address,undefined -fno-omit-frame-pointer
SAN_TSAN := -O1 -g -fsanitize=thread

.PHONY: all test integration check asan asan-integration tsan bench demo clean
all: $(BUILD)/redis-lite $(BUILD)/rl_tests $(BUILD)/rl-bench

$(BUILD)/libredislite.a: $(LIB_OBJ)
	ar rcs $@ $^

$(BUILD)/redis-lite: $(BUILD)/apps/server_main.o $(BUILD)/libredislite.a
	$(CXX) $^ -o $@ $(LDFLAGS)

$(BUILD)/rl-bench: $(BUILD)/apps/bench_main.o
	$(CXX) $^ -o $@ $(LDFLAGS)

$(BUILD)/rl_tests: $(TEST_OBJ) $(BUILD)/libredislite.a
	$(CXX) $^ -o $@ $(LDFLAGS)

$(BUILD)/%.o: %.cpp
	@mkdir -p $(dir $@)
	$(CXX) $(CXXFLAGS) -c $< -o $@

test: $(BUILD)/rl_tests
	./$(BUILD)/rl_tests

integration: $(BUILD)/redis-lite
	cd tests/integration && RL_BINARY="$(CURDIR)/$(BUILD)/redis-lite" $(PY) -m unittest discover -s . -p 'test_*.py'

check: test integration

asan:
	$(MAKE) test BUILD=build/asan EXTRA="$(SAN_ASAN)"

asan-integration:
	$(MAKE) build/asan/redis-lite BUILD=build/asan EXTRA="$(SAN_ASAN)"
	$(MAKE) integration BUILD=build/asan EXTRA="$(SAN_ASAN)"

tsan:
	$(MAKE) test BUILD=build/tsan EXTRA="$(SAN_TSAN)"

bench: all
	$(PY) tools/benchmark.py

demo: all
	$(PY) tools/demo.py

clean:
	rm -rf build out

-include $(wildcard $(BUILD)/*/*.d)
