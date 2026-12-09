CXX := g++
CXXFLAGS := -std=c++17 -Wall -Wextra -pedantic -g
LDLIBS := -lgtest_main -lgtest -pthread

TSANFLAGS := -O1 -fsanitize=thread -fno-omit-frame-pointer

TESTS := circular_buffer_test
TSAN_TESTS := $(addsuffix _tsan,$(TESTS))

.PHONY: all test tsan clean
.PHONY: $(addprefix run-,$(TESTS))
.PHONY: $(addprefix run-,$(TSAN_TESTS))

all: $(TESTS)

# Build individual test executables.
$(TESTS): %: %.cpp
	$(CXX) $(CXXFLAGS) -MMD -MP $< -o $@ $(LDLIBS)

# Build ThreadSanitizer test executables.
$(TSAN_TESTS): %_tsan: %.cpp
	$(CXX) $(CXXFLAGS) $(TSANFLAGS) -MMD -MP $< -o $@ $(LDLIBS)

# Build and run all normal tests.
test: $(addprefix run-,$(TESTS))

# Build and run all ThreadSanitizer tests.
tsan: $(addprefix run-,$(TSAN_TESTS))

# Build and run an individual normal test executable.
$(addprefix run-,$(TESTS)): run-%: %
	./$<

# Build and run an individual ThreadSanitizer executable.
$(addprefix run-,$(TSAN_TESTS)): run-%: %
	TSAN_OPTIONS=halt_on_error=1 ./$<

# Remove generated files.
clean:
	rm -f $(TESTS) $(TSAN_TESTS)
	rm -f $(addsuffix .d,$(TESTS))
	rm -f $(addsuffix .d,$(TSAN_TESTS))

# Automatically track header dependencies.
-include $(addsuffix .d,$(TESTS))
-include $(addsuffix .d,$(TSAN_TESTS))
