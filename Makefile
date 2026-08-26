# Needs a JDK, a C++17 compiler and cmake. Nothing else.

JAVA_SRC  := $(shell find java/src -name '*.java')
JAVA_TEST := $(shell find java/test -name '*.java')
BUILD     := build
JAVAC     ?= javac
JAVA      ?= java
JFLAGS    ?= -Xlint:all

.PHONY: all build java cpp test test-java test-cpp cross-check cluster stop demo bench clean

all: build

build: java cpp

# java nodes -> build/java
java: $(BUILD)/java/.stamp

$(BUILD)/java/.stamp: $(JAVA_SRC)
	@mkdir -p $(BUILD)/java
	$(JAVAC) $(JFLAGS) -d $(BUILD)/java $(JAVA_SRC)
	@touch $@

# client, cli, bench, tests -> build/cpp
cpp:
	@cmake -S cpp -B $(BUILD)/cpp -DCMAKE_BUILD_TYPE=Release > /dev/null
	@cmake --build $(BUILD)/cpp -j

# everything
test: test-java test-cpp cross-check

test-java: java
	@mkdir -p $(BUILD)/test
	$(JAVAC) -d $(BUILD)/test -cp $(BUILD)/java $(JAVA_TEST)
	$(JAVA) -cp $(BUILD)/java:$(BUILD)/test dkv.TestRunner

test-cpp: cpp
	@$(BUILD)/cpp/dkv_tests

# check both rings route keys the same way
cross-check: java cpp
	@./scripts/cross_check.sh

# local cluster
cluster: java
	@./scripts/run_cluster.sh 3 7101

stop:
	@./scripts/stop_cluster.sh

# kill a node and watch what happens
demo: build
	@./scripts/demo.sh

# load against a running cluster
bench: cpp
	@$(BUILD)/cpp/dkvbench --peers n1=127.0.0.1:7101,n2=127.0.0.1:7102,n3=127.0.0.1:7103 \
		--threads 8 --duration 10 --read-pct 50

clean:
	rm -rf $(BUILD) data logs run
