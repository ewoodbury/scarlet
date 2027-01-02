.DEFAULT_GOAL := help

.PHONY: lint
lint: ## Run linting and formatting
	sbt ";checkFileLength; scalafixAll; scalafmt; scarlet-bench/checkFileLength; scarlet-bench/scalafmt"

.PHONY: test-lint
test-lint: ## Run linting without fixing
	sbt ";checkFileLength; scalafixAll --check; scalafmtCheck; scarlet-bench/checkFileLength; scarlet-bench/scalafmtCheck"

.PHONY: test
test: ## Run tests
	sbt test

.PHONY: perf-check
perf-check: ## Run the same perf smoke CI runs (checksums, published batches, layout ratios as a report)
	sbt "scarlet-bench/Test/runMain com.ewoodbury.scarlet.execution.PerfCheck"

.PHONY: test-one
test-one: ## Run a single suite: make test-one T=com.ewoodbury.scarlet.core.TestLocalActions
	sbt "scarlet-tests/testOnly $(T)"

# The spill suites and the spill bench each run in a forked JVM capped at 128 MB; the
# launcher sbt process gets 1 GB so compilation does not compete. The suites force spill
# with byte budgets and the bench asserts the file and merge counters, so a path that
# stops spilling fails on a counter. The heap cap bounds each forked process (in-memory
# Off mode and the bench digest included) but is not itself the spill oracle.
SPILL_SUITES := com.ewoodbury.scarlet.columnar.Test*Spill \
	com.ewoodbury.scarlet.columnar.TestSpillSum \
	com.ewoodbury.scarlet.columnar.TestSpillStore \
	com.ewoodbury.scarlet.columnar.TestSortMergeRuns \
	com.ewoodbury.scarlet.execution.TestRankSplitRuns \
	com.ewoodbury.scarlet.execution.TestRankSplitLongRuns \
	com.ewoodbury.scarlet.execution.TestStringSortSpill \
	com.ewoodbury.scarlet.execution.TestSelectionSort \
	com.ewoodbury.scarlet.execution.TestWideStageSpill \
	com.ewoodbury.scarlet.execution.TestWideStageSpillHeap \
	com.ewoodbury.scarlet.io.Test* \
	com.ewoodbury.scarlet.parquet.Test* \
	externaluser.TestExternalUserIo \
	externaluser.TestExternalUserParquet

# `testOnly` exits 0 on a name it cannot find, so a renamed or dropped suite would
# shrink the run silently. Raise this floor when a spill suite is added.
SPILL_SUITE_FLOOR := 28

.PHONY: test-spill
test-spill: ## Run the spill suites and bench in a forked JVM with a 128 MB heap
	@mkdir -p target; \
	sbt -J-Xmx1g "set LocalProject(\"scarlet-tests\") / Test / fork := true" "set LocalProject(\"scarlet-tests\") / Test / javaOptions ++= Seq(\"-Xmx128m\", \"-XX:+ExitOnOutOfMemoryError\", \"-Dscarlet.spill.heap=true\")" "scarlet-tests/testOnly $(SPILL_SUITES)" "scarlet-tests/Test/runMain com.ewoodbury.scarlet.execution.SpillBench" > target/test-spill.log 2>&1; \
	status=$$?; cat target/test-spill.log; \
	if [ $$status -ne 0 ]; then exit $$status; fi; \
	if grep -q "No tests to run" target/test-spill.log; then \
		echo "test-spill: the suite patterns matched no tests" >&2; exit 1; \
	fi; \
	suites=$$(sed -n 's/.*Suites: completed \([0-9][0-9]*\).*/\1/p' target/test-spill.log | tail -1); \
	case "$$suites" in ''|*[!0-9]*) suites=0 ;; esac; \
	if [ "$$suites" -lt $(SPILL_SUITE_FLOOR) ]; then \
		echo "test-spill: $$suites suites ran, wanted at least $(SPILL_SUITE_FLOOR)" >&2; exit 1; \
	fi

.PHONY: test-parity-scale
test-parity-scale: ## Run 1e5/1e6 wide parity pins (nightly/manual CI, not the PR gates)
	sbt "scarlet-tests/Test/runMain com.ewoodbury.scarlet.execution.PlanParityScale"

# Checked-query corpus (assignment 1567): every case is compared against
# DuckDB, computing the expected rows with DuckDB itself. Both suites are
# small and run in the PR gates too; this target is the nightly entry point.
.PHONY: test-corpus
test-corpus: ## Run the full checked-query corpus against DuckDB (nightly/manual CI)
	sbt "scarlet-tests/testOnly com.ewoodbury.scarlet.sql.TestCheckedQueryCorpusFast com.ewoodbury.scarlet.sql.TestCheckedQueryCorpus"

# C4 concurrency + memory-pressure stress harness (assignment 1493; nightly job 1437).
# The harness is a `main`, not a suite, and scarlet-bench sets `Test / test := {}`, so it stays
# out of the default test run and the PR gates. Run one JVM at a time. Exits 2 when any round
# records a hard failure (OOM, wrong answer, hang, unexpected error, pool or temp leak, or a
# failed health check). Defaults reproduce the C4 run I shape (1 GiB heap, torture, 50
# concurrent, seed 20269000) at the default 50% pool; set C4_POOL=85% for run I itself.
# The stress heap applies only to the forked harness JVM; the sbt JVM that compiles keeps
# C4_BUILD_HEAP, or compiling scarlet-tests runs out of heap before any query runs (NS1).
C4_BUILD_HEAP ?= 3g
C4_HEAP ?= 1g
C4_POOL ?= 50%
C4_WORKLOAD ?= torture
C4_CONCURRENCY ?= 50
C4_ROUNDS ?= 3
C4_SEED ?= 20269000
C4_TIMEOUT_SEC ?= 180
C4_TPCH_DIR ?= /workspace/checkpoint-bench/data/tpch-sf-1.0
C4_HITS_PATH ?= /workspace/checkpoint-bench/data/click/hits1m.parquet

.PHONY: stress-c4
stress-c4: ## Run the C4 concurrency + memory-pressure stress harness (not a PR gate)
	sbt -J-Xmx$(C4_BUILD_HEAP) -batch "set LocalProject(\"scarlet-bench\") / Test / fork := true" "set LocalProject(\"scarlet-bench\") / Test / javaOptions := Seq(\"-Xmx$(C4_HEAP)\", \"-Dscarlet.memory.limit=$(C4_POOL)\")" "scarlet-bench/Test/runMain com.ewoodbury.scarlet.execution.ConcurrencyMemoryStress --workload $(C4_WORKLOAD) --concurrency $(C4_CONCURRENCY) --rounds $(C4_ROUNDS) --seed $(C4_SEED) --round-timeout-sec $(C4_TIMEOUT_SEC) --tpch-dir $(C4_TPCH_DIR) --hits-path $(C4_HITS_PATH)"

# Nightly stress job (assignment 1437). Generates the data once, then runs the same
# harness at 1 GB and 2 GB heaps, one JVM at a time, spill off (the H2 spill PRs are
# not merged). Not a PR gate: only the nightly workflow and manual runs use it.
STRESS_DATA_DIR ?= target/stress-data
STRESS_HITS_ROWS ?= 1000000

.PHONY: stress-data
stress-data: ## Generate TPC-H SF1 and ClickBench hits Parquet for the nightly stress job
	sbt -J-Xmx$(C4_BUILD_HEAP) -batch "set LocalProject(\"scarlet-bench\") / Test / fork := true" "set LocalProject(\"scarlet-bench\") / Test / javaOptions := Seq(\"-Xmx2g\")" "scarlet-bench/Test/runMain com.ewoodbury.scarlet.execution.StressDataPrep --dir $(STRESS_DATA_DIR) --scale 1.0 --hits-rows $(STRESS_HITS_ROWS)"

.PHONY: stress-nightly
stress-nightly: stress-data ## Run the nightly stress job at 1 GB and 2 GB heaps (not a PR gate)
	$(MAKE) stress-c4 C4_HEAP=1g C4_TPCH_DIR=$(STRESS_DATA_DIR)/tpch-sf-1.0 C4_HITS_PATH=$(STRESS_DATA_DIR)/click/hits$(STRESS_HITS_ROWS).parquet
	$(MAKE) stress-c4 C4_HEAP=2g C4_TPCH_DIR=$(STRESS_DATA_DIR)/tpch-sf-1.0 C4_HITS_PATH=$(STRESS_DATA_DIR)/click/hits$(STRESS_HITS_ROWS).parquet

# Spill failure and fault harness (assignment 1583, H16): real disk errors, process kills,
# cancel/timeout moments and 32 concurrent queries under one shared cap. Slow, nightly only.
SPILL_FAULTS_BUILD_HEAP ?= 2g
SPILL_FAULTS_LOAD_SECONDS ?= 40

.PHONY: spill-faults
spill-faults: ## Run the spill-fault harness (nightly/manual, not a PR gate)
	@mkdir -p target
	@sbt -J-Xmx$(SPILL_FAULTS_BUILD_HEAP) -batch "export scarlet-tests/Test/fullClasspath" 2>/dev/null | tail -1 > target/spill-faults.classpath
	@SPILL_FAULTS_CLASSPATH="$$(cat target/spill-faults.classpath)" SPILL_FAULTS_LOAD_SECONDS=$(SPILL_FAULTS_LOAD_SECONDS) sbt -J-Xmx$(SPILL_FAULTS_BUILD_HEAP) -batch "scarlet-tests/Test/runMain com.ewoodbury.scarlet.execution.SpillFaults" > target/spill-faults.log 2>&1; status=$$?; cat target/spill-faults.log; exit $$status

.PHONY: help
help: ## Display this help
	@awk 'BEGIN {FS = ":.*##"; printf "\nUsage:\n  make \033[36m<target>\033[0m\n"} /^[a-zA-Z_-]+:.*?##/ { printf "  \033[36m%-20s\033[0m %s\n", $$1, $$2 } /^##@/ { printf "\n\033[1m%s\033[0m\n", substr($$0, 5) } ' $(MAKEFILE_LIST)
