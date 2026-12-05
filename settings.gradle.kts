rootProject.name = "orchestrix"

// Modules are added at the milestone that first needs them (ADR-0002, ADR-0005, ADR-0007).
include("engine-core")
include("contracts")
include("orchestrator")
include("worker")
include("integration-tests")
// M6: benchmark harness (real processes, real PostgreSQL); results in benchmarks/results/.
include("benchmarks")
