plugins {
    java
}

// Benchmark harness (M6). Starts an embedded PostgreSQL 18 server, the orchestrator boot jar and
// N worker JVMs as separate processes, drives workloads over the public API and measures from the
// database. Not part of `./gradlew build`'s test run; invoke `:benchmarks:bench`.
tasks.withType<JavaCompile>().configureEach {
    options.release = 21
    options.compilerArgs.addAll(listOf("-Xlint:all", "-Werror"))
}

repositories {
    mavenCentral()
}

dependencies {
    implementation(project(":engine-core"))
    implementation(platform(libs.spring.boot.bom))
    implementation(libs.jackson.databind)
    implementation(libs.postgresql)
    implementation(libs.embedded.postgres)
    implementation(platform(libs.embedded.postgres.binaries.bom))
    runtimeOnly(libs.embedded.postgres.binaries.linux.arm64)
    runtimeOnly(libs.embedded.postgres.binaries.darwin.arm64)
}

evaluationDependsOn(":orchestrator")
evaluationDependsOn(":worker")

val orchestratorJar = project(":orchestrator").tasks.named<Jar>("bootJar").flatMap { it.archiveFile }
val workerLib = project(":worker").layout.buildDirectory.dir("install/orchestrix-worker/lib")

fun registerBench(name: String, suite: String, desc: String) = tasks.register<JavaExec>(name) {
    group = "verification"
    description = desc
    dependsOn(":orchestrator:bootJar", ":worker:installDist")
    classpath = sourceSets["main"].runtimeClasspath
    mainClass = "dev.orchestrix.bench.BenchMain"
    maxHeapSize = "512m"
    systemProperty("orchestrix.bench.orchestratorJar", orchestratorJar.get().asFile.absolutePath)
    systemProperty("orchestrix.bench.workerLib", workerLib.get().asFile.absolutePath)
    val scenarios = providers.gradleProperty("scenarios").orElse("")
    val out = providers.gradleProperty("out").orElse(rootProject.layout.projectDirectory.dir("benchmarks/results").asFile.absolutePath)
    val seed = providers.gradleProperty("seed").orElse("20261205")
    // -Pdurable=true: fsync and synchronous_commit on (the embedded server's defaults are off)
    systemProperty("orchestrix.bench.durable", providers.gradleProperty("durable").orElse("false").get())
    argumentProviders.add(CommandLineArgumentProvider {
        listOf("--suite", suite, "--out", out.get(), "--seed", seed.get()) +
            (if (scenarios.get().isBlank()) emptyList() else listOf("--scenarios", scenarios.get()))
    })
}

registerBench("bench", "full", "Runs the full benchmark suite (~10 min). -Pscenarios=a,b to select, -Pout=dir, -Pseed=n, -Pdurable=true.")
registerBench("benchSmoke", "quick", "Runs a small version of every scenario to check the harness (~3 min).")
