plugins {
    java
}

// Multi-process tests: the orchestrator boot jar and worker distribution run as separate JVMs
// against a real PostgreSQL server (embedded binaries, ADR-0005/ADR-0007).
tasks.withType<JavaCompile>().configureEach {
    options.release = 21
    options.compilerArgs.addAll(listOf("-Xlint:all", "-Werror"))
}

repositories {
    mavenCentral()
}

dependencies {
    testImplementation(platform(libs.spring.boot.bom))
    testImplementation(libs.jackson.databind)
    testImplementation(libs.postgresql)
    testImplementation(libs.embedded.postgres)
    testImplementation(platform(libs.embedded.postgres.binaries.bom))
    // Not among embedded-postgres defaults (which are amd64 only): native arm64 macOS and Linux.
    testRuntimeOnly(libs.embedded.postgres.binaries.linux.arm64)
    testRuntimeOnly(libs.embedded.postgres.binaries.darwin.arm64)
    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testImplementation(libs.assertj.core)
    testRuntimeOnly(libs.junit.platform.launcher)
}

evaluationDependsOn(":orchestrator")
evaluationDependsOn(":worker")

val orchestratorJar = project(":orchestrator").tasks.named<Jar>("bootJar").flatMap { it.archiveFile }
val workerLib = project(":worker").layout.buildDirectory.dir("install/orchestrix-worker/lib")

tasks.test {
    useJUnitPlatform()
    dependsOn(":orchestrator:bootJar", ":worker:installDist")
    inputs.file(orchestratorJar)
    inputs.dir(workerLib)
    systemProperty("orchestrix.it.orchestratorJar", orchestratorJar.get().asFile.absolutePath)
    systemProperty("orchestrix.it.workerLib", workerLib.get().asFile.absolutePath)
    systemProperty("orchestrix.it.logDir", layout.buildDirectory.dir("it-logs").get().asFile.absolutePath)
    testLogging {
        events("failed")
        exceptionFormat = org.gradle.api.tasks.testing.logging.TestExceptionFormat.FULL
    }
}
