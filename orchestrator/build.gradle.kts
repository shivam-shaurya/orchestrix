plugins {
    java
    alias(libs.plugins.spring.boot)
}

// Same Java 21 API target as engine-core (ADR-0003).
tasks.withType<JavaCompile>().configureEach {
    options.release = 21
    options.compilerArgs.addAll(listOf("-Xlint:all,-processing,-serial", "-Werror", "-parameters"))
}

repositories {
    mavenCentral()
}

dependencies {
    implementation(project(":engine-core"))
    implementation(project(":contracts"))
    implementation(platform(libs.spring.boot.bom))
    implementation(libs.spring.boot.starter.webmvc)
    implementation(libs.spring.boot.starter.jdbc)
    implementation(libs.spring.boot.starter.flyway)
    implementation(libs.spring.boot.starter.actuator)
    // Prometheus scrape endpoint for the orchestrix.* meters (M6).
    runtimeOnly(libs.micrometer.registry.prometheus)
    runtimeOnly(libs.flyway.database.postgresql)
    runtimeOnly(libs.postgresql)

    testImplementation(libs.spring.boot.starter.test)
    // In-JVM worker for end-to-end tests over real HTTP.
    testImplementation(project(":worker"))
    // Real PostgreSQL server process without Docker (ADR-0005).
    testImplementation(libs.embedded.postgres)
    testImplementation(platform(libs.embedded.postgres.binaries.bom))
    // Not among embedded-postgres defaults (which are amd64 only): native arm64 macOS and Linux.
    testRuntimeOnly(libs.embedded.postgres.binaries.linux.arm64)
    testRuntimeOnly(libs.embedded.postgres.binaries.darwin.arm64)
    testRuntimeOnly(libs.junit.platform.launcher)
}

tasks.test {
    useJUnitPlatform()
    testLogging {
        events("failed")
        exceptionFormat = org.gradle.api.tasks.testing.logging.TestExceptionFormat.FULL
    }
}

// Local PostgreSQL 18 for manual runs: data persists in build/dev-postgres between restarts.
tasks.register<JavaExec>("devPostgres") {
    group = "application"
    description = "Starts a local embedded PostgreSQL on port 54329 (foreground; Ctrl+C to stop)."
    classpath = sourceSets["test"].runtimeClasspath
    mainClass = "dev.orchestrix.orchestrator.support.DevPostgres"
    args(layout.buildDirectory.dir("dev-postgres").get().asFile.absolutePath)
}
