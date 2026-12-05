plugins {
    `java-library`
}

// Worker protocol DTOs shared by orchestrator and worker. No dependencies: plain records.
tasks.withType<JavaCompile>().configureEach {
    options.release = 21
    options.compilerArgs.addAll(listOf("-Xlint:all", "-Werror"))
}
