plugins {
    application
}

tasks.withType<JavaCompile>().configureEach {
    options.release = 21
    options.compilerArgs.addAll(listOf("-Xlint:all", "-Werror"))
}

repositories {
    mavenCentral()
}

dependencies {
    implementation(project(":engine-core"))
    implementation(project(":contracts"))
    // Only Jackson: the worker is a plain JVM process with java.net.http, no Spring (ADR-0007).
    implementation(platform(libs.spring.boot.bom))
    implementation(libs.jackson.databind)

    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testImplementation(libs.assertj.core)
    testRuntimeOnly(libs.junit.platform.launcher)
}

application {
    mainClass = "dev.orchestrix.worker.WorkerMain"
    applicationName = "orchestrix-worker"
}

tasks.test {
    useJUnitPlatform()
}
