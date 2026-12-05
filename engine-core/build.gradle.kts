plugins {
    `java-library`
}

// Compile against the Java 21 platform API regardless of the JDK running Gradle (ADR-0003).
tasks.withType<JavaCompile>().configureEach {
    options.release = 21
    options.compilerArgs.addAll(listOf("-Xlint:all", "-Werror"))
}

repositories {
    mavenCentral()
}

dependencies {
    // engine-core is the pure domain: no Spring, SQL or serialization dependencies.
    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testImplementation(libs.assertj.core)
    testRuntimeOnly(libs.junit.platform.launcher)
}

tasks.test {
    useJUnitPlatform()
    testLogging {
        events("failed")
        showStandardStreams = false
    }
}

// Bounded, synthetic local demo of the order-fulfillment DAG (M1).
tasks.register<JavaExec>("runLocalDemo") {
    group = "application"
    description = "Runs the synthetic order-fulfillment DAG on the in-memory local executor."
    classpath = sourceSets["main"].runtimeClasspath
    mainClass = "dev.orchestrix.engine.demo.OrderFulfillmentDemo"
}
