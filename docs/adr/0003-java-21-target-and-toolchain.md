# ADR-0003: Java 21 language/API target, Gradle 9.9.3, local JDK 25

- Status: Accepted. The Java 21 runtime gap was closed on 2026-12-05 (M3): the full suite passed on Temurin 21.0.13 in a container
- Date: 2026-12-05
- Milestone: M0

## Context

The specification requires Java 21 and the Gradle Wrapper. The development machine, inspected on 2026-12-05, has JDK 25.0.5.1 (Temurin) and JDK 27.0.1.1 (Oracle) but no JDK 21. It has no system Gradle.

## Decision

- Compile all Java with `options.release = 21` (`javac --release 21`). The compiler then rejects any API or language feature newer than Java 21, whichever JDK runs the build.
- Use the Gradle Wrapper pinned to **9.9.3**, the current release on 2026-12-05. The distribution checksum is pinned in `gradle/wrapper/gradle-wrapper.properties` (`distributionSha256Sum`), and it was verified against the published `.sha256` when downloaded.
- Local builds run on JDK 25 (`JAVA_HOME=/Library/Java/JavaVirtualMachines/temurin-25.jdk/Contents/Home`).
- CI (`.github/workflows/ci.yml`) builds and tests on Temurin **21**, so Java 21 runtime behaviour is checked there.
- Compile with `-Xlint:all -Werror`.
- Dependency versions live in `gradle/libs.versions.toml`: JUnit 6.1.3 and AssertJ 3.27.7, the latest non-milestone releases on Maven Central on 2026-12-05.

## Alternatives considered

- *Gradle toolchains with auto-provisioning of JDK 21*: needs a toolchain resolver plugin and downloads a JDK. That is reasonable later, but `--release 21` already gives API compatibility without it.
- *Raising the baseline to Java 25*: this would contradict the specification. Not done.

## Consequences

- Local tests run on the JDK 25 runtime. Until CI has run, there is no direct evidence of behaviour on a Java 21 runtime.
- Spring Boot and other dependencies added in M2 must support Java 21, and that must be checked when they are added.
