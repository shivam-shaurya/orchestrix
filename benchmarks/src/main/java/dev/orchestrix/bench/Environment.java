package dev.orchestrix.bench;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/** Facts about the machine and software a benchmark ran on, recorded with every result set. */
final class Environment {

    private Environment() {}

    static Map<String, Object> capture() {
        Map<String, Object> env = new LinkedHashMap<>();
        env.put("os.name", System.getProperty("os.name"));
        env.put("os.version", System.getProperty("os.version"));
        env.put("os.arch", System.getProperty("os.arch"));
        env.put("availableProcessors", Runtime.getRuntime().availableProcessors());
        env.put("java.runtime.version", System.getProperty("java.runtime.version"));
        env.put("java.vm.name", System.getProperty("java.vm.name"));
        if (System.getProperty("os.name").toLowerCase().contains("mac")) {
            env.put("cpu", run("sysctl", "-n", "machdep.cpu.brand_string"));
            env.put("hw.model", run("sysctl", "-n", "hw.model"));
            env.put("memoryBytes", run("sysctl", "-n", "hw.memsize"));
            env.put("productVersion", run("sw_vers", "-productVersion"));
        } else {
            env.put("cpu", run("sh", "-c", "grep -m1 'model name' /proc/cpuinfo || uname -m"));
            env.put("memory", run("sh", "-c", "grep MemTotal /proc/meminfo"));
        }
        env.put("gitCommit", run("git", "rev-parse", "--short", "HEAD"));
        env.put("gitDirty", run("sh", "-c", "git status --porcelain | wc -l"));
        return env;
    }

    static String run(String... command) {
        try {
            Process p = new ProcessBuilder(List.of(command)).redirectErrorStream(true).start();
            String out = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8).trim();
            p.waitFor(10, TimeUnit.SECONDS);
            return p.exitValue() == 0 ? out : "unavailable (" + out.lines().findFirst().orElse("exit " + p.exitValue()) + ")";
        } catch (IOException e) {
            return "unavailable (" + e.getMessage() + ")";
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return "unavailable (interrupted)";
        }
    }
}
