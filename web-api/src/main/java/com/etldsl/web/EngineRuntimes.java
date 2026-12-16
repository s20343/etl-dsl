package com.etldsl.web;

import com.etldsl.backend.Backend;
import jakarta.annotation.PreDestroy;
import java.io.IOException;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.ServiceLoader;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
final class EngineRuntimes {
    private final Map<String, EngineLoader> loaders = new LinkedHashMap<>();

    EngineRuntimes(@Value("${etl.web.repository:.}") String repo) throws IOException {
        var root = Path.of(repo).toAbsolutePath().normalize();
        for (String backend : List.of("hop", "spark")) {
            var target = root.resolve("backend-" + backend).resolve("target");
            if (!Files.isDirectory(target.resolve("runtime"))) continue;
            var urls = new ArrayList<URL>();
            try (var jars = Files.list(target)) {
                var adapter = jars.filter(path -> path.getFileName().toString().matches("backend-" + backend
                        + "-[0-9].*\\.jar") && !path.getFileName().toString().endsWith("-sources.jar")
                        && !path.getFileName().toString().endsWith("-javadoc.jar")).sorted().findFirst();
                if (adapter.isEmpty()) continue;
                urls.add(adapter.get().toUri().toURL());
            }
            try (var jars = Files.list(target.resolve("runtime"))) {
                for (var jar : jars.filter(path -> path.toString().endsWith(".jar")).sorted().toList()) {
                    urls.add(jar.toUri().toURL());
                }
            }
            loaders.put(backend, new EngineLoader(urls.toArray(URL[]::new)));
        }
    }

    record Capabilities(String id, boolean available, boolean validate, boolean preview, boolean execute,
                        boolean nativeExport) {}

    List<Capabilities> capabilities() {
        return List.of("hop", "spark").stream().map(id -> new Capabilities(id, loaders.containsKey(id),
                true, true, true, id.equals("hop"))).toList();
    }

    @FunctionalInterface interface Operation<T> { T run(Backend backend) throws Exception; }

    <T> T using(String name, Operation<T> operation) throws Exception {
        if (name == null) return operation.run(null);
        if (!name.equals("hop") && !name.equals("spark")) {
            throw new ApiFailure(400, "INVALID_BACKEND", "Choose hop or spark.");
        }
        var loader = loaders.get(name);
        if (loader == null) throw new ApiFailure(503, "BACKEND_UNAVAILABLE", "The requested backend runtime is unavailable.");
        var thread = Thread.currentThread();
        var previous = thread.getContextClassLoader();
        thread.setContextClassLoader(loader);
        try {
            var backend = ServiceLoader.load(Backend.class, loader).findFirst().orElseThrow(() ->
                    new ApiFailure(503, "BACKEND_UNAVAILABLE", "The requested backend provider is unavailable."));
            return operation.run(backend);
        } finally {
            thread.setContextClassLoader(previous);
        }
    }

    @PreDestroy void close() throws IOException {
        for (var loader : loaders.values()) loader.close();
    }

    private static final class EngineLoader extends URLClassLoader {
        EngineLoader(URL[] urls) { super(urls, ClassLoader.getPlatformClassLoader()); }

        @Override protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
            if (name.startsWith("org.postgresql.") || name.startsWith("com.etldsl.")
                    && !name.startsWith("com.etldsl.hop.") && !name.startsWith("com.etldsl.spark.")) {
                return Backend.class.getClassLoader().loadClass(name);
            }
            return super.loadClass(name, resolve);
        }
    }
}
