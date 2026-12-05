package dev.orchestrix.engine.handler;

import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/** Immutable map from task type to its handler. Duplicate registrations are rejected. */
public final class HandlerRegistry {

    private final Map<String, TaskHandler> handlers;

    private HandlerRegistry(Map<String, TaskHandler> handlers) {
        this.handlers = handlers;
    }

    public static HandlerRegistry of(TaskHandler... handlers) {
        return of(List.of(handlers));
    }

    public static HandlerRegistry of(Collection<? extends TaskHandler> handlers) {
        Map<String, TaskHandler> byType = new LinkedHashMap<>();
        for (TaskHandler handler : handlers) {
            Objects.requireNonNull(handler, "handler");
            String type = Objects.requireNonNull(handler.type(), "handler type");
            if (byType.putIfAbsent(type, handler) != null) {
                throw new IllegalArgumentException("Duplicate handler for task type '" + type + "'");
            }
        }
        return new HandlerRegistry(Collections.unmodifiableMap(byType));
    }

    public Set<String> types() {
        return handlers.keySet();
    }

    /** All handlers in registration order, for building a derived registry. */
    public Collection<TaskHandler> handlers() {
        return handlers.values();
    }

    public TaskHandler handlerFor(String type) {
        TaskHandler handler = handlers.get(type);
        if (handler == null) {
            throw new IllegalArgumentException("No handler registered for task type '" + type + "'");
        }
        return handler;
    }
}
