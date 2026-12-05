package dev.orchestrix.orchestrator.definition;

import dev.orchestrix.engine.dag.DagValidator;
import dev.orchestrix.engine.dag.TaskDefinition;
import dev.orchestrix.engine.dag.ValidatedDag;
import dev.orchestrix.engine.dag.WorkflowDefinition;
import dev.orchestrix.orchestrator.config.JsonCodec;
import dev.orchestrix.orchestrator.error.ConflictException;
import dev.orchestrix.orchestrator.error.NotFoundException;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

/**
 * Immutable, versioned workflow definitions. Rows are never updated (a database trigger enforces
 * it), so parsed definitions and their validated DAGs are cached by id without invalidation.
 */
@Repository
public class DefinitionStore {

    private static final String COLUMNS = "id, definition::text AS definition, created_at";

    private final JdbcTemplate jdbc;
    private final JsonCodec json;
    private final Map<Long, StoredDefinition> byId = new ConcurrentHashMap<>();
    private final Map<Long, ValidatedDag> dags = new ConcurrentHashMap<>();

    public DefinitionStore(JdbcTemplate jdbc, JsonCodec json) {
        this.jdbc = jdbc;
        this.json = json;
    }

    public record RegisterResult(StoredDefinition definition, boolean created) {}

    /**
     * Stores an already-validated definition. Re-registering an identical definition under the same
     * name and version returns the stored one; a different definition under that name and version
     * is a conflict, because versions are immutable.
     */
    public RegisterResult register(WorkflowDefinition definition) {
        List<StoredDefinition> inserted = jdbc.query(
                "INSERT INTO workflow_definitions (name, version, definition) VALUES (?, ?, ?::jsonb) "
                        + "ON CONFLICT (name, version) DO NOTHING RETURNING " + COLUMNS,
                this::map, definition.name(), definition.version(), json.write(definition));
        if (!inserted.isEmpty()) {
            return new RegisterResult(cache(inserted.get(0)), true);
        }
        StoredDefinition existing = find(definition.name(), definition.version())
                .orElseThrow(() -> new IllegalStateException("definition vanished after conflict"));
        if (!existing.definition().equals(definition)) {
            throw new ConflictException("workflow " + definition.name() + " v" + definition.version()
                    + " already exists with different content; register a new version");
        }
        return new RegisterResult(existing, false);
    }

    /** Exact version, or the highest version when {@code version} is null. */
    public Optional<StoredDefinition> find(String name, Integer version) {
        List<StoredDefinition> rows = version == null
                ? jdbc.query("SELECT " + COLUMNS + " FROM workflow_definitions WHERE name = ? ORDER BY version DESC LIMIT 1",
                        this::map, name)
                : jdbc.query("SELECT " + COLUMNS + " FROM workflow_definitions WHERE name = ? AND version = ?",
                        this::map, name, version);
        return rows.stream().findFirst().map(this::cache);
    }

    public StoredDefinition get(long id) {
        StoredDefinition cached = byId.get(id);
        if (cached != null) {
            return cached;
        }
        return jdbc.query("SELECT " + COLUMNS + " FROM workflow_definitions WHERE id = ?", this::map, id)
                .stream().findFirst().map(this::cache)
                .orElseThrow(() -> new NotFoundException("workflow definition " + id + " not found"));
    }

    public List<StoredDefinition> list() {
        return jdbc.query("SELECT " + COLUMNS + " FROM workflow_definitions ORDER BY name, version", this::map);
    }

    /**
     * The DAG of a stored definition. Validated structurally only (types are taken from the
     * definition itself): handler availability was checked at registration and is checked again
     * when a task is executed.
     */
    public ValidatedDag dag(long definitionId) {
        return dags.computeIfAbsent(definitionId, id -> {
            WorkflowDefinition definition = get(id).definition();
            var types = definition.tasks().stream().map(TaskDefinition::type).collect(Collectors.toSet());
            return new DagValidator(types, Integer.MAX_VALUE).validate(definition);
        });
    }

    private StoredDefinition cache(StoredDefinition definition) {
        byId.putIfAbsent(definition.id(), definition);
        return definition;
    }

    private StoredDefinition map(ResultSet rs, int row) throws SQLException {
        return new StoredDefinition(
                rs.getLong("id"),
                json.read(rs.getString("definition"), WorkflowDefinition.class),
                rs.getObject("created_at", OffsetDateTime.class).toInstant());
    }
}
