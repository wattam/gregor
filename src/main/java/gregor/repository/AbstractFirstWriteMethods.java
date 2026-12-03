package gregor.repository;

import org.springframework.util.Assert;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

public abstract class AbstractFirstWriteMethods<T> implements FirstWriteMethods<T> {

    protected abstract Optional<T> write(T entity);

    @Override
    public <S extends T> S save(S entity) {
        return this.writeRequired(entity);
    }

    @Override
    public <S extends T> S insert(S entity) {
        return this.writeRequired(entity);
    }

    @Override
    public <S extends T> List<S> saveAll(Iterable<S> entities) {
        return this.writeAll(entities);
    }

    @Override
    public <S extends T> List<S> insert(Iterable<S> entities) {
        return this.writeAll(entities);
    }

    @Override
    public void insertIfAbsent(T entity) {
        this.writeChecked(entity);
    }

    private Optional<T> writeChecked(T entity) {
        Assert.notNull(entity, "Entity must not be null");
        return this.write(entity);
    }

    @SuppressWarnings("unchecked")
    private <S extends T> S writeRequired(S entity) {
        // Both implementations write final records, so S cannot be a narrower type.
        return (S) this.writeChecked(entity).orElseThrow(() -> new IllegalStateException("Dead-letter occurrence expired"));
    }

    private <S extends T> List<S> writeAll(Iterable<S> entities) {
        Assert.notNull(entities, "The given Iterable of entities must not be null");
        List<S> storedEntities = new ArrayList<>();
        for (S entity : entities) {
            storedEntities.add(this.writeRequired(entity));
        }
        return storedEntities;
    }
}
