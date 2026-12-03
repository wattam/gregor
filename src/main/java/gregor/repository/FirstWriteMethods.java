package gregor.repository;

import java.util.List;

public interface FirstWriteMethods<T> {

    @SuppressWarnings("unused")
    <S extends T> S save(S entity);

    <S extends T> S insert(S entity);

    @SuppressWarnings("unused")
    <S extends T> List<S> saveAll(Iterable<S> entities);

    <S extends T> List<S> insert(Iterable<S> entities);

    void insertIfAbsent(T entity);
}
