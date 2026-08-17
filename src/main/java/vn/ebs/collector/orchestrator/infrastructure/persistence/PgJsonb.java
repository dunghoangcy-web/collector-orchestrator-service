package vn.ebs.collector.orchestrator.infrastructure.persistence;

import org.postgresql.util.PGobject;

import java.sql.SQLException;

public final class PgJsonb {

    private PgJsonb() {
    }

    public static PGobject of(String json) {
        PGobject object = new PGobject();
        object.setType("jsonb");
        try {
            object.setValue(json);
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
        return object;
    }
}
