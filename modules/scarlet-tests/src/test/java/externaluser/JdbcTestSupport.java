package externaluser;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.math.BigDecimal;
import java.sql.Date;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.Time;
import java.sql.Timestamp;
import java.util.Arrays;
import java.util.Calendar;

/**
 * A dependency-free in-memory {@link ResultSet} stub for the JDBC adapter tests. Only the methods
 * the adapter uses are implemented; the metadata and rows are supplied by the test.
 */
public final class JdbcTestSupport {

    private JdbcTestSupport() {
    }

    public static final class Column {
        public final String name;
        public final int sqlType;
        public final String typeName;
        public final int precision;
        public final int scale;

        public Column(String name, int sqlType) {
            this(name, sqlType, "", 0, 0);
        }

        public Column(String name, int sqlType, String typeName) {
            this(name, sqlType, typeName, 0, 0);
        }

        public Column(String name, int sqlType, String typeName, int precision, int scale) {
            this.name = name;
            this.sqlType = sqlType;
            this.typeName = typeName;
            this.precision = precision;
            this.scale = scale;
        }
    }

    public static final class Stub {
        public final Column[] columns;
        public final Object[][] rows;
        public final int[] columnReads;
        public int nextCalls;
        public int closes;
        public int failAtNext = -1;
        private int rowIndex;
        private boolean closed;
        private boolean wasNull;

        public Stub(Column[] columns, Object[][] rows) {
            this.columns = columns.clone();
            this.rows = new Object[rows.length][];
            for (int row = 0; row < rows.length; row++) {
                this.rows[row] = rows[row].clone();
            }
            this.columnReads = new int[columns.length];
        }

        public ResultSet resultSet() {
            InvocationHandler handler = this::handle;
            return (ResultSet) Proxy.newProxyInstance(
                    ResultSet.class.getClassLoader(),
                    new Class<?>[] {ResultSet.class},
                    handler);
        }

        public ResultSetMetaData metaData() {
            InvocationHandler handler = this::handleMeta;
            return (ResultSetMetaData) Proxy.newProxyInstance(
                    ResultSetMetaData.class.getClassLoader(),
                    new Class<?>[] {ResultSetMetaData.class},
                    handler);
        }

        private Object handle(Object proxy, Method method, Object[] args) throws Throwable {
            String name = method.getName();
            if (method.getDeclaringClass() == Object.class) {
                return objectMethod(proxy, method, args);
            }
            switch (name) {
                case "close":
                    return closeResult();
                case "isClosed":
                    return Boolean.valueOf(closed);
                case "getMetaData":
                    return metaData();
                case "wasNull":
                    return Boolean.valueOf(wasNull);
                case "next":
                    return nextRow();
                default:
                    break;
            }
            if (name.startsWith("get") && args != null && args.length >= 1) {
                return getValue(name, args);
            }
            throw new UnsupportedOperationException("ResultSet." + name);
        }

        private Object closeResult() {
            closes++;
            closed = true;
            return null;
        }

        private Boolean nextRow() throws SQLException {
            if (closed) {
                throw new SQLException("result set is closed");
            }
            int call = nextCalls;
            nextCalls++;
            if (failAtNext >= 0 && call == failAtNext) {
                throw new SQLException("boom");
            }
            if (rowIndex >= rows.length) {
                return Boolean.FALSE;
            }
            rowIndex++;
            return Boolean.TRUE;
        }

        private Object getValue(String name, Object[] args) throws SQLException {
            int ordinal = ((Integer) args[0]).intValue();
            if (args.length == 2 && args[1] instanceof Calendar) {
                return convert(name, valueAt(ordinal));
            }
            Object value = valueAt(ordinal);
            if (args.length == 2) {
                return typedObject(ordinal, value, (Class<?>) args[1]);
            }
            return convert(name, value);
        }

        private Object typedObject(int ordinal, Object value, Class<?> asked) throws SQLException {
            if (value == null) {
                return null;
            }
            if (asked.isInstance(value)) {
                return value;
            }
            throw new SQLFeatureNotSupportedException(
                    "column " + ordinal + " is not a " + asked.getName());
        }

        private Object handleMeta(Object proxy, Method method, Object[] args) throws Throwable {
            String name = method.getName();
            if (method.getDeclaringClass() == Object.class) {
                return objectMethod(proxy, method, args);
            }
            switch (name) {
                case "getColumnCount":
                    return Integer.valueOf(columns.length);
                case "getColumnLabel":
                case "getColumnName":
                    return columnAt(((Integer) args[0]).intValue()).name;
                case "getColumnType":
                    return Integer.valueOf(columnAt(((Integer) args[0]).intValue()).sqlType);
                case "getColumnTypeName":
                    return columnAt(((Integer) args[0]).intValue()).typeName;
                case "getPrecision":
                    return Integer.valueOf(columnAt(((Integer) args[0]).intValue()).precision);
                case "getScale":
                    return Integer.valueOf(columnAt(((Integer) args[0]).intValue()).scale);
                default:
                    throw new UnsupportedOperationException("ResultSetMetaData." + name);
            }
        }

        private Column columnAt(int ordinal) throws SQLException {
            if (ordinal < 1 || ordinal > columns.length) {
                throw new SQLException("column " + ordinal + " out of range");
            }
            return columns[ordinal - 1];
        }

        private Object valueAt(int ordinal) throws SQLException {
            if (closed) {
                throw new SQLException("result set is closed");
            }
            Column column = columnAt(ordinal);
            if (rowIndex < 1) {
                throw new SQLException("next was not called");
            }
            columnReads[ordinal - 1]++;
            Object value = rows[rowIndex - 1][ordinal - 1];
            wasNull = value == null;
            return value;
        }

        private Object convert(String getter, Object value) throws SQLException {
            if (value == null) {
                switch (getter) {
                    case "getBoolean":
                        return Boolean.FALSE;
                    case "getInt":
                        return Integer.valueOf(0);
                    case "getLong":
                        return Long.valueOf(0L);
                    case "getFloat":
                        return Float.valueOf(0.0f);
                    case "getDouble":
                        return Double.valueOf(0.0d);
                    default:
                        return null;
                }
            }
            switch (getter) {
                case "getObject":
                    return value;
                case "getBoolean":
                    if (value instanceof Boolean) {
                        return value;
                    }
                    break;
                case "getInt":
                    if (value instanceof Integer) {
                        return value;
                    }
                    if (value instanceof Number) {
                        return Integer.valueOf(((Number) value).intValue());
                    }
                    break;
                case "getLong":
                    if (value instanceof Long) {
                        return value;
                    }
                    if (value instanceof Number) {
                        return Long.valueOf(((Number) value).longValue());
                    }
                    break;
                case "getFloat":
                    if (value instanceof Float) {
                        return value;
                    }
                    if (value instanceof Number) {
                        return Float.valueOf(((Number) value).floatValue());
                    }
                    break;
                case "getDouble":
                    if (value instanceof Double) {
                        return value;
                    }
                    if (value instanceof Number) {
                        return Double.valueOf(((Number) value).doubleValue());
                    }
                    break;
                case "getString":
                    if (value instanceof String) {
                        return value;
                    }
                    break;
                case "getBigDecimal":
                    if (value instanceof BigDecimal) {
                        return value;
                    }
                    break;
                case "getBytes":
                    if (value instanceof byte[]) {
                        return value;
                    }
                    break;
                case "getDate":
                    if (value instanceof Date) {
                        return value;
                    }
                    break;
                case "getTime":
                    if (value instanceof Time) {
                        return value;
                    }
                    break;
                case "getTimestamp":
                    if (value instanceof Timestamp) {
                        return value;
                    }
                    break;
                default:
                    throw new UnsupportedOperationException("ResultSet." + getter);
            }
            throw new SQLException(
                    getter + " cannot read " + value.getClass().getName() + " (" + value + ")");
        }

        private static Object objectMethod(Object proxy, Method method, Object[] args) {
            switch (method.getName()) {
                case "toString":
                    return "JdbcTestSupport.Stub@" + Integer.toHexString(System.identityHashCode(proxy));
                case "hashCode":
                    return Integer.valueOf(System.identityHashCode(proxy));
                case "equals":
                    return Boolean.valueOf(proxy == args[0]);
                default:
                    return null;
            }
        }
    }

    public static Column[] columns(Column... columns) {
        return columns;
    }

    public static Object[][] rows(Object[]... rows) {
        Object[][] copy = new Object[rows.length][];
        for (int row = 0; row < rows.length; row++) {
            copy[row] = Arrays.copyOf(rows[row], rows[row].length);
        }
        return copy;
    }
}
