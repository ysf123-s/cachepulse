package com.cachepulse.sync;

import com.cachepulse.cache.core.CacheKeys;
import com.cachepulse.common.model.BinlogColumn;
import com.cachepulse.common.model.BinlogEvent;
import com.cachepulse.common.model.UnprocessableEventException;

import com.alibaba.otter.canal.protocol.CanalEntry.EventType;
import org.springframework.boot.context.properties.bind.Bindable;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.core.env.Environment;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * 零入侵接入的删缓存规则（docs/design/zero-intrusion.md）：业务自己读写缓存，只在配置里登记表和键名，
 * 同步服务按 binlog 里改前、改后的值拼出键来删。没有令牌，也不发新鲜度信号。规则在启动时读一次。
 */
public final class PlainKeyRules {
    public static final String PROPERTY = "cachepulse.rules";
    /** 默认键名 cache:库名:表名:#id。binlog 里只看得到库名、表名和主键，默认规则只能用这三样。 */
    static final String DEFAULT_TEMPLATE = "cache:%s:%s:#id";
    static final String PRIMARY_KEY = "id";
    private static final Pattern TABLE = Pattern.compile("([A-Za-z0-9_]+)\\.([A-Za-z0-9_]+)");
    /** 只有一个变量，放在最后；前面以冒号结尾，表被清空时按这个前缀清，不会清到别的命名空间。 */
    private static final Pattern TEMPLATE = Pattern.compile("([A-Za-z0-9_.\\-][A-Za-z0-9_.:\\-]*:)#([A-Za-z0-9_]+)");

    private final Map<String, List<KeyTemplate>> byTable;

    /** 一条配置：table 写成 库名.表名；keys 不写时用默认键名。 */
    public record Rule(String table, List<String> keys) { }

    /** prefix 后面接 column 的值就是键；column 为 id 时取这一行的主键。 */
    public record KeyTemplate(String template, String prefix, String column) {
        boolean primaryKey() {
            return PRIMARY_KEY.equals(column);
        }

        String build(Object value) {
            return prefix + value;
        }
    }

    public record View(String table, List<String> keys) { }

    public PlainKeyRules(List<Rule> rules) {
        Map<String, List<KeyTemplate>> tables = new LinkedHashMap<>();
        List<KeyTemplate> all = new ArrayList<>();
        for (Rule rule : rules == null ? List.<Rule>of() : rules) {
            Matcher table = TABLE.matcher(rule.table() == null ? "" : rule.table());
            if (!table.matches()) {
                throw new IllegalStateException(PROPERTY + ": table must be database.table, got " + rule.table());
            }
            if (tables.containsKey(rule.table())) {
                throw new IllegalStateException(PROPERTY + ": " + rule.table() + " has more than one rule; list all keys in one");
            }
            List<String> keys = rule.keys() == null || rule.keys().isEmpty()
                    ? List.of(String.format(DEFAULT_TEMPLATE, table.group(1), table.group(2))) : rule.keys();
            List<KeyTemplate> templates = new ArrayList<>();
            for (String key : keys) {
                KeyTemplate template = parse(rule.table(), key);
                for (KeyTemplate other : all) {
                    try {
                        CacheKeys.requireDisjoint(template.prefix(), other.prefix());
                    } catch (IllegalStateException e) {
                        throw new IllegalStateException(PROPERTY + ": " + rule.table() + " key " + key + " overlaps "
                                + other.template() + "; a table-level purge would delete the other's keys", e);
                    }
                }
                templates.add(template);
                all.add(template);
            }
            tables.put(rule.table(), List.copyOf(templates));
        }
        this.byTable = Collections.unmodifiableMap(tables);
    }

    public static PlainKeyRules none() {
        return new PlainKeyRules(List.of());
    }

    public static PlainKeyRules from(Environment environment) {
        return new PlainKeyRules(Binder.get(environment).bind(PROPERTY, Bindable.listOf(Rule.class)).orElse(List.of()));
    }

    private static KeyTemplate parse(String table, String key) {
        Matcher matcher = TEMPLATE.matcher(key == null ? "" : key);
        if (!matcher.matches()) {
            throw new IllegalStateException(PROPERTY + ": " + table + " key " + key
                    + " must end with one variable after a colon, like dept:#id or inventory::#id");
        }
        try {
            CacheKeys.requireNotReserved(matcher.group(1));
        } catch (IllegalStateException e) {
            throw new IllegalStateException(PROPERTY + ": " + table + " key " + key + " uses the reserved prefix", e);
        }
        return new KeyTemplate(key, matcher.group(1), matcher.group(2));
    }

    public boolean isEmpty() {
        return byTable.isEmpty();
    }

    public List<KeyTemplate> templates(String database, String table) {
        if (database == null || table == null) {
            return List.of();
        }
        return byTable.getOrDefault(database + "." + table, List.of());
    }

    /** 表被清空或者事件进死信时要清的前缀。 */
    public List<String> prefixes(String database, String table) {
        return templates(database, table).stream().map(KeyTemplate::prefix).toList();
    }

    public List<View> views() {
        return byTable.entrySet().stream()
                .map(entry -> new View(entry.getKey(), entry.getValue().stream().map(KeyTemplate::template).toList()))
                .toList();
    }

    /**
     * 一条行事件要删的键。改前、改后的值各拼一次，这一列没变也删：业务存的多半是整行，整行变了就要删。
     * 主键或用到的列不在行镜像里时拼不出键，抛 UnprocessableEventException 进死信，由死信清理整段兜底。
     */
    public Set<String> keysFor(BinlogEvent event) {
        List<KeyTemplate> templates = templates(event.getDatabaseName(), event.getTableName());
        if (templates.isEmpty() || event.isDdl()) {
            return Set.of();
        }
        Map<String, Object> before = event.getBeforeData();
        Map<String, Object> after = event.getEventType() == EventType.DELETE ? null : event.getAfterData();
        Set<String> keys = new LinkedHashSet<>();
        for (KeyTemplate template : templates) {
            String column = template.primaryKey() ? primaryKeyColumn(event) : template.column();
            boolean present = (before != null && before.containsKey(column)) || (after != null && after.containsKey(column));
            if (!present) {
                throw new UnprocessableEventException(template.primaryKey()
                        ? UnprocessableEventException.Reason.MISSING_PRIMARY_KEY
                        : UnprocessableEventException.Reason.MISSING_KEY_COLUMN,
                        "Column " + column + " for key " + template.template() + " is not in the binlog row of "
                                + event.getDatabaseName() + "." + event.getTableName());
            }
            for (Map<String, Object> row : List.of(nullToEmpty(before), nullToEmpty(after))) {
                Object value = row.get(column);
                if (value != null) {
                    keys.add(template.build(value));
                }
            }
        }
        return keys;
    }

    private static Map<String, Object> nullToEmpty(Map<String, Object> row) {
        return row == null ? Map.of() : row;
    }

    private static String primaryKeyColumn(BinlogEvent event) {
        Set<String> names = new LinkedHashSet<>();
        for (List<BinlogColumn> columns : List.of(nullToEmptyColumns(event.getBeforeColumns()),
                nullToEmptyColumns(event.getAfterColumns()))) {
            columns.stream().filter(BinlogColumn::primaryKey).map(BinlogColumn::name).forEach(names::add);
        }
        if (names.size() != 1) {
            throw new UnprocessableEventException(UnprocessableEventException.Reason.MISSING_PRIMARY_KEY,
                    "#id needs a single-column primary key in the binlog row of " + event.getDatabaseName() + "."
                            + event.getTableName() + ", found " + names);
        }
        return names.iterator().next();
    }

    private static List<BinlogColumn> nullToEmptyColumns(List<BinlogColumn> columns) {
        return columns == null ? List.of() : columns;
    }
}
