package com.cachepulse.sync;

import com.cachepulse.common.model.BinlogColumn;
import com.cachepulse.common.model.BinlogEvent;
import com.cachepulse.common.model.UnprocessableEventException;

import com.alibaba.otter.canal.protocol.CanalEntry.EventType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.mock.env.MockEnvironment;

import java.sql.Types;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** docs/design/zero-intrusion.md：只登记规则的删缓存，键名的校验和按 binlog 拼键。 */
class PlainKeyRulesTest {
    private final PlainKeyRules rules = new PlainKeyRules(List.of(
            new PlainKeyRules.Rule("demo_db.inventory", List.of("inventory::#id")),
            new PlainKeyRules.Rule("demo_db.users", List.of("user:#id", "user-email:#email")),
            new PlainKeyRules.Rule("demo_db.departments", null)));

    @Test
    void bindsFromConfigurationAndUsesTheDefaultKeyWhenNoKeysAreListed() {
        MockEnvironment environment = new MockEnvironment()
                .withProperty("cachepulse.rules[0].table", "demo_db.inventory")
                .withProperty("cachepulse.rules[0].keys[0]", "inventory::#id")
                .withProperty("cachepulse.rules[1].table", "demo_db.departments");

        PlainKeyRules bound = PlainKeyRules.from(environment);

        assertThat(bound.views()).containsExactly(
                new PlainKeyRules.View("demo_db.inventory", List.of("inventory::#id")),
                new PlainKeyRules.View("demo_db.departments", List.of("cache:demo_db:departments:#id")));
        assertThat(bound.prefixes("demo_db", "departments")).containsExactly("cache:demo_db:departments:");
        assertThat(PlainKeyRules.from(new MockEnvironment()).isEmpty()).isTrue();
    }

    @ParameterizedTest
    @ValueSource(strings = {"dept#id", "dept:#id:detail", "tenant:#tenant_id:dept:#id", "a b:#id", ":#id",
            "dept:{id}", "dept:", "cachepulse:dept:#id"})
    void rejectsKeysWithoutExactlyOneTrailingVariableAfterAColonOrInTheReservedNamespace(String key) {
        assertThatThrownBy(() -> new PlainKeyRules(List.of(new PlainKeyRules.Rule("demo_db.departments", List.of(key)))))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining(PlainKeyRules.PROPERTY);
    }

    @ParameterizedTest
    @ValueSource(strings = {"departments", "demo_db.", "demo-db.departments", "demo_db.departments.extra"})
    void rejectsTablesThatAreNotDatabaseDotTable(String table) {
        assertThatThrownBy(() -> new PlainKeyRules(List.of(new PlainKeyRules.Rule(table, null))))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("database.table");
    }

    @Test
    void rejectsDuplicateTablesAndOverlappingPrefixesBecauseATableLevelPurgeWouldDeleteTheOthersKeys() {
        assertThatThrownBy(() -> new PlainKeyRules(List.of(new PlainKeyRules.Rule("demo_db.users", null),
                new PlainKeyRules.Rule("demo_db.users", List.of("user:#id")))))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("more than one rule");
        assertThatThrownBy(() -> new PlainKeyRules(List.of(new PlainKeyRules.Rule("demo_db.users",
                List.of("user:#id", "user:list:#id")))))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("overlaps");
        assertThatThrownBy(() -> new PlainKeyRules(List.of(new PlainKeyRules.Rule("demo_db.users", List.of("shop:#id")),
                new PlainKeyRules.Rule("demo_db.orders", List.of("shop:order:#id")))))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("overlaps");
    }

    @Test
    void insertAndDeleteUseTheImageThatExists() {
        assertThat(rules.keysFor(event("inventory", EventType.INSERT, null, row("id", "7", "sku", "A"))))
                .containsExactly("inventory::7");
        assertThat(rules.keysFor(event("inventory", EventType.DELETE, row("id", "7", "sku", "A"), null)))
                .containsExactly("inventory::7");
        assertThat(rules.keysFor(event("departments", EventType.INSERT, null, row("id", "3", "name", "R&D"))))
                .containsExactly("cache:demo_db:departments:3");
    }

    @Test
    void updateDeletesKeysOfBothImagesEvenWhenTheColumnDidNotChange() {
        // 业务按邮箱缓存的多半是整行，邮箱没变、别的列变了，这个键也要删
        assertThat(rules.keysFor(event("users", EventType.UPDATE,
                row("id", "1", "email", "a@x.com", "name", "old"), row("id", "1", "email", "a@x.com", "name", "new"))))
                .containsExactly("user:1", "user-email:a@x.com");
        assertThat(rules.keysFor(event("users", EventType.UPDATE,
                row("id", "1", "email", "a@x.com"), row("id", "2", "email", "b@x.com"))))
                .containsExactly("user:1", "user:2", "user-email:a@x.com", "user-email:b@x.com");
    }

    @Test
    void nullColumnValuesAreSkippedAndOtherTablesHaveNoKeys() {
        Map<String, Object> noEmail = row("id", "1", "email", null);
        assertThat(rules.keysFor(event("users", EventType.INSERT, null, noEmail))).containsExactly("user:1");
        assertThat(rules.keysFor(event("orders", EventType.INSERT, null, row("id", "1")))).isEmpty();
        assertThat(rules.keysFor(BinlogEvent.builder().databaseName("other_db").tableName("inventory")
                .eventType(EventType.INSERT).afterData(row("id", "1")).build())).isEmpty();
        assertThat(rules.keysFor(BinlogEvent.builder().databaseName("demo_db").tableName("inventory")
                .eventType(EventType.TRUNCATE).ddl(true).build())).isEmpty();
    }

    @Test
    void rowsWhoseKeyCannotBeBuiltAreUnprocessableSoTheyAreDeadLetteredAndPurged() {
        BinlogEvent noPrimaryKey = BinlogEvent.builder().databaseName("demo_db").tableName("inventory")
                .eventType(EventType.INSERT).afterData(row("id", "7"))
                .afterColumns(List.of(column(0, "id", "7", false))).build();
        assertThatThrownBy(() -> rules.keysFor(noPrimaryKey)).isInstanceOf(UnprocessableEventException.class)
                .extracting(e -> ((UnprocessableEventException) e).getReason())
                .isEqualTo(UnprocessableEventException.Reason.MISSING_PRIMARY_KEY);

        BinlogEvent compositeKey = BinlogEvent.builder().databaseName("demo_db").tableName("inventory")
                .eventType(EventType.INSERT).afterData(row("id", "7", "sku", "A"))
                .afterColumns(List.of(column(0, "id", "7", true), column(1, "sku", "A", true))).build();
        assertThatThrownBy(() -> rules.keysFor(compositeKey)).isInstanceOf(UnprocessableEventException.class)
                .hasMessageContaining("single-column primary key");

        assertThatThrownBy(() -> rules.keysFor(event("users", EventType.UPDATE, row("id", "1"), row("id", "1"))))
                .isInstanceOf(UnprocessableEventException.class)
                .extracting(e -> ((UnprocessableEventException) e).getReason())
                .isEqualTo(UnprocessableEventException.Reason.MISSING_KEY_COLUMN);
    }

    /** id 是主键；其余列按 binlog 的原样文本。 */
    static BinlogEvent event(String table, EventType type, Map<String, Object> before, Map<String, Object> after) {
        return BinlogEvent.builder().databaseName("demo_db").tableName(table).eventType(type)
                .beforeData(before).afterData(after)
                .beforeColumns(columns(before)).afterColumns(columns(after)).build();
    }

    static Map<String, Object> row(Object... namesAndValues) {
        Map<String, Object> row = new LinkedHashMap<>();
        for (int index = 0; index < namesAndValues.length; index += 2) {
            row.put((String) namesAndValues[index], namesAndValues[index + 1]);
        }
        return row;
    }

    private static List<BinlogColumn> columns(Map<String, Object> row) {
        if (row == null) {
            return List.of();
        }
        List<BinlogColumn> columns = new ArrayList<>();
        List<String> names = Arrays.asList(row.keySet().toArray(String[]::new));
        for (int index = 0; index < names.size(); index++) {
            Object value = row.get(names.get(index));
            columns.add(column(index, names.get(index), value == null ? null : value.toString(), "id".equals(names.get(index))));
        }
        return columns;
    }

    private static BinlogColumn column(int index, String name, String value, boolean primaryKey) {
        return new BinlogColumn(index, name, Types.VARCHAR, "varchar(64)", primaryKey, value == null, true, value);
    }
}
