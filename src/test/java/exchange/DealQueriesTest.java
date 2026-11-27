package exchange;

import java.util.List;
import java.util.Map;
import java.util.UUID;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.annotation.EnableTransactionManagement;

import static org.junit.jupiter.api.Assertions.*;

class DealQueriesTest {
    @EnableTransactionManagement
    static class Transactions {}

    @Test
    void queriesUseInjectedDependenciesWithTransactionProxiesEnabled() {
        UUID deal = UUID.randomUUID();
        List<Map<String, Object>> rows = List.of(Map.of("id", deal));
        JdbcTemplate db = new JdbcTemplate(new DriverManagerDataSource()) {
            @Override
            public List<Map<String, Object>> queryForList(String sql, Object... args) {
                assertArrayEquals(new Object[]{"alice"}, args);
                return rows;
            }

            @Override
            public <T> T queryForObject(String sql, Class<T> type, Object... args) {
                assertArrayEquals(new Object[]{deal, "alice"}, args);
                return type.cast(true);
            }
        };
        try (var context = new AnnotationConfigApplicationContext()) {
            context.getEnvironment().setActiveProfiles("deals");
            context.registerBean(JdbcTemplate.class, () -> db);
            context.registerBean(ObjectMapper.class, () -> new ObjectMapper());
            context.register(Transactions.class, Bus.class, DealStore.class, Deals.class);
            context.refresh();

            assertAll(
                    () -> assertEquals(rows, context.getBean(Deals.class).list("alice")),
                    () -> context.getBean(DealStore.class).requireMember(deal, "alice"));
        }
    }
}
