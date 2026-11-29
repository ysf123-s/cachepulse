package com.cachepulse.sync;

import org.junit.jupiter.api.Test;
import org.springframework.boot.env.YamlPropertySourceLoader;
import org.springframework.core.env.StandardEnvironment;
import org.springframework.core.io.FileSystemResource;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/** 发布到 Nacos 的 config/nacos/cache-sync-service.yaml 能解析出零入侵规则（docs/design/zero-intrusion.md 第 3 节）。 */
class PlainKeyRulesConfigFileTest {

    @Test
    void repositoryNacosConfigBindsTheInventoryRuleAndTheSecondDeleteDelay() throws Exception {
        // 本模块的测试在模块目录里跑，从仓库根目录跑时也能找到
        Path file = Stream.of("config/nacos/cache-sync-service.yaml", "../config/nacos/cache-sync-service.yaml")
                .map(Path::of).filter(Files::exists).findFirst().orElseThrow();
        StandardEnvironment environment = new StandardEnvironment();
        new YamlPropertySourceLoader().load("nacos", new FileSystemResource(file))
                .forEach(source -> environment.getPropertySources().addLast(source));

        PlainKeyRules rules = PlainKeyRules.from(environment);

        assertThat(rules.views()).containsExactly(new PlainKeyRules.View("demo_db.inventory", List.of("inventory::#id")));
        assertThat(environment.getProperty("cachepulse.delete-again-ms", Long.class)).isEqualTo(1000L);
    }
}
