# 零入侵接入：只登记规则的删缓存

- 更新日期：2026-11-29
- 状态：已实现，线上实测见第 6 节。主设计文档 `docs/design/microservice-split.md` 里另有未提交的改动，这一档先单独成文，之后再并进去。

## 1. 为什么要有这一档

接入 Starter 要加依赖、写 `@AutoCache` 和加载器、把查询改成 `CacheQueryService`。已经有自己缓存代码的业务（比如用 Spring Cache 的）不想改代码，它们缺的只是"改库以后自动删缓存"。

这一档让业务一行代码不改：在同步服务的配置里登记表和键名，同步服务按 binlog 拼出键并删除。拦旧值写回的令牌、"落后就改查库"都在 Starter 里，这一档没有。

## 2. 两档对比

| | 只登记规则（零入侵） | 接入 Starter |
| --- | --- | --- |
| 业务代码 | 不改 | 依赖、注解、加载器、查询入口 |
| 删缓存 | 按 binlog 删 | 按 binlog 删 |
| 删前查到旧值、删后写回 | 延迟双删挡掉大部分 | 令牌拦住 |
| 同步服务停了或落后 | 照常读缓存，直到过期 | 绕过缓存直查 MySQL |
| 事件进死信、表被清空 | 按前缀清掉 | 整组清掉 |

## 3. 配置

写在 Nacos 的 `cache-sync-service.yaml`（源文件 `config/nacos/cache-sync-service.yaml`）：

```yaml
cachepulse:
  delete-again-ms: 1000              # 删完隔多久再删一次；0 关闭
  rules:
    - table: demo_db.departments     # 只写表名：键名用默认的 cache:demo_db:departments:#id
    - table: demo_db.inventory
      keys: [ "inventory::#id" ]     # 照业务现有的键名写，可以写好几条
```

- `table` 写成 `库名.表名`，一张表只写一条规则。
- `#id` 换成这一行的主键，只支持单列主键；`#列名` 换成这一列的值，按 binlog 里的原样文本拼接。
- 键名只能有一个变量，放在最后，前面以冒号结尾，比如 `dept:#id`、`inventory::#id`。字符限字母、数字和 `_ . - :`。
- 默认键名是 `cache:库名:表名:#id`：binlog 里只看得到库名、表名和主键，所以默认规则只能用这三样。
- 不能和保留前缀 `cachepulse:` 重叠，各条键名的前缀也不能互为前缀：表被清空时按前缀清，前缀重叠会清到别人的键。
- 规则在同步服务启动时读一次，改了要重启同步服务。

## 4. 什么时候删

| 事件 | 删哪些键 |
| --- | --- |
| INSERT | 用改后的值拼出的键，清掉查不到时留下的空值 |
| UPDATE | 改前、改后的值各拼一次。这一列没变也删：业务存的多半是整行，整行变了就要删 |
| DELETE | 用改前的值拼出的键 |
| TRUNCATE、DROP、RENAME | 每条键名的前缀下所有 key，不限类型（业务写的多是字符串） |

- 值为 NULL 的列跳过。主键或用到的列不在行镜像里时，事件进死信。
- 删完 `delete-again-ms` 毫秒后，再删一次同样的键，挡住"改库前查到旧值、删完以后才写回"的大部分情况。写回比这还晚的挡不住。待删的键超过 10 万个时丢掉并计数（`canal.cache.delete_again.dropped`）；同步服务重启会丢掉还没执行的。
- 事件进死信时，确认本批之前清掉这张表的缓存：Starter 分组整组清，零入侵规则按前缀清。漏删的是哪个键不知道，只能整段清。清理在写死信之前，清理失败时整批回滚重试，不会重复写死信。Starter 分组以前进死信时不清缓存，旧值要等过期，这次一起补上。

## 5. 限制

- 拦不住晚于 `delete-again-ms` 的旧值写回。要拦住，得接 Starter 用令牌。
- 同步服务停了或者落后，这些业务照常读到旧值，直到过期。
- 只删同步服务连着的那个 Redis 库（现在是 DB 1），业务的缓存要放在这个库里。
- 只支持默认的非 FlatMessage 模式：FlatMessage 的行事件里没有库名和主键标记。配了规则又开 FlatMessage 时启动失败。
- 列表、分页这类拼不出键的缓存不支持，靠过期。按前缀整段清每次都要扫一遍所有 key，不能每改一行就清。
- 日期这类列按 binlog 的文本拼接，可能和业务自己拼的格式不一样。
- 需要 `binlog_row_image=FULL`（恢复 SQL 本来就要求）。MINIMAL 时没改的列不在行镜像里，用到它的键拼不出来，事件会进死信。
- `#id` 要求表有单列主键。没有主键的表这样配，每次变更都会进死信、把前缀整段清一遍，别这样配。
- 启动时只检查零入侵规则之间的前缀；和 Starter 分组的前缀重叠时，整段清会多清一些 key，只是多查一次库。

## 6. 验证

- 单测：`PlainKeyRulesTest`、`PlainKeyRulesConfigFileTest`、`PlainRuleInvalidationTest`、`DelayedDeleterTest`；CI 用 Redis 6.2 跑 `PlainRuleRedisTest`，跳过时 CI 失败；`CanalCacheIntegrationTest` 用 Testcontainers 的 Redis 走一遍运行中的服务。
- 线上实测（2026-11-29，提交 `e388883`）：用脚本模拟用 Spring Cache 缓存库存的老业务，只登记 `demo_db.inventory -> inventory::#id`。改库后 40 次全删掉，从 UPDATE 返回算 P50 9.0 ms、最大 27.9 ms；删完马上写回的旧值 10 次都在约 1 秒后被第二次删除清掉；晚 1.5 秒写回的 5 次都留了下来。详见 `docs/benchmarks.md` 第 11 节。
