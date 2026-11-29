package com.cachepulse.sync.controller;

import com.cachepulse.sync.DelayedDeleter;
import com.cachepulse.sync.PlainKeyRules;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

/** 只读：同步服务启动时读到的零入侵删缓存规则（docs/design/zero-intrusion.md）。 */
@RestController
public class PlainRuleController {
    private final PlainKeyRules rules;
    private final DelayedDeleter deleteAgain;

    public PlainRuleController(PlainKeyRules rules, DelayedDeleter deleteAgain) {
        this.rules = rules;
        this.deleteAgain = deleteAgain;
    }

    @GetMapping("/cache/plain-rules")
    public Rules rules() {
        return new Rules(rules.views(), deleteAgain.delayMs());
    }

    public record Rules(List<PlainKeyRules.View> rules, long deleteAgainMs) { }
}
