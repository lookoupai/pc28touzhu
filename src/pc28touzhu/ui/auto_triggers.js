(function () {
    const state = {
        supportsExplicitStart: false,
        supportsWindowLimits: false,
        supportsSignalCarry: false,
        user: null,
        rules: [],
        events: [],
        subscriptions: [],
        sources: [],
        deliveryTargets: [],
        templates: [],
        editingRuleId: new URLSearchParams(window.location.search).get("rule_id") || "",
        statDate: "",
        eventLimit: 30,
        eventStatusFilter: "all",
        linkedSubscriptionId: new URLSearchParams(location.search).get("subscription_id") || "",
        editingCyclePolicy: null,
        editingExecutionContract: {},
    };
    let currentUserLoadToken = 0;
    let dataLoadToken = 0;

    const metricOptions = [
        ["big_small", "大小"],
        ["odd_even", "单双"],
        ["combo", "组合"],
        ["double_group", "双组"],
        ["kill_group", "杀组"],
    ];
    const conditionTypeOptions = [
        ["always", "无条件"],
        ["hit_rate", "命中率"],
        ["hit_streak", "当前连中"],
        ["miss_streak", "当前连挂"],
        ["draw_streak", "连续开出"],
        ["draw_absence", "连续不出"],
    ];
    const drawConditionTypes = ["draw_streak", "draw_absence"];
    const predictionStreakTypes = ["hit_streak", "miss_streak"];
    const drawValuesByMetric = {
        big_small: ["大", "小"],
        odd_even: ["单", "双"],
        combo: ["大单", "大双", "小单", "小双"],
        double_group: ["大单+大双", "大单+小单", "大单+小双", "大双+小单", "大双+小双", "小单+小双"],
        kill_group: ["大单", "大双", "小单", "小双"],
    };
    const cycleActionLabels = {
        wait_condition: "等待下次条件满足",
        new_cycle: "下一可投注期直接续开",
        close_day: "当天收工",
    };
    const cycleStatusLabels = {
        waiting: "等待触发", running: "进行中", continuation: "等待直接续开",
        day_closed: "当天收工", blocked: "暂停，需核对",
    };
    const cycleReasonLabels = {
        cycle_balance_depleted: "本轮资金耗尽", balance_depleted: "本轮资金耗尽",
        cycle_target_hit: "已达到本轮过关目标", win_streak_target: "已达到本轮过关目标",
        cycle_daily_limit: "今日启动次数已满", daily_start_limit: "今日启动次数已满",
        daily_limit_reached: "今日启动次数已满", cycle_start_limit_reached: "今日启动次数已满",
        max_starts_per_day: "今日启动次数已满", manual_stop: "已人工结束本轮",
        profit_target_hit: "规则日止盈已触发", loss_limit_hit: "规则日止损已触发",
        daily_hit_rate_low: "规则日命中率熔断已触发",
        delivery_uncertain_expired: "上一轮发送结果未确认，已结束该轮执行",
    };
    const operatorOptions = [
        ["lt", "低于"],
        ["lte", "低于或等于"],
        ["gt", "高于"],
        ["gte", "高于或等于"],
    ];
    const hitRateWindowOptions = [
        [20, "近20期"],
        [50, "近50期"],
        [100, "近100期"],
    ];
    const settlementRuleOptions = [
        ["pc28_netdisk_regular", "OK游戏网盘"],
        ["pc28_netdisk_abc", "OK游戏网盘 ABC"],
        ["pc28_high_regular", "OK游戏高赔常规"],
        ["pc28_high_abc", "OK游戏高赔 ABC"],
        ["pc28_fullpay_netdisk_regular", "彩28网盘"],
        ["pc28_fullpay_2_0_regular", "彩28满赔2.0"],
        ["pc28_fullpay_2_8_regular", "彩28满赔2.8"],
        ["pc28_fullpay_3_2_regular", "彩28满赔3.2"],
    ];
    const SETTLEMENT_RULE_UI_PRESETS = {
        pc28_netdisk_regular: {bigSmall: 1.998, comboSmallOddBigEven: 3.71, comboBigOddSmallEven: 4.32, refundHint: "无回本，13/14正常赔付。OK游戏网盘"},
        pc28_netdisk_abc: {bigSmall: 1.98, comboSmallOddBigEven: 4.8, comboBigOddSmallEven: 3.1, refundHint: "无回本。OK游戏网盘 ABC"},
        pc28_high_regular: {bigSmall: 2.846, comboSmallOddBigEven: 6.78, comboBigOddSmallEven: 6.33, refundHint: "中奖遇 13/14、对子、顺子、豹子退本（旧高赔 2.846）"},
        pc28_high_abc: {bigSmall: 1.98, comboSmallOddBigEven: 4.9, comboBigOddSmallEven: 3.1, refundHint: "中奖遇 13/14、对子、顺子、豹子退本"},
        pc28_fullpay_netdisk_regular: {bigSmall: 1.99, comboSmallOddBigEven: 3.71, comboBigOddSmallEven: 4.32, refundHint: "大小单双中奖遇 0/27 退本，未中全亏；组合不退"},
        pc28_fullpay_2_0_regular: {bigSmall: 2, comboSmallOddBigEven: 4.76, comboBigOddSmallEven: 4.32, refundHint: "大小单双中奖遇 0/27 退本，未中全亏；组合中奖 13/14 退本；大小 13/14 注>2001 降赔 1.98"},
        pc28_fullpay_2_8_regular: {bigSmall: 2.84, comboSmallOddBigEven: 6.79, comboBigOddSmallEven: 6.33, refundHint: "中奖遇 13/14、对子、顺子、豹子退本"},
        pc28_fullpay_3_2_regular: {bigSmall: 3.2, comboSmallOddBigEven: 7, comboBigOddSmallEven: 6.5, refundHint: "中奖遇 13/14 退本；中奖且 ABC 含 0/9 退本"},
    };

    function $(id) {
        return document.getElementById(id);
    }

    function todayDateString() {
        const parts = new Intl.DateTimeFormat("en-CA", {
            timeZone: "Asia/Shanghai",
            year: "numeric",
            month: "2-digit",
            day: "2-digit",
        }).formatToParts(new Date());
        const values = Object.fromEntries(parts.map(function (part) { return [part.type, part.value]; }));
        return values.year + "-" + values.month + "-" + values.day;
    }

    function escapeHtml(value) {
        return String(value == null ? "" : value)
            .replace(/&/g, "&amp;")
            .replace(/</g, "&lt;")
            .replace(/>/g, "&gt;")
            .replace(/"/g, "&quot;")
            .replace(/'/g, "&#39;");
    }

    async function request(path, options) {
        if (options?.method === 'POST' && options?.body?.schedule?.allow_pre_window_signal && !state.supportsSignalCarry) {
            throw new Error('时段前信号设置尚未在服务端生效，请重启跟单服务后刷新页面。');
        }
        if (options?.method === 'POST' && options?.body?.cycle_policy?.max_starts_per_window != null && !state.supportsWindowLimits) {
            throw new Error('时段启动次数设置尚未在服务端生效，请重启跟单服务后刷新页面。');
        }
        const changesLaunch = options?.method === 'POST' && /^\/api\/platform\/(subscriptions|auto-trigger-rules)(\/|$)/.test(path);
        const pausesOnly = path.endsWith('/status') && ['inactive', 'archived'].includes(options?.body?.status);
        if (changesLaunch && !pausesOnly && !state.supportsExplicitStart) {
            throw new Error('保存与启动分离尚未在服务端生效，请重启跟单服务后刷新页面。');
        }
        const response = await fetch(path, {
            credentials: "same-origin",
            headers: {"Content-Type": "application/json"},
            ...(options || {}),
            body: options && options.body && typeof options.body !== "string" ? JSON.stringify(options.body) : (options || {}).body,
        });
        const data = await response.json().catch(function () { return {}; });
        if (!response.ok) {
            if (data.code === 'execution_contract_locked') throw new Error('这条规则已有执行历史，不能直接更改执行口径。请保留原设置，或先停用并通过受控切换处理。');
            if (!data || !Object.keys(data).length) {
                throw new Error("服务器返回了非预期的响应（HTTP " + response.status + "），请求可能被网站防火墙拦截，请联系管理员处理。");
            }
            throw new Error(data.error || "请求失败");
        }
        return data;
    }

    function setStatus(message, isError) {
        const el = $("statusMessage");
        if (!el) {
            return;
        }
        el.textContent = message || "";
        el.classList.toggle("is-error", Boolean(isError));
    }

    function setCurrentUser(user) {
        state.user = user || null;
        document.documentElement.setAttribute("data-authenticated", state.user ? "true" : "false");
        if (window.PlatformAuthPanel && typeof window.PlatformAuthPanel.sync === "function") {
            window.PlatformAuthPanel.sync({user: state.user});
        }
        const authForm = document.getElementById("authForm");
        const authenticatedPanel = document.getElementById("authenticatedAccountPanel");
        const usernameEl = document.getElementById("currentUsername");
        const metaEl = document.getElementById("currentUserMeta");
        const accountButton = document.getElementById("accountMenuBtn");
        const isAuthenticated = Boolean(state.user);
        if (usernameEl instanceof HTMLElement) {
            usernameEl.textContent = isAuthenticated ? String(state.user.username || "未命名用户") : "未登录";
        }
        if (metaEl instanceof HTMLElement) {
            metaEl.textContent = isAuthenticated
                ? ((state.user.email || "--") + " · " + (state.user.role || "user") + " · " + (state.user.status || "active"))
                : "请先注册或登录";
        }
        if (accountButton instanceof HTMLElement) {
            accountButton.textContent = isAuthenticated ? String(state.user.username || "未命名用户") : "登录";
        }
        if (authForm instanceof HTMLElement) {
            if (isAuthenticated) {
                authForm.hidden = true;
                authForm.style.setProperty("display", "none", "important");
            } else {
                authForm.hidden = false;
                authForm.style.removeProperty("display");
            }
        }
        if (authenticatedPanel instanceof HTMLElement) {
            if (isAuthenticated) {
                authenticatedPanel.hidden = false;
                authenticatedPanel.style.removeProperty("display");
            } else {
                authenticatedPanel.hidden = true;
                authenticatedPanel.style.setProperty("display", "none", "important");
            }
        }
    }

    function sourceById(sourceId) {
        return state.sources.find(function (item) { return Number(item.id) === Number(sourceId); }) || null;
    }

    function subscriptionStatusText(status) {
        const labels = {
            active: "启用",
            standby: "待命触发",
            inactive: "停用",
            archived: "归档",
        };
        return labels[status] || status || "--";
    }

    function isTriggerableSubscription(item) {
        const status = String(item && item.status || "");
        return status === "active" || status === "standby";
    }

    function subscriptionLabel(item) {
        const source = sourceById(item.source_id);
        const name = (item.name && String(item.name).trim()) || (source ? source.name : ("来源 #" + String(item.source_id)));
        return "#" + String(item.id) + " " + name + " / " + subscriptionStatusText(item.status);
    }

    function targetLabel(item) {
        const name = item.target_name || item.target_key || ("投递群组 #" + String(item.id));
        const account = item.telegram_account_id ? (" / 账号 #" + String(item.telegram_account_id)) : "";
        return "#" + String(item.id) + " " + name + account;
    }

    function templateLabel(item) {
        return "#" + String(item.id) + " " + (item.name || item.template_text || "消息模板");
    }

    function renderSummary() {
        const activeRules = state.rules.filter(function (item) { return item.status === "active"; }).length;
        const triggerableSubscriptions = state.subscriptions.filter(isTriggerableSubscription).length;
        $("summaryGrid").innerHTML = [
            ["启用规则", activeRules],
            ["可触发跟单", triggerableSubscriptions],
            ["统计日期", state.statDate || "--"],
            ["加载记录", state.events.length],
        ].map(function (item) {
            return '<article class="summary-card"><span>' + escapeHtml(item[0]) + '</span><strong>' + escapeHtml(item[1]) + '</strong></article>';
        }).join("");
    }

    function statusPill(status) {
        const labels = {
            active: "启用",
            standby: "待命触发",
            inactive: "停用",
            archived: "归档",
            triggered: "已触发",
            skipped: "跳过",
            failed: "失败",
        };
        return '<span class="pill ' + escapeHtml(status) + '">' + escapeHtml(labels[status] || status || "--") + '</span>';
    }

    function subscriptionStatusText(status) {
        const labels = {
            active: "启用",
            standby: "待命触发",
            inactive: "停用",
            archived: "归档",
        };
        return labels[status] || status || "--";
    }

    function eventReasonText(event) {
        const matchedText = (event.matched_conditions || []).map(conditionText).join("；");
        const snapshot = event.snapshot || {};
        if (event.reason === "schedule_day_already_started" && (
            snapshot.cross_day_block || (snapshot.existing_day_run && snapshot.existing_day_run.status === "blocked")
        )) {
            return "因上一轮跨日延续被拦截，当天未新开轮次。";
        }
        const scheduleReasons = {
            cycle_continued: "按本规则设置开启下一轮过关，已计入每日启动次数。",
            cycle_daily_limit: "本规则下该方案今日启动次数已满。",
            cycle_day_closed: "本规则下该方案今日已收工。",
            cycle_balance_depleted: "本轮滚仓资金耗尽，按规则结束设置处理。",
            cycle_target_hit: "已达到本轮过关目标，按规则结束设置处理。",
            cycle_running: "本规则下该方案的过关轮次仍在运行，不重复启动。",
            cycle_has_open_run: "本规则下该方案的过关轮次仍在运行，不重复启动。",
            cycle_blocked: "本规则下该方案暂停，需核对状态后恢复待命。",
            cycle_needs_new_issue: "等待本轮结束之后的新一期重新判断条件。",
            cycle_waiting_new_issue: "等待本轮结束之后的新一期重新判断条件。",
            cycle_signal_not_dispatched: "尚未创建新的投注任务，本次未消耗启动次数。",
            cycle_no_jobs_created: "尚未创建新的投注任务，本次未消耗启动次数。",
            manual_stop: "本规则的当前轮次已人工结束，需恢复该方案待命后再判断条件。",
            draw_clock_unavailable: "暂时无法确认最新开奖期号，等待下一次检查。",
            draw_history_not_current: "开奖记录尚未同步到最新一期，等待下一次检查。",
            draw_issue_already_triggered: "该期开奖已触发过此方案，不重复启动。",
            subscription_not_active: "跟单方案已停用，规则未触发。",
            source_not_active: "信号来源已停用，规则未触发。",
            outside_schedule_window: "当前不在定时窗口内。",
            schedule_weekday_blocked: "今天未启用定时触发。",
            schedule_day_already_started: "该定时窗口今日已经启动过一轮。",
            schedule_window_limit: "本方案在当前时段的启动次数已用完，等待下一个可用时段。",
            schedule_previous_run_active: "上一轮仍在运行（尚未达到停止条件），后续窗口不再重复触发；结束后可在尚未结束的窗口开新一轮。",
            schedule_signal_not_found: "定时窗口内没有可用的新信号。",
            schedule_signal_stale: "最新信号已超过允许延迟。",
            schedule_signal_before_window: "最新信号在窗口开始前就已发布，等窗口内新发布的信号。",
            schedule_subscription_open: "当前跟单方案仍有未结算轮次或待执行任务。",
            schedule_daily_risk_stopped: "今日已被每日风控停止。",
            schedule_signal_not_dispatched: "信号未成功派发，可在窗口内重试。",
            schedule_started: "定时窗口已启动一轮。",
        };
        if (scheduleReasons[event.reason]) {
            return scheduleReasons[event.reason];
        }
        if (event.reason === "multiple_metrics_matched") {
            return "当前方案多指标同时命中，已仅跳过该方案" + (matchedText ? "：" + matchedText : "");
        }
        if (event.reason === "subscription_not_ready_for_restart") {
            const restartState = (event.snapshot && event.snapshot.restart_state) || {};
            const statDate = event.snapshot && event.snapshot.stat_date ? String(event.snapshot.stat_date) : "";
            const prefix = statDate ? ("统计日 " + statDate + "：") : "";
            const thresholdStatus = String(restartState.threshold_status || "").trim();
            if (thresholdStatus === "profit_target_hit") {
                return prefix + "当前方案已触发止盈，但未处于待命触发，已跳过自动开始新一轮。";
            }
            if (thresholdStatus === "loss_limit_hit") {
                return prefix + "当前方案已触发止损，但未处于待命触发，已跳过自动开始新一轮。";
            }
            return prefix + "当前方案状态为" + subscriptionStatusText(String(restartState.subscription_status || "")) + "，且未触发止盈/止损重开条件，已跳过自动开始新一轮。";
        }
        return matchedText || event.reason || "--";
    }

    function conditionText(condition) {
        const type = condition.type || "hit_rate";
        const metric = metricOptions.find(function (item) { return item[0] === condition.metric; });
        const operator = operatorOptions.find(function (item) { return item[0] === condition.operator; });
        if (type === "always") return (metric ? metric[1] : condition.metric) + " · 无条件";
        const actualCount = condition["actual_" + type];
        const actual = actualCount == null ? "" : ("（当前" + (condition.streak_complete === false ? "至少" : "") + String(actualCount) + "期）");
        if (drawConditionTypes.includes(type)) {
            return groupDirectionLabel(condition.metric, condition.bet_value || "") + (type === "draw_absence" ? "连续不出" : "连续开出") + (operator ? operator[1] : condition.operator) + String(condition.threshold) + "期" + actual;
        }
        if (predictionStreakTypes.includes(type)) {
            return (metric ? metric[1] : condition.metric) + "（" + (condition.prediction_value ? "预测" + groupDirectionLabel(condition.metric, condition.prediction_value) : "不限方向") + "）" + (type === "hit_streak" ? "当前连中" : "当前连挂") + (operator ? operator[1] : condition.operator) + String(condition.threshold) + "期" + actual;
        }
        const windowSize = Number(condition.window_size || String(condition.window || "").replace("recent_", "") || 100);
        const sampleText = condition.min_sample_count ? "（样本>=" + String(condition.min_sample_count) + "）" : "";
        return (metric ? metric[1] : condition.metric) + "近" + String(windowSize || 100) + "期命中率" + (operator ? operator[1] : condition.operator) + String(condition.threshold) + "%" + sampleText;
    }

    function actionText(action) {
        const payload = action || {};
        const guardText = payload.skip_multiple_metrics_matched ? "；单个方案多指标同时命中时仅跳过该方案" : "";
        if (payload.play_filter_action === "matched_metric") {
            return "命中后切换到首个命中条件玩法" + guardText;
        }
        if (payload.play_filter_action === "fixed_metric") {
            const metric = metricOptions.find(function (item) { return item[0] === payload.fixed_metric; });
            return "命中后固定切换到" + (metric ? metric[1] : "指定玩法") + guardText;
        }
        return "命中后保持原玩法" + guardText;
    }

    function dailyRiskText(rule) {
        const payload = rule.daily_risk_control || {};
        if (!payload.enabled) {
            return "";
        }
        const parts = [];
        if (Number(payload.profit_target || 0) > 0) {
            parts.push("止盈 " + String(payload.profit_target));
        }
        if (Number(payload.loss_limit || 0) > 0) {
            parts.push("止损 " + String(payload.loss_limit));
        }
        const gate = payload.hit_rate_gate || {};
        if (gate.enabled) {
            parts.push((gate.basis === 'financial' ? '整期盈利率' : '预测覆盖命中率') + ' < ' + gate.threshold +
                '% 时熔断（有效样本满 ' + gate.min_settled_count + (gate.basis === 'financial' ? ' 期）' : ' 单）'));
        }
        return parts.length ? ("每日风控：" + parts.join(" / ")) : "";
    }

    function formatMoney(value, withSign) {
        const amount = Number(value || 0);
        const text = amount.toFixed(2);
        if (!withSign) {
            return text;
        }
        return amount > 0 ? ("+" + text) : text;
    }

    function ruleDailyStat(rule) {
        return rule && rule.daily_stat && typeof rule.daily_stat === "object" ? rule.daily_stat : null;
    }

    function dailyProfitText(rule) {
        const stat = ruleDailyStat(rule);
        if (!stat) {
            return "当日盈亏：--";
        }
        return String(stat.stat_date || "--") + "：净盈亏 " + formatMoney(stat.net_profit, true) +
            "（赢 " + formatMoney(stat.profit_amount, false) + " / 亏 " + formatMoney(stat.loss_amount, false) + "）";
    }

    function dailySettlementText(rule) {
        const stat = ruleDailyStat(rule);
        if (!stat) {
            return "";
        }
        let text = "已结算 " + String(stat.settled_event_count || 0) + " 单，命中 " + String(stat.hit_count || 0) +
            " / 未中 " + String(stat.miss_count || 0) + " / 回本 " + String(stat.refund_count || 0);
        const financialAvailable = ['financial_hit_count','financial_miss_count','financial_refund_count'].every(key => Number.isFinite(stat[key]));
        if (stat.execution_contract_version === 2) {
            text = '预测覆盖：已结算 ' + (stat.settled_event_count || 0) + ' 笔，命中 ' + (stat.hit_count || 0) +
                ' / 未中 ' + (stat.miss_count || 0) + ' / 退本 ' + (stat.refund_count || 0);
            text += financialAvailable ? '；整期盈亏：完成 ' + (stat.financial_settled_count ?? stat.financial_hit_count + stat.financial_miss_count + stat.financial_refund_count) +
                ' 期，盈利 ' + stat.financial_hit_count + ' / 亏损 ' + stat.financial_miss_count + ' / 持平 ' + stat.financial_refund_count : '；整期盈亏统计未提供';
        }
        const control = rule.daily_risk_control || {}, gate = control.hit_rate_gate || {};
        if (control.enabled && gate.enabled) {
            const financial = gate.basis === 'financial';
            if (financial && !financialAvailable) return text + '；整期盈亏统计未提供，暂不显示熔断有效样本和盈利率';
            const hits = Number(stat[financial ? 'financial_hit_count' : 'hit_count'] || 0), sample = hits + Number(stat[financial ? 'financial_miss_count' : 'miss_count'] || 0);
            const minimum = Number(gate.min_settled_count || 1);
            text += "；熔断有效样本 " + sample + " / " + minimum + (financial ? ' 期，整期盈利率 ' : ' 单，预测覆盖命中率 ') +
                (sample ? (100 * hits / sample).toFixed(2) + "%" : "—") +
                (financial ? '（持平不计入；' : '（回本不计入；') + (sample < minimum ? "样本未满" : "样本已满") + "）";
        }
        return text;
    }

    function executionContract(policy = {}) {
        return Object.fromEntries(['execution_contract_version','stat_date_basis','admission_date_basis']
            .filter(key => Object.hasOwn(policy,key)).map(key => [key,policy[key]]));
    }

    function executionContractText(policy = {}) {
        return policy.execution_contract_version === 2 ? '当前口径 v2 · 按开奖日记账，按决策日准入' :
            '旧版口径 v1 · 按' + (policy.stat_date_basis === 'settlement' ? '结算日期' : '开轮日期') + '归账';
    }

    function dailyStatusText(rule) {
        const stat = ruleDailyStat(rule);
        if (!stat || stat.status !== "stopped") {
            return "";
        }
        const reasonText = {
            daily_hit_rate_low: "当日命中率低于熔断阈值",
            profit_target_hit: "止盈",
            loss_limit_hit: "止损",
        }[String(stat.stopped_reason || "")] || String(stat.stopped_reason || "");
        return String(stat.stat_date || "--") + " 状态：已停止触发（" + reasonText + "）";
    }

    function isDailyRiskStopped(rule) {
        const stat = ruleDailyStat(rule);
        return Boolean(stat && stat.status === "stopped");
    }

    function ruleActiveRuns(rule) {
        return rule && Array.isArray(rule.active_runs) ? rule.active_runs : [];
    }

    function activeRunText(rule) {
        const runs = ruleActiveRuns(rule);
        if (!runs.length) {
            return "";
        }
        const today = String(rule.stat_date || "");
        const dates = runs.map(function (run) { return String(run.stat_date || "--"); });
        // 轮次多时只留首尾，避免一行铺满几十个日期
        const shown = dates.length > 5 ? dates.slice(0, 2).concat(["…"], dates.slice(-2)) : dates;
        const head = "在跑轮次 " + String(dates.length) + " 个：" + shown.join("、");
        const staleCount = dates.filter(function (date) { return date < today; }).length;
        // 每日开轮额度只对定时触发生效，条件触发不受跨日闸约束，别在那边报警
        if (staleCount) {
            return head + "（其中 " + String(staleCount) + " 个是上一日启动，当前仍在运行；不占今天的新开额度）";
        }
        return head;
    }

    function stopCurrentRunText(result, rule) {
        if (!result || !result.stopped) {
            return "这条规则当前没有在跑的轮次。";
        }
        const runCount = Array.isArray(result.stopped_runs) ? result.stopped_runs.length : (Array.isArray(result.runs) ? result.runs.length : 0);
        const parts = ["已结束本规则 " + String(runCount) + " 个在跑轮次"];
        if (result.cancelled_event_count) {
            parts.push("取消排队 " + String(result.cancelled_event_count) + " 单");
        }
        if (result.expired_job_count) {
            parts.push("跳过未执行任务 " + String(result.expired_job_count) + " 个");
        }
        const summary = parts.join("，") + "。";
        const nextStep = rule && Array.isArray(rule.cycle_runtime) && rule.cycle_runtime.length
            ? "过关方案可在运行详情中恢复待命，已用次数和历史盈亏保留。"
            : (rule && rule.trigger_mode === "condition_schedule" ? "后续启动仍需同时满足允许时段、触发条件和风控。" : (rule && rule.trigger_mode === "schedule" ? "后续启动仍需满足允许的定时窗口和风控。" : "后续启动仍需满足新的触发条件和风控。"));
        if (result.pending_settlement_count) {
            return summary + "仍有 " + String(result.pending_settlement_count) +
                " 单已下注待结算，已发送单不会撤销。" + nextStep;
        }
        return summary + nextStep;
    }

    function isRollSubscription(item) {
        const strategy = item.strategy_v2 || item.strategy || {};
        return Boolean((strategy.staking_policy || {}).mode === "win_streak_roll" ||
            (item.strategy && item.strategy.win_streak_roll));
    }

    function cycleNumber(value, money) {
        if (value === null || value === undefined || value === "" || !Number.isFinite(Number(value))) return "—";
        return money ? Number(value).toFixed(2) : String(value);
    }

    function cycleHistoryItemsHtml(items) {
        const labels = {
            awaiting_reconciliation: "历史结果待核对",
            awaiting_settlement: "历史投注待结算",
            resolved: "历史账务已处理",
        };
        return items.map(function (item) {
            const credit = item.capital_credit === null || item.capital_credit === undefined ? "尚未确定" : cycleNumber(item.capital_credit, true);
            const creditLabel = item.capital_disposition === "independent_cycle_return" ? "独立周期返还" :
                (item.credit_applied_run_id ? "已用于后续轮次的返还" : "待用于后续轮次的返还");
            return '<li class="cycle-history-item"><div class="cycle-history-head"><strong>轮次 #' + escapeHtml(item.rule_run_id) +
                '</strong><span>' + escapeHtml(labels[item.status] || "状态未知") + '</span></div>' +
                '<p class="meta-line">原统计日 ' + escapeHtml(item.stat_date || "—") + ' · 路由 #' + escapeHtml(item.route_id) +
                (item.issue_no ? ' · 第 ' + escapeHtml(item.issue_no) + ' 期' : '') + '</p>' +
                '<p class="meta-line">保留本金 ' + escapeHtml(cycleNumber(item.reserved_stake, true)) + ' · ' + creditLabel + ' ' + escapeHtml(credit) + '</p>' +
                (item.credit_applied_run_id ? '<p class="meta-line">已记入轮次 #' + escapeHtml(item.credit_applied_run_id) + '</p>' : '') +
                (item.detached_at ? '<p class="meta-line">执行结束于 ' + escapeHtml(item.detached_at) + '</p>' : '') +
                (item.recovery_error ? '<p class="meta-line cycle-recovery-error">历史账务数据异常，后台保留原记录继续核查。</p>' : '') + '</li>';
        }).join("");
    }

    function cycleRecoveryHtml(rule, runtime) {
        if (!runtime.last_interrupted_run_id && !(Number(runtime.unresolved_run_count) > 0) && !(Number(runtime.pending_capital_credit) > 0)) return "";
        const panelId = "cycle-history-" + rule.id + "-" + runtime.subscription_id;
        return '<aside class="cycle-recovery-summary" aria-label="历史轮次账务"><strong>历史轮次账务</strong>' +
            '<p class="meta-line">未决旧轮 ' + escapeHtml(cycleNumber(runtime.unresolved_run_count)) + ' · 保留本金 ' +
            escapeHtml(cycleNumber(runtime.reserved_stake, true)) + ' · 待用于后续轮次的返还 ' +
            escapeHtml(cycleNumber(runtime.pending_capital_credit, true)) + '</p>' +
            '<p class="meta-line">旧轮已结束执行，历史核对不占用当前轮次。后续启动仍按原计划、次数与风控执行。</p>' +
            '<p class="meta-line">以上为策略资金记录，不是目标账户实时余额。</p>' +
            '<button class="tiny-btn cycle-history-toggle" type="button" data-id="' + escapeHtml(rule.id) +
            '" data-subscription-id="' + escapeHtml(runtime.subscription_id) + '" aria-expanded="false" aria-controls="' + escapeHtml(panelId) +
            '">查看历史账务</button><div class="cycle-history-panel" id="' + escapeHtml(panelId) + '" hidden></div></aside>';
    }

    async function loadCycleHistory(button, append) {
        const summary = button.closest(".cycle-recovery-summary");
        const panel = summary && summary.querySelector(".cycle-history-panel");
        if (!panel || panel.dataset.loading === "true") return;
        const toggle = summary.querySelector(".cycle-history-toggle");
        const ruleId = Number(toggle.dataset.id);
        const subscriptionId = Number(toggle.dataset.subscriptionId);
        if (!Number.isSafeInteger(ruleId) || ruleId <= 0 || !Number.isSafeInteger(subscriptionId) || subscriptionId <= 0) return;
        const token = dataLoadToken;
        const cursor = append ? Number(panel.dataset.cursor) : null;
        panel.hidden = false;
        toggle.setAttribute("aria-expanded", "true");
        toggle.textContent = "收起历史账务";
        panel.dataset.loading = "true";
        panel.setAttribute("aria-busy", "true");
        if (!append) panel.innerHTML = '<ul class="cycle-history-list"></ul>';
        const previousFeedback = panel.querySelector(".cycle-history-feedback");
        if (previousFeedback) previousFeedback.remove();
        const more = panel.querySelector(".cycle-history-more");
        if (more) more.remove();
        panel.insertAdjacentHTML("beforeend", '<div class="cycle-history-feedback" role="status">正在加载历史账务…</div>');
        try {
            const payload = await request("/api/platform/auto-trigger-rules/" + ruleId + "/cycle-recoveries?subscription_id=" + subscriptionId +
                "&limit=20" + (cursor ? "&before_id=" + cursor : ""));
            if (token !== dataLoadToken || !panel.isConnected) return;
            if (!Array.isArray(payload.items) || payload.items.some(item => !item || typeof item !== "object")) throw new Error("invalid history response");
            const next = payload.next_cursor;
            if (next !== null && next !== undefined && (!Number.isSafeInteger(next) || next <= 0 || (cursor && next >= cursor))) throw new Error("invalid history cursor");
            panel.querySelector(".cycle-history-list").insertAdjacentHTML("beforeend", cycleHistoryItemsHtml(payload.items));
            panel.querySelector(".cycle-history-feedback").remove();
            if (!panel.querySelector(".cycle-history-item")) panel.insertAdjacentHTML("beforeend", '<p class="meta-line cycle-history-feedback" role="status">暂无中断轮次账务。</p>');
            panel.dataset.loaded = "true";
            panel.dataset.cursor = next || "";
            if (next) panel.insertAdjacentHTML("beforeend", '<button class="tiny-btn cycle-history-more" type="button">加载更早账务</button>');
        } catch (error) {
            if (token !== dataLoadToken || !panel.isConnected) return;
            const feedback = panel.querySelector(".cycle-history-feedback");
            feedback.innerHTML = '<p class="meta-line" role="alert">历史账务加载失败，请重试。</p><button class="tiny-btn cycle-history-retry" type="button" data-append="' + (append ? "true" : "false") + '">重新加载历史账务</button>';
        } finally {
            panel.dataset.loading = "false";
            panel.removeAttribute("aria-busy");
        }
    }

    function cycleResumeBlock(rule, runtime) {
        if (runtime.outside_scope) return "已移出规则范围，仅保留运行记录";
        if (rule.status !== "active") return "规则未启用";
        const canResumeLegacyCycle = (rule.cycle_policy || {}).mode === "rule" &&
            ["cycle_target_hit", "cycle_balance_depleted"].includes(String((ruleDailyStat(rule) || {}).stopped_reason || ""));
        if (isDailyRiskStopped(rule) && !canResumeLegacyCycle) return "规则当天仍处于停止状态，请先处理规则日风控";
        if (!Array.isArray(runtime.routes) || !Object.hasOwn(runtime, "starts_today")) return "过关状态不可用";
        if (runtime.routes.some(function (route) { return Boolean(route.pending_issue); })) return "还有已发送单待结算";
        if (["running", "continuation"].includes(runtime.status)) return "当前仍在运行或等待续开";
        if (runtime.status === "waiting") return "已经处于等待触发状态";
        if (!Object.hasOwn(cycleStatusLabels, runtime.status)) return "过关状态不可用";
        if (runtime.status === "blocked" && runtime.stop_reason !== "manual_stop") return "历史过关状态需核对，自动续投已暂停";
        const starts = Number(runtime.starts_today);
        const limit = Number(runtime.max_starts_per_day);
        if (Number.isFinite(limit) && limit > 0 && starts >= limit) return "今日启动次数已满，调整上限后再恢复待命";
        const item = state.subscriptions.find(function (sub) { return Number(sub.id) === Number(runtime.subscription_id); });
        if (!item || !isTriggerableSubscription(item)) return "关联跟单方案未就绪";
        const source = sourceById(item.source_id);
        if (!source || source.status !== "active") return "信号来源未启用";
        return "";
    }

    function cycleRuntimeHtml(rule) {
        if (!Array.isArray(rule.cycle_runtime)) {
            return '<p class="meta-line">过关状态不可用，请刷新后重试。</p>';
        }
        if (!rule.cycle_runtime.length) return '';
        const historical = state.statDate !== todayDateString();
        const cards = rule.cycle_runtime.map(function (runtime) {
            const routes = Array.isArray(runtime.routes) ? runtime.routes : [];
            const blockReason = cycleResumeBlock(rule, runtime);
            const name = runtime.subscription_name || ("方案 " + runtime.subscription_id);
            const routeMarkup = routes.map(function (route) {
                const inherited = !(rule.routes || []).length;
                const routeName = inherited ? ("继承方案投递" + (route.route_name ? " · " + route.route_name : "")) : (route.route_name || "投递群组");
                return '<li><strong>' + escapeHtml(routeName) + '</strong><p class="meta-line">策略余额 ' + escapeHtml(cycleNumber(route.balance, true)) +
                    ' · 滚仓注额 ' + escapeHtml(cycleNumber(route.cycle_stake, true)) + ' · 连续盈利 ' +
                    escapeHtml(cycleNumber(route.win_streak)) + ' / ' + escapeHtml(cycleNumber(route.target_streak)) + ' 关</p>' +
                    (Number(route.current_top_up_amount) > 0 ? '<p class="meta-line">本轮补充策略本金 ' + escapeHtml(cycleNumber(route.current_top_up_amount, true)) + '</p>' : '') +
                    (route.pending_issue ? '<p class="meta-line">第 <span class="mono">' + escapeHtml(route.pending_issue) + '</span> 期待结算</p>' : '') + '</li>';
            }).join("");
            const startDate = runtime.start_stat_date;
            const reason = runtime.stop_reason ? (cycleReasonLabels[runtime.stop_reason] || (runtime.status === "blocked" ? "历史过关状态需核对，自动续投已暂停" : "当前暂不可启动")) : "";
            return '<section class="cycle-runtime-card" tabindex="-1" data-cycle-subscription="' + escapeHtml(runtime.subscription_id) + '">' +
                '<div class="cycle-runtime-head"><strong>' + escapeHtml(name) + '</strong><span class="cycle-state">' + escapeHtml(cycleStatusLabels[runtime.status] || "状态未知") + '</span></div>' +
                (runtime.outside_scope ? '<p class="meta-line">已移出规则范围，仅保留运行记录</p>' : '') +
                '<p class="meta-line">' + escapeHtml(runtime.stat_date || state.statDate) + ' · 所选日已启动 ' + escapeHtml(cycleNumber(runtime.starts_today)) + ' / ' + escapeHtml(runtime.max_starts_per_day === 0 ? '不限' : cycleNumber(runtime.max_starts_per_day)) + ' 轮</p>' +
                ((runtime.window_starts || []).length ? '<p class="meta-line">各时段已启动：' + escapeHtml(runtime.window_starts.map(window => window.start + ' ' + window.starts_count + ' / ' + (runtime.max_starts_per_window === 0 ? '不限' : runtime.max_starts_per_window)).join('；')) + '</p>' : '') +
                (startDate ? '<p class="meta-line">当前或最近一轮启动日：' + escapeHtml(startDate) + (runtime.status === "running" && startDate < todayDateString() ? ' · 上一日启动，当前仍在运行' : '') + '</p>' : '') +
                (reason ? '<p class="meta-line">' + escapeHtml(reason) + '</p>' : '') +
                (routes.length ? '<ul class="cycle-route-states">' + routeMarkup + '</ul>' : '<p class="meta-line">尚未启动过关轮次。</p>') +
                (runtime.status === "running" && !routes.some(function (route) { return route.pending_issue; }) ? '<p class="meta-line">等待下一期信号。</p>' : '') +
                (runtime.status === "continuation" ? '<p class="meta-line">等待下一可投注信号，不重新等待触发条件。</p>' : '') +
                cycleRecoveryHtml(rule, runtime) +
                (!historical && ["day_closed", "blocked"].includes(runtime.status) ? '<div class="cycle-runtime-actions"><button class="tiny-btn resume-cycle-btn" type="button" data-id="' + escapeHtml(rule.id) + '" data-subscription-id="' + escapeHtml(runtime.subscription_id) + '" aria-label="' + escapeHtml('恢复规则“' + rule.name + '”下方案“' + name + '”待命') + '"' + (blockReason ? ' disabled' : '') + '>恢复本方案待命</button>' + (blockReason ? '<p class="meta-line">' + escapeHtml(blockReason) + '</p>' : '') + '</div>' : '') + '</section>';
        });
        const content = cards.slice(0, 3).join("") + (cards.length > 3 ? '<details class="cycle-runtime-more"><summary>展开其余 ' + (cards.length - 3) + ' 个方案</summary>' + cards.slice(3).join("") + '</details>' : '');
        return '<details class="cycle-runtime" data-cycle-rule="' + escapeHtml(rule.id) + '"><summary>过关运行 · ' + cards.length + ' 个方案</summary>' + content +
            (historical ? '<button class="ghost-btn cycle-today-btn" type="button">切回今天操作</button>' : '') + '</details>';
    }

    function ruleLaunchSummary(rule) {
        const subs = state.subscriptions.filter(item => rule.scope_mode === 'all_subscriptions' ? item.status !== 'archived' : (rule.subscription_ids || []).includes(Number(item.id)));
        const labels = Object.fromEntries(settlementRuleOptions);
        const ruleMetrics = [...(rule.conditions || []), ...(rule.guard_groups || []).flatMap(group => group.conditions || [])]
            .map(condition => condition.metric).filter(Boolean);
        if (rule.action?.play_filter_action === 'fixed_metric' && rule.action.fixed_metric) ruleMetrics.push(rule.action.fixed_metric);
        return subs.map(sub => {
            const routes = (rule.routes || []).filter(route => route.status === 'active');
            const details = (rule.routes?.length ? routes : [null]).map(route => {
                const stakingOverride = route?.staking_mode === 'override';
                const staking = stakingOverride ? route.staking_policy || {} : sub.strategy_v2?.staking_policy || {};
                const metric = route?.play_filter_mode === 'fixed_metric' ? route.play_filter?.fixed_metric :
                    staking.play_type || (ruleMetrics.length && new Set(ruleMetrics).size === 1 ? ruleMetrics[0] : '');
                const executionLimits = staking.execution_limits;
                const limitSummary = executionLimits?.version === 1
                    ? ' · 执行预算 ' + Number(executionLimits.initial_capital).toFixed(2) + ' 元；' +
                        (['kill_group', 'double_group'].includes(metric) ? '每份' : '单注') +
                        '上限 ' + Number(executionLimits.max_stake).toFixed(2) + ' 元；跨日延续'
                    : '';
                const base = staking.base_amount || staking.fixed_amount || staking.base_stake;
                const cycle = staking.chase ? (staking.mode === 'martingale' ? '分段倍投 ' + staking.multiplier + ' 倍 · ' : '分段均注 · ') + staking.chase.max_losses + ' 层 · ' : staking.mode === 'win_streak_roll' ? '过 ' + staking.target_streak + ' 关 · ' : '';
                const amount = base != null ? '起始 ' + base : '跟随来源金额';
                const override = route?.settlement_mode === 'override';
                const policy = override ? route.settlement_policy || {} : sub.strategy_v2?.settlement_policy || {};
                const text = policy.rule_source === 'follow_signal' || !policy.settlement_rule_id ? '跟随来源赔率' : labels[policy.settlement_rule_id] || policy.settlement_rule_id;
                const custom = Object.keys(policy.odds_overrides || {}).length ? '（含自定义赔率）' : '';
                return (route?.name ? route.name + '：' : '') + cycle + amount + (stakingOverride ? '（路由金额）' : '') +
                    limitSummary + ' · 新轮结算：' + text + custom + (override ? '（路由覆盖）' : '（继承方案）');
            }).join('；');
            return (sub.name || '方案 #' + sub.id) + ' · ' + (details || '尚无启用的投递路由');
        }).join('\n');
    }

    function renderLaunchPreview(rule) {
        const box = $('ruleLaunchPreview');
        const button = $('enableSavedRuleBtn');
        if (!box || !button) return;
        button.hidden = !rule?.id || rule.status === 'active' || rule.status === 'archived';
        button.disabled = false;
        if (!rule?.id) { box.textContent = '保存规则不会启动。保存后可启用规则并让关联方案待命。'; return; }
        const windows = rule.trigger_mode === 'condition' ? '' : (rule.schedule?.windows || []).map(w => w.start + '–' + w.end).join(' / ');
        const timing = windows ? ('北京时间 ' + windows) : '满足配置条件时';
        const hasRoll = state.subscriptions.some(sub => (rule.scope_mode === 'all_subscriptions' || (rule.subscription_ids || []).includes(Number(sub.id))) && sub.strategy_v2?.staking_policy?.mode === 'win_streak_roll');
        const quota = hasRoll && rule.cycle_policy?.mode === 'rule' ? (rule.cycle_policy.max_starts_per_day === 0 ? ' · 过关每日开轮不限，仍受风控约束。' : ' · 过关每个方案每日最多 ' + rule.cycle_policy.max_starts_per_day + ' 轮。') : ' · 按配置的条件、时段和冷却启动。';
        const windowQuota = hasRoll && windows && rule.cycle_policy?.mode === 'rule' ? ((rule.cycle_policy.max_starts_per_window ?? 1) === 0 ? ' 每个时段不限轮数。' : ' 每个时段最多 ' + (rule.cycle_policy.max_starts_per_window ?? 1) + ' 轮。') : '';
        const carryHint = windows ? (rule.schedule?.allow_pre_window_signal ? ' 允许时段前仍有效信号。' : ' 仅时段内新信号。') : '';
        box.textContent = ruleLaunchSummary(rule) + '\n' + timing + quota + windowQuota + carryHint +
            (rule.status === 'active' ? '规则已启用；保存编辑不会重新启动当前轮次。' : '启用时会同时将关联方案设为自动待命；若当前时段和条件满足，可能立即开始。');
    }

    async function enableRule(ruleId) {
        await request('/api/platform/auto-trigger-rules/' + ruleId + '/status', {method:'POST',body:{status:'active'}});
        await loadData();
        setStatus('规则已启用，关联方案已进入自动待命；后续只由规则启动。', false);
    }

    function renderRuleList() {
        const list = $("ruleList");
        const subscriptionFilter = $("ruleSubscriptionFilter");
        if (subscriptionFilter) {
            subscriptionFilter.innerHTML = '<option value="">全部方案</option>' + state.subscriptions.map(function (item) {
                return '<option value="' + escapeHtml(item.id) + '">' + escapeHtml(subscriptionLabel(item)) + '</option>';
            }).join("");
            subscriptionFilter.value = state.linkedSubscriptionId;
        }
        const visibleRules = state.rules.filter(function (rule) {
            return !state.linkedSubscriptionId || rule.scope_mode === "all_subscriptions" || (rule.subscription_ids || []).some(function (id) { return String(id) === state.linkedSubscriptionId; });
        });
        if (!visibleRules.length) {
            list.innerHTML = '<div class="empty-state">当前范围暂无规则。可以新建规则并关联跟单方案。</div>';
            return;
        }
        list.innerHTML = visibleRules.map(function (rule) {
            const selected = String(rule.id) === String(state.editingRuleId) ? " is-active" : "";
            const scope = rule.scope_mode === "all_subscriptions" ? "全部跟单方案" : ("指定 " + String((rule.subscription_ids || []).length) + " 个方案");
            const isSchedule = String(rule.trigger_mode || "condition") === "schedule";
            const isCombined = rule.trigger_mode === "condition_schedule";
            const hasSchedule = isSchedule || isCombined;
            const conditions = (rule.conditions || []).map(conditionText).join("；") || "--";
            const schedule = rule.schedule || {};
            const scheduleText = hasSchedule ? ((isCombined ? "条件检查时段：" : "定时触发：") + ((schedule.windows || []).map(function (item) {
                return String(item.start || "") + "-" + String(item.end || "");
            }).join(" / ") || "未配置") + (isCombined ? "；时段内满足条件才开轮" : "") + ((rule.cycle_policy || {}).mode === "rule" ? ((rule.cycle_policy.max_starts_per_window ?? 1) === 0 ? "；过关每时段不限轮数" : "；过关每时段最多 " + (rule.cycle_policy.max_starts_per_window ?? 1) + " 轮") : "；过关沿用原有设置")) : "";
            const guardGroups = (rule.guard_groups || []).map(function (group, index) {
                const groupConditions = (group.conditions || []).map(conditionText).join("；") || "--";
                return "条件区" + String(index + 1) + "：" + groupConditions;
            }).join(" / ");
            const routeCount = (rule.routes || []).filter(function (route) { return route.status !== "archived"; }).length;
            const stoppedRouteCount = (rule.routes || []).filter(function (route) {
                return route.daily_stat && route.daily_stat.status === "stopped";
            }).length;
            const blockedSubscriptions = state.subscriptions.filter(function (item) {
                return (rule.subscription_ids || []).some(function (id) { return Number(id) === Number(item.id); }) &&
                    (!isTriggerableSubscription(item) || !sourceById(item.source_id) || sourceById(item.source_id).status !== "active");
            }).map(function (item) {
                const source = sourceById(item.source_id);
                return subscriptionLabel(item) + (source && source.status !== "active" ? " / 来源" + subscriptionStatusText(source.status) : "");
            });
            return '' +
                '<article class="rule-card' + selected + '">' +
                    '<div class="rule-card-head"><div><strong>' + escapeHtml(rule.name) + '</strong><p class="meta-line">' + escapeHtml(scope) + '</p></div>' + statusPill(rule.status) + '</div>' +
                    '<p class="meta-line">' + (rule.scope_mode === "all_subscriptions" ? '<a href="/autobet/subscriptions">查看全部跟单方案</a>' : (rule.subscription_ids || []).map(function (id) {
                        const sub = state.subscriptions.find(function (item) { return Number(item.id) === Number(id); });
                        return '<a href="/autobet/subscriptions?subscription_id=' + encodeURIComponent(id) + '">' + escapeHtml(sub ? subscriptionLabel(sub) : "方案 #" + id) + '</a>';
                    }).join(" · ")) + '</p>' +
                    (hasSchedule ? '<p class="meta-line">' + escapeHtml(scheduleText) + '</p>' : '') +
                    (rule.lab_origin ? '<p class="meta-line rule-origin-label">来自实验 · ' + escapeHtml(rule.lab_origin.source_name || rule.lab_origin.experiment_name) + '</p>' : '') +
                    (!isSchedule ? '<p class="meta-line">' + escapeHtml("开始条件：" + conditions) + '</p>' : '') +
                    (blockedSubscriptions.length ? '<p class="meta-line">未就绪：' + escapeHtml(blockedSubscriptions.join("；")) + '</p>' : '') +
                    (hasSchedule && rule.schedule_status ? '<p class="meta-line">' + escapeHtml(isCombined ? "当前" : (rule.stat_date || "当前统计日")) + ' 定时状态：' + escapeHtml(rule.schedule_status) + '</p>' : '') +
                    (guardGroups ? '<p class="meta-line">同时达成：' + escapeHtml(guardGroups) + '</p>' : '') +
                    '<p class="meta-line rule-settlement-summary">' + escapeHtml(ruleLaunchSummary(rule)).replace(/\n/g, '<br>') + '</p>' +
                    '<p class="meta-line">' + escapeHtml(actionText(rule.action)) + '</p>' +
                    '<p class="meta-line">当前规则：' + escapeHtml(executionContractText(rule.daily_risk_control)) + '</p>' +
                    (rule.daily_stat ? '<p class="meta-line">所选日：' + escapeHtml(executionContractText(rule.daily_stat)) + '</p>' : '') +
                    (rule.execution_contract_switch ? '<p class="meta-line">' + escapeHtml(rule.execution_contract_switch.effective_stat_date) + ' 起切换为当前口径，之前的历史口径保留。</p>' : '') +
                    (routeCount ? '<p class="meta-line">投注路由：' + escapeHtml(routeCount) + ' 条' + (stoppedRouteCount ? '，今日已停 ' + escapeHtml(stoppedRouteCount) + ' 条' : '') + '</p>' : '') +
                    (dailyRiskText(rule) ? '<p class="meta-line">' + escapeHtml(dailyRiskText(rule)) + '</p>' : '') +
                    '<p class="meta-line">' + escapeHtml(dailyProfitText(rule)) + '</p>' +
                    '<p class="meta-line">' + escapeHtml(dailySettlementText(rule)) + '</p>' +
                    (dailyStatusText(rule) ? '<p class="meta-line">' + escapeHtml(dailyStatusText(rule)) + '</p>' : '') +
                    (activeRunText(rule) ? '<p class="meta-line">' + escapeHtml(activeRunText(rule)) + '</p>' : '') +
                    '<p class="meta-line">冷却 <span class="mono">' + escapeHtml(rule.cooldown_issues) + '</span> 期，上次触发 <span class="mono">' + escapeHtml(rule.last_triggered_issue_no || "--") + '</span></p>' +
                    cycleRuntimeHtml(rule) +
                    '<div class="rule-actions">' +
                        '<button class="tiny-btn edit-rule-btn" type="button" data-id="' + escapeHtml(rule.id) + '">编辑</button>' +
                        (rule.status === 'archived' ? '' : '<a class="tiny-btn" href="/live?auto=' + encodeURIComponent(rule.id) + '">策略直播</a>') +
                        '<button class="tiny-btn copy-rule-btn" type="button" data-id="' + escapeHtml(rule.id) + '">复制为未启用规则</button>' +
                        '<button class="tiny-btn run-rule-btn" type="button" data-id="' + escapeHtml(rule.id) + '">检查</button>' +
                        (isDailyRiskStopped(rule) || stoppedRouteCount ? '<button class="tiny-btn resume-rule-btn" type="button" data-id="' + escapeHtml(rule.id) + '">恢复规则日风控</button>' : '') +
                        (ruleActiveRuns(rule).length ? '<button class="tiny-btn stop-run-btn" type="button" data-id="' + escapeHtml(rule.id) + '">结束本规则当前轮次</button>' : '') +
                        '<button class="tiny-btn status-rule-btn" type="button" data-id="' + escapeHtml(rule.id) + '" data-status="' + (rule.status === "active" ? "inactive" : "active") + '">' + (rule.status === "active" ? "暂停规则" : "启用规则并让方案待命") + '</button>' +
                        (rule.status === "archived" ? '' : '<button class="tiny-btn status-rule-btn" type="button" data-id="' + escapeHtml(rule.id) + '" data-status="archived">归档</button>') +
                        (rule.status === "archived" ? '<button class="tiny-btn danger-btn delete-rule-btn" type="button" data-id="' + escapeHtml(rule.id) + '">删除</button>' : '') +
                    '</div>' +
                '</article>';
        }).join("");
    }

    function renderEvents() {
        const list = $("eventList");
        const summary = $("eventSummary");
        const statusCounts = state.events.reduce(function (counts, event) {
            const key = String(event.status || "unknown");
            counts[key] = (counts[key] || 0) + 1;
            return counts;
        }, {});
        summary.innerHTML = [
            ["已触发", statusCounts.triggered || 0, "triggered"],
            ["失败", statusCounts.failed || 0, "failed"],
            ["跳过", statusCounts.skipped || 0, "skipped"],
            ["已加载", state.events.length, "loaded"],
        ].map(function (item) {
            return '<span class="event-summary-pill ' + escapeHtml(item[2]) + '">' + escapeHtml(item[0]) + ' <strong>' + escapeHtml(item[1]) + '</strong></span>';
        }).join("");
        if (!state.events.length) {
            list.innerHTML = '<div class="empty-state">' + (state.eventStatusFilter === "all" ? "暂无触发记录。" : "当前筛选条件下没有触发记录。") + '</div>';
            return;
        }
        list.innerHTML = state.events.map(function (event) {
            const matched = eventReasonText(event);
            return '' +
                '<article class="event-card">' +
                    '<div class="event-card-head"><div><strong>' + escapeHtml(event.rule_name || ("规则 #" + event.rule_id)) + '</strong><p class="meta-line">' + escapeHtml(event.source_name || ("来源 #" + event.source_id)) + ' / 跟单 #' + escapeHtml(event.subscription_id || "--") + '</p></div>' + statusPill(event.status) + '</div>' +
                    '<p class="meta-line">期号 <span class="mono">' + escapeHtml(event.latest_issue_no || "--") + '</span>，原因：' + escapeHtml(matched) + '</p>' +
                    '<p class="meta-line">' + escapeHtml(event.created_at || "") + '</p>' +
                '</article>';
        }).join("");
    }

    function renderSubscriptionOptions(selectedIds) {
        const selected = new Set((selectedIds || []).map(function (item) { return String(item); }));
        $("subscriptionSelect").innerHTML = state.subscriptions.filter(function (item) {
            return item.status !== "archived" || selected.has(String(item.id));
        }).map(function (item) {
            return '<option value="' + escapeHtml(item.id) + '"' + (selected.has(String(item.id)) ? " selected" : "") + '>' + escapeHtml(subscriptionLabel(item)) + '</option>';
        }).join("");
    }

    function options(optionsList, current) {
        return optionsList.map(function (option) {
            return '<option value="' + escapeHtml(option[0]) + '"' + (String(option[0]) === String(current) ? " selected" : "") + '>' + escapeHtml(option[1]) + '</option>';
        }).join("");
    }

    function conditionValueOptions(type, metric) {
        const values = (drawValuesByMetric[metric] || drawValuesByMetric.big_small).map(function (value) { return [value, groupDirectionLabel(metric, value)]; });
        return drawConditionTypes.includes(type) ? values : [["", "不限"]].concat(values);
    }

    function groupDirectionLabel(metric, value) {
        if (metric === "kill_group") return "杀" + value + "（其余三组）";
        if (metric === "double_group") return String(value).replace("+", "＋");
        return value;
    }

    function conditionRowHtml(condition) {
        const item = condition || {type: "hit_rate", metric: "big_small", operator: "lt", threshold: 40, min_sample_count: 100};
        const conditionType = item.type || "hit_rate";
        const thresholdLabel = conditionType === "miss_streak" ? "连挂期数" : "阈值 %";
        const windowSize = Number(item.window_size || String(item.window || "").replace("recent_", "") || 100);
        return '' +
            '<div class="condition-row">' +
                '<label class="field"><span>条件</span><select class="text-input condition-type">' + options(conditionTypeOptions, conditionType) + '</select></label>' +
                '<label class="field"><span>玩法</span><select class="text-input condition-metric">' + options(metricOptions, item.metric) + '</select></label>' +
                '<label class="field condition-draw-value-field"><span class="condition-value-label">' + (drawConditionTypes.includes(conditionType) ? '开奖结果' : '预测方向') + '</span><select class="text-input condition-draw-value">' + options(conditionValueOptions(conditionType, item.metric), drawConditionTypes.includes(conditionType) ? item.bet_value : (item.prediction_value || "")) + '</select></label>' +
                '<label class="field condition-window-field"><span>统计期数</span><select class="text-input condition-window">' + options(hitRateWindowOptions, windowSize) + '</select></label>' +
                '<label class="field condition-operator-field"><span>比较</span><select class="text-input condition-operator">' + options(operatorOptions, item.operator) + '</select></label>' +
                '<label class="field condition-threshold-field"><span class="condition-threshold-label">' + escapeHtml(thresholdLabel) + '</span><input class="text-input condition-threshold" type="number" min="0" max="100" step="0.01" value="' + escapeHtml(item.threshold) + '"></label>' +
                '<label class="field condition-sample-field"><span>样本下限</span><input class="text-input condition-sample" type="number" min="1" step="1" value="' + escapeHtml(item.min_sample_count || 100) + '"></label>' +
                '<div class="condition-actions">' +
                    '<button class="ghost-btn move-condition-up-btn" type="button">上移</button>' +
                    '<button class="ghost-btn move-condition-down-btn" type="button">下移</button>' +
                    '<button class="ghost-btn remove-condition-btn" type="button">删除</button>' +
                '</div>' +
            '</div>';
    }

    function renderConditions(conditions) {
        $("conditionRows").innerHTML = (conditions && conditions.length ? conditions : [{metric: "big_small", operator: "lt", threshold: 40, min_sample_count: 100}]).map(conditionRowHtml).join("");
        $("conditionRows").querySelectorAll(".condition-row").forEach(updateConditionRowVisibility);
    }

    function guardGroupHtml(group, index) {
        const item = group || {};
        const title = item.name || ("条件区 " + String(index + 1));
        const conditions = item.conditions && item.conditions.length ? item.conditions : [{type: "miss_streak", metric: "big_small", operator: "gte", threshold: 5, min_sample_count: 100}];
        return '' +
            '<article class="guard-group-card" data-guard-group-index="' + escapeHtml(index) + '">' +
                '<div class="section-head guard-group-head">' +
                    '<div>' +
                        '<p class="panel-kicker">' + escapeHtml(title) + '</p>' +
                        '<h3>本区任一条件命中即通过</h3>' +
                    '</div>' +
                    '<div class="condition-actions">' +
                        '<button class="secondary-btn add-guard-condition-btn" type="button">添加条件</button>' +
                        '<button class="ghost-btn remove-guard-group-btn" type="button">删除条件区</button>' +
                    '</div>' +
                '</div>' +
                '<div class="condition-rows guard-condition-rows">' + conditions.map(conditionRowHtml).join("") + '</div>' +
            '</article>';
    }

    function renderGuardGroups(groups) {
        $("guardGroupRows").innerHTML = (groups || []).map(guardGroupHtml).join("");
        $("guardGroupRows").querySelectorAll(".condition-row").forEach(updateConditionRowVisibility);
    }

    function selectOptions(items, selectedValue, labeler) {
        return (items || []).map(function (item) {
            return '<option value="' + escapeHtml(item.id) + '"' + (String(item.id) === String(selectedValue || "") ? " selected" : "") + '>' +
                escapeHtml(labeler(item)) +
                '</option>';
        }).join("");
    }

    function settlementRulePreset(ruleId) {
        return SETTLEMENT_RULE_UI_PRESETS[String(ruleId || "")] || SETTLEMENT_RULE_UI_PRESETS.pc28_netdisk_regular;
    }

    function sameOddsValue(left, right) {
        return Math.round(Number(left) * 10000) === Math.round(Number(right) * 10000);
    }

    function parseOddsInputValue(raw) {
        const text = String(raw == null ? "" : raw).trim();
        if (!text) {
            return null;
        }
        const odds = Number(text);
        if (!Number.isFinite(odds) || odds <= 1 || odds > 1000) {
            throw new Error("自定义赔率必须大于 1 且不超过 1000");
        }
        return Math.round(odds * 10000) / 10000;
    }

    function comboOverrideValue(overrides, names, fallback) {
        const payload = overrides && typeof overrides === "object" ? overrides : {};
        const combo = payload.combo && typeof payload.combo === "object" ? payload.combo : {};
        for (let index = 0; index < names.length; index += 1) {
            if (combo[names[index]] != null && String(combo[names[index]]).trim() !== "") {
                return combo[names[index]];
            }
        }
        return fallback;
    }

    function routeOddsValues(ruleId, overrides) {
        const preset = settlementRulePreset(ruleId);
        const payload = overrides && typeof overrides === "object" ? overrides : {};
        return {
            bigSmall: payload.big_small != null ? payload.big_small : (payload.odd_even != null ? payload.odd_even : preset.bigSmall),
            comboSmallOddBigEven: comboOverrideValue(payload, ["小单", "大双"], payload.combo_small_odd_big_even != null ? payload.combo_small_odd_big_even : preset.comboSmallOddBigEven),
            comboBigOddSmallEven: comboOverrideValue(payload, ["大单", "小双"], payload.combo_big_odd_small_even != null ? payload.combo_big_odd_small_even : preset.comboBigOddSmallEven),
            refundHint: preset.refundHint,
        };
    }

    function fillRouteOddsInputs(card, ruleId, overrides) {
        const values = routeOddsValues(ruleId, overrides);
        const bigSmall = card.querySelector(".route-odds-big-small");
        const comboA = card.querySelector(".route-odds-combo-a");
        const comboB = card.querySelector(".route-odds-combo-b");
        const hint = card.querySelector(".route-settlement-hint");
        if (bigSmall) {
            bigSmall.value = values.bigSmall;
        }
        if (comboA) {
            comboA.value = values.comboSmallOddBigEven;
        }
        if (comboB) {
            comboB.value = values.comboBigOddSmallEven;
        }
        if (hint) {
            hint.textContent = values.refundHint;
        }
    }

    function collectRouteOddsOverrides(card, ruleId) {
        const preset = settlementRulePreset(ruleId);
        const overrides = {};
        const bigSmall = parseOddsInputValue(card.querySelector(".route-odds-big-small") && card.querySelector(".route-odds-big-small").value);
        if (bigSmall != null && !sameOddsValue(bigSmall, preset.bigSmall)) {
            overrides.big_small = bigSmall;
            overrides.odd_even = bigSmall;
        }
        const comboA = parseOddsInputValue(card.querySelector(".route-odds-combo-a") && card.querySelector(".route-odds-combo-a").value);
        if (comboA != null && !sameOddsValue(comboA, preset.comboSmallOddBigEven)) {
            overrides.combo = overrides.combo || {};
            overrides.combo["小单"] = comboA;
            overrides.combo["大双"] = comboA;
        }
        const comboB = parseOddsInputValue(card.querySelector(".route-odds-combo-b") && card.querySelector(".route-odds-combo-b").value);
        if (comboB != null && !sameOddsValue(comboB, preset.comboBigOddSmallEven)) {
            overrides.combo = overrides.combo || {};
            overrides.combo["大单"] = comboB;
            overrides.combo["小双"] = comboB;
        }
        return overrides;
    }

    function routeStakeAmountKey(policy) {
        return policy.mode === 'martingale' ? 'base_stake' : policy.mode === 'win_streak_roll' ? 'base_amount' : 'fixed_amount';
    }

    function routeRowHtml(route, index) {
        const item = route || {};
        const routeRiskMode = item.route_risk_mode || (item.risk_mode === "override" ? "override" : (item.risk_mode === "disabled" ? "disabled" : "inherit_rule"));
        const subscriptionRiskMode = item.subscription_risk_mode || (item.risk_mode === "disabled" ? "disabled" : (item.risk_mode ? "inherit_subscription" : "inherit_rule"));
        const settlementMode = item.settlement_mode || "inherit";
        const stakingMode = item.staking_mode || "inherit";
        const playFilterMode = item.play_filter_mode || "inherit";
        const templateMode = item.template_mode || "target_default";
        const routeRiskControl = item.route_risk_control || item.risk_control || {};
        const subscriptionRiskControl = item.subscription_risk_control || {};
        const settlementPolicy = item.settlement_policy || {};
        const oddsValues = routeOddsValues(settlementPolicy.settlement_rule_id || "pc28_netdisk_regular", settlementPolicy.odds_overrides);
        const stakingPolicy = item.staking_policy || {};
        const executionLimits = stakingPolicy.execution_limits || {};
        const executionLimitSummary = executionLimits.version === 1
            ? '本路由执行预算 ' + Number(executionLimits.initial_capital).toFixed(2) + ' 元；' +
                (['kill_group', 'double_group'].includes(item.play_filter?.fixed_metric || stakingPolicy.play_type) ? '每份' : '单注') + '上限 ' + Number(executionLimits.max_stake).toFixed(2) + ' 元；跨日延续'
            : '';
        const amountLabel = stakingPolicy.mode === 'martingale' ? '起注金额（倍投）' : stakingPolicy.mode === 'win_streak_roll' ? '每轮起始金额（过关）' : '固定金额（双组/杀组按每组合）';
        const overrideLabel = {martingale:'独立金额（倍投）',win_streak_roll:'独立金额（过关）',follow_source:'跟随来源金额（独立设置）'}[stakingPolicy.mode] || '固定金额';
        const playFilter = item.play_filter || {};
        return '' +
            '<article class="route-card" data-route-index="' + escapeHtml(index) + '">' +
                '<input type="hidden" class="route-id" value="' + escapeHtml(item.id || "") + '">' +
                '<div class="route-card-head">' +
                    '<strong>路由 ' + escapeHtml(index + 1) + '</strong>' +
                    '<button class="ghost-btn remove-route-btn" type="button">删除</button>' +
                '</div>' +
                '<div class="route-grid">' +
                    '<label class="field"><span>投递群组</span><select class="text-input route-target" required>' + selectOptions(state.deliveryTargets, item.delivery_target_id, targetLabel) + '</select></label>' +
                    '<label class="field"><span>名称</span><input class="text-input route-name" type="text" value="' + escapeHtml(item.name || "") + '" placeholder="例如：正式群"></label>' +
                    '<label class="field"><span>状态</span><select class="text-input route-status">' + options([["active", "启用"], ["inactive", "停用"], ["archived", "归档"]], item.status || "active") + '</select></label>' +
                    '<label class="field"><span>路由风控</span><select class="text-input route-risk-mode">' + options([["inherit_rule", "继承规则默认"], ["override", "单独设置"], ["disabled", "关闭"]], routeRiskMode) + '</select></label>' +
                    '<div class="route-risk-fields">' +
                        '<label class="field"><span>路由止盈</span><input class="text-input route-profit-target" type="number" min="0" step="0.01" value="' + escapeHtml(routeRiskControl.profit_target || 0) + '"></label>' +
                        '<label class="field"><span>路由止损</span><input class="text-input route-loss-limit" type="number" min="0" step="0.01" value="' + escapeHtml(routeRiskControl.loss_limit || 0) + '"></label>' +
                        '<label class="field"><span>命中率熔断阈值(%)</span><input class="text-input route-hit-rate-threshold" type="number" min="1" max="99" step="0.1" value="' + escapeHtml((routeRiskControl.hit_rate_gate || {}).threshold || 50) + '"></label>' +
                        '<label class="field"><span>熔断最少实赔＋全亏单数（不含回本）</span><input class="text-input route-hit-rate-min-settled" type="number" min="1" step="1" value="' + escapeHtml((routeRiskControl.hit_rate_gate || {}).min_settled_count || 20) + '"></label>' +
                        '<label class="field"><span>命中率统计口径</span><select class="text-input route-hit-rate-basis">' + options([["", "沿用原有口径"], ["financial", "按整期盈亏"], ["prediction", "按预测覆盖"]], (routeRiskControl.hit_rate_gate || {}).basis || "") + '</select></label>' +
                        '<label class="field"><span>日风控日期归属</span><select class="text-input route-risk-date-basis">' + options([["", "沿用规则口径"], ["trigger", "按开轮日期"], ["settlement", "按结算日期"], ["draw", "按开奖日期（当前口径）"]], state.editingExecutionContract.execution_contract_version === 2 ? 'draw' : routeRiskControl.stat_date_basis || "") + '</select></label>' +
                        '<label class="check-row"><input class="route-hit-rate-gate-enabled" type="checkbox"' + ((routeRiskControl.hit_rate_gate || {}).enabled ? " checked" : "") + '><span>当日命中率低于阈值时熔断该路由</span></label>' +
                    '</div>' +
                    '<label class="field"><span>方案风控</span><select class="text-input route-subscription-risk-mode">' + options([["inherit_rule", "继承规则默认"], ["inherit_subscription", "继承跟单方案"], ["override", "单独设置"], ["disabled", "关闭"]], subscriptionRiskMode) + '</select></label>' +
                    '<div class="route-subscription-risk-fields">' +
                        '<label class="check-row"><input class="route-subscription-risk-enabled" type="checkbox"' + (subscriptionRiskControl.enabled !== false ? ' checked' : '') + '><span>启用方案风控</span></label>' +
                        '<label class="field"><span>方案止盈</span><input class="text-input route-subscription-profit-target" type="number" min="0" step="0.01" value="' + escapeHtml(subscriptionRiskControl.profit_target || 0) + '"></label>' +
                        '<label class="field"><span>方案止损</span><input class="text-input route-subscription-loss-limit" type="number" min="0" step="0.01" value="' + escapeHtml(subscriptionRiskControl.loss_limit || 0) + '"></label>' +
                    '</div>' +
                    '<label class="field"><span>结算</span><select class="text-input route-settlement-mode">' + options([["inherit", "继承跟单方案"], ["override", "单独设置"]], settlementMode) + '</select></label>' +
                    '<label class="field route-settlement-field"><span>结算规则</span><select class="text-input route-settlement-rule">' + options(settlementRuleOptions, settlementPolicy.settlement_rule_id || "pc28_netdisk_regular") + '</select></label>' +
                    '<div class="route-settlement-field route-odds-fields">' +
                        '<label class="field"><span>大小/单双</span><input class="text-input route-odds-big-small" type="number" min="1.0001" max="1000" step="0.0001" value="' + escapeHtml(oddsValues.bigSmall) + '"></label>' +
                        '<label class="field"><span>大双/小单</span><input class="text-input route-odds-combo-a" type="number" min="1.0001" max="1000" step="0.0001" value="' + escapeHtml(oddsValues.comboSmallOddBigEven) + '"></label>' +
                        '<label class="field"><span>大单/小双</span><input class="text-input route-odds-combo-b" type="number" min="1.0001" max="1000" step="0.0001" value="' + escapeHtml(oddsValues.comboBigOddSmallEven) + '"></label>' +
                        '<p class="field-hint route-settlement-hint">' + escapeHtml(oddsValues.refundHint) + '</p>' +
                        '<button class="ghost-btn reset-route-odds-btn" type="button">恢复预设</button>' +
                    '</div>' +
                    '<label class="field"><span>投注</span><select class="text-input route-staking-mode">' + options([["inherit", "继承跟单方案"], ["override", overrideLabel]], stakingMode) + '</select></label>' +
                    '<label class="field route-staking-field"><span>' + amountLabel + '</span><input class="text-input route-fixed-amount" type="number" min="0.01" step="0.01" value="' + escapeHtml(stakingPolicy[routeStakeAmountKey(stakingPolicy)] ?? 10) + '"></label>' +
                    (executionLimitSummary ? '<p class="field-hint route-execution-limits">' + escapeHtml(executionLimitSummary) + '</p>' : '') +
                    '<label class="field"><span>玩法</span><select class="text-input route-play-filter-mode">' + options([["inherit", "继承规则动作"], ["keep", "保持跟单方案"], ["matched_metric", "命中玩法"], ["fixed_metric", "固定玩法"]], playFilterMode) + '</select></label>' +
                    '<label class="field route-fixed-metric-field"><span>固定玩法</span><select class="text-input route-fixed-metric">' + options(metricOptions, playFilter.fixed_metric || "big_small") + '</select></label>' +
                    '<label class="field"><span>模板</span><select class="text-input route-template-mode">' + options([["target_default", "群组默认"], ["override", "单独模板"]], templateMode) + '</select></label>' +
                    '<label class="field route-template-field"><span>消息模板</span><select class="text-input route-template">' + selectOptions(state.templates, item.template_id, templateLabel) + '</select></label>' +
                '</div>' +
            '</article>';
    }

    function updateRouteRowVisibility(card) {
        card.querySelector('.route-risk-date-basis').disabled = state.editingExecutionContract.execution_contract_version === 2;
        const riskMode = card.querySelector(".route-risk-mode").value;
        const subscriptionRiskMode = card.querySelector(".route-subscription-risk-mode").value;
        const settlementMode = card.querySelector(".route-settlement-mode").value;
        const stakingMode = card.querySelector(".route-staking-mode").value;
        const playFilterMode = card.querySelector(".route-play-filter-mode").value;
        const templateMode = card.querySelector(".route-template-mode").value;
        card.querySelector(".route-risk-fields").hidden = riskMode !== "override";
        card.querySelector(".route-subscription-risk-fields").hidden = subscriptionRiskMode !== "override";
        card.querySelectorAll(".route-settlement-field").forEach(function (field) {
            field.hidden = settlementMode !== "override";
        });
        card.querySelector(".route-staking-field").hidden = stakingMode !== "override" || card._savedRoute?.staking_policy?.mode === 'follow_source';
        card.querySelector(".route-fixed-metric-field").hidden = playFilterMode !== "fixed_metric";
        card.querySelector(".route-template-field").hidden = templateMode !== "override";
    }

    function renderRoutes(routes) {
        const items = routes || [];
        $("routeRows").innerHTML = items.map(routeRowHtml).join("");
        $("routeRows").querySelectorAll(".route-card").forEach(function (card, index) {
            card._savedRoute = JSON.parse(JSON.stringify(items[index] || {}));
            updateRouteRowVisibility(card);
        });
    }

    function updateConditionRowVisibility(row, preferDefaultOperator) {
        const type = row.querySelector(".condition-type").value || "hit_rate";
        const previousType = row.dataset.conditionType;
        row.dataset.conditionType = type;
        const isPredictionStreak = predictionStreakTypes.includes(type);
        const isDrawStreak = drawConditionTypes.includes(type);
        const isStreak = isPredictionStreak || isDrawStreak;
        const isAlways = type === "always";
        const threshold = row.querySelector(".condition-threshold");
        const operator = row.querySelector(".condition-operator");
        const windowInput = row.querySelector(".condition-window");
        const sampleInput = row.querySelector(".condition-sample");
        row.querySelector(".condition-threshold-label").textContent = isDrawStreak ? "连续期数" : (isPredictionStreak ? (type === "hit_streak" ? "连中期数" : "连挂期数") : "阈值 %");
        threshold.min = isDrawStreak ? "1" : "0";
        threshold.max = isPredictionStreak ? "" : "100";
        threshold.step = isStreak ? "1" : "0.01";
        row.querySelector(".condition-window-field").hidden = isStreak || isAlways;
        row.querySelector(".condition-operator-field").hidden = isAlways;
        row.querySelector(".condition-threshold-field").hidden = isAlways;
        threshold.disabled = isAlways; operator.disabled = isAlways;
        row.querySelector(".condition-sample-field").hidden = isStreak || isAlways;
        row.querySelector(".condition-draw-value-field").hidden = !isStreak;
        row.querySelector(".condition-value-label").textContent = isDrawStreak ? "开奖结果" : "预测方向";
        const drawValue = row.querySelector(".condition-draw-value");
        const resetDirection = previousType && drawConditionTypes.includes(previousType) !== isDrawStreak;
        drawValue.innerHTML = options(conditionValueOptions(type, row.querySelector(".condition-metric").value), resetDirection ? "" : drawValue.value);
        if (!isStreak && Number(sampleInput.value || 0) > Number(windowInput.value || 100)) {
            sampleInput.value = String(windowInput.value || 100);
        }
        if (preferDefaultOperator === true && isStreak && operator.value === "lt") {
            operator.value = "gte";
        }
        if (preferDefaultOperator === true && isStreak) {
            threshold.value = isDrawStreak ? "2" : "5";
        }
    }

    function scheduleWindowRowHtml(item) {
        const row = item || {};
        return '' +
            '<div class="schedule-window-row"' + (row.id ? ' data-window-id="' + escapeHtml(row.id) + '"' : '') + '>' +
                '<input class="text-input schedule-window-start" type="time" value="' + escapeHtml(row.start || "18:00") + '" aria-label="窗口开始时间">' +
                '<span>至</span>' +
                '<input class="text-input schedule-window-end" type="time" value="' + escapeHtml(row.end === "24:00" ? "" : (row.end || "18:30")) + '" aria-label="窗口结束时间，留空表示当天24点">' +
                '<button class="ghost-btn remove-schedule-window-btn" type="button">删除</button>' +
            '</div>';
    }

    function renderScheduleWindowRows(windows) {
        const list = (windows || []).length ? windows : [
            {id: "primary", start: "18:00", end: "18:30"},
            {id: "fallback", start: "20:00", end: "20:30"},
        ];
        $("scheduleWindowRows").innerHTML = list.map(scheduleWindowRowHtml).join("");
    }

    function collectScheduleWindows() {
        const rows = Array.from(document.querySelectorAll("#scheduleWindowRows .schedule-window-row"));
        const usedIds = new Set(rows.map(function (row) { return String(row.dataset.windowId || ""); }).filter(Boolean));
        let nextIndex = 1;
        return rows.map(function (row) {
            let id = String(row.dataset.windowId || "");
            if (!id) {
                while (usedIds.has("w" + nextIndex)) {
                    nextIndex += 1;
                }
                id = "w" + nextIndex;
                usedIds.add(id);
            }
            return {
                id: id,
                start: row.querySelector(".schedule-window-start").value,
                end: row.querySelector(".schedule-window-end").value || "24:00",
            };
        });
    }

    let labOriginRevision = 0;
    function originNode(tag, text) { const node = document.createElement(tag); if (text !== undefined) node.textContent = text; return node; }
    function originMoney(value) { return value === null || value === undefined ? '未记录' : Number(value).toFixed(2) + ' 元'; }
    function originRisk(risk) { const gate=risk?.hit_rate_gate||{}, basis=gate.basis==='financial'?'按整期盈亏':gate.basis==='prediction'?'按预测覆盖':gate.basis?'未知口径':'沿用原有口径';if (!risk?.enabled) return gate.basis?'关闭；熔断口径记录为'+basis:'关闭'; return [risk.profit_target ? '止盈 ' + originMoney(risk.profit_target) : '', risk.loss_limit ? '止损 ' + originMoney(risk.loss_limit) : '', gate.enabled ? basis+'命中率低于 ' + gate.threshold + '%（至少 ' + gate.min_settled_count + ' 笔）' : ''].filter(Boolean).join('；') || '已启用'; }
    function originStaking(p={}) {
        if (p.chase) return (p.mode === 'martingale' ? '分段倍投 · ' + p.multiplier + ' 倍 · ' : '分段均注 · ') +
            p.chase.max_losses + ' 层 · 整期净盈利或末层净亏时停段' +
            (p.execution_limits ? ' · 执行预算 ' + originMoney(p.execution_limits.initial_capital) : '');
        if (p.mode === 'win_streak_roll') return '过关 · ' + (p.structure === 'single_play' ? ((metricOptions.find(x=>x[0]===p.play_type)||[])[1] || p.play_type) + '单玩法' : '主注单双、辅注组合 · 结构 ' + (p.structure || '跟随信号')) + ' · 起始 ' + originMoney(p.base_amount) + ' · ' + p.target_streak + ' 关 · ' + (p.roll_mode === 'all_in' ? '本轮余额全押' : '链条滚动');
        if (p.mode === 'martingale') return '倍投 · 起注 ' + originMoney(p.base_stake) + ' · ' + p.multiplier + ' 倍 · ' + p.max_steps + ' 层';
        return (p.mode === 'follow_source' ? '跟随来源金额' : '均注 · 每注 ' + originMoney(p.fixed_amount));
    }
    function originValue(value, field='') {
        if (value === null || value === undefined) return '无／不可用';
        if (field.endsWith('conditions') && Array.isArray(value)) return value.map(conditionText).join('；');
        if (field.endsWith('staking_policy')) return originStaking(value);
        if (field.endsWith('risk_control')) return originRisk(value);
        if (field.endsWith('settlement_policy') && typeof value === 'object') return ((settlementRuleOptions.find(x=>x[0]===value.settlement_rule_id)||[])[1] || '跟随来源结算') + (Object.keys(value.odds_overrides||{}).length ? ' · 自定义赔率 '+originValue(value.odds_overrides) : ' · 使用目录赔率');
        if (typeof value === 'boolean') return value ? '开启' : '关闭';
        if (Array.isArray(value)) return value.map(v=>originValue(v,field)).join('；') || '无';
        if (typeof value !== 'object') {
            const words={fixed:'固定金额',martingale:'倍投',win_streak_roll:'过关',follow_source:'跟随来源金额',follow:'跟随预测',filter:'筛选方向',selected:'指定方向',all:'全部方向',single_play:'单玩法',chain:'链条滚动',all_in:'本轮余额全押',wait_condition:'等待条件',new_cycle:'直接续开',close_day:'当天停止',hold:'保持',reset:'复位',stop_round:'结束本轮',carry:'延续当前轮',restart:'跨日重新开轮',equity_percent:'按当前余额比例',subscription_fixed:'方案固定赔率',follow_signal:'跟随来源',inherit:'继承方案',inherit_subscription:'继承方案',inherit_rule:'继承规则',override:'独立设置',disabled:'关闭',keep:'保留方案筛选',matched_metric:'匹配条件玩法',fixed_metric:'固定玩法',rule:'本规则控制',legacy:'原有模式',round:'按轮',condition:'条件触发',condition_schedule:'条件与时段',schedule:'定时',active:'启用',inactive:'未启用',archived:'归档',always:'无条件',gte:'大于或等于',lte:'小于或等于',gt:'大于',lt:'小于',hit_rate:'命中率',hit_streak:'预测连中',miss_streak:'预测连错',draw_streak:'连续开出',draw_absence:'连续不出'};
            return words[value] || (metricOptions.find(x=>x[0]===value)||[])[1] || (settlementRuleOptions.find(x=>x[0]===value)||[])[1] || String(value);
        }
        const names={initial_capital:'初始本金（元）',max_stake:'单注上限（元）',cycle_funding:'每轮资金拨入',percent:'余额比例（%）',day_transition:'跨日方式',entry:'开轮设置',selection:'方向设置',allow_pre_window_signal:'允许时段前信号',signal_max_age_seconds:'信号最长有效秒数',receive_delay_seconds:'接收延迟秒数',refund_action:'退本后',cap_action:'末层亏损后',stop_policy:'结束动作',reset_scope:'重置范围',main_share:'主注占比',aux_share:'辅注占比',max_cycles_per_day:'每日最多轮数',close_scope:'停止范围',type:'条件类型',metric:'玩法',operator:'比较方式',threshold:'阈值',window_size:'窗口期数',min_sample_count:'样本下限',bet_value:'方向',prediction_value:'预测方向',mode:'模式',max_starts_per_day:'每日次数',max_starts_per_window:'每时段次数',on_target:'达标后',on_bust:'耗尽后',enabled:'启用',profit_target:'止盈',loss_limit:'止损',hit_rate_gate:'命中率熔断',settlement_rule_id:'结算规则',rule_source:'规则来源',odds_overrides:'赔率',fixed_amount:'每注金额',base_stake:'起注',base_amount:'每轮起始',multiplier:'倍数',max_steps:'层数',target_streak:'关数',roll_mode:'滚动方式',structure:'结构',play_type:'过关玩法',selection_mode:'方向选择',fixed_value:'固定方向',selected_keys:'选择方向',delivery_target_ids:'投递目标',dispatch:'投递设置',subscription_risk_mode:'单轮风控来源',subscription_risk_control:'单轮风控',route_risk_mode:'路由日风控来源',route_risk_control:'路由日风控',staking_mode:'金额来源',staking_policy:'资金策略',settlement_mode:'赔率来源',settlement_policy:'结算设置',play_filter_mode:'玩法来源',play_filter:'玩法筛选',delivery_target_id:'投递目标',name:'名称',status:'状态',schedule:'时段',timezone:'时区',start:'开始',end:'结束',weekdays:'星期',windows:'时段',cooldown_issues:'冷却期数'};
        return Object.entries(value).filter(([k])=>!['id','sort_order','risk_mode','risk_control','template_id','template_mode','fallback_profit_ratio','window','version'].includes(k)).map(([k,v])=>(names[k] || (metricOptions.find(x=>x[0]===k)||[])[1] || k) + '：' + originValue(v,k)).join('；') || '无';
    }
    function originSettlement(snapshot, metric, fallback) {
        if (!snapshot) return fallback?.rule_source === 'follow_signal' ? '跟随来源结算，赔率可变化' : originValue(fallback, 'settlement_policy');
        const odds=snapshot.resolved_odds||snapshot.implemented_odds||{},spec=snapshot.rule?.metric_settlement?.[metric]||{},refunds=[];
        if(spec.on_hit_refund_sum_values?.length)refunds.push('和值 '+spec.on_hit_refund_sum_values.join('/'));
        for(const [key,label] of [['on_hit_refund_pair','对子'],['on_hit_refund_straight','顺子'],['on_hit_refund_baozi','豹子']])if(spec[key])refunds.push(label);
        return (snapshot.rule?.name||snapshot.settlement_rule_id||'冻结结算')+' · '+originValue(odds[metric]??odds)+'；'+(refunds.length?'命中退款：'+refunds.join('、'):'无额外命中退款');
    }
    function originSummary(rows) { const dl=originNode('dl'); rows.forEach(([label,value])=>dl.append(originNode('dt',label),originNode('dd',value))); return dl; }
    async function renderLabOrigin(rule) {
        const target=$('ruleLabOrigin'),revision=++labOriginRevision;if(!target)return;
        target.replaceChildren();target.hidden=!rule.id||!rule.lab_origin;if(target.hidden)return;
        target.append(originNode('h3','来源实验'),originNode('p','正在读取实验出处…'));
        try {
            const result=await request('/api/platform/auto-trigger-rules/'+rule.id+'/lab-origin');
            if(revision!==labOriginRevision||String(rule.id)!==state.editingRuleId)return;
            const item=result.origin;if(!item){target.hidden=true;return;}
            target.replaceChildren(originNode('h3','来源实验'),originNode('p',item.source_name+' · '+item.experiment_name),originNode('p','创建于 '+item.created_at+' · '+(item.adoption_mode==='condition_only'?'仅采用实验条件':item.adoption_mode==='reuse_experiment_settings'?'复用方案，按实验配置':'由实验配置创建')));
            target.append(originNode('p',(item.condition_changed?'条件已调整':'条件与创建时一致')+'；'+(item.execution_changed?'执行配置已调整或无法核对':'执行配置与创建时一致')));
            if(item.source_available===true&&/^\/(?!\/)/.test(item.experiment_url||'')){const a=originNode('a','查看来源实验');a.href=item.experiment_url;target.append(a);}else target.append(originNode('p',item.source_available===false?'原实验已不可用，保留创建时快照。':'暂时无法核对原实验，创建时快照仍可查看。'));
            const snapshot=item.snapshot||{},source=snapshot.source||{},experiment=snapshot.experiment||{},sub=snapshot.execution_subscription||snapshot.subscription||{},savedRule=snapshot.rule||{},odds=experiment.settlement_snapshot?.resolved_odds||experiment.settlement_snapshot?.implemented_odds||source.settlement_odds||{};
            const frozen=originNode('details');frozen.append(originNode('summary','查看创建时配置'),originSummary([['预测来源',source.predictor_name||'未记录'],['实验条件',conditionText(source.condition||item.original_condition||{})],['实验赔率',(source.settlement_rule_name||'')+' · '+originValue(odds[source.metric]??odds)],['实验注额',originMoney(source.stake_amount)],['实验执行口径',executionContractText(experiment.risk_policy||source.risk_policy)],['实验单轮风控',originRisk(source.risk_policy?.round)],['实验日风控',originRisk(source.risk_policy?.day)],['实验资金设置',source.staking_policy?.mode?originValue(source.staking_policy):'固定金额，无有限本金约束'],['采用跟单方案',snapshot.subscription_name||item.subscription_name],['采用资金策略',originStaking(sub.staking_policy)],['采用结算设置',originSettlement(snapshot.creation_settlement_snapshot,source.metric,sub.settlement_policy)],['采用单轮风控',originRisk(sub.risk_control)],['创建时规则口径',executionContractText(savedRule.daily_risk_control)],['采用日风控',originRisk(savedRule.daily_risk_control)],['冷却与启动次数',(savedRule.cooldown_issues??0)+' 期；'+(savedRule.cycle_policy?.max_starts_per_day===0?'每日开轮不限':'每日最多 '+(savedRule.cycle_policy?.max_starts_per_day??'未记录')+' 次')]]));
            if(snapshot.differences?.length){const list=originNode('ul');snapshot.differences.forEach(d=>list.append(originNode('li',d.message)));frozen.append(originNode('h4','创建时已确认的差异'),list);}target.append(frozen);
            if(item.differences?.length){const changed=originNode('details');changed.append(originNode('summary','查看配置变化'));const names={conditions:'入场条件',guard_groups:'附加条件',trigger_mode:'触发方式',schedule:'触发时段',action:'启动动作',daily_risk_control:'规则日风控',cooldown_issues:'冷却期数',cycle_policy:'轮次设置',routes:'投递路由',staking_policy:'资金策略',settlement_policy:'结算赔率',risk_control:'单轮风控',play_filter:'玩法筛选',source_id:'预测来源',subscription:'跟单方案',scope_mode:'作用范围',subscription_ids:'关联方案',dispatch:'投递目标'};item.differences.forEach(d=>{const key=String(d.field||'').split('.').pop();changed.append(originNode('h4',names[key]||'执行配置'),originNode('p','创建时：'+originValue(d.before,d.field)),originNode('p','当前：'+originValue(d.after,d.field)));});target.append(changed);}
        } catch(error) { if(revision===labOriginRevision){target.replaceChildren(originNode('h3','来源实验'),originNode('p','出处暂时读取失败：'+error.message));const retry=originNode('button','重试读取');retry.type='button';retry.className='button secondary';retry.addEventListener('click',()=>renderLabOrigin(rule));target.append(retry);} }
    }

    function resetForm(rule) {
        const form = $("ruleForm");
        const item = rule || {};
        state.editingExecutionContract = rule ? executionContract(item.daily_risk_control || {}) :
            {execution_contract_version:2,stat_date_basis:'draw',admission_date_basis:'decision'};
        state.editingRuleId = item.id ? String(item.id) : "";
        form.elements.rule_id.value = state.editingRuleId;
        form.elements.name.value = item.name || "";
        form.elements.status.value = item.status || "inactive";
        form.elements.scope_mode.value = item.scope_mode || "selected_subscriptions";
        form.elements.cooldown_issues.value = String(item.cooldown_issues == null ? 10 : item.cooldown_issues);
        form.elements.trigger_mode.value = item.trigger_mode || "condition";
        const cyclePolicy = item.cycle_policy && typeof item.cycle_policy === "object" ? item.cycle_policy : (item.id ? {mode: "legacy"} : {mode: "rule"});
        state.editingCyclePolicy = cyclePolicy;
        form.elements.cycle_mode.innerHTML = options(cyclePolicy.mode === "legacy" ? [["legacy", "沿用原有结束设置"], ["rule", "由本规则控制"]] : [["rule", "由本规则控制"]], cyclePolicy.mode || "rule");
        form.elements.cycle_max_starts.value = String(cyclePolicy.max_starts_per_day == null ? 1 : cyclePolicy.max_starts_per_day);
        form.elements.cycle_window_max_starts.value = String(cyclePolicy.max_starts_per_window ?? 1);
        form.elements.cycle_window_max_starts.removeAttribute("aria-invalid");
        form.elements.cycle_on_target.value = cyclePolicy.on_target || "wait_condition";
        form.elements.cycle_on_bust.value = cyclePolicy.on_bust || "wait_condition";
        form.elements.cycle_max_starts.removeAttribute("aria-invalid");
        $("cyclePolicyError").hidden = true;
        const schedule = item.schedule || {};
        form.elements.schedule_timezone.value = schedule.timezone || "Asia/Shanghai";
        form.elements.schedule_allow_pre_window_signal.checked = Boolean(schedule.allow_pre_window_signal);
        form.elements.schedule_signal_max_age_seconds.value = String(schedule.signal_max_age_seconds || 300);
        const weekdays = new Set(schedule.weekdays || ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]);
        form.querySelectorAll('input[name="schedule_weekday"]').forEach(function (input) {
            input.checked = weekdays.has(input.value);
        });
        renderScheduleWindowRows(schedule.windows || []);
        form.elements.dispatch_latest_signal.checked = item.action ? item.action.dispatch_latest_signal !== false : true;
        form.elements.skip_multiple_metrics_matched.checked = Boolean(item.action && item.action.skip_multiple_metrics_matched);
        form.elements.play_filter_action.value = item.action && item.action.play_filter_action ? item.action.play_filter_action : "keep";
        form.elements.fixed_metric.value = item.action && item.action.fixed_metric ? item.action.fixed_metric : "big_small";
        const dailyRisk = item.daily_risk_control || {};
        const dailyGate = dailyRisk.hit_rate_gate || {};
        form.elements.daily_risk_enabled.checked = Boolean(dailyRisk.enabled);
        form.elements.daily_profit_target.value = String(dailyRisk.profit_target || 0);
        form.elements.daily_loss_limit.value = String(dailyRisk.loss_limit || 0);
        form.elements.daily_hit_rate_gate_enabled.checked = Boolean(dailyGate.enabled);
        form.elements.daily_hit_rate_threshold.value = String(dailyGate.threshold || 50);
        form.elements.daily_hit_rate_min_settled.value = String(dailyGate.min_settled_count || 20);
        form.elements.daily_hit_rate_basis.value = dailyGate.basis || (rule ? '' : 'financial');
        form.elements.daily_stat_date_basis.value = state.editingExecutionContract.stat_date_basis || '';
        form.elements.daily_stat_date_basis.disabled = state.editingExecutionContract.execution_contract_version === 2;
        $('ruleExecutionContractHint').textContent = executionContractText(state.editingExecutionContract) +
            (state.editingExecutionContract.execution_contract_version === 2 ? '；开轮次数按开轮日计算。' : '；保存编辑保留原有口径。');
        form.elements.daily_cancel_pending_jobs.checked = dailyRisk.cancel_pending_jobs !== false;
        renderSubscriptionOptions(item.subscription_ids || (state.linkedSubscriptionId ? [Number(state.linkedSubscriptionId)] : []));
        renderConditions(item.conditions || []);
        renderGuardGroups(item.guard_groups || []);
        renderRoutes(item.routes || []);
        $("editorTitle").textContent = item.id ? "编辑触发规则" : "新建触发规则";
        $("cancelEditBtn").hidden = !item.id;
        updateScopeVisibility();
        updateTriggerModeVisibility();
        updateActionVisibility();
        updateDailyRiskVisibility();
        updateCyclePolicyVisibility();
        renderRuleList();
        renderLaunchPreview(item);
        renderLabOrigin(item);
        setStatus("", false);
        if (window.PlatformNavigation) {
            window.PlatformNavigation.markClean(form);
            window.PlatformNavigation.setQuery({rule_id: state.editingRuleId});
        }
    }

    function updateTriggerModeVisibility() {
        const isSchedule = $("triggerModeSelect").value === "schedule";
        const isCombined = $("triggerModeSelect").value === "condition_schedule";
        $("scheduleFields").hidden = !(isSchedule || isCombined);
        $("conditionPanel").hidden = isSchedule;
        $("guardPanel").hidden = isSchedule;
        updateCyclePolicyVisibility();
    }

    function updateScopeVisibility() {
        const isAll = $("scopeModeSelect").value === "all_subscriptions";
        $("subscriptionSelectField").hidden = isAll;
        updateCyclePolicyVisibility();
    }

    function updateActionVisibility() {
        $("fixedMetricField").hidden = $("playFilterActionSelect").value !== "fixed_metric";
    }

    function updateDailyRiskVisibility() {
        $("dailyRiskFields").hidden = !Boolean($("dailyRiskEnabledInput").checked);
    }

    function updateCyclePolicyVisibility() {
        const form = $("ruleForm");
        const legacy = form.elements.cycle_mode.value === "legacy";
        $("cyclePolicyPanel").querySelectorAll(".cycle-rule-field").forEach(function (field) { field.hidden = legacy; });
        ["cycle_max_starts", "cycle_on_target", "cycle_on_bust"].forEach(function (name) { form.elements[name].disabled = legacy; });
        $("cyclePolicyHint").textContent = legacy
            ? "沿用原有结束设置。切换为由本规则控制后，新的轮次将使用本区设置；保存不会解除已收工状态。"
            : "本规则的每日次数与结束处理独立管理，不影响手动方案或其他规则。";
        const selectedIds = new Set(Array.from($("subscriptionSelect").selectedOptions).map(function (option) { return Number(option.value); }));
        const scoped = state.subscriptions.filter(function (item) { return form.elements.scope_mode.value === "all_subscriptions" || selectedIds.has(Number(item.id)); });
        $("cycleScopeHint").textContent = scoped.some(isRollSubscription) ? "" : "当前范围没有过关方案；这些设置将在选用过关方案时生效。";
        const isSchedule = form.elements.trigger_mode.value === "schedule";
        const isCombined = form.elements.trigger_mode.value === "condition_schedule";
        const timed = isSchedule || isCombined;
        $('cycleWindowQuotaField').hidden = legacy || !timed;
        form.elements.cycle_window_max_starts.disabled = legacy;
        const windowLimit = Number(form.elements.cycle_window_max_starts.value);
        const windowHint = windowLimit === 0 ? '每个时段不限轮数，仍受每日上限约束。' : '每个时段最多 ' + windowLimit + ' 轮，用完后等待下一个时段。';
        const waitOption = timed && windowLimit === 1 ? '等待下一个可用时段' : '等待下次条件满足';
        ['cycle_on_target', 'cycle_on_bust'].forEach(name => {
            form.elements[name].querySelector('option[value="wait_condition"]').textContent = waitOption;
        });
        const hints = {
            wait_condition: (isSchedule ? '本轮结束后，等待允许时段内的新一期和冷却结束。' : '本轮结束后回到待命，使用新一期重新判断条件，仍受冷却期数限制。') + (timed ? windowHint : ''),
            new_cycle: '不重新等待开始条件和触发冷却，按方案起始金额开启下一轮；仍受每日上限和日风控限制。' + (timed ? '直接续开也占时段次数。' + windowHint : ''),
            close_day: "本轮结束后停止本规则下该方案当天的过关启动。",
        };
        [["cycle_on_target", "cycleOnTargetHint"], ["cycle_on_bust", "cycleOnBustHint"]].forEach(function (entry) {
            const action = form.elements[entry[0]].value;
            $(entry[1]).textContent = (hints[action] || "结束处理不可用，请重新选择。") +
                (Number(form.elements.cycle_max_starts.value) === 1 && action !== "close_day" ? " 当前每天最多 1 轮，本轮结束后会因额度用完收工。" : "");
        });
        $("scheduleModeHint").textContent = (isCombined ? '允许时段内满足条件才开新轮。' : '在允许时段内尝试开新轮。') +
            (scoped.some(isRollSubscription) && !legacy ? windowHint : (isSchedule ? '普通均注、倍投每个时段每天最多启动一轮。' : '普通方案再次触发仍受冷却和风控限制。')) +
            '时段仅限制新轮启动，已经运行的轮次可跨时段继续完成；结束后不补发错过时段的轮次。';
    }

    function collectCyclePolicy() {
        const form = $("ruleForm");
        if (form.elements.cycle_mode.value === "legacy") {
            return {...(state.editingCyclePolicy || {}), mode: "legacy"};
        }
        const input = form.elements.cycle_max_starts;
        const value = String(input.value).trim();
        const limit = Number(value);
        if (!/^\d+$/.test(value) || !Number.isSafeInteger(limit) || limit < 0 || limit > 1000) {
            input.setAttribute("aria-invalid", "true");
            $("cyclePolicyError").textContent = "每日启动轮数请输入 0–1000 的整数，0 表示不限。";
            $("cyclePolicyError").hidden = false;
            input.focus();
            throw new Error("每日启动轮数请输入 0–1000 的整数，0 表示不限。");
        }
        const windowInput = form.elements.cycle_window_max_starts;
        const windowValue = String(windowInput.value).trim();
        const windowLimit = Number(windowValue);
        if (!/^\d+$/.test(windowValue) || !Number.isSafeInteger(windowLimit) || windowLimit < 0 || windowLimit > 1000) {
            windowInput.setAttribute('aria-invalid', 'true');
            $('cyclePolicyError').textContent = '每个时段启动轮数请输入 0–1000 的整数，0 表示不限。';
            $('cyclePolicyError').hidden = false;
            windowInput.focus();
            throw new Error('每个时段启动轮数请输入 0–1000 的整数，0 表示不限。');
        }
        windowInput.removeAttribute('aria-invalid');
        const onTarget = form.elements.cycle_on_target.value;
        const onBust = form.elements.cycle_on_bust.value;
        if (!cycleActionLabels[onTarget] || !cycleActionLabels[onBust]) {
            throw new Error("请选择有效的过关结束处理方式。");
        }
        input.removeAttribute("aria-invalid");
        $("cyclePolicyError").hidden = true;
        return {mode: "rule", max_starts_per_day: limit, max_starts_per_window: windowLimit, on_target: onTarget, on_bust: onBust};
    }

    function collectConditions(container) {
        return Array.from(container.querySelectorAll(":scope > .condition-row")).map(function (row) {
            const type = row.querySelector(".condition-type").value || "hit_rate";
            if (type === "always") return {type: "always", metric: row.querySelector(".condition-metric").value};
            const windowSize = Number(row.querySelector(".condition-window").value || 100);
            return {
                type: type,
                metric: row.querySelector(".condition-metric").value,
                operator: row.querySelector(".condition-operator").value,
                threshold: Number(row.querySelector(".condition-threshold").value),
                window_size: type === "hit_rate" ? windowSize : 0,
                window: type === "hit_rate" ? ("recent_" + String(windowSize)) : "current",
                min_sample_count: Number(row.querySelector(".condition-sample").value || 100),
                ...(drawConditionTypes.includes(type) ? {bet_value: row.querySelector(".condition-draw-value").value} : {}),
                ...(predictionStreakTypes.includes(type) ? {prediction_value: row.querySelector(".condition-draw-value").value} : {}),
            };
        });
    }

    function collectGuardGroups() {
        return Array.from(document.querySelectorAll(".guard-group-card")).map(function (group, index) {
            const rows = group.querySelector(".guard-condition-rows");
            return {
                name: "条件区 " + String(index + 1),
                conditions: rows ? collectConditions(rows) : [],
            };
        }).filter(function (group) {
            return group.conditions.length > 0;
        });
    }

    function collectRoutes() {
        return Array.from(document.querySelectorAll(".route-card")).map(function (card, index) {
            const savedRoute = card._savedRoute || {};
            const riskMode = card.querySelector(".route-risk-mode").value;
            const subscriptionRiskMode = card.querySelector(".route-subscription-risk-mode").value;
            const settlementMode = card.querySelector(".route-settlement-mode").value;
            const stakingMode = card.querySelector(".route-staking-mode").value;
            const playFilterMode = card.querySelector(".route-play-filter-mode").value;
            const templateMode = card.querySelector(".route-template-mode").value;
            const route = {
                id: card.querySelector(".route-id").value ? Number(card.querySelector(".route-id").value) : undefined,
                delivery_target_id: Number(card.querySelector(".route-target").value),
                name: card.querySelector(".route-name").value.trim(),
                status: card.querySelector(".route-status").value,
                sort_order: index,
                route_risk_mode: riskMode,
                subscription_risk_mode: subscriptionRiskMode,
                settlement_mode: settlementMode,
                staking_mode: stakingMode,
                play_filter_mode: playFilterMode,
                template_mode: templateMode,
            };
            if (riskMode === "override") {
                const savedGate = savedRoute.route_risk_control?.hit_rate_gate || savedRoute.risk_control?.hit_rate_gate || {};
                const basis = card.querySelector(".route-hit-rate-basis").value || savedGate.basis;
                const dateBasis = card.querySelector(".route-risk-date-basis").value || savedRoute.route_risk_control?.stat_date_basis;
                route.route_risk_control = {
                    enabled: true,
                    profit_target: Number(card.querySelector(".route-profit-target").value || 0),
                    loss_limit: Number(card.querySelector(".route-loss-limit").value || 0),
                    hit_rate_gate: {
                        enabled: card.querySelector(".route-hit-rate-gate-enabled").checked,
                        threshold: Number(card.querySelector(".route-hit-rate-threshold").value || 0),
                        min_settled_count: Number(card.querySelector(".route-hit-rate-min-settled").value || 20),
                        ...(basis ? {basis} : {}),
                    },
                    ...executionContract(savedRoute.route_risk_control || savedRoute.risk_control || {}),
                    ...(dateBasis ? {stat_date_basis: dateBasis} : {}),
                    ...(state.editingExecutionContract.execution_contract_version === 2 ? state.editingExecutionContract : {}),
                    timezone: "Asia/Shanghai",
                    cancel_pending_jobs: true,
                };
            }
            if (subscriptionRiskMode === "override") {
                route.subscription_risk_control = {
                    ...(savedRoute.subscription_risk_control || {}),
                    enabled: card.querySelector('.route-subscription-risk-enabled').checked,
                    profit_target: Number(card.querySelector(".route-subscription-profit-target").value || 0),
                    loss_limit: Number(card.querySelector(".route-subscription-loss-limit").value || 0),
                    timezone: "Asia/Shanghai",
                    cancel_pending_jobs: savedRoute.subscription_risk_control?.cancel_pending_jobs ?? false,
                };
            }
            if (settlementMode === "override") {
                const settlementRuleId = card.querySelector(".route-settlement-rule").value;
                route.settlement_policy = {
                    settlement_rule_id: settlementRuleId,
                    fallback_profit_ratio: 1,
                    odds_overrides: collectRouteOddsOverrides(card, settlementRuleId),
                };
            }
            if (stakingMode === "override") {
                const policy = savedRoute.staking_policy?.mode ? {...savedRoute.staking_policy} : {mode:'fixed'};
                if (policy.mode !== 'follow_source') policy[routeStakeAmountKey(policy)] = Number(card.querySelector('.route-fixed-amount').value || 0);
                route.staking_policy = policy;
            }
            if (playFilterMode === "fixed_metric") {
                route.play_filter = {fixed_metric: card.querySelector(".route-fixed-metric").value};
            }
            if (templateMode === "override") {
                route.template_id = Number(card.querySelector(".route-template").value);
            }
            return route;
        }).filter(function (route) {
            return Number(route.delivery_target_id || 0) > 0;
        });
    }

    function collectPayload() {
        const form = $("ruleForm");
        return {
            name: form.elements.name.value.trim(),

            scope_mode: form.elements.scope_mode.value,
            subscription_ids: Array.from($("subscriptionSelect").selectedOptions).map(function (option) { return Number(option.value); }),
            cooldown_issues: Number(form.elements.cooldown_issues.value || 0),
            trigger_mode: form.elements.trigger_mode.value,
            schedule: {
                timezone: form.elements.schedule_timezone.value,
                weekdays: Array.from(form.querySelectorAll('input[name="schedule_weekday"]:checked')).map(function (input) { return input.value; }),
                windows: collectScheduleWindows(),
                signal_max_age_seconds: Number(form.elements.schedule_signal_max_age_seconds.value || 300),
                allow_pre_window_signal: form.elements.schedule_allow_pre_window_signal.checked,
            },
            condition_mode: "any",
            cycle_policy: collectCyclePolicy(),
            conditions: collectConditions($("conditionRows")),
            guard_groups: collectGuardGroups(),
            action: {
                dispatch_latest_signal: form.elements.dispatch_latest_signal.checked,
                play_filter_action: form.elements.play_filter_action.value,
                fixed_metric: form.elements.fixed_metric.value,
                skip_multiple_metrics_matched: form.elements.skip_multiple_metrics_matched.checked,
            },
            daily_risk_control: {
                ...state.editingExecutionContract,
                enabled: form.elements.daily_risk_enabled.checked,
                profit_target: Number(form.elements.daily_profit_target.value || 0),
                loss_limit: Number(form.elements.daily_loss_limit.value || 0),
                hit_rate_gate: {
                    enabled: form.elements.daily_hit_rate_gate_enabled.checked,
                    threshold: Number(form.elements.daily_hit_rate_threshold.value || 0),
                    min_settled_count: Number(form.elements.daily_hit_rate_min_settled.value || 20),
                    ...(form.elements.daily_hit_rate_basis.value ? {basis: form.elements.daily_hit_rate_basis.value} : {}),
                },
                ...(form.elements.daily_stat_date_basis.value
                    ? {stat_date_basis: form.elements.daily_stat_date_basis.value} : {}),
                timezone: "Asia/Shanghai",
                cancel_pending_jobs: form.elements.daily_cancel_pending_jobs.checked,
            },
            routes: collectRoutes(),
        };
    }

    async function loadData(options) {
        const dataToken = ++dataLoadToken;
        const normalized = options || {};
        if (!normalized.skipCurrentUserReload) {
            const token = ++currentUserLoadToken;
            const auth = await request("/api/auth/me").catch(function () { return {user: null}; });
            if (token !== currentUserLoadToken) {
                return;
            }
            setCurrentUser(auth.user || null);
        }
        if (!state.user) {
            setStatus("请先登录后再配置自动触发规则。", true);
            renderSummary();
            return;
        }
        const statDateQuery = state.statDate ? ("?stat_date=" + encodeURIComponent(state.statDate)) : "";
        const payloads = await Promise.all([
            request("/api/platform/sources"),
            request("/api/platform/subscriptions/summary"),
            request("/api/platform/delivery-targets"),
            request("/api/platform/message-templates"),
            request("/api/platform/auto-trigger-rules" + statDateQuery),
            request(
                "/api/platform/auto-trigger-events?limit=" + encodeURIComponent(String(state.eventLimit)) +
                (state.eventStatusFilter === "all" ? "" : ("&status=" + encodeURIComponent(state.eventStatusFilter)))
            ),
        ]);
        if (dataToken !== dataLoadToken) return;
        state.sources = payloads[0].items || [];
        state.subscriptions = payloads[1].items || [];
        state.supportsExplicitStart = payloads[1].launch_workflow === "explicit_start_v1";
        state.deliveryTargets = (payloads[2].items || []).filter(function (item) { return item.status !== "archived"; });
        state.templates = (payloads[3].items || []).filter(function (item) { return item.status !== "archived"; });
        state.rules = payloads[4].items || [];
        state.supportsWindowLimits = payloads[4].cycle_window_limits === true;
        state.supportsSignalCarry = payloads[4].schedule_signal_carry === true;
        state.events = payloads[5].items || [];
        renderSummary();
        renderRuleList();
        renderEvents();
        if (window.PlatformNavigation && window.PlatformNavigation.isDirty($("ruleForm"))) return;
        if (!state.editingRuleId) {
            resetForm();
        } else {
            const current = state.rules.find(function (item) { return String(item.id) === state.editingRuleId; });
            resetForm(current);
        }
    }

    function syncStatDateControls() {
        if ($("statDateInput")) {
            $("statDateInput").value = state.statDate || "";
        }
    }

    document.addEventListener("platform-auth:changed", async function (event) {
        const detail = event.detail || {};
        currentUserLoadToken += 1;
        dataLoadToken += 1;
        state.rules = []; state.events = []; state.subscriptions = [];
        state.sources = []; state.deliveryTargets = []; state.templates = [];
        setCurrentUser(detail.user || null);
        resetForm(); renderRuleList(); renderEvents(); renderSummary();
        await loadData({skipCurrentUserReload: true});
        if (detail.message) {
            setStatus(detail.message, false);
        }
    });

    async function saveRule(event) {
        event.preventDefault();
        const form = $("ruleForm");
        const ruleId = String(form.elements.rule_id.value || "").trim();
        const button = $("saveRuleBtn");
        button.disabled = true;
        button.textContent = "保存中…";
        button.setAttribute("aria-busy", "true");
        try {
            const payload = collectPayload();
            const saved = await request(ruleId ? ("/api/platform/auto-trigger-rules/" + ruleId) : "/api/platform/auto-trigger-rules", {
                method: "POST",
                body: payload,
            });
            state.editingRuleId = String((saved.item || {}).id || ruleId);
            if (window.PlatformNavigation) window.PlatformNavigation.markClean(form);
            await loadData();
            setStatus(ruleId ? "规则配置已保存，启用状态和在途轮次保持原设置。" : "规则已保存，尚未启用。核对下方启动摘要后，可启用规则并让方案待命。", false);
        } catch (error) {
            setStatus(error.message, true);
        } finally {
            button.disabled = false;
            button.textContent = "保存规则";
            button.removeAttribute("aria-busy");
        }
    }

    async function runOnce(ruleId) {
        const body = ruleId ? {rule_id: Number(ruleId)} : {};
        await request("/api/platform/auto-trigger-rules/run-once", {method: "POST", body: body});
        await loadData();
    }

    function attachEvents() {
        $('enableSavedRuleBtn').addEventListener('click', async function () {
            if (!state.editingRuleId) return;
            this.disabled = true;
            try { await enableRule(state.editingRuleId); } catch (error) { setStatus(error.message, true); this.disabled = false; }
        });
        ['input', 'change'].forEach(name => $('ruleForm').addEventListener(name, () => {
            $('enableSavedRuleBtn').disabled = true;
            if (!$('enableSavedRuleBtn').hidden) $('ruleLaunchPreview').textContent = '配置已修改，请先保存后再启用。';
        }));

        if ($("ruleSubscriptionFilter")) $("ruleSubscriptionFilter").addEventListener("change", function () {
            state.linkedSubscriptionId = this.value;
            if (window.PlatformNavigation) window.PlatformNavigation.setQuery({subscription_id: state.linkedSubscriptionId});
            renderRuleList();
        });
        $("cycleModeSelect").addEventListener("change", function () {
            if (this.value === "rule" && (state.editingCyclePolicy || {}).mode === "legacy") {
                const form = $("ruleForm");
                form.elements.cycle_max_starts.value = "1";
                form.elements.cycle_window_max_starts.value = "1";
                form.elements.cycle_on_target.value = "wait_condition";
                form.elements.cycle_on_bust.value = "wait_condition";
            }
            updateCyclePolicyVisibility();
        });
        ["cycleMaxStartsInput", "cycleWindowMaxStartsInput", "cycleOnTargetSelect", "cycleOnBustSelect", "subscriptionSelect"].forEach(function (id) {
            $(id).addEventListener("change", updateCyclePolicyVisibility);
        });
        $("ruleForm").addEventListener("submit", saveRule);
        $("scopeModeSelect").addEventListener("change", updateScopeVisibility);
        $("triggerModeSelect").addEventListener("change", updateTriggerModeVisibility);
        $("playFilterActionSelect").addEventListener("change", updateActionVisibility);
        $("dailyRiskEnabledInput").addEventListener("change", updateDailyRiskVisibility);
        $("statDateInput").addEventListener("change", async function (event) {
            state.statDate = event.target.value || todayDateString();
            if (window.PlatformNavigation) window.PlatformNavigation.setQuery({stat_date: state.statDate});
            syncStatDateControls();
            await loadData();
        });
        $("statDateTodayBtn").addEventListener("click", async function () {
            state.statDate = todayDateString();
            if (window.PlatformNavigation) window.PlatformNavigation.setQuery({stat_date: state.statDate});
            syncStatDateControls();
            await loadData();
        });
        $("refreshBtn").addEventListener("click", loadData);
        $("newRuleBtn").addEventListener("click", function () { if (!window.PlatformNavigation || window.PlatformNavigation.confirmLeaveForm($("ruleForm"))) resetForm(); });
        $("cancelEditBtn").addEventListener("click", function () { if (!window.PlatformNavigation || window.PlatformNavigation.confirmLeaveForm($("ruleForm"))) resetForm(); });
        $("eventStatusFilter").addEventListener("change", function (event) {
            state.eventStatusFilter = event.target.value || "all";
            loadData();
        });
        $("eventLimitSelect").addEventListener("change", async function (event) {
            state.eventLimit = Number(event.target.value || 30);
            await loadData();
        });
        $("runOnceBtn").addEventListener("click", async function () {
            try {
                await runOnce();
                setStatus("检查完成。", false);
            } catch (error) {
                setStatus(error.message, true);
            }
        });
        $("addConditionBtn").addEventListener("click", function () {
            $("conditionRows").insertAdjacentHTML("beforeend", conditionRowHtml());
            updateConditionRowVisibility($("conditionRows").lastElementChild);
        });
        $("addGuardGroupBtn").addEventListener("click", function () {
            const index = document.querySelectorAll(".guard-group-card").length;
            $("guardGroupRows").insertAdjacentHTML("beforeend", guardGroupHtml(null, index));
            $("guardGroupRows").lastElementChild.querySelectorAll(".condition-row").forEach(updateConditionRowVisibility);
        });
        $("addRouteBtn").addEventListener("click", function () {
            const index = document.querySelectorAll(".route-card").length;
            $("routeRows").insertAdjacentHTML("beforeend", routeRowHtml(null, index));
            updateRouteRowVisibility($("routeRows").lastElementChild);
        });
        $("addScheduleWindowBtn").addEventListener("click", function () {
            $("scheduleWindowRows").insertAdjacentHTML("beforeend", scheduleWindowRowHtml(null));
        });
        $("routeRows").addEventListener("change", function (event) {
            const target = event.target;
            if (target instanceof HTMLElement && target.closest(".route-card")) {
                const card = target.closest(".route-card");
                updateRouteRowVisibility(card);
                if (target.classList.contains("route-settlement-rule")) {
                    fillRouteOddsInputs(card, target.value, {});
                }
            }
        });
        $("routeRows").addEventListener("click", function (event) {
            const target = event.target;
            if (target instanceof HTMLElement && target.classList.contains("reset-route-odds-btn")) {
                const card = target.closest(".route-card");
                const ruleSelect = card ? card.querySelector(".route-settlement-rule") : null;
                if (card && ruleSelect) {
                    fillRouteOddsInputs(card, ruleSelect.value, {});
                }
            }
        });
        $("conditionRows").addEventListener("change", function (event) {
            const target = event.target;
            if (target instanceof HTMLElement && (target.classList.contains("condition-type") || target.classList.contains("condition-window") || target.classList.contains("condition-metric"))) {
                const row = target.closest(".condition-row");
                if (row) {
                    updateConditionRowVisibility(row, target.classList.contains("condition-type"));
                }
            }
        });
        $("guardGroupRows").addEventListener("change", function (event) {
            const target = event.target;
            if (target instanceof HTMLElement && (target.classList.contains("condition-type") || target.classList.contains("condition-window") || target.classList.contains("condition-metric"))) {
                const row = target.closest(".condition-row");
                if (row) {
                    updateConditionRowVisibility(row, target.classList.contains("condition-type"));
                }
            }
        });
        document.addEventListener("click", async function (event) {
            const target = event.target;
            if (target instanceof HTMLElement && target.classList.contains("cycle-history-toggle")) {
                const panel = target.closest(".cycle-recovery-summary").querySelector(".cycle-history-panel");
                if (target.getAttribute("aria-expanded") === "true") {
                    panel.hidden = true;
                    target.setAttribute("aria-expanded", "false");
                    target.textContent = "查看历史账务";
                } else if (panel.dataset.loaded === "true" || panel.dataset.loading === "true") {
                    panel.hidden = false;
                    target.setAttribute("aria-expanded", "true");
                    target.textContent = "收起历史账务";
                } else {
                    await loadCycleHistory(target, false);
                }
                return;
            }
            if (target instanceof HTMLElement && (target.classList.contains("cycle-history-more") || target.classList.contains("cycle-history-retry"))) {
                await loadCycleHistory(target, target.classList.contains("cycle-history-more") || target.dataset.append === "true");
                return;
            }
            if (!(target instanceof HTMLElement)) {
                return;
            }
            if (target.classList.contains("add-guard-condition-btn")) {
                const group = target.closest(".guard-group-card");
                const rows = group ? group.querySelector(".guard-condition-rows") : null;
                if (rows) {
                    rows.insertAdjacentHTML("beforeend", conditionRowHtml({type: "miss_streak", metric: "big_small", operator: "gte", threshold: 5, min_sample_count: 100}));
                    updateConditionRowVisibility(rows.lastElementChild);
                }
                return;
            }
            if (target.classList.contains("remove-guard-group-btn")) {
                const group = target.closest(".guard-group-card");
                if (group) {
                    group.remove();
                    renderGuardGroups(collectGuardGroups());
                }
                return;
            }
            if (target.classList.contains("remove-route-btn")) {
                const route = target.closest(".route-card");
                if (route) {
                    route.remove();
                    renderRoutes(collectRoutes());
                }
                return;
            }
            if (target.classList.contains("remove-condition-btn")) {
                const rows = target.closest(".condition-rows");
                if (rows && rows.querySelectorAll(".condition-row").length > 1) {
                    target.closest(".condition-row").remove();
                }
                return;
            }
            if (target.classList.contains("remove-schedule-window-btn")) {
                const windowRows = $("scheduleWindowRows");
                if (windowRows && windowRows.querySelectorAll(".schedule-window-row").length > 1) {
                    const row = target.closest(".schedule-window-row");
                    if (row) {
                        row.remove();
                    }
                }
                return;
            }
            if (target.classList.contains("move-condition-up-btn")) {
                const row = target.closest(".condition-row");
                if (row && row.previousElementSibling) {
                    row.parentElement.insertBefore(row, row.previousElementSibling);
                }
                return;
            }
            if (target.classList.contains("move-condition-down-btn")) {
                const row = target.closest(".condition-row");
                if (row && row.nextElementSibling) {
                    row.parentElement.insertBefore(row.nextElementSibling, row);
                }
                return;
            }
            if (target.classList.contains("edit-rule-btn")) {
                if (window.PlatformNavigation && !window.PlatformNavigation.confirmLeaveForm($("ruleForm"))) return;
                const rule = state.rules.find(function (item) { return String(item.id) === String(target.dataset.id); });
                resetForm(rule);
                window.scrollTo({top: 0, behavior: "smooth"});
                return;
            }
            if (target.classList.contains("run-rule-btn")) {
                try {
                    target.setAttribute("disabled", "disabled");
                    await runOnce(target.dataset.id);
                    setStatus("检查完成。", false);
                } catch (error) {
                    setStatus(error.message, true);
                } finally {
                    target.removeAttribute("disabled");
                }
                return;
            }
            if (target.classList.contains("resume-rule-btn")) {
                try {
                    target.setAttribute("disabled", "disabled");
                    await request("/api/platform/auto-trigger-rules/" + target.dataset.id + "/resume-daily-risk", {
                        method: "POST",
                        body: {stat_date: state.statDate || todayDateString()},
                    });
                    await loadData();
                    setStatus("已处理规则日风控恢复。过关方案的每日次数与收工状态仍按各自设置检查。", false);
                } catch (error) {
                    setStatus(error.message, true);
                } finally {
                    target.removeAttribute("disabled");
                }
                return;
            }
            if (target.classList.contains("cycle-today-btn")) {
                $("statDateTodayBtn").click();
                return;
            }
            if (target.classList.contains("resume-cycle-btn")) {
                const ruleId = target.dataset.id;
                const subscriptionId = target.dataset.subscriptionId;
                try {
                    target.disabled = true;
                    target.textContent = "恢复中…";
                    target.setAttribute("aria-busy", "true");
                    await request("/api/platform/auto-trigger-rules/" + ruleId + "/resume-cycle", {
                        method: "POST", body: {subscription_id: Number(subscriptionId)},
                    });
                    await loadData();
                    const detail = document.querySelector('.cycle-runtime[data-cycle-rule="' + ruleId + '"]');
                    if (detail) {
                        detail.open = true;
                        const card = detail.querySelector('[data-cycle-subscription="' + subscriptionId + '"]');
                        if (card) card.focus({preventScroll: true});
                    }
                    setStatus("已恢复本规则下该方案的待命状态，仍需满足触发条件。日次数和历史盈亏已保留。", false);
                } catch (error) {
                    setStatus(error.message, true);
                } finally {
                    target.disabled = false;
                    target.textContent = "恢复本方案待命";
                    target.removeAttribute("aria-busy");
                }
                return;
            }
            if (target.classList.contains("stop-run-btn")) {
                const rule = state.rules.find(function (item) { return String(item.id) === target.dataset.id; });
                if (!window.confirm("结束本规则当前在跑的轮次？已发送的单仍会结算。此操作不清空已用次数或历史盈亏；后续需按本规则的待命、条件和风控限制重新启动。")) {
                    return;
                }
                try {
                    target.setAttribute("disabled", "disabled");
                    const result = await request("/api/platform/auto-trigger-rules/" + target.dataset.id + "/stop-current-run", {
                        method: "POST",
                        body: {note: "前端手动结束当前轮次"},
                    });
                    await loadData();
                    setStatus(stopCurrentRunText(result, rule), false);
                } catch (error) {
                    setStatus(error.message, true);
                } finally {
                    target.removeAttribute("disabled");
                }
                return;
            }
            if (target.classList.contains("delete-rule-btn")) {
                if (!window.confirm("删除后规则配置和运行统计将无法恢复；已结算的历史盈亏记录会保留。确认删除吗？")) {
                    return;
                }
                try {
                    target.setAttribute("disabled", "disabled");
                    await request("/api/platform/auto-trigger-rules/" + target.dataset.id + "/delete", {
                        method: "POST",
                        body: {},
                    });
                    if (String(state.editingRuleId || "") === String(target.dataset.id)) {
                        state.editingRuleId = "";
                    }
                    setStatus("规则已删除。", false);
                    await loadData();
                } catch (error) {
                    setStatus(error.message, true);
                } finally {
                    target.removeAttribute("disabled");
                }
                return;
            }
            if (target.classList.contains('copy-rule-btn')) {
                const original = state.rules.find(rule => String(rule.id) === target.dataset.id);
                if (!original) return;
                resetForm({...original, id:null, name:original.name + ' 副本', status:'inactive',
                    routes:(original.routes || []).map(route => ({...route,id:undefined}))});
                setStatus('已复制到表单。保存后仍为未启用。', false);
                return;
            }
            if (target.classList.contains("status-rule-btn")) {
                try {
                    if (target.dataset.status === 'active') {
                        await enableRule(target.dataset.id);
                    } else {
                        await request("/api/platform/auto-trigger-rules/" + target.dataset.id + "/status", {
                            method: "POST", body: {status: target.dataset.status},
                        });
                    }
                    await loadData();
                } catch (error) {
                    setStatus(error.message, true);
                }
            }
        });
    }

    state.statDate = new URLSearchParams(window.location.search).get("stat_date") || todayDateString();

    if (document.readyState === "loading") {
        document.addEventListener("DOMContentLoaded", function () {
            syncStatDateControls();
            attachEvents();
            loadData();
        });
    } else {
        syncStatDateControls();
        attachEvents();
        loadData();
    }
})();
