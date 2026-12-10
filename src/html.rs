use crate::{
    api::{
        BlockCounts, BlockEffort, Diagnostics, Health, Miner, Pool, ShareCounts, Shares, Snapshot,
        TelemetrySample, Window,
    },
    db::{Block, BlockDetail, BlockStatus, Share},
};
use chrono::{DateTime, Utc};
use std::fmt::{Display, Write};

const BLOCK_TIME_SEC: u64 = 60;

const STYLE: &str = r#"
:root {
  color-scheme: light;
  --ink: #171717;
  --muted: #595959;
  --line: #171717;
  --paper: #f7f3e8;
  --panel: #fffdf6;
  --head: #eadfbd;
  --code: #eee8d8;
  --yellow: #ffd84d;
  --green: #138a43;
  --green-bg: #bdf2cd;
  --red: #b42020;
  --red-bg: #ffb7b0;
  --warn-bg: #ffe7a3;
  --danger-bg: #ffe0de;
}

*, *::before, *::after { box-sizing: border-box; }
body {
  margin: 0;
  background: var(--paper);
  color: var(--ink);
  font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, "Liberation Mono", monospace;
  line-height: 1.45;
}
.wrap { width: min(1160px, calc(100% - 24px)); margin: 14px auto 36px; }
a {
  color: var(--ink);
  text-decoration: underline;
  text-decoration-thickness: 2px;
  text-underline-offset: 2px;
}
a:hover { background: var(--yellow); text-decoration: none; }
:focus-visible { outline: 2px solid var(--ink); outline-offset: 2px; }

.notice, .panel, .stats > div, .masthead-box {
  border: 2px solid var(--line);
  background: var(--panel);
  box-shadow: 4px 4px 0 var(--line);
}
.notice { padding: 14px 16px; margin: 0 0 14px; }
.notice.warn { background: var(--warn-bg); }
.notice.danger { background: var(--danger-bg); }
.panel { padding: 12px 14px; margin: 0 0 14px; }
.masthead-box { margin: 0 0 14px; }
.masthead-top {
  background: var(--yellow);
  padding: 14px 16px;
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 12px;
  flex-wrap: wrap;
}
.masthead-meta {
  background: var(--panel);
  border-top: 2px solid var(--line);
  padding: 6px 16px;
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 12px;
  flex-wrap: wrap;
  font-size: 0.85em;
}
.meta-items { display: flex; gap: 18px; flex-wrap: wrap; }
.meta-items strong { color: var(--muted); font-weight: 700; margin-right: 6px; }
.net-nonmain { color: var(--red); font-weight: 700; }
.button, button, nav a {
  display: inline-block;
  border: 2px solid var(--line);
  padding: 7px 11px;
  font: inherit;
  font-weight: 700;
  color: var(--ink);
  text-decoration: none;
  box-shadow: 3px 3px 0 var(--line);
  cursor: pointer;
}
.button, button { background: var(--yellow); }
nav a { background: var(--panel); }
nav a:hover { background: var(--head); }
nav a[aria-current="page"] {
  background: var(--ink);
  color: var(--yellow);
  box-shadow: none;
  transform: translate(2px, 2px);
}
.button.small { padding: 4px 9px; font-size: 0.9em; }

.brand {
  display: inline-block;
  margin: 0;
  font-size: clamp(24px, 4vw, 34px);
  font-weight: 700;
  line-height: 1.05;
  text-decoration: none;
  color: var(--ink);
}
.brand:hover { background: transparent; }
nav { display: flex; gap: 8px; flex-wrap: wrap; align-items: center; }

.inline-form { display: flex; align-items: end; gap: 10px; flex-wrap: wrap; }
.field { flex: 1 1 320px; min-width: 0; }
.inline-form[action="/search"] { flex-wrap: nowrap; }
.sr { position: absolute; width: 1px; height: 1px; overflow: hidden; clip-path: inset(50%); }
label { display: block; font-weight: 700; margin-bottom: 4px; }
input {
  width: 100%;
  min-height: 40px;
  border: 2px solid var(--line);
  background: #fff;
  color: var(--ink);
  padding: 8px 10px;
  font: inherit;
}

.stats {
  display: grid;
  grid-template-columns: repeat(6, minmax(0, 1fr));
  gap: 8px;
  margin: 0 0 14px;
}
.stats.stats-4 { grid-template-columns: repeat(4, minmax(0, 1fr)); }
.stats-3 { grid-template-columns: repeat(3, minmax(0, 1fr)); }
.stats > div { padding: 10px; }
.stats strong {
  display: block;
  font-size: 20px;
  line-height: 1.1;
  overflow-wrap: anywhere;
  font-variant-numeric: tabular-nums;
}
.stats span { display: block; margin-top: 3px; color: var(--muted); font-size: 0.85em; }
.stats .stamp { display: inline-block; margin: 0; color: var(--ink); }
.node-health .stats { margin: 0; }
.node-health .stats > div { box-shadow: none; }
.chart { display: block; width: 100%; height: auto; border: 2px solid var(--line); background: var(--paper); }
.chart text { fill: var(--ink); font-size: 12px; }
.chart-grid { stroke: var(--line); stroke-opacity: 0.28; shape-rendering: crispEdges; }
.chart-line { fill: none; stroke-width: 2; }
.chart-primary { fill: var(--green); stroke: var(--green); }
.chart-secondary { fill: var(--yellow); stroke: var(--ink); }
.chart-line.chart-primary, .chart-line.chart-secondary { fill: none; }
.chart-line.chart-secondary { stroke-dasharray: 5 3; }
.chart-area { fill: var(--green-bg); opacity: 0.75; }
.chart-expected { stroke: var(--line); stroke-dasharray: 5 4; }
.chart-bar { stroke: var(--line); }
.chart-bar.good { fill: var(--green); }
.chart-bar.warn { fill: var(--yellow); }
.chart-bar.bad { fill: var(--red); }
.chart a:hover .chart-bar, .chart a:focus-visible .chart-bar { stroke-width: 3; }
.chart-note { margin: 0 0 8px; color: var(--muted); font-size: 0.85em; }

.table-wrap { overflow-x: auto; }
table { width: 100%; border-collapse: collapse; }
th, td {
  border: 2px solid var(--line);
  padding: 7px 8px;
  text-align: left;
  vertical-align: top;
}
th { background: var(--head); }
td { background: var(--panel); }
.table-wrap table { white-space: nowrap; }
tbody tr:hover td { background: #f4ecd6; }
.num { text-align: right; font-variant-numeric: tabular-nums; }
.kv-pair {
  display: grid;
  grid-template-columns: repeat(2, minmax(0, 1fr));
  gap: 14px;
  margin: 0 0 14px;
}
.kv-pair .panel { margin: 0; }
.kv { table-layout: fixed; }
.kv th { width: 13rem; }
.kv-pair .kv th { width: 13.5rem; }
.kv td { overflow-wrap: anywhere; white-space: normal; }
.reason { display: inline-block; min-width: 12rem; white-space: normal; }
.api-docs .table-wrap table { white-space: normal; }
.api-docs .table-wrap :is(th, td):first-child { white-space: nowrap; }
.api-docs .kv th { width: 4.5rem; }

.stamp {
  display: inline-block;
  border: 2px solid var(--line);
  padding: 1px 7px;
  font-weight: 700;
  font-size: 0.85em;
  text-decoration: none;
  color: var(--ink);
  background: var(--paper);
}
.stamp.good { background: var(--green-bg); }
.stamp.bad { background: var(--red-bg); }
.stamp.grin { background: var(--yellow); }
.stamp.main { background: var(--head); }
.stamp.warn { background: var(--warn-bg); }
.history { display: inline-flex; align-items: center; gap: 3px; flex-wrap: wrap; }
.history a {
  display: inline-block;
  width: 10px;
  height: 18px;
  border: 2px solid var(--line);
  text-decoration: none;
}
.history .up { background: var(--green); }
.history .pending { background: var(--warn-bg); }
.history .down { background: var(--red); }

code, pre { background: var(--code); border: 1px solid var(--line); }
code { padding: 1px 4px; }
a code { border: 0; background: transparent; padding: 0; }
pre { overflow-x: auto; padding: 9px; margin: 8px 0 0; }
.key { overflow-wrap: anywhere; white-space: pre-wrap; margin: 0; }
.section-head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 12px;
  flex-wrap: wrap;
  margin: 0 0 10px;
}
h1, h2 { margin: 0; }
.notice.danger h1 { font-size: 24px; }
h2 { font-size: 18px; }
.panel h2 + :is(.table-wrap, .kv) { margin-top: 8px; }
.api-docs pre { margin-bottom: 8px; }
.empty { margin: 4px 0 0; color: var(--muted); }

@media (max-width: 960px) {
  .stats { grid-template-columns: repeat(3, minmax(0, 1fr)); }
}
@media (max-width: 860px) {
  .kv-pair { grid-template-columns: 1fr; }
}
@media (max-width: 640px) {
  .stats, .stats.stats-4 { grid-template-columns: repeat(2, minmax(0, 1fr)); }
  .stats-3 { grid-template-columns: 1fr; }
  .kv th { width: 34%; }
  .kv-pair .kv th { width: 46%; }
  .inline-form:not([action="/search"]) button { width: 100%; }
}
@media print {
  .notice, .panel, .stats > div, .masthead-box, .button, button, nav a { box-shadow: none; }
  nav, form { display: none; }
  .table-wrap, pre { overflow: visible; }
  .table-wrap table, .api-docs .table-wrap :is(th, td):first-child, pre { white-space: normal; }
}
"#;

const EMPTY: &str = "-";

#[derive(Clone, Copy, PartialEq, Eq)]
enum Nav {
    Overview,
    Blocks,
    Shares,
    Miners,
    Diagnostics,
    Calculator,
    Api,
}

impl Nav {
    const LINKS: [(Self, &'static str, &'static str); 7] = [
        (Self::Overview, "/", "Overview"),
        (Self::Blocks, "/blocks", "Blocks"),
        (Self::Shares, "/shares", "Shares"),
        (Self::Miners, "/miners", "Miners"),
        (Self::Diagnostics, "/diagnostics", "Diagnostics"),
        (Self::Calculator, "/calculator", "Calculator"),
        (Self::Api, "/api", "API"),
    ];
}

pub struct Context {
    pool_name: String,
    network: String,
    notice: Option<(&'static str, String)>,
    syncing: bool,
    last_poll_at: Option<i64>,
}

impl Context {
    pub fn new(pool: &Pool, health: &Health) -> Self {
        let notice = match health.upstream_status.as_str() {
            "stale" => Some(("danger", health.last_poll_at.map_or_else(
                || "Upstream G2Pool API unreachable. No successful poll yet. Showing archived data.".into(),
                |timestamp| format!("Upstream G2Pool API unreachable (last successful poll: {}). Showing archived data.", utc(timestamp)),
            ))),
            "ok" if health.native_syncing => Some(("warn", format!("Syncing: {}", health.native_sync_status))),
            "ok" if health.pool_recovering => Some(("warn", "Recovering pool state".into())),
            _ => None,
        };
        Self {
            pool_name: pool.name.clone(),
            network: pool.network.clone(),
            notice,
            syncing: health.native_syncing || health.pool_recovering,
            last_poll_at: health.last_poll_at,
        }
    }

    pub fn same_chrome(&self, other: &Self) -> bool {
        self.pool_name == other.pool_name
            && self.network == other.network
            && self.notice == other.notice
            && self.last_poll_at == other.last_poll_at
    }
}

fn network_label(network: &str) -> &str {
    match network {
        "mainnet" => "Mainnet",
        "testnet" => "Testnet",
        "automated-testing" => "Automated Testing",
        "user-testing" => "User Testing",
        other => other,
    }
}

pub fn escape_html(input: &str) -> String {
    let mut result = String::with_capacity(input.len());
    for c in input.chars() {
        match c {
            '&' => result.push_str("&amp;"),
            '<' => result.push_str("&lt;"),
            '>' => result.push_str("&gt;"),
            '"' => result.push_str("&quot;"),
            '\'' => result.push_str("&#39;"),
            c => result.push(c),
        }
    }
    result
}

fn page(ctx: &Context, current: Option<Nav>, title: &str, content: &str) -> String {
    const SITE_NAME: &str = "G2Pool Observer";
    let title = if current == Some(Nav::Overview) {
        SITE_NAME.into()
    } else {
        format!("{} - {SITE_NAME}", escape_html(title))
    };
    let mut out = format!(
        "<!doctype html><html lang=\"en\"><head><meta charset=\"utf-8\"><meta name=\"viewport\" content=\"width=device-width,initial-scale=1\"><title>{title}</title><style>{STYLE}</style></head><body><div class=\"wrap\"><header class=\"masthead-box\"><div class=\"masthead-top\"><a class=\"brand\" href=\"/\">{SITE_NAME}</a><nav aria-label=\"Main\">"
    );
    for (route, href, label) in Nav::LINKS {
        let active = if current == Some(route) {
            " aria-current=\"page\""
        } else {
            ""
        };
        writeln!(out, "<a href=\"{href}\"{active}>{label}</a>").unwrap();
    }
    out.push_str("</nav></div><div class=\"masthead-meta\"><div class=\"meta-items\">");
    let pool = escape_html(or_empty(&ctx.pool_name));
    let mut network = escape_html(or_empty(network_label(&ctx.network)));
    if !ctx.network.is_empty() && ctx.network != "mainnet" {
        network = format!("<span class=\"net-nonmain\">{network}</span>");
    }
    let updated = number(ctx.last_poll_at.map(compact_utc));
    write!(
        out,
        concat!(
        "<span><strong>Pool</strong>{pool}</span><span><strong>Network</strong>{network}</span>",
        "<span><strong>Updated</strong>{updated}</span></div>",
        "<a href=\"https://github.com/G2Pool/G2Pool\">GitHub</a></div></header>"
    ),
        pool = pool,
        network = network,
        updated = updated
    )
    .unwrap();
    if let Some((tone, notice)) = &ctx.notice {
        write!(
            out,
            "<div class=\"notice {tone}\">{}</div>",
            escape_html(notice)
        )
        .unwrap();
    }
    let main_class = if current == Some(Nav::Api) {
        " class=\"api-docs\""
    } else {
        ""
    };
    write!(
        out,
        "<main{main_class}>{content}</main></div></body></html>"
    )
    .unwrap();
    out
}

fn panel(title: &str, aside: &str) -> String {
    format!(
        "<section class=\"panel\"><div class=\"section-head\"><h2>{}</h2>{aside}</div>",
        escape_html(title)
    )
}

fn stamp(tone: &str, label: &str) -> String {
    if tone.is_empty() {
        format!("<span class=\"stamp\">{}</span>", escape_html(label))
    } else {
        format!("<span class=\"stamp {tone}\">{}</span>", escape_html(label))
    }
}

fn link(route: &str, id: &str, label: &str) -> String {
    let id = escape_html(id);
    format!(
        "<a href=\"/{route}/{id}\" title=\"{id}\">{}</a>",
        escape_html(label)
    )
}

fn id_link(route: &str, id: &str, full: bool) -> String {
    link(
        route,
        id,
        if full { id } else { id.get(..12).unwrap_or(id) },
    )
}

fn number(value: Option<impl Display>) -> String {
    value.map_or_else(|| EMPTY.into(), |value| value.to_string())
}

fn or_empty(text: &str) -> &str {
    if text.is_empty() {
        EMPTY
    } else {
        text
    }
}

fn estimate(value: Option<f64>, precision: usize, unit: &str) -> String {
    value.map_or_else(
        || EMPTY.into(),
        |value| {
            let mut formatted = group_number(format!("{value:.precision$}"));
            formatted.push_str(unit);
            formatted
        },
    )
}

fn grin(amount: Option<u64>) -> String {
    amount.map_or_else(
        || EMPTY.into(),
        |value| {
            format!(
                "{}.{:09}",
                grouped(value / 1_000_000_000),
                value % 1_000_000_000
            )
        },
    )
}

fn grouped(value: u64) -> String {
    group_number(value.to_string())
}

fn group_number(mut number: String) -> String {
    let end = number.find('.').unwrap_or(number.len());
    let start = usize::from(number.starts_with('-'));
    for index in (start + 1..end)
        .rev()
        .filter(|index| (end - index).is_multiple_of(3))
    {
        number.insert(index, ',');
    }
    number
}

fn utc(timestamp: i64) -> String {
    DateTime::<Utc>::from_timestamp(timestamp, 0).map_or_else(
        || EMPTY.into(),
        |value| value.format("%Y-%m-%d %H:%M:%S UTC").to_string(),
    )
}

fn compact_utc(timestamp: i64) -> String {
    let Some(time) = DateTime::<Utc>::from_timestamp(timestamp, 0) else {
        return EMPTY.into();
    };
    format!(
        "<time datetime=\"{}\" title=\"{}\">{}</time>",
        time.format("%Y-%m-%dT%H:%M:%SZ"),
        time.format("%Y-%m-%d %H:%M:%S UTC"),
        time.format("%m-%d %H:%M:%S UTC")
    )
}

fn stat(out: &mut String, label: &str, value: impl Display) {
    write!(
        out,
        "<div><strong>{value}</strong> <span>{label}</span></div>"
    )
    .unwrap();
}

fn recent_panel(out: &mut String, title: &str, href: &str) {
    out.push_str(&panel(
        title,
        &format!("<a class=\"button small\" href=\"{href}\">All</a>"),
    ));
}

fn table<const N: usize>(
    out: &mut String,
    columns: [(&str, bool); N],
    rows: impl Iterator<Item = [String; N]>,
) {
    let mut rows = rows.peekable();
    if rows.peek().is_none() {
        out.push_str("<p class=\"empty\">None</p>");
        return;
    }
    out.push_str("<div class=\"table-wrap\" tabindex=\"0\"><table><thead><tr>");
    for (label, numeric) in columns {
        let class = if numeric { " class=\"num\"" } else { "" };
        write!(out, "<th scope=\"col\"{class}>{label}</th>").unwrap();
    }
    out.push_str("</tr></thead><tbody>");
    for row in rows {
        out.push_str("<tr>");
        for (value, (_, numeric)) in row.into_iter().zip(columns) {
            let class = if numeric { " class=\"num\"" } else { "" };
            write!(out, "<td{class}>{value}</td>").unwrap();
        }
        out.push_str("</tr>");
    }
    out.push_str("</tbody></table></div>");
}

fn inspector(out: &mut String, rows: &[(&str, String)]) {
    out.push_str("<table class=\"kv\"><tbody>");
    for (label, value) in rows {
        write!(
            out,
            "<tr><th scope=\"row\">{label}</th><td>{value}</td></tr>"
        )
        .unwrap();
    }
    out.push_str("</tbody></table>");
}

pub fn home(ctx: &Context, snapshot: &Snapshot) -> String {
    let pool = &snapshot.pool;
    let window = &snapshot.window;
    let mut out = String::from(concat!(
        "<section class=\"panel\"><h2 class=\"sr\">Lookup</h2><form method=\"get\" action=\"/search\" class=\"inline-form\">",
        "<div class=\"field\"><label class=\"sr\" for=\"q\">Lookup</label><input id=\"q\" name=\"q\" type=\"search\" maxlength=\"66\" required placeholder=\"account / hash / height\"></div>",
        "<button type=\"submit\">Search</button></form></section><div class=\"stats\">"
    ));
    stat(&mut out, "Pool GPS", estimate(pool.pool_gps, 2, ""));
    stat(
        &mut out,
        "Current Effort",
        estimate(pool.effort.current_pct, 1, "%"),
    );
    let tip = pool.share_height.zip(pool.tip_id.as_deref()).map_or_else(
        || EMPTY.into(),
        |(height, id)| link("share", id, &format!("#{}", grouped(height))),
    );
    stat(&mut out, "Share Height", tip);
    let grin_height = pool
        .grin_height
        .map_or_else(|| EMPTY.into(), |height| format!("#{}", grouped(height)));
    stat(&mut out, "Grin Height", grin_height);
    let miners = if window.available {
        format!("<a href=\"/miners\">{}</a>", window.accounts.len())
    } else {
        EMPTY.into()
    };
    stat(&mut out, "Active Miners", miners);
    stat(
        &mut out,
        "Uncle Rate",
        estimate(pool.uncle_rate_pct, 1, "%"),
    );
    out.push_str("</div><div class=\"kv-pair\"><section class=\"panel\"><h2>Pool</h2>");
    let effort = &pool.effort;
    let averages = [effort.avg_10_pct, effort.avg_50_pct, effort.avg_all_pct];
    let averages = if averages.iter().any(Option::is_some) {
        averages.map(|pct| estimate(pct, 1, "%")).join(" / ")
    } else {
        EMPTY.into()
    };
    let window_summary = if window.available {
        format!(
            "{}, {}",
            plural(window.receipts, "share", "shares"),
            plural(usize::from(window.total_units), "unit", "units"),
        )
    } else {
        EMPTY.into()
    };
    inspector(
        &mut out,
        &[
            ("Share Difficulty", difficulty(pool.share_difficulty)),
            (
                "Share Cadence",
                estimate(pool.avg_share_interval_secs, 1, "s"),
            ),
            ("Effort (10/50/All)", averages),
            ("PPLNS Window", window_summary),
        ],
    );

    out.push_str("</section><section class=\"panel\"><h2>Grin</h2>");
    let history = if snapshot.blocks.is_empty() {
        EMPTY.into()
    } else {
        block_history(&snapshot.blocks, 20)
    };
    inspector(
        &mut out,
        &[
            ("Grin Difficulty", difficulty(pool.grin_difficulty)),
            ("Grin Hashrate", estimate(pool.grin_gps, 2, " GPS")),
            ("Pool Share", estimate(pool.network_pct, 2, "%")),
            ("Block History", history),
        ],
    );
    out.push_str("</section></div>");
    node_health(&mut out, &snapshot.diagnostics);
    recent_panel(&mut out, "Recent Blocks", "/blocks");
    block_table(&mut out, snapshot.blocks.iter().take(10));
    out.push_str("</section>");
    recent_panel(&mut out, "Recent Shares", "/shares");
    share_table(&mut out, snapshot.shares.main.iter().take(10));
    out.push_str("</section>");
    page(ctx, Some(Nav::Overview), "Overview", &out)
}

fn node_health(out: &mut String, data: &Diagnostics) {
    out.push_str(concat!(
        "<section class=\"panel node-health\"><div class=\"section-head\">",
        "<h2><a href=\"/diagnostics\">Node Health</a></h2></div><div class=\"stats\">"
    ));
    let (tone, state_label) = match data.upstream_status.as_str() {
        "stale" => ("bad", "Stale"),
        "ok" if !data.native_syncing && !data.pool_recovering => {
            ("good", or_empty(&data.node_state))
        }
        "ok" => ("warn", or_empty(&data.node_state)),
        _ => ("", or_empty(&data.node_state)),
    };
    stat(out, "Node State", stamp(tone, state_label));
    stat(out, "Peers (Pool / Grin)", peers(data));
    stat(out, "Anchor Lag", anchor_lag(data.anchor_lag));
    stat(out, "Blocks (C / P / O)", block_counts(&data.blocks_all));
    stat(
        out,
        "Active Forfeitures",
        warning_count(data.active_window_forfeitures.count),
    );
    stat(
        out,
        "Missing Payouts",
        warning_count(data.missing_payouts_count),
    );
    out.push_str("</div></section>");
}

fn peers(data: &Diagnostics) -> String {
    let value = format!("{} / {}", data.pool_peers, data.native_peers);
    if data.upstream_status == "ok" && (data.pool_peers == 0 || data.native_peers == 0) {
        stamp("warn", &value)
    } else {
        value
    }
}

fn anchor_lag(value: Option<i64>) -> String {
    match value {
        Some(lag) if lag > 3 => stamp("bad", &lag.to_string()),
        Some(lag) if lag > 1 => stamp("warn", &lag.to_string()),
        _ => number(value),
    }
}

fn warning_count(count: u64) -> String {
    if count > 0 {
        stamp("warn", &grouped(count))
    } else {
        "0".into()
    }
}

fn orphan_rate(blocks: &BlockCounts) -> Option<f64> {
    (blocks.confirmed > 0 || blocks.orphaned > 0).then_some(blocks.orphan_rate_pct)
}

fn block_counts(blocks: &BlockCounts) -> String {
    let mut value = [blocks.confirmed, blocks.pending, blocks.orphaned]
        .map(grouped)
        .join(" / ");
    if let Some(rate) = orphan_rate(blocks) {
        write!(value, " ({})", estimate(Some(rate), 1, "%")).unwrap();
    }
    value
}

pub fn diagnostics(ctx: &Context, data: &Diagnostics) -> String {
    let mut out = String::from("<div class=\"stats\">");
    stat(&mut out, "Pool / Grin Peers", peers(data));
    stat(&mut out, "Anchor Lag", anchor_lag(data.anchor_lag));
    stat(
        &mut out,
        "Side Rate (24h)",
        estimate(Some(data.shares_24h.side_rate_pct), 1, "%"),
    );
    stat(
        &mut out,
        "Block Orphan Rate",
        estimate(orphan_rate(&data.blocks_all), 1, "%"),
    );
    stat(
        &mut out,
        "Active Forfeitures",
        warning_count(data.active_window_forfeitures.count),
    );
    stat(
        &mut out,
        "Missing Payouts",
        warning_count(data.missing_payouts_count),
    );
    out.push_str(
        "</div><div class=\"kv-pair\"><section class=\"panel\"><h2>Node &amp; Liveness</h2>",
    );
    inspector(
        &mut out,
        &[
            ("Upstream", escape_html(or_empty(&data.upstream_status))),
            (
                "Last Successful Poll",
                number(data.last_poll_at.map(compact_utc)),
            ),
            (
                "Consecutive Failures",
                data.consecutive_failures.to_string(),
            ),
            ("Node State", escape_html(or_empty(&data.node_state))),
            ("Native Syncing", yes_no(data.native_syncing).into()),
            (
                "Native Sync Status",
                escape_html(or_empty(&data.native_sync_status)),
            ),
            ("Pool Recovering", yes_no(data.pool_recovering).into()),
            ("Pool / Grin Peers", peers(data)),
            ("Share Tip Height", difficulty(data.tip_height)),
            (
                "Share Tip Time",
                number(data.tip_timestamp.map(compact_utc)),
            ),
            ("Tip Anchor Height", difficulty(data.tip_anchor_height)),
            ("Grin Height", difficulty(data.grin_height)),
            ("Anchor Lag", anchor_lag(data.anchor_lag)),
            (
                "Average Share Interval",
                estimate(data.avg_share_interval_secs, 1, " s"),
            ),
            (
                "Window Uncle Rate",
                estimate(data.window_uncle_rate_pct, 1, "%"),
            ),
        ],
    );
    out.push_str("</section><section class=\"panel\"><h2>Archive &amp; Payout Health</h2>");
    inspector(
        &mut out,
        &[
            (
                "Current Round Complete",
                number(data.current_round_complete.map(yes_no)),
            ),
            (
                "Confirmed / Pending / Orphaned (24h)",
                block_counts(&data.blocks_24h),
            ),
            (
                "Confirmed / Pending / Orphaned (All)",
                block_counts(&data.blocks_all),
            ),
            (
                "Confirmed GRIN",
                estimate(Some(data.total_confirmed_reward_grin), 9, ""),
            ),
            ("Shares (1h)", share_counts(&data.shares_1h)),
            ("Shares (24h)", share_counts(&data.shares_24h)),
            ("Shares (All)", share_counts(&data.shares_all)),
            ("Missing Payouts", warning_count(data.missing_payouts_count)),
            (
                "Active Forfeitures",
                format!(
                    "{} across {}",
                    warning_count(data.active_window_forfeitures.count),
                    plural(
                        data.active_window_forfeitures.accounts_affected as usize,
                        "account",
                        "accounts"
                    ),
                ),
            ),
            ("24h Forfeiture Rows", grouped(data.forfeitures_24h.rows)),
            (
                "24h Forfeited GRIN",
                estimate(Some(data.forfeitures_24h.total_forfeited_grin), 9, ""),
            ),
        ],
    );
    out.push_str("</section></div>");
    diagnostic_charts(&mut out, data);
    page(ctx, Some(Nav::Diagnostics), "Diagnostics", &out)
}

fn yes_no(value: bool) -> &'static str {
    if value {
        "Yes"
    } else {
        "No"
    }
}

fn share_counts(counts: &ShareCounts) -> String {
    format!(
        "{} main / {} side ({})",
        grouped(counts.main),
        grouped(counts.side),
        estimate(Some(counts.side_rate_pct), 1, "%")
    )
}

fn diagnostic_charts(out: &mut String, data: &Diagnostics) {
    let samples = &data.telemetry_24h;
    let hours = &data.telemetry_7d;
    let gps_min = hours
        .iter()
        .filter_map(|hour| hour.pool_gps_min)
        .reduce(f64::min);
    let gps_max = hours
        .iter()
        .filter_map(|hour| hour.pool_gps_max)
        .reduce(f64::max);
    let gps_samples: u64 = hours.iter().map(|hour| hour.pool_gps_samples).sum();
    let gps_sum: f64 = hours
        .iter()
        .filter_map(|hour| hour.pool_gps.map(|gps| gps * hour.pool_gps_samples as f64))
        .sum();
    let gps_avg = (gps_samples > 0).then(|| gps_sum / gps_samples as f64);
    let gps_note = format!(
        "7d min / avg / max: {}",
        [gps_min, gps_avg, gps_max]
            .map(|value| estimate(value, 2, ""))
            .join(" / ")
    );

    out.push_str("<div class=\"kv-pair\">");
    line_chart(
        out,
        "Pool GPS (24h)",
        &gps_note,
        &[Series::new("Pool GPS", samples, |row| row.pool_gps)],
        true,
    );
    let lag = samples.iter().filter_map(|row| row.anchor_lag).max();
    let peer_note = format!(
        "Pool peers (solid) / Grin peers (dashed). Max anchor lag: {}",
        number(lag)
    );
    line_chart(
        out,
        "Peers & Anchor Lag (24h)",
        &peer_note,
        &[
            Series::new("Pool peers", samples, |row| Some(row.pool_peers as f64)),
            Series::new("Grin peers", samples, |row| Some(row.native_peers as f64)),
        ],
        false,
    );
    out.push_str("</div><div class=\"kv-pair\">");

    let uncle_rates = || samples.iter().filter_map(|row| row.uncle_rate_pct);
    let count = uncle_rates().count();
    let uncle_avg = (count > 0).then(|| uncle_rates().sum::<f64>() / count as f64);
    let uncle_max = uncle_rates().reduce(f64::max);
    let uncle_note = format!(
        "24h uncle rate avg / max: {} / {}",
        estimate(uncle_avg, 1, "%"),
        estimate(uncle_max, 1, "%")
    );
    line_chart(
        out,
        "Share Difficulty & Uncle Rate (24h)",
        &uncle_note,
        &[Series::new("Share difficulty", samples, |row| {
            row.share_difficulty.map(|difficulty| difficulty as f64)
        })],
        false,
    );
    effort_chart(out, &data.block_efforts);
    out.push_str("</div>");
}

struct Series {
    label: &'static str,
    points: Vec<(i64, f64)>,
}

impl Series {
    fn new(
        label: &'static str,
        samples: &[TelemetrySample],
        value: impl Fn(&TelemetrySample) -> Option<f64>,
    ) -> Self {
        Self {
            label,
            points: samples
                .iter()
                .filter_map(|row| {
                    value(row)
                        .filter(|value| value.is_finite())
                        .map(|value| (row.timestamp, value))
                })
                .collect(),
        }
    }
}

const CHART_LEFT: f64 = 65.0;
const CHART_RIGHT: f64 = 435.0;
const CHART_TOP: f64 = 14.0;
const CHART_BOTTOM: f64 = 126.0;

fn axis_number(value: f64) -> String {
    if value.abs() >= 10_000.0 || (value != 0.0 && value.abs() < 0.01) {
        format!("{value:.1e}")
    } else {
        format!("{value:.2}")
            .trim_end_matches('0')
            .trim_end_matches('.')
            .to_owned()
    }
}

fn y_coordinate(value: f64, min: f64, max: f64) -> f64 {
    CHART_BOTTOM - ((value - min) / (max - min)) * (CHART_BOTTOM - CHART_TOP)
}

fn chart_frame(out: &mut String, title: &str, y_labels: [&str; 2], x_labels: [&str; 2]) {
    let title = escape_html(title);
    write!(out, "<svg class=\"chart\" viewBox=\"0 0 448 155\" xmlns=\"http://www.w3.org/2000/svg\"><title>{title}</title>").unwrap();
    for y in [CHART_TOP, (CHART_TOP + CHART_BOTTOM) / 2.0, CHART_BOTTOM] {
        write!(out, "<line class=\"chart-grid\" x1=\"{CHART_LEFT}\" x2=\"{CHART_RIGHT}\" y1=\"{y}\" y2=\"{y}\"/>").unwrap();
    }
    write!(out, concat!(
        "<text x=\"58\" y=\"18\" text-anchor=\"end\">{}</text><text x=\"58\" y=\"130\" text-anchor=\"end\">{}</text>",
        "<text x=\"65\" y=\"146\">{}</text><text x=\"435\" y=\"146\" text-anchor=\"end\">{}</text>"
    ), y_labels[0], y_labels[1], x_labels[0], x_labels[1]).unwrap();
}

fn chart_time(timestamp: i64) -> String {
    DateTime::<Utc>::from_timestamp(timestamp, 0).map_or_else(
        || EMPTY.into(),
        |time| time.format("%m-%d %H:%M UTC").to_string(),
    )
}

fn line_chart(out: &mut String, title: &str, note: &str, series: &[Series], area: bool) {
    out.push_str(&panel(title, ""));
    write!(out, "<p class=\"chart-note\">{}</p>", escape_html(note)).unwrap();
    let points = || series.iter().flat_map(|line| line.points.iter().copied());
    let first = series
        .iter()
        .filter_map(|line| line.points.first().map(|&(time, _)| time))
        .min();
    let last = series
        .iter()
        .filter_map(|line| line.points.last().map(|&(time, _)| time))
        .max();
    let Some((first, last)) = first.zip(last).filter(|(first, last)| first < last) else {
        out.push_str("<p class=\"empty\">Not enough samples to plot.</p></section>");
        return;
    };
    let values = || points().map(|(_, value)| value);
    let mut min = values().reduce(f64::min).unwrap_or(0.0);
    let mut max = values().reduce(f64::max).unwrap_or(1.0);
    if min == max {
        min = min.min(0.0);
        max = max.max(1.0);
    }
    chart_frame(
        out,
        title,
        [&axis_number(max), &axis_number(min)],
        [&chart_time(first), &chart_time(last)],
    );
    let x = |time: i64| {
        CHART_LEFT
            + (time.saturating_sub(first) as f64 / last.saturating_sub(first) as f64)
                * (CHART_RIGHT - CHART_LEFT)
    };
    let y = |value| y_coordinate(value, min, max);
    for (line, tone) in series.iter().zip(["chart-primary", "chart-secondary"]) {
        let mut path = String::new();
        for &(time, value) in &line.points {
            write!(path, "{:.2},{:.2} ", x(time), y(value)).unwrap();
        }
        if area {
            if let Some((first_pt, last_pt)) = line.points.first().zip(line.points.last()) {
                if line.points.len() >= 2 {
                    write!(
                        out,
                        "<polygon class=\"chart-area\" points=\"{:.2},{CHART_BOTTOM} {path}{:.2},{CHART_BOTTOM}\"/>",
                        x(first_pt.0),
                        x(last_pt.0),
                    )
                    .unwrap();
                }
            }
        }
        write!(
            out,
            "<polyline class=\"chart-line {tone}\" points=\"{path}\"><title>{}</title></polyline>",
            line.label
        )
        .unwrap();
        for &(time, value) in &line.points {
            write!(out, "<circle class=\"{tone}\" cx=\"{:.2}\" cy=\"{:.2}\" r=\"2\"><title>{}: {} ({})</title></circle>", x(time), y(value), line.label, axis_number(value), utc(time)).unwrap();
        }
    }
    out.push_str("</svg></section>");
}

fn effort_chart(out: &mut String, blocks: &[BlockEffort]) {
    let title = "Block Effort (Last 30 Confirmed)";
    out.push_str(&panel(title, ""));
    out.push_str("<p class=\"chart-note\">Expected effort: 100%</p>");
    let efforts = blocks
        .iter()
        .filter_map(|block| {
            block
                .effort_pct
                .filter(|effort| effort.is_finite())
                .map(|effort| (block, effort))
        })
        .collect::<Vec<_>>();
    let [(first, _), .., (last, _)] = efforts.as_slice() else {
        out.push_str("<p class=\"empty\">Not enough block efforts to plot.</p></section>");
        return;
    };
    let max = efforts
        .iter()
        .map(|&(_, effort)| effort)
        .fold(100.0, f64::max);
    chart_frame(
        out,
        title,
        [&format!("{}%", axis_number(max)), "0%"],
        [
            &format!("#{}", grouped(first.grin_height)),
            &format!("#{}", grouped(last.grin_height)),
        ],
    );
    let step = (CHART_RIGHT - CHART_LEFT) / efforts.len() as f64;
    for (index, (block, effort)) in efforts.into_iter().enumerate() {
        let tone = if effort <= 100.0 {
            "good"
        } else if effort <= 200.0 {
            "warn"
        } else {
            "bad"
        };
        let x = CHART_LEFT + step * (index as f64 + 0.15);
        let y = y_coordinate(effort, 0.0, max);
        write!(out, "<a href=\"/block/{}\"><rect class=\"chart-bar {tone}\" x=\"{x:.2}\" y=\"{y:.2}\" width=\"{:.2}\" height=\"{:.2}\"><title>Block #{}: {effort:.1}%</title></rect></a>", escape_html(&block.work_id), step * 0.7, (CHART_BOTTOM - y).max(1.0), grouped(block.grin_height)).unwrap();
    }
    let expected = y_coordinate(100.0, 0.0, max);
    write!(out, "<line class=\"chart-expected\" x1=\"{CHART_LEFT}\" x2=\"{CHART_RIGHT}\" y1=\"{expected:.2}\" y2=\"{expected:.2}\"><title>Expected effort: 100%</title></line></svg></section>").unwrap();
}

fn difficulty(value: Option<u64>) -> String {
    value.map_or_else(|| EMPTY.into(), grouped)
}

fn block_history(blocks: &[Block], limit: usize) -> String {
    if blocks.is_empty() {
        return String::new();
    }
    let mut out = String::from("<span class=\"history\">");
    for block in blocks.iter().take(limit) {
        let class = match block.status {
            BlockStatus::Confirmed => "up",
            BlockStatus::Pending => "pending",
            BlockStatus::Orphaned => "down",
        };
        write!(
            out,
            "<a class=\"{class}\" href=\"/block/{}\" title=\"#{} {} ({})\"></a>",
            escape_html(&block.work_id),
            grouped(block.grin_height),
            block.status.as_str(),
            estimate(block.effort_pct, 1, "%")
        )
        .unwrap();
    }
    out.push_str("</span>");
    out
}

fn share_type(share: &Share) -> String {
    let mut stamps = if share.is_main {
        stamp("main", "Main")
    } else {
        stamp("", "Side")
    };
    if share.is_block {
        let href = escape_html(&share.work_id);
        write!(
            stamps,
            " <a class=\"stamp grin\" href=\"/block/{href}\">Block</a>"
        )
        .unwrap();
    }
    stamps
}

fn share_table<'a>(out: &mut String, shares: impl Iterator<Item = &'a Share>) {
    table(
        out,
        [
            ("Height", true),
            ("Work ID", false),
            ("Miner", false),
            ("Difficulty", true),
            ("Type", false),
            ("Time (UTC)", true),
        ],
        shares.map(|share| {
            [
                link("share", &share.work_id, &grouped(share.height)),
                id_link("share", &share.work_id, false),
                id_link("miner", &share.account, false),
                grouped(share.share_difficulty),
                share_type(share),
                compact_utc(share.timestamp),
            ]
        }),
    );
}

pub fn shares(ctx: &Context, shares: &Shares, data: &Diagnostics) -> String {
    let mut out = String::from("<div class=\"stats stats-4\">");
    let counts = &data.shares_24h;
    stat(&mut out, "Main (24h)", grouped(counts.main));
    stat(&mut out, "Side (24h)", grouped(counts.side));
    stat(
        &mut out,
        "Side Rate (24h)",
        estimate(Some(counts.side_rate_pct), 1, "%"),
    );
    stat(&mut out, "Anchor Lag", anchor_lag(data.anchor_lag));
    out.push_str("</div>");
    out.push_str(&panel("Main Shares", ""));
    share_table(&mut out, shares.main.iter());
    out.push_str("</section>");
    out.push_str(&panel("Side Shares", ""));
    share_table(&mut out, shares.side.iter());
    out.push_str("</section>");
    page(ctx, Some(Nav::Shares), "Shares", &out)
}

pub fn share(ctx: &Context, share: &Share) -> String {
    let title = format!("Share #{}", grouped(share.height));
    let mut out = panel(&title, &format!("<div>{}</div>", share_type(share)));
    inspector(
        &mut out,
        &[
            ("Work ID", escape_html(&share.work_id)),
            (
                "Parent",
                share
                    .parent_id
                    .as_deref()
                    .map_or_else(|| "Root".into(), |id| id_link("share", id, true)),
            ),
            ("Anchor Height", grouped(share.anchor_height)),
            ("Anchor Hash", escape_html(&share.anchor_hash)),
            ("Miner", id_link("miner", &share.account, true)),
            ("Share Difficulty", grouped(share.share_difficulty)),
            ("Grin Difficulty", grouped(share.grin_difficulty)),
            ("Fees (GRIN)", grin(share.fees)),
            ("Finder Reward (GRIN)", grin(Some(share.finder_value))),
            ("Time", utc(share.timestamp)),
        ],
    );
    out.push_str("</section><section class=\"panel\"><h2>Uncles</h2>");
    if share.uncles.is_empty() {
        out.push_str("<p class=\"empty\">None</p>");
    } else {
        out.push_str("<ul>");
        for uncle in &share.uncles {
            write!(out, "<li>{}</li>", id_link("share", uncle, true)).unwrap();
        }
        out.push_str("</ul>");
    }
    out.push_str("</section>");
    page(ctx, Some(Nav::Shares), &title, &out)
}

fn block_status(status: BlockStatus, confirmations: Option<u64>) -> String {
    match (status, confirmations) {
        (BlockStatus::Confirmed, Some(count)) => stamp("good", &format!("Confirmed ({count})")),
        (BlockStatus::Confirmed, None) => stamp("good", "Confirmed"),
        (BlockStatus::Pending, _) => stamp("warn", "Pending"),
        (BlockStatus::Orphaned, _) => stamp("bad", "Orphaned"),
    }
}

fn block_table<'a>(out: &mut String, blocks: impl Iterator<Item = &'a Block>) {
    table(
        out,
        [
            ("Height", true),
            ("Hash", false),
            ("Status", false),
            ("Effort", true),
            ("Finder", false),
            ("Fees (GRIN)", true),
            ("Winners", true),
            ("Time (UTC)", true),
        ],
        blocks.map(|block| {
            [
                link("block", &block.work_id, &grouped(block.grin_height)),
                id_link("block", &block.grin_hash, false),
                block_status(block.status, Some(block.confirmations)),
                estimate(block.effort_pct, 1, "%"),
                id_link("miner", &block.finder_account, false),
                grin(block.fees),
                number(block.winners_count),
                compact_utc(block.timestamp),
            ]
        }),
    );
}

pub fn blocks(ctx: &Context, blocks: &[Block], data: &Diagnostics) -> String {
    let mut out = String::from("<div class=\"stats stats-4\">");
    let counts = &data.blocks_all;
    stat(&mut out, "Confirmed", grouped(counts.confirmed));
    stat(&mut out, "Pending", grouped(counts.pending));
    let mut orphaned = grouped(counts.orphaned);
    if let Some(rate) = orphan_rate(counts) {
        write!(orphaned, " ({})", estimate(Some(rate), 1, "%")).unwrap();
    }
    stat(&mut out, "Orphaned", orphaned);
    stat(
        &mut out,
        "Confirmed GRIN",
        estimate(Some(data.total_confirmed_reward_grin), 9, ""),
    );
    out.push_str("</div>");
    out.push_str(&panel("Blocks", &block_history(blocks, 30)));
    block_table(&mut out, blocks.iter());
    out.push_str("</section>");
    page(ctx, Some(Nav::Blocks), "Blocks", &out)
}

fn forfeited(amount: u64) -> String {
    if amount == 0 {
        EMPTY.into()
    } else {
        stamp("warn", &grin(Some(amount)))
    }
}

fn reason(text: &str) -> String {
    format!("<span class=\"reason\">{}</span>", escape_html(text))
}

pub fn block(ctx: &Context, detail: &BlockDetail) -> String {
    let block = &detail.block;
    let title = format!("Block #{}", grouped(block.grin_height));
    let mut out = panel(
        &title,
        &block_status(block.status, Some(block.confirmations)),
    );
    inspector(
        &mut out,
        &[
            ("Grin Hash", escape_html(&block.grin_hash)),
            ("Work ID", id_link("share", &block.work_id, true)),
            ("Finder", id_link("miner", &block.finder_account, true)),
            ("Effort", estimate(block.effort_pct, 1, "%")),
            ("Fees (GRIN)", grin(block.fees)),
            ("Total Reward (GRIN)", grin(block.total_reward)),
            ("Winners", number(block.winners_count)),
            ("Time", utc(block.timestamp)),
        ],
    );
    out.push_str("</section><section class=\"panel\"><h2>PPLNS Payouts</h2>");
    if block.winners_count.is_none() {
        out.push_str("<p class=\"empty\">Unavailable</p>");
    } else {
        table(
            &mut out,
            [
                ("Account", false),
                ("Payable (GRIN)", true),
                ("Forfeited (GRIN)", true),
                ("Verdict", false),
            ],
            detail.payouts.iter().map(|row| {
                [
                    id_link("miner", &row.account, false),
                    grin(Some(row.payable)),
                    forfeited(row.forfeited),
                    reason(&row.verdict_reason),
                ]
            }),
        );
    }
    out.push_str("</section>");
    page(ctx, Some(Nav::Blocks), &title, &out)
}

fn plural(value: usize, singular: &str, plural: &str) -> String {
    format!("{value} {}", if value == 1 { singular } else { plural })
}

pub fn miners(ctx: &Context, window: &Window) -> String {
    if !window.available {
        let mut out = panel("Active Window", "");
        let status = if ctx.syncing {
            "Syncing"
        } else {
            "Unavailable"
        };
        write!(out, "<p class=\"empty\">{status}</p></section>").unwrap();
        return page(ctx, Some(Nav::Miners), "Miners", &out);
    }
    let mut out = String::from("<div class=\"stats stats-4\">");
    stat(&mut out, "Miners", window.accounts.len());
    stat(&mut out, "Shares", window.receipts);
    stat(&mut out, "Total Units", window.total_units);
    stat(&mut out, "Next Finder Units", window.next_finder_units);
    out.push_str("</div>");
    out.push_str(&panel("Active Window", ""));
    table(
        &mut out,
        [
            ("Account", false),
            ("Shares", true),
            ("Units", true),
            ("Window", true),
            ("Est. Next (GRIN)", true),
            ("Est. GPS", true),
            ("Forfeitures", true),
        ],
        window.accounts.iter().map(|row| {
            [
                id_link("miner", &row.account, false),
                row.shares.to_string(),
                row.units.to_string(),
                estimate(Some(row.window_pct), 2, "%"),
                estimate(Some(row.estimated_grin), 9, ""),
                estimate(row.estimated_gps, 2, ""),
                if row.forfeitures.is_empty() {
                    EMPTY.into()
                } else {
                    format!(
                        "<span class=\"stamp warn\" title=\"{}\">{}</span>",
                        escape_html(&row.forfeitures.join("; ")),
                        row.forfeitures.len()
                    )
                },
            ]
        }),
    );
    out.push_str("</section>");
    page(ctx, Some(Nav::Miners), "Miners", &out)
}

pub fn miner(ctx: &Context, miner: &Miner<'_>) -> String {
    let mut out = panel("Miner", "");
    write!(
        out,
        "<pre class=\"key\">{}</pre></section><div class=\"stats\">",
        escape_html(miner.account)
    )
    .unwrap();
    let active = miner.active_window;
    let status = match (active, miner.window_available) {
        (Some(_), _) => "Active",
        (None, true) => "Outside",
        (None, false) => EMPTY,
    };
    stat(&mut out, "Window Status", status);
    stat(
        &mut out,
        "Est. Next (GRIN)",
        estimate(active.map(|row| row.estimated_grin), 9, ""),
    );
    stat(
        &mut out,
        "Window Share",
        estimate(active.map(|row| row.window_pct), 2, "%"),
    );
    stat(
        &mut out,
        "Est. GPS",
        estimate(active.and_then(|row| row.estimated_gps), 2, ""),
    );
    stat(
        &mut out,
        "Window Shares",
        number(active.map(|row| row.shares)),
    );
    stat(
        &mut out,
        "Window Units",
        number(active.map(|row| row.units)),
    );
    out.push_str("</div>");

    let mut reasons = active
        .into_iter()
        .flat_map(|row| row.forfeitures.iter().cloned())
        .chain(miner.history.forfeitures.iter().map(|row| {
            format!(
                "Block #{} ({}): {}",
                grouped(row.grin_height),
                row.status.as_str(),
                row.payout.verdict_reason
            )
        }))
        .peekable();
    if reasons.peek().is_some() {
        out.push_str("<section class=\"notice danger\"><h2>Coupon Forfeitures</h2><ul>");
        for reason in reasons {
            write!(out, "<li>{}</li>", escape_html(&reason)).unwrap();
        }
        out.push_str("</ul></section>");
    }
    out.push_str("<section class=\"panel\"><h2>Recent Shares</h2>");
    share_table(&mut out, miner.history.shares.iter());
    out.push_str("</section><section class=\"panel\"><h2>Historical Payouts</h2>");
    table(
        &mut out,
        [
            ("Height", true),
            ("Status", false),
            ("Payable (GRIN)", true),
            ("Forfeited (GRIN)", true),
            ("Verdict", false),
            ("Time (UTC)", true),
        ],
        miner.history.payouts.iter().map(|row| {
            [
                link("block", &row.payout.work_id, &grouped(row.grin_height)),
                block_status(row.status, None),
                grin(Some(row.payout.payable)),
                forfeited(row.payout.forfeited),
                reason(&row.payout.verdict_reason),
                compact_utc(row.timestamp),
            ]
        }),
    );
    out.push_str("</section>");
    page(ctx, Some(Nav::Miners), "Miner", &out)
}

pub fn calculator(ctx: &Context, pool: &Pool, window: &Window, gps: Option<f64>) -> String {
    let mut out = String::from("<div class=\"kv-pair\">");
    out.push_str(&panel("Calculator", ""));
    write!(out, concat!(
        "<form method=\"get\" action=\"/calculator\" class=\"inline-form\"><div class=\"field\">",
        "<label for=\"gps\">Hashrate (GPS)</label><input id=\"gps\" name=\"gps\" type=\"number\" min=\"0.001\" max=\"1000000\" step=\"any\" value=\"{}\" required></div>",
        "<button type=\"submit\">Calculate</button></form></section><section class=\"panel\"><h2>Current Network</h2>"
    ), gps.unwrap_or(10.0)).unwrap();
    inspector(
        &mut out,
        &[
            ("Grin Difficulty", difficulty(pool.grin_difficulty)),
            ("Pool Hashrate", estimate(pool.pool_gps, 2, " GPS")),
            (
                "Block Subsidy",
                estimate(
                    (pool.subsidy_grin > 0.0).then_some(pool.subsidy_grin),
                    2,
                    " GRIN",
                ),
            ),
        ],
    );
    out.push_str("</section></div>");
    if let Some(gps) = gps {
        let interval = pool.share_graphs.map(|graphs| graphs / gps);
        let fraction = pool
            .pool_gps
            .filter(|&speed| speed > 0.0)
            .map(|speed| (gps / speed).min(1.0));
        let window_shares = fraction
            .filter(|_| window.available)
            .map(|share| share * window.receipts as f64);
        let daily = pool.grin_gps.filter(|&speed| speed > 0.0).map(|grin_gps| {
            (gps / grin_gps).min(1.0) * (86_400 / BLOCK_TIME_SEC) as f64 * pool.subsidy_grin
        });
        out.push_str("<div class=\"stats stats-3\">");
        stat(&mut out, "Share Interval", estimate(interval, 2, " s"));
        stat(&mut out, "Shares / Window", estimate(window_shares, 2, ""));
        stat(&mut out, "Daily Reward", estimate(daily, 2, " GRIN"));
        out.push_str("</div>");
    }
    page(ctx, Some(Nav::Calculator), "Calculator", &out)
}

pub fn api(ctx: &Context) -> String {
    let mut out = String::from(concat!(
        "<section class=\"panel\"><h2>Pool &amp; Chain</h2>",
        "<pre>GET /api/v1/pool   (application/json, ETag / If-None-Match -> 304, max-age=10)</pre>",
    ));
    table(
        &mut out,
        [("Endpoint", false), ("Returns", false)],
        [
            ("health", "Node state, sync, recovery, peers, upstream_status, last_poll_at (UTC epoch seconds), consecutive_failures"),
            ("pool", "Pool identity, tips, difficulty, GPS, effort"),
            ("window", "PPLNS window totals and account estimates"),
            ("shares", "Recent main and side shares"),
            ("blocks", "Recent Grin blocks, status, confirmations, fees"),
            ("diagnostics", "Liveness, share and block counts, payout health, and telemetry"),
        ]
        .into_iter()
        .map(|(endpoint, summary)| {
            let path = format!("/api/v1/{endpoint}");
            [
                format!("<a href=\"{path}\"><code>{path}</code></a>"),
                summary.into(),
            ]
        }),
    );
    out.push_str("</section><section class=\"panel\"><h2>Lookups</h2>");
    table(
        &mut out,
        [
            ("Endpoint", false),
            ("Parameter", false),
            ("Returns", false),
        ],
        [
            (
                "miner/{account}",
                "66-hex pubkey",
                "Active window, shares, payouts, forfeitures",
            ),
            (
                "share/{work_id}",
                "64-hex work ID",
                "Archived share and uncles",
            ),
            (
                "block/{id}",
                "64-hex hash/work ID or height",
                "Block metadata and PPLNS payouts",
            ),
        ]
        .into_iter()
        .map(|(endpoint, parameter, summary)| {
            [
                format!("<code>/api/v1/{endpoint}</code>"),
                parameter.into(),
                summary.into(),
            ]
        }),
    );
    out.push_str("</section><section class=\"panel\"><h2>Status Codes</h2>");
    inspector(
        &mut out,
        &[
            ("200", "JSON body".into()),
            ("304", "ETag matched".into()),
            ("400", r#"Invalid parameter ({"error": "..."})"#.into()),
            ("404", r#"Not found ({"error": "..."})"#.into()),
            ("503", "Archive busy (Retry-After: 1) or unavailable".into()),
        ],
    );
    out.push_str("</section>");
    page(ctx, Some(Nav::Api), "API", &out)
}

pub fn error(ctx: &Context, status: u16, message: &str) -> String {
    let title = format!("Error {status}");
    let out = format!(
        "<section class=\"notice danger\"><h1>{title}</h1><p>{}</p></section>",
        escape_html(message)
    );
    page(ctx, None, &title, &out)
}
