#!/usr/bin/env python3
"""JUnit XML 결과를 외부 리소스 없이 혼자 열리는 HTML 리포트로 만든다.

CSS·JS 를 모두 HTML 안에 넣으므로 네트워크가 막힌 곳에서도 그대로 보인다.
표준 라이브러리만 쓴다.

예:
    python junit_to_html.py -o ../reports/Result_java.html --name java target/results/*.xml
    python junit_to_html.py -o ../reports/Result_python.html --name python \
        --known-failures known-failures.txt results/junit.xml
"""

import argparse
import glob
import html
import os
import sys
import xml.etree.ElementTree as ET
from collections import OrderedDict
from datetime import datetime

STATUS_ORDER = ["failed", "error", "known", "skipped", "passed"]
STATUS_LABEL = {
    "failed": "Failed",
    "error": "Error",
    "known": "Known failure",
    "skipped": "Skipped",
    "passed": "Passed",
}
SLOWEST_COUNT = 15


def parse_args():
    p = argparse.ArgumentParser(description="JUnit XML to self-contained HTML report")
    p.add_argument("inputs", nargs="+", help="JUnit XML files (wildcards allowed)")
    p.add_argument("-o", "--output", required=True, help="HTML file to write")
    p.add_argument("--name", default="", help="suite label shown in the header, e.g. java")
    p.add_argument("--title", default="S3 Compatibility Test Report")
    p.add_argument("--known-failures", help="text file, one test per line (# comments allowed)")
    return p.parse_args()


def expand(paths):
    files = []
    for path in paths:
        matched = sorted(glob.glob(path))
        files.extend(matched if matched else [path])
    return files


def load_known(path):
    known = set()
    # start 스크립트는 언어별 known-failures.txt 를 늘 넘기므로, 파일이 없으면 조용히 넘어간다.
    if not path or not os.path.isfile(path):
        return known
    with open(path, encoding="utf-8") as f:
        for line in f:
            line = line.split("#", 1)[0].strip()
            if line:
                known.add(line)
    return known


def to_float(value):
    try:
        return float(value)
    except (TypeError, ValueError):
        return 0.0


def iter_suites(root):
    if root.tag == "testsuite":
        yield root
    for suite in root.iter("testsuite"):
        if suite is not root:
            yield suite


def collect(files, known):
    cases = []
    wall_time = 0.0
    timestamps = []
    for path in files:
        try:
            root = ET.parse(path).getroot()
        except (ET.ParseError, OSError) as e:
            print(f"Warning: cannot read {path}: {e}", file=sys.stderr)
            continue
        top = root.find("testsuite") if root.tag == "testsuites" else root
        wall_time += to_float(root.get("time") or (top.get("time") if top is not None else 0))
        for suite in iter_suites(root):
            if suite.get("timestamp"):
                timestamps.append(suite.get("timestamp"))
            for tc in suite.findall("testcase"):
                cases.append(read_case(tc, suite, known))
    return cases, wall_time, min(timestamps) if timestamps else ""


def read_case(tc, suite, known):
    classname = tc.get("classname") or suite.get("name") or "(no class)"
    name = tc.get("name", "")
    status, message, detail = "passed", "", ""
    for tag in ("failure", "error", "skipped"):
        node = tc.find(tag)
        if node is not None:
            status = {"failure": "failed", "error": "error", "skipped": "skipped"}[tag]
            message = (node.get("message") or "").strip()
            detail = (node.text or "").strip()
            break
    short_class = classname.rsplit(".", 1)[-1]
    if status in ("failed", "error") and (
        name in known or f"{classname}.{name}" in known or f"{short_class}.{name}" in known
    ):
        status = "known"
    output = "\n".join(
        (n.text or "").strip() for n in tc.findall("system-out") + tc.findall("system-err") if (n.text or "").strip()
    )
    return {
        "classname": classname,
        "short": short_class,
        "name": name,
        "time": to_float(tc.get("time")),
        "status": status,
        "message": message,
        "detail": detail,
        "output": output,
    }


def esc(text):
    return html.escape(text, quote=True)


def fmt_time(seconds):
    if seconds >= 3600:
        return f"{int(seconds // 3600)}h {int(seconds % 3600 // 60)}m"
    if seconds >= 60:
        return f"{int(seconds // 60)}m {int(seconds % 60)}s"
    if seconds >= 1:
        return f"{seconds:.1f}s"
    return f"{seconds * 1000:.0f}ms"


def case_id(index):
    return f"t{index}"


def render(cases, wall_time, started, args):
    counts = {s: 0 for s in STATUS_ORDER}
    for c in cases:
        counts[c["status"]] += 1
    total = len(cases)
    executed = total - counts["skipped"]
    pass_rate = (counts["passed"] / executed * 100) if executed else 0.0
    sum_time = sum(c["time"] for c in cases)
    duration = wall_time if wall_time > 0 else sum_time

    for i, c in enumerate(cases):
        c["id"] = case_id(i)

    groups = OrderedDict()
    for c in sorted(cases, key=lambda c: (c["classname"].lower(), c["name"].lower())):
        groups.setdefault(c["classname"], []).append(c)

    attention = [c for c in cases if c["status"] in ("failed", "error")]
    attention.sort(key=lambda c: (c["classname"], c["name"]))
    slowest = sorted(cases, key=lambda c: c["time"], reverse=True)[:SLOWEST_COUNT]

    overall = "fail" if attention else "pass"
    generated = datetime.now().strftime("%Y-%m-%d %H:%M")
    started_text = started.replace("T", " ")[:16] if started else ""

    parts = []
    w = parts.append
    w("<!DOCTYPE html>\n<html lang=\"en\">\n<head>\n<meta charset=\"utf-8\">\n")
    w("<meta name=\"viewport\" content=\"width=device-width, initial-scale=1\">\n")
    w(f"<title>{esc(args.title)}{' · ' + esc(args.name) if args.name else ''}</title>\n")
    w(f"<script>{THEME_BOOT}</script>\n<style>{CSS}</style>\n</head>\n<body>\n")

    # 머리
    w("<header class=\"top\"><div class=\"wrap top-inner\">")
    w(f"<div><div class=\"eyebrow\">{esc(args.title)}</div>")
    w(f"<h1>{esc(args.name) or 'Results'} <span class=\"verdict {overall}\">")
    w("All passing" if overall == "pass" else f"{len(attention)} need attention")
    w("</span></h1></div>")
    meta = []
    if started_text:
        meta.append(f"Started {esc(started_text)}")
    meta.append(f"Generated {generated}")
    w(f"<div class=\"meta\">{' · '.join(meta)}")
    w("<button class=\"ghost theme\" id=\"theme\" type=\"button\" title=\"Auto → Light → Dark\">Theme: Auto</button></div>")
    w("</div></header>\n<main class=\"wrap\">\n")

    # 요약
    w("<section class=\"summary\">")
    w("<div class=\"card rate\">")
    w(f"<div class=\"rate-num\">{pass_rate:.1f}<small>%</small></div>")
    w(f"<div class=\"rate-sub\">pass rate · {executed} executed · {fmt_time(duration)}</div>")
    w("<div class=\"stack\">")
    for s in STATUS_ORDER:
        if counts[s]:
            w(f"<span class=\"seg {s}\" style=\"flex:{counts[s]}\" title=\"{STATUS_LABEL[s]} {counts[s]}\"></span>")
    w("</div></div>")
    tiles = [("total", "Total", total)] + [(s, STATUS_LABEL[s], counts[s]) for s in STATUS_ORDER]
    if not counts["known"]:
        tiles = [t for t in tiles if t[0] != "known"]
    for key, label, value in tiles:
        w(f"<div class=\"card tile {key}\"><div class=\"tile-label\"><i class=\"dot {key}\"></i>{label}</div>")
        w(f"<div class=\"tile-num\">{value}</div></div>")
    w("</section>\n")

    # 확인 필요
    if attention:
        w("<section class=\"panel\"><h2>Needs attention <span class=\"count\">")
        w(f"{len(attention)}</span></h2><ul class=\"attn\">")
        for c in attention:
            w(f"<li><a href=\"#{c['id']}\" data-jump=\"{c['id']}\"><span class=\"pill {c['status']}\">{STATUS_LABEL[c['status']]}</span>")
            w(f"<span class=\"attn-name\">{esc(c['short'])}.<b>{esc(c['name'])}</b></span>")
            first = (c["message"] or c["detail"]).splitlines()[0] if (c["message"] or c["detail"]) else ""
            w(f"<span class=\"attn-msg\">{esc(first[:220])}</span></a></li>")
        w("</ul></section>\n")

    # 느린 테스트
    if slowest and slowest[0]["time"] > 0:
        top_time = slowest[0]["time"]
        w(f"<section class=\"panel\"><details><summary><h2>Slowest tests <span class=\"count\">{len(slowest)}</span></h2></summary>")
        w("<ol class=\"slow\">")
        for c in slowest:
            pct = c["time"] / top_time * 100 if top_time else 0
            w(f"<li><a href=\"#{c['id']}\" data-jump=\"{c['id']}\"><span class=\"slow-name\">{esc(c['short'])}.<b>{esc(c['name'])}</b></span>")
            w(f"<span class=\"slow-bar\"><i style=\"width:{pct:.1f}%\"></i></span><span class=\"slow-time\">{fmt_time(c['time'])}</span></a></li>")
        w("</ol></details></section>\n")

    # 도구 막대
    w("<div class=\"toolbar\"><div class=\"filters\" role=\"tablist\">")
    w(f"<button class=\"chip on\" data-filter=\"all\">All <span>{total}</span></button>")
    for s in STATUS_ORDER:
        if counts[s]:
            w(f"<button class=\"chip\" data-filter=\"{s}\"><i class=\"dot {s}\"></i>{STATUS_LABEL[s]} <span>{counts[s]}</span></button>")
    w("</div><div class=\"tools\">")
    w("<input id=\"q\" type=\"search\" placeholder=\"Search tests…  ( / )\" autocomplete=\"off\">")
    w("<button class=\"ghost\" id=\"expand\">Expand all</button><button class=\"ghost\" id=\"collapse\">Collapse all</button>")
    w("</div></div>\n")

    # 클래스별 목록
    w("<section id=\"classes\">")
    for classname, items in groups.items():
        gc = {s: 0 for s in STATUS_ORDER}
        for c in items:
            gc[c["status"]] += 1
        bad = gc["failed"] + gc["error"]
        gtime = sum(c["time"] for c in items)
        w(f"<details class=\"group\"{' open' if bad else ''} data-bad=\"{bad}\">")
        w("<summary class=\"group-head\"><span class=\"chev\"></span>")
        w(f"<span class=\"group-name\" title=\"{esc(classname)}\">{esc(items[0]['short'])}</span>")
        w("<span class=\"group-stats\">")
        for s in STATUS_ORDER:
            if gc[s] and s != "passed":
                w(f"<span class=\"pill {s}\">{gc[s]} {STATUS_LABEL[s].lower()}</span>")
        w(f"<span class=\"muted\">{gc['passed']}/{len(items)} passed · {fmt_time(gtime)}</span>")
        w("</span><span class=\"mini\">")
        for s in STATUS_ORDER:
            if gc[s]:
                w(f"<span class=\"seg {s}\" style=\"flex:{gc[s]}\"></span>")
        w("</span></summary><div class=\"rows\">")
        for c in items:
            has_body = c["message"] or c["detail"] or c["output"]
            search = f"{c['classname']}.{c['name']}".lower()
            w(f"<div class=\"row {c['status']}\" id=\"{c['id']}\" data-status=\"{c['status']}\" data-q=\"{esc(search)}\">")
            w(f"<div class=\"row-head{' has-body' if has_body else ''}\"><i class=\"dot {c['status']}\"></i>")
            w(f"<span class=\"row-name\">{esc(c['name'])}</span>")
            if c["status"] != "passed":
                w(f"<span class=\"pill {c['status']}\">{STATUS_LABEL[c['status']]}</span>")
            w(f"<span class=\"row-time\">{fmt_time(c['time'])}</span></div>")
            if has_body:
                w("<div class=\"row-body\">")
                if c["message"]:
                    w(f"<div class=\"msg\">{esc(c['message'])}</div>")
                if c["detail"] and c["detail"] != c["message"]:
                    w(f"<pre class=\"trace\">{esc(c['detail'])}</pre>")
                if c["output"]:
                    w(f"<details class=\"out\"><summary>Output</summary><pre class=\"trace\">{esc(c['output'])}</pre></details>")
                w("</div>")
            w("</div>")
        w("</div></details>\n")
    w("<p id=\"empty\" class=\"empty\" hidden>No tests match.</p>")
    w("</section>\n</main>\n")
    w(f"<script>{JS}</script>\n</body>\n</html>\n")
    return "".join(parts)


CSS = r"""
:root{
  --bg:#f6f7f9;--surface:#fff;--surface-2:#f1f3f6;--border:#e4e7ec;--text:#101828;--muted:#667085;
  --accent:#4f46e5;--passed:#12b76a;--failed:#f04438;--error:#f79009;--known:#7a5af8;--skipped:#98a2b3;
  --passed-bg:#ecfdf3;--failed-bg:#fef3f2;--error-bg:#fffaeb;--known-bg:#f4f3ff;--skipped-bg:#f2f4f7;
  --shadow:0 1px 2px rgba(16,24,40,.05),0 1px 3px rgba(16,24,40,.06);
  --mono:ui-monospace,SFMono-Regular,"Cascadia Code",Consolas,"D2Coding",monospace;
}
:root[data-theme=dark]{DARK}
@media (prefers-color-scheme:dark){:root:not([data-theme=light]){DARK}}
*{box-sizing:border-box}
html{scroll-padding-top:84px}
body{margin:0;background:var(--bg);color:var(--text);font:14px/1.5 system-ui,-apple-system,"Segoe UI","Malgun Gothic",Roboto,sans-serif;-webkit-font-smoothing:antialiased}
.wrap{max-width:1180px;margin:0 auto;padding:0 24px}
.top{background:var(--surface);border-bottom:1px solid var(--border)}
.top-inner{display:flex;justify-content:space-between;align-items:flex-end;gap:16px;padding-top:28px;padding-bottom:22px;flex-wrap:wrap}
.eyebrow{font-size:12px;font-weight:600;letter-spacing:.06em;text-transform:uppercase;color:var(--muted)}
h1{margin:4px 0 0;font-size:28px;font-weight:700;letter-spacing:-.02em;text-transform:capitalize;display:flex;align-items:center;gap:12px}
.verdict{font-size:13px;font-weight:600;letter-spacing:0;text-transform:none;padding:4px 10px;border-radius:999px}
.verdict.pass{background:var(--passed-bg);color:var(--passed)}
.verdict.fail{background:var(--failed-bg);color:var(--failed)}
.meta{color:var(--muted);font-size:13px;display:flex;align-items:center;gap:12px;flex-wrap:wrap}
.theme{border:1px solid var(--border);min-width:104px}
main{padding-top:24px;padding-bottom:64px}
.card{background:var(--surface);border:1px solid var(--border);border-radius:14px;box-shadow:var(--shadow)}
.summary{display:grid;grid-template-columns:minmax(240px,1.6fr) repeat(auto-fit,minmax(110px,1fr));gap:12px;margin-bottom:20px}
.rate{padding:18px 20px;grid-row:span 1}
.rate-num{font-size:40px;font-weight:700;letter-spacing:-.03em;line-height:1}
.rate-num small{font-size:20px;color:var(--muted);font-weight:600;margin-left:2px}
.rate-sub{color:var(--muted);font-size:12.5px;margin:6px 0 14px}
.stack,.mini{display:flex;gap:2px;height:8px;border-radius:999px;overflow:hidden;background:var(--surface-2)}
.seg.passed{background:var(--passed)}.seg.failed{background:var(--failed)}.seg.error{background:var(--error)}
.seg.known{background:var(--known)}.seg.skipped{background:var(--skipped)}
.tile{padding:16px 18px}
.tile-label{display:flex;align-items:center;gap:7px;color:var(--muted);font-size:12.5px;font-weight:500}
.tile-num{font-size:26px;font-weight:700;letter-spacing:-.02em;margin-top:6px;font-variant-numeric:tabular-nums}
.dot{display:inline-block;width:8px;height:8px;border-radius:50%;flex:none;background:var(--skipped)}
.dot.passed{background:var(--passed)}.dot.failed{background:var(--failed)}.dot.error{background:var(--error)}
.dot.known{background:var(--known)}.dot.total{display:none}
.panel{background:var(--surface);border:1px solid var(--border);border-radius:14px;box-shadow:var(--shadow);padding:6px 8px;margin-bottom:16px}
.panel h2{font-size:15px;font-weight:650;margin:10px 12px;display:inline-flex;align-items:center;gap:8px}
.panel>details>summary{list-style:none;cursor:pointer}
.panel>details>summary::-webkit-details-marker{display:none}
.panel>details>summary h2::after{content:"";width:7px;height:7px;border-right:2px solid var(--muted);border-bottom:2px solid var(--muted);transform:rotate(-45deg);transition:transform .15s;margin-left:4px}
.panel>details[open]>summary h2::after{transform:rotate(45deg)}
.count{font-size:12px;font-weight:600;color:var(--muted);background:var(--surface-2);border-radius:999px;padding:1px 8px}
ul.attn,ol.slow{list-style:none;margin:0 0 6px;padding:0}
.attn a,.slow a{display:grid;align-items:center;gap:12px;padding:9px 12px;border-radius:9px;color:inherit;text-decoration:none}
.attn a{grid-template-columns:auto minmax(200px,auto) 1fr}
.attn a:hover,.slow a:hover{background:var(--surface-2)}
.attn-name,.slow-name,.row-name{font-family:var(--mono);font-size:12.5px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.attn-name,.slow-name{color:var(--muted)}
.attn-name b,.slow-name b{color:var(--text);font-weight:600}
.attn-msg{color:var(--muted);font-size:12.5px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.slow a{grid-template-columns:minmax(0,1fr) 180px 64px}
.slow-bar{height:6px;background:var(--surface-2);border-radius:999px;overflow:hidden}
.slow-bar i{display:block;height:100%;background:var(--accent);border-radius:999px;opacity:.8}
.slow-time,.row-time{font-variant-numeric:tabular-nums;color:var(--muted);font-size:12.5px;text-align:right}
.pill{display:inline-flex;align-items:center;font-size:11.5px;font-weight:600;padding:2px 8px;border-radius:999px;white-space:nowrap}
.pill.failed{background:var(--failed-bg);color:var(--failed)}.pill.error{background:var(--error-bg);color:var(--error)}
.pill.known{background:var(--known-bg);color:var(--known)}.pill.skipped{background:var(--skipped-bg);color:var(--muted)}
.toolbar{position:sticky;top:0;z-index:5;display:flex;justify-content:space-between;align-items:center;gap:12px;flex-wrap:wrap;
  padding:12px 0;margin:8px 0 4px;background:color-mix(in srgb,var(--bg) 88%,transparent);backdrop-filter:blur(8px)}
.filters{display:flex;gap:6px;flex-wrap:wrap}
.chip{display:inline-flex;align-items:center;gap:6px;font:inherit;font-size:13px;font-weight:500;color:var(--text);
  background:var(--surface);border:1px solid var(--border);border-radius:999px;padding:5px 12px;cursor:pointer}
.chip span{color:var(--muted);font-variant-numeric:tabular-nums}
.chip:hover{border-color:var(--muted)}
.chip.on{background:var(--text);color:var(--bg);border-color:var(--text)}
.chip.on span{color:inherit;opacity:.7}
.tools{display:flex;gap:6px;align-items:center}
#q{font:inherit;font-size:13px;width:260px;padding:6px 12px;border:1px solid var(--border);border-radius:9px;background:var(--surface);color:var(--text);outline:none}
#q:focus{border-color:var(--accent);box-shadow:0 0 0 3px color-mix(in srgb,var(--accent) 20%,transparent)}
.ghost{font:inherit;font-size:12.5px;color:var(--muted);background:none;border:0;padding:6px 8px;border-radius:8px;cursor:pointer}
.ghost:hover{background:var(--surface-2);color:var(--text)}
.group{background:var(--surface);border:1px solid var(--border);border-radius:12px;margin-bottom:8px;box-shadow:var(--shadow);overflow:hidden}
.group-head{display:grid;grid-template-columns:14px minmax(0,1fr) auto 120px;align-items:center;gap:12px;padding:12px 16px;cursor:pointer;list-style:none}
.group-head::-webkit-details-marker{display:none}
.group-head:hover{background:var(--surface-2)}
.chev{width:7px;height:7px;border-right:2px solid var(--muted);border-bottom:2px solid var(--muted);transform:rotate(-45deg);transition:transform .15s}
.group[open] .chev{transform:rotate(45deg)}
.group-name{font-weight:600;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.group-stats{display:flex;gap:6px;align-items:center;justify-content:flex-end;flex-wrap:wrap}
.muted{color:var(--muted);font-size:12.5px}
.mini{height:6px}
.rows{border-top:1px solid var(--border)}
.row{border-bottom:1px solid var(--border)}
.row:last-child{border-bottom:0}
.row-head{display:grid;grid-template-columns:8px minmax(0,1fr) auto 64px;align-items:center;gap:12px;padding:8px 16px 8px 42px}
.row-head.has-body{cursor:pointer}
.row-head.has-body:hover{background:var(--surface-2)}
.row-body{display:none;padding:2px 16px 14px 62px}
.row.show .row-body{display:block}
.row.failed .row-body,.row.error .row-body{display:block}
.row.collapsed .row-body{display:none}
.msg{font-size:13px;padding:10px 12px;border-radius:8px;margin-bottom:8px;background:var(--skipped-bg);white-space:pre-wrap;word-break:break-word}
.row.failed .msg{background:var(--failed-bg)}.row.error .msg{background:var(--error-bg)}.row.known .msg{background:var(--known-bg)}
.trace{font-family:var(--mono);font-size:12px;line-height:1.55;margin:0;padding:12px 14px;background:var(--surface-2);border-radius:8px;
  max-height:340px;overflow:auto;white-space:pre}
.out summary{cursor:pointer;color:var(--muted);font-size:12.5px;margin:6px 0}
.row.flash{animation:flash 1.4s ease}
@keyframes flash{0%,40%{background:color-mix(in srgb,var(--accent) 14%,transparent)}100%{background:transparent}}
.empty{text-align:center;color:var(--muted);padding:40px 0}
[hidden]{display:none!important}
@media (max-width:720px){
  .summary{grid-template-columns:repeat(2,1fr)}.rate{grid-column:span 2}
  .group-head{grid-template-columns:14px 1fr}.group-stats,.mini{display:none}
  .attn a{grid-template-columns:auto 1fr}.attn-msg{display:none}
  .slow a{grid-template-columns:1fr 64px}.slow-bar{display:none}
  #q{width:100%}.tools{width:100%}
}
@media print{.toolbar{position:static}.group{break-inside:avoid}}
"""

DARK_VARS = (
    "--bg:#0b0d12;--surface:#13161d;--surface-2:#1a1e27;--border:#262b36;--text:#e6e8ec;--muted:#8a93a6;"
    "--accent:#8b83ff;--passed-bg:rgba(18,183,106,.14);--failed-bg:rgba(240,68,56,.15);--error-bg:rgba(247,144,9,.15);"
    "--known-bg:rgba(122,90,248,.18);--skipped-bg:rgba(152,162,179,.14);--shadow:none;color-scheme:dark;"
)
CSS = CSS.replace("{DARK}", "{" + DARK_VARS + "}")

# 테마 선택(auto/light/dark)을 그리기 전에 적용해 깜빡임을 막는다.
THEME_BOOT = r"""
try{const t=localStorage.getItem('junit-report-theme');if(t==='light'||t==='dark')document.documentElement.dataset.theme=t;}catch(e){}
"""

JS = r"""
(()=>{
const themeBtn=document.getElementById('theme');
const THEMES=['auto','light','dark'];
function showTheme(){const t=document.documentElement.dataset.theme||'auto';themeBtn.textContent='Theme: '+t[0].toUpperCase()+t.slice(1);}
themeBtn.addEventListener('click',()=>{
  const cur=document.documentElement.dataset.theme||'auto';
  const next=THEMES[(THEMES.indexOf(cur)+1)%THEMES.length];
  if(next==='auto') delete document.documentElement.dataset.theme; else document.documentElement.dataset.theme=next;
  try{ if(next==='auto') localStorage.removeItem('junit-report-theme'); else localStorage.setItem('junit-report-theme',next);}catch(e){}
  showTheme();
});
showTheme();
const rows=[...document.querySelectorAll('.row')];
const groups=[...document.querySelectorAll('.group')];
const chips=[...document.querySelectorAll('.chip')];
const q=document.getElementById('q');
const empty=document.getElementById('empty');
let filter='all';
function apply(){
  const term=q.value.trim().toLowerCase();
  let any=false;
  for(const g of groups){
    let n=0;
    for(const r of g.querySelectorAll('.row')){
      const ok=(filter==='all'||r.dataset.status===filter)&&(!term||r.dataset.q.includes(term));
      r.hidden=!ok; if(ok)n++;
    }
    g.hidden=n===0; if(n)any=true;
    if(term||filter!=='all'){ if(n) g.open=true; }
  }
  empty.hidden=any;
}
chips.forEach(c=>c.addEventListener('click',()=>{
  chips.forEach(x=>x.classList.toggle('on',x===c));filter=c.dataset.filter;
  if(filter==='all'&&!q.value) groups.forEach(g=>g.open=g.dataset.bad!=='0');
  apply();
}));
q.addEventListener('input',apply);
document.addEventListener('keydown',e=>{
  if(e.key==='/'&&document.activeElement!==q){e.preventDefault();q.focus();}
  else if(e.key==='Escape'&&document.activeElement===q){q.value='';apply();q.blur();}
});
document.getElementById('expand').onclick=()=>groups.forEach(g=>{if(!g.hidden)g.open=true});
document.getElementById('collapse').onclick=()=>groups.forEach(g=>g.open=false);
document.querySelectorAll('.row-head.has-body').forEach(h=>h.addEventListener('click',()=>{
  const r=h.parentElement;
  if(r.classList.contains('failed')||r.classList.contains('error')) r.classList.toggle('collapsed');
  else r.classList.toggle('show');
}));
document.querySelectorAll('[data-jump]').forEach(a=>a.addEventListener('click',e=>{
  e.preventDefault();
  const r=document.getElementById(a.dataset.jump); if(!r) return;
  if(r.hidden){chips[0].click();q.value='';apply();}
  r.closest('details').open=true;
  if(!r.classList.contains('failed')&&!r.classList.contains('error')) r.classList.add('show');
  r.scrollIntoView({block:'center',behavior:'smooth'});
  r.classList.remove('flash');void r.offsetWidth;r.classList.add('flash');
  history.replaceState(null,'','#'+r.id);
}));
})();
"""


def main():
    args = parse_args()
    files = expand(args.inputs)
    known = load_known(args.known_failures)
    cases, wall_time, started = collect(files, known)
    if not cases:
        print("No test cases found in: " + ", ".join(files), file=sys.stderr)
        return 1
    out_dir = os.path.dirname(os.path.abspath(args.output))
    os.makedirs(out_dir, exist_ok=True)
    with open(args.output, "w", encoding="utf-8", newline="\n") as f:
        f.write(render(cases, wall_time, started, args))
    print(f"Report: {os.path.abspath(args.output)} ({len(cases)} tests)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
