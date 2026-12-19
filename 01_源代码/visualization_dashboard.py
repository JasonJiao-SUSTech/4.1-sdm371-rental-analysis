#!/usr/bin/env python3
"""Apple HIG minimalist Flask visualization dashboard for Shenzhen rental analysis.

Serves Spark SQL summaries, Spark MLlib KMeans clustering & k-evaluation,
Spark MLlib supervised rent regression metrics, community valuation rankings,
reproducible charts (/charts/<filename>), and a live Rent Estimator API (/api/predict).
"""
import csv
import html
import json
from collections import defaultdict
from pathlib import Path

from flask import Flask, abort, jsonify, render_template_string, request, send_from_directory

BASE = Path(__file__).resolve().parent.parent
DATA_DIR = BASE / '02_数据'
CHART_DIR = BASE / '05_图表'

app = Flask(__name__)

DISTRICT_ORDER = [
    '南山区', '福田区', '罗湖区', '宝安区', '龙华区',
    '盐田区', '龙岗区', '光明区', '坪山区', '大鹏新区',
]
BUILDING_TYPES = ['高层', '多层', '低密度']

TEMPLATE = '''<!doctype html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>深圳租房租金空间分析 · Spark MLlib</title>
<style>
  :root {
    --bg: #F5F5F7;
    --header-bg: rgba(245, 245, 247, 0.78);
    --surface: #FFFFFF;
    --surface-2: #F2F2F7;
    --ink: #1D1D1F;
    --muted: #6E6E73;
    --hairline: rgba(0, 0, 0, 0.08);
    --track: rgba(118, 118, 128, 0.12);
    --accent: #0071E3;
    --accent-soft: rgba(0, 113, 227, 0.11);
    --ok: #248A3D;
    --ok-soft: rgba(36, 138, 61, 0.10);
    --warn: #B25000;
    --warn-soft: rgba(178, 80, 0, 0.10);
    --bad: #D70015;
    --bad-soft: rgba(215, 0, 21, 0.09);
    --shadow-card: 0 1px 2px rgba(0, 0, 0, 0.03), 0 8px 24px rgba(0, 0, 0, 0.035);
    --shadow-pill: 0 1px 3px rgba(0, 0, 0, 0.14), 0 0 0 0.5px rgba(0, 0, 0, 0.05);
    --ease: cubic-bezier(0.16, 1, 0.3, 1);
  }

  [data-theme="dark"] {
    --bg: #000000;
    --header-bg: rgba(0, 0, 0, 0.76);
    --surface: #1C1C1E;
    --surface-2: #2C2C2E;
    --ink: #F5F5F7;
    --muted: #98989D;
    --hairline: rgba(255, 255, 255, 0.10);
    --track: rgba(118, 118, 128, 0.24);
    --accent: #0A84FF;
    --accent-soft: rgba(10, 132, 255, 0.18);
    --ok: #30D158;
    --ok-soft: rgba(48, 209, 88, 0.16);
    --warn: #FF9F0A;
    --warn-soft: rgba(255, 159, 10, 0.16);
    --bad: #FF453A;
    --bad-soft: rgba(255, 69, 58, 0.16);
    --shadow-card: 0 1px 0 rgba(255, 255, 255, 0.04) inset;
    --shadow-pill: 0 1px 4px rgba(0, 0, 0, 0.40), 0 0 0 0.5px rgba(255, 255, 255, 0.08);
  }

  * { box-sizing: border-box; }
  html, body { margin: 0; padding: 0; }
  body {
    font-family: -apple-system, BlinkMacSystemFont, "SF Pro Text", "SF Pro Display",
                 "PingFang SC", "Noto Sans CJK SC", "Helvetica Neue", Arial, sans-serif;
    background: var(--bg);
    color: var(--ink);
    line-height: 1.5;
    font-size: 14px;
    -webkit-font-smoothing: antialiased;
    transition: background-color 240ms var(--ease), color 240ms var(--ease);
  }
  .num { font-variant-numeric: tabular-nums; }

  /* Sticky translucent top bar */
  .topbar {
    position: sticky;
    top: 0;
    z-index: 40;
    background: var(--header-bg);
    backdrop-filter: saturate(180%) blur(20px);
    -webkit-backdrop-filter: saturate(180%) blur(20px);
    border-bottom: 1px solid var(--hairline);
  }
  .topbar-inner {
    max-width: 1120px;
    margin: 0 auto;
    padding: 0 24px;
    height: 54px;
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 16px;
  }
  .brand {
    display: flex;
    align-items: baseline;
    gap: 10px;
    min-width: 0;
  }
  .brand-title {
    font-size: 15px;
    font-weight: 600;
    letter-spacing: -0.01em;
    color: var(--ink);
    white-space: nowrap;
  }
  .brand-meta {
    font-size: 12px;
    color: var(--muted);
    white-space: nowrap;
    overflow: hidden;
    text-overflow: ellipsis;
  }
  .theme-btn {
    border: 1px solid var(--hairline);
    background: var(--surface);
    color: var(--ink);
    height: 30px;
    padding: 0 12px;
    border-radius: 9999px;
    font-size: 12px;
    font-weight: 500;
    cursor: pointer;
    display: inline-flex;
    align-items: center;
    gap: 6px;
    white-space: nowrap;
    transition: background-color 180ms var(--ease), border-color 180ms var(--ease);
  }
  .theme-btn:hover { border-color: var(--accent); }

  /* Layout */
  .container {
    max-width: 1120px;
    margin: 0 auto;
    padding: 24px 24px 56px;
    display: flex;
    flex-direction: column;
    gap: 20px;
  }
  .card {
    background: var(--surface);
    border: 1px solid var(--hairline);
    border-radius: 18px;
    padding: 24px 26px;
    box-shadow: var(--shadow-card);
  }
  .card-head {
    display: flex;
    flex-wrap: wrap;
    align-items: baseline;
    justify-content: space-between;
    gap: 8px 16px;
    padding-bottom: 16px;
    border-bottom: 1px solid var(--hairline);
    margin-bottom: 20px;
  }
  .card-title {
    margin: 0;
    font-size: 17px;
    font-weight: 600;
    letter-spacing: -0.015em;
    color: var(--ink);
  }
  .card-sub {
    font-size: 12px;
    color: var(--muted);
    display: inline-flex;
    align-items: center;
    gap: 6px;
  }
  .grid-2 { display: grid; grid-template-columns: 1fr 1fr; gap: 20px; }
  .grid-2-uneven { display: grid; grid-template-columns: 1.02fr 1.25fr; gap: 20px; }
  .grid-3 { display: grid; grid-template-columns: repeat(3, 1fr); gap: 14px; }
  @media (max-width: 900px) {
    .grid-2, .grid-2-uneven, .grid-3, .estimator-grid { grid-template-columns: 1fr !important; }
    .est-left { border-right: 0 !important; padding-right: 0 !important; border-bottom: 1px solid var(--hairline); padding-bottom: 20px; }
    .brand-meta { display: none; }
    .container { padding: 16px 14px 44px; }
    .card { padding: 18px 16px; border-radius: 16px; }
  }

  /* Hero Rent Estimator (approved Apple HIG Inspector) */
  .estimator-grid {
    display: grid;
    grid-template-columns: 5fr 7fr;
    gap: 28px;
    align-items: stretch;
  }
  .est-left {
    padding-right: 28px;
    border-right: 1px solid var(--hairline);
    display: flex;
    flex-direction: column;
    gap: 18px;
    min-width: 0;
  }
  .field-label {
    display: flex;
    align-items: baseline;
    justify-content: space-between;
    font-size: 12px;
    color: var(--muted);
    margin-bottom: 7px;
  }
  .select-wrap { position: relative; }
  .apple-select {
    appearance: none;
    -webkit-appearance: none;
    width: 100%;
    height: 38px;
    padding: 0 34px 0 12px;
    border-radius: 10px;
    background: var(--surface-2);
    border: 1px solid var(--hairline);
    color: var(--ink);
    font-size: 13.5px;
    font-weight: 500;
    font-family: inherit;
    outline: none;
    cursor: pointer;
    transition: border-color 180ms var(--ease);
  }
  .apple-select:focus-visible { border-color: var(--accent); }
  .apple-select option, .apple-select optgroup {
    background: var(--surface);
    color: var(--ink);
  }
  .select-chevron {
    pointer-events: none;
    position: absolute;
    right: 11px;
    top: 50%;
    transform: translateY(-50%);
    width: 14px;
    height: 14px;
    color: var(--muted);
  }

  /* Apple Sliding Segmented Control */
  .seg-track {
    position: relative;
    display: grid;
    grid-template-columns: repeat(3, 1fr);
    padding: 3px;
    height: 34px;
    border-radius: 10px;
    background: var(--track);
    user-select: none;
  }
  .seg-track.compact {
    grid-template-columns: repeat(2, 1fr);
    height: 30px;
    border-radius: 8px;
    min-width: 196px;
  }
  .seg-pill {
    position: absolute;
    top: 3px;
    bottom: 3px;
    left: 3px;
    width: calc((100% - 6px) / var(--seg-count, 3));
    border-radius: 7.5px;
    background: var(--surface);
    box-shadow: var(--shadow-pill);
    transition: transform 260ms var(--ease);
    pointer-events: none;
    z-index: 0;
  }
  .seg-track.compact .seg-pill { border-radius: 6px; }
  .seg-btn {
    position: relative;
    z-index: 1;
    border: 0;
    background: transparent;
    color: var(--muted);
    font-size: 12.5px;
    font-weight: 500;
    font-family: inherit;
    cursor: pointer;
    padding: 0 8px;
    white-space: nowrap;
    transition: color 220ms var(--ease);
  }
  .seg-btn:hover:not(:disabled) { color: var(--ink); }
  .seg-btn[aria-pressed="true"] { color: var(--ink); font-weight: 600; }
  .seg-btn:disabled { opacity: 0.35; cursor: not-allowed; }

  /* Apple Hairline Slider */
  .apple-slider {
    -webkit-appearance: none;
    appearance: none;
    width: 100%;
    height: 4px;
    border-radius: 9999px;
    background: linear-gradient(
      to right,
      var(--accent) var(--pct, 36%),
      var(--track) var(--pct, 36%)
    );
    outline: none;
    cursor: pointer;
  }
  .apple-slider::-webkit-slider-thumb {
    -webkit-appearance: none;
    appearance: none;
    width: 18px;
    height: 18px;
    border-radius: 9999px;
    background: #FFFFFF;
    box-shadow: 0 1px 4px rgba(0, 0, 0, 0.30), 0 0 0 0.5px rgba(0, 0, 0, 0.08);
    cursor: grab;
    transition: transform 140ms var(--ease);
  }
  .apple-slider::-webkit-slider-thumb:active { cursor: grabbing; transform: scale(1.08); }
  .apple-slider::-moz-range-thumb {
    width: 18px;
    height: 18px;
    border: 0;
    border-radius: 9999px;
    background: #FFFFFF;
    box-shadow: 0 1px 4px rgba(0, 0, 0, 0.30), 0 0 0 0.5px rgba(0, 0, 0, 0.08);
    cursor: grab;
  }
  .slider-ends {
    display: flex;
    justify-content: space-between;
    font-size: 12px;
    color: var(--muted);
    margin-top: 6px;
  }

  /* Hero valuation right side */
  .est-right {
    display: flex;
    flex-direction: column;
    justify-content: space-between;
    gap: 20px;
    min-width: 0;
  }
  .hero-eyebrow { font-size: 12px; color: var(--muted); }
  .hero-figure {
    display: flex;
    align-items: baseline;
    gap: 8px;
    margin-top: 4px;
  }
  .hero-num {
    font-size: 46px;
    font-weight: 600;
    letter-spacing: -0.03em;
    line-height: 1.05;
    color: var(--ink);
  }
  .hero-unit { font-size: 15px; color: var(--muted); }
  .hero-sub {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    gap: 6px 10px;
    margin-top: 10px;
    font-size: 13px;
    color: var(--muted);
  }
  .status-dot {
    width: 7px;
    height: 7px;
    border-radius: 9999px;
    display: inline-block;
    flex-shrink: 0;
  }
  .verdict-inline {
    display: inline-flex;
    align-items: center;
    gap: 6px;
    font-weight: 500;
  }

  /* Apple Health-style Continuous Spectrum */
  .spectrum-head {
    display: flex;
    justify-content: space-between;
    font-size: 12px;
    color: var(--muted);
    margin-bottom: 8px;
  }
  .spectrum-track-wrap {
    position: relative;
    height: 26px;
    display: flex;
    align-items: center;
  }
  .spectrum-base {
    width: 100%;
    height: 6px;
    border-radius: 9999px;
    background: var(--track);
  }
  .spectrum-band {
    position: absolute;
    height: 6px;
    border-radius: 9999px;
    background: var(--accent-soft);
    transition: left 260ms var(--ease), width 260ms var(--ease);
  }
  .spectrum-tick {
    position: absolute;
    width: 2px;
    height: 15px;
    border-radius: 9999px;
    background: var(--accent);
    transform: translateX(-50%);
    transition: left 260ms var(--ease);
  }
  .spectrum-dot {
    position: absolute;
    width: 12px;
    height: 12px;
    border-radius: 9999px;
    transform: translateX(-50%);
    box-shadow: 0 0 0 2.5px var(--surface), 0 1px 4px rgba(0, 0, 0, 0.28);
    transition: left 180ms var(--ease), background-color 180ms var(--ease);
  }
  .spectrum-caps {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 10px;
    margin-top: 4px;
    font-size: 12px;
    color: var(--muted);
  }
  .spectrum-cap-edge {
    max-width: 39%;
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
  }
  .spectrum-cap-mid {
    color: var(--accent);
    font-weight: 500;
    white-space: nowrap;
  }

  .ref-strip {
    display: grid;
    grid-template-columns: repeat(3, 1fr);
    gap: 16px;
    padding-top: 14px;
    border-top: 1px solid var(--hairline);
    font-size: 12px;
  }
  .ref-label { color: var(--muted); }
  .ref-val { font-size: 13.5px; font-weight: 600; color: var(--ink); margin-top: 2px; }
  .est-footnote {
    margin: 16px 0 0;
    padding-top: 12px;
    border-top: 1px solid var(--hairline);
    font-size: 12px;
    color: var(--muted);
  }

  /* Slim Apple horizontal bars */
  .bar-row { margin: 10px 0; }
  .bar-meta {
    display: flex;
    justify-content: space-between;
    align-items: baseline;
    font-size: 12.5px;
    margin-bottom: 4px;
  }
  .bar-name { font-weight: 500; color: var(--ink); }
  .bar-stat { color: var(--muted); font-size: 12px; }
  .bar-stat strong { color: var(--ink); font-weight: 600; }
  .bar-rail {
    height: 7px;
    border-radius: 9999px;
    background: var(--track);
    overflow: hidden;
  }
  .bar-fill {
    height: 100%;
    border-radius: 9999px;
    background: var(--accent);
  }

  /* Clean tables */
  table { border-collapse: collapse; width: 100%; font-size: 12.5px; }
  th, td {
    padding: 9px 10px;
    border-bottom: 1px solid var(--hairline);
    text-align: right;
    white-space: nowrap;
  }
  th {
    font-size: 12px;
    font-weight: 500;
    color: var(--muted);
    background: transparent;
  }
  td { color: var(--ink); }
  th.left, td.left { text-align: left; }
  tbody tr:last-child td { border-bottom: 0; }
  tbody tr.row-best { background: var(--accent-soft); }
  tbody tr.row-best td:first-child { border-radius: 8px 0 0 8px; font-weight: 600; }
  tbody tr.row-best td:last-child { border-radius: 0 8px 8px 0; }
  .table-wrap { overflow-x: auto; }
  .table-scroll {
    max-height: 360px;
    overflow-y: auto;
    border-top: 1px solid var(--hairline);
    border-bottom: 1px solid var(--hairline);
  }
  .table-scroll thead th {
    position: sticky;
    top: 0;
    background: var(--surface);
    z-index: 2;
  }

  /* Subtle Bento tier cards */
  .tier-card {
    background: var(--surface-2);
    border: 1px solid var(--hairline);
    border-radius: 14px;
    padding: 14px 16px;
  }
  .tier-top {
    display: flex;
    align-items: center;
    gap: 7px;
    font-size: 12.5px;
    font-weight: 600;
    color: var(--ink);
  }
  .tier-count {
    font-size: 24px;
    font-weight: 600;
    letter-spacing: -0.02em;
    margin: 4px 0 3px;
    color: var(--ink);
  }
  .tier-desc { font-size: 12px; color: var(--muted); line-height: 1.45; }

  .pill {
    display: inline-flex;
    align-items: center;
    gap: 5px;
    padding: 2px 8px;
    border-radius: 9999px;
    font-size: 12px;
    font-weight: 500;
  }
  .pill-ok { color: var(--ok); background: var(--ok-soft); }
  .pill-warn { color: var(--warn); background: var(--warn-soft); }
  .pill-bad { color: var(--bad); background: var(--bad-soft); }
  .pill-accent { color: var(--accent); background: var(--accent-soft); }
  .pill-muted { color: var(--muted); background: var(--surface-2); }

  .filters {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    gap: 10px;
    margin: 16px 0 12px;
    font-size: 12.5px;
    color: var(--muted);
  }
  .filter-select {
    height: 32px;
    padding: 0 10px;
    border-radius: 8px;
    border: 1px solid var(--hairline);
    background: var(--surface-2);
    color: var(--ink);
    font-size: 12.5px;
    font-family: inherit;
    outline: none;
  }

  .chart-box {
    background: #FFFFFF;
    border: 1px solid var(--hairline);
    border-radius: 14px;
    padding: 12px;
  }
  .chart-img { width: 100%; height: auto; display: block; border-radius: 8px; }
  .chart-cap {
    font-size: 12px;
    color: var(--muted);
    margin-top: 8px;
    text-align: center;
  }
  .charts-grid { display: grid; grid-template-columns: 1fr 1fr; gap: 16px; }
  .charts-grid .wide { grid-column: 1 / -1; }
  @media (max-width: 900px) { .charts-grid { grid-template-columns: 1fr; } }

  .note { font-size: 12px; color: var(--muted); margin: 12px 0 0; line-height: 1.55; }
  .subhead { font-size: 13.5px; font-weight: 600; color: var(--ink); margin: 18px 0 8px; }
  .subhead:first-child { margin-top: 0; }
  .val-pos { color: var(--bad); font-weight: 500; }
  .val-neg { color: var(--ok); font-weight: 500; }

  details.clean-details > summary {
    cursor: pointer;
    list-style: none;
    display: flex;
    align-items: center;
    justify-content: space-between;
    font-size: 16px;
    font-weight: 600;
    color: var(--ink);
    user-select: none;
  }
  details.clean-details > summary::-webkit-details-marker { display: none; }
  details.clean-details[open] > summary {
    padding-bottom: 14px;
    border-bottom: 1px solid var(--hairline);
    margin-bottom: 16px;
  }
  .summary-hint { font-size: 12px; font-weight: 400; color: var(--muted); }
  .hidden { display: none !important; }
</style>
</head>
<body>
  <header class="topbar">
    <div class="topbar-inner">
      <div class="brand">
        <span class="brand-title">深圳租房租金空间分析</span>
        <span class="brand-meta">Kafka → HDFS → Spark SQL · KMeans · 监督回归</span>
      </div>
      <button id="themeToggle" class="theme-btn" type="button" aria-label="切换深浅色主题">
        <svg id="themeIconMoon" width="13" height="13" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">
          <path d="M21 12.79A9 9 0 1 1 11.21 3a7 7 0 0 0 9.79 9.79z"/>
        </svg>
        <svg id="themeIconSun" width="13" height="13" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true" class="hidden">
          <circle cx="12" cy="12" r="4.5"/><path d="M12 2.5v2M12 19.5v2M4.93 4.93l1.41 1.41M17.66 17.66l1.41 1.41M2.5 12h2M19.5 12h2M4.93 19.07l1.41-1.41M17.66 6.34l1.41-1.41"/>
        </svg>
        <span id="themeLabel">深色</span>
      </button>
    </div>
  </header>

  <main class="container">
    {% if has_estimator %}
    <!-- Hero Module: Apple HIG Rent Estimator -->
    <section class="card" id="estimator">
      <div class="card-head">
        <h1 class="card-title">深圳租金智能估价器</h1>
        <div class="card-sub">
          <span id="tierDot" class="status-dot"></span>
          <span id="tierText" style="color:var(--ink);font-weight:500;">—</span>
          <span id="modelMeta" class="num">· Spark MLlib</span>
        </div>
      </div>

      <div class="estimator-grid">
        <!-- Left: Controls -->
        <div class="est-left">
          <div>
            <div class="field-label">
              <label for="streetSelect">地段（行政区 · 街道）</label>
              <span class="num">{{ street_options_count }} 个街道</span>
            </div>
            <div class="select-wrap">
              <select id="streetSelect" class="apple-select">
                {% for dist, sts in grouped_streets %}
                <optgroup label="{{ dist }}">
                  {% for st in sts %}
                  <option value="{{ dist }}|||{{ st }}"{% if dist == default_district and st == default_street %} selected{% endif %}>{{ dist }} · {{ st }}</option>
                  {% endfor %}
                </optgroup>
                {% endfor %}
              </select>
              <svg class="select-chevron" viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="1.6" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">
                <path d="M4.5 6.5L8 10l3.5-3.5" />
              </svg>
            </div>
          </div>

          <div>
            <div class="field-label"><span>物业类型</span></div>
            <div class="seg-track" style="--seg-count:3;" role="group" aria-label="物业类型">
              <div id="typePill" class="seg-pill"></div>
              <button type="button" class="seg-btn type-btn" data-type="高层" aria-pressed="true">高层</button>
              <button type="button" class="seg-btn type-btn" data-type="多层" aria-pressed="false">多层</button>
              <button type="button" class="seg-btn type-btn" data-type="低密度" aria-pressed="false">低密度</button>
            </div>
          </div>

          <div>
            <div class="field-label"><span>估算面积</span></div>
            <div class="seg-track" style="--seg-count:3;" role="group" aria-label="估算面积">
              <div id="areaPill" class="seg-pill"></div>
              <button type="button" class="seg-btn area-btn" data-area="45" aria-pressed="false">45㎡</button>
              <button type="button" class="seg-btn area-btn" data-area="60" aria-pressed="true">60㎡</button>
              <button type="button" class="seg-btn area-btn" data-area="90" aria-pressed="false">90㎡</button>
            </div>
          </div>

          <div>
            <div class="field-label">
              <label for="quoteSlider">对比房源报价</label>
              <span id="quoteReadout" class="num" style="color:var(--ink);font-weight:600;">— 元/㎡·月</span>
            </div>
            <input id="quoteSlider" class="apple-slider" type="range" min="25" max="250" step="1" value="109">
            <div class="slider-ends num">
              <span>25</span>
              <span>250 元/㎡</span>
            </div>
          </div>
        </div>

        <!-- Right: Hero Valuation & Apple Health-style Spectrum -->
        <div class="est-right">
          <div>
            <div class="hero-eyebrow">模型预测合理租金</div>
            <div class="hero-figure">
              <span id="outPred" class="hero-num num">—</span>
              <span class="hero-unit">元/㎡·月</span>
            </div>
            <div class="hero-sub">
              <span id="outMonthly" class="num" style="color:var(--ink);font-weight:500;">—</span>
              <span aria-hidden="true">·</span>
              <span class="verdict-inline">
                <span id="verdictDot" class="status-dot"></span>
                <span id="verdictText">—</span>
              </span>
            </div>
          </div>

          <div>
            <div class="spectrum-head">
              <span>街道同类型实测分布与报价位置</span>
              <span id="maeBandLabel" class="num">测试误差带 ±—</span>
            </div>
            <div class="spectrum-track-wrap" aria-label="租金分布标尺">
              <div class="spectrum-base"></div>
              <div id="fairBand" class="spectrum-band"></div>
              <div id="predTick" class="spectrum-tick"></div>
              <div id="quoteDot" class="spectrum-dot"></div>
            </div>
            <div class="spectrum-caps num">
              <span id="lowCap" class="spectrum-cap-edge">—</span>
              <span id="midCap" class="spectrum-cap-mid">估值 —</span>
              <span id="highCap" class="spectrum-cap-edge" style="text-align:right;">—</span>
            </div>
          </div>

          <div class="ref-strip">
            <div>
              <div class="ref-label">周边城中村单间均价</div>
              <div id="outVillage" class="ref-val num">—</div>
            </div>
            <div>
              <div class="ref-label">报价偏差</div>
              <div id="outDiff" class="ref-val num">—</div>
            </div>
            <div>
              <div class="ref-label">同街道该类型样本</div>
              <div id="outSamples" class="ref-val num">—</div>
            </div>
          </div>
        </div>
      </div>

      <p class="est-footnote">输入行政区、街道与物业类型即可实时调用 <code style="font-family:ui-monospace,SFMono-Regular,monospace;">/api/predict</code> 返回 Spark MLlib 回归估值；拖动报价滑块可即时判断性价比或溢价程度。</p>
    </section>
    {% endif %}

    {% if reg_eval %}
    <!-- Spark MLlib Supervised Regression Evaluation & Top 10 Valuation -->
    <div class="grid-2-uneven">
      <section class="card">
        <div class="card-head">
          <h2 class="card-title">监督回归模型对比</h2>
          <span class="card-sub num">80/20 切分 · seed=42</span>
        </div>
        <div class="table-wrap">
          <table>
            <thead>
              <tr>
                <th class="left">模型</th>
                <th>Train/Test</th>
                <th>RMSE</th>
                <th>MAE</th>
                <th>R²</th>
              </tr>
            </thead>
            <tbody>
              {% for r in reg_eval %}
              <tr class="{% if r.is_best|lower == 'true' %}row-best{% endif %}">
                <td class="left">
                  {{ r.model_name }}
                  {% if r.is_best|lower == 'true' %}<span class="pill pill-accent" style="margin-left:6px;">最优</span>{% endif %}
                </td>
                <td class="num">{{ r.train_n }}/{{ r.test_n }}</td>
                <td class="num">{{ '%.2f'|format(r.rmse|float) }}</td>
                <td class="num">{{ '%.2f'|format(r.mae|float) }}</td>
                <td class="num">{{ '%.4f'|format(r.r2|float) }}</td>
              </tr>
              {% endfor %}
            </tbody>
          </table>
        </div>
        <p class="note">输入特征：行政区、街道、物业类型、KMeans 街道梯队（无监督结果作为监督特征）与周边城中村单间均价；零目标泄漏。</p>
        <div style="margin-top:20px;padding-top:16px;border-top:1px solid var(--hairline);">
          <div class="field-label" style="margin-bottom:10px;"><span>全量小区估值分布（±10% 阈值）</span><span class="num">n={{ val_total }}</span></div>
          <div class="grid-3" style="gap:10px;">
            <div class="tier-card" style="padding:11px 12px;">
              <div class="tier-top"><span class="status-dot" style="background:var(--ok);"></span><span>高性价比</span></div>
              <div class="tier-count num" style="font-size:20px;">{{ val_counts.bargain }}</div>
              <div class="tier-desc num">{{ '%.1f'|format(val_counts.bargain * 100.0 / val_total if val_total else 0) }}%</div>
            </div>
            <div class="tier-card" style="padding:11px 12px;">
              <div class="tier-top"><span class="status-dot" style="background:var(--accent);"></span><span>合理区间</span></div>
              <div class="tier-count num" style="font-size:20px;">{{ val_counts.fair }}</div>
              <div class="tier-desc num">{{ '%.1f'|format(val_counts.fair * 100.0 / val_total if val_total else 0) }}%</div>
            </div>
            <div class="tier-card" style="padding:11px 12px;">
              <div class="tier-top"><span class="status-dot" style="background:var(--bad);"></span><span>溢价偏高</span></div>
              <div class="tier-count num" style="font-size:20px;">{{ val_counts.premium }}</div>
              <div class="tier-desc num">{{ '%.1f'|format(val_counts.premium * 100.0 / val_total if val_total else 0) }}%</div>
            </div>
          </div>
          <div class="note" style="margin-top:14px;">输出口径：用测试集选出最优模型后，在全量 {{ val_total }} 条样本上重训以覆盖全部 74 个街道，为线上 <code style="font-family:ui-monospace,SFMono-Regular,monospace;">/api/predict</code> 与残差榜单提供统一估值。</div>
        </div>
      </section>

      <section class="card">
        <div class="card-head" style="align-items:center;">
          <h2 class="card-title">小区估值榜单</h2>
          <div class="seg-track compact" style="--seg-count:2;" role="group" aria-label="榜单切换">
            <div id="rankPill" class="seg-pill"></div>
            <button type="button" class="seg-btn rank-btn" data-rank="bargain" aria-pressed="true">高性价比 Top 10</button>
            <button type="button" class="seg-btn rank-btn" data-rank="premium" aria-pressed="false">高溢价 Top 10</button>
          </div>
        </div>
        <div class="table-wrap">
          <table id="bargainTable">
            <thead>
              <tr>
                <th class="left">小区名称</th>
                <th class="left">地段 · 类型</th>
                <th>实际</th>
                <th>预测</th>
                <th>偏差</th>
              </tr>
            </thead>
            <tbody>
              {% for r in top_bargain %}
              <tr>
                <td class="left" title="{{ r.name }}">{{ r.name[:12] }}{% if r.name|length > 12 %}…{% endif %}</td>
                <td class="left" style="color:var(--muted);">{{ r.district }}·{{ r.street|replace('街道','') }}·{{ r.building_type }}</td>
                <td class="num">{{ '%.1f'|format(r.actual_rent|float) }}</td>
                <td class="num">{{ '%.1f'|format(r.pred_rent|float) }}</td>
                <td class="num val-neg">{{ '%+.1f'|format(r.diff_pct|float) }}%</td>
              </tr>
              {% endfor %}
            </tbody>
          </table>
          <table id="premiumTable" class="hidden">
            <thead>
              <tr>
                <th class="left">小区名称</th>
                <th class="left">地段 · 类型</th>
                <th>实际</th>
                <th>预测</th>
                <th>偏差</th>
              </tr>
            </thead>
            <tbody>
              {% for r in top_premium %}
              <tr>
                <td class="left" title="{{ r.name }}">{{ r.name[:12] }}{% if r.name|length > 12 %}…{% endif %}</td>
                <td class="left" style="color:var(--muted);">{{ r.district }}·{{ r.street|replace('街道','') }}·{{ r.building_type }}</td>
                <td class="num">{{ '%.1f'|format(r.actual_rent|float) }}</td>
                <td class="num">{{ '%.1f'|format(r.pred_rent|float) }}</td>
                <td class="num val-pos">{{ '%+.1f'|format(r.diff_pct|float) }}%</td>
              </tr>
              {% endfor %}
            </tbody>
          </table>
        </div>
        <p class="note">基于全量 {{ val_total }} 条小区房型样本残差排序，单位：元/㎡·月。</p>
      </section>
    </div>
    {% endif %}

    <!-- District Spatial Comparison -->
    <div class="grid-2">
      <section class="card">
        <div class="card-head">
          <h2 class="card-title">城中村 · 单间平均租金</h2>
          <span class="card-sub">元/月</span>
        </div>
        {{ vbars|safe }}
        <p class="note">2022 年度官方参考价；福田最高、坪山最低。</p>
      </section>
      <section class="card">
        <div class="card-head">
          <h2 class="card-title">小区 · 高层平均租金</h2>
          <span class="card-sub">元/㎡·月</span>
        </div>
        {{ cbars|safe }}
        <p class="note">已排除 0 值；南山最高、大鹏最低。</p>
      </section>
    </div>

    {% if district_kmeans %}
    <!-- KMeans Clustering & k Evaluation -->
    <section class="card">
      <div class="card-head">
        <h2 class="card-title">Spark MLlib KMeans 行政区聚类</h2>
        <span class="card-sub">4 项去共线特征 · StandardScaler · k=3</span>
      </div>
      <div class="grid-3" style="margin-bottom:18px;">
        {% for t in district_tiers %}
        <div class="tier-card">
          <div class="tier-top">
            <span class="status-dot" style="background:var({{ t.dot_var }});"></span>
            <span>{{ t.label }}</span>
          </div>
          <div class="tier-count num">{{ t.count }} <span style="font-size:13px;font-weight:400;color:var(--muted);">个行政区</span></div>
          <div class="tier-desc">{{ t.members }}</div>
        </div>
        {% endfor %}
      </div>
      <div class="table-wrap">{{ dkm_table|safe }}</div>
    </section>
    {% endif %}

    {% if k_eval %}
    <div class="grid-2">
      <section class="card">
        <div class="card-head">
          <h2 class="card-title">k 选择评估 · 行政区级</h2>
          <span class="card-sub num">n=10 · 4 项特征</span>
        </div>
        <div class="table-wrap">{{ eval_district_table|safe }}</div>
      </section>
      <section class="card">
        <div class="card-head">
          <h2 class="card-title">k 选择评估 · 街道级</h2>
          <span class="card-sub num">n={{ street_n }} · 2 项特征</span>
        </div>
        <div class="table-wrap">{{ eval_street_table|safe }}</div>
      </section>
    </div>
    {% endif %}

    {% if street_kmeans %}
    <section class="card">
      <div class="card-head">
        <h2 class="card-title">街道级 KMeans 聚类复核</h2>
        <span class="card-sub num">n={{ street_n }} 个共有街道</span>
      </div>
      <div class="grid-3">
        {% for t in street_tiers %}
        <div class="tier-card">
          <div class="tier-top">
            <span class="status-dot" style="background:var({{ t.dot_var }});"></span>
            <span>{{ t.label }}</span>
          </div>
          <div class="tier-count num">{{ t.count }} <span style="font-size:13px;font-weight:400;color:var(--muted);">个街道</span></div>
          <div class="tier-desc">{{ t.members }}</div>
        </div>
        {% endfor %}
      </div>
      <div class="filters">
        <label>行政区
          <select id="filter-district" class="filter-select" onchange="filterStreets()">
            <option value="">全部</option>
            {% for d in street_districts %}<option value="{{ d }}">{{ d }}</option>{% endfor %}
          </select>
        </label>
        <label>档位
          <select id="filter-tier" class="filter-select" onchange="filterStreets()">
            <option value="">全部</option>
            <option value="高租金街道">高租金街道</option>
            <option value="中租金街道">中租金街道</option>
            <option value="低租金街道">低租金街道</option>
          </select>
        </label>
        <span id="street-visible-count" class="num" style="margin-left:auto;">共 {{ street_kmeans|length }} 条街道</span>
      </div>
      <div class="table-scroll">
        <table id="street-table">
          <thead>
            <tr>
              <th class="left">行政区</th>
              <th class="left">街道</th>
              <th class="left">聚类档位</th>
              <th>城中村样本</th>
              <th>小区样本</th>
              <th>单间(元/月)</th>
              <th>高层(元/㎡·月)</th>
            </tr>
          </thead>
          <tbody>
            {% for r in street_kmeans %}
            <tr data-district="{{ r.district }}" data-tier="{{ r.cluster_label }}">
              <td class="left">{{ r.district }}</td>
              <td class="left">{{ r.street }}</td>
              <td class="left">{{ tier_badge(r.cluster_label)|safe }}</td>
              <td class="num">{{ r.village_samples }}</td>
              <td class="num">{{ r.community_samples }}</td>
              <td class="num">{{ r.studio_avg }}</td>
              <td class="num">{{ r.highrise_avg }}</td>
            </tr>
            {% endfor %}
          </tbody>
        </table>
      </div>
    </section>
    {% endif %}

    {% if chart_files %}
    <section class="card">
      <div class="card-head">
        <h2 class="card-title">分析与算法图表</h2>
        <span class="card-sub">plot_spark_results.py 自动生成</span>
      </div>
      <div class="charts-grid">
        {% for ch in chart_files %}
        <figure class="chart-box{% if ch.wide %} wide{% endif %}" style="margin:0;">
          <img class="chart-img" src="/charts/{{ ch.filename }}" alt="{{ ch.caption }}">
          <figcaption class="chart-cap">{{ ch.caption }}</figcaption>
        </figure>
        {% endfor %}
      </div>
    </section>
    {% endif %}

    <section class="card">
      <details class="clean-details">
        <summary>
          <span>Spark SQL 分组汇总明细</span>
          <span class="summary-hint">点击展开 / 收起</span>
        </summary>
        <div class="subhead">城中村（元/月）</div>
        <div class="table-wrap">{{ vt|safe }}</div>
        <div class="subhead">小区（元/㎡·月，0 值已排除）</div>
        <div class="table-wrap">{{ ct|safe }}</div>
      </details>
    </section>
  </main>

<script>
const GRID_AVAIL = {{ grid_avail_json|safe }};
const TYPES = ['高层', '多层', '低密度'];
const AREAS = [45, 60, 90];
const SLIDER_MIN = 25;
const SLIDER_MAX = 250;

// Theme toggle (persisted)
(function initTheme() {
  const saved = localStorage.getItem('sz_rent_theme');
  const root = document.documentElement;
  const label = document.getElementById('themeLabel');
  const moon = document.getElementById('themeIconMoon');
  const sun = document.getElementById('themeIconSun');
  function apply(theme) {
    if (theme === 'dark') {
      root.setAttribute('data-theme', 'dark');
      if (label) label.textContent = '浅色';
      if (moon) moon.classList.add('hidden');
      if (sun) sun.classList.remove('hidden');
    } else {
      root.removeAttribute('data-theme');
      if (label) label.textContent = '深色';
      if (moon) moon.classList.remove('hidden');
      if (sun) sun.classList.add('hidden');
    }
  }
  apply(saved === 'dark' ? 'dark' : 'light');
  document.getElementById('themeToggle').addEventListener('click', () => {
    const next = root.getAttribute('data-theme') === 'dark' ? 'light' : 'dark';
    localStorage.setItem('sz_rent_theme', next);
    apply(next);
  });
})();

// Street filter in KMeans table
function filterStreets() {
  const d = document.getElementById('filter-district').value;
  const t = document.getElementById('filter-tier').value;
  const rows = document.querySelectorAll('#street-table tbody tr');
  let shown = 0;
  rows.forEach((row) => {
    const okD = !d || row.getAttribute('data-district') === d;
    const okT = !t || row.getAttribute('data-tier') === t;
    row.style.display = (okD && okT) ? '' : 'none';
    if (okD && okT) shown++;
  });
  document.getElementById('street-visible-count').textContent = '显示 ' + shown + ' 条街道';
}

// Valuation Top 10 segmented switch
(function initRankToggle() {
  const pill = document.getElementById('rankPill');
  const btns = Array.from(document.querySelectorAll('.rank-btn'));
  const tBargain = document.getElementById('bargainTable');
  const tPremium = document.getElementById('premiumTable');
  if (!pill || !btns.length) return;
  btns.forEach((btn, idx) => {
    btn.addEventListener('click', () => {
      pill.style.transform = `translateX(${idx * 100}%)`;
      btns.forEach((b) => b.setAttribute('aria-pressed', String(b === btn)));
      if (btn.dataset.rank === 'bargain') {
        tBargain.classList.remove('hidden');
        tPremium.classList.add('hidden');
      } else {
        tBargain.classList.add('hidden');
        tPremium.classList.remove('hidden');
      }
    });
  });
})();

// Live Apple HIG Rent Estimator backed by /api/predict
(function initEstimator() {
  const streetSelect = document.getElementById('streetSelect');
  if (!streetSelect) return;

  const typePill = document.getElementById('typePill');
  const typeBtns = Array.from(document.querySelectorAll('.type-btn'));
  const areaPill = document.getElementById('areaPill');
  const areaBtns = Array.from(document.querySelectorAll('.area-btn'));
  const quoteSlider = document.getElementById('quoteSlider');

  let state = {
    district: {{ default_district|tojson }},
    street: {{ default_street|tojson }},
    building_type: '高层',
    area: 60,
    quote: null,
  };
  let inflight = 0;

  function tierDotVar(tier) {
    if (tier === '高租金街道' || tier === '核心租金区') return '--bad';
    if (tier === '中租金街道' || tier === '中间租金区') return '--warn';
    return '--ok';
  }

  function clampPct(v, min, max) {
    if (max <= min) return 50;
    return Math.max(2, Math.min(98, ((v - min) / (max - min)) * 100));
  }

  function syncTypeButtons() {
    const key = `${state.district}|||${state.street}`;
    const avail = GRID_AVAIL[key] || [];
    if (avail.length && !avail.includes(state.building_type)) {
      state.building_type = avail.includes('高层') ? '高层' : avail[0];
    }
    const idx = Math.max(0, TYPES.indexOf(state.building_type));
    typePill.style.transform = `translateX(${idx * 100}%)`;
    typeBtns.forEach((btn) => {
      const t = btn.dataset.type;
      const ok = !avail.length || avail.includes(t);
      btn.disabled = !ok;
      btn.setAttribute('aria-pressed', String(t === state.building_type));
      btn.title = ok ? t : `${state.street}暂无${t}样本`;
    });
  }

  function syncAreaButtons() {
    const idx = Math.max(0, AREAS.indexOf(state.area));
    areaPill.style.transform = `translateX(${idx * 100}%)`;
    areaBtns.forEach((btn) => {
      btn.setAttribute('aria-pressed', String(Number(btn.dataset.area) === state.area));
    });
  }

  function applySliderFill(val) {
    const clamped = Math.max(SLIDER_MIN, Math.min(SLIDER_MAX, val));
    const pct = ((clamped - SLIDER_MIN) / (SLIDER_MAX - SLIDER_MIN)) * 100;
    quoteSlider.value = clamped;
    quoteSlider.style.setProperty('--pct', `${pct}%`);
    document.getElementById('quoteReadout').textContent = `${Math.round(clamped)} 元/㎡·月`;
  }

  function renderPrediction(data) {
    const pred = Number(data.pred_rent);
    const mae = Number(data.test_mae);
    const quote = Number(data.quote);
    const diff = Number(data.diff);
    const diffPct = Number(data.diff_pct);

    document.getElementById('tierDot').style.backgroundColor = `var(${tierDotVar(data.street_tier)})`;
    document.getElementById('tierText').textContent = data.street_tier;
    document.getElementById('modelMeta').textContent = `· ${data.best_model} · R²=${Number(data.test_r2).toFixed(3)}`;

    document.getElementById('outPred').textContent = pred.toFixed(1);
    document.getElementById('outMonthly').textContent = `${data.area}㎡ 预计月租 ¥${Math.round(data.monthly_rent).toLocaleString('zh-CN')}`;
    document.getElementById('maeBandLabel').textContent = `测试误差带 ±${mae.toFixed(1)}`;

    let colorVar = '--accent';
    if (data.status === 'bargain') colorVar = '--ok';
    else if (data.status === 'premium') colorVar = '--bad';
    document.getElementById('verdictDot').style.backgroundColor = `var(${colorVar})`;
    const vText = document.getElementById('verdictText');
    vText.textContent = data.verdict;
    vText.style.color = data.status === 'fair' ? 'var(--muted)' : `var(${colorVar})`;

    const rangeMin = Math.min(Number(data.min_rent), pred - Math.max(15, mae));
    const rangeMax = Math.max(Number(data.max_rent), pred + Math.max(15, mae));
    const bandL = Math.max(0, Math.min(100, (((pred - mae) - rangeMin) / (rangeMax - rangeMin)) * 100));
    const bandR = Math.max(0, Math.min(100, (((pred + mae) - rangeMin) / (rangeMax - rangeMin)) * 100));
    const fairBand = document.getElementById('fairBand');
    fairBand.style.left = `${bandL}%`;
    fairBand.style.width = `${Math.max(2, bandR - bandL)}%`;
    document.getElementById('predTick').style.left = `${clampPct(pred, rangeMin, rangeMax)}%`;
    const quoteDot = document.getElementById('quoteDot');
    quoteDot.style.left = `${clampPct(quote, rangeMin, rangeMax)}%`;
    quoteDot.style.backgroundColor = `var(${colorVar})`;

    const lowCap = document.getElementById('lowCap');
    const highCap = document.getElementById('highCap');
    lowCap.textContent = `${data.min_name} ${Number(data.min_rent).toFixed(0)}`;
    lowCap.title = `实测最低：${data.min_name} ${data.min_rent} 元/㎡`;
    document.getElementById('midCap').textContent = `估值 ${pred.toFixed(1)}`;
    highCap.textContent = `${data.max_name} ${Number(data.max_rent).toFixed(0)} 元/㎡`;
    highCap.title = `实测最高：${data.max_name} ${data.max_rent} 元/㎡`;

    document.getElementById('outVillage').textContent = `¥${Math.round(Number(data.village_studio_avg)).toLocaleString('zh-CN')} / 月`;
    const sign = diff > 0 ? '+' : '';
    document.getElementById('outDiff').textContent = `${sign}${diff.toFixed(1)} 元/㎡ (${sign}${diffPct.toFixed(1)}%)`;
    document.getElementById('outSamples').textContent = `${data.sample_count} 个小区`;
    applySliderFill(quote);
  }

  async function fetchPrediction(resetQuote) {
    const reqId = ++inflight;
    const params = new URLSearchParams({
      district: state.district,
      street: state.street,
      building_type: state.building_type,
      area: String(state.area),
    });
    if (!resetQuote && state.quote !== null) {
      params.set('quote', String(state.quote));
    }
    try {
      const resp = await fetch(`/api/predict?${params.toString()}`);
      if (!resp.ok) return;
      const data = await resp.json();
      if (reqId !== inflight) return;
      state.quote = Math.round(Number(data.quote));
      renderPrediction(data);
    } catch (_) {
      // Keep current display on transient network error
    }
  }

  streetSelect.addEventListener('change', (e) => {
    const parts = e.target.value.split('|||');
    state.district = parts[0];
    state.street = parts[1];
    syncTypeButtons();
    fetchPrediction(true);
  });

  typeBtns.forEach((btn) => {
    btn.addEventListener('click', () => {
      if (btn.disabled) return;
      state.building_type = btn.dataset.type;
      syncTypeButtons();
      fetchPrediction(true);
    });
  });

  areaBtns.forEach((btn) => {
    btn.addEventListener('click', () => {
      state.area = Number(btn.dataset.area);
      syncAreaButtons();
      fetchPrediction(false);
    });
  });

  quoteSlider.addEventListener('input', (e) => {
    state.quote = Number(e.target.value);
    applySliderFill(state.quote);
    fetchPrediction(false);
  });

  syncTypeButtons();
  syncAreaButtons();
  fetchPrediction(true);
})();
</script>
</body>
</html>'''


def load_csv(name):
    path = DATA_DIR / name
    if not path.exists():
        return []
    with path.open(encoding='utf-8-sig') as f:
        return list(csv.DictReader(f))


def tier_dot_var(label):
    if label in ('核心租金区', '高租金街道'):
        return '--bad'
    if label in ('中间租金区', '中租金街道'):
        return '--warn'
    return '--ok'


def tier_pill_class(label):
    if label in ('核心租金区', '高租金街道'):
        return 'pill-bad'
    if label in ('中间租金区', '中租金街道'):
        return 'pill-warn'
    return 'pill-muted'


def tier_badge(label):
    cls = tier_pill_class(label)
    return f'<span class="pill {cls}">{html.escape(label)}</span>'


def render_bars(rows, key, unit):
    if not rows:
        return '<p class="note">暂无数据。</p>'
    max_val = max(float(r[key]) for r in rows) or 1.0
    parts = []
    for r in rows:
        val = float(r[key])
        width = max(val / max_val * 100.0, 4.0)
        parts.append(
            f'<div class="bar-row">'
            f'<div class="bar-meta">'
            f'<span class="bar-name">{html.escape(r["district"])}</span>'
            f'<span class="bar-stat num"><strong>{val:,.2f}</strong> {html.escape(unit)} · n={html.escape(str(r["sample_count"]))}</span>'
            f'</div>'
            f'<div class="bar-rail"><div class="bar-fill" style="width:{width:.1f}%"></div></div>'
            f'</div>'
        )
    return ''.join(parts)


def render_table(rows, cols, headers=None, left_cols=None, badge_col=None):
    left_cols = set(left_cols or [cols[0]])
    header_labels = headers or cols
    th = ''.join(
        f'<th class="{"left" if c in left_cols else ""}">{html.escape(h)}</th>'
        for c, h in zip(cols, header_labels)
    )
    body_rows = []
    for r in rows:
        tds = []
        for c in cols:
            val = r.get(c, '')
            cell = tier_badge(val) if c == badge_col else html.escape(str(val))
            cls = 'left' if c in left_cols else 'num'
            tds.append(f'<td class="{cls}">{cell}</td>')
        body_rows.append('<tr>' + ''.join(tds) + '</tr>')
    return '<table><thead><tr>' + th + '</tr></thead><tbody>' + ''.join(body_rows) + '</tbody></table>'


def render_eval_table(rows):
    body = []
    for r in sorted(rows, key=lambda x: int(x['k'])):
        is_sel = int(r['k']) == 3
        cls = ' class="row-best"' if is_sel else ''
        k_cell = (
            f'{r["k"]} <span class="pill pill-accent" style="margin-left:4px;">选用</span>'
            if is_sel else str(r['k'])
        )
        body.append(
            f'<tr{cls}><td class="left">{k_cell}</td>'
            f'<td class="num">{float(r["cost"]):.4f}</td>'
            f'<td class="num">{float(r["silhouette"]):.4f}</td>'
            f'<td class="num">{html.escape(str(r["num_iter"]))}</td></tr>'
        )
    return (
        '<table><thead><tr><th class="left">簇数 k</th>'
        '<th>WSSSE Cost</th><th>轮廓系数</th><th>迭代轮数</th></tr></thead>'
        '<tbody>' + ''.join(body) + '</tbody></table>'
    )


def summarize_tiers(rows, order, item_key, preview_limit=None):
    cards = []
    for label in order:
        matched = [r[item_key] for r in rows if r['cluster_label'] == label]
        if preview_limit and len(matched) > preview_limit:
            members = '、'.join(matched[:preview_limit]) + f' 等 {len(matched)} 个'
        else:
            members = '、'.join(matched) if matched else '—'
        cards.append({
            'label': label,
            'count': len(matched),
            'members': members,
            'dot_var': tier_dot_var(label),
        })
    return cards


def district_sort_key(d):
    return DISTRICT_ORDER.index(d) if d in DISTRICT_ORDER else 99


def lookup_prediction(grid_rows, district, street, building_type):
    for r in grid_rows:
        if r['district'] == district and r['street'] == street and r['building_type'] == building_type:
            return r
    # Fallback: same district + building_type average
    same_db = [r for r in grid_rows if r['district'] == district and r['building_type'] == building_type]
    if not same_db:
        same_db = [r for r in grid_rows if r['building_type'] == building_type] or grid_rows
    if not same_db:
        return None
    avg_pred = sum(float(r['pred_rent']) for r in same_db) / len(same_db)
    avg_actual = sum(float(r['actual_avg']) for r in same_db) / len(same_db)
    avg_v = sum(float(r['village_studio_avg']) for r in same_db) / len(same_db)
    low_row = min(same_db, key=lambda x: float(x['min_rent']))
    high_row = max(same_db, key=lambda x: float(x['max_rent']))
    ref = same_db[0]
    return {
        'district': district,
        'street': street,
        'building_type': building_type,
        'pred_rent': f'{avg_pred:.2f}',
        'actual_avg': f'{avg_actual:.2f}',
        'sample_count': str(sum(int(r['sample_count']) for r in same_db)),
        'min_rent': low_row['min_rent'],
        'min_name': low_row['min_name'],
        'max_rent': high_row['max_rent'],
        'max_name': high_row['max_name'],
        'street_tier': ref['street_tier'],
        'village_studio_avg': f'{avg_v:.2f}',
        'best_model': ref['best_model'],
        'test_mae': ref['test_mae'],
        'test_r2': ref['test_r2'],
    }


@app.route('/api/predict')
def api_predict():
    grid_rows = load_csv('rent_prediction_grid.csv')
    if not grid_rows:
        return jsonify({'error': 'rent_prediction_grid.csv not found; run spark_mllib_regression.py first'}), 404

    district = (request.args.get('district') or '南山区').strip()
    street = (request.args.get('street') or '粤海街道').strip()
    building_type = (request.args.get('building_type') or '高层').strip()
    if building_type not in BUILDING_TYPES:
        building_type = '高层'

    try:
        area = float(request.args.get('area', 60))
        if area <= 0 or area > 500:
            area = 60.0
    except ValueError:
        area = 60.0

    row = lookup_prediction(grid_rows, district, street, building_type)
    if not row:
        return jsonify({'error': 'No matching prediction data available'}), 404

    pred_rent = float(row['pred_rent'])
    quote_raw = request.args.get('quote')
    if quote_raw is not None and quote_raw != '':
        try:
            quote = float(quote_raw)
        except ValueError:
            quote = max(25.0, min(250.0, round(pred_rent * 0.88)))
    else:
        quote = max(25.0, min(250.0, round(pred_rent * 0.88)))

    diff = quote - pred_rent
    diff_pct = (diff / pred_rent * 100.0) if pred_rent > 0 else 0.0
    abs_pct = abs(diff_pct)
    if diff_pct <= -10.0:
        status = 'bargain'
        verdict = f'低于估值 {abs_pct:.1f}%，性价比高'
    elif diff_pct >= 10.0:
        status = 'premium'
        verdict = f'高于估值 {abs_pct:.1f}%，溢价偏高'
    else:
        status = 'fair'
        verdict = f'贴近合理估值（{diff_pct:+.1f}%）'

    return jsonify({
        'district': row['district'],
        'street': row['street'],
        'building_type': row['building_type'],
        'pred_rent': round(pred_rent, 2),
        'actual_avg': round(float(row['actual_avg']), 2),
        'sample_count': int(row['sample_count']),
        'min_rent': round(float(row['min_rent']), 2),
        'min_name': row['min_name'],
        'max_rent': round(float(row['max_rent']), 2),
        'max_name': row['max_name'],
        'street_tier': row['street_tier'],
        'village_studio_avg': round(float(row['village_studio_avg']), 2),
        'best_model': row['best_model'],
        'test_mae': round(float(row['test_mae']), 2),
        'test_r2': round(float(row['test_r2']), 4),
        'area': int(area) if area.is_integer() else round(area, 1),
        'monthly_rent': round(pred_rent * area, 0),
        'quote': round(quote, 2),
        'diff': round(diff, 2),
        'diff_pct': round(diff_pct, 2),
        'verdict': verdict,
        'status': status,
    })


@app.route('/charts/<path:filename>')
def serve_chart(filename):
    if '..' in filename or '/' in filename:
        abort(404)
    if not (CHART_DIR / filename).is_file():
        abort(404)
    return send_from_directory(str(CHART_DIR), filename)


@app.route('/')
def home():
    v_rows = load_csv('village_by_district.csv')
    c_rows = load_csv('community_by_district.csv')
    dkm_rows = load_csv('district_kmeans.csv')
    eval_rows = load_csv('kmeans_k_eval.csv')
    skm_rows = load_csv('street_kmeans.csv')
    reg_eval = load_csv('regression_model_eval.csv')
    grid_rows = load_csv('rent_prediction_grid.csv')
    val_rows = load_csv('community_valuation.csv')

    district_tiers = summarize_tiers(dkm_rows, ['核心租金区', '中间租金区', '外围租金区'], 'district') if dkm_rows else []
    street_tiers = summarize_tiers(skm_rows, ['高租金街道', '中租金街道', '低租金街道'], 'street', preview_limit=5) if skm_rows else []

    eval_d = [r for r in eval_rows if r['scope'] == 'district']
    eval_s = [r for r in eval_rows if r['scope'] == 'street']

    # Group streets & available building types for the Estimator
    dist_map = defaultdict(set)
    grid_avail = defaultdict(list)
    for r in grid_rows:
        dist_map[r['district']].add(r['street'])
        key = f"{r['district']}|||{r['street']}"
        if r['building_type'] not in grid_avail[key]:
            grid_avail[key].append(r['building_type'])
    grouped_streets = [
        (d, sorted(dist_map[d]))
        for d in sorted(dist_map.keys(), key=district_sort_key)
    ]
    street_options_count = sum(len(sts) for _, sts in grouped_streets)
    default_district = '南山区' if '粤海街道' in dist_map.get('南山区', set()) else (grouped_streets[0][0] if grouped_streets else '')
    default_street = '粤海街道' if '粤海街道' in dist_map.get('南山区', set()) else (grouped_streets[0][1][0] if grouped_streets else '')

    # Sort valuation rankings (bargain lowest diff_pct, premium highest diff_pct)
    top_bargain = sorted(val_rows, key=lambda r: float(r['diff_pct']))[:10] if val_rows else []
    top_premium = sorted(val_rows, key=lambda r: float(r['diff_pct']), reverse=True)[:10] if val_rows else []
    val_counts = {
        'bargain': sum(1 for r in val_rows if r['valuation_tag'] == '高性价比'),
        'fair': sum(1 for r in val_rows if r['valuation_tag'] == '合理区间'),
        'premium': sum(1 for r in val_rows if r['valuation_tag'] == '溢价偏高'),
    }

    chart_specs = [
        ('图5_Spark回归模型评估与租金预测.png', '图 5：Spark MLlib 三模型测试集对比与预测值 vs 实际值', True),
        ('图3_KMeans行政区聚类.png', '图 3：行政区级 KMeans(k=3) 聚类散点图（4 项去共线特征）', False),
        ('图4_KMeans评估与街道级聚类.png', '图 4：k=2..6 参数评估曲线与街道级 KMeans 聚类验证', False),
    ]
    chart_files = [
        {'filename': fn, 'caption': cap, 'wide': wide}
        for fn, cap, wide in chart_specs
        if (CHART_DIR / fn).is_file()
    ]

    dkm_table = render_table(
        dkm_rows,
        ['district', 'cluster_label', 'village_samples', 'community_samples',
         'studio_avg', 'low_density_avg', 'midrise_avg', 'highrise_avg'],
        ['行政区', '聚类档位', '城中村样本', '小区样本',
         '单间(元/月)', '低密度(元/㎡)', '多层(元/㎡)', '高层(元/㎡)'],
        left_cols={'district', 'cluster_label'},
        badge_col='cluster_label',
    ) if dkm_rows else ''

    vt = render_table(
        v_rows,
        ['district', 'sample_count', 'studio_avg', 'one_bed_avg', 'two_bed_avg', 'three_bed_plus_avg'],
        ['行政区', '样本数', '单间', '一房一厅', '两房', '三房及以上'],
    )
    ct = render_table(
        c_rows,
        ['district', 'sample_count', 'low_density_avg', 'midrise_avg', 'highrise_avg'],
        ['行政区', '样本数', '低密度', '多层', '高层'],
    )

    street_districts = sorted({r['district'] for r in skm_rows}, key=district_sort_key) if skm_rows else []

    return render_template_string(
        TEMPLATE,
        has_estimator=bool(grid_rows),
        grouped_streets=grouped_streets,
        street_options_count=street_options_count,
        default_district=default_district,
        default_street=default_street,
        grid_avail_json=json.dumps(dict(grid_avail), ensure_ascii=False),
        reg_eval=reg_eval,
        top_bargain=top_bargain,
        top_premium=top_premium,
        val_counts=val_counts,
        val_total=len(val_rows),
        vbars=render_bars(v_rows, 'studio_avg', '元/月'),
        cbars=render_bars(c_rows, 'highrise_avg', '元/㎡·月'),
        vt=vt,
        ct=ct,
        district_kmeans=dkm_rows,
        district_tiers=district_tiers,
        dkm_table=dkm_table,
        k_eval=eval_rows,
        eval_district_table=render_eval_table(eval_d),
        eval_street_table=render_eval_table(eval_s),
        street_kmeans=skm_rows,
        street_tiers=street_tiers,
        street_districts=street_districts,
        street_n=len(skm_rows),
        chart_files=chart_files,
        tier_badge=tier_badge,
    )


if __name__ == '__main__':
    app.run(host='127.0.0.1', port=8088, debug=False)
