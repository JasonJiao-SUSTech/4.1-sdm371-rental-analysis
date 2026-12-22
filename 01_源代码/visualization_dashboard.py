#!/usr/bin/env python3
"""Minimalist Apple HIG Flask dashboard for Shenzhen rental analysis.

Three focused views (URL-addressable via ?tab=estimator|spatial|model):
1. 智能估价: Live Spark MLlib rent estimator (/api/predict) + interactive Top 10 valuation table
2. 空间分布: District bar comparison + filterable 69-street KMeans tier table
3. 模型评估: Compact 3-model regression metrics, KMeans k=3 summary, and charts (/charts/<filename>)
"""
import argparse
import csv
import html
import json
import logging
from collections import defaultdict
from pathlib import Path

from flask import Flask, abort, jsonify, render_template_string, request, send_from_directory
from werkzeug.serving import make_server

BASE = Path(__file__).resolve().parent.parent
DATA_DIR = BASE / '02_数据'
CHART_DIR = BASE / '05_图表'

app = Flask(__name__)

DISTRICT_ORDER = [
    '南山区', '福田区', '罗湖区', '宝安区', '龙华区',
    '盐田区', '龙岗区', '光明区', '坪山区', '大鹏新区',
]
BUILDING_TYPES = ['高层', '多层', '低密度']
TABS = ('estimator', 'spatial', 'model')

TEMPLATE = '''<!doctype html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>深圳租房租金分析</title>
<style>
  :root {
    --bg: #F5F5F7;
    --header-bg: rgba(245, 245, 247, 0.80);
    --surface: #FFFFFF;
    --surface-2: #F2F2F7;
    --ink: #1D1D1F;
    --muted: #6E6E73;
    --hairline: rgba(0, 0, 0, 0.08);
    --track: rgba(118, 118, 128, 0.12);
    --accent: #0071E3;
    --accent-soft: rgba(0, 113, 227, 0.10);
    --ok: #248A3D;
    --ok-soft: rgba(36, 138, 61, 0.10);
    --warn: #B25000;
    --warn-soft: rgba(178, 80, 0, 0.10);
    --bad: #D70015;
    --bad-soft: rgba(215, 0, 21, 0.09);
    --shadow-card: 0 1px 2px rgba(0, 0, 0, 0.03), 0 6px 20px rgba(0, 0, 0, 0.03);
    --shadow-pill: 0 1px 3px rgba(0, 0, 0, 0.14), 0 0 0 0.5px rgba(0, 0, 0, 0.05);
    --ease: cubic-bezier(0.16, 1, 0.3, 1);
  }

  [data-theme="dark"] {
    --bg: #000000;
    --header-bg: rgba(0, 0, 0, 0.78);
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
    --shadow-pill: 0 1px 4px rgba(0, 0, 0, 0.42), 0 0 0 0.5px rgba(255, 255, 255, 0.08);
  }

  * { box-sizing: border-box; }
  html, body { margin: 0; padding: 0; }
  html { scroll-behavior: smooth; }
  body {
    font-family: -apple-system, BlinkMacSystemFont, "SF Pro Text", "SF Pro Display",
                 "PingFang SC", "Noto Sans CJK SC", "Helvetica Neue", Arial, sans-serif;
    background: var(--bg);
    color: var(--ink);
    line-height: 1.5;
    font-size: 14px;
    -webkit-font-smoothing: antialiased;
    transition: background-color 220ms var(--ease), color 220ms var(--ease);
  }
  .num { font-variant-numeric: tabular-nums; }
  .hidden { display: none !important; }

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
    max-width: 1060px;
    margin: 0 auto;
    padding: 0 24px;
    height: 56px;
    display: grid;
    grid-template-columns: 1fr auto 1fr;
    align-items: center;
    gap: 12px;
  }
  .brand-title {
    font-size: 15px;
    font-weight: 600;
    letter-spacing: -0.012em;
    color: var(--ink);
    white-space: nowrap;
  }
  .topbar-right {
    display: flex;
    justify-content: flex-end;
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
    transition: border-color 180ms var(--ease);
  }
  .theme-btn:hover { border-color: var(--accent); }

  /* Layout */
  .container {
    max-width: 1060px;
    margin: 0 auto;
    padding: 24px 24px 48px;
  }
  .tab-panel {
    display: flex;
    flex-direction: column;
    gap: 18px;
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
    align-items: center;
    justify-content: space-between;
    gap: 8px 16px;
    padding-bottom: 15px;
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
    font-size: 12.5px;
    color: var(--muted);
    display: inline-flex;
    align-items: center;
    gap: 6px;
  }
  .grid-2 { display: grid; grid-template-columns: 1fr 1fr; gap: 18px; }
  .grid-2-eval { display: grid; grid-template-columns: 1.18fr 0.82fr; gap: 18px; }
  @media (max-width: 860px) {
    .topbar-inner { grid-template-columns: auto 1fr auto; padding: 0 14px; }
    .brand-title { font-size: 14px; }
    .grid-2, .grid-2-eval, .estimator-grid { grid-template-columns: 1fr !important; }
    .est-left { border-right: 0 !important; padding-right: 0 !important; border-bottom: 1px solid var(--hairline); padding-bottom: 20px; }
    .container { padding: 16px 14px 40px; }
    .card { padding: 18px 16px; border-radius: 16px; }
    .charts-grid { grid-template-columns: 1fr !important; }
  }

  /* Sliding Segmented Control */
  .seg-track {
    position: relative;
    display: grid;
    grid-template-columns: repeat(var(--seg-count, 3), 1fr);
    padding: 3px;
    height: 34px;
    border-radius: 10px;
    background: var(--track);
    user-select: none;
  }
  .seg-track.nav {
    height: 34px;
    min-width: 264px;
    border-radius: 9999px;
  }
  .seg-track.nav .seg-pill { border-radius: 9999px; }
  .seg-track.compact {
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
    padding: 0 10px;
    white-space: nowrap;
    transition: color 200ms var(--ease);
  }
  .seg-btn:hover:not(:disabled) { color: var(--ink); }
  .seg-btn[aria-pressed="true"] { color: var(--ink); font-weight: 600; }
  .seg-btn:disabled { opacity: 0.35; cursor: not-allowed; }

  /* Hero Rent Estimator */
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
    gap: 17px;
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

  /* Slider */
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
    font-size: 11.5px;
    color: var(--muted);
    margin-top: 6px;
  }

  /* Hero output */
  .est-right {
    display: flex;
    flex-direction: column;
    justify-content: space-between;
    gap: 22px;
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
    font-size: 48px;
    font-weight: 600;
    letter-spacing: -0.032em;
    line-height: 1.04;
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

  /* Apple Health-style range spectrum */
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
    transition: left 240ms var(--ease), width 240ms var(--ease);
  }
  .spectrum-tick {
    position: absolute;
    width: 2px;
    height: 15px;
    border-radius: 9999px;
    background: var(--accent);
    transform: translateX(-50%);
    transition: left 240ms var(--ease);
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
    grid-template-columns: repeat(2, 1fr);
    gap: 20px;
    padding-top: 15px;
    border-top: 1px solid var(--hairline);
  }
  .ref-label { font-size: 12px; color: var(--muted); }
  .ref-val { font-size: 14.5px; font-weight: 600; color: var(--ink); margin-top: 2px; }

  /* Tables */
  table { border-collapse: collapse; width: 100%; font-size: 13px; }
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
  }
  td { color: var(--ink); }
  th.left, td.left { text-align: left; }
  tbody tr:last-child td { border-bottom: 0; }
  tbody tr.row-best { background: var(--accent-soft); }
  tbody tr.row-best td:first-child { border-radius: 8px 0 0 8px; font-weight: 600; }
  tbody tr.row-best td:last-child { border-radius: 0 8px 8px 0; }
  tbody tr.clickable { cursor: pointer; transition: background-color 140ms var(--ease); }
  tbody tr.clickable:hover { background: var(--surface-2); }
  .table-wrap { overflow-x: auto; }
  .table-scroll {
    max-height: 390px;
    overflow-y: auto;
    border-top: 1px solid var(--hairline);
  }
  .table-scroll thead th {
    position: sticky;
    top: 0;
    background: var(--surface);
    z-index: 2;
  }

  .val-pos { color: var(--bad); font-weight: 500; }
  .val-neg { color: var(--ok); font-weight: 500; }
  .pill {
    display: inline-flex;
    align-items: center;
    padding: 2px 8px;
    border-radius: 9999px;
    font-size: 11.5px;
    font-weight: 500;
  }
  .pill-ok { color: var(--ok); background: var(--ok-soft); }
  .pill-warn { color: var(--warn); background: var(--warn-soft); }
  .pill-bad { color: var(--bad); background: var(--bad-soft); }
  .pill-accent { color: var(--accent); background: var(--accent-soft); }
  .pill-muted { color: var(--muted); background: var(--surface-2); }

  /* Slim district bars */
  .bar-row { margin: 11px 0; }
  .bar-meta {
    display: flex;
    justify-content: space-between;
    align-items: baseline;
    font-size: 13px;
    margin-bottom: 4px;
  }
  .bar-name { font-weight: 500; color: var(--ink); }
  .bar-stat { color: var(--ink); font-weight: 600; font-size: 12.5px; }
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

  /* Street tier summary strip */
  .tier-strip {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    gap: 10px 22px;
    margin-bottom: 14px;
    font-size: 13px;
  }
  .tier-metric {
    display: inline-flex;
    align-items: center;
    gap: 7px;
    color: var(--muted);
  }
  .tier-metric strong { color: var(--ink); font-weight: 600; }
  .filters {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    gap: 10px;
    margin-bottom: 14px;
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

  /* Model ratio bar & KMeans rows */
  .ratio-wrap {
    margin-top: 18px;
    padding-top: 15px;
    border-top: 1px solid var(--hairline);
  }
  .ratio-bar {
    height: 8px;
    border-radius: 9999px;
    overflow: hidden;
    display: flex;
    gap: 2px;
    margin: 9px 0 10px;
  }
  .ratio-seg { height: 100%; }
  .ratio-legend {
    display: flex;
    flex-wrap: wrap;
    gap: 8px 18px;
    font-size: 12px;
    color: var(--muted);
  }
  .ratio-legend span { display: inline-flex; align-items: center; gap: 6px; }
  .ratio-legend strong { color: var(--ink); font-weight: 600; }

  .tier-row {
    display: flex;
    align-items: baseline;
    gap: 12px;
    padding: 12px 0;
    border-bottom: 1px solid var(--hairline);
  }
  .tier-row:last-of-type { border-bottom: 0; }
  .tier-row-label {
    display: inline-flex;
    align-items: center;
    gap: 7px;
    font-weight: 600;
    font-size: 13px;
    min-width: 96px;
    color: var(--ink);
  }
  .tier-row-members {
    font-size: 13px;
    color: var(--muted);
    line-height: 1.45;
  }
  .model-footnote {
    margin-top: 12px;
    padding-top: 12px;
    border-top: 1px solid var(--hairline);
    font-size: 12px;
    color: var(--muted);
  }

  /* Charts */
  .charts-grid { display: grid; grid-template-columns: 1fr 1fr; gap: 16px; }
  .charts-grid .wide { grid-column: 1 / -1; }
  .chart-box {
    background: #FFFFFF;
    border: 1px solid var(--hairline);
    border-radius: 14px;
    padding: 12px;
    margin: 0;
  }
  .chart-img { width: 100%; height: auto; display: block; border-radius: 8px; }
  .chart-cap {
    font-size: 12px;
    color: var(--muted);
    margin-top: 8px;
    text-align: center;
  }
  .row-hint { font-size: 12px; color: var(--muted); margin: 10px 0 0; }
</style>
</head>
<body>
  <header class="topbar">
    <div class="topbar-inner">
      <div class="brand-title">深圳租房租金分析</div>
      <nav class="seg-track nav" style="--seg-count:3;" role="tablist" aria-label="功能视图">
        <div id="navPill" class="seg-pill"></div>
        <button type="button" class="seg-btn nav-btn" data-tab="estimator" role="tab" aria-pressed="true">智能估价</button>
        <button type="button" class="seg-btn nav-btn" data-tab="spatial" role="tab" aria-pressed="false">空间分布</button>
        <button type="button" class="seg-btn nav-btn" data-tab="model" role="tab" aria-pressed="false">模型评估</button>
      </nav>
      <div class="topbar-right">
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
    </div>
  </header>

  <main class="container">
    <!-- TAB 1: 智能估价 -->
    <div id="tab-estimator" class="tab-panel{% if active_tab != 'estimator' %} hidden{% endif %}">
      {% if has_estimator %}
      <section class="card" id="estimator">
        <div class="card-head">
          <h1 class="card-title">深圳租金智能估价器</h1>
          <div class="card-sub">
            <span id="tierDot" class="status-dot"></span>
            <span id="tierText" style="color:var(--ink);font-weight:500;">—</span>
          </div>
        </div>

        <div class="estimator-grid">
          <div class="est-left">
            <div>
              <div class="field-label">
                <label for="streetSelect">地段（行政区 · 街道）</label>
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
                <span>实测分布与报价位置</span>
                <span id="maeBandLabel" class="num">误差 ±—</span>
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
                <div class="ref-label">当前报价偏差</div>
                <div id="outDiff" class="ref-val num">—</div>
              </div>
            </div>
          </div>
        </div>
      </section>
      {% endif %}

      {% if top_bargain %}
      <section class="card">
        <div class="card-head">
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
                <th class="left">小区</th>
                <th class="left">地段 · 类型</th>
                <th>实际</th>
                <th>估值</th>
                <th>偏差</th>
              </tr>
            </thead>
            <tbody>
              {% for r in top_bargain %}
              <tr class="clickable" data-district="{{ r.district }}" data-street="{{ r.street }}" data-type="{{ r.building_type }}" data-quote="{{ r.actual_rent }}">
                <td class="left" title="{{ r.name }}">{{ r.name[:14] }}{% if r.name|length > 14 %}…{% endif %}</td>
                <td class="left" style="color:var(--muted);">{{ r.district }} · {{ r.street|replace('街道','') }} · {{ r.building_type }}</td>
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
                <th class="left">小区</th>
                <th class="left">地段 · 类型</th>
                <th>实际</th>
                <th>估值</th>
                <th>偏差</th>
              </tr>
            </thead>
            <tbody>
              {% for r in top_premium %}
              <tr class="clickable" data-district="{{ r.district }}" data-street="{{ r.street }}" data-type="{{ r.building_type }}" data-quote="{{ r.actual_rent }}">
                <td class="left" title="{{ r.name }}">{{ r.name[:14] }}{% if r.name|length > 14 %}…{% endif %}</td>
                <td class="left" style="color:var(--muted);">{{ r.district }} · {{ r.street|replace('街道','') }} · {{ r.building_type }}</td>
                <td class="num">{{ '%.1f'|format(r.actual_rent|float) }}</td>
                <td class="num">{{ '%.1f'|format(r.pred_rent|float) }}</td>
                <td class="num val-pos">{{ '%+.1f'|format(r.diff_pct|float) }}%</td>
              </tr>
              {% endfor %}
            </tbody>
          </table>
        </div>
        <p class="row-hint">点击任意小区可带入上方估价</p>
      </section>
      {% endif %}
    </div>

    <!-- TAB 2: 空间分布 -->
    <div id="tab-spatial" class="tab-panel{% if active_tab != 'spatial' %} hidden{% endif %}">
      <div class="grid-2">
        <section class="card">
          <div class="card-head">
            <h2 class="card-title">城中村 · 单间均价</h2>
            <span class="card-sub">元/月</span>
          </div>
          {{ vbars|safe }}
        </section>
        <section class="card">
          <div class="card-head">
            <h2 class="card-title">小区 · 高层均价</h2>
            <span class="card-sub">元/㎡·月</span>
          </div>
          {{ cbars|safe }}
        </section>
      </div>

      {% if street_kmeans %}
      <section class="card">
        <div class="card-head">
          <h2 class="card-title">街道级租金梯队查询</h2>
          <span class="card-sub num">{{ street_n }} 个共有街道</span>
        </div>
        <div class="tier-strip">
          {% for t in street_tiers %}
          <span class="tier-metric">
            <span class="status-dot" style="background:var({{ t.dot_var }});"></span>
            <span>{{ t.label|replace('街道','') }}</span>
            <strong class="num">{{ t.count }}</strong>
          </span>
          {% endfor %}
        </div>
        <div class="filters">
          <label>行政区
            <select id="filter-district" class="filter-select" onchange="filterStreets()">
              <option value="">全部</option>
              {% for d in street_districts %}<option value="{{ d }}">{{ d }}</option>{% endfor %}
            </select>
          </label>
          <label>梯队
            <select id="filter-tier" class="filter-select" onchange="filterStreets()">
              <option value="">全部</option>
              <option value="高租金街道">高租金街道</option>
              <option value="中租金街道">中租金街道</option>
              <option value="低租金街道">低租金街道</option>
            </select>
          </label>
          <span id="street-visible-count" class="num" style="margin-left:auto;">共 {{ street_kmeans|length }} 条</span>
        </div>
        <div class="table-scroll">
          <table id="street-table">
            <thead>
              <tr>
                <th class="left">行政区</th>
                <th class="left">街道</th>
                <th class="left">梯队</th>
                <th>城中村单间 (元/月)</th>
                <th>小区高层 (元/㎡·月)</th>
              </tr>
            </thead>
            <tbody>
              {% for r in street_kmeans %}
              <tr data-district="{{ r.district }}" data-tier="{{ r.cluster_label }}">
                <td class="left">{{ r.district }}</td>
                <td class="left">{{ r.street }}</td>
                <td class="left">{{ tier_badge(r.cluster_label)|safe }}</td>
                <td class="num">{{ r.studio_avg }}</td>
                <td class="num">{{ r.highrise_avg }}</td>
              </tr>
              {% endfor %}
            </tbody>
          </table>
        </div>
      </section>
      {% endif %}
    </div>

    <!-- TAB 3: 模型评估 -->
    <div id="tab-model" class="tab-panel{% if active_tab != 'model' %} hidden{% endif %}">
      <div class="grid-2-eval">
        {% if reg_eval %}
        <section class="card">
          <div class="card-head">
            <h2 class="card-title">监督回归对比</h2>
            <span class="card-sub num">80/20 切分 · n={{ val_total }}</span>
          </div>
          <div class="table-wrap">
            <table>
              <thead>
                <tr>
                  <th class="left">模型</th>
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
                  <td class="num">{{ '%.2f'|format(r.rmse|float) }}</td>
                  <td class="num">{{ '%.2f'|format(r.mae|float) }}</td>
                  <td class="num">{{ '%.4f'|format(r.r2|float) }}</td>
                </tr>
                {% endfor %}
              </tbody>
            </table>
          </div>
          <div class="ratio-wrap">
            <div class="field-label" style="margin-bottom:0;"><span>全量估值分布（±10%）</span></div>
            <div class="ratio-bar">
              <div class="ratio-seg" style="width:{{ val_pct.bargain }}%;background:var(--ok);"></div>
              <div class="ratio-seg" style="width:{{ val_pct.fair }}%;background:var(--accent);"></div>
              <div class="ratio-seg" style="width:{{ val_pct.premium }}%;background:var(--bad);"></div>
            </div>
            <div class="ratio-legend num">
              <span><i class="status-dot" style="background:var(--ok);"></i>高性价比 <strong>{{ val_pct.bargain }}%</strong></span>
              <span><i class="status-dot" style="background:var(--accent);"></i>合理区间 <strong>{{ val_pct.fair }}%</strong></span>
              <span><i class="status-dot" style="background:var(--bad);"></i>溢价偏高 <strong>{{ val_pct.premium }}%</strong></span>
            </div>
          </div>
        </section>
        {% endif %}

        {% if district_kmeans %}
        <section class="card">
          <div class="card-head">
            <h2 class="card-title">KMeans 三档分群 (k=3)</h2>
            <span class="card-sub">行政区级</span>
          </div>
          {% for t in district_tiers %}
          <div class="tier-row">
            <span class="tier-row-label">
              <span class="status-dot" style="background:var({{ t.dot_var }});"></span>
              {{ t.label }}
            </span>
            <span class="tier-row-members">{{ t.members }}</span>
          </div>
          {% endfor %}
          <div class="model-footnote num">
            行政区轮廓系数 {{ k3_sil.district }} · 街道复核 {{ k3_sil.street }} · 去共线 4 特征
          </div>
        </section>
        {% endif %}
      </div>

      {% if chart_files %}
      <section class="card">
        <div class="charts-grid">
          {% for ch in chart_files %}
          <figure class="chart-box{% if ch.wide %} wide{% endif %}">
            <img class="chart-img" src="/charts/{{ ch.filename }}" alt="{{ ch.caption }}">
            <figcaption class="chart-cap">{{ ch.caption }}</figcaption>
          </figure>
          {% endfor %}
        </div>
      </section>
      {% endif %}
    </div>
  </main>

<script>
const GRID_AVAIL = {{ grid_avail_json|safe }};
const TYPES = ['高层', '多层', '低密度'];
const AREAS = [45, 60, 90];
const TAB_LIST = ['estimator', 'spatial', 'model'];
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
      label.textContent = '浅色';
      moon.classList.add('hidden');
      sun.classList.remove('hidden');
    } else {
      root.removeAttribute('data-theme');
      label.textContent = '深色';
      moon.classList.remove('hidden');
      sun.classList.add('hidden');
    }
  }
  apply(saved === 'dark' ? 'dark' : 'light');
  document.getElementById('themeToggle').addEventListener('click', () => {
    const next = root.getAttribute('data-theme') === 'dark' ? 'light' : 'dark';
    localStorage.setItem('sz_rent_theme', next);
    apply(next);
  });
})();

// Top sliding-pill navigation tabs
(function initTabs() {
  const pill = document.getElementById('navPill');
  const btns = Array.from(document.querySelectorAll('.nav-btn'));
  function activate(tab, pushUrl) {
    const idx = Math.max(0, TAB_LIST.indexOf(tab));
    pill.style.transform = `translateX(${idx * 100}%)`;
    btns.forEach((b) => b.setAttribute('aria-pressed', String(b.dataset.tab === tab)));
    TAB_LIST.forEach((name) => {
      const panel = document.getElementById(`tab-${name}`);
      if (panel) panel.classList.toggle('hidden', name !== tab);
    });
    if (pushUrl) {
      const url = new URL(window.location.href);
      if (tab === 'estimator') url.searchParams.delete('tab');
      else url.searchParams.set('tab', tab);
      window.history.replaceState({}, '', url);
    }
  }
  const initial = {{ active_tab|tojson }};
  activate(TAB_LIST.includes(initial) ? initial : 'estimator', false);
  btns.forEach((btn) => {
    btn.addEventListener('click', () => activate(btn.dataset.tab, true));
  });
})();

// Street filter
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
  document.getElementById('street-visible-count').textContent = `显示 ${shown} 条`;
}

// Top 10 ranking switch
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
      tBargain.classList.toggle('hidden', btn.dataset.rank !== 'bargain');
      tPremium.classList.toggle('hidden', btn.dataset.rank === 'bargain');
    });
  });
})();

// Live Rent Estimator + clickable ranking linkage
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

    document.getElementById('outPred').textContent = pred.toFixed(1);
    document.getElementById('outMonthly').textContent = `${data.area}㎡ 预计月租 ¥${Math.round(data.monthly_rent).toLocaleString('zh-CN')}`;
    document.getElementById('maeBandLabel').textContent = `误差 ±${mae.toFixed(1)}`;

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

    document.getElementById('lowCap').textContent = `${data.min_name} ${Number(data.min_rent).toFixed(0)}`;
    document.getElementById('midCap').textContent = `估值 ${pred.toFixed(1)}`;
    document.getElementById('highCap').textContent = `${data.max_name} ${Number(data.max_rent).toFixed(0)}`;

    document.getElementById('outVillage').textContent = `¥${Math.round(Number(data.village_studio_avg)).toLocaleString('zh-CN')} / 月`;
    const sign = diff > 0 ? '+' : '';
    document.getElementById('outDiff').textContent = `${sign}${diff.toFixed(1)} 元/㎡ (${sign}${diffPct.toFixed(1)}%)`;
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
    } catch (_) {}
  }

  streetSelect.addEventListener('change', (e) => {
    const [d, s] = e.target.value.split('|||');
    state.district = d;
    state.street = s;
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

  // Click any community in Top 10 table to inspect it live in the estimator
  document.querySelectorAll('tr.clickable').forEach((row) => {
    row.addEventListener('click', () => {
      const d = row.dataset.district;
      const s = row.dataset.street;
      const t = row.dataset.type;
      const q = Math.max(SLIDER_MIN, Math.min(SLIDER_MAX, Math.round(Number(row.dataset.quote))));
      state.district = d;
      state.street = s;
      state.building_type = t;
      state.quote = q;
      const optVal = `${d}|||${s}`;
      if (Array.from(streetSelect.options).some((o) => o.value === optVal)) {
        streetSelect.value = optVal;
      }
      syncTypeButtons();
      applySliderFill(q);
      fetchPrediction(false);
      window.scrollTo({ top: 0, behavior: 'smooth' });
    });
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


def tier_badge(label):
    if label in ('核心租金区', '高租金街道'):
        cls = 'pill-bad'
    elif label in ('中间租金区', '中租金街道'):
        cls = 'pill-warn'
    else:
        cls = 'pill-muted'
    return f'<span class="pill {cls}">{html.escape(label)}</span>'


def render_bars(rows, key):
    if not rows:
        return '<p style="color:var(--muted);font-size:13px;">暂无数据。</p>'
    max_val = max(float(r[key]) for r in rows) or 1.0
    parts = []
    for r in rows:
        val = float(r[key])
        width = max(val / max_val * 100.0, 4.0)
        formatted = f'{val:,.0f}' if val >= 200 else f'{val:.1f}'
        parts.append(
            f'<div class="bar-row">'
            f'<div class="bar-meta">'
            f'<span class="bar-name">{html.escape(r["district"])}</span>'
            f'<span class="bar-stat num">{formatted}</span>'
            f'</div>'
            f'<div class="bar-rail"><div class="bar-fill" style="width:{width:.1f}%"></div></div>'
            f'</div>'
        )
    return ''.join(parts)


def summarize_tiers(rows, order, item_key):
    cards = []
    for label in order:
        matched = [r[item_key] for r in rows if r['cluster_label'] == label]
        cards.append({
            'label': label,
            'count': len(matched),
            'members': '、'.join(matched) if matched else '—',
            'dot_var': tier_dot_var(label),
        })
    return cards


def district_sort_key(d):
    return DISTRICT_ORDER.index(d) if d in DISTRICT_ORDER else 99


def lookup_prediction(grid_rows, district, street, building_type):
    for r in grid_rows:
        if r['district'] == district and r['street'] == street and r['building_type'] == building_type:
            return r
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
    active_tab = (request.args.get('tab') or 'estimator').strip()
    if active_tab not in TABS:
        active_tab = 'estimator'

    v_rows = load_csv('village_by_district.csv')
    c_rows = load_csv('community_by_district.csv')
    dkm_rows = load_csv('district_kmeans.csv')
    eval_rows = load_csv('kmeans_k_eval.csv')
    skm_rows = load_csv('street_kmeans.csv')
    reg_eval = load_csv('regression_model_eval.csv')
    grid_rows = load_csv('rent_prediction_grid.csv')
    val_rows = load_csv('community_valuation.csv')

    district_tiers = summarize_tiers(dkm_rows, ['核心租金区', '中间租金区', '外围租金区'], 'district') if dkm_rows else []
    street_tiers = summarize_tiers(skm_rows, ['高租金街道', '中租金街道', '低租金街道'], 'street') if skm_rows else []

    k3_sil = {'district': '—', 'street': '—'}
    for r in eval_rows:
        if r.get('k') == '3' and r.get('scope') in k3_sil:
            k3_sil[r['scope']] = f"{float(r['silhouette']):.3f}"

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
    default_district = '南山区' if '粤海街道' in dist_map.get('南山区', set()) else (grouped_streets[0][0] if grouped_streets else '')
    default_street = '粤海街道' if '粤海街道' in dist_map.get('南山区', set()) else (grouped_streets[0][1][0] if grouped_streets else '')

    top_bargain = sorted(val_rows, key=lambda r: float(r['diff_pct']))[:10] if val_rows else []
    top_premium = sorted(val_rows, key=lambda r: float(r['diff_pct']), reverse=True)[:10] if val_rows else []
    val_total = len(val_rows)
    if val_total:
        b_n = sum(1 for r in val_rows if r['valuation_tag'] == '高性价比')
        f_n = sum(1 for r in val_rows if r['valuation_tag'] == '合理区间')
        p_n = sum(1 for r in val_rows if r['valuation_tag'] == '溢价偏高')
        val_pct = {
            'bargain': round(b_n * 100.0 / val_total, 1),
            'fair': round(f_n * 100.0 / val_total, 1),
            'premium': round(p_n * 100.0 / val_total, 1),
        }
    else:
        val_pct = {'bargain': 0.0, 'fair': 0.0, 'premium': 0.0}

    chart_specs = [
        ('图5_Spark回归模型评估与租金预测.png', '图 5：三模型测试集对比与预测值 vs 实际值', True),
        ('图3_KMeans行政区聚类.png', '图 3：行政区级 KMeans(k=3) 聚类散点图', False),
        ('图4_KMeans评估与街道级聚类.png', '图 4：k=2..6 评估曲线与街道级聚类验证', False),
    ]
    chart_files = [
        {'filename': fn, 'caption': cap, 'wide': wide}
        for fn, cap, wide in chart_specs
        if (CHART_DIR / fn).is_file()
    ]

    street_districts = sorted({r['district'] for r in skm_rows}, key=district_sort_key) if skm_rows else []

    return render_template_string(
        TEMPLATE,
        active_tab=active_tab,
        has_estimator=bool(grid_rows),
        grouped_streets=grouped_streets,
        default_district=default_district,
        default_street=default_street,
        grid_avail_json=json.dumps(dict(grid_avail), ensure_ascii=False),
        reg_eval=reg_eval,
        top_bargain=top_bargain,
        top_premium=top_premium,
        val_total=val_total,
        val_pct=val_pct,
        vbars=render_bars(v_rows, 'studio_avg'),
        cbars=render_bars(c_rows, 'highrise_avg'),
        district_kmeans=dkm_rows,
        district_tiers=district_tiers,
        k3_sil=k3_sil,
        street_kmeans=skm_rows,
        street_tiers=street_tiers,
        street_districts=street_districts,
        street_n=len(skm_rows),
        chart_files=chart_files,
        tier_badge=tier_badge,
    )


def main():
    parser = argparse.ArgumentParser(description='深圳租房租金分析与智能估价平台')
    parser.add_argument('--host', default='127.0.0.1', help='监听地址（默认 127.0.0.1）')
    parser.add_argument('--port', type=int, default=8088, help='监听端口（默认 8088）')
    args = parser.parse_args()

    logging.getLogger('werkzeug').setLevel(logging.ERROR)
    server = make_server(args.host, args.port, app, threaded=True)
    print(f'深圳租房租金分析与智能估价平台已启动: http://{args.host}:{args.port}', flush=True)
    print('请在浏览器中打开上述地址（按 Ctrl+C 停止服务）', flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print('\n服务已停止。', flush=True)
    finally:
        server.server_close()


if __name__ == '__main__':
    main()
