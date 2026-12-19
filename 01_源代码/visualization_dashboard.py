#!/usr/bin/env python3
"""Flask visualization dashboard for Shenzhen rental Spark SQL & MLlib results."""
import csv
import html
from pathlib import Path

from flask import Flask, abort, render_template_string, send_from_directory

BASE = Path(__file__).resolve().parent.parent
DATA_DIR = BASE / '02_数据'
CHART_DIR = BASE / '05_图表'

app = Flask(__name__)

TIER_COLORS = {
    '核心租金区': ('#2E8B8B', '#E6F4F4'),
    '中间租金区': ('#C27D2E', '#FDF3E7'),
    '外围租金区': ('#5A6572', '#EEF1F4'),
    '高租金街道': ('#2E8B8B', '#E6F4F4'),
    '中租金街道': ('#C27D2E', '#FDF3E7'),
    '低租金街道': ('#5A6572', '#EEF1F4'),
}

TEMPLATE = '''<!doctype html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>租赁参考价格 Spark SQL + MLlib 可视化</title>
<style>
  * { box-sizing: border-box; }
  body {
    font-family: "Noto Sans CJK SC", "Noto Serif CJK SC", Arial, sans-serif;
    margin: 0; padding: 28px 36px;
    background: #f4f6f9; color: #1f2937;
    line-height: 1.5;
  }
  .container { max-width: 1180px; margin: 0 auto; }
  h1 { color: #143b59; margin: 0 0 6px; font-size: 28px; }
  h2 { color: #143b59; margin: 0 0 12px; font-size: 19px; }
  h3 { color: #334155; margin: 16px 0 8px; font-size: 15px; }
  .meta { color: #64748b; margin: 0 0 18px; font-size: 13.5px; }
  .card {
    background: #fff; padding: 22px 24px; margin: 18px 0;
    border-radius: 12px; box-shadow: 0 2px 10px rgba(20, 59, 89, 0.08);
  }
  .grid-2 { display: grid; grid-template-columns: 1fr 1fr; gap: 18px; }
  .grid-3 { display: grid; grid-template-columns: repeat(3, 1fr); gap: 14px; margin-bottom: 14px; }
  @media (max-width: 860px) { .grid-2, .grid-3 { grid-template-columns: 1fr; } }
  .bar-row { margin: 8px 0; font-size: 13.5px; }
  .bar-label { display: flex; justify-content: space-between; margin-bottom: 3px; }
  .bar {
    height: 22px; background: #336688; color: #fff; font-size: 12px;
    padding: 2px 8px; border-radius: 4px; white-space: nowrap;
  }
  table { border-collapse: collapse; width: 100%; font-size: 13px; }
  th, td { padding: 8px 10px; border-bottom: 1px solid #e5e7eb; text-align: right; }
  th { background: #f8fafc; color: #334155; font-weight: 600; }
  th:first-child, td:first-child, th.left, td.left { text-align: left; }
  tr.highlight-k { background: #edf7f6; font-weight: 600; }
  .tier-card {
    border-radius: 10px; padding: 14px 16px; border: 1px solid rgba(0,0,0,0.06);
  }
  .tier-title { font-weight: 700; font-size: 15px; margin-bottom: 4px; }
  .tier-count { font-size: 22px; font-weight: 700; margin: 2px 0; }
  .tier-desc { font-size: 12.5px; color: #334155; }
  .badge {
    display: inline-block; padding: 2px 8px; border-radius: 999px;
    font-size: 12px; font-weight: 600;
  }
  .note {
    font-size: 12.5px; color: #64748b; margin-top: 8px;
  }
  .filters {
    display: flex; flex-wrap: wrap; gap: 10px; align-items: center; margin-bottom: 12px;
    font-size: 13px;
  }
  .filters select {
    padding: 5px 10px; border-radius: 6px; border: 1px solid #cbd5e1;
    background: #fff; color: #1f2937; font-size: 13px;
  }
  .table-scroll { max-height: 360px; overflow-y: auto; border: 1px solid #e5e7eb; border-radius: 8px; }
  .chart-img { width: 100%; height: auto; border-radius: 8px; border: 1px solid #e5e7eb; display: block; }
  .chart-caption { font-size: 12.5px; color: #475569; margin-top: 6px; text-align: center; }
</style>
</head>
<body>
<div class="container">
  <h1>租赁参考价格分析 Dashboard</h1>
  <p class="meta">数据链路：Kafka → 清洗（6,360 条） → HDFS → Spark SQL（行政区 + 街道） → Spark MLlib KMeans → Flask</p>

  <div class="grid-2">
    <div class="card">
      <h2>城中村：单间平均租金</h2>
      {{ vbars|safe }}
      <p class="note">口径：元/月（2022 年度参考价）；福田最高、坪山最低。</p>
    </div>
    <div class="card">
      <h2>小区：高层平均租金</h2>
      {{ cbars|safe }}
      <p class="note">口径：元/㎡/月（已排除 0 值）；南山最高、大鹏最低。</p>
    </div>
  </div>

  {% if district_kmeans %}
  <div class="card">
    <h2>Spark MLlib KMeans 行政区聚类（三档分群）</h2>
    <div class="grid-3">
      {% for t in district_tiers %}
      <div class="tier-card" style="background:{{ t.bg }}; border-left: 4px solid {{ t.fg }};">
        <div class="tier-title" style="color:{{ t.fg }};">{{ t.label }}</div>
        <div class="tier-count" style="color:{{ t.fg }};">{{ t.count }} 个行政区</div>
        <div class="tier-desc">{{ t.members }}</div>
      </div>
      {% endfor %}
    </div>
    {{ dkm_table|safe }}
    <p class="note">方法：去除城中村完全共线的 3 项衍生房型后，取 4 项独立特征（studio_avg、low_density_avg、midrise_avg、highrise_avg）→ StandardScaler 标准化 → KMeans(k=3, seed=42)。</p>
  </div>
  {% endif %}

  {% if k_eval %}
  <div class="card">
    <h2>KMeans 模型评估（k = 2..6 肘部法与轮廓系数）</h2>
    <div class="grid-2">
      <div>
        <h3>行政区级评估（n=10，4 项去共线特征）</h3>
        {{ eval_district_table|safe }}
      </div>
      <div>
        <h3>街道级评估（n={{ street_n }}，2 项核心特征）</h3>
        {{ eval_street_table|safe }}
      </div>
    </div>
    <p class="note">高亮行为最终选用的 k=3。WSSSE (Cost) 越低表示簇内越紧凑；Silhouette Score（轮廓系数，范围 -1~1）越高表示聚类边界越清晰。</p>
  </div>
  {% endif %}

  {% if street_kmeans %}
  <div class="card">
    <h2>街道级 KMeans 聚类验证（n={{ street_n }}）</h2>
    <div class="grid-3">
      {% for t in street_tiers %}
      <div class="tier-card" style="background:{{ t.bg }}; border-left: 4px solid {{ t.fg }};">
        <div class="tier-title" style="color:{{ t.fg }};">{{ t.label }}</div>
        <div class="tier-count" style="color:{{ t.fg }};">{{ t.count }} 个街道</div>
        <div class="tier-desc">{{ t.members }}</div>
      </div>
      {% endfor %}
    </div>
    <div class="filters">
      <label>按行政区筛选：
        <select id="filter-district" onchange="filterStreets()">
          <option value="">全部行政区</option>
          {% for d in street_districts %}<option value="{{ d }}">{{ d }}</option>{% endfor %}
        </select>
      </label>
      <label>按聚类档位筛选：
        <select id="filter-tier" onchange="filterStreets()">
          <option value="">全部档位</option>
          <option value="高租金街道">高租金街道</option>
          <option value="中租金街道">中租金街道</option>
          <option value="低租金街道">低租金街道</option>
        </select>
      </label>
      <span id="street-visible-count" class="note" style="margin:0;">当前显示 {{ street_kmeans|length }} 条街道</span>
    </div>
    <div class="table-scroll">
      <table id="street-table">
        <thead>
          <tr>
            <th>行政区</th>
            <th class="left">街道</th>
            <th class="left">聚类档位</th>
            <th>城中村样本</th>
            <th>小区样本</th>
            <th>单间均值(元/月)</th>
            <th>高层均值(元/㎡/月)</th>
          </tr>
        </thead>
        <tbody>
          {% for r in street_kmeans %}
          <tr data-district="{{ r.district }}" data-tier="{{ r.cluster_label }}">
            <td>{{ r.district }}</td>
            <td class="left">{{ r.street }}</td>
            <td class="left">{{ tier_badge(r.cluster_label)|safe }}</td>
            <td>{{ r.village_samples }}</td>
            <td>{{ r.community_samples }}</td>
            <td>{{ r.studio_avg }}</td>
            <td>{{ r.highrise_avg }}</td>
          </tr>
          {% endfor %}
        </tbody>
      </table>
    </div>
  </div>
  {% endif %}

  {% if chart_files %}
  <div class="card">
    <h2>分析与算法图表预览</h2>
    <div class="grid-2">
      {% for ch in chart_files %}
      <div>
        <img class="chart-img" src="/charts/{{ ch.filename }}" alt="{{ ch.caption }}">
        <div class="chart-caption">{{ ch.caption }}</div>
      </div>
      {% endfor %}
    </div>
  </div>
  {% endif %}

  <div class="card">
    <h2>Spark SQL 分组汇总明细</h2>
    <h3>城中村（单位：元/月）</h3>
    {{ vt|safe }}
    <h3>小区（单位：元/㎡/月，0 值已排除）</h3>
    {{ ct|safe }}
  </div>
</div>

<script>
function filterStreets() {
  var d = document.getElementById('filter-district').value;
  var t = document.getElementById('filter-tier').value;
  var rows = document.querySelectorAll('#street-table tbody tr');
  var shown = 0;
  rows.forEach(function(row) {
    var okD = !d || row.getAttribute('data-district') === d;
    var okT = !t || row.getAttribute('data-tier') === t;
    if (okD && okT) { row.style.display = ''; shown++; }
    else { row.style.display = 'none'; }
  });
  document.getElementById('street-visible-count').textContent = '当前显示 ' + shown + ' 条街道';
}
</script>
</body>
</html>'''


def load_csv(name):
    path = DATA_DIR / name
    if not path.exists():
        return []
    with path.open(encoding='utf-8-sig') as f:
        return list(csv.DictReader(f))


def tier_badge(label):
    fg, bg = TIER_COLORS.get(label, ('#334155', '#f1f5f9'))
    safe_label = html.escape(label)
    return f'<span class="badge" style="color:{fg};background:{bg};">{safe_label}</span>'


def render_bars(rows, key, unit):
    if not rows:
        return '<p class="note">暂无数据。</p>'
    max_val = max(float(r[key]) for r in rows) or 1.0
    parts = []
    for r in rows:
        val = float(r[key])
        width = max(val / max_val * 94.0, 6.0)
        parts.append(
            f'<div class="bar-row">'
            f'<div class="bar-label"><b>{html.escape(r["district"])}</b>'
            f'<span>{val:,.2f} {html.escape(unit)}</span></div>'
            f'<div class="bar" style="width:{width:.1f}%">样本 {html.escape(str(r["sample_count"]))}</div>'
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
            if c == badge_col:
                cell = tier_badge(val)
            else:
                cell = html.escape(str(val))
            cls = ' class="left"' if c in left_cols else ''
            tds.append(f'<td{cls}>{cell}</td>')
        body_rows.append('<tr>' + ''.join(tds) + '</tr>')
    return '<table><thead><tr>' + th + '</tr></thead><tbody>' + ''.join(body_rows) + '</tbody></table>'


def render_eval_table(rows):
    body = []
    for r in sorted(rows, key=lambda x: int(x['k'])):
        cls = ' class="highlight-k"' if int(r['k']) == 3 else ''
        k_text = f"{r['k']}（选用）" if int(r['k']) == 3 else str(r['k'])
        cost_val = f"{float(r['cost']):.4f}"
        sil_val = f"{float(r['silhouette']):.4f}"
        body.append(
            f'<tr{cls}><td class="left">{html.escape(k_text)}</td>'
            f'<td>{cost_val}</td><td>{sil_val}</td><td>{html.escape(str(r["num_iter"]))}</td></tr>'
        )
    return (
        '<table><thead><tr><th class="left">簇数 k</th>'
        '<th>WSSSE Cost</th><th>轮廓系数</th><th>迭代轮数</th></tr></thead>'
        '<tbody>' + ''.join(body) + '</tbody></table>'
    )


def summarize_tiers(rows, order, item_key, suffix='', preview_limit=None):
    cards = []
    for label in order:
        fg, bg = TIER_COLORS[label]
        matched = [r[item_key] for r in rows if r['cluster_label'] == label]
        if preview_limit and len(matched) > preview_limit:
            members = '、'.join(matched[:preview_limit]) + f' 等 {len(matched)} 项'
        else:
            members = '、'.join(matched) if matched else '—'
        cards.append({'label': label, 'count': len(matched), 'members': members + suffix, 'fg': fg, 'bg': bg})
    return cards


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

    district_tiers = summarize_tiers(dkm_rows, ['核心租金区', '中间租金区', '外围租金区'], 'district') if dkm_rows else []
    street_tiers = summarize_tiers(skm_rows, ['高租金街道', '中租金街道', '低租金街道'], 'street', preview_limit=5) if skm_rows else []

    eval_d = [r for r in eval_rows if r['scope'] == 'district']
    eval_s = [r for r in eval_rows if r['scope'] == 'street']

    chart_specs = [
        ('图3_KMeans行政区聚类.png', '图 3：行政区级 KMeans(k=3) 聚类散点图（4 项去共线特征）'),
        ('图4_KMeans评估与街道级聚类.png', '图 4：k=2..6 参数评估曲线与街道级 KMeans 聚类验证'),
    ]
    chart_files = [
        {'filename': fn, 'caption': cap}
        for fn, cap in chart_specs
        if (CHART_DIR / fn).is_file()
    ]

    dkm_table = render_table(
        dkm_rows,
        ['district', 'cluster_label', 'village_samples', 'community_samples',
         'studio_avg', 'low_density_avg', 'midrise_avg', 'highrise_avg'],
        ['行政区', '聚类档位', '城中村样本', '小区样本',
         '单间均值(元/月)', '低密度(元/㎡/月)', '多层(元/㎡/月)', '高层(元/㎡/月)'],
        left_cols={'district', 'cluster_label'},
        badge_col='cluster_label',
    ) if dkm_rows else ''

    vt = render_table(
        v_rows,
        ['district', 'sample_count', 'studio_avg', 'one_bed_avg', 'two_bed_avg', 'three_bed_plus_avg'],
        ['行政区', '样本数', '单间均值', '一房一厅均值', '两房均值', '三房及以上均值'],
    )
    ct = render_table(
        c_rows,
        ['district', 'sample_count', 'low_density_avg', 'midrise_avg', 'highrise_avg'],
        ['行政区', '样本数', '低密度均值', '多层均值', '高层均值'],
    )

    street_districts = sorted({r['district'] for r in skm_rows}) if skm_rows else []

    return render_template_string(
        TEMPLATE,
        vbars=render_bars(v_rows, 'studio_avg', '元/月'),
        cbars=render_bars(c_rows, 'highrise_avg', '元/㎡/月'),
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
