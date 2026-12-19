#!/usr/bin/env python3
"""Generate reproducible charts from Spark SQL & MLlib CSV outputs in 02_数据/.

Outputs (saved to 05_图表/):
- 图1_城中村各行政区单间平均租金.png
- 图2_小区各行政区高层平均租金.png
- 图3_KMeans行政区聚类.png
- 图4_KMeans评估与街道级聚类.png
- 图5_Spark回归模型评估与租金预测.png
"""
import csv
from pathlib import Path

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
from matplotlib import font_manager

BASE = Path(__file__).resolve().parent.parent
DATA_DIR = BASE / '02_数据'
CHART_DIR = BASE / '05_图表'

COLOR_BAR = '#336688'
COLOR_CORE = '#2E8B8B'
COLOR_MID = '#D49143'
COLOR_OUTER = '#6A737D'


def configure_font():
    available = {f.name for f in font_manager.fontManager.ttflist}
    candidates = ['Noto Serif CJK SC', 'Noto Sans CJK SC', 'Noto Sans CJK JP', 'WenQuanYi Zen Hei', 'SimHei']
    chosen = next((name for name in candidates if name in available), None)
    if chosen:
        plt.rcParams['font.sans-serif'] = [chosen]
        plt.rcParams['font.family'] = 'sans-serif'
    plt.rcParams['axes.unicode_minus'] = False


def load_csv(name):
    with (DATA_DIR / name).open(encoding='utf-8-sig') as f:
        return list(csv.DictReader(f))


def style_axes(ax, grid_axis='both'):
    ax.spines['top'].set_visible(False)
    ax.spines['right'].set_visible(False)
    ax.grid(axis=grid_axis, linestyle='--', linewidth=0.6, alpha=0.5, color='#CBD5E1')
    ax.set_axisbelow(True)


def plot_horizontal_bar(rows, value_col, title, xlabel, out_name):
    sorted_rows = sorted(rows, key=lambda r: float(r[value_col]))
    districts = [r['district'] for r in sorted_rows]
    values = [float(r[value_col]) for r in sorted_rows]

    fig, ax = plt.subplots(figsize=(9.2, 5.2), dpi=220)
    bars = ax.barh(districts, values, height=0.62, color=COLOR_BAR, edgecolor='none')
    max_val = max(values)
    for bar, val in zip(bars, values):
        label = f'{val:,.0f}' if val >= 200 else f'{val:.1f}'
        ax.text(val + max_val * 0.01, bar.get_y() + bar.get_height() / 2, label,
                va='center', ha='left', fontsize=9, color='#1F2937')
    ax.set_xlim(0, max_val * 1.12)
    ax.set_xlabel(xlabel, fontsize=10.5, color='#1F2937', labelpad=8)
    ax.set_title(title, fontsize=13.5, color='#111827', pad=12)
    style_axes(ax, grid_axis='x')
    fig.tight_layout()
    out_path = CHART_DIR / out_name
    fig.savefig(out_path, dpi=220, facecolor='white')
    plt.close(fig)
    print(f'saved {out_path}')


def plot_district_kmeans(rows):
    color_map = {
        '核心租金区': COLOR_CORE,
        '中间租金区': COLOR_MID,
        '外围租金区': COLOR_OUTER,
    }
    # Hand-tuned offsets (dx, dy in points) so that labels do not overlap.
    offsets = {
        '福田区': (0, -14),
        '南山区': (0, -14),
        '罗湖区': (8, 8),
        '盐田区': (-4, 10),
        '宝安区': (4, -14),
        '龙华区': (-10, 10),
        '龙岗区': (8, 6),
        '光明区': (8, 6),
        '大鹏新区': (8, -10),
        '坪山区': (6, -13),
    }

    fig, ax = plt.subplots(figsize=(9.6, 5.8), dpi=220)
    for label in ['核心租金区', '中间租金区', '外围租金区']:
        pts = [r for r in rows if r['cluster_label'] == label]
        xs = [float(r['studio_avg']) for r in pts]
        ys = [float(r['highrise_avg']) for r in pts]
        ax.scatter(xs, ys, s=110, color=color_map[label], label=label, zorder=3, edgecolors='white', linewidth=0.8)
        for r in pts:
            dx, dy = offsets.get(r['district'], (6, 6))
            ax.annotate(
                r['district'],
                (float(r['studio_avg']), float(r['highrise_avg'])),
                xytext=(dx, dy),
                textcoords='offset points',
                fontsize=9.5,
                color='#1F2937',
                ha='center' if dx == 0 else ('left' if dx > 0 else 'right'),
            )

    ax.set_xlabel('城中村单间平均租金（元/月）', fontsize=10.5, color='#1F2937', labelpad=8)
    ax.set_ylabel('小区高层平均租金（元/㎡/月）', fontsize=10.5, color='#1F2937', labelpad=8)
    ax.set_title('KMeans 将 10 个行政区聚为三档租金区', fontsize=14, color='#111827', pad=12)
    ax.set_xlim(280, 1710)
    ax.set_ylim(32, 118)
    ax.legend(frameon=False, loc='upper left', fontsize=10)
    style_axes(ax, grid_axis='both')
    fig.text(
        0.5, 0.015,
        '特征：去共线 4 项租金均值经 StandardScaler 标准化后 KMeans(k=3)；图中展示核心两项',
        ha='center', fontsize=8.8, color='#64748B',
    )
    fig.tight_layout(rect=[0, 0.04, 1, 1])
    out_path = CHART_DIR / '图3_KMeans行政区聚类.png'
    fig.savefig(out_path, dpi=220, facecolor='white')
    plt.close(fig)
    print(f'saved {out_path}')


def plot_eval_and_street_kmeans(eval_rows, street_rows):
    d_eval = sorted([r for r in eval_rows if r['scope'] == 'district'], key=lambda r: int(r['k']))
    s_eval = sorted([r for r in eval_rows if r['scope'] == 'street'], key=lambda r: int(r['k']))

    fig, axes = plt.subplots(1, 2, figsize=(12.2, 5.4), dpi=220)

    # Left panel: District & Street k-evaluation (Cost + Silhouette)
    ax_cost = axes[0]
    ax_sil = ax_cost.twinx()
    ax_cost.spines['top'].set_visible(False)
    ax_sil.spines['top'].set_visible(False)
    ax_cost.grid(axis='both', linestyle='--', linewidth=0.6, alpha=0.45, color='#CBD5E1')
    ax_cost.set_axisbelow(True)

    ks = [int(r['k']) for r in d_eval]
    d_cost = [float(r['cost']) for r in d_eval]
    d_sil = [float(r['silhouette']) for r in d_eval]
    s_sil = [float(r['silhouette']) for r in s_eval]

    l1, = ax_cost.plot(ks, d_cost, marker='o', linewidth=2.0, color=COLOR_BAR, label='行政区 WSSSE Cost（左轴）')
    l2, = ax_sil.plot(ks, d_sil, marker='s', linestyle='--', linewidth=1.8, color=COLOR_CORE, label='行政区轮廓系数（右轴）')
    l3, = ax_sil.plot(ks, s_sil, marker='^', linestyle='-.', linewidth=1.8, color=COLOR_MID, label='街道级轮廓系数（右轴）')

    ax_cost.axvline(3, color='#94A3B8', linestyle=':', linewidth=1.4, zorder=1)
    ax_cost.text(3.07, 6.75, '选用 k=3', fontsize=8.8, color='#475569')

    ax_cost.set_xticks(ks)
    ax_cost.set_ylim(0, 7.6)
    ax_cost.set_xlabel('聚类簇数 k', fontsize=10.5, color='#1F2937', labelpad=7)
    ax_cost.set_ylabel('行政区 WSSSE (Cost)', fontsize=10, color=COLOR_BAR, labelpad=6)
    ax_sil.set_ylabel('Silhouette Score（轮廓系数）', fontsize=10, color='#334155', labelpad=6)
    ax_sil.set_ylim(0.25, 0.96)
    ax_cost.set_title('KMeans 参数评估：肘部法与轮廓系数', fontsize=12.5, color='#111827', pad=10)
    lines = [l1, l2, l3]
    ax_cost.legend(lines, [l.get_label() for l in lines], frameon=True, facecolor='white',
                   edgecolor='#E2E8F0', framealpha=0.92, fontsize=8.2, loc='lower left')

    # Right panel: 69-street KMeans(k=3) scatter
    ax_s = axes[1]
    color_map = {
        '高租金街道': COLOR_CORE,
        '中租金街道': COLOR_MID,
        '低租金街道': COLOR_OUTER,
    }
    for label in ['高租金街道', '中租金街道', '低租金街道']:
        pts = [r for r in street_rows if r['cluster_label'] == label]
        xs = [float(r['studio_avg']) for r in pts]
        ys = [float(r['highrise_avg']) for r in pts]
        ax_s.scatter(xs, ys, s=56, color=color_map[label], alpha=0.88,
                     edgecolors='white', linewidth=0.6, label=f'{label} ({len(pts)})', zorder=3)

    # Hand-tuned non-overlapping representative street annotations.
    manual_offsets = {
        '蛇口街道': (-8, 2, 'right'),
        '沙河街道': (-8, -4, 'right'),
        '粤海街道': (-8, -11, 'right'),
        '沙头街道': (8, 5, 'left'),
        '华富街道': (-6, -13, 'right'),
        '民治街道': (0, -18, 'center'),
        '龙田街道': (0, -14, 'center'),
        '南澳街道': (8, -2, 'left'),
    }
    for r in street_rows:
        st = r['street']
        if st in manual_offsets:
            dx, dy, ha = manual_offsets[st]
            arrow = dict(arrowstyle='-', color='#94A3B8', lw=0.7) if st == '民治街道' else None
            ax_s.annotate(
                st.replace('街道', ''),
                (float(r['studio_avg']), float(r['highrise_avg'])),
                xytext=(dx, dy),
                textcoords='offset points',
                fontsize=8.3,
                color='#1F2937',
                ha=ha,
                arrowprops=arrow,
            )

    ax_s.set_xlim(260, 1930)
    ax_s.set_ylim(22, 144)
    ax_s.set_xlabel('城中村单间平均租金（元/月）', fontsize=10.5, color='#1F2937', labelpad=7)
    ax_s.set_ylabel('小区高层平均租金（元/㎡/月）', fontsize=10.5, color='#1F2937', labelpad=6)
    ax_s.set_title(f'街道级 KMeans 聚类验证（n={len(street_rows)}，k=3）', fontsize=12.5, color='#111827', pad=10)
    ax_s.legend(frameon=False, loc='upper left', fontsize=9)
    style_axes(ax_s, grid_axis='both')

    fig.text(
        0.5, 0.012,
        '注：均基于 Spark MLlib VectorAssembler → StandardScaler → KMeans（seed=42）与 ClusteringEvaluator 计算',
        ha='center', fontsize=8.8, color='#64748B',
    )
    fig.tight_layout(rect=[0, 0.04, 1, 1])
    out_path = CHART_DIR / '图4_KMeans评估与街道级聚类.png'
    fig.savefig(out_path, dpi=220, facecolor='white')
    plt.close(fig)
    print(f'saved {out_path}')


def plot_regression_eval(eval_rows, val_rows):
    ordered = sorted(eval_rows, key=lambda r: float(r['r2']))
    names = [r['model_name'] for r in ordered]
    r2s = [float(r['r2']) for r in ordered]
    rmses = [float(r['rmse']) for r in ordered]
    maes = [float(r['mae']) for r in ordered]
    is_best = [str(r['is_best']).lower() == 'true' for r in ordered]

    fig, axes = plt.subplots(1, 2, figsize=(12.6, 5.4), dpi=220, gridspec_kw={'width_ratios': [1.02, 1.18]})

    # Left panel: 3-model test-set R2 comparison
    ax_l = axes[0]
    bar_colors = ['#0071E3' if b else '#94A3B8' for b in is_best]
    bars = ax_l.barh(names, r2s, height=0.46, color=bar_colors, edgecolor='none')
    ax_l.set_xlim(0, max(1.08, max(r2s) * 1.48))
    for bar, r2, rmse, mae, b in zip(bars, r2s, rmses, maes, is_best):
        tag = '（最优）' if b else ''
        label = f'R²={r2:.3f}{tag}\nRMSE={rmse:.1f}  MAE={mae:.1f}'
        ax_l.text(
            r2 + 0.02,
            bar.get_y() + bar.get_height() / 2,
            label,
            va='center',
            ha='left',
            fontsize=8.3,
            color='#0F172A' if b else '#475569',
            fontweight='bold' if b else 'normal',
            linespacing=1.3,
        )
    ax_l.set_xlabel('测试集决定系数 R²（越高越好）', fontsize=10.2, color='#1F2937', labelpad=8)
    ax_l.set_title('Spark MLlib 三模型测试集对比（80/20 切分）', fontsize=12.4, color='#111827', pad=11)
    style_axes(ax_l, grid_axis='x')

    # Right panel: Predicted vs Actual scatter
    ax_r = axes[1]
    clip_max = 260
    color_map = {
        '高性价比': '#248A3D',
        '合理区间': '#94A3B8',
        '溢价偏高': '#D70015',
    }
    alpha_map = {
        '高性价比': 0.55,
        '合理区间': 0.35,
        '溢价偏高': 0.50,
    }
    clipped_n = 0
    for r in val_rows:
        if float(r['actual_rent']) > clip_max or float(r['pred_rent']) > clip_max:
            clipped_n += 1

    for tag in ['合理区间', '溢价偏高', '高性价比']:
        pts = [r for r in val_rows if r['valuation_tag'] == tag]
        xs = [float(r['pred_rent']) for r in pts if float(r['actual_rent']) <= clip_max and float(r['pred_rent']) <= clip_max]
        ys = [float(r['actual_rent']) for r in pts if float(r['actual_rent']) <= clip_max and float(r['pred_rent']) <= clip_max]
        ax_r.scatter(xs, ys, s=16, color=color_map[tag], alpha=alpha_map[tag], edgecolors='none', label=f'{tag} ({len(pts)})', zorder=3)

    ax_r.plot([15, clip_max], [15, clip_max], linestyle='--', linewidth=1.2, color='#1D1D1F', alpha=0.65, label='理想预测线 y = x', zorder=4)
    ax_r.set_xlim(15, clip_max)
    ax_r.set_ylim(15, clip_max)
    ax_r.set_xlabel('模型预测合理租金（元/㎡/月）', fontsize=10.2, color='#1F2937', labelpad=8)
    ax_r.set_ylabel('实际参考租金（元/㎡/月）', fontsize=10.2, color='#1F2937', labelpad=8)
    ax_r.set_title(f'预测值 vs 实际值（n={len(val_rows)}）', fontsize=12.4, color='#111827', pad=11)
    ax_r.legend(frameon=True, facecolor='white', edgecolor='#E2E8F0', framealpha=0.92, fontsize=8.4, loc='upper left')
    style_axes(ax_r, grid_axis='both')

    note = '注：特征为行政区、街道、物业类型、KMeans 街道梯队与城中村单间均价（seed=42）'
    if clipped_n:
        note += f'；右图聚焦 15–{clip_max} 元/㎡，隐藏 {clipped_n} 条极端豪宅离群值'
    fig.text(0.5, 0.014, note, ha='center', fontsize=8.6, color='#64748B')
    fig.tight_layout(rect=[0, 0.04, 1, 1])
    out_path = CHART_DIR / '图5_Spark回归模型评估与租金预测.png'
    fig.savefig(out_path, dpi=220, facecolor='white')
    plt.close(fig)
    print(f'saved {out_path}')


def main():
    CHART_DIR.mkdir(parents=True, exist_ok=True)
    configure_font()

    v_dist = load_csv('village_by_district.csv')
    c_dist = load_csv('community_by_district.csv')
    d_km = load_csv('district_kmeans.csv')
    k_eval = load_csv('kmeans_k_eval.csv')
    s_km = load_csv('street_kmeans.csv')

    plot_horizontal_bar(v_dist, 'studio_avg', '城中村单间平均租金的空间差异', '城中村单间平均租金（元/月）', '图1_城中村各行政区单间平均租金.png')
    plot_horizontal_bar(c_dist, 'highrise_avg', '小区高层平均租金的空间差异', '小区高层平均租金（元/㎡/月）', '图2_小区各行政区高层平均租金.png')
    plot_district_kmeans(d_km)
    plot_eval_and_street_kmeans(k_eval, s_km)

    reg_eval_path = DATA_DIR / 'regression_model_eval.csv'
    val_path = DATA_DIR / 'community_valuation.csv'
    if reg_eval_path.exists() and val_path.exists():
        plot_regression_eval(load_csv('regression_model_eval.csv'), load_csv('community_valuation.csv'))


if __name__ == '__main__':
    main()
