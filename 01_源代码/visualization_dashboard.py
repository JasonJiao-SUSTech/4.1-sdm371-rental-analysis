from flask import Flask,render_template_string
import csv,json
from pathlib import Path
app=Flask(__name__); ROOT=Path(__file__).resolve().parent.parent/"02_数据"

def load(n):
 with open(ROOT/n,encoding='utf-8-sig') as f:return list(csv.DictReader(f))
V=load('village_by_district.csv'); C=load('community_by_district.csv')
HTML='''<!doctype html><meta charset="utf-8"><title>租赁参考价格 Spark 可视化</title><style>body{font-family:Arial,"Noto Serif CJK SC",sans-serif;margin:32px;background:#f5f7fa;color:#1f2937}h1{color:#143b59}.card{background:white;padding:22px;margin:20px 0;border-radius:12px;box-shadow:0 2px 8px #ccd}table{border-collapse:collapse;width:100%}td,th{padding:8px;border-bottom:1px solid #ddd;text-align:right}td:first-child,th:first-child{text-align:left}.bar{height:22px;background:#3b6e8f;color:#fff;margin:4px 0;padding:2px 8px;border-radius:4px;box-sizing:border-box}.meta{color:#64748b}</style><h1>租赁参考价格分析 Dashboard</h1><p class="meta">数据来源：真实 Kafka → 清洗 → HDFS → Spark 3.5.3；图表为本次运行结果。</p><div class="card"><h2>城中村：单间平均租金</h2>{{ vbars|safe }}</div><div class="card"><h2>小区：高层平均租金</h2>{{ cbars|safe }}</div><div class="card"><h2>Spark 分组结果</h2><h3>城中村</h3>{{ vt|safe }}<h3>小区</h3>{{ ct|safe }}</div>'''
def bars(rows,key,label):
 m=max(float(r[key]) for r in rows);return ''.join(f'<div><b>{r["district"]}</b> {float(r[key]):,.2f} {label}<div class="bar" style="width:{float(r[key])/m*90:.1f}%">样本 {r["sample_count"]}</div></div>' for r in rows)
def tab(rows,cols):
 return '<table><tr>'+''.join('<th>'+c+'</th>' for c in cols)+'</tr>'+''.join('<tr>'+''.join('<td>'+r.get(c,'')+'</td>' for c in cols)+'</tr>' for r in rows)+'</table>'
@app.route('/')
def home():
 page=HTML.replace('{{ vbars|safe }}',bars(V,'studio_avg','元/月')).replace('{{ cbars|safe }}',bars(C,'highrise_avg','元/㎡/月')).replace('{{ vt|safe }}',tab(V,['district','sample_count','studio_avg','one_bed_avg','two_bed_avg'])).replace('{{ ct|safe }}',tab(C,['district','sample_count','low_density_avg','midrise_avg','highrise_avg']))
 return page
if __name__=='__main__':app.run(host='127.0.0.1',port=8088,debug=False)
