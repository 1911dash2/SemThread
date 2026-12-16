"""Zero-build single-page HTML Playground served at GET /playground."""

PLAYGROUND_HTML = """<!DOCTYPE html>
<html lang="zh-CN">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>SemThread Playground — Agentic Semantic Layer</title>
  <style>
    :root {
      --bg: #0f172a; --card: #1e293b; --border: #334155;
      --text: #e2e8f0; --muted: #94a3b8; --accent: #38bdf8;
      --ok: #22c55e; --warn: #f59e0b; --err: #ef4444;
    }
    * { box-sizing: border-box; }
    body {
      margin: 0; font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif;
      background: var(--bg); color: var(--text); line-height: 1.5;
    }
    header {
      padding: 16px 24px; border-bottom: 1px solid var(--border);
      display: flex; justify-content: space-between; align-items: center;
    }
    header h1 { margin: 0; font-size: 18px; color: var(--accent); }
    main { max-width: 1100px; margin: 24px auto; padding: 0 16px; display: grid; gap: 16px; }
    .card {
      background: var(--card); border: 1px solid var(--border); border-radius: 10px; padding: 16px;
    }
    .row { display: flex; gap: 8px; flex-wrap: wrap; align-items: center; }
    input, select, button {
      background: #0f172a; color: var(--text); border: 1px solid var(--border);
      border-radius: 6px; padding: 8px 12px; font-size: 14px;
    }
    input[type=text] { flex: 1; min-width: 260px; }
    button { background: #0284c7; border-color: #0284c7; cursor: pointer; font-weight: 600; }
    button:hover { background: #0369a1; }
    button.secondary { background: #334155; border-color: #475569; }
    .badge {
      display: inline-block; padding: 2px 8px; border-radius: 999px;
      font-size: 12px; background: #0c4a6e; color: #7dd3fc; margin-right: 6px;
    }
    .badge.ok { background: #14532d; color: #86efac; }
    .badge.warn { background: #78350f; color: #fde68a; }
    pre {
      background: #020617; padding: 12px; border-radius: 6px; overflow-x: auto;
      font-size: 13px; border: 1px solid var(--border);
    }
    table { width: 100%; border-collapse: collapse; margin-top: 8px; font-size: 13px; }
    th, td { border: 1px solid var(--border); padding: 6px 10px; text-align: left; }
    th { background: #0f172a; color: var(--accent); }
    .choice-btn {
      display: block; width: 100%; text-align: left; margin-top: 8px;
      background: #0f172a; border: 1px solid var(--accent); color: var(--text);
    }
    .yellow-card {
      border: 1px solid var(--warn); background: rgba(245, 158, 11, 0.12);
      padding: 10px 12px; border-radius: 6px; color: #fde68a; margin-bottom: 10px;
    }
  </style>
</head>
<body>
  <header>
    <h1>SemThread Playground</h1>
    <span style="color:var(--muted);font-size:13px;">YAML SSOT · In-Memory DAG · Hybrid RRF · sqlglot Multi-Dialect Compiler</span>
  </header>
  <main>
    <div class="card">
      <div class="row">
        <input id="question" type="text" value="查一下沪11月换电万单客诉率和习惯占比" placeholder="输入自然语言查数问题..." />
        <select id="dialect">
          <option value="duckdb">duckdb (本地执行)</option>
          <option value="trino">trino</option>
          <option value="doris">doris</option>
          <option value="starrocks">starrocks</option>
          <option value="spark">spark</option>
          <option value="hive">hive</option>
          <option value="postgres">postgres</option>
        </select>
        <button onclick="askQuestion()">运行问数</button>
        <button class="secondary" onclick="discoverCards()">仅语义检索</button>
      </div>
      <div style="margin-top:8px;font-size:12px;color:var(--muted);">
        快捷示例:
        <a href="#" style="color:var(--accent);" onclick="setQ('查一下沪11月换电万单客诉率和习惯占比')">Zero-Join双指标</a> ·
        <a href="#" style="color:var(--accent);" onclick="setQ('上个月各城市的换电习惯占比排名前5')">各城市排名</a> ·
        <a href="#" style="color:var(--accent);" onclick="setQ('11月换电渗透率是多少')">多口径反问消歧</a> ·
        <a href="#" style="color:var(--accent);" onclick="setQ('查一下上海高峰时段换电排队等待时长P50')">白名单P50分位</a> ·
        <a href="#" style="color:var(--accent);" onclick="setQ('查一下换电客诉备注乱码正则明细')">Track-2黄牌兜底</a>
      </div>
    </div>
    <div id="output" class="card" style="display:none;"></div>
  </main>
  <script>
    function setQ(q) { document.getElementById('question').value = q; askQuestion(); }
    async function askQuestion(extra = {}) {
      const q = document.getElementById('question').value;
      const dialect = document.getElementById('dialect').value;
      const res = await fetch('/v1/ask', {
        method: 'POST',
        headers: {'Content-Type': 'application/json'},
        body: JSON.stringify({question: q, dialect: dialect, ...extra})
      });
      const data = await res.json();
      renderAsk(data);
    }
    async function discoverCards() {
      const q = document.getElementById('question').value;
      const res = await fetch('/v1/semantic/discover', {
        method: 'POST',
        headers: {'Content-Type': 'application/json'},
        body: JSON.stringify({query: q, top_k: 8})
      });
      const cards = await res.json();
      const el = document.getElementById('output');
      el.style.display = 'block';
      el.innerHTML = '<h3>Top-8 混合召回语义卡片</h3>' + cards.map(c =>
        `<div style="border-top:1px solid var(--border);padding:8px 0;">
          <strong>${c.label}</strong> <span class="badge">${c.object_fqn}</span>
          <span class="badge ${c.status === 'certified' ? 'ok' : 'warn'}">${c.status}</span>
          <div style="font-size:13px;color:var(--muted);">${c.formula_summary} | 维度: ${c.allowed_dimensions.join(', ')}</div>
        </div>`
      ).join('');
    }
    function renderAsk(d) {
      const el = document.getElementById('output');
      el.style.display = 'block';
      let html = '';
      if (d.yellow_card_warning) {
        html += `<div class="yellow-card">⚠️ ${d.yellow_card_warning}</div>`;
      }
      html += `<div><strong>状态:</strong> <span class="badge">${d.status}</span>
               <span class="badge">${d.track}</span>`;
      if (d.zero_join_applied) html += `<span class="badge ok">Zero-Join 维表已裁剪</span>`;
      if (d.semantic_version_id) html += `<span class="badge">ver:${d.semantic_version_id}</span>`;
      (d.ui_filter_badges || []).forEach(b => html += `<span class="badge">${b}</span>`);
      html += `</div><p>${d.answer_summary}</p>`;

      if (d.clarification_choices && d.clarification_choices.length) {
        html += '<div><strong>请点选确认指标口径:</strong>';
        d.clarification_choices.forEach(c => {
          html += `<button class="choice-btn" onclick="askQuestion({clarification_token:'${d.clarification_token}', selected_fqn:'${c.object_fqn}'})">
            [${c.status}] ${c.label} (${c.name}) — ${c.formula_summary}
          </button>`;
        });
        html += '</div>';
      }
      if (d.compiled_sql) {
        html += `<h4>确定性编译 SQL</h4><pre>${d.compiled_sql}</pre>`;
      }
      if (d.rows && d.rows.length) {
        const cols = d.columns || Object.keys(d.rows[0]);
        html += `<h4>查询结果 (${d.row_count} 行${d.truncated_to_artifact ? ', 超限已隔离至 Artifact: ' + d.artifact_id : ''})</h4><table><thead><tr>`;
        cols.forEach(c => html += `<th>${c}</th>`);
        html += '</tr></thead><tbody>';
        d.rows.forEach(r => {
          html += '<tr>' + cols.map(c => `<td>${r[c] ?? 'NULL'}</td>`).join('') + '</tr>';
        });
        html += '</tbody></table>';
      }
      if (d.attribution_docs && d.attribution_docs.length) {
        html += '<h4>业务背景归因参考 (隔离文档库)</h4>' + d.attribution_docs.map(doc =>
          `<div style="font-size:13px;color:var(--muted);">• <strong>${doc.title}</strong> (${doc.effective_date}): ${doc.content}</div>`
        ).join('');
      }
      el.innerHTML = html;
    }
  </script>
</body>
</html>
"""
