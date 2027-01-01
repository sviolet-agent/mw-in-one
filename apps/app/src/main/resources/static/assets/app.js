(function () {
  'use strict';

  function esc(value) {
    if (value === null || value === undefined) return '';
    return String(value)
      .replace(/&/g, '&amp;')
      .replace(/</g, '&lt;')
      .replace(/>/g, '&gt;')
      .replace(/"/g, '&quot;')
      .replace(/'/g, '&#39;');
  }

  function badgeClass(plugin) {
    if (plugin.id.startsWith('apollo')) return 'apollo';
    if (plugin.id.startsWith('eureka')) return 'eureka';
    if (plugin.id.startsWith('redis')) return 'redis';
    return 'stub';
  }

  function badgeText(plugin) {
    const name = plugin.id.replace(/[^a-z0-9]/gi, '');
    return name.substring(0, 2).toUpperCase();
  }

  function endpointRow(endpoint) {
    return '<div class="endpoint">'
      + '<span class="endpoint-label" title="' + esc(endpoint.label) + '">' + esc(endpoint.label) + '</span>'
      + '<code class="endpoint-value">' + esc(endpoint.value) + '</code>'
      + '<button class="btn small" type="button" data-copy="' + esc(endpoint.value) + '">复制</button>'
      + '</div>';
  }

  function snippetBlock(snippet) {
    return '<div class="snippet">'
      + '<div class="snippet-head"><span>' + esc(snippet.title) + '</span>'
      + '<button class="btn small" type="button" data-copy="' + esc(snippet.content) + '">复制</button></div>'
      + '<pre>' + esc(snippet.content) + '</pre>'
      + '</div>';
  }

  function modeBlock(mode) {
    const endpoints = (mode.endpoints || []).map(endpointRow).join('');
    const snippets = (mode.snippets || []).map(snippetBlock).join('');
    return '<div class="mode">'
      + '<div class="mode-head"><strong>' + esc(mode.name) + '</strong>'
      + (mode.summary ? '<span>' + esc(mode.summary) + '</span>' : '') + '</div>'
      + (endpoints ? '<div class="endpoints">' + endpoints + '</div>' : '')
      + (snippets ? '<div class="snippets">' + snippets + '</div>' : '')
      + '</div>';
  }

  function listBox(title, items, cls) {
    if (!items || !items.length) return '';
    return '<div class="detail-box ' + cls + '"><h4>' + esc(title) + '</h4><ul>'
      + items.map(function (item) { return '<li>' + esc(item) + '</li>'; }).join('')
      + '</ul></div>';
  }

  function nodesTable(nodes) {
    if (!nodes || !nodes.length) return '';
    return '<table class="nodes-table"><thead><tr>'
      + '<th>节点</th><th>角色</th><th>协议</th><th>端口</th><th>说明</th></tr></thead><tbody>'
      + nodes.map(function (node) {
          return '<tr><td class="mono">' + esc(node.key) + '</td><td>' + esc(node.role) + '</td>'
            + '<td>' + esc(node.transport) + '</td><td class="mono">' + esc(node.port) + '</td>'
            + '<td>' + esc(node.description || '') + '</td></tr>';
        }).join('')
      + '</tbody></table>';
  }

  function pluginCard(plugin) {
    const modes = (plugin.modes || []).map(modeBlock).join('');
    const pages = (plugin.pages || []).map(function (page) {
      return '<a class="page-link" href="' + esc(page.path) + '" title="' + esc(page.description || '') + '">'
        + esc(page.title) + ' →</a>';
    }).join('');
    const details = listBox('支持', plugin.supported, 'ok')
      + listBox('不支持', plugin.unsupported, 'warn')
      + listBox('限制', plugin.limitations, 'warn');
    return '<article class="card" data-plugin="' + esc(plugin.id) + '">'
      + '<div class="plugin-head">'
      + '<div class="plugin-badge ' + badgeClass(plugin) + '">' + esc(badgeText(plugin)) + '</div>'
      + '<div class="plugin-title"><h3>' + esc(plugin.name)
      + '<span class="pill">' + esc(plugin.version) + '</span>'
      + '<code class="plugin-id">' + esc(plugin.id) + '</code></h3>'
      + '<p>' + esc(plugin.summary) + '</p></div>'
      + (pages ? '<div class="pages">' + pages + '</div>' : '')
      + '</div>'
      + '<div class="plugin-body">'
      + modes
      + (nodesTable(plugin.nodes))
      + (details ? '<div class="details">' + details + '</div>' : '')
      + '</div></article>';
  }

  function render(data) {
    document.getElementById('version').textContent = data.version || '';
    document.getElementById('index-url').textContent = data.indexUrl || '';
    const container = document.getElementById('plugins');
    if (!data.plugins || !data.plugins.length) {
      container.innerHTML = '<div class="empty">当前没有启用任何中间件插件。可在 config/application.yml 中打开 sim.plugins.&lt;id&gt;.enabled。</div>';
      return;
    }
    container.innerHTML = data.plugins.map(pluginCard).join('');
  }

  function load() {
    const container = document.getElementById('plugins');
    container.innerHTML = '<div class="loading">正在加载…</div>';
    fetch('/api/overview', { headers: { 'Accept': 'application/json' } })
      .then(function (res) {
        if (!res.ok) throw new Error('HTTP ' + res.status);
        return res.json();
      })
      .then(render)
      .catch(function (err) {
        container.innerHTML = '<div class="empty">加载失败：' + esc(err.message) + '</div>';
      });
  }

  function copyText(text, button) {
    const done = function () {
      const original = button.textContent;
      button.textContent = '已复制';
      setTimeout(function () { button.textContent = original; }, 1200);
    };
    if (navigator.clipboard && window.isSecureContext) {
      navigator.clipboard.writeText(text).then(done).catch(function () { fallbackCopy(text, done); });
    } else {
      fallbackCopy(text, done);
    }
  }

  function fallbackCopy(text, done) {
    const area = document.createElement('textarea');
    area.value = text;
    area.style.position = 'fixed';
    area.style.opacity = '0';
    document.body.appendChild(area);
    area.select();
    try { document.execCommand('copy'); done(); } catch (e) { /* ignore */ }
    document.body.removeChild(area);
  }

  document.addEventListener('click', function (event) {
    const target = event.target.closest('[data-copy]');
    if (target) {
      copyText(target.getAttribute('data-copy'), target);
    }
  });

  document.getElementById('refresh-btn').addEventListener('click', load);
  load();
})();